use super::{metadata_codec::encoded_length, *};
use crate::{Error, Result, durable::Id, journal::JournalIo};
use std::{
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};
pub struct OwnedDirectory<F: StorageFs = NativeFs> {
    pub(super) fs: F,
    metadata: InitialMetadata,
    wal_header_bytes: u64,
    _lock: F::Lock,
}
fn io_error() -> Error {
    Error::new(
        "STORAGE_IO",
        "metadata write or synchronization failed; preserve the directory and reopen for diagnosis",
    )
}
fn write_record<F: StorageFs>(
    fs: &mut F,
    path: StorageFile,
    record: &MetadataRecord,
) -> Result<u64> {
    let bytes = encode_metadata(record)?;
    let mut file = fs.create_file(path)?;
    file.write_all(&bytes).map_err(|_| io_error())?;
    file.sync_all().map_err(|_| io_error())?;
    Ok(bytes.len() as u64)
}
fn read_record<F: StorageFs>(
    fs: &mut F,
    path: StorageFile,
    kind: MetadataKind,
    max_staged_bytes: u64,
) -> Result<(MetadataRecord, u64)> {
    let mut file = fs.open_file(path)?;
    let length = file.seek(SeekFrom::End(0)).map_err(|_| io_error())?;
    file.seek(SeekFrom::Start(0)).map_err(|_| io_error())?;
    let mut header = [0u8; 32];
    file.read_exact(&mut header).map_err(|error| {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            Error::new("CORRUPT_METADATA", "metadata header is incomplete")
        } else {
            io_error()
        }
    })?;
    let total = encoded_length(&header, kind)?;
    if length < total as u64 || (kind != MetadataKind::WalHeader && length != total as u64) {
        return Err(Error::new(
            "CORRUPT_METADATA",
            "metadata file has an invalid complete length",
        ));
    }
    if total as u64 > max_staged_bytes {
        return Err(Error::new(
            "RECOVERY_RESOURCE_INCOMPATIBLE",
            "metadata buffer exceeds configured reconstruction budget",
        ));
    }
    let mut bytes = vec![0u8; total];
    bytes[..32].copy_from_slice(&header);
    file.read_exact(&mut bytes[32..]).map_err(|_| io_error())?;
    crate::canonical::metrics::input(
        &bytes[32..total - 16],
        max_staged_bytes.saturating_sub(total as u64),
    )
    .map_err(|error| {
        if error.code == "MEMORY_LIMIT" {
            Error::new(
                "RECOVERY_RESOURCE_INCOMPATIBLE",
                "metadata JSON exceeds configured reconstruction estimate",
            )
        } else {
            error
        }
    })?;
    Ok((decode_metadata(&bytes, kind)?, total as u64))
}
impl OwnedDirectory<NativeFs> {
    pub fn initialize(path: impl AsRef<Path>, id: Id) -> Result<Self> {
        Self::initialize_with(NativeFs::new(path)?, id)
    }
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(NativeFs::new(path)?)
    }
}
impl<F: StorageFs> OwnedDirectory<F> {
    pub fn initialize_with(mut fs: F, id: Id) -> Result<Self> {
        if !fs.root_empty()? {
            return Err(Error::new(
                "DIRECTORY_NOT_EMPTY",
                "initialization requires an absent or empty selected directory",
            ));
        }
        let metadata = InitialMetadata::new(id)?;
        fs.prepare_root()?;
        fs.sync_parent()?;
        let mut lock = fs.create_lock()?;
        lock.synchronize().map_err(|_| io_error())?;
        for dir in [
            StorageDir::Checkpoints,
            StorageDir::Wal,
            StorageDir::Staging,
            StorageDir::Diagnostics,
        ] {
            fs.create_dir(dir)?;
            fs.sync_dir(dir)?;
        }
        fs.sync_dir(StorageDir::Root)?;
        write_record(&mut fs, StorageFile::IdentityTemp, &metadata.identity)?;
        fs.rename(StorageFile::IdentityTemp, StorageFile::Identity)?;
        fs.sync_dir(StorageDir::Root)?;
        write_record(
            &mut fs,
            StorageFile::CheckpointTemp(0),
            &metadata.checkpoint,
        )?;
        fs.rename(StorageFile::CheckpointTemp(0), StorageFile::Checkpoint(0))?;
        fs.sync_dir(StorageDir::Checkpoints)?;
        let wal_header_bytes = write_record(&mut fs, StorageFile::Wal(1), &metadata.wal_header)?;
        fs.sync_dir(StorageDir::Wal)?;
        write_record(&mut fs, StorageFile::ManifestTemp, &metadata.manifest)?;
        fs.rename(StorageFile::ManifestTemp, StorageFile::Manifest)?;
        fs.sync_dir(StorageDir::Root)?;
        Ok(Self {
            fs,
            metadata,
            wal_header_bytes,
            _lock: lock,
        })
    }
    pub fn open_with(fs: F) -> Result<Self> {
        Self::open_with_budget(fs, u64::MAX)
    }
    pub(crate) fn open_with_budget(mut fs: F, max_staged_bytes: u64) -> Result<Self> {
        if !fs.directory_exists(StorageDir::Root)? {
            return Err(Error::new(
                "INCOMPLETE_INITIALIZATION",
                "no initialized data directory is present",
            ));
        }
        if !fs.file_exists(StorageFile::Lock)? {
            return Err(Error::new(
                if fs.file_exists(StorageFile::Manifest)? {
                    "CORRUPT_METADATA"
                } else {
                    "INCOMPLETE_INITIALIZATION"
                },
                "the required process lock file is absent",
            ));
        }
        let lock = fs.lock_existing()?;
        if !fs.file_exists(StorageFile::Manifest)? {
            return Err(Error::new(
                "INCOMPLETE_INITIALIZATION",
                "initialization has no published manifest; preserve files",
            ));
        }
        // Missing non-authoritative directories do not invalidate history, but
        // existing symlink/type/permission surprises must not be followed later.
        for dir in [StorageDir::Staging, StorageDir::Diagnostics] {
            fs.directory_exists(dir)?;
        }
        let (manifest, _) = read_record(
            &mut fs,
            StorageFile::Manifest,
            MetadataKind::Manifest,
            max_staged_bytes,
        )?;
        let MetadataRecord::Manifest(reference) = &manifest else {
            unreachable!()
        };
        if reference.checkpoint.commit.get() != 0 {
            return Err(Error::new(
                "UNSUPPORTED_CHECKPOINT",
                "this loader requires the checkpoint-zero format",
            ));
        }
        let (identity, _) = read_record(
            &mut fs,
            StorageFile::Identity,
            MetadataKind::Identity,
            max_staged_bytes,
        )?;
        let (checkpoint, _) = read_record(
            &mut fs,
            StorageFile::Checkpoint(reference.checkpoint.commit.get()),
            MetadataKind::CheckpointZero,
            max_staged_bytes,
        )?;
        let (wal_header, wal_header_bytes) = read_record(
            &mut fs,
            StorageFile::Wal(reference.wal.generation.get()),
            MetadataKind::WalHeader,
            max_staged_bytes,
        )?;
        let metadata = InitialMetadata {
            identity,
            manifest,
            checkpoint,
            wal_header,
        };
        validate_metadata_set(&metadata)?;
        Ok(Self {
            fs,
            metadata,
            wal_header_bytes,
            _lock: lock,
        })
    }
    pub fn instance_id(&self) -> &Id {
        self.metadata.identity.instance_id()
    }
    pub fn metadata(&self) -> &InitialMetadata {
        &self.metadata
    }
    pub fn wal_header_bytes(&self) -> u64 {
        self.wal_header_bytes
    }
    pub fn wal_size(&mut self) -> Result<u64> {
        let MetadataRecord::Manifest(manifest) = &self.metadata.manifest else {
            unreachable!()
        };
        self.fs
            .open_file(StorageFile::Wal(manifest.wal.generation.get()))?
            .seek(SeekFrom::End(0))
            .map_err(|_| io_error())
    }
}
