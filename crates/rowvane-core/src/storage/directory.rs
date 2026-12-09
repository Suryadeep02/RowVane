use super::{metadata_codec::encoded_length, *};
use crate::{
    Error, Result,
    durable::{DecimalU64, Id},
    journal::JournalIo,
};
use std::{
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};
pub struct OwnedDirectory<F: StorageFs = NativeFs> {
    pub(super) fs: F,
    pub(super) metadata: DirectoryAuthority,
    pub(super) wal_header_bytes: u64,
    pub(super) checkpoint_bytes: u64,
    pub(super) restore_status: Option<RestoreStatus>,
    _lock: F::Lock,
}

#[cfg(unix)]
impl EngineStore<NativeFs> {
    /// Pin the root whose named lock is still owned by this engine.
    pub fn pin_native_root(&self) -> Result<(std::path::PathBuf, std::fs::File)> {
        let directory = &self.directory;
        Ok((
            directory.fs.root_path().to_owned(),
            directory.fs.pin_root(&directory._lock)?,
        ))
    }

    /// Space reserved for a checkpoint of the current stored size and one large frame.
    pub fn native_checkpoint_reserve_bytes(&self) -> u64 {
        self.options
            .checkpoint_disk_reserve(self.directory.checkpoint_bytes)
    }
}

/// On-disk compatibility and capacity observations. WAL replay and protected
/// history authentication require a separate, normally configured open.
#[cfg(unix)]
pub struct NativePreflight {
    pub identity_format: u64,
    pub manifest_format: u64,
    pub wal_format: u64,
    pub semantic_version: u64,
    pub encrypted: bool,
    pub reconciliation_required: bool,
    pub available_bytes: Result<u64>,
    pub reserve_bytes: u64,
}

/// Inspect committed metadata under the existing process lock. This path
/// never acquires a writable handle or creates, repairs, or truncates history.
#[cfg(unix)]
pub fn inspect_native_preflight(
    path: impl AsRef<Path>,
    options: &StoreOptions,
) -> Result<NativePreflight> {
    options.validate()?;
    let directory = OwnedDirectory::open_readonly_with_budget(
        NativeFs::new(path)?,
        options.limits.max_staged_bytes,
    )?;
    directory.fs.require_writable_file(StorageFile::Lock)?;
    directory.fs.require_writable_file(StorageFile::Wal(
        directory.metadata.current().wal.generation.get(),
    ))?;
    let MetadataRecord::Identity(identity) = &directory.metadata.identity else {
        unreachable!("validated storage identity");
    };
    let (identity_format, semantic_version) = directory.metadata.identity.versions();
    let (manifest_format, _) = directory.metadata.manifest.versions();
    let (wal_format, _) = directory.metadata.wal_header.versions();
    Ok(NativePreflight {
        identity_format,
        manifest_format,
        wal_format,
        semantic_version,
        encrypted: identity.key_proof.is_some(),
        reconciliation_required: directory.restore_status.is_some(),
        available_bytes: directory.fs.available_space(),
        reserve_bytes: options.checkpoint_disk_reserve(directory.checkpoint_bytes),
    })
}
fn io_error() -> Error {
    Error::new(
        "STORAGE_IO",
        "metadata write or synchronization failed; preserve the directory and reopen for diagnosis",
    )
}
pub(super) fn write_record<F: StorageFs>(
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
pub(super) fn read_record<F: StorageFs>(
    fs: &mut F,
    path: StorageFile,
    kind: MetadataKind,
    max_staged_bytes: u64,
) -> Result<(MetadataRecord, u64)> {
    let mut file = fs.open_readonly(path)?;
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
    pub fn initialize_with(fs: F, id: Id) -> Result<Self> {
        Self::initialize_mode(fs, id, false, None)
    }

    pub(super) fn initialize_mode(
        mut fs: F,
        id: Id,
        disk_state: bool,
        key: Option<&crate::privacy::WorkspaceKey>,
    ) -> Result<Self> {
        if !fs.root_empty()? {
            return Err(Error::new(
                "DIRECTORY_NOT_EMPTY",
                "initialization requires an absent or empty selected directory",
            ));
        }
        let mut metadata = InitialMetadata::new(id)?;
        metadata.manifest = super::authority::authenticate_manifest(metadata.manifest, key)?;
        if let MetadataRecord::Identity(identity) = &mut metadata.identity {
            if let Some(key) = key {
                identity.format_version = DecimalU64::new(if disk_state { 4 } else { 3 });
                identity.family = if disk_state {
                    "rowvane-encrypted-segmented"
                } else {
                    "rowvane-encrypted"
                }
                .into();
                identity.key_proof = Some(key.prove(
                    super::recover::instance_bytes(&identity.instance_id),
                    disk_state,
                )?);
            } else if disk_state {
                identity.format_version = DecimalU64::new(2);
                identity.family = "rowvane-segmented".into();
            }
        }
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
        if disk_state {
            fs.create_dir(StorageDir::Segments)?;
            fs.sync_dir(StorageDir::Segments)?;
        }
        fs.sync_dir(StorageDir::Root)?;
        write_record(&mut fs, StorageFile::IdentityTemp, &metadata.identity)?;
        fs.rename(StorageFile::IdentityTemp, StorageFile::Identity)?;
        fs.sync_dir(StorageDir::Root)?;
        let checkpoint_bytes = write_record(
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
        let metadata = DirectoryAuthority {
            identity: metadata.identity,
            manifest: metadata.manifest,
            wal_header: metadata.wal_header,
        };
        Ok(Self {
            fs,
            metadata,
            wal_header_bytes,
            checkpoint_bytes,
            restore_status: None,
            _lock: lock,
        })
    }
    pub fn open_with(fs: F) -> Result<Self> {
        Self::open_with_budget(fs, u64::MAX)
    }
    pub(crate) fn open_with_budget(fs: F, max_staged_bytes: u64) -> Result<Self> {
        Self::open_mode(fs, max_staged_bytes, false)
    }
    pub(crate) fn open_readonly_with_budget(fs: F, max_staged_bytes: u64) -> Result<Self> {
        Self::open_mode(fs, max_staged_bytes, true)
    }
    fn open_mode(mut fs: F, max_staged_bytes: u64, readonly: bool) -> Result<Self> {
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
        let lock = if readonly {
            fs.lock_existing_readonly()?
        } else {
            fs.lock_existing()?
        };
        Self::open_locked(fs, lock, max_staged_bytes)
    }
    pub(super) fn open_locked(mut fs: F, lock: F::Lock, max_staged_bytes: u64) -> Result<Self> {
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
        let reference = match manifest.base_manifest() {
            MetadataRecord::Manifest(p) => GenerationReference {
                checkpoint: p.checkpoint.clone(),
                wal: p.wal.clone(),
            },
            MetadataRecord::ManifestV2(p) => GenerationReference {
                checkpoint: p.checkpoint.clone(),
                wal: p.wal.clone(),
            },
            MetadataRecord::ManifestV3(p) => GenerationReference {
                checkpoint: p.checkpoint.clone(),
                wal: p.wal.clone(),
            },
            _ => unreachable!(),
        };
        let (identity, _) = read_record(
            &mut fs,
            StorageFile::Identity,
            MetadataKind::Identity,
            max_staged_bytes,
        )?;
        let checkpoint_path = reference
            .checkpoint
            .storage_file(reference.wal.generation.get())?;
        let checkpoint_bytes = if checkpoint_path == StorageFile::Checkpoint(0) {
            let (checkpoint, bytes) = read_record(
                &mut fs,
                StorageFile::Checkpoint(0),
                MetadataKind::CheckpointZero,
                max_staged_bytes,
            )?;
            if checkpoint.instance_id() != identity.instance_id()
                || super::authority::hash(&encode_metadata(&checkpoint)?)
                    != reference.checkpoint.sha256
            {
                return Err(super::authority::corrupt());
            }
            bytes
        } else {
            verify_file(&mut fs, checkpoint_path, &reference.checkpoint.sha256)?
        };
        let (wal_header, wal_header_bytes) = read_record(
            &mut fs,
            StorageFile::Wal(reference.wal.generation.get()),
            MetadataKind::WalHeader,
            max_staged_bytes,
        )?;
        let metadata = DirectoryAuthority {
            identity,
            manifest,
            wal_header,
        };
        metadata.validate()?;
        let mut restore_status = super::restoration::read_status(&mut fs, max_staged_bytes)?;
        let expected_guard = match metadata.manifest.manifest_contents() {
            MetadataRecord::ManifestV4(p) => Some((&p.restore_marker_sha256, None)),
            MetadataRecord::ManifestV5(p) => Some((&p.restore_marker_sha256, Some(&p.authority))),
            _ => None,
        };
        if let Some((digest, authority)) = expected_guard {
            let status = restore_status
                .as_ref()
                .ok_or_else(super::restoration::corrupt)?;
            let marker = super::restoration::encode_marker(status, max_staged_bytes)?;
            if super::authority::hash(&marker) != *digest
                || authority
                    .is_some_and(|authority| authority.restored_commit.get() != status.commit)
                || &status.instance_id != metadata.identity.instance_id()
            {
                return Err(super::restoration::corrupt());
            }
            if authority.is_some() {
                restore_status = None;
            }
        }

        if restore_status
            .as_ref()
            .is_some_and(|s| &s.instance_id != metadata.identity.instance_id())
        {
            return Err(super::restoration::corrupt());
        }

        Ok(Self {
            fs,
            metadata,
            wal_header_bytes,
            checkpoint_bytes,
            restore_status,
            _lock: lock,
        })
    }
    pub fn instance_id(&self) -> &Id {
        self.metadata.identity.instance_id()
    }
    pub fn metadata(&self) -> &DirectoryAuthority {
        &self.metadata
    }
    pub fn wal_header_bytes(&self) -> u64 {
        self.wal_header_bytes
    }
    pub fn wal_size(&mut self) -> Result<u64> {
        let manifest = self.metadata.current();
        self.fs
            .open_file(StorageFile::Wal(manifest.wal.generation.get()))?
            .seek(SeekFrom::End(0))
            .map_err(|_| io_error())
    }
}
pub(super) fn verify_file<F: StorageFs>(
    fs: &mut F,
    path: StorageFile,
    expected: &str,
) -> Result<u64> {
    use sha2::{Digest, Sha256};
    let mut file = fs.open_readonly(path)?;
    let mut hash = Sha256::new();
    let mut bytes = 0u64;
    let mut buffer = [0; 8192];
    loop {
        let length = match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(io_error()),
        };
        bytes = bytes
            .checked_add(length as u64)
            .ok_or_else(super::authority::corrupt)?;
        hash.update(&buffer[..length]);
    }
    if format!("{:x}", hash.finalize()) != expected {
        return Err(super::authority::corrupt());
    }
    Ok(bytes)
}
