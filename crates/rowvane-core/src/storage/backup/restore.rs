use super::*;
use super::{
    copy::{self, CopyIo, Side},
    native::NativeCopyIo,
    path::BackupPath,
};
use crate::{
    checkpoint::{CheckpointBudget, write_checkpoint_with_root},
    journal::JournalIo,
};
use std::io::{Read, Seek, SeekFrom, Write};
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RestoreReport {
    pub backup: BackupReport,
    pub recovered_commit: u64,
    pub repaired_tail_bytes: u64,
    pub reconciliation_required: bool,
}
fn corrupt() -> Error {
    Error::new(
        "CORRUPT_BACKUP",
        "restored files/history do not match the verified package",
    )
}
fn io_error() -> Error {
    Error::new(
        "RESTORE_IO",
        "restore failed; preserve the marked target and original package",
    )
}
fn copy_lock<I: CopyIo, F: StorageFs>(
    io: &mut I,
    path: &BackupPath,
    bytes: u64,
    target: &mut F,
) -> Result<String> {
    // Write only the inode already held by the restore coordinator. Replacing
    // LOCK would separate the process guard from the installed directory.
    let mut reader = io.read(Side::Source, path)?;
    let mut file = target.open_file(StorageFile::Lock)?;
    file.seek(SeekFrom::Start(0)).map_err(|_| io_error())?;
    file.set_len(0).map_err(|_| io_error())?;
    let mut buffer = [0; 8192];
    let mut length = 0u64;
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    loop {
        let n = match reader.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(io_error()),
        };
        length = length.checked_add(n as u64).ok_or_else(resource)?;
        if length > bytes {
            return Err(corrupt());
        }
        file.write_all(&buffer[..n]).map_err(|_| io_error())?;
        hash.update(&buffer[..n]);
    }
    if length != bytes {
        return Err(corrupt());
    }
    file.sync_all().map_err(|_| io_error())?;
    drop(file);
    let (readback, sha) = copy::hash_file(io.read(Side::Data, path)?, bytes)?;
    let expected = format!("{:x}", hash.finalize());
    if readback != bytes || sha != expected {
        return Err(corrupt());
    }
    Ok(expected)
}
fn reject_engine_ancestors(destination: &Path) -> Result<()> {
    fn present(path: &Path) -> Result<bool> {
        match std::fs::symlink_metadata(path) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(_) => Err(io_error()),
        }
    }
    for ancestor in destination.ancestors().skip(1) {
        if present(&ancestor.join("IDENTITY"))? && present(&ancestor.join("LOCK"))? {
            return Err(Error::new(
                "BACKUP_PATH_OVERLAP",
                "restore destination is inside a recognizable engine root; select a separate new directory",
            ));
        }
    }
    Ok(())
}
pub fn restore_backup(
    package: impl AsRef<Path>,
    destination: impl AsRef<Path>,
    options: StoreOptions,
    limits: BackupLimits,
) -> Result<RestoreReport> {
    restore_backup_observed(package, destination, options, limits, |_| {})
}
pub fn restore_backup_observed(
    package: impl AsRef<Path>,
    destination: impl AsRef<Path>,
    options: StoreOptions,
    limits: BackupLimits,
    mut observe: impl FnMut(RestorePoint),
) -> Result<RestoreReport> {
    options.validate()?;
    let mut source =
        NativeCopyIo::for_package(package.as_ref())?.with_key(options.workspace_key.clone());
    let package_path = source.package_path().to_path_buf();
    let target_fs = NativeFs::new(destination.as_ref())?;
    let destination = target_fs.root_path().to_path_buf();
    if destination.starts_with(&package_path) || package_path.starts_with(&destination) {
        return Err(Error::new(
            "BACKUP_PATH_OVERLAP",
            "restore destination and immutable package must be disjoint",
        ));
    }
    reject_engine_ancestors(&destination)?;
    let backup = copy::verify_package(&mut source, &options.limits, &limits)?;
    observe(RestorePoint::PackageVerified);
    // Keep the package OS guard, release its reconstructed root before the
    // destination is recovered, and never repair the source package.
    let _package_guard = source.release_inspected_state()?;
    let mut io = NativeCopyIo::for_restore(&package_path.join("data"), &destination)?;
    restore_to(&mut io, target_fs, backup, options, limits, &mut observe)
}
pub(super) fn restore_to<I: CopyIo, F: StorageFs>(
    io: &mut I,
    target_fs: F,
    backup: BackupReport,
    options: StoreOptions,
    limits: BackupLimits,
    observe: &mut impl FnMut(RestorePoint),
) -> Result<RestoreReport> {
    let status = RestoreStatus {
        instance_id: backup.instance_id.clone(),
        commit: backup.commit,
        backup_index_sha256: backup.index_sha256.clone(),
        logical_sha256: backup.logical_sha256.clone(),
        derived_sha256: backup.derived_sha256.clone(),
        reconciliation_required: true,
    };
    let mut target = super::super::restoration::RestoreTarget::begin(
        target_fs,
        &status,
        options.limits.max_staged_bytes.min(limits.max_staged_bytes),
        observe,
    )?;
    use super::format::{IndexEntry, read_index};
    let mut source_manifest = None;
    let mut index = io.read_source_index()?;
    let mut index_limits = limits.clone();
    index_limits.max_staged_bytes = limits.max_staged_bytes / 2;
    let mut tree_limits = limits.clone();
    tree_limits.max_staged_bytes = limits.max_staged_bytes - index_limits.max_staged_bytes;
    let mut walk = copy::TreeWalk::new(io, Side::Source, &tree_limits)?;
    let mut directories: Vec<BackupPath> = Vec::new();
    let summary = read_index(
        &mut index,
        &backup.instance_id,
        backup.commit,
        &index_limits,
        |entry| {
            let (path, physical) = walk
                .next(io, Side::Source, &tree_limits)?
                .ok_or_else(corrupt)?;
            while directories.last().is_some_and(|p| {
                !path
                    .as_str()
                    .strip_prefix(p.as_str())
                    .is_some_and(|tail| tail.starts_with('/'))
            }) {
                let dir = directories.pop().expect("directory");
                io.sync_dir(Side::Data, Some(&dir))?;
            }
            match entry {
                IndexEntry::Directory(expected) => {
                    if path != *expected || physical.kind != StorageEntryKind::Directory {
                        return Err(corrupt());
                    }
                    io.create_dir(&path)?;
                    directories.try_reserve(1).map_err(|_| resource())?;
                    directories.push(path);
                }
                IndexEntry::File {
                    path: expected,
                    bytes,
                    sha256,
                } => {
                    if path != *expected
                        || physical.kind != StorageEntryKind::File
                        || physical.bytes != *bytes
                    {
                        return Err(corrupt());
                    }
                    let actual = match path.as_str() {
                        "MANIFEST" => {
                            let reserve = bytes.saturating_mul(16).saturating_add(32768);
                            let next_tree = limits
                                .max_staged_bytes
                                .checked_sub(index_limits.max_staged_bytes)
                                .and_then(|n| n.checked_sub(reserve))
                                .ok_or_else(resource)?;
                            if walk.workspace() > next_tree {
                                return Err(resource());
                            }
                            tree_limits.max_staged_bytes = next_tree;

                            if *bytes
                                > super::super::metadata_codec::MAX_METADATA_PAYLOAD as u64 + 48
                                || bytes.saturating_mul(8)
                                    > limits.max_staged_bytes.min(options.limits.max_staged_bytes)
                            {
                                return Err(resource());
                            }
                            let mut content = Vec::new();
                            content
                                .try_reserve_exact(*bytes as usize)
                                .map_err(|_| resource())?;
                            content.resize(*bytes as usize, 0);
                            let mut reader = io.read(Side::Source, &path)?;
                            reader.read_exact(&mut content).map_err(|_| io_error())?;
                            if reader.read(&mut [0; 1]).map_err(|_| io_error())? != 0 {
                                return Err(corrupt());
                            }
                            let hash = super::super::authority::hash(&content);
                            source_manifest =
                                Some(decode_metadata(&content, MetadataKind::Manifest)?);
                            hash
                        }
                        "LOCK" => copy_lock(io, &path, *bytes, &mut target.fs)?,
                        "RESTORE_REQUIRED" => {
                            let (n, sha) = copy::hash_file(io.read(Side::Source, &path)?, *bytes)?;
                            if n != *bytes {
                                return Err(corrupt());
                            }
                            sha
                        }
                        _ => copy::copy_file(io, &path, *bytes)?,
                    };
                    if actual != *sha256 {
                        return Err(corrupt());
                    }
                }
            }
            Ok(())
        },
    )?;
    if walk.next(io, Side::Source, &tree_limits)?.is_some()
        || summary.index_sha256 != backup.index_sha256
        || summary.files != backup.files
        || summary.directories != backup.directories
        || summary.bytes != backup.bytes
    {
        return Err(corrupt());
    }
    while let Some(dir) = directories.pop() {
        io.sync_dir(Side::Data, Some(&dir))?;
    }
    io.sync_dir(Side::Data, None)?;
    let source_manifest = source_manifest.ok_or_else(corrupt)?;
    let marker = super::super::restoration::encode_marker(
        &status,
        options.limits.max_staged_bytes.min(limits.max_staged_bytes),
    )?;
    let manifest = MetadataRecord::ManifestV4(RestoreManifest {
        format_version: crate::durable::DecimalU64::new(4),
        semantic_version: crate::durable::DecimalU64::new(1),
        instance_id: backup.instance_id.clone(),
        source_manifest: Box::new(source_manifest.base_manifest().clone()),
        restore_marker_sha256: super::super::authority::hash(&marker),
    });
    let manifest =
        super::super::authority::authenticate_manifest(manifest, options.workspace_key.as_deref())?;
    let bytes = encode_metadata(&manifest)?;
    let mut file = target.fs.create_file(StorageFile::Manifest)?;
    file.write_all(&bytes).map_err(|_| io_error())?;
    file.sync_all().map_err(|_| io_error())?;
    drop(file);
    target.fs.sync_dir(StorageDir::Root)?;
    observe(RestorePoint::FilesCopied);
    let store = target.recover(options.clone())?;
    observe(RestorePoint::Recovered);
    if store.lifecycle() != StoreLifecycle::ReconciliationRequired
        || store.restore_status() != Some(&status)
        || store.published_commit() != backup.commit
    {
        return Err(corrupt());
    }
    let actual = write_checkpoint_with_root(
        &mut std::io::sink(),
        &backup.instance_id,
        &store.state,
        store.segment_root.as_ref(),
        CheckpointBudget {
            max_staged_bytes: options
                .limits
                .max_staged_bytes
                .min(limits.max_staged_bytes)
                .saturating_sub(8192),
        },
    )?;
    if actual.logical_sha256 != backup.logical_sha256
        || actual.derived_sha256 != backup.derived_sha256
    {
        return Err(corrupt());
    }
    let repaired_tail_bytes = store.recovery_report().repaired_tail_bytes;
    observe(RestorePoint::Verified);
    drop(store);
    Ok(RestoreReport {
        recovered_commit: backup.commit,
        backup,
        repaired_tail_bytes,
        reconciliation_required: true,
    })
}
