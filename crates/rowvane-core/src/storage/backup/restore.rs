use super::*;
use super::{
    copy::{self, CopyIo, Side},
    native::NativeCopyIo,
    path::BackupPath,
};
use crate::{
    checkpoint::{CheckpointBudget, measure_checkpoint},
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
) -> Result<()> {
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
    if readback != bytes || sha != format!("{:x}", hash.finalize()) {
        return Err(corrupt());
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
    let mut source = NativeCopyIo::for_package(package.as_ref())?;
    let package_path = source.package_path().to_path_buf();
    let target_fs = NativeFs::new(destination.as_ref())?;
    let destination = target_fs.root_path().to_path_buf();
    if destination.starts_with(&package_path) || package_path.starts_with(&destination) {
        return Err(Error::new(
            "BACKUP_PATH_OVERLAP",
            "restore destination and immutable package must be disjoint",
        ));
    }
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
    let counts = copy::copy_tree(io, &limits, |io, path, entry, _| {
        if entry.kind == StorageEntryKind::Directory {
            return Ok(());
        }
        match path.as_str() {
            "LOCK" => copy_lock(io, path, entry.bytes, &mut target.fs),
            "RESTORE_REQUIRED" => Ok(()), // prior guard stays in the package
            _ => {
                copy::copy_file(io, path, entry.bytes)?;
                Ok(())
            }
        }
    })?;
    if counts.files != backup.files
        || counts.directories != backup.directories
        || counts.bytes != backup.bytes
    {
        return Err(corrupt());
    }
    observe(RestorePoint::FilesCopied);
    let store = target.recover(options.clone())?;
    observe(RestorePoint::Recovered);
    if store.lifecycle() != StoreLifecycle::ReconciliationRequired
        || store.restore_status() != Some(&status)
        || store.published_commit() != backup.commit
    {
        return Err(corrupt());
    }
    let actual = measure_checkpoint(
        &backup.instance_id,
        &store.state,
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
