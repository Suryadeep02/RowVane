use super::*;
use crate::{Error, Result, durable::Id};
#[cfg(unix)]
use std::path::Path;
#[derive(Clone, Debug)]
pub struct BackupLimits {
    pub max_entries: usize,
    pub max_depth: usize,
    pub max_path_bytes: usize,
    pub max_total_bytes: u64,
    pub max_staged_bytes: u64,
}
impl Default for BackupLimits {
    fn default() -> Self {
        Self {
            max_entries: 100_000,
            max_depth: 32,
            max_path_bytes: 4096,
            max_total_bytes: 1u64 << 40,
            max_staged_bytes: 256 * 1_048_576,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackupReport {
    pub instance_id: Id,
    pub commit: u64,
    pub files: u64,
    pub directories: u64,
    pub bytes: u64,
    pub logical_sha256: String,
    pub derived_sha256: String,
    pub index_sha256: String,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackupPoint {
    TargetPrepared,
    FilesCopied,
    IndexSynchronized,
    HistoryVerified,
    IndexVerified,
    DependenciesSynchronized,
    CompletionWritten,
    CompletionSynchronized,
    CompletionVerified,
    CompletionReplaced,
    RootSynchronized,
    ParentSynchronized,
}
#[cfg(unix)]
impl ColdSource<NativeFs> {
    pub fn backup_to(self, path: impl AsRef<Path>, limits: BackupLimits) -> Result<BackupReport> {
        self.backup_to_observed(path, limits, |_| {})
    }
    pub fn backup_to_observed(
        self,
        path: impl AsRef<Path>,
        limits: BackupLimits,
        mut observe: impl FnMut(BackupPoint),
    ) -> Result<BackupReport> {
        let key = self.key.clone();
        let (directory, report, recovery) = self.into_backup_parts();
        let mut io =
            native::NativeCopyIo::new(directory.fs.root_path(), path.as_ref())?.with_key(key);
        let _source_guard = directory;
        copy::copy_package_observed(&mut io, &report, &recovery, &limits, &mut observe)
    }
}
#[cfg(unix)]
pub use copy::{
    inspect_backup, inspect_backup_with_options, verify_backup, verify_backup_with_options,
};

pub(super) mod format;
mod path;

fn resource() -> Error {
    Error::new(
        "BACKUP_RESOURCE_LIMIT",
        "backup tree, record or workspace exceeds configured bounds",
    )
}

mod copy;
#[cfg(unix)]
mod native;

#[cfg(all(test, unix))]
mod fault_tests;

#[cfg(unix)]
mod restore;
#[cfg(unix)]
pub use restore::{RestoreReport, restore_backup, restore_backup_observed};

#[cfg(all(test, unix))]
mod restore_fault_tests;

#[cfg(all(test, unix))]
mod model_tests;
