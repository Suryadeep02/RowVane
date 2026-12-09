mod cold;
mod ledger;
pub(crate) mod receipt_file;
mod runtime;
mod workspace_backup;
mod workspace_decisions;
mod workspace_reconcile;
mod workspace_release;
mod workspace_restore;

pub(crate) use cold::{gateway_retention, preflight as preflight_directory};
pub(crate) use ledger::{MIN_SQLITE_VERSION, Receipt, submission_fingerprint};
pub(crate) use runtime::{Gateway, GatewayRoute, GatewayStatus};
pub(crate) use workspace_backup::{
    backup_workspace, inspect_workspace_backup, verify_workspace_backup,
};
pub(crate) use workspace_decisions::{
    MAX_DECISIONS, check_reconciliation_decisions, inspect_reconciliation_decisions,
    prepare_reconciliation_decisions, record_reconciliation_decisions,
};
pub(crate) use workspace_reconcile::{ComparisonPackage, inspect_reconciliation};
pub(crate) use workspace_release::release_workspace;
pub(crate) use workspace_restore::{
    WorkspaceRestore, restore_workspace, restore_workspace_with_startup, workspace_restore_marker,
};

use std::{
    fs::{File, OpenOptions, TryLockError},
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

struct GatewayLock(File);

impl GatewayLock {
    fn acquire(file: File) -> Result<Self, TryLockError> {
        file.try_lock()?;
        Ok(Self(file))
    }
}

impl Drop for GatewayLock {
    fn drop(&mut self) {
        // A child between fork and exec may still share this open file description.
        let _ = self.0.unlock();
    }
}

pub(crate) struct GatewayDirectory {
    pub(crate) path: PathBuf,
    pub(crate) folder: File,
}

impl GatewayDirectory {
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        let folder = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(path)?;
        let directory = Self {
            path: path.canonicalize()?,
            folder,
        };
        directory.verify()?;
        Ok(directory)
    }

    pub(crate) fn verify(&self) -> io::Result<()> {
        let opened = self.folder.metadata()?;
        let named = self.path.symlink_metadata()?;
        if !named.is_dir() || (opened.dev(), opened.ino()) != (named.dev(), named.ino()) {
            return Err(io::Error::other(
                "gateway directory changed after validation",
            ));
        }
        Ok(())
    }
}

pub(crate) fn contains_directory(root: &Path, candidate: &Path) -> io::Result<bool> {
    let root = root.metadata()?;
    for parent in candidate.ancestors() {
        let metadata = parent.metadata()?;
        if (metadata.dev(), metadata.ino()) == (root.dev(), root.ino()) {
            return Ok(true);
        }
    }
    Ok(false)
}
