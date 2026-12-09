use super::{
    GatewayDirectory,
    cold::{
        copy_restored_files, create_child, existing_file, open_at, owner_directory, owner_file,
    },
    contains_directory,
    workspace_backup::{WorkspaceBackup, remaining_limits, verify_workspace_backup},
};
use crate::startup_config::{StartupConfig, config_path};
use rowvane_core::{
    Error, Result, canonical,
    storage::{BackupLimits, ColdSource, StoreOptions, restore_backup},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    ffi::CString,
    io::{Read, Write},
    os::{fd::AsRawFd, unix::ffi::OsStrExt},
    path::{Path, PathBuf},
};

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceRestore {
    kind: String,
    format_version: String,
    pub(super) backup: WorkspaceBackup,
    pub(super) reconciliation_required: bool,
}

impl WorkspaceRestore {
    pub(super) fn has_bound_package(&self) -> bool {
        self.format_version == "2"
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum WorkspaceRestorePoint {
    GuardSynchronized,
    EngineRestored,
    GatewaySynchronized,
    Published,
}

pub(super) const GATEWAY_GUARD: &std::ffi::CStr = c"RESTORE_REQUIRED";
const ENGINE_PAIR_GUARD: &std::ffi::CStr = c"WORKSPACE_RESTORE_REQUIRED";

pub(crate) fn workspace_restore_marker(
    data: &Path,
    gateway: Option<&GatewayDirectory>,
) -> std::io::Result<Option<WorkspaceRestore>> {
    let data = match data.canonicalize() {
        Ok(data) => data,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let Some(parent) = data.parent() else {
        return Ok(None);
    };
    let invalid = |message| std::io::Error::new(std::io::ErrorKind::InvalidInput, message);
    if let Some(gateway_parent) = gateway.and_then(|directory| directory.path.parent())
        && gateway_parent != parent
        && (marker_exists(&gateway_parent.join("WORKSPACE_RESTORE_PENDING"))?
            || marker_exists(&gateway_parent.join("WORKSPACE_RESTORE"))?)
    {
        return Err(invalid("paired restoration requires its engine directory"));
    }
    let pending = marker_exists(&parent.join("WORKSPACE_RESTORE_PENDING"))?;
    let complete = marker_exists(&parent.join("WORKSPACE_RESTORE"))?;
    let paired_engine =
        marker_exists(&data.join(ENGINE_PAIR_GUARD.to_str().expect("fixed guard")))?;
    if !pending && !complete {
        if paired_engine {
            return Err(invalid("paired restore marker is missing"));
        }
        return Ok(None);
    }
    if pending {
        return Err(invalid("paired workspace restore is incomplete"));
    }
    let workspace = GatewayDirectory::open(parent)?;
    owner_directory(&workspace).map_err(|_| invalid("paired restore root is not owner-only"))?;
    let expected_engine = workspace.path.join("engine");
    let expected_gateway = workspace.path.join("gateway");
    let Some(gateway) = gateway else {
        return Err(invalid("paired restoration requires its gateway directory"));
    };
    if expected_engine != data || expected_gateway != gateway.path || !paired_engine {
        return Err(invalid(
            "paired restoration requires its engine and gateway directories",
        ));
    }
    let mut bytes = Vec::new();
    existing_file(&workspace, c"WORKSPACE_RESTORE", libc::O_RDONLY)?
        .take(64 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 64 * 1024 {
        return Err(invalid("paired restore marker exceeds its byte limit"));
    }
    let raw =
        std::str::from_utf8(&bytes).map_err(|_| invalid("paired restore marker is invalid"))?;
    let value =
        canonical::parse_json(raw).map_err(|_| invalid("paired restore marker is invalid"))?;
    if canonical::encode(&value).map_err(|_| invalid("paired restore marker is invalid"))? != bytes
    {
        return Err(invalid("paired restore marker is invalid"));
    }
    let marker: WorkspaceRestore =
        serde_json::from_value(value).map_err(|_| invalid("paired restore marker is invalid"))?;
    if marker.kind != "rowvane_workspace_restore"
        || !matches!(marker.format_version.as_str(), "1" | "2")
        || !marker.backup.supported_format()
        || !marker.reconciliation_required
    {
        return Err(invalid("paired restore marker is invalid"));
    }
    let binding = marker.has_bound_package().then(|| marker_digest(&bytes));
    let binding = binding.as_deref().unwrap_or_default().as_bytes();
    let engine = GatewayDirectory::open(&data)?;
    verify_child_guard(&engine, ENGINE_PAIR_GUARD, binding)?;
    verify_child_guard(gateway, GATEWAY_GUARD, binding)?;
    workspace.verify()?;
    gateway.verify()?;
    Ok(Some(marker))
}

fn marker_digest(encoded: &[u8]) -> String {
    format!("{:x}", Sha256::digest(encoded))
}

fn verify_child_guard(
    directory: &GatewayDirectory,
    name: &std::ffi::CStr,
    binding: &[u8],
) -> std::io::Result<()> {
    let mut observed = Vec::new();
    existing_file(directory, name, libc::O_RDONLY)?
        .take(binding.len() as u64 + 1)
        .read_to_end(&mut observed)?;
    if binding != observed {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "restore marker does not match its paired directories",
        ));
    }
    directory.verify()
}

fn marker_exists(path: &Path) -> std::io::Result<bool> {
    match path.symlink_metadata() {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(crate) fn restore_workspace(
    package: &Path,
    destination: &Path,
    options: &StoreOptions,
    limits: &BackupLimits,
) -> Result<WorkspaceRestore> {
    restore_workspace_observed(package, destination, options, limits, |_| {})
}

#[derive(Serialize)]
pub(crate) struct PreparedWorkspaceRestore {
    #[serde(flatten)]
    restore: WorkspaceRestore,
    config_path: PathBuf,
}

pub(crate) fn restore_workspace_with_startup(
    package: &Path,
    destination: &Path,
    options: &StoreOptions,
    limits: &BackupLimits,
    startup: &StartupConfig,
) -> Result<PreparedWorkspaceRestore> {
    let (restore, config_path) = restore_workspace_transaction(
        package,
        destination,
        options,
        limits,
        |directory| {
            let path = config_path(&directory.path)?;
            startup.install(directory)?;
            Ok(path)
        },
        |_| {},
    )?;
    Ok(PreparedWorkspaceRestore {
        restore,
        config_path,
    })
}

pub(super) fn restore_workspace_observed(
    package: &Path,
    destination: &Path,
    options: &StoreOptions,
    limits: &BackupLimits,
    observe: impl FnMut(WorkspaceRestorePoint),
) -> Result<WorkspaceRestore> {
    restore_workspace_transaction(package, destination, options, limits, |_| Ok(()), observe)
        .map(|(restore, ())| restore)
}

fn restore_workspace_transaction<T>(
    package: &Path,
    destination: &Path,
    options: &StoreOptions,
    limits: &BackupLimits,
    prepare: impl FnOnce(&GatewayDirectory) -> Result<T>,
    mut observe: impl FnMut(WorkspaceRestorePoint),
) -> Result<(WorkspaceRestore, T)> {
    let package = GatewayDirectory::open(package).map_err(io)?;
    let backup = verify_workspace_backup(&package.path, options, limits)?;
    let package_gateway = GatewayDirectory::open(&package.path.join("gateway")).map_err(io)?;
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let parent = GatewayDirectory::open(parent).map_err(io)?;
    if contains_directory(&package.path, &parent.path).map_err(io)? {
        return Err(overlap());
    }
    let name = CString::new(destination.file_name().ok_or_else(overlap)?.as_bytes())
        .map_err(|_| overlap())?;
    let destination = create_child(&parent, &name)?;
    let report = WorkspaceRestore {
        kind: "rowvane_workspace_restore".into(),
        format_version: "2".into(),
        backup,
        reconciliation_required: true,
    };
    let encoded = canonical::encode(&serde_json::to_value(&report).map_err(|_| corrupt())?)?;
    let binding = marker_digest(&encoded);
    create_guard(&parent, &destination, &encoded)?;
    observe(WorkspaceRestorePoint::GuardSynchronized);

    let data = destination.path.join("engine");
    let engine_report = restore_backup(
        package.path.join("engine"),
        &data,
        options.clone(),
        remaining_limits(limits, &report.backup.gateway)?,
    )?;
    if super::workspace_backup::EngineBackup::from(engine_report.backup) != report.backup.engine {
        return Err(corrupt());
    }
    let engine_dir = GatewayDirectory::open(&data).map_err(io)?;
    let engine = ColdSource::open_with_options(&data, options)?;
    if !engine
        .restore_status()
        .is_some_and(|status| report.backup.engine.matches_restore(status))
    {
        return Err(corrupt());
    }
    synchronize_child_guard(&engine_dir, ENGINE_PAIR_GUARD, binding.as_bytes())?;
    observe(WorkspaceRestorePoint::EngineRestored);
    let gateway = create_child(&destination, c"gateway")?;
    copy_restored_files(
        &package_gateway,
        &gateway,
        &report.backup.gateway.files,
        limits,
    )?;
    synchronize_child_guard(&gateway, GATEWAY_GUARD, binding.as_bytes())?;
    observe(WorkspaceRestorePoint::GatewaySynchronized);
    let prepared = prepare(&destination)?;
    engine_dir.verify().map_err(io)?;
    gateway.verify().map_err(io)?;
    package.verify().map_err(io)?;
    publish_guard(&parent, &destination, &encoded)?;
    observe(WorkspaceRestorePoint::Published);
    Ok((report, prepared))
}

fn synchronize_child_guard(
    directory: &GatewayDirectory,
    name: &std::ffi::CStr,
    binding: &[u8],
) -> Result<()> {
    let mut guard = open_at(directory, name, libc::O_WRONLY | libc::O_CREAT).map_err(io)?;
    owner_file(&guard).map_err(io)?;
    // A backup of a released workspace may carry the prior engine child
    // guard. Replace that staged copy while the new root is still pending.
    guard
        .set_len(0)
        .and_then(|_| guard.write_all(binding))
        .map_err(io)?;
    guard.sync_all().map_err(io)?;
    directory.folder.sync_all().map_err(io)
}

fn create_guard(
    parent: &GatewayDirectory,
    destination: &GatewayDirectory,
    encoded: &[u8],
) -> Result<()> {
    let mut file = open_at(
        destination,
        c"WORKSPACE_RESTORE_PENDING",
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
    )
    .map_err(io)?;
    owner_file(&file).map_err(io)?;
    file.write_all(encoded)
        .and_then(|_| file.sync_all())
        .map_err(io)?;
    destination
        .folder
        .sync_all()
        .and_then(|_| parent.folder.sync_all())
        .map_err(io)
}

fn publish_guard(
    parent: &GatewayDirectory,
    destination: &GatewayDirectory,
    encoded: &[u8],
) -> Result<()> {
    let mut observed = Vec::new();
    let file =
        existing_file(destination, c"WORKSPACE_RESTORE_PENDING", libc::O_RDONLY).map_err(io)?;
    file.take(encoded.len() as u64 + 1)
        .read_to_end(&mut observed)
        .map_err(io)?;
    if observed != encoded {
        return Err(corrupt());
    }
    destination.verify().map_err(io)?;
    parent.verify().map_err(io)?;
    // SAFETY: both fixed names are under the same pinned private directory.
    let renamed = unsafe {
        libc::renameat(
            destination.folder.as_raw_fd(),
            c"WORKSPACE_RESTORE_PENDING".as_ptr(),
            destination.folder.as_raw_fd(),
            c"WORKSPACE_RESTORE".as_ptr(),
        )
    };
    if renamed != 0 {
        return Err(io(std::io::Error::last_os_error()));
    }
    destination
        .folder
        .sync_all()
        .and_then(|_| parent.folder.sync_all())
        .map_err(|_| {
            Error::new(
                "RESTORE_OUTCOME_UNKNOWN",
                "workspace restore completion may have survived; inspect the guarded destination",
            )
        })
}

fn corrupt() -> Error {
    Error::new(
        "CORRUPT_WORKSPACE_RESTORE",
        "restored components do not match the paired backup",
    )
}
fn overlap() -> Error {
    Error::new(
        "BACKUP_PATH_OVERLAP",
        "restore needs a new destination outside the workspace backup",
    )
}
fn io(_error: std::io::Error) -> Error {
    Error::new(
        "WORKSPACE_RESTORE_IO",
        "could not write or synchronize the guarded workspace",
    )
}
