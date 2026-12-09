use super::{
    GatewayDirectory,
    cold::{
        ClientReceipts, ColdGateway, GatewayCapture, create_child, existing_file,
        inspect_capture_with_receipts, open_at, overlaps, owner_directory, owner_file,
    },
    contains_directory,
    workspace_release::active_backup_directory,
};
use rowvane_core::{
    Error, Result, canonical,
    durable::{DecimalU64, Id},
    storage::{
        BackupLimits, BackupReport, ColdSource, RestoreStatus, StoreOptions,
        inspect_backup_with_options,
    },
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    ffi::CString,
    fs,
    io::{Read, Write},
    os::{fd::AsRawFd, unix::ffi::OsStrExt},
    path::Path,
};

const MAX_MANIFEST_BYTES: u64 = 64 * 1024;
const KIND: &str = "rowvane_workspace_backup";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum WorkspaceBackupPoint {
    GatewayVerified,
    EngineVerified,
    CompletionVerified,
    Published,
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkspaceBackup {
    kind: String,
    format_version: String,
    pub(super) engine: EngineBackup,
    pub(super) gateway: GatewayCapture,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    authentication: Option<rowvane_core::privacy::KeyProof>,
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EngineBackup {
    pub(super) instance_id: Id,
    pub(super) commit: DecimalU64,
    bytes: DecimalU64,
    files: DecimalU64,
    directories: DecimalU64,
    pub(super) logical_sha256: String,
    pub(super) derived_sha256: String,
    pub(super) index_sha256: String,
}

impl WorkspaceBackup {
    fn instance_bytes(&self) -> [u8; 16] {
        u128::from_str_radix(&self.engine.instance_id.as_str().replace('-', ""), 16)
            .expect("validated workspace ID")
            .to_be_bytes()
    }

    fn binding(&self) -> Result<[u8; 32]> {
        let mut unsigned = serde_json::to_value(self).map_err(|_| corrupt())?;
        unsigned
            .as_object_mut()
            .ok_or_else(corrupt)?
            .remove("authentication");
        let mut digest = Sha256::new();
        digest.update(b"rowvane coordinated backup completion v1\0");
        digest.update(canonical::encode(&unsigned)?);
        Ok(digest.finalize().into())
    }

    fn verify_authentication(&self, recovery: &StoreOptions) -> Result<()> {
        match (recovery.workspace_key.as_deref(), &self.authentication) {
            (Some(key), Some(proof)) => {
                key.verify_backup(self.instance_bytes(), self.binding()?, proof)
            }
            (None, Some(_)) => Err(Error::new(
                "KEY_REQUIRED",
                "encrypted workspace backup requires its key",
            )),
            (Some(_), None) => Err(Error::new(
                "KEY_AUTHENTICATION",
                "workspace backup has no authenticated completion",
            )),
            (None, None) => Ok(()),
        }
    }

    pub(crate) fn fingerprint(&self) -> Result<String> {
        Ok(format!("{:x}", Sha256::digest(encode(self)?)))
    }

    pub(crate) fn engine_index_sha256(&self) -> &str {
        &self.engine.index_sha256
    }

    pub(super) fn supported_format(&self) -> bool {
        self.kind == KIND
            && matches!(
                (
                    self.format_version.as_str(),
                    self.gateway.authority_epoch.is_some()
                ),
                ("1", false) | ("2", true)
            )
    }
}

impl From<BackupReport> for EngineBackup {
    fn from(report: BackupReport) -> Self {
        Self {
            instance_id: report.instance_id,
            commit: DecimalU64::new(report.commit),
            bytes: DecimalU64::new(report.bytes),
            files: DecimalU64::new(report.files),
            directories: DecimalU64::new(report.directories),
            logical_sha256: report.logical_sha256,
            derived_sha256: report.derived_sha256,
            index_sha256: report.index_sha256,
        }
    }
}

impl EngineBackup {
    pub(super) fn matches_restore(&self, status: &RestoreStatus) -> bool {
        self.instance_id == status.instance_id
            && self.commit.get() == status.commit
            && self.index_sha256 == status.backup_index_sha256
            && self.logical_sha256 == status.logical_sha256
            && self.derived_sha256 == status.derived_sha256
    }
}

pub(crate) fn backup_workspace(
    data: &Path,
    gateway: &Path,
    destination: &Path,
    recovery: &StoreOptions,
    limits: &BackupLimits,
) -> Result<WorkspaceBackup> {
    backup_workspace_observed(data, gateway, destination, recovery, limits, |_| {})
}

pub(super) fn backup_workspace_observed(
    data: &Path,
    gateway: &Path,
    destination: &Path,
    recovery: &StoreOptions,
    limits: &BackupLimits,
    mut observe: impl FnMut(WorkspaceBackupPoint),
) -> Result<WorkspaceBackup> {
    let engine = ColdSource::open_with_options(data, recovery)?;
    let gateway_root = gateway;
    let active;
    let gateway = if engine.write_authority().is_some() {
        active = active_backup_directory(&engine, gateway)?;
        ColdGateway::lock(&active)?
    } else {
        ColdGateway::lock(gateway)?
    };
    if overlaps(engine.source_path(), gateway.source_path())? {
        return Err(overlap());
    }
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let parent = GatewayDirectory::open(parent).map_err(io)?;
    if contains_directory(engine.source_path(), &parent.path).map_err(io)?
        || contains_directory(gateway_root, &parent.path).map_err(io)?
    {
        return Err(overlap());
    }
    let name = CString::new(destination.file_name().ok_or_else(overlap)?.as_bytes())
        .map_err(|_| overlap())?;
    let package = create_child(&parent, &name)?;
    let engine_path = engine.source_path().to_owned();
    let captured = gateway.capture(&engine, &package.path.join("gateway"), limits)?;
    observe(WorkspaceBackupPoint::GatewayVerified);
    let report = engine.backup_to(
        package.path.join("engine"),
        remaining_limits(limits, &captured)?,
    )?;
    observe(WorkspaceBackupPoint::EngineVerified);
    let mut manifest = WorkspaceBackup {
        kind: KIND.into(),
        format_version: if captured.authority_epoch.is_some() {
            "2"
        } else {
            "1"
        }
        .into(),
        engine: report.into(),
        gateway: captured,
        authentication: None,
    };
    if let Some(key) = &recovery.workspace_key {
        manifest.authentication =
            Some(key.prove_backup(manifest.instance_bytes(), manifest.binding()?)?);
    }
    publish(
        &parent,
        &package,
        &manifest,
        recovery,
        limits,
        &[&engine_path, gateway_root, gateway.source_path()],
        observe,
    )?;
    Ok(manifest)
}

pub(crate) fn verify_workspace_backup(
    package: &Path,
    recovery: &StoreOptions,
    limits: &BackupLimits,
) -> Result<WorkspaceBackup> {
    verify_workspace_backup_protected(package, recovery, limits, &[], None)
        .map(|(backup, _, _)| backup)
}

pub(crate) fn inspect_workspace_backup<T>(
    package: &Path,
    recovery: &StoreOptions,
    limits: &BackupLimits,
    inspect: impl FnOnce(&ColdSource, &WorkspaceBackup) -> Result<T>,
) -> Result<T> {
    checked_workspace_backup(package, recovery, limits, &[], None, inspect)
        .map(|(_, verified)| verified.inspection)
}

pub(super) fn verify_workspace_backup_protected(
    package: &Path,
    recovery: &StoreOptions,
    limits: &BackupLimits,
    protected: &[&Path],
    compare: Option<&EngineBackup>,
) -> Result<(WorkspaceBackup, ClientReceipts, Option<String>)> {
    let (manifest, verified) =
        checked_workspace_backup(package, recovery, limits, protected, compare, |_, _| Ok(()))?;
    Ok((manifest, verified.receipts, verified.content_sha256))
}

fn checked_workspace_backup<T>(
    package: &Path,
    recovery: &StoreOptions,
    limits: &BackupLimits,
    protected: &[&Path],
    compare: Option<&EngineBackup>,
    inspect: impl FnOnce(&ColdSource, &WorkspaceBackup) -> Result<T>,
) -> Result<(WorkspaceBackup, VerifiedComponents<T>)> {
    let package = GatewayDirectory::open(package).map_err(io)?;
    owner_directory(&package)?;
    let manifest = read_completion(&package, c"COMPLETE", limits)?;
    let mut members = 0;
    for entry in fs::read_dir(&package.path).map_err(io)? {
        members += 1;
        if members > 3
            || !matches!(
                entry.map_err(io)?.file_name().to_str(),
                Some("engine" | "gateway" | "COMPLETE")
            )
        {
            return Err(corrupt());
        }
    }
    if members != 3 {
        return Err(corrupt());
    }
    let compare_content = compare.is_some_and(|before| {
        before.commit == manifest.engine.commit
            && before.logical_sha256 != manifest.engine.logical_sha256
    });
    let components = verify_components(
        &package,
        &manifest,
        recovery,
        limits,
        protected,
        compare_content,
        inspect,
    )?;
    package.verify().map_err(io)?;
    Ok((manifest, components))
}

struct VerifiedComponents<T> {
    directories: [GatewayDirectory; 2],
    receipts: ClientReceipts,
    content_sha256: Option<String>,
    inspection: T,
}

fn verify_components<T>(
    package: &GatewayDirectory,
    manifest: &WorkspaceBackup,
    recovery: &StoreOptions,
    limits: &BackupLimits,
    protected: &[&Path],
    compare_content: bool,
    inspect: impl FnOnce(&ColdSource, &WorkspaceBackup) -> Result<T>,
) -> Result<VerifiedComponents<T>> {
    manifest.verify_authentication(recovery)?;
    let gateway = GatewayDirectory::open(&package.path.join("gateway")).map_err(io)?;
    let engine = GatewayDirectory::open(&package.path.join("engine")).map_err(io)?;
    let engine_limits = remaining_limits(limits, &manifest.gateway)?;
    let (receipts, content_sha256, inspection) =
        inspect_backup_with_options(&engine.path, recovery, engine_limits, |source, report| {
            let (captured, receipts) = inspect_capture_with_receipts(
                source,
                &gateway,
                manifest.gateway.files.clone(),
                limits,
                protected,
            )?;
            if EngineBackup::from(report) != manifest.engine || captured != manifest.gateway {
                return Err(corrupt());
            }
            Ok((
                receipts,
                compare_content
                    .then(|| source.content_sha256())
                    .transpose()?,
                inspect(source, manifest)?,
            ))
        })?;
    engine.verify().map_err(io)?;
    gateway.verify().map_err(io)?;
    Ok(VerifiedComponents {
        directories: [engine, gateway],
        receipts,
        content_sha256,
        inspection,
    })
}

pub(super) fn remaining_limits(
    limits: &BackupLimits,
    gateway: &GatewayCapture,
) -> Result<BackupLimits> {
    let bytes = gateway
        .files
        .iter()
        .try_fold(0u64, |total, file| total.checked_add(file.bytes.get()))
        .ok_or_else(resource)?;
    let mut remaining = limits.clone();
    remaining.max_total_bytes = remaining
        .max_total_bytes
        .checked_sub(bytes)
        .ok_or_else(resource)?;
    remaining.max_entries = remaining
        .max_entries
        .checked_sub(gateway.files.len())
        .ok_or_else(resource)?;
    Ok(remaining)
}

fn publish(
    parent: &GatewayDirectory,
    package: &GatewayDirectory,
    manifest: &WorkspaceBackup,
    recovery: &StoreOptions,
    limits: &BackupLimits,
    protected: &[&Path],
    mut observe: impl FnMut(WorkspaceBackupPoint),
) -> Result<()> {
    package.verify().map_err(io)?;
    let encoded = encode(manifest)?;
    if encoded.len() as u64 > manifest_limit(limits) {
        return Err(resource());
    }
    let mut pending = open_at(
        package,
        c"COMPLETE.tmp",
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
    )
    .map_err(io)?;
    owner_file(&pending).map_err(io)?;
    pending.write_all(&encoded).map_err(io)?;
    pending.sync_all().map_err(io)?;
    drop(pending);
    if read_completion(package, c"COMPLETE.tmp", limits)? != *manifest {
        return Err(corrupt());
    }
    observe(WorkspaceBackupPoint::CompletionVerified);
    let components = verify_components(
        package,
        manifest,
        recovery,
        limits,
        protected,
        false,
        |_, _| Ok(()),
    )?;
    package.folder.sync_all().map_err(io)?;
    parent.verify().map_err(io)?;
    package.verify().map_err(io)?;
    for component in &components.directories {
        component.verify().map_err(io)?;
    }
    // SAFETY: both fixed names are relative to the same pinned private directory.
    let renamed = unsafe {
        libc::renameat(
            package.folder.as_raw_fd(),
            c"COMPLETE.tmp".as_ptr(),
            package.folder.as_raw_fd(),
            c"COMPLETE".as_ptr(),
        )
    };
    if renamed != 0 {
        return Err(io(std::io::Error::last_os_error()));
    }
    package
        .folder
        .sync_all()
        .and_then(|_| parent.folder.sync_all())
        .map_err(|_| {
            Error::new(
                "BACKUP_OUTCOME_UNKNOWN",
                "workspace completion may have survived; verify the package before retrying",
            )
        })?;
    observe(WorkspaceBackupPoint::Published);
    package.verify().map_err(io)?;
    for component in &components.directories {
        component.verify().map_err(io)?;
    }
    Ok(())
}

fn read_completion(
    package: &GatewayDirectory,
    name: &std::ffi::CStr,
    limits: &BackupLimits,
) -> Result<WorkspaceBackup> {
    let file = existing_file(package, name, libc::O_RDONLY).map_err(|_| corrupt())?;
    let limit = manifest_limit(limits);
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes).map_err(io)?;
    if bytes.len() as u64 > limit {
        return Err(resource());
    }
    let value = canonical::parse_json(std::str::from_utf8(&bytes).map_err(|_| corrupt())?)
        .map_err(|_| corrupt())?;
    let manifest: WorkspaceBackup = serde_json::from_value(value).map_err(|_| corrupt())?;
    if !manifest.supported_format() {
        return Err(Error::new(
            "UNSUPPORTED_WORKSPACE_BACKUP",
            "workspace completion format is not supported",
        ));
    }
    if encode(&manifest)? != bytes {
        return Err(corrupt());
    }
    Ok(manifest)
}

fn encode(report: &WorkspaceBackup) -> Result<Vec<u8>> {
    canonical::encode(&serde_json::to_value(report).map_err(|_| corrupt())?)
}

fn manifest_limit(limits: &BackupLimits) -> u64 {
    MAX_MANIFEST_BYTES.min(limits.max_staged_bytes / 8)
}

fn corrupt() -> Error {
    Error::new(
        "CORRUPT_WORKSPACE_BACKUP",
        "workspace completion and verified components disagree",
    )
}
fn overlap() -> Error {
    Error::new(
        "BACKUP_PATH_OVERLAP",
        "workspace backup needs a new destination outside its input directories",
    )
}
fn io(_error: std::io::Error) -> Error {
    Error::new(
        "WORKSPACE_BACKUP_IO",
        "workspace backup could not read or synchronize its components",
    )
}
fn resource() -> Error {
    Error::new(
        "BACKUP_RESOURCE_LIMIT",
        "workspace backup exceeds its configured resource limit",
    )
}
