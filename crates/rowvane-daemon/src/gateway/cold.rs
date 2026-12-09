use super::{
    GatewayDirectory, GatewayLock, contains_directory,
    ledger::{
        DeliveryState, Ledger, Receipt, check_ledger_presence, check_restore_guard, ledger_paths,
    },
    runtime::{engine_mismatch, verify_engine_position},
};
use crate::session;
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, StableReceipt},
    storage::{BackupLimits, ColdSource},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    ffi::{CStr, CString},
    fs::{self, File},
    io::{self, Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{ffi::OsStrExt, fs::MetadataExt},
    },
    path::Path,
};

const DATABASE: &CStr = c"delivery.sqlite3";
const WAL: &CStr = c"delivery.sqlite3-wal";
pub(super) const RESTORED_DATABASE: &CStr = c"restored.sqlite3";
const RESTORED_WAL: &CStr = c"restored.sqlite3-wal";
const RESTORED_SHM: &CStr = c"restored.sqlite3-shm";
const LOCK: &CStr = c"gateway.lock";
const BUFFER_BYTES: usize = 64 * 1024;

pub(crate) fn preflight(directory: &GatewayDirectory, protected: Option<bool>) -> Result<()> {
    let permission = || Error::new("GATEWAY_STORAGE", "gateway needs private local storage");
    owner_directory(directory).map_err(|_| permission())?;
    let private_file = |name| match existing_file(directory, name, libc::O_RDONLY) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(permission()),
    };
    let _lock = private_file(LOCK)?
        .map(GatewayLock::acquire)
        .transpose()
        .map_err(|error| match error {
            fs::TryLockError::WouldBlock => {
                Error::new("GATEWAY_IN_USE", "gateway ledger is already open")
            }
            fs::TryLockError::Error(_) => permission(),
        })?;
    if let Some(protected) = protected {
        let (path, sidecars) = ledger_paths(directory, protected);
        check_ledger_presence(&path, &sidecars, protected)?;
        check_restore_guard(directory, protected)?;
    }
    for name in [
        DATABASE,
        WAL,
        c"delivery.sqlite3-shm",
        c"delivery.sqlite3-journal",
        RESTORED_DATABASE,
        RESTORED_WAL,
        RESTORED_SHM,
        c"restored.sqlite3-journal",
    ] {
        private_file(name)?;
    }
    directory.verify().map_err(io_error)
}

mod wal;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GatewayFile {
    pub(super) name: String,
    pub(super) bytes: DecimalU64,
    pub(super) sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GatewayClientCut {
    pub(super) slot: u32,
    pub(super) generation: DecimalU64,
    pub(super) active: bool,
    pub(super) high_water: DecimalU64,
    pub(super) submission_id: Option<Id>,
    pub(super) request_sha256: Option<String>,
    pub(super) disposition: Option<String>,
}

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GatewayCapture {
    pub(super) producer_id: Id,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) authority_epoch: Option<Id>,
    pub(super) registration_commit: DecimalU64,
    pub(super) ledger_high_water: DecimalU64,
    pub(super) engine_high_water: DecimalU64,
    pub(super) ledger_receipt: Option<StableReceipt>,
    pub(super) engine_receipt: Option<StableReceipt>,
    pub(super) clients: Vec<GatewayClientCut>,
    pub(super) files: Vec<GatewayFile>,
}

pub(super) struct ColdGateway {
    directory: GatewayDirectory,
    _lock: GatewayLock,
}

impl ColdGateway {
    pub(super) fn source_path(&self) -> &Path {
        &self.directory.path
    }

    pub(super) fn lock(path: &Path) -> Result<Self> {
        let directory = GatewayDirectory::open(path).map_err(io_error)?;
        owner_directory(&directory)?;
        let lock_file = existing_file(&directory, LOCK, libc::O_RDWR).map_err(io_error)?;
        let lock = GatewayLock::acquire(lock_file).map_err(|error| match error {
            fs::TryLockError::WouldBlock => Error::new(
                "GATEWAY_IN_USE",
                "stop the delivery gateway before backing it up",
            ),
            fs::TryLockError::Error(error) => io_error(error),
        })?;
        directory.verify().map_err(io_error)?;
        Ok(Self {
            directory,
            _lock: lock,
        })
    }

    pub(super) fn capture(
        &self,
        engine: &ColdSource,
        destination: &Path,
        limits: &BackupLimits,
    ) -> Result<GatewayCapture> {
        if overlaps(engine.source_path(), &self.directory.path)? {
            return Err(Error::new(
                "BACKUP_PATH_OVERLAP",
                "engine and gateway require separate source directories",
            ));
        }
        let parent = destination
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = GatewayDirectory::open(parent).map_err(io_error)?;
        if contains_directory(engine.source_path(), &parent.path).map_err(io_error)?
            || contains_directory(&self.directory.path, &parent.path).map_err(io_error)?
        {
            return Err(Error::new(
                "BACKUP_PATH_OVERLAP",
                "gateway capture destination lies inside an input directory",
            ));
        }
        let name = CString::new(destination.file_name().ok_or_else(path_error)?.as_bytes())
            .map_err(|_| path_error())?;
        let destination = create_child(&parent, &name)?;
        let files = copy_files(&self.directory, &destination, limits)?;
        let mut protected = vec![self.directory.path.as_path()];
        if engine.write_authority().is_some() {
            protected.push(self.directory.path.parent().ok_or_else(path_error)?);
        }
        inspect_capture(engine, &destination, files, limits, &protected)
    }
}

pub(super) fn inspect_capture(
    engine: &ColdSource,
    captured: &GatewayDirectory,
    files: Vec<GatewayFile>,
    limits: &BackupLimits,
    protected: &[&Path],
) -> Result<GatewayCapture> {
    inspect_capture_with_receipts(engine, captured, files, limits, protected)
        .map(|(capture, _)| capture)
}

pub(super) type ClientReceipts = BTreeMap<u32, Receipt>;

#[derive(Serialize)]
pub(crate) struct GatewayRetention {
    body_count: i64,
    stored_body_bytes: i64,
    database_and_wal_bytes: u64,
}

pub(crate) fn gateway_retention(
    engine: &ColdSource,
    path: &Path,
    limits: &BackupLimits,
) -> Result<GatewayRetention> {
    if engine.restore_status().is_some() && engine.write_authority().is_none() {
        return Err(Error::new(
            "RECONCILIATION_REQUIRED",
            "inspect the restored gateway through workspace recovery",
        ));
    }
    let active;
    let path = if engine.write_authority().is_some() {
        active = super::workspace_release::active_backup_directory(engine, path)?;
        active.as_path()
    } else {
        path
    };
    if overlaps(engine.source_path(), path)? {
        return Err(Error::new(
            "BACKUP_PATH_OVERLAP",
            "engine and gateway require separate source directories",
        ));
    }
    let gateway = ColdGateway::lock(path)?;
    let scratch = Scratch::new(&[engine.source_path(), gateway.source_path()])?;
    let files = copy_files(&gateway.directory, &scratch.0, limits)?;
    let (ledger, _, _) = open_inspection_ledger(engine, &scratch.0, limits)?;
    let (body_count, stored_body_bytes) = ledger.retention_usage()?;
    Ok(GatewayRetention {
        body_count,
        stored_body_bytes,
        database_and_wal_bytes: files.iter().map(|file| file.bytes.get()).sum(),
    })
}

pub(super) fn inspect_capture_with_receipts(
    engine: &ColdSource,
    captured: &GatewayDirectory,
    files: Vec<GatewayFile>,
    limits: &BackupLimits,
    protected: &[&Path],
) -> Result<(GatewayCapture, ClientReceipts)> {
    owner_directory(captured)?;
    let mut count = 0;
    for entry in fs::read_dir(&captured.path).map_err(io_error)? {
        count += 1;
        let entry = entry.map_err(io_error)?;
        if count > files.len()
            || !matches!(
                entry.file_name().to_str(),
                Some("delivery.sqlite3" | "delivery.sqlite3-wal")
            )
        {
            return Err(Error::new(
                "CORRUPT_GATEWAY_BACKUP",
                "captured gateway has an unexpected member",
            ));
        }
    }
    if count != files.len() {
        return Err(Error::new(
            "CORRUPT_GATEWAY_BACKUP",
            "captured gateway is missing a member",
        ));
    }
    let mut protected = protected.to_vec();
    protected.extend([
        engine.source_path(),
        captured.path.parent().ok_or_else(path_error)?,
    ]);
    let scratch = Scratch::new(&protected)?;
    let recovered = &scratch.0;
    copy_expected(captured, recovered, &files, limits)?;
    let (ledger, position, engine_status) = open_inspection_ledger(engine, recovered, limits)?;
    let registration = position.registration_commit.ok_or_else(engine_mismatch)?;
    let (clients, receipts) = client_observations(&ledger)?;
    Ok((
        GatewayCapture {
            producer_id: position.producer,
            authority_epoch: ledger.authority_epoch().cloned(),
            registration_commit: DecimalU64::new(registration),
            ledger_high_water: DecimalU64::new(position.high_water),
            engine_high_water: DecimalU64::new(engine_status.high_water_sequence),
            ledger_receipt: position.last_receipt,
            engine_receipt: engine_status.latest_receipt,
            clients,
            files,
        },
        receipts,
    ))
}

fn open_inspection_ledger(
    engine: &ColdSource,
    recovered: &GatewayDirectory,
    limits: &BackupLimits,
) -> Result<(
    Ledger,
    super::ledger::EnginePosition,
    rowvane_core::durable::ProducerStatus,
)> {
    let mut registered = engine
        .producer_inventory()
        .filter(|entry| entry.gateway_managed);
    let producer = registered.next().ok_or_else(engine_mismatch)?.producer_id;
    if registered.next().is_some() {
        return Err(engine_mismatch());
    }
    let engine_status = engine.producer_status(producer)?;
    let ledger = if let Some(authority) = engine.write_authority() {
        Ledger::open_reconciled(
            recovered,
            engine.instance_id(),
            producer,
            authority,
            Some(limits.max_staged_bytes),
            engine.workspace_key().cloned(),
        )?
    } else {
        Ledger::open_for_key(
            recovered,
            engine.instance_id(),
            Some(producer),
            Some(limits.max_staged_bytes),
            engine.workspace_key().cloned(),
        )?
    };
    let position = ledger.producer_position()?;
    verify_engine_position(&ledger, &position, &engine_status)?;
    Ok((ledger, position, engine_status))
}

pub(super) fn client_observations(
    ledger: &Ledger,
) -> Result<(Vec<GatewayClientCut>, ClientReceipts)> {
    let mut receipts = BTreeMap::new();
    let clients = ledger
        .client_slots()?
        .into_iter()
        .map(|(entry, latest)| {
            if let Some(receipt) = latest
                .as_ref()
                .and_then(|delivery| delivery.receipt.clone())
            {
                receipts.insert(entry.client.key.slot, receipt);
            }
            GatewayClientCut {
                slot: entry.client.key.slot,
                generation: DecimalU64::new(entry.client.key.generation),
                active: entry.retirement_id.is_none(),
                high_water: DecimalU64::new(entry.client.high_water),
                submission_id: latest
                    .as_ref()
                    .map(|delivery| delivery.submission.id.clone()),
                request_sha256: latest
                    .as_ref()
                    .map(|delivery| delivery.submission.sha256.clone()),
                disposition: latest.as_ref().map(|delivery| {
                    match (&delivery.state, &delivery.receipt) {
                        (DeliveryState::Accepted, _) => "accepted",
                        (DeliveryState::Assigned, _) => "assigned",
                        (DeliveryState::Fenced, _) => "fenced",
                        (DeliveryState::Acknowledged, _) => "acknowledged",
                        (DeliveryState::Terminal, Some(Receipt::Committed(_))) => "committed",
                        (DeliveryState::Terminal, _) => "rejected",
                    }
                    .into()
                }),
            }
        })
        .collect();
    Ok((clients, receipts))
}

pub(super) fn overlaps(left: &Path, right: &Path) -> Result<bool> {
    Ok(contains_directory(left, right).map_err(io_error)?
        || contains_directory(right, left).map_err(io_error)?)
}

pub(super) fn copy_expected(
    source: &GatewayDirectory,
    target: &GatewayDirectory,
    expected: &[GatewayFile],
    limits: &BackupLimits,
) -> Result<Vec<GatewayFile>> {
    copy_expected_named(source, target, expected, limits, [DATABASE, WAL])
}

pub(super) fn copy_restored_files(
    source: &GatewayDirectory,
    target: &GatewayDirectory,
    expected: &[GatewayFile],
    limits: &BackupLimits,
) -> Result<()> {
    copy_expected_named(
        source,
        target,
        expected,
        limits,
        [RESTORED_DATABASE, RESTORED_WAL],
    )?;
    Ok(())
}

fn copy_expected_named(
    source: &GatewayDirectory,
    target: &GatewayDirectory,
    expected: &[GatewayFile],
    limits: &BackupLimits,
    target_names: [&CStr; 2],
) -> Result<Vec<GatewayFile>> {
    let mut bytes = 0u64;
    if expected.is_empty() || expected.len() > limits.max_entries {
        return Err(path_error());
    }
    for (index, file) in expected.iter().enumerate() {
        expected_member(source, index, file, [DATABASE, WAL])?;
        bytes = bytes.checked_add(file.bytes.get()).ok_or_else(resource)?;
    }
    if bytes > limits.max_total_bytes {
        return Err(resource());
    }
    let mut limits = limits.clone();
    limits.max_total_bytes = bytes;
    let copied = copy_files_named(source, target, &limits, target_names)?;
    if copied != expected {
        return Err(corrupt_member());
    }
    Ok(copied)
}

pub(super) fn verify_guarded_files(
    directory: &GatewayDirectory,
    expected: &[GatewayFile],
) -> Result<()> {
    if !(1..=2).contains(&expected.len()) {
        return Err(corrupt_member());
    }
    let limit = BackupLimits::default().max_total_bytes;
    let mut remaining = limit;
    for (index, file) in expected.iter().enumerate() {
        let input = expected_member(directory, index, file, [RESTORED_DATABASE, RESTORED_WAL])?;
        remaining = remaining
            .checked_sub(file.bytes.get())
            .ok_or_else(resource)?;
        if transfer(input, &mut io::sink(), file.bytes.get())? != file.sha256 {
            return Err(corrupt_member());
        }
    }
    if expected.len() == 1 {
        match existing_file(directory, RESTORED_WAL, libc::O_RDONLY) {
            Ok(file) if file.metadata().map_err(io_error)?.len() == 0 => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            _ => return Err(corrupt_member()),
        }
    }
    match existing_file(directory, c"restored.sqlite3-journal", libc::O_RDONLY) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        _ => return Err(corrupt_member()),
    }
    // The manifest verifies the authoritative WAL bytes. SQLite can rebuild
    // its local index, including after a crash while first creating the index.
    match existing_file(directory, RESTORED_SHM, libc::O_RDONLY) {
        Ok(_index) => {
            // SAFETY: the fixed name is inside the pinned, locked gateway directory.
            if unsafe { libc::unlinkat(directory.folder.as_raw_fd(), RESTORED_SHM.as_ptr(), 0) }
                != 0
            {
                return Err(io_error(io::Error::last_os_error()));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_error(error)),
    }
    directory.verify().map_err(io_error)
}

fn expected_member(
    directory: &GatewayDirectory,
    index: usize,
    file: &GatewayFile,
    names: [&CStr; 2],
) -> Result<File> {
    let name = [DATABASE, WAL].get(index).ok_or_else(path_error)?;
    let input = existing_file(directory, names[index], libc::O_RDONLY).map_err(io_error)?;
    if file.name.as_bytes() != name.to_bytes()
        || input.metadata().map_err(io_error)?.len() != file.bytes.get()
    {
        return Err(corrupt_member());
    }
    Ok(input)
}

fn corrupt_member() -> Error {
    Error::new(
        "CORRUPT_GATEWAY_BACKUP",
        "captured gateway member does not match its manifest",
    )
}

pub(super) fn copy_files(
    source: &GatewayDirectory,
    target: &GatewayDirectory,
    limits: &BackupLimits,
) -> Result<Vec<GatewayFile>> {
    copy_files_named(source, target, limits, [DATABASE, WAL])
}

fn copy_files_named(
    source: &GatewayDirectory,
    target: &GatewayDirectory,
    limits: &BackupLimits,
    target_names: [&CStr; 2],
) -> Result<Vec<GatewayFile>> {
    source.verify().map_err(io_error)?;
    target.verify().map_err(io_error)?;
    if limits.max_staged_bytes < BUFFER_BYTES as u64 {
        return Err(resource());
    }
    wal::verify_source(source, limits.max_total_bytes)?;
    match existing_file(source, c"delivery.sqlite3-journal", libc::O_RDONLY) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_error(error)),
        Ok(_) => {
            return Err(Error::new(
                "GATEWAY_FORMAT",
                "unexpected rollback journal in a WAL-mode gateway",
            ));
        }
    }
    let mut remaining = limits.max_total_bytes;
    let mut members = Vec::new();
    for (name, target_name) in [DATABASE, WAL].into_iter().zip(target_names) {
        let source_file = match existing_file(source, name, libc::O_RDONLY) {
            Ok(file) => file,
            Err(error) if name == WAL && error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(io_error(error)),
        };
        let length = source_file.metadata().map_err(io_error)?.len();
        remaining = remaining.checked_sub(length).ok_or_else(resource)?;
        if members.len() == limits.max_entries {
            return Err(resource());
        }
        let mut output = open_at(
            target,
            target_name,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
        )
        .map_err(io_error)?;
        owner_file(&output).map_err(io_error)?;
        let copied = transfer(source_file, &mut output, length)?;
        output.sync_all().map_err(io_error)?;
        let verified = transfer(
            existing_file(target, target_name, libc::O_RDONLY).map_err(io_error)?,
            &mut io::sink(),
            length,
        )?;
        if copied != verified {
            return Err(Error::new(
                "CORRUPT_GATEWAY_BACKUP",
                "gateway member failed checksum readback",
            ));
        }
        members.push(GatewayFile {
            name: name.to_str().expect("fixed gateway file name").into(),
            bytes: DecimalU64::new(length),
            sha256: copied,
        });
    }
    source.verify().map_err(io_error)?;
    target.verify().map_err(io_error)?;
    target.folder.sync_all().map_err(io_error)?;
    Ok(members)
}

fn transfer(mut input: File, output: &mut impl Write, length: u64) -> Result<String> {
    let mut buffer = [0; BUFFER_BYTES];
    let mut sha = Sha256::new();
    let mut remaining = length;
    while remaining > 0 {
        let amount = remaining.min(BUFFER_BYTES as u64) as usize;
        input.read_exact(&mut buffer[..amount]).map_err(io_error)?;
        output.write_all(&buffer[..amount]).map_err(io_error)?;
        sha.update(&buffer[..amount]);
        remaining -= amount as u64;
    }
    if input.read(&mut buffer[..1]).map_err(io_error)? != 0 {
        return Err(path_error());
    }
    Ok(format!("{:x}", sha.finalize()))
}

pub(super) fn owner_directory(directory: &GatewayDirectory) -> Result<()> {
    if !session::private(&directory.folder.metadata().map_err(io_error)?, 0o700) {
        return Err(path_error());
    }
    session::require_no_extended_acl(&directory.folder).map_err(io_error)
}

pub(super) fn owner_file(file: &File) -> io::Result<()> {
    let meta = file.metadata()?;
    if !meta.is_file() || meta.nlink() != 1 || !session::private(&meta, 0o600) {
        return Err(io::Error::other(
            "gateway backup member is not a private regular file",
        ));
    }
    session::require_no_extended_acl(file)
}

pub(super) fn existing_file(
    directory: &GatewayDirectory,
    name: &CStr,
    flags: libc::c_int,
) -> io::Result<File> {
    let file = open_at(directory, name, flags)?;
    owner_file(&file)?;
    Ok(file)
}

pub(super) fn open_at(
    directory: &GatewayDirectory,
    name: &CStr,
    flags: libc::c_int,
) -> io::Result<File> {
    // SAFETY: the descriptor is owned by directory and the name is NUL-terminated.
    let fd = unsafe {
        libc::openat(
            directory.folder.as_raw_fd(),
            name.as_ptr(),
            flags | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
            0o600,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openat returned a new descriptor.
    Ok(unsafe { File::from_raw_fd(fd) })
}

pub(super) fn create_child(parent: &GatewayDirectory, name: &CStr) -> Result<GatewayDirectory> {
    parent.verify().map_err(io_error)?;
    // SAFETY: the descriptor is live and name is a NUL-terminated child name.
    if unsafe { libc::mkdirat(parent.folder.as_raw_fd(), name.as_ptr(), 0o700) } != 0 {
        return Err(io_error(io::Error::last_os_error()));
    }
    let path = parent
        .path
        .join(std::ffi::OsStr::from_bytes(name.to_bytes()));
    let child = GatewayDirectory::open(&path).map_err(io_error)?;
    parent.verify().map_err(io_error)?;
    owner_directory(&child)?;
    Ok(child)
}

struct Scratch(GatewayDirectory);

impl Scratch {
    fn new(protected: &[&Path]) -> Result<Self> {
        let requested = std::env::temp_dir();
        let mut parent = None;
        for candidate in [requested.as_path(), Path::new("/tmp")] {
            let Ok(candidate) = candidate.canonicalize() else {
                continue;
            };
            if protected.iter().try_fold(false, |inside, source| {
                Ok::<_, Error>(inside || contains_directory(source, &candidate).map_err(io_error)?)
            })? {
                continue;
            }
            parent = Some(GatewayDirectory::open(&candidate).map_err(io_error)?);
            break;
        }
        let parent = parent.ok_or_else(path_error)?;
        let random = session::random_id().map_err(io_error)?;
        let name = CString::new(format!("rowvane-gateway-{random}")).expect("generated name");
        let child = create_child(&parent, &name)?;
        Ok(Self(child))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if self.0.verify().is_ok() {
            let _ = fs::remove_dir_all(&self.0.path);
        }
    }
}

fn path_error() -> Error {
    Error::new(
        "GATEWAY_BACKUP_PATH",
        "gateway backup requires distinct owner-only paths and files",
    )
}

fn io_error(_error: io::Error) -> Error {
    Error::new(
        "GATEWAY_BACKUP_IO",
        "gateway backup could not read or synchronize its files",
    )
}

fn resource() -> Error {
    Error::new(
        "BACKUP_RESOURCE_LIMIT",
        "gateway backup files exceed the configured budget",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cold_gateway_releases_its_lock_while_an_inherited_descriptor_remains() {
        let scratch = Scratch::new(&[]).unwrap();
        let directory = &scratch.0;
        open_at(directory, LOCK, libc::O_CREAT | libc::O_EXCL | libc::O_RDWR).unwrap();

        let owner = ColdGateway::lock(&directory.path).unwrap();
        // A child between fork and exec holds the same open file description.
        let inherited = owner._lock.0.try_clone().unwrap();
        assert_eq!(
            ColdGateway::lock(&directory.path).err().unwrap().code,
            "GATEWAY_IN_USE"
        );
        drop(owner);

        let next_owner = ColdGateway::lock(&directory.path).unwrap();
        drop(inherited);
        assert_eq!(
            ColdGateway::lock(&directory.path).err().unwrap().code,
            "GATEWAY_IN_USE"
        );
        drop(next_owner);
        assert!(ColdGateway::lock(&directory.path).is_ok());
    }
}
