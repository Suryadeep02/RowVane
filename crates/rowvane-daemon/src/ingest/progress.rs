use super::{SourceStatus, reconcile, storage};
use crate::{
    api::decode,
    gateway::{GatewayDirectory, contains_directory},
    session::{private, random_id, require_no_extended_acl},
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, SourceReceipt},
};
use serde::{Deserialize, Serialize};
use std::{
    ffi::{CStr, CString},
    fs::{File, TryLockError},
    io::{self, Read},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::MetadataExt,
    },
    path::Path,
};

const PROGRESS: &CStr = c"progress.json";
const MAX_PROGRESS_BYTES: u64 = 64 * 1024;

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub(super) manifest_sha256: String,
    pub(super) instance_id: Id,
    pub(super) write_epoch: Option<Id>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Position {
    pub(super) offset: DecimalU64,
    pub(super) next_byte: usize,
    pub(super) next_line: usize,
    pub(super) request_sha256: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Confirmed {
    pub(super) position: Position,
    pub(super) receipt: SourceReceipt,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Progress {
    version: u8,
    pub(super) binding: Binding,
    pub(super) confirmed: Option<Confirmed>,
    pub(super) pending: Option<Position>,
}

impl Progress {
    pub(super) fn new(binding: Binding) -> Self {
        Self {
            version: 1,
            binding,
            confirmed: None,
            pending: None,
        }
    }

    pub(super) fn high_water(&self) -> u64 {
        self.confirmed
            .as_ref()
            .map_or(0, |value| value.position.offset.get())
    }

    pub(super) fn verify_engine(
        &self,
        engine: Option<&SourceStatus>,
        epoch: DecimalU64,
    ) -> Result<()> {
        if self.version != 1
            || self.confirmed.as_ref().is_some_and(|value| {
                value.position.offset.get() == 0 || value.receipt.offset != value.position.offset
            })
            || self.pending.as_ref().is_some_and(|pending| {
                Some(pending.offset.get()) != self.high_water().checked_add(1)
            })
        {
            return Err(reconcile());
        }
        let Some(engine) = engine else {
            return if self.confirmed.is_none() && self.pending.is_none() {
                Ok(())
            } else {
                Err(reconcile())
            };
        };
        if engine.epoch != epoch {
            return Err(reconcile());
        }
        let engine_hash = engine.latest_request_sha256.as_deref();
        if engine.high_water.get() == self.high_water() {
            let confirmed_hash = self
                .confirmed
                .as_ref()
                .map(|value| value.position.request_sha256.as_str());
            let confirmed_receipt = self.confirmed.as_ref().map(|value| &value.receipt);
            if engine_hash == confirmed_hash && engine.latest_receipt.as_ref() == confirmed_receipt
            {
                return Ok(());
            }
        } else if self.pending.as_ref().is_some_and(|pending| {
            engine.high_water == pending.offset
                && engine_hash == Some(pending.request_sha256.as_str())
        }) {
            return Ok(());
        }
        Err(reconcile())
    }
}

pub(super) struct ProgressFile {
    directory: GatewayDirectory,
    _lock: File,
}

impl ProgressFile {
    pub(super) fn open(path: &Path, engine: &Path) -> Result<Self> {
        let directory = GatewayDirectory::open(path).map_err(|_| storage())?;
        let data = engine.canonicalize().map_err(|_| storage())?;
        if !private(&directory.folder.metadata().map_err(|_| storage())?, 0o700)
            || contains_directory(&data, &directory.path).map_err(|_| storage())?
            || contains_directory(&directory.path, &data).map_err(|_| storage())?
        {
            return Err(Error::new(
                "IMPORT_PROGRESS",
                "provide a private progress directory separate from the engine",
            ));
        }
        require_no_extended_acl(&directory.folder).map_err(|_| storage())?;
        let lock = open(
            &directory.folder,
            c"progress.lock",
            libc::O_CREAT | libc::O_RDWR,
        )
        .map_err(|_| storage())?;
        lock.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => {
                Error::new("IMPORT_IN_USE", "this progress directory is already in use")
            }
            TryLockError::Error(_) => storage(),
        })?;
        Ok(Self {
            directory,
            _lock: lock,
        })
    }

    pub(super) fn load(&self) -> Result<Option<Progress>> {
        self.directory.verify().map_err(|_| storage())?;
        let file = match open(&self.directory.folder, PROGRESS, libc::O_RDONLY) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(storage()),
        };
        let mut bytes = Vec::new();
        file.take(MAX_PROGRESS_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| storage())?;
        if bytes.len() as u64 > MAX_PROGRESS_BYTES {
            return Err(reconcile());
        }
        let progress = decode(&bytes).map_err(|_| reconcile())?;
        // A prior run can have installed the file just before its directory sync.
        self.directory.folder.sync_all().map_err(|_| storage())?;
        self.directory.verify().map_err(|_| storage())?;
        Ok(Some(progress))
    }

    pub(super) fn save(&self, progress: &Progress) -> Result<()> {
        self.directory.verify().map_err(|_| storage())?;
        let directory = &self.directory.folder;
        let name = CString::new(format!(
            ".rowvane-import-{}.tmp",
            random_id().map_err(|_| storage())?
        ))
        .expect("generated filename has no NUL");
        let mut temp = open(
            directory,
            &name,
            libc::O_CREAT | libc::O_EXCL | libc::O_WRONLY,
        )
        .map_err(|_| storage())?;
        let fd = directory.as_raw_fd();
        let install = (|| {
            serde_json::to_writer(&mut temp, progress).map_err(|_| storage())?;
            temp.sync_all().map_err(|_| storage())?;
            // SAFETY: both names are NUL-terminated entry names and the directory descriptor is live.
            if unsafe { libc::renameat(fd, name.as_ptr(), fd, PROGRESS.as_ptr()) } != 0 {
                return Err(storage());
            }
            Ok(())
        })();
        if install.is_err() {
            // SAFETY: the directory descriptor is live and this entry was created above.
            let _ = unsafe { libc::unlinkat(fd, name.as_ptr(), 0) };
        }
        install?;
        directory.sync_all().map_err(|_| storage())?;
        self.directory.verify().map_err(|_| storage())
    }
}

fn open(directory: &File, name: &CStr, flags: libc::c_int) -> io::Result<File> {
    // SAFETY: the descriptor is borrowed from a live directory and name is NUL-terminated.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            flags | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK,
            0o600,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: a successful openat returns a new descriptor owned by this file.
    let file = unsafe { File::from_raw_fd(fd) };
    let metadata = file.metadata()?;
    if !metadata.is_file() || !private(&metadata, 0o600) || metadata.nlink() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "expected a private regular progress file",
        ));
    }
    require_no_extended_acl(&file)?;
    Ok(file)
}
