use super::{SourceStatus, reconcile, reconcile_with, series::SeriesProgress, storage};
use crate::{
    api::decode,
    gateway::{GatewayDirectory, contains_directory},
    session::{private, private_child, random_id, read_private_child, require_no_extended_acl},
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, SourceReceipt},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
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
const SERIES_PROGRESS: &CStr = c"series-progress.json";
const MAX_PROGRESS_BYTES: u64 = 64 * 1024;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub(super) manifest_sha256: String,
    pub(super) instance_id: Id,
    pub(super) write_epoch: Option<Id>,
}

impl Binding {
    pub(super) fn verify_workspace(
        &self,
        instance_id: &Id,
        write_epoch: Option<&Id>,
    ) -> Result<()> {
        if &self.instance_id != instance_id || self.write_epoch.as_ref() != write_epoch {
            return Err(reconcile_with(
                "saved progress belongs to a different workspace or write authority. Check the workspace originally used with these progress files",
            ));
        }
        Ok(())
    }
}

pub(super) fn different_plan() -> Error {
    reconcile_with(
        "saved progress belongs to a different import plan. Find the exact plan or manifest used to create the saved progress",
    )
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
        self.verify_position(
            engine.map(|engine| SourcePosition {
                epoch: engine.epoch,
                high_water: engine.high_water,
                latest_request_sha256: engine.latest_request_sha256.as_deref(),
                latest_receipt: engine.latest_receipt.as_ref(),
            }),
            epoch,
        )
    }

    pub(super) fn verify_position(
        &self,
        engine: Option<SourcePosition<'_>>,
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
        let recoverable = self
            .pending
            .as_ref()
            .map_or(self.high_water(), |pending| pending.offset.get());
        if engine.high_water.get() > recoverable {
            return Err(reconcile_with(
                "source has advanced beyond the saved recoverable offset. Compare the current source position with the upstream delivery records before continuing",
            ));
        }
        let engine_hash = engine.latest_request_sha256;
        if engine.high_water.get() == self.high_water() {
            let confirmed_hash = self
                .confirmed
                .as_ref()
                .map(|value| value.position.request_sha256.as_str());
            let confirmed_receipt = self.confirmed.as_ref().map(|value| &value.receipt);
            if engine_hash == confirmed_hash && engine.latest_receipt == confirmed_receipt {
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
    runtime_scope: Option<(GatewayDirectory, GatewayDirectory)>,
    read_only: bool,
    _lock: File,
}

pub(super) enum SavedProgress {
    File(Progress),
    Series(SeriesProgress),
}

pub(super) struct SourcePosition<'a> {
    pub(super) epoch: DecimalU64,
    pub(super) high_water: DecimalU64,
    pub(super) latest_request_sha256: Option<&'a str>,
    pub(super) latest_receipt: Option<&'a SourceReceipt>,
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
        Self::lock(directory, false)
    }

    pub(super) fn in_runtime(
        runtime: &GatewayDirectory,
        source: &Id,
        partition: u32,
    ) -> Result<Self> {
        Self::open_runtime(runtime, source, partition, false)?.ok_or_else(storage)
    }

    pub(super) fn for_inspection(
        runtime: &GatewayDirectory,
        source: &Id,
        partition: u32,
    ) -> Result<Self> {
        Self::open_runtime(runtime, source, partition, true)?.ok_or_else(missing)
    }

    pub(super) fn for_check(
        runtime: &GatewayDirectory,
        source: &Id,
        partition: u32,
    ) -> Result<Option<Self>> {
        Self::open_runtime(runtime, source, partition, true).map_err(|error| {
            if error.code == "IMPORT_PROGRESS_MISSING" {
                reconcile()
            } else {
                error
            }
        })
    }

    fn open_runtime(
        runtime: &GatewayDirectory,
        source: &Id,
        partition: u32,
        read_only: bool,
    ) -> Result<Option<Self>> {
        let open_dir = if read_only {
            read_private_child
        } else {
            private_child
        };
        let child = |parent: &GatewayDirectory, name: &CStr| match open_dir(parent, name) {
            Ok(directory) => Ok(Some(directory)),
            Err(error) if read_only && error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(storage()),
        };
        let Some(imports) = child(runtime, c"imports")? else {
            return Ok(None);
        };
        let name = CString::new(format!("{}-{partition}", source.as_str()))
            .expect("canonical source ID and partition contain no NUL");
        let Some(directory) = child(&imports, &name)? else {
            return Ok(None);
        };
        let runtime = GatewayDirectory {
            path: runtime.path.clone(),
            folder: runtime.folder.try_clone().map_err(|_| storage())?,
        };
        let mut progress = Self::lock(directory, read_only)?;
        progress.runtime_scope = Some((runtime, imports));
        progress.verify()?;
        Ok(Some(progress))
    }

    fn lock(directory: GatewayDirectory, read_only: bool) -> Result<Self> {
        let flags = if read_only {
            libc::O_RDONLY
        } else {
            libc::O_CREAT | libc::O_RDWR
        };
        let lock = open(&directory.folder, c"progress.lock", flags).map_err(|error| {
            if read_only && error.kind() == io::ErrorKind::NotFound {
                missing()
            } else {
                storage()
            }
        })?;
        let locked = if read_only {
            lock.try_lock_shared()
        } else {
            lock.try_lock()
        };
        locked.map_err(|error| match error {
            TryLockError::WouldBlock => {
                Error::new("IMPORT_IN_USE", "this progress directory is already in use")
            }
            TryLockError::Error(_) => storage(),
        })?;
        Ok(Self {
            directory,
            runtime_scope: None,
            read_only,
            _lock: lock,
        })
    }

    pub(super) fn verify(&self) -> Result<()> {
        if let Some((runtime, imports)) = &self.runtime_scope {
            runtime.verify().map_err(|_| storage())?;
            imports.verify().map_err(|_| storage())?;
        }
        self.directory.verify().map_err(|_| storage())
    }

    pub(super) fn load(&self) -> Result<Option<Progress>> {
        self.load_document(PROGRESS, SERIES_PROGRESS)
    }

    pub(super) fn load_series(&self) -> Result<Option<SeriesProgress>> {
        self.load_document(SERIES_PROGRESS, PROGRESS)
    }

    pub(super) fn read_saved(&self) -> Result<SavedProgress> {
        self.verify()?;
        match (
            self.read_document(PROGRESS)?,
            self.read_document(SERIES_PROGRESS)?,
        ) {
            (Some(progress), None) => Ok(SavedProgress::File(progress)),
            (None, Some(series)) => Ok(SavedProgress::Series(series)),
            (None, None) => Err(missing()),
            (Some(_), Some(_)) => Err(reconcile()),
        }
    }

    fn ensure_other_mode_absent(&self, other: &CStr) -> Result<()> {
        match open(&self.directory.folder, other, libc::O_RDONLY) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            _ => Err(reconcile()),
        }
    }

    fn load_document<T: DeserializeOwned>(&self, name: &CStr, other: &CStr) -> Result<Option<T>> {
        self.verify()?;
        self.ensure_other_mode_absent(other)?;
        self.read_document(name)
    }

    fn read_document<T: DeserializeOwned>(&self, name: &CStr) -> Result<Option<T>> {
        let file = match open(&self.directory.folder, name, libc::O_RDONLY) {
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
        if !self.read_only {
            self.directory.folder.sync_all().map_err(|_| storage())?;
        }
        self.verify()?;
        Ok(Some(progress))
    }

    pub(super) fn save(&self, progress: &Progress) -> Result<()> {
        self.save_document(PROGRESS, SERIES_PROGRESS, progress)
    }

    pub(super) fn save_series(&self, progress: &SeriesProgress) -> Result<()> {
        self.save_document(SERIES_PROGRESS, PROGRESS, progress)
    }

    fn save_document(
        &self,
        filename: &CStr,
        other: &CStr,
        progress: &impl Serialize,
    ) -> Result<()> {
        if self.read_only {
            return Err(storage());
        }
        self.verify()?;
        self.ensure_other_mode_absent(other)?;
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
            if unsafe { libc::renameat(fd, name.as_ptr(), fd, filename.as_ptr()) } != 0 {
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
        self.verify()
    }
}

fn missing() -> Error {
    Error::new(
        "IMPORT_PROGRESS_MISSING",
        "no saved import exists for this source and partition",
    )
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
