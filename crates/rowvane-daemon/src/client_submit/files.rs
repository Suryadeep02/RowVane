use super::{Client, State, http::Session, not_registered, reconcile};
use crate::{
    gateway::{GatewayDirectory, contains_directory},
    session::{private, require_no_extended_acl},
    transport::BODY_LIMIT,
};
use rowvane_core::{Error, Result};
use std::{
    ffi::CStr,
    fs::{File, OpenOptions, TryLockError},
    io::{self, Read},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::Path,
};

const STATE: &CStr = c"client-state.json";
const STAGE: &CStr = c"client-state.tmp";
const STATE_LIMIT: usize = BODY_LIMIT + 4096;

pub(super) struct ClientFiles {
    directory: GatewayDirectory,
    _lock: File,
}

impl ClientFiles {
    pub(super) fn open(path: &Path, runtime: &Path) -> Result<(Self, Session)> {
        let (directory, runtime) = client_directories(path, runtime)?;
        let lock = entry(
            &directory.folder,
            c"client.lock",
            libc::O_CREAT | libc::O_RDWR,
        )
        .map_err(|_| storage())?;
        lock.try_lock().map_err(lock_error)?;
        match entry(&directory.folder, STAGE, libc::O_RDONLY) {
            Ok(_) => {
                remove_stage(&directory.folder).map_err(|_| storage())?;
                directory.folder.sync_all().map_err(|_| storage())?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return Err(storage()),
        }
        let session = read_session(&runtime)?;
        Ok((
            Self {
                directory,
                _lock: lock,
            },
            session,
        ))
    }

    pub(super) fn open_read_only(
        path: &Path,
        runtime: &Path,
    ) -> Result<(Self, GatewayDirectory, Session)> {
        let (directory, runtime) = client_directories(path, runtime)?;
        let lock = entry(&directory.folder, c"client.lock", libc::O_RDONLY).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                not_registered()
            } else {
                storage()
            }
        })?;
        lock.try_lock_shared().map_err(lock_error)?;
        let session = read_session(&runtime)?;
        Ok((
            Self {
                directory,
                _lock: lock,
            },
            runtime,
            session,
        ))
    }

    pub(super) fn load(&self) -> Result<Option<State>> {
        let state = self.read_state()?;
        if state.is_some() {
            // A prior process may have installed the state just before the directory sync.
            self.directory.folder.sync_all().map_err(|_| storage())?;
            self.directory.verify().map_err(|_| storage())?;
        }
        Ok(state)
    }

    pub(super) fn read_state(&self) -> Result<Option<State>> {
        self.directory.verify().map_err(|_| storage())?;
        let file = match entry(&self.directory.folder, STATE, libc::O_RDONLY) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(storage()),
        };
        let bytes = bounded(file, STATE_LIMIT).map_err(|_| storage())?;
        let state = serde_json::from_slice(&bytes).map_err(|_| reconcile())?;
        self.directory.verify().map_err(|_| storage())?;
        Ok(Some(state))
    }

    pub(super) fn verify_path(&self, path: &Path) -> Result<()> {
        self.directory.verify().map_err(|_| storage())?;
        if path.canonicalize().map_err(|_| storage())? != self.directory.path {
            return Err(Error::new(
                "CLIENT_DIRECTORY",
                "the client directory changed during inspection",
            ));
        }
        Ok(())
    }

    pub(super) fn folder(&self) -> &File {
        &self.directory.folder
    }

    pub(super) fn save(&self, state: &State) -> Result<()> {
        self.directory.verify().map_err(|_| storage())?;
        let directory = &self.directory.folder;
        let mut file = entry(
            directory,
            STAGE,
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
        )
        .map_err(|_| storage())?;
        let fd = directory.as_raw_fd();
        let write = (|| {
            serde_json::to_writer(&mut file, state).map_err(|_| storage())?;
            file.sync_all().map_err(|_| storage())?;
            // SAFETY: the directory descriptor is live and both entry names are NUL-terminated.
            if unsafe { libc::renameat(fd, STAGE.as_ptr(), fd, STATE.as_ptr()) } != 0 {
                return Err(storage());
            }
            Ok(())
        })();
        if write.is_err() {
            let _ = remove_stage(directory);
        }
        write?;
        directory.sync_all().map_err(|_| storage())?;
        self.directory.verify().map_err(|_| storage())
    }
}

fn client_directories(path: &Path, runtime: &Path) -> Result<(GatewayDirectory, GatewayDirectory)> {
    let directory = open_private_directory(path)?;
    let runtime = open_private_directory(runtime)?;
    if contains_directory(&directory.path, &runtime.path).map_err(|_| storage())?
        || contains_directory(&runtime.path, &directory.path).map_err(|_| storage())?
    {
        return Err(Error::new(
            "CLIENT_DIRECTORY",
            "client and runtime directories must be separate",
        ));
    }
    Ok((directory, runtime))
}

fn lock_error(error: TryLockError) -> Error {
    match error {
        TryLockError::WouldBlock => Error::new("CLIENT_IN_USE", "the client directory is in use"),
        TryLockError::Error(_) => storage(),
    }
}

fn remove_stage(directory: &File) -> io::Result<()> {
    // SAFETY: the directory descriptor is live and the fixed entry name is NUL-terminated.
    if unsafe { libc::unlinkat(directory.as_raw_fd(), STAGE.as_ptr(), 0) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(crate) fn open_private_directory(path: &Path) -> Result<GatewayDirectory> {
    let directory = GatewayDirectory::open(path).map_err(|_| storage())?;
    check_private_directory(&directory)?;
    Ok(directory)
}

pub(crate) fn check_runtime_path(path: &Path, runtime: &GatewayDirectory) -> Result<()> {
    if path.canonicalize().is_ok_and(|named| named == runtime.path) {
        return Ok(());
    }
    Err(Error::new(
        "WORKSPACE_CHANGED",
        "the runtime path changed during the request",
    ))
}

pub(crate) fn same_live_session(
    path: &Path,
    runtime: &GatewayDirectory,
    client: &Client,
) -> Result<bool> {
    let current = read_session_if_present(runtime)?
        .map(Client::new)
        .transpose()?;
    check_runtime_path(path, runtime)?;
    Ok(current.is_some_and(|current| current.same_session(client)))
}

fn check_private_directory(directory: &GatewayDirectory) -> Result<()> {
    if !private(&directory.folder.metadata().map_err(|_| storage())?, 0o700) {
        return Err(storage());
    }
    require_no_extended_acl(&directory.folder).map_err(|_| storage())
}

pub(crate) fn read_session(runtime: &GatewayDirectory) -> Result<Session> {
    read_session_if_present(runtime)?.ok_or_else(session_error)
}

pub(crate) fn read_session_if_present(runtime: &GatewayDirectory) -> Result<Option<Session>> {
    check_private_directory(runtime)?;
    let file = match entry(&runtime.folder, c"session.json", libc::O_RDONLY) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            runtime.verify().map_err(|_| storage())?;
            return Ok(None);
        }
        Err(_) => return Err(session_error()),
    };
    let bytes = bounded(file, 4096).map_err(|_| session_error())?;
    let session = serde_json::from_slice(&bytes).map_err(|_| session_error())?;
    runtime.verify().map_err(|_| storage())?;
    Ok(Some(session))
}

fn session_error() -> Error {
    Error::new(
        "CLIENT_SESSION",
        "read the running daemon's private session file",
    )
}

fn entry(directory: &File, name: &CStr, flags: libc::c_int) -> io::Result<File> {
    // SAFETY: the descriptor is live and the name is NUL-terminated.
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
    // SAFETY: successful openat transfers ownership of a new file descriptor.
    let file = unsafe { File::from_raw_fd(fd) };
    let metadata = file.metadata()?;
    if !metadata.is_file() || !private(&metadata, 0o600) || metadata.nlink() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "expected a private regular file",
        ));
    }
    require_no_extended_acl(&file)?;
    Ok(file)
}

fn bounded(file: File, limit: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "file exceeds its limit",
        ));
    }
    Ok(bytes)
}

pub(crate) fn input_bytes(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let problem = || {
        Error::new(
            "CLIENT_INPUT",
            "provide a regular JSON request file within the request limit",
        )
    };
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| problem())?;
    if !file.metadata().map_err(|_| problem())?.is_file() {
        return Err(problem());
    }
    bounded(file, limit).map_err(|_| problem())
}

pub(super) fn storage() -> Error {
    Error::new(
        "CLIENT_STORAGE",
        "use private directories (0700) and owner-only client and session files (0600)",
    )
}
