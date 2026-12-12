use super::fs::*;
use crate::{Error, Result, journal::JournalIo};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, IoSlice, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};
fn io_error() -> Error {
    Error::new(
        "STORAGE_IO",
        "local storage operation failed; preserve the directory for diagnosis",
    )
}
fn missing() -> Error {
    Error::new(
        "MISSING_REFERENCED_FILE",
        "a required storage file or directory is absent",
    )
}
fn metadata(path: &Path) -> Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(Error::new(
                    "SYMLINK_REJECTED",
                    "storage paths must not follow symbolic links",
                ));
            }
            Ok(Some(meta))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(io_error()),
    }
}
fn private(meta: &fs::Metadata) -> Result<()> {
    #[cfg(not(unix))]
    let _ = meta;
    #[cfg(unix)]
    if meta.permissions().mode() & 0o077 != 0 {
        return Err(Error::new(
            "INSECURE_PERMISSIONS",
            "owned storage entries must be accessible only to their owner",
        ));
    }
    Ok(())
}

/// Observe available space on an already pinned native directory.
#[cfg(unix)]
pub fn native_volume_available_bytes(directory: &File) -> Result<u64> {
    use std::os::fd::AsRawFd;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the descriptor and correctly sized writable buffer remain live.
    if unsafe { libc::fstatvfs(directory.as_raw_fd(), stats.as_mut_ptr()) } != 0 {
        return Err(io_error());
    }
    // SAFETY: successful fstatvfs initialized the complete result.
    let stats = unsafe { stats.assume_init() };
    if stats.f_frsize == 0 {
        return Err(io_error());
    }
    let bytes = u128::from(stats.f_bavail) * u128::from(stats.f_frsize);
    Ok(bytes.min(u128::from(u64::MAX)) as u64)
}
/// Native handles are constructed only by the lock-owning directory boundary.
/// A library caller cannot obtain an unlocked writable adapter:
/// ```compile_fail
/// use rowvane_core::storage::NativeFs;
/// let unlocked = NativeFs::new("/tmp/rowvane");
/// ```
pub struct NativeFs {
    root: PathBuf,
    manifest_overlay: bool,
}
pub struct NativeFile {
    file: File,
}
pub struct NativeReadFile {
    file: File,
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::{
        durable::Id,
        storage::{EngineStore, StoreOptions},
    };

    struct Roots(PathBuf);

    impl Drop for Roots {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn native_root_pin_rejects_a_substituted_directory_with_a_linked_lock() {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).unwrap();
        let roots = Roots(std::env::temp_dir().join(format!(
            "rowvane-native-root-{:032x}",
            u128::from_be_bytes(nonce)
        )));
        fs::DirBuilder::new().mode(0o700).create(&roots.0).unwrap();
        let data = roots.0.join("data");
        let store = EngineStore::initialize(
            &data,
            Id::new("bfeeedd2-50e5-4ad6-b99e-aeb7e05b80e8").unwrap(),
            StoreOptions::default(),
        )
        .unwrap();
        let (_, original) = store.pin_native_root().unwrap();
        assert!(original.metadata().unwrap().is_dir());
        let moved = roots.0.join("moved");
        fs::rename(&data, &moved).unwrap();
        fs::DirBuilder::new().mode(0o700).create(&data).unwrap();
        fs::hard_link(moved.join("LOCK"), data.join("LOCK")).unwrap();
        let linked = store.pin_native_root();
        fs::remove_file(moved.join("LOCK")).unwrap();
        let relocated = store.pin_native_root();
        fs::rename(data.join("LOCK"), moved.join("LOCK")).unwrap();
        fs::remove_dir(&data).unwrap();
        fs::rename(&moved, &data).unwrap();
        assert!(linked.is_err() && relocated.is_err());
        assert!(store.pin_native_root().is_ok());
    }
}
impl Read for NativeReadFile {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.file.read(bytes)
    }
}
impl Seek for NativeReadFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.file.seek(position)
    }
}
pub struct NativeLock {
    _file: File,
    #[cfg(unix)]
    root_identity: Option<(u64, u64)>,
}
impl Drop for NativeLock {
    fn drop(&mut self) {
        // Closing our descriptor alone can leave flock held by a transient
        // fork/spawn descriptor copy. Release the guard's lock explicitly.
        // Close still follows if unlock itself fails; no writes remain live.
        let _ = self._file.unlock();
    }
}
impl DirectoryLock for NativeLock {
    fn synchronize(&mut self) -> io::Result<()> {
        self._file.sync_all()
    }
}
impl Read for NativeFile {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.file.read(bytes)
    }
}
impl Write for NativeFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.file.write(bytes)
    }
    fn write_vectored(&mut self, pieces: &[IoSlice<'_>]) -> io::Result<usize> {
        self.file.write_vectored(pieces)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}
impl Seek for NativeFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.file.seek(position)
    }
}
impl JournalIo for NativeFile {
    fn sync_all(&mut self) -> io::Result<()> {
        self.file.sync_all()
    }
    fn set_len(&mut self, length: u64) -> io::Result<()> {
        self.file.set_len(length)
    }
}
impl NativeFs {
    #[cfg(unix)]
    pub(super) fn pin_root(&self, lock: &NativeLock) -> Result<File> {
        let root = self.root_for_lock(&lock._file)?;
        if Some(directory_identity(&root)?) != lock.root_identity {
            return Err(io_error());
        }
        Ok(root)
    }

    #[cfg(unix)]
    #[allow(clippy::unnecessary_cast)] // POSIX dev_t and ino_t widths differ by target.
    fn root_for_lock(&self, lock: &File) -> Result<File> {
        use std::{os::fd::AsRawFd, os::unix::fs::MetadataExt};
        let root = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(self.checked_dir(StorageDir::Root)?)
            .map_err(|_| io_error())?;
        let owned = lock.metadata().map_err(|_| io_error())?;
        let mut named = std::mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: the descriptor, NUL-terminated fixed name and writable stat buffer remain live.
        if unsafe {
            libc::fstatat(
                root.as_raw_fd(),
                c"LOCK".as_ptr(),
                named.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            return Err(io_error());
        }
        // SAFETY: successful fstatat initialized the complete stat record.
        let named = unsafe { named.assume_init() };
        if named.st_dev as u64 != owned.dev()
            || named.st_ino as u64 != owned.ino()
            || named.st_nlink != 1
        {
            return Err(io_error());
        }
        Ok(root)
    }

    #[cfg(unix)]
    pub(super) fn for_packaged_read(path: impl AsRef<Path>) -> Result<Self> {
        let mut fs = Self::new(path)?;
        fs.manifest_overlay = true;
        Ok(fs)
    }
    fn writable(&self) -> Result<()> {
        if self.manifest_overlay {
            return Err(Error::new(
                "BACKUP_READ_ONLY",
                "package inspection has no writable storage capability",
            ));
        }
        Ok(())
    }
    #[cfg(unix)]
    pub(super) fn root_path(&self) -> &Path {
        &self.root
    }
    pub(crate) fn new(path: impl AsRef<Path>) -> Result<Self> {
        if !cfg!(unix) {
            return Err(Error::new(
                "UNSUPPORTED_PLATFORM",
                "native storage currently requires a tested Unix adapter",
            ));
        }
        let path = if path.as_ref().is_absolute() {
            path.as_ref().to_path_buf()
        } else {
            std::env::current_dir().map_err(|_| io_error())?.join(path)
        };
        let leaf = path.file_name().ok_or_else(|| {
            Error::new(
                "INVALID_DATA_DIRECTORY",
                "select a directory below an existing parent",
            )
        })?;
        let parent = path
            .parent()
            .ok_or_else(io_error)?
            .canonicalize()
            .map_err(|_| io_error())?;
        let root = parent.join(leaf);
        if let Some(meta) = metadata(&root)?
            && !meta.is_dir()
        {
            return Err(Error::new(
                "INVALID_DATA_DIRECTORY",
                "selected storage root is not a directory",
            ));
        }
        Ok(Self {
            root,
            manifest_overlay: false,
        })
    }
    fn dir_path(&self, directory: StorageDir) -> PathBuf {
        self.root.join(directory.relative())
    }
    fn checked_dir(&self, directory: StorageDir) -> Result<PathBuf> {
        let path = self.dir_path(directory);
        let meta = metadata(&path)?.ok_or_else(missing)?;
        if !meta.is_dir() {
            return Err(Error::new(
                "INVALID_DATA_DIRECTORY",
                "storage directory role is occupied by another file type",
            ));
        }
        private(&meta)?;
        Ok(path)
    }
    fn file_path(&self, file: StorageFile) -> Result<PathBuf> {
        self.checked_dir(StorageDir::Root)?;
        let directory = self.checked_dir(file.directory())?;
        let path = if self.manifest_overlay && file == StorageFile::Manifest {
            self.root
                .parent()
                .ok_or_else(io_error)?
                .join("ENGINE_MANIFEST")
        } else {
            directory.join(file.name())
        };
        if let Some(meta) = metadata(&path)? {
            if !meta.is_file() {
                return Err(Error::new(
                    "INVALID_DATA_DIRECTORY",
                    "storage file role is occupied by another file type",
                ));
            }
            private(&meta)?;
        }
        Ok(path)
    }
    #[cfg(unix)]
    pub(super) fn require_writable_file(&self, file: StorageFile) -> Result<()> {
        use std::os::unix::ffi::OsStrExt;
        let path = std::ffi::CString::new(self.file_path(file)?.as_os_str().as_bytes())
            .map_err(|_| io_error())?;
        // SAFETY: path is a NUL-terminated string. faccessat only checks access.
        if unsafe { libc::faccessat(libc::AT_FDCWD, path.as_ptr(), libc::W_OK, libc::AT_EACCESS) }
            != 0
        {
            return Err(Error::new(
                "INSECURE_PERMISSIONS",
                "an active storage file is not writable by the process owner",
            ));
        }
        Ok(())
    }
    fn acquire(&self, file: NativeFile) -> Result<NativeLock> {
        match file.file.try_lock() {
            Ok(()) => {
                #[cfg(unix)]
                let root_identity = self
                    .root_for_lock(&file.file)
                    .and_then(|root| directory_identity(&root))
                    .ok();
                Ok(NativeLock {
                    _file: file.file,
                    #[cfg(unix)]
                    root_identity,
                })
            }
            Err(TryLockError::WouldBlock) => Err(Error::new(
                "DATA_DIRECTORY_LOCKED",
                "another process holds the data directory lock",
            )),
            Err(TryLockError::Error(_)) => Err(io_error()),
        }
    }
}

#[cfg(unix)]
fn directory_identity(directory: &File) -> Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let metadata = directory.metadata().map_err(|_| io_error())?;
    Ok((metadata.dev(), metadata.ino()))
}

impl StorageFs for NativeFs {
    type File = NativeFile;
    type ReadFile = NativeReadFile;
    type Lock = NativeLock;
    fn available_space(&self) -> Result<u64> {
        #[cfg(unix)]
        {
            let file = File::open(self.checked_dir(StorageDir::Root)?).map_err(|_| io_error())?;
            native_volume_available_bytes(&file)
        }
        #[cfg(not(unix))]
        {
            Err(Error::new(
                "UNSUPPORTED_PLATFORM",
                "filesystem capacity requires the Unix storage adapter",
            ))
        }
    }
    fn root_empty(&self) -> Result<bool> {
        if metadata(&self.root)?.is_none() {
            return Ok(true);
        }
        match fs::read_dir(&self.root).map_err(|_| io_error())?.next() {
            None => Ok(true),
            Some(Ok(_)) => Ok(false),
            Some(Err(_)) => Err(io_error()),
        }
    }
    fn prepare_root(&mut self) -> Result<()> {
        self.writable()?;
        if !self.root_empty()? {
            return Err(Error::new(
                "DIRECTORY_NOT_EMPTY",
                "initialization requires an absent or empty selected directory",
            ));
        }
        if metadata(&self.root)?.is_none() {
            let builder = fs::DirBuilder::new();
            #[cfg(unix)]
            let mut builder = builder;
            #[cfg(unix)]
            builder.mode(0o700);
            builder.create(&self.root).map_err(|_| io_error())?;
        } else {
            #[cfg(unix)]
            fs::set_permissions(&self.root, fs::Permissions::from_mode(0o700))
                .map_err(|_| io_error())?;
        }
        Ok(())
    }
    fn sync_parent(&mut self) -> Result<()> {
        self.writable()?;
        File::open(self.root.parent().ok_or_else(io_error)?)
            .and_then(|f| f.sync_all())
            .map_err(|_| io_error())
    }
    fn create_dir(&mut self, directory: StorageDir) -> Result<()> {
        self.writable()?;
        self.checked_dir(StorageDir::Root)?;
        if directory == StorageDir::Root {
            return Err(Error::new(
                "INVALID_DATA_DIRECTORY",
                "root creation uses the initialization boundary",
            ));
        }
        let path = self.dir_path(directory);
        if metadata(&path)?.is_some() {
            return Err(Error::new(
                "STORAGE_ALREADY_EXISTS",
                "exclusive directory target already exists",
            ));
        }
        let builder = fs::DirBuilder::new();
        #[cfg(unix)]
        let mut builder = builder;
        #[cfg(unix)]
        builder.mode(0o700);
        builder.create(path).map_err(|_| io_error())
    }
    fn sync_dir(&mut self, directory: StorageDir) -> Result<()> {
        self.writable()?;
        File::open(self.checked_dir(directory)?)
            .and_then(|f| f.sync_all())
            .map_err(|_| io_error())
    }
    fn directory_exists(&self, directory: StorageDir) -> Result<bool> {
        if metadata(&self.dir_path(directory))?.is_none() {
            return Ok(false);
        }
        self.checked_dir(directory)?;
        Ok(true)
    }
    fn file_exists(&self, file: StorageFile) -> Result<bool> {
        Ok(metadata(&self.file_path(file)?)?.is_some())
    }
    fn create_lock(&mut self) -> Result<NativeLock> {
        let file = self.create_file(StorageFile::Lock)?;
        self.acquire(file)
    }
    fn lock_existing(&mut self) -> Result<NativeLock> {
        let file = self.open_file(StorageFile::Lock)?;
        self.acquire(file)
    }
    fn lock_existing_readonly(&mut self) -> Result<NativeLock> {
        let reader = self.open_readonly(StorageFile::Lock)?;
        self.acquire(NativeFile { file: reader.file })
    }
    fn create_file(&mut self, file: StorageFile) -> Result<NativeFile> {
        self.writable()?;
        let path = self.file_path(file)?;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        let file = options.open(path).map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                Error::new(
                    "STORAGE_ALREADY_EXISTS",
                    "exclusive file target already exists",
                )
            } else {
                io_error()
            }
        })?;
        Ok(NativeFile { file })
    }
    fn open_file(&mut self, file: StorageFile) -> Result<NativeFile> {
        self.writable()?;
        let path = self.file_path(file)?;
        if metadata(&path)?.is_none() {
            return Err(missing());
        }
        Ok(NativeFile {
            file: OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .map_err(|_| io_error())?,
        })
    }
    fn rename(&mut self, from: StorageFile, to: StorageFile) -> Result<()> {
        self.writable()?;
        let from = self.file_path(from)?;
        let to_path = self.file_path(to)?;
        if to != StorageFile::Manifest && metadata(&to_path)?.is_some() {
            return Err(Error::new(
                "STORAGE_ALREADY_EXISTS",
                "immutable storage target already exists",
            ));
        }
        fs::rename(from, to_path).map_err(|_| io_error())
    }
    fn open_readonly(&mut self, file: StorageFile) -> Result<NativeReadFile> {
        let path = self.file_path(file)?;
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let file = options.open(path).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                missing()
            } else {
                io_error()
            }
        })?;
        let meta = file.metadata().map_err(|_| io_error())?;
        if !meta.is_file() {
            return Err(Error::new(
                "INVALID_DATA_DIRECTORY",
                "storage file role is occupied by another file type",
            ));
        }
        private(&meta)?;
        Ok(NativeReadFile { file })
    }
    fn sync_existing(&mut self, file: StorageFile) -> Result<()> {
        self.open_readonly(file)?
            .file
            .sync_all()
            .map_err(|_| io_error())
    }
    fn inventory(&mut self, directory: StorageDir, limit: usize) -> Result<Vec<StorageEntry>> {
        let path = self.checked_dir(directory)?;
        let mut entries = Vec::new();
        for entry in fs::read_dir(path).map_err(|_| io_error())? {
            let entry = entry.map_err(|_| io_error())?;
            if entries.len() >= limit {
                return Err(Error::new(
                    "CHECKPOINT_RESOURCE_LIMIT",
                    "bounded directory inventory is full; preserve unknown entries",
                ));
            }
            let name = entry.file_name();
            let file_type = entry.file_type().map_err(|_| io_error())?;
            let kind = if file_type.is_symlink() {
                StorageEntryKind::Symlink
            } else if file_type.is_file() {
                StorageEntryKind::File
            } else if file_type.is_dir() {
                StorageEntryKind::Directory
            } else {
                StorageEntryKind::Other
            };
            let file = StorageFile::recognize(directory, &name);
            entries.try_reserve(1).map_err(|_| io_error())?;
            entries.push(StorageEntry { name, kind, file });
        }
        Ok(entries)
    }
    fn remove_file(&mut self, role: StorageFile) -> Result<()> {
        self.writable()?;
        let path = self.file_path(role)?;
        if metadata(&path)?.is_none() {
            return Err(missing());
        }
        fs::remove_file(path).map_err(|_| io_error())
    }
}
