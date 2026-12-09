use crate::gateway::GatewayDirectory;
use std::{
    ffi::{CStr, OsStr},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    net::SocketAddr,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, OpenOptionsExt},
        },
    },
    path::Path,
    sync::Arc,
};

pub(crate) struct Session {
    pub(crate) bearer: [u8; 64],
    pub(crate) run_id: String,
    pub(crate) directory: Arc<GatewayDirectory>,
    _lock: RuntimeLock,
}

struct RuntimeLock(File);

impl Drop for RuntimeLock {
    fn drop(&mut self) {
        // Release ownership even while a duplicate descriptor remains open.
        let _ = self.0.unlock();
    }
}

pub(crate) fn random_id() -> io::Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex = format!("{:032x}", u128::from_be_bytes(bytes));
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    ))
}

pub(crate) fn private(metadata: &fs::Metadata, mode: u32) -> bool {
    // SAFETY: geteuid has no arguments and reads the process's effective identity.
    metadata.uid() == unsafe { libc::geteuid() } && metadata.mode() & 0o777 == mode
}

pub(crate) fn private_child(
    parent: &GatewayDirectory,
    name: &CStr,
) -> io::Result<GatewayDirectory> {
    open_private_child(parent, name, true)
}

pub(crate) fn read_private_child(
    parent: &GatewayDirectory,
    name: &CStr,
) -> io::Result<GatewayDirectory> {
    open_private_child(parent, name, false)
}

#[allow(clippy::unnecessary_cast)] // POSIX dev_t and ino_t widths vary by target.
pub(crate) fn entry_identity(directory: &File, name: &CStr) -> io::Result<(u64, u64)> {
    let mut metadata = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: descriptor and name remain live. On success fstatat initializes metadata.
    if unsafe {
        libc::fstatat(
            directory.as_raw_fd(),
            name.as_ptr(),
            metadata.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful call filled in the stat record.
    let metadata = unsafe { metadata.assume_init() };
    Ok((metadata.st_dev as u64, metadata.st_ino as u64))
}

#[cfg(target_os = "macos")]
pub(crate) fn rename_directory_noreplace(
    directory: &File,
    source: &CStr,
    target: &CStr,
) -> io::Result<()> {
    let fd = directory.as_raw_fd();
    // SAFETY: the descriptor and both NUL-terminated names remain live throughout the call.
    let result =
        unsafe { libc::renameatx_np(fd, source.as_ptr(), fd, target.as_ptr(), libc::RENAME_EXCL) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn rename_directory_noreplace(
    directory: &File,
    source: &CStr,
    target: &CStr,
) -> io::Result<()> {
    let fd = directory.as_raw_fd();
    // SAFETY: the descriptor and both NUL-terminated names remain live throughout the call.
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            fd,
            source.as_ptr(),
            fd,
            target.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) fn rename_directory_noreplace(_: &File, _: &CStr, _: &CStr) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "atomic directory publication is unavailable",
    ))
}

fn open_private_child(
    parent: &GatewayDirectory,
    name: &CStr,
    create: bool,
) -> io::Result<GatewayDirectory> {
    parent.verify()?;
    let parent_fd = parent.folder.as_raw_fd();
    // SAFETY: parent owns the open descriptor and name is a live single-component C string.
    if create && unsafe { libc::mkdirat(parent_fd, name.as_ptr(), 0o700) } != 0 {
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::AlreadyExists {
            return Err(error);
        }
    }
    // SAFETY: the parent FD and child name remain live, and no creation flags are used.
    let fd = unsafe {
        libc::openat(
            parent_fd,
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful openat transferred a new FD.
    let folder = unsafe { File::from_raw_fd(fd) };
    let metadata = folder.metadata()?;
    if !private(&metadata, 0o700) || metadata.dev() != parent.folder.metadata()?.dev() {
        return Err(permission(
            "child must be a private directory on the parent volume",
        ));
    }
    #[cfg(target_os = "linux")]
    if !mount_id(&parent.folder).is_some_and(|id| mount_id(&folder) == Some(id)) {
        return Err(permission("child must share the parent mount"));
    }
    require_no_extended_acl(&folder)?;
    let child = GatewayDirectory {
        path: parent.path.join(OsStr::from_bytes(name.to_bytes())),
        folder,
    };
    child.verify()?;
    if create {
        parent.folder.sync_all()?;
    }
    Ok(child)
}

#[cfg(target_os = "linux")]
pub(crate) fn mount_id(directory: &File) -> Option<Vec<u8>> {
    use std::os::fd::AsRawFd;

    let fd = directory.as_raw_fd();
    let fdinfo = fs::read(format!("/proc/self/fdinfo/{fd}")).ok()?;
    fdinfo
        .split(|&byte| byte == b'\n')
        .find_map(|line| line.strip_prefix(b"mnt_id:"))
        .and_then(|field| {
            field
                .split(u8::is_ascii_whitespace)
                .find(|id| !id.is_empty())
        })
        .map(ToOwned::to_owned)
}

fn permission(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, message)
}

#[cfg(target_os = "macos")]
pub(crate) fn require_no_extended_acl(file: &File) -> io::Result<()> {
    use std::{ffi::c_void, os::fd::AsRawFd};
    unsafe extern "C" {
        fn acl_get_fd_np(fd: libc::c_int, kind: libc::c_int) -> *mut c_void;
        fn acl_free(acl: *mut c_void) -> libc::c_int;
    }
    const ACL_TYPE_EXTENDED: libc::c_int = 0x0000_0100;

    // SAFETY: the descriptor is borrowed from a live File and the type is Darwin's extended ACL.
    let acl = unsafe { acl_get_fd_np(file.as_raw_fd(), ACL_TYPE_EXTENDED) };
    if acl.is_null() {
        let error = io::Error::last_os_error();
        // A live descriptor with no ACL reports ENOENT on Darwin.
        return if error.raw_os_error() == Some(libc::ENOENT) {
            Ok(())
        } else {
            Err(error)
        };
    }
    // SAFETY: acl_get_fd_np returned the working ACL allocation. It is freed once.
    unsafe { acl_free(acl) };
    Err(permission("private paths must have no extended ACL"))
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn require_no_extended_acl(_file: &File) -> io::Result<()> {
    Ok(())
}

fn validate_runtime(runtime: &Path, data: &Path) -> io::Result<GatewayDirectory> {
    let meta = fs::symlink_metadata(runtime)?;
    if !meta.is_dir() || !private(&meta, 0o700) {
        return Err(permission("runtime must be an owner-only directory (0700)"));
    }
    let directory = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(runtime)?;
    require_no_extended_acl(&directory)?;
    let runtime = runtime.canonicalize()?;
    let data = data.canonicalize()?;
    if runtime.starts_with(&data) || data.starts_with(&runtime) {
        return Err(permission(
            "runtime and engine directories must be disjoint",
        ));
    }

    let runtime = GatewayDirectory {
        path: runtime,
        folder: directory,
    };
    runtime.verify()?;
    Ok(runtime)
}

fn lock_runtime(runtime: &Path, create: bool) -> io::Result<RuntimeLock> {
    let lock = OpenOptions::new()
        .read(true)
        .write(create)
        .create(create)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(runtime.join("session.lock"))?;
    let meta = lock.metadata()?;
    if !meta.is_file() || !private(&meta, 0o600) || meta.nlink() != 1 {
        return Err(permission("runtime lock must be a private regular file"));
    }
    require_no_extended_acl(&lock)?;
    lock.try_lock().map_err(|err| match err {
        std::fs::TryLockError::WouldBlock => io::Error::new(
            io::ErrorKind::WouldBlock,
            "runtime directory already in use",
        ),
        std::fs::TryLockError::Error(error) => error,
    })?;
    Ok(RuntimeLock(lock))
}

fn check_credential(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && private(&meta, 0o600) && meta.nlink() == 1 => {
            let credential = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(path)?;
            require_no_extended_acl(&credential)?;
        }
        Ok(_) => return Err(permission("session file must be a private regular file")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

pub(crate) fn preflight(runtime: &Path, data: &Path) -> io::Result<()> {
    let runtime = validate_runtime(runtime, data)?;
    let _lock = match lock_runtime(&runtime.path, false) {
        Ok(lock) => Some(lock),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    check_credential(&runtime.path.join("session.json"))
}

pub(crate) fn start(runtime: &Path, data: &Path, address: SocketAddr) -> io::Result<Session> {
    let runtime = validate_runtime(runtime, data)?;
    let lock = lock_runtime(&runtime.path, true)?;
    let path = runtime.path.join("session.json");
    check_credential(&path)?;
    let mut random = [0; 32];
    getrandom::fill(&mut random).map_err(io::Error::other)?;
    let mut bearer = [0; 64];
    let hex = b"0123456789abcdef";
    for (pair, byte) in bearer.as_chunks_mut::<2>().0.iter_mut().zip(random) {
        pair[0] = hex[(byte >> 4) as usize];
        pair[1] = hex[(byte & 0x0f) as usize];
    }
    let run_id = random_id()?;
    let temp = runtime.path.join(format!(".session-{run_id}"));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp)?;
    let install = (|| {
        if !private(&file.metadata()?, 0o600) {
            return Err(permission("cannot make session file owner-only"));
        }
        require_no_extended_acl(&file)?;
        serde_json::to_writer(
            &mut file,
            &serde_json::json!({
                "api_major": 1, "address": address.to_string(), "run_id": run_id,
                "bearer_token": std::str::from_utf8(&bearer).expect("hex token"),
            }),
        )?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temp, &path)
    })();
    if install.is_err() {
        let _ = fs::remove_file(&temp);
    }
    install?;
    Ok(Session {
        bearer,
        run_id,
        directory: Arc::new(runtime),
        _lock: lock,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
        path::PathBuf,
    };

    struct Roots(PathBuf);
    impl Roots {
        fn new() -> Self {
            let mut nonce = [0; 16];
            getrandom::fill(&mut nonce).unwrap();
            let path = std::env::temp_dir()
                .join(format!("rowvane-api-{:032x}", u128::from_be_bytes(nonce)));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
        fn dir(&self, name: &str, mode: u32) -> PathBuf {
            let path = self.0.join(name);
            fs::create_dir(&path).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            path
        }
    }
    impl Drop for Roots {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn capability_file_is_private_locked_and_rotated_on_restart() {
        let roots = Roots::new();
        let data = roots.dir("data", 0o700);
        let runtime = roots.dir("runtime", 0o700);
        let addr = "127.0.0.1:32100".parse().unwrap();
        let first = start(&runtime, &data, addr).unwrap();
        let file = runtime.join("session.json");
        assert_eq!(
            fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let read =
            || serde_json::from_slice::<serde_json::Value>(&fs::read(&file).unwrap()).unwrap();
        let value = read();
        assert_eq!(
            value["bearer_token"],
            std::str::from_utf8(&first.bearer).unwrap()
        );
        assert_eq!(value["run_id"], first.run_id);
        assert_eq!(value["address"], addr.to_string());
        let inherited = first._lock.0.try_clone().unwrap();
        assert!(start(&runtime, &data, addr).is_err());
        assert!(preflight(&runtime, &data).is_err());
        assert_eq!(value, read());
        let old = first.bearer;
        drop(first);
        preflight(&runtime, &data).unwrap();
        assert_eq!(value, read());
        let second = start(&runtime, &data, addr).unwrap();
        assert_ne!(old, second.bearer);
        assert_ne!(value["run_id"], read()["run_id"]);
        drop(inherited);
        assert!(start(&runtime, &data, addr).is_err());
    }

    #[test]
    fn rejects_runtime_aliases_overlaps_and_unsafe_permissions() {
        let roots = Roots::new();
        let data = roots.dir("data", 0o700);
        let runtime = roots.dir("runtime", 0o700);
        let wide = roots.dir("wide", 0o755);
        let inside = data.join("run");
        fs::create_dir(&inside).unwrap();
        fs::set_permissions(&inside, fs::Permissions::from_mode(0o700)).unwrap();
        let link = roots.0.join("link");
        symlink(&runtime, &link).unwrap();
        let addr = "127.0.0.1:32100".parse().unwrap();
        for bad in [&data, &wide, &inside, &link] {
            assert!(start(bad, &data, addr).is_err());
        }
        let evidence = roots.0.join("evidence");
        fs::write(&evidence, b"retain").unwrap();
        symlink(&evidence, runtime.join("session.json")).unwrap();
        assert!(start(&runtime, &data, addr).is_err());
        assert_eq!(fs::read(&evidence).unwrap(), b"retain");
    }
    #[cfg(target_os = "macos")]
    #[test]
    fn extended_acl_refuses_session_before_credential_publication() {
        let roots = Roots::new();
        let data = roots.dir("data", 0o700);
        let runtime = roots.dir("runtime", 0o700);
        let status = std::process::Command::new("/bin/chmod")
            .args(["+a", "everyone allow list,search"])
            .arg(&runtime)
            .status()
            .unwrap();
        assert!(status.success());
        assert_eq!(
            fs::metadata(&runtime).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert!(start(&runtime, &data, "127.0.0.1:8011".parse().unwrap()).is_err());
        assert!(!runtime.join("session.json").exists());
    }
}
