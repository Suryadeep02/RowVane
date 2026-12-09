use rowvane_core::{durable::Id, privacy::WorkspaceKey};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    mem::MaybeUninit,
    os::fd::AsRawFd,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::Arc,
};
use zeroize::Zeroizing;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const MAX_KEY_PACKET_BYTES: u64 = 512;

pub(crate) fn anchored_path(path: &Path) -> io::Result<PathBuf> {
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("provide a file name"))?;
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(parent.canonicalize()?.join(name))
}

fn external_path(path: &Path, workspace: &Path) -> Result<PathBuf> {
    let key = anchored_path(path)?;
    let workspace = workspace.canonicalize().or_else(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            anchored_path(workspace)
        } else {
            Err(error)
        }
    })?;
    if key.starts_with(workspace) {
        return Err("select a recovery key file outside the workspace directory".into());
    }
    Ok(key)
}

fn passphrase(prompt: &str) -> Result<Zeroizing<String>> {
    let terminal = NoEcho::open()?;
    let secret = Zeroizing::new(rpassword::prompt_password(prompt)?);
    drop(terminal);
    if secret.is_empty() || secret.len() > 4096 {
        return Err("enter a passphrase of 1 to 4096 UTF-8 bytes".into());
    }
    Ok(secret)
}

struct NoEcho {
    tty: File,
    previous: libc::termios,
    interrupt: libc::sighandler_t,
}

impl NoEcho {
    fn open() -> io::Result<Self> {
        let tty = OpenOptions::new().read(true).write(true).open("/dev/tty")?;
        let fd = tty.as_raw_fd();
        let mut previous = MaybeUninit::uninit();
        // SAFETY: tcgetattr initializes the terminal settings on success.
        if unsafe { libc::tcgetattr(fd, previous.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: tcgetattr succeeded on this descriptor.
        let previous = unsafe { previous.assume_init() };
        let mut hidden = previous;
        hidden.c_lflag &= !(libc::ECHO | libc::ECHONL);
        // rpassword returns an interruption after raising SIGINT for Ctrl-C.
        // Keep the stopped CLI alive long enough to restore the original echo.
        // SAFETY: signals are changed only during the CLI's terminal prompt.
        let interrupt = unsafe { libc::signal(libc::SIGINT, libc::SIG_IGN) };
        if interrupt == libc::SIG_ERR {
            return Err(io::Error::last_os_error());
        }
        let terminal = Self {
            tty,
            previous,
            interrupt,
        };
        // SAFETY: the terminal descriptor and settings are valid.
        if unsafe { libc::tcsetattr(fd, libc::TCSANOW, &hidden) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(terminal)
    }
}

impl Drop for NoEcho {
    fn drop(&mut self) {
        // SAFETY: restore the settings and handler captured before this prompt.
        unsafe {
            libc::tcsetattr(self.tty.as_raw_fd(), libc::TCSANOW, &self.previous);
            libc::signal(libc::SIGINT, self.interrupt);
        }
    }
}

pub(crate) fn create(path: &Path, workspace: &Path, instance: &Id) -> Result<Arc<WorkspaceKey>> {
    let key = Arc::new(WorkspaceKey::generate()?);
    save(path, workspace, instance, &key)?;
    Ok(key)
}

pub(crate) fn save(path: &Path, workspace: &Path, instance: &Id, key: &WorkspaceKey) -> Result<()> {
    let path = external_path(path, workspace)?;
    if path.symlink_metadata().is_ok() {
        return Err("select a new recovery key filename".into());
    }
    let secret = passphrase("New RowVane passphrase: ")?;
    let confirm = passphrase("Repeat passphrase: ")?;
    if secret.as_str() != confirm.as_str() {
        return Err("the passphrases differ".into());
    }
    let instance = u128::from_str_radix(&instance.as_str().replace('-', ""), 16)?.to_be_bytes();
    write_packet(&path, &key.wrap_recovery_key(instance, secret.as_bytes())?)?;
    Ok(())
}

pub(crate) fn unlock(path: &Path, workspace: Option<&Path>) -> Result<Arc<WorkspaceKey>> {
    let path = match workspace {
        Some(workspace) => external_path(path, workspace)?,
        None => anchored_path(path)?,
    };
    let packet = read_packet(&path)?;
    let secret = passphrase("RowVane passphrase: ")?;
    Ok(Arc::new(WorkspaceKey::unwrap_recovery_key(
        &packet,
        secret.as_bytes(),
    )?))
}

fn write_packet(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
        .open(path)?;
    if !crate::session::private(&file.metadata()?, 0o600) {
        return Err("recovery key file must be owner-only".into());
    }
    crate::session::require_no_extended_acl(&file)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    File::open(path.parent().expect("anchored path"))?.sync_all()?;
    Ok(())
}

pub(crate) fn preflight(path: &Path, workspace: &Path) -> Result<()> {
    checked_packet(&external_path(path, workspace)?)?;
    Ok(())
}

fn checked_packet(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || !crate::session::private(&metadata, 0o600) {
        return Err("recovery key file must be an owner-only regular file".into());
    }
    crate::session::require_no_extended_acl(&file)?;
    Ok(file)
}

fn read_packet(path: &Path) -> Result<Vec<u8>> {
    let file = checked_packet(path)?;
    let mut bytes = Vec::new();
    file.take(MAX_KEY_PACKET_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_KEY_PACKET_BYTES {
        return Err("recovery key file exceeds its size limit".into());
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};

    #[test]
    fn recovery_key_files_are_owner_only_and_never_follow_links() {
        struct Root(PathBuf);
        impl Drop for Root {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let root = Root(std::env::temp_dir().join(crate::session::random_id().unwrap()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root.0)
            .unwrap();
        let path = root.0.join("recovery");
        let link = root.0.join("link");
        write_packet(&path, b"encrypted fixture packet").unwrap();
        assert!(write_packet(&path, b"different").is_err());
        assert_eq!(read_packet(&path).unwrap(), b"encrypted fixture packet");
        symlink(&path, &link).unwrap();
        assert!(read_packet(&link).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(read_packet(&path).is_err());
        assert!(external_path(&path, &root.0).is_err());
    }
}
