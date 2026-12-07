use crate::session;
use std::{
    ffi::{CStr, CString},
    fs::{File, OpenOptions},
    io,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, OpenOptionsExt},
        },
    },
    path::Path,
};

const DIRECTORY_FLAGS: libc::c_int =
    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
const ROWS: &CStr = c"rows";
const MANIFEST: &CStr = c"manifest";

pub(super) struct Publication {
    parent: File,
    stage: File,
    stage_name: CString,
    target_name: CString,
    manifest_name: CString,
}

impl Publication {
    pub(super) fn new(engine: &Path, output: &Path) -> io::Result<Self> {
        let name = output
            .file_name()
            .ok_or_else(|| io::Error::other("provide a new result filename"))?;
        let parent_path = output
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = open_directory(&parent_path.canonicalize()?)?;
        let engine = open_directory(&engine.canonicalize()?)?;
        if within(&parent, &engine)? {
            return Err(io::Error::other(
                "export must be outside the engine data directory",
            ));
        }
        let target_name = CString::new(name.as_bytes())?;
        let mut sibling = name.to_os_string();
        sibling.push(".manifest.json");
        let manifest_name = CString::new(sibling.as_bytes())?;
        require_absent(&parent, &target_name)?;
        require_absent(&parent, &manifest_name)?;

        let stage_name =
            CString::new(format!(".rowvane-export-{}.partial", session::random_id()?))?;
        // SAFETY: `parent` owns the open descriptor and `stage_name` is a live C string.
        from_zero(unsafe { libc::mkdirat(parent.as_raw_fd(), stage_name.as_ptr(), 0o700) })?;
        let stage = match open_at(&parent, &stage_name, DIRECTORY_FLAGS, 0) {
            Ok(stage) => stage,
            Err(error) => {
                let _ = unlink_at(&parent, &stage_name, libc::AT_REMOVEDIR);
                return Err(error);
            }
        };
        let publication = Self {
            parent,
            stage,
            stage_name,
            target_name,
            manifest_name,
        };
        if !session::private(&publication.stage.metadata()?, 0o700) {
            return Err(io::Error::other("export spool is not owner-only"));
        }
        session::require_no_extended_acl(&publication.stage)?;
        Ok(publication)
    }

    pub(super) fn data_file(&self) -> io::Result<File> {
        self.open_file(ROWS)
    }

    pub(super) fn manifest_file(&self) -> io::Result<File> {
        self.open_file(MANIFEST)
    }

    fn open_file(&self, name: &CStr) -> io::Result<File> {
        let flags =
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        let file = open_at(&self.stage, name, flags, 0o600)?;
        if !session::private(&file.metadata()?, 0o600) {
            return Err(io::Error::other("export file is not owner-only"));
        }
        session::require_no_extended_acl(&file)?;
        Ok(file)
    }

    pub(super) fn publish(&self, data: &File, manifest: &File) -> io::Result<()> {
        self.install(ROWS, &self.target_name, data)?;
        self.parent.sync_all()?;
        self.install(MANIFEST, &self.manifest_name, manifest)
            .map_err(|error| {
                io::Error::new(
                    error.kind(),
                    "export data was written, but the completion manifest could not be installed",
                )
            })?;
        self.parent.sync_all()
    }

    fn install(&self, source: &CStr, target: &CStr, file: &File) -> io::Result<()> {
        let expected = identity(file)?;
        if entry_identity(&self.stage, source)? != expected {
            return Err(io::Error::other(
                "export spool file changed before publication",
            ));
        }
        // SAFETY: both descriptors and C strings live through the call. With no
        // flags, `linkat` creates a new link and refuses a pre-existing target.
        from_zero(unsafe {
            libc::linkat(
                self.stage.as_raw_fd(),
                source.as_ptr(),
                self.parent.as_raw_fd(),
                target.as_ptr(),
                0,
            )
        })?;
        if entry_identity(&self.parent, target)? != expected {
            return Err(io::Error::other(
                "published export file differs from its spool",
            ));
        }
        Ok(())
    }
}

impl Drop for Publication {
    fn drop(&mut self) {
        let _ = unlink_at(&self.stage, ROWS, 0);
        let _ = unlink_at(&self.stage, MANIFEST, 0);
        if let Ok(stage) = identity(&self.stage)
            && entry_identity(&self.parent, &self.stage_name).ok() == Some(stage)
        {
            let _ = unlink_at(&self.parent, &self.stage_name, libc::AT_REMOVEDIR);
        }
    }
}

fn open_directory(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
}

fn open_at(
    directory: &File,
    name: &CStr,
    flags: libc::c_int,
    mode: libc::c_uint,
) -> io::Result<File> {
    // SAFETY: the directory descriptor and C string remain live. The vararg mode
    // has the promoted integer width and is ignored unless the call creates a file.
    let fd = unsafe { libc::openat(directory.as_raw_fd(), name.as_ptr(), flags, mode) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: openat returned a newly owned descriptor.
    Ok(unsafe { File::from_raw_fd(fd) })
}

fn unlink_at(directory: &File, name: &CStr, flags: libc::c_int) -> io::Result<()> {
    // SAFETY: the descriptor and C string remain live through the call.
    from_zero(unsafe { libc::unlinkat(directory.as_raw_fd(), name.as_ptr(), flags) })
}

fn from_zero(result: libc::c_int) -> io::Result<()> {
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn identity(file: &File) -> io::Result<(u64, u64)> {
    let metadata = file.metadata()?;
    Ok((metadata.dev(), metadata.ino()))
}

#[allow(clippy::unnecessary_cast)] // POSIX dev_t and ino_t widths vary by target.
fn entry_identity(directory: &File, name: &CStr) -> io::Result<(u64, u64)> {
    let mut metadata = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: metadata points to uninitialized writable storage; the directory
    // and C string are live, and success initializes the returned stat record.
    from_zero(unsafe {
        libc::fstatat(
            directory.as_raw_fd(),
            name.as_ptr(),
            metadata.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    })?;
    // SAFETY: the successful call filled in the stat record.
    let metadata = unsafe { metadata.assume_init() };
    Ok((metadata.st_dev as u64, metadata.st_ino as u64))
}

fn require_absent(directory: &File, name: &CStr) -> io::Result<()> {
    match entry_identity(directory, name) {
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "export needs new data and manifest paths",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn within(child: &File, root: &File) -> io::Result<bool> {
    let root = identity(root)?;
    let mut directory = child.try_clone()?;
    loop {
        let here = identity(&directory)?;
        if here == root {
            return Ok(true);
        }
        let parent = open_at(&directory, c"..", DIRECTORY_FLAGS, 0)?;
        if identity(&parent)? == here {
            return Ok(false);
        }
        directory = parent;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, io::Write, os::unix::fs::DirBuilderExt, path::PathBuf};

    struct Root(PathBuf);

    impl Root {
        fn new() -> Self {
            let root = std::env::temp_dir().join(session::random_id().unwrap());
            fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
            for name in ["engine", "chosen"] {
                fs::DirBuilder::new()
                    .mode(0o700)
                    .create(root.join(name))
                    .unwrap();
            }
            Self(root)
        }
    }

    impl Drop for Root {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn publication_uses_the_validated_directory_after_its_path_is_replaced() {
        let root = Root::new();
        let chosen = root.0.join("chosen");
        let moved = root.0.join("moved");
        let output = chosen.join("result");
        let publication = Publication::new(&root.0.join("engine"), &output).unwrap();
        let mut data = publication.data_file().unwrap();
        let mut manifest = publication.manifest_file().unwrap();
        data.write_all(b"pinned rows").unwrap();
        manifest.write_all(b"manifest").unwrap();
        data.sync_all().unwrap();
        manifest.sync_all().unwrap();

        fs::rename(&chosen, &moved).unwrap();
        fs::create_dir(&chosen).unwrap();
        fs::write(&output, b"other file").unwrap();
        publication.publish(&data, &manifest).unwrap();
        drop(publication);

        assert_eq!(fs::read(output).unwrap(), b"other file");
        assert!(!chosen.join("result.manifest.json").exists());
        assert_eq!(fs::read(moved.join("result")).unwrap(), b"pinned rows");
        assert_eq!(
            fs::read(moved.join("result.manifest.json")).unwrap(),
            b"manifest"
        );
        assert_eq!(fs::read_dir(moved).unwrap().count(), 2);
    }

    #[test]
    fn a_replaced_spool_inode_never_gets_a_completion_manifest() {
        let root = Root::new();
        let chosen = root.0.join("chosen");
        let output = chosen.join("result");
        let publication = Publication::new(&root.0.join("engine"), &output).unwrap();
        let mut data = publication.data_file().unwrap();
        let manifest = publication.manifest_file().unwrap();
        data.write_all(b"original rows").unwrap();
        data.sync_all().unwrap();
        let stage = chosen.join(std::ffi::OsStr::from_bytes(
            publication.stage_name.as_bytes(),
        ));
        fs::remove_file(stage.join("rows")).unwrap();
        fs::write(stage.join("rows"), b"different rows").unwrap();
        assert!(publication.publish(&data, &manifest).is_err());
        assert!(!output.exists());
        assert!(!chosen.join("result.manifest.json").exists());
    }
}
