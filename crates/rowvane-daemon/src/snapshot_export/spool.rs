use crate::session;
use std::{
    ffi::{CStr, CString, OsStr},
    fs::{File, OpenOptions},
    io::{self, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, OpenOptionsExt},
        },
    },
    path::{Component, Path},
};

mod report_directory;
pub(super) use report_directory::ReportDirectory;

const DIRECTORY_FLAGS: libc::c_int =
    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
const ROWS: &CStr = c"rows";
const MANIFEST: &CStr = c"manifest";
const EXPORTS: &CStr = c"exports";

pub(super) struct Publication {
    parent: File,
    runtime: Option<File>,
    stage: File,
    stage_name: CString,
    target_name: CString,
    manifest_name: CString,
    direct_target: Option<(u64, u64)>,
    complete: bool,
}

impl Publication {
    pub(super) fn new(engine: &Path, output: &Path) -> io::Result<Self> {
        let (parent, name) = destination(output)?;
        let engine = open_directory(&engine.canonicalize()?)?;
        if within(&parent, &engine)? {
            return Err(io::Error::other(
                "export must be outside the engine data directory",
            ));
        }
        Self::stage(parent, None, name)
    }

    pub(super) fn in_runtime(runtime: &File, name: &OsStr) -> io::Result<Self> {
        Self::check_runtime_name(name)?;
        Self::stage(
            runtime_export_parent(runtime)?,
            Some(runtime.try_clone()?),
            name,
        )
    }

    pub(super) fn check_runtime_destination(runtime: &File, name: &OsStr) -> io::Result<()> {
        Self::check_runtime_name(name)?;
        let (target, manifest) = export_names(name)?;
        match open_at(runtime, EXPORTS, DIRECTORY_FLAGS, 0) {
            Ok(parent) => {
                Self::check_parent(runtime, &parent)?;
                require_absent(&parent, &target)?;
                require_absent(&parent, &manifest)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn check_runtime_name(name: &OsStr) -> io::Result<()> {
        if !matches!(
            Path::new(name).components().next(),
            Some(Component::Normal(_))
        ) || name.as_bytes().contains(&b'/')
        {
            return Err(io::Error::other("provide a filename without a directory"));
        }
        Ok(())
    }

    fn check_parent(runtime: &File, parent: &File) -> io::Result<()> {
        let metadata = parent.metadata()?;
        if !session::private(&metadata, 0o700)
            || entry_identity(runtime, EXPORTS)? != identity(parent)?
            || runtime.metadata()?.dev() != metadata.dev()
        {
            return Err(io::Error::other(
                "exports must be a private directory within the runtime",
            ));
        }
        #[cfg(target_os = "linux")]
        if !session::mount_id(runtime).is_some_and(|id| session::mount_id(parent) == Some(id)) {
            return Err(io::Error::other("exports must share the runtime mount"));
        }
        session::require_no_extended_acl(parent)
    }

    fn stage(parent: File, runtime: Option<File>, name: &OsStr) -> io::Result<Self> {
        let (target_name, manifest_name) = export_names(name)?;
        require_absent(&parent, &target_name)?;
        require_absent(&parent, &manifest_name)?;

        let (stage_name, stage) = create_stage(&parent)?;
        Ok(Self {
            parent,
            runtime,
            stage,
            stage_name,
            target_name,
            manifest_name,
            direct_target: None,
            complete: false,
        })
    }

    pub(super) fn data_file(&mut self, explicit_plaintext_output: bool) -> io::Result<File> {
        if let Some(runtime) = &self.runtime {
            Self::check_parent(runtime, &self.parent)?;
        }
        if explicit_plaintext_output {
            let file = Self::create_leaf(&self.parent, &self.target_name, libc::O_WRONLY)?;
            self.direct_target = Some(identity(&file)?);
            Ok(file)
        } else {
            Self::create_leaf(&self.stage, ROWS, libc::O_WRONLY)
        }
    }

    pub(super) fn manifest_file(&self) -> io::Result<File> {
        Self::create_leaf(&self.stage, MANIFEST, libc::O_WRONLY)
    }

    fn create_leaf(directory: &File, name: &CStr, access: libc::c_int) -> io::Result<File> {
        let flags = access | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        let file = open_at(directory, name, flags, 0o600)?;
        if !session::private(&file.metadata()?, 0o600) {
            return Err(io::Error::other("export file is not owner-only"));
        }
        session::require_no_extended_acl(&file)?;
        Ok(file)
    }

    pub(super) fn publish(&mut self, data: &File, manifest: &File) -> io::Result<()> {
        if let Some(runtime) = &self.runtime {
            Self::check_parent(runtime, &self.parent)?;
        }
        if let Some(expected) = self.direct_target {
            if expected != identity(data)?
                || entry_identity(&self.parent, &self.target_name)? != expected
            {
                return Err(io::Error::other(
                    "export destination changed before completion",
                ));
            }
        } else {
            install(&self.stage, &self.parent, ROWS, &self.target_name, data)?;
        }
        self.parent.sync_all()?;
        install(
            &self.stage,
            &self.parent,
            MANIFEST,
            &self.manifest_name,
            manifest,
        )
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                "export data was written, but the completion manifest could not be installed",
            )
        })?;
        self.complete = true;
        self.parent.sync_all()
    }
}

fn runtime_export_parent(runtime: &File) -> io::Result<File> {
    // SAFETY: the descriptor and fixed child name are live.
    let created = from_zero(unsafe { libc::mkdirat(runtime.as_raw_fd(), EXPORTS.as_ptr(), 0o700) });
    if let Err(error) = created
        && error.kind() != io::ErrorKind::AlreadyExists
    {
        return Err(error);
    }
    let parent = open_at(runtime, EXPORTS, DIRECTORY_FLAGS, 0)?;
    Publication::check_parent(runtime, &parent)?;
    runtime.sync_all()?;
    Ok(parent)
}

fn export_names(name: &OsStr) -> io::Result<(CString, CString)> {
    let target = CString::new(name.as_bytes())?;
    let mut sibling = name.to_os_string();
    sibling.push(".manifest.json");
    let manifest = CString::new(sibling.as_bytes())?;
    Ok((target, manifest))
}

impl Drop for Publication {
    fn drop(&mut self) {
        if !self.complete
            && let Some(expected) = self.direct_target
            && entry_identity(&self.parent, &self.target_name).ok() == Some(expected)
        {
            let _ = unlink_at(&self.parent, &self.target_name, 0);
        }
        clean_stage(&self.parent, &self.stage, &self.stage_name);
    }
}

pub(crate) struct ResultFile {
    parent: File,
    stage: File,
    stage_name: CString,
    target_name: CString,
}

impl ResultFile {
    pub(crate) fn write_json(output: &Path, document: &impl serde::Serialize) -> io::Result<()> {
        Self::write_json_outside(output, document, &[])
    }

    pub(crate) fn write_json_outside(
        output: &Path,
        document: &impl serde::Serialize,
        protected: &[&File],
    ) -> io::Result<()> {
        let stage = Self::new_outside(output, protected)?;
        let mut file = stage.data_file()?;
        serde_json::to_writer(&mut file, document).map_err(io::Error::other)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        stage.publish(&file)
    }

    pub(crate) fn new(output: &Path) -> io::Result<Self> {
        Self::new_outside(output, &[])
    }

    pub(crate) fn new_outside(output: &Path, protected: &[&File]) -> io::Result<Self> {
        let (parent, name) = destination(output)?;
        for root in protected {
            if within(&parent, root)? {
                return Err(io::Error::other(
                    "output must be outside protected directories",
                ));
            }
        }
        let target_name = CString::new(name.as_bytes())?;
        require_absent(&parent, &target_name)?;
        let (stage_name, stage) = create_stage(&parent)?;
        Ok(Self {
            parent,
            stage,
            stage_name,
            target_name,
        })
    }

    pub(crate) fn data_file(&self) -> io::Result<File> {
        Publication::create_leaf(&self.stage, ROWS, libc::O_RDWR)
    }

    pub(crate) fn publish(&self, data: &File) -> io::Result<()> {
        install(&self.stage, &self.parent, ROWS, &self.target_name, data)?;
        self.parent.sync_all()
    }
}

impl Drop for ResultFile {
    fn drop(&mut self) {
        clean_stage(&self.parent, &self.stage, &self.stage_name);
    }
}

fn destination(output: &Path) -> io::Result<(File, &OsStr)> {
    let name = output
        .file_name()
        .ok_or_else(|| io::Error::other("provide a new result filename"))?;
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok((open_directory(&parent.canonicalize()?)?, name))
}

fn create_stage(parent: &File) -> io::Result<(CString, File)> {
    let name = CString::new(format!(".rowvane-export-{}.partial", session::random_id()?))?;
    // SAFETY: the open parent descriptor and NUL-terminated name remain live.
    from_zero(unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o700) })?;
    let stage = (|| {
        let stage = open_at(parent, &name, DIRECTORY_FLAGS, 0)?;
        if !session::private(&stage.metadata()?, 0o700) {
            return Err(io::Error::other("export spool is not owner-only"));
        }
        session::require_no_extended_acl(&stage)?;
        Ok(stage)
    })();
    match stage {
        Ok(stage) => Ok((name, stage)),
        Err(error) => {
            let _ = unlink_at(parent, &name, libc::AT_REMOVEDIR);
            Err(error)
        }
    }
}

fn clean_stage(parent: &File, stage: &File, name: &CStr) {
    let _ = unlink_at(stage, ROWS, 0);
    let _ = unlink_at(stage, MANIFEST, 0);
    if let Ok(identity) = identity(stage)
        && entry_identity(parent, name).ok() == Some(identity)
    {
        let _ = unlink_at(parent, name, libc::AT_REMOVEDIR);
    }
}

fn install(
    stage: &File,
    parent: &File,
    source: &CStr,
    target: &CStr,
    file: &File,
) -> io::Result<()> {
    let expected = identity(file)?;
    if entry_identity(stage, source)? != expected {
        return Err(io::Error::other(
            "export spool file changed before publication",
        ));
    }
    // SAFETY: both descriptors and names live through linkat. No flags means
    // it creates a new link and refuses any pre-existing target.
    from_zero(unsafe {
        libc::linkat(
            stage.as_raw_fd(),
            source.as_ptr(),
            parent.as_raw_fd(),
            target.as_ptr(),
            0,
        )
    })?;
    if entry_identity(parent, target)? != expected {
        return Err(io::Error::other(
            "published export file differs from its spool",
        ));
    }
    Ok(())
}

fn open_directory(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
}

pub(super) fn open_at(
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
            "export destination already exists",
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
        let mut publication = Publication::new(&root.0.join("engine"), &output).unwrap();
        let mut data = publication.data_file(false).unwrap();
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
    fn live_publication_refuses_a_replaced_exports_directory() {
        let root = Root::new();
        let chosen = root.0.join("chosen");
        let runtime = open_directory(&chosen).unwrap();
        let mut publication = Publication::in_runtime(&runtime, OsStr::new("result")).unwrap();
        let mut data = publication.data_file(false).unwrap();
        let manifest = publication.manifest_file().unwrap();
        data.write_all(b"pinned rows").unwrap();

        let exports = chosen.join("exports");
        let moved = chosen.join("moved");
        fs::rename(&exports, &moved).unwrap();
        fs::DirBuilder::new().mode(0o700).create(&exports).unwrap();
        assert!(publication.publish(&data, &manifest).is_err());
        drop(publication);
        assert_eq!(fs::read_dir(exports).unwrap().count(), 0);
        assert_eq!(fs::read_dir(moved).unwrap().count(), 0);
    }

    #[test]
    fn a_replaced_spool_inode_never_gets_a_completion_manifest() {
        let root = Root::new();
        let chosen = root.0.join("chosen");
        let output = chosen.join("result");
        let mut publication = Publication::new(&root.0.join("engine"), &output).unwrap();
        let mut data = publication.data_file(false).unwrap();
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

    #[test]
    fn confirmed_plaintext_output_uses_only_the_selected_data_file() {
        let root = Root::new();
        let chosen = root.0.join("chosen");
        let output = chosen.join("result");
        let engine = root.0.join("engine");
        let mut publication = Publication::new(&engine, &output).unwrap();
        let mut data = publication.data_file(true).unwrap();
        data.write_all(b"part of a confirmed export").unwrap();
        let stage = chosen.join(std::ffi::OsStr::from_bytes(
            publication.stage_name.as_bytes(),
        ));
        assert!(!stage.join("rows").exists());
        drop(publication);
        assert!(!output.exists());
        let mut publication = Publication::new(&engine, &output).unwrap();
        let mut data = publication.data_file(true).unwrap();
        let mut manifest = publication.manifest_file().unwrap();
        data.write_all(b"confirmed result").unwrap();
        manifest.write_all(b"complete").unwrap();
        data.sync_all().unwrap();
        manifest.sync_all().unwrap();
        publication.publish(&data, &manifest).unwrap();
        drop(publication);
        assert_eq!(fs::read(&output).unwrap(), b"confirmed result");
        assert_eq!(
            fs::read(chosen.join("result.manifest.json")).unwrap(),
            b"complete"
        );
        assert_eq!(fs::read_dir(&chosen).unwrap().count(), 2);
    }

    const INTERRUPTED_EXPORT_MARKER: &str = "owned confirmed export fixture";

    #[test]
    fn confirmed_export_child() {
        let Some(root) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT").map(PathBuf::from) else {
            return;
        };
        if std::env::var("ROWVANE_CRASH_CHILD_PHASE").as_deref() != Ok("export-rows-written") {
            return;
        }
        assert_eq!(
            fs::read_to_string(root.join("OWNED_EXPORT_FIXTURE")).unwrap(),
            INTERRUPTED_EXPORT_MARKER
        );
        let mut publication =
            Publication::new(&root.join("engine"), &root.join("chosen/result")).unwrap();
        let mut data = publication.data_file(true).unwrap();
        data.write_all(INTERRUPTED_EXPORT_MARKER.as_bytes())
            .unwrap();
        data.sync_all().unwrap();
        println!("\nROWVANE_PHASE {{\"phase\":\"export-rows-written\",\"commit\":1}}");
        io::stdout().flush().unwrap();
        loop {
            std::thread::park();
        }
    }

    #[test]
    fn interrupted_confirmed_export_leaves_only_the_authorized_destination_with_rows() {
        use std::os::unix::process::ExitStatusExt;
        let root = Root::new();
        fs::write(
            root.0.join("OWNED_EXPORT_FIXTURE"),
            INTERRUPTED_EXPORT_MARKER,
        )
        .unwrap();
        let mut child = crate::supervisor::Supervisor::launch_controlled(
            &std::env::current_exe().unwrap(),
            &root.0,
            "snapshot_export::spool::tests::confirmed_export_child",
            "export-rows-written",
            1,
            &root.0.join("child.log"),
        );
        assert_eq!(child.kill_and_wait().signal(), Some(libc::SIGKILL));
        let chosen = root.0.join("chosen");
        assert_eq!(
            fs::read_to_string(chosen.join("result")).unwrap(),
            INTERRUPTED_EXPORT_MARKER
        );
        assert!(!chosen.join("result.manifest.json").exists());
        for entry in fs::read_dir(chosen).unwrap().map(Result::unwrap) {
            if entry.file_type().unwrap().is_dir() {
                assert_eq!(fs::read_dir(entry.path()).unwrap().count(), 0);
            }
        }
        assert_eq!(fs::read_dir(root.0.join("engine")).unwrap().count(), 0);
    }
}
