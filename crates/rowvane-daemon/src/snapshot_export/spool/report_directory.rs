use super::*;
use crate::gateway::GatewayDirectory;

pub(in crate::snapshot_export) struct ReportDirectory {
    runtime: Option<File>,
    parent: GatewayDirectory,
    stage: File,
    stage_name: CString,
    destination: CString,
    members: Vec<(CString, File)>,
    published: bool,
}

impl ReportDirectory {
    pub(in crate::snapshot_export) fn in_runtime(
        runtime: &GatewayDirectory,
        name: &OsStr,
    ) -> io::Result<Self> {
        let parent = GatewayDirectory {
            path: runtime.path.join("exports"),
            folder: runtime_export_parent(&runtime.folder)?,
        };
        Self::new(parent, Some(runtime.folder.try_clone()?), name)
    }

    pub(in crate::snapshot_export) fn beside_archive(
        archive: &GatewayDirectory,
        name: &OsStr,
    ) -> io::Result<Self> {
        let parent = archive
            .path
            .parent()
            .ok_or_else(|| io::Error::other("select a report directory with a parent"))?;
        Self::new(GatewayDirectory::open(parent)?, None, name)
    }

    fn new(parent: GatewayDirectory, runtime: Option<File>, name: &OsStr) -> io::Result<Self> {
        Publication::check_runtime_name(name)?;
        parent.verify()?;
        let destination = CString::new(name.as_bytes())?;
        require_absent(&parent.folder, &destination)?;
        let (stage_name, stage) = create_stage(&parent.folder)?;
        Ok(Self {
            runtime,
            parent,
            stage,
            stage_name,
            destination,
            members: Vec::new(),
            published: false,
        })
    }

    pub(in crate::snapshot_export) fn file(&mut self, name: &str) -> io::Result<File> {
        Publication::check_runtime_name(OsStr::new(name))?;
        let name = CString::new(name)?;
        let file = Publication::create_leaf(&self.stage, &name, libc::O_WRONLY)?;
        let writer = file.try_clone();
        self.members.push((name, file));
        writer
    }

    pub(in crate::snapshot_export) fn publish(&mut self) -> io::Result<()> {
        for (name, file) in &self.members {
            if entry_identity(&self.stage, name)? != identity(file)? {
                return Err(io::Error::other(
                    "report spool file changed before publication",
                ));
            }
            file.sync_all()?;
        }
        self.stage.sync_all()?;
        self.parent.verify()?;
        let parent = &self.parent.folder;
        if let Some(runtime) = &self.runtime {
            Publication::check_parent(runtime, parent)?;
        }
        let stage_id = identity(&self.stage)?;
        if entry_identity(parent, &self.stage_name)? != stage_id {
            return Err(io::Error::other(
                "report directory changed before publication",
            ));
        }
        rename_noreplace(parent, &self.stage_name, &self.destination)?;
        self.published = true;
        if entry_identity(parent, &self.destination)? != stage_id {
            return Err(io::Error::other(
                "published report directory differs from its spool",
            ));
        }
        parent.sync_all()
    }
}

impl Drop for ReportDirectory {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        for (name, _) in &self.members {
            let _ = unlink_at(&self.stage, name, 0);
        }
        clean_stage(&self.parent.folder, &self.stage, &self.stage_name);
    }
}

#[cfg(target_os = "macos")]
fn rename_noreplace(directory: &File, source: &CStr, target: &CStr) -> io::Result<()> {
    let fd = directory.as_raw_fd();
    // SAFETY: the descriptor and both NUL-terminated names remain live throughout the call.
    from_zero(unsafe {
        libc::renameatx_np(fd, source.as_ptr(), fd, target.as_ptr(), libc::RENAME_EXCL)
    })
}

#[cfg(target_os = "linux")]
fn rename_noreplace(directory: &File, source: &CStr, target: &CStr) -> io::Result<()> {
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
fn rename_noreplace(_: &File, _: &CStr, _: &CStr) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "atomic report directory publication is unavailable",
    ))
}

#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod tests {
    use super::*;

    #[test]
    fn archived_report_publication_never_replaces_an_empty_directory_that_appears_late() {
        let root = std::env::temp_dir().join(session::random_id().unwrap());
        let input = root.join("archive");
        std::fs::create_dir_all(&input).unwrap();
        let archive = GatewayDirectory::open(&input).unwrap();
        let mut publication = ReportDirectory::beside_archive(&archive, OsStr::new("csv")).unwrap();
        publication
            .file("report.csv")
            .unwrap()
            .write_all(b"id\r\n1\r\n")
            .unwrap();
        publication
            .file("complete.json")
            .unwrap()
            .write_all(b"{}\n")
            .unwrap();
        let output = root.join("csv");
        std::fs::create_dir(&output).unwrap();
        let inode = output.metadata().unwrap().ino();
        let result = publication.publish();
        drop(publication);
        let preserved = output.metadata().unwrap().ino();
        let count = std::fs::read_dir(&output).unwrap().count();
        let siblings = std::fs::read_dir(&root).unwrap().count();
        std::fs::remove_dir_all(root).unwrap();
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(preserved, inode);
        assert_eq!((count, siblings), (0, 2));
    }
}
