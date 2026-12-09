use super::*;

const COMPLETE: &CStr = c"complete.json";

pub(in crate::snapshot_export) struct ReportDirectory {
    runtime: File,
    parent: File,
    stage: File,
    stage_name: CString,
    destination: CString,
    reports: [(CString, CString); 2],
    published: bool,
}

impl ReportDirectory {
    pub(in crate::snapshot_export) fn new(
        runtime: &File,
        name: &OsStr,
        names: &[String; 2],
    ) -> io::Result<Self> {
        Publication::check_runtime_name(name)?;
        let [first, second] = names;
        let reports = [
            export_names(OsStr::new(first))?,
            export_names(OsStr::new(second))?,
        ];
        let runtime = runtime.try_clone()?;
        let parent = runtime_export_parent(&runtime)?;
        let destination = CString::new(name.as_bytes())?;
        require_absent(&parent, &destination)?;
        let (stage_name, stage) = create_stage(&parent)?;
        Ok(Self {
            runtime,
            parent,
            stage,
            stage_name,
            destination,
            reports,
            published: false,
        })
    }

    pub(in crate::snapshot_export) fn rows(&self, index: usize) -> io::Result<File> {
        Publication::create_leaf(&self.stage, &self.reports[index].0, libc::O_WRONLY)
    }

    pub(in crate::snapshot_export) fn manifest(&self, index: usize) -> io::Result<File> {
        Publication::create_leaf(&self.stage, &self.reports[index].1, libc::O_WRONLY)
    }

    pub(in crate::snapshot_export) fn completion(&self) -> io::Result<File> {
        Publication::create_leaf(&self.stage, COMPLETE, libc::O_WRONLY)
    }

    pub(in crate::snapshot_export) fn publish(
        &mut self,
        reports: [(File, File); 2],
        complete: File,
    ) -> io::Result<()> {
        for ((rows, manifest), (data, metadata)) in self.reports.iter().zip(reports) {
            self.sync(rows, &data)?;
            self.sync(manifest, &metadata)?;
        }
        self.sync(COMPLETE, &complete)?;
        self.stage.sync_all()?;
        Publication::check_parent(&self.runtime, &self.parent)?;
        let stage_id = identity(&self.stage)?;
        if entry_identity(&self.parent, &self.stage_name)? != stage_id {
            return Err(io::Error::other(
                "report directory changed before publication",
            ));
        }
        rename_noreplace(&self.parent, &self.stage_name, &self.destination)?;
        self.published = true;
        if entry_identity(&self.parent, &self.destination)? != stage_id {
            return Err(io::Error::other(
                "published report directory differs from its spool",
            ));
        }
        self.parent.sync_all()
    }

    fn sync(&self, name: &CStr, file: &File) -> io::Result<()> {
        if entry_identity(&self.stage, name)? != identity(file)? {
            return Err(io::Error::other(
                "report spool file changed before publication",
            ));
        }
        file.sync_all()
    }
}

impl Drop for ReportDirectory {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        for (rows, manifest) in &self.reports {
            let _ = unlink_at(&self.stage, rows, 0);
            let _ = unlink_at(&self.stage, manifest, 0);
        }
        let _ = unlink_at(&self.stage, COMPLETE, 0);
        clean_stage(&self.parent, &self.stage, &self.stage_name);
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
