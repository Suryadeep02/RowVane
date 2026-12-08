use super::*;
use super::{
    copy::{CopyIo, Side, TreeEntry},
    path::BackupPath,
};
use crate::{journal::JournalIo, limits::Limits};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};
fn io_error() -> Error {
    Error::new(
        "BACKUP_IO",
        "local backup filesystem operation failed; preserve partial evidence",
    )
}
fn unsupported() -> Error {
    Error::new(
        "BACKUP_UNSUPPORTED_ENTRY",
        "backup refuses symbolic links, special files and nonUTF8 entries",
    )
}
fn info(path: &Path) -> Result<fs::Metadata> {
    let m = fs::symlink_metadata(path).map_err(|_| io_error())?;
    if m.file_type().is_symlink() || (!m.is_dir() && !m.is_file()) {
        return Err(unsupported());
    }
    if m.permissions().mode() & 0o077 != 0 {
        return Err(Error::new(
            "INSECURE_PERMISSIONS",
            "backup paths must be accessible only to their owner",
        ));
    }
    Ok(m)
}
pub(super) struct NativeCopyIo {
    source: PathBuf,
    target: PathBuf,
    guard: Option<ColdSource<NativeFs>>,
    direct_data: bool,
    source_packaged: bool,
    data_packaged: bool,
    key: Option<std::sync::Arc<crate::privacy::WorkspaceKey>>,
}
impl NativeCopyIo {
    pub(super) fn with_key(
        mut self,
        key: Option<std::sync::Arc<crate::privacy::WorkspaceKey>>,
    ) -> Self {
        self.key = key;
        self
    }
    pub(super) fn inspected_source(&mut self) -> Result<&mut ColdSource<NativeFs>> {
        self.guard.as_mut().ok_or_else(io_error)
    }

    pub fn new(source: &Path, target: &Path) -> Result<Self> {
        let source = source.canonicalize().map_err(|_| io_error())?;
        let target = NativeFs::new(target)?.root_path().to_path_buf();
        if source.starts_with(&target) || target.starts_with(&source) {
            return Err(Error::new(
                "BACKUP_PATH_OVERLAP",
                "backup source and package paths must be disjoint",
            ));
        }
        Ok(Self {
            source,
            target,
            guard: None,
            direct_data: false,
            source_packaged: false,
            data_packaged: true,
            key: None,
        })
    }
    pub fn for_package(target: &Path) -> Result<Self> {
        let target = NativeFs::new(target)?.root_path().to_path_buf();
        Ok(Self {
            source: target.join("data"),
            target,
            guard: None,
            direct_data: false,
            source_packaged: false,
            data_packaged: true,
            key: None,
        })
    }
    pub fn for_restore(source: &Path, target: &Path) -> Result<Self> {
        let mut io = Self::new(source, target)?;
        io.direct_data = true;
        io.source_packaged = true;
        io.data_packaged = false;
        Ok(io)
    }
    pub fn package_path(&self) -> &Path {
        &self.target
    }
    pub fn release_inspected_state(&mut self) -> Result<OwnedDirectory<NativeFs>> {
        let guard = self.guard.take().ok_or_else(io_error)?;
        let (directory, _, _) = guard.into_backup_parts();
        Ok(directory)
    }
    fn root(&self, side: Side) -> Result<PathBuf> {
        let p = match side {
            Side::Source => self.source.clone(),
            Side::Data => {
                let m = info(&self.target)?;
                if !m.is_dir() {
                    return Err(unsupported());
                }
                if self.direct_data {
                    self.target.clone()
                } else {
                    self.target.join("data")
                }
            }
            Side::Package => self.target.clone(),
        };
        if !info(&p)?.is_dir() {
            return Err(unsupported());
        }
        Ok(p)
    }
    fn path(&self, side: Side, path: Option<&BackupPath>, missing_leaf: bool) -> Result<PathBuf> {
        let mut p = self.root(side)?;
        let packaged = match side {
            Side::Source => self.source_packaged,
            Side::Data => self.data_packaged,
            Side::Package => false,
        };
        if packaged && path.is_some_and(|p| p.as_str() == "MANIFEST") {
            let p = p.parent().ok_or_else(io_error)?.join("ENGINE_MANIFEST");
            match fs::symlink_metadata(&p) {
                Ok(_) => {
                    if !info(&p)?.is_file() {
                        return Err(unsupported());
                    }
                }
                Err(e) if missing_leaf && e.kind() == io::ErrorKind::NotFound => {}
                Err(_) => return Err(io_error()),
            }
            return Ok(p);
        }
        if let Some(path) = path {
            let mut components = path.as_str().split('/').peekable();
            while let Some(c) = components.next() {
                p.push(c);
                match fs::symlink_metadata(&p) {
                    Ok(_) => {
                        let m = info(&p)?;
                        if components.peek().is_some() && !m.is_dir() {
                            return Err(unsupported());
                        }
                    }
                    Err(e)
                        if e.kind() == io::ErrorKind::NotFound
                            && missing_leaf
                            && components.peek().is_none() => {}
                    Err(_) => return Err(io_error()),
                }
            }
        }
        Ok(p)
    }
}
pub(super) struct BackupRead(File);
impl Read for BackupRead {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        self.0.read(b)
    }
}
pub(super) struct BackupFile(File);
impl Read for BackupFile {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        self.0.read(b)
    }
}
impl Write for BackupFile {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.0.write(b)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}
impl Seek for BackupFile {
    fn seek(&mut self, s: SeekFrom) -> io::Result<u64> {
        self.0.seek(s)
    }
}
impl JournalIo for BackupFile {
    fn sync_all(&mut self) -> io::Result<()> {
        self.0.sync_all()
    }
    fn set_len(&mut self, n: u64) -> io::Result<()> {
        self.0.set_len(n)
    }
}
impl CopyIo for NativeCopyIo {
    fn workspace_key(&self) -> Option<&crate::privacy::WorkspaceKey> {
        self.key.as_deref()
    }
    type Reader = BackupRead;
    type File = BackupFile;
    fn prepare_target(&mut self) -> Result<()> {
        let mut target = NativeFs::new(&self.target)?;
        if !target.root_empty()? {
            return Err(Error::new(
                "DIRECTORY_NOT_EMPTY",
                "backup destination must be absent or empty",
            ));
        }
        target.prepare_root()?;
        target.sync_parent()?;
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700);
        builder
            .create(self.target.join("data"))
            .map_err(|_| io_error())
    }
    fn list(
        &mut self,
        side: Side,
        path: Option<&BackupPath>,
        max_entries: usize,
        max_bytes: u64,
    ) -> Result<Vec<TreeEntry>> {
        let dir = self.path(side, path, false)?;
        if !info(&dir)?.is_dir() {
            return Err(unsupported());
        }
        let mut out = Vec::new();
        let mut bytes = 256u64;
        let packaged = match side {
            Side::Source => self.source_packaged,
            Side::Data => self.data_packaged,
            Side::Package => false,
        };
        if packaged && path.is_none() {
            let m = info(&dir.parent().ok_or_else(io_error)?.join("ENGINE_MANIFEST"))?;
            bytes = bytes.saturating_add((8 + 4 * std::mem::size_of::<TreeEntry>()) as u64);
            if !m.is_file() {
                return Err(unsupported());
            }
            if max_entries == 0 || bytes > max_bytes {
                return Err(resource());
            }
            out.try_reserve(1).map_err(|_| resource())?;
            out.push(TreeEntry {
                name: "MANIFEST".into(),
                kind: StorageEntryKind::File,
                bytes: m.len(),
            });
        }
        for e in fs::read_dir(dir).map_err(|_| io_error())? {
            let e = e.map_err(|_| io_error())?;
            let name = e.file_name();
            if packaged && path.is_none() && name == "MANIFEST" {
                return Err(Error::new(
                    "CORRUPT_BACKUP",
                    "protected payload contains ordinary engine authority",
                ));
            }
            if name.to_str().is_none() {
                return Err(unsupported());
            }
            let m = info(&e.path())?;
            let extra = (name.capacity() + 4 * std::mem::size_of::<TreeEntry>()) as u64;
            bytes = bytes.saturating_add(extra);
            if out.len() >= max_entries || bytes > max_bytes {
                return Err(resource());
            }
            out.try_reserve(1).map_err(|_| resource())?;
            out.push(TreeEntry {
                name,
                kind: if m.is_dir() {
                    StorageEntryKind::Directory
                } else {
                    StorageEntryKind::File
                },
                bytes: if m.is_file() { m.len() } else { 0 },
            });
        }
        Ok(out)
    }
    fn kind(&mut self, side: Side, path: &BackupPath) -> Result<StorageEntryKind> {
        let m = info(&self.path(side, Some(path), false)?)?;
        Ok(if m.is_dir() {
            StorageEntryKind::Directory
        } else {
            StorageEntryKind::File
        })
    }
    fn read(&mut self, side: Side, path: &BackupPath) -> Result<Self::Reader> {
        let path = self.path(side, Some(path), false)?;
        if !info(&path)?.is_file() {
            return Err(unsupported());
        }
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .map_err(|_| io_error())?;
        if !file.metadata().map_err(|_| io_error())?.is_file() {
            return Err(unsupported());
        }
        Ok(BackupRead(file))
    }
    fn read_source_index(&mut self) -> Result<Self::Reader> {
        if !self.source_packaged {
            return Err(unsupported());
        }
        let parent = self.source.parent().ok_or_else(io_error)?;
        if !info(parent)?.is_dir() {
            return Err(unsupported());
        }
        let path = parent.join("INDEX");
        if !info(&path)?.is_file() {
            return Err(unsupported());
        }
        Ok(BackupRead(
            OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW)
                .open(path)
                .map_err(|_| io_error())?,
        ))
    }
    fn create_dir(&mut self, path: &BackupPath) -> Result<()> {
        let path = self.path(Side::Data, Some(path), true)?;
        let mut b = fs::DirBuilder::new();
        b.mode(0o700);
        b.create(path).map_err(|_| io_error())
    }
    fn create_file(&mut self, side: Side, path: &BackupPath) -> Result<Self::File> {
        if side == Side::Source {
            return Err(unsupported());
        }
        let path = self.path(side, Some(path), true)?;
        let file = OpenOptions::new()
            .write(true)
            .read(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .map_err(|_| io_error())?;
        Ok(BackupFile(file))
    }
    fn sync_dir(&mut self, side: Side, path: Option<&BackupPath>) -> Result<()> {
        if side == Side::Source {
            return Err(unsupported());
        }
        let p = self.path(side, path, false)?;
        if !info(&p)?.is_dir() {
            return Err(unsupported());
        }
        File::open(p)
            .and_then(|f| f.sync_all())
            .map_err(|_| io_error())
    }
    fn rename_completion(&mut self) -> Result<()> {
        let a = BackupPath::new("COMPLETE.tmp", &BackupLimits::default())?;
        let b = BackupPath::new("COMPLETE", &BackupLimits::default())?;
        let a = self.path(Side::Package, Some(&a), false)?;
        let b = self.path(Side::Package, Some(&b), true)?;
        if b.try_exists().map_err(|_| io_error())? {
            return Err(io_error());
        }
        fs::rename(a, b).map_err(|_| io_error())
    }
    fn sync_parent(&mut self) -> Result<()> {
        File::open(self.target.parent().ok_or_else(io_error)?)
            .and_then(|f| f.sync_all())
            .map_err(|_| io_error())
    }
    fn inspect_data(&mut self, limits: &Limits) -> Result<ColdSourceReport> {
        if self.guard.is_none() {
            let root = self.root(Side::Data)?;
            let fs = if self.data_packaged {
                NativeFs::for_packaged_read(root)?
            } else {
                NativeFs::new(root)?
            };
            self.guard = Some(ColdSource::open_with_fs_key(
                fs,
                limits.clone(),
                self.key.clone(),
            )?);
        }
        Ok(self.guard.as_ref().expect("inspected").report().clone())
    }
}
