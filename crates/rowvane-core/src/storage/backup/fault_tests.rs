//! Native deterministic operation failures; persistence modeling follows inTask4.
use super::*;
use super::{
    copy::{CopyIo, Side, TreeEntry, copy_package, verify_package},
    native::NativeCopyIo,
    path::BackupPath,
};
use crate::{journal::JournalIo, limits::Limits};
use std::{
    cell::RefCell,
    fs,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    rc::Rc,
    sync::atomic::{AtomicU64, Ordering},
};
#[derive(Default)]
pub(super) struct Trace {
    pub(super) ops: Vec<String>,
    pub(super) fail: Option<usize>,
    pub(super) short: bool,
    pub(super) corrupt_role: Option<&'static str>,
    pub(super) corrupted: bool,
    pub(super) opaque: bool,
}
pub(super) type Shared = Rc<RefCell<Trace>>;
pub(super) fn point(t: &Shared, phase: &str, name: &str) -> io::Result<()> {
    let mut t = t.borrow_mut();
    let i = t.ops.len();
    t.ops.push(format!("{phase}:{name}"));
    if t.fail == Some(i) {
        Err(io::Error::other("injected backup I/O failure"))
    } else {
        Ok(())
    }
}
pub(super) fn error(_: io::Error) -> Error {
    Error::new("BACKUP_IO", "injected backup I/O failure")
}
pub(super) struct FaultRead<R> {
    pub(super) inner: R,
    pub(super) trace: Shared,
}
impl<R: Read> Read for FaultRead<R> {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        point(&self.trace, "before", "read")?;
        let n = if self.trace.borrow().short {
            b.len().min(31)
        } else {
            b.len()
        };
        let n = self.inner.read(&mut b[..n])?;
        point(&self.trace, "after", "read")?;
        Ok(n)
    }
}
impl<R: Seek> Seek for FaultRead<R> {
    fn seek(&mut self, s: SeekFrom) -> io::Result<u64> {
        point(&self.trace, "before", "readonly-seek")?;
        let n = self.inner.seek(s)?;
        point(&self.trace, "after", "readonly-seek")?;
        Ok(n)
    }
}
pub(super) struct FaultFile<F> {
    pub(super) inner: F,
    pub(super) trace: Shared,
    pub(super) role: String,
}
impl<F: Read> Read for FaultFile<F> {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        point(&self.trace, "before", "file-read")?;
        let n = self.inner.read(b)?;
        point(&self.trace, "after", "file-read")?;
        Ok(n)
    }
}
impl<F: Write> Write for FaultFile<F> {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        point(&self.trace, "before", "write")?;
        let n = if self.trace.borrow().short {
            b.len().min(31)
        } else {
            b.len()
        };
        let corrupt = {
            let mut trace = self.trace.borrow_mut();
            let yes = trace.corrupt_role == Some(self.role.as_str()) && !trace.corrupted && n > 0;
            if yes {
                trace.corrupted = true;
            }
            yes
        };
        let n = if corrupt {
            let mut altered = b[..n].to_vec();
            altered[0] ^= 1;
            self.inner.write(&altered)?
        } else {
            self.inner.write(&b[..n])?
        };
        point(&self.trace, "after", "write")?;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        point(&self.trace, "before", "flush")?;
        self.inner.flush()?;
        point(&self.trace, "after", "flush")
    }
}
impl<F: Seek> Seek for FaultFile<F> {
    fn seek(&mut self, s: SeekFrom) -> io::Result<u64> {
        point(&self.trace, "before", "seek")?;
        let n = self.inner.seek(s)?;
        point(&self.trace, "after", "seek")?;
        Ok(n)
    }
}
impl<F: JournalIo> JournalIo for FaultFile<F> {
    fn sync_all(&mut self) -> io::Result<()> {
        point(&self.trace, "before", "file-sync")?;
        self.inner.sync_all()?;
        point(&self.trace, "after", "file-sync")
    }
    fn set_len(&mut self, n: u64) -> io::Result<()> {
        point(&self.trace, "before", "truncate")?;
        self.inner.set_len(n)?;
        point(&self.trace, "after", "truncate")
    }
}
pub(super) struct FaultIo {
    pub(super) inner: NativeCopyIo,
    pub(super) trace: Shared,
}
impl FaultIo {
    fn op<T>(&mut self, name: &str, f: impl FnOnce(&mut NativeCopyIo) -> Result<T>) -> Result<T> {
        point(&self.trace, "before", name).map_err(error)?;
        let out = f(&mut self.inner)?;
        point(&self.trace, "after", name).map_err(error)?;
        Ok(out)
    }
}
impl CopyIo for FaultIo {
    type Reader = FaultRead<<NativeCopyIo as CopyIo>::Reader>;
    type File = FaultFile<<NativeCopyIo as CopyIo>::File>;
    fn prepare_target(&mut self) -> Result<()> {
        self.op("prepare-target", |i| i.prepare_target())
    }
    fn list(
        &mut self,
        s: Side,
        p: Option<&BackupPath>,
        n: usize,
        b: u64,
    ) -> Result<Vec<TreeEntry>> {
        let mut entries = self.op("list", |i| i.list(s, p, n, b))?;
        if self.trace.borrow().opaque && s == Side::Source && p.is_none() {
            use std::os::unix::ffi::OsStringExt;
            entries.push(TreeEntry {
                name: std::ffi::OsString::from_vec(vec![0xff]),
                kind: StorageEntryKind::File,
                bytes: 0,
            });
        }
        Ok(entries)
    }
    fn kind(&mut self, s: Side, p: &BackupPath) -> Result<StorageEntryKind> {
        self.op("kind", |i| i.kind(s, p))
    }
    fn read(&mut self, s: Side, p: &BackupPath) -> Result<Self::Reader> {
        let inner = self.op("open-read", |i| i.read(s, p))?;
        Ok(FaultRead {
            inner,
            trace: self.trace.clone(),
        })
    }
    fn create_dir(&mut self, p: &BackupPath) -> Result<()> {
        self.op("create-dir", |i| i.create_dir(p))
    }
    fn create_file(&mut self, s: Side, p: &BackupPath) -> Result<Self::File> {
        let inner = self.op("create-file", |i| i.create_file(s, p))?;
        Ok(FaultFile {
            inner,
            trace: self.trace.clone(),
            role: format!("{s:?}:{}", p.as_str()),
        })
    }
    fn sync_dir(&mut self, s: Side, p: Option<&BackupPath>) -> Result<()> {
        self.op("dir-sync", |i| i.sync_dir(s, p))
    }
    fn rename_completion(&mut self) -> Result<()> {
        self.op("completion-rename", |i| i.rename_completion())
    }
    fn sync_parent(&mut self) -> Result<()> {
        self.op("parent-sync", |i| i.sync_parent())
    }
    fn inspect_data(&mut self, l: &Limits) -> Result<ColdSourceReport> {
        self.op("inspect-data", |i| i.inspect_data(l))
    }
}
pub(super) struct Temp(pub(super) PathBuf);
impl Temp {
    pub(super) fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let base =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/backup-adapter-tests");
        fs::create_dir_all(&base).unwrap();
        let path = base.join(format!(
            "{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            fs::remove_dir_all(&self.0).unwrap();
        } else {
            eprintln!("preserved owned backup failure {}", self.0.display());
        }
    }
}
pub(super) fn image(root: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut out = std::collections::BTreeMap::new();
    for directory in ["", "checkpoints", "wal", "staging", "diagnostics"] {
        for e in fs::read_dir(root.join(directory)).unwrap() {
            let e = e.unwrap();
            if e.file_type().unwrap().is_file() {
                out.insert(
                    e.path().strip_prefix(root).unwrap().to_path_buf(),
                    fs::read(e.path()).unwrap(),
                );
            }
        }
    }
    out
}
#[test]
fn every_copy_io_failure_preserves_source_and_only_valid_complete_packages_are_usable() {
    let temp = Temp::new();
    let source = temp.0.join("source");
    let instance = Id::new("11111111-1111-4111-8111-111111111111").unwrap();
    drop(EngineStore::initialize(&source, instance, StoreOptions::default()).unwrap());
    let guard = ColdSource::open(&source, Limits::default()).unwrap();
    let expected = guard.report().clone();
    let before = image(&source);
    for short in [false, true] {
        let trace = Rc::new(RefCell::new(Trace {
            short,
            ..Trace::default()
        }));
        let baseline = temp.0.join(format!("baseline-{short}"));
        let mut io = FaultIo {
            inner: NativeCopyIo::new(&source, &baseline).unwrap(),
            trace: trace.clone(),
        };
        let report = copy_package(
            &mut io,
            &expected,
            &Limits::default(),
            &BackupLimits::default(),
        )
        .unwrap();
        assert_eq!(report.commit, 0);
        assert_eq!(report.files, 5);
        assert_eq!(report.directories, 4);
        assert_eq!(report.bytes, 1087);
        assert_eq!(
            fs::read(baseline.join("INDEX")).unwrap(),
            include_bytes!("../../../tests/fixtures/backup/INDEX-v1.bin")
        );
        assert_eq!(
            fs::read(baseline.join("COMPLETE")).unwrap(),
            include_bytes!("../../../tests/fixtures/backup/COMPLETE-v1.bin")
        );
        let cases = trace.borrow().ops.len();
        drop(io);
        for cut in 0..cases {
            let target = temp.0.join(format!("fault-{short}-{cut}"));
            let trace = Rc::new(RefCell::new(Trace {
                short,
                fail: Some(cut),
                ..Trace::default()
            }));
            let mut io = FaultIo {
                inner: NativeCopyIo::new(&source, &target).unwrap(),
                trace: trace.clone(),
            };
            let result = copy_package(
                &mut io,
                &expected,
                &Limits::default(),
                &BackupLimits::default(),
            );
            assert!(result.is_err(), "short{short}/cut{cut}: unobserved failure");
            trace.borrow_mut().fail = None;
            if target.join("COMPLETE").exists() {
                assert_eq!(
                    verify_package(&mut io, &Limits::default(), &BackupLimits::default()).unwrap(),
                    report,
                    "short{short}/cut{cut}"
                );
            } else {
                assert!(
                    verify_package(&mut io, &Limits::default(), &BackupLimits::default()).is_err()
                );
            }
            assert_eq!(
                image(&source),
                before,
                "short{short}/cut{cut}: source changed"
            );
        }
        eprintln!("backup native before/after I/O cuts short{short}: {cases}");
    }
}

#[test]
fn successful_but_corrupt_writes_and_opaque_names_never_earn_completion() {
    let temp = Temp::new();
    let source = temp.0.join("source");
    let id = Id::new("11111111-1111-4111-8111-111111111111").unwrap();
    drop(EngineStore::initialize(&source, id, StoreOptions::default()).unwrap());
    let guard = ColdSource::open(&source, Limits::default()).unwrap();
    let expected = guard.report().clone();
    let before = image(&source);
    for (case, role) in [
        Some("Data:IDENTITY"),
        Some("Package:INDEX"),
        Some("Package:COMPLETE.tmp"),
        None,
    ]
    .into_iter()
    .enumerate()
    {
        let target = temp.0.join(format!("corrupt-{case}"));
        let trace = Rc::new(RefCell::new(Trace {
            corrupt_role: role,
            opaque: role.is_none(),
            ..Trace::default()
        }));
        let mut io = FaultIo {
            inner: NativeCopyIo::new(&source, &target).unwrap(),
            trace: trace.clone(),
        };
        let error = copy_package(
            &mut io,
            &expected,
            &Limits::default(),
            &BackupLimits::default(),
        )
        .unwrap_err();
        if role.is_some() {
            assert!(trace.borrow().corrupted);
            assert_eq!(error.code, "CORRUPT_BACKUP");
        } else {
            assert_eq!(error.code, "BACKUP_UNSUPPORTED_ENTRY");
        }
        assert!(!target.join("COMPLETE").exists());
        assert_eq!(image(&source), before);
    }
}
