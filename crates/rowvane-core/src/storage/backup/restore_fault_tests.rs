use super::fault_tests::{FaultFile, FaultIo, FaultRead, Shared, Temp, Trace, error, image, point};
use super::*;
use super::{native::NativeCopyIo, restore::restore_to};
use crate::limits::Limits;
use std::{cell::RefCell, rc::Rc};
struct FaultLock<L> {
    inner: L,
    trace: Shared,
}
impl<L: DirectoryLock> DirectoryLock for FaultLock<L> {
    fn synchronize(&mut self) -> std::io::Result<()> {
        point(&self.trace, "before", "lock-sync")?;
        self.inner.synchronize()?;
        point(&self.trace, "after", "lock-sync")
    }
}
struct FaultFs {
    inner: NativeFs,
    trace: Shared,
}
impl FaultFs {
    fn read_op<T>(&self, name: &str, f: impl FnOnce(&NativeFs) -> Result<T>) -> Result<T> {
        point(&self.trace, "before", name).map_err(error)?;
        let value = f(&self.inner)?;
        point(&self.trace, "after", name).map_err(error)?;
        Ok(value)
    }
    fn op<T>(&mut self, name: &str, f: impl FnOnce(&mut NativeFs) -> Result<T>) -> Result<T> {
        point(&self.trace, "before", name).map_err(error)?;
        let value = f(&mut self.inner)?;
        point(&self.trace, "after", name).map_err(error)?;
        Ok(value)
    }
}
impl StorageFs for FaultFs {
    type File = FaultFile<<NativeFs as StorageFs>::File>;
    type ReadFile = FaultRead<<NativeFs as StorageFs>::ReadFile>;
    type Lock = FaultLock<<NativeFs as StorageFs>::Lock>;
    fn available_space(&self) -> Result<u64> {
        self.read_op("space", |f| f.available_space())
    }
    fn root_empty(&self) -> Result<bool> {
        self.read_op("root-empty", |f| f.root_empty())
    }
    fn prepare_root(&mut self) -> Result<()> {
        self.op("prepare-root", |f| f.prepare_root())
    }
    fn sync_parent(&mut self) -> Result<()> {
        self.op("fs-parent-sync", |f| f.sync_parent())
    }
    fn create_dir(&mut self, d: StorageDir) -> Result<()> {
        self.op("fs-create-dir", |f| f.create_dir(d))
    }
    fn sync_dir(&mut self, d: StorageDir) -> Result<()> {
        self.op("fs-dir-sync", |f| f.sync_dir(d))
    }
    fn directory_exists(&self, d: StorageDir) -> Result<bool> {
        self.read_op("dir-exists", |f| f.directory_exists(d))
    }
    fn file_exists(&self, p: StorageFile) -> Result<bool> {
        self.read_op("file-exists", |f| f.file_exists(p))
    }
    fn create_lock(&mut self) -> Result<Self::Lock> {
        let inner = self.op("create-lock", |f| f.create_lock())?;
        Ok(FaultLock {
            inner,
            trace: self.trace.clone(),
        })
    }
    fn lock_existing(&mut self) -> Result<Self::Lock> {
        let inner = self.op("lock-existing", |f| f.lock_existing())?;
        Ok(FaultLock {
            inner,
            trace: self.trace.clone(),
        })
    }
    fn lock_existing_readonly(&mut self) -> Result<Self::Lock> {
        let inner = self.op("lock-ro", |f| f.lock_existing_readonly())?;
        Ok(FaultLock {
            inner,
            trace: self.trace.clone(),
        })
    }
    fn create_file(&mut self, p: StorageFile) -> Result<Self::File> {
        let inner = self.op("fs-create-file", |f| f.create_file(p))?;
        Ok(FaultFile {
            inner,
            trace: self.trace.clone(),
            role: format!("Fs:{p:?}"),
        })
    }
    fn open_file(&mut self, p: StorageFile) -> Result<Self::File> {
        let inner = self.op("fs-open-file", |f| f.open_file(p))?;
        Ok(FaultFile {
            inner,
            trace: self.trace.clone(),
            role: format!("Fs:{p:?}"),
        })
    }
    fn open_readonly(&mut self, p: StorageFile) -> Result<Self::ReadFile> {
        let inner = self.op("fs-open-ro", |f| f.open_readonly(p))?;
        Ok(FaultRead {
            inner,
            trace: self.trace.clone(),
            role: format!("Fs:{p:?}"),
        })
    }
    fn sync_existing(&mut self, p: StorageFile) -> Result<()> {
        self.op("fs-sync-existing", |f| f.sync_existing(p))
    }
    fn inventory(&mut self, d: StorageDir, l: usize) -> Result<Vec<StorageEntry>> {
        self.op("fs-inventory", |f| f.inventory(d, l))
    }
    fn remove_file(&mut self, p: StorageFile) -> Result<()> {
        self.op("fs-remove", |f| f.remove_file(p))
    }
    fn rename(&mut self, a: StorageFile, b: StorageFile) -> Result<()> {
        self.op("fs-rename", |f| f.rename(a, b))
    }
}
#[test]
fn every_restore_io_error_preserves_package_and_any_recoverable_target_remains_guarded() {
    let temp = Temp::new();
    let source = temp.0.join("source");
    let instance = Id::new("11111111-1111-4111-8111-111111111111").unwrap();
    drop(EngineStore::initialize(&source, instance, StoreOptions::default()).unwrap());
    let package = temp.0.join("package");
    let report = ColdSource::open(&source, Limits::default())
        .unwrap()
        .backup_to(&package, BackupLimits::default())
        .unwrap();
    let before = image(&package.join("data"));
    for short in [false, true] {
        let target = temp.0.join(format!("baseline-{short}"));
        let trace = Rc::new(RefCell::new(Trace {
            short,
            ..Trace::default()
        }));
        let mut io = FaultIo {
            inner: NativeCopyIo::for_restore(&package.join("data"), &target).unwrap(),
            trace: trace.clone(),
        };
        let fs = FaultFs {
            inner: NativeFs::new(&target).unwrap(),
            trace: trace.clone(),
        };
        let result = restore_to(
            &mut io,
            fs,
            report.clone(),
            StoreOptions::default(),
            BackupLimits::default(),
            &mut |_| {},
        )
        .unwrap();
        assert!(result.reconciliation_required);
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
                inner: NativeCopyIo::for_restore(&package.join("data"), &target).unwrap(),
                trace: trace.clone(),
            };
            let fs = FaultFs {
                inner: NativeFs::new(&target).unwrap(),
                trace: trace.clone(),
            };
            let result = restore_to(
                &mut io,
                fs,
                report.clone(),
                StoreOptions::default(),
                BackupLimits::default(),
                &mut |_| {},
            );
            assert!(
                result.is_err(),
                "restore short{short}/cut{cut}: unobserved fault"
            );
            drop(io);
            trace.borrow_mut().fail = None;
            if let Ok(mut store) = EngineStore::open(&target, StoreOptions::default()) {
                assert_eq!(
                    store.lifecycle(),
                    StoreLifecycle::ReconciliationRequired,
                    "restore short{short}/cut{cut}"
                );
                assert_eq!(store.published_commit(), 0);
                assert!(
                    matches!(store.checkpoint(),CheckpointOutcome::Rejected(e)if e.code=="RESTORE_RECONCILIATION_REQUIRED")
                );
                assert!(
                    matches!(store.register_producer(Id::new("22222222-2222-4222-8222-222222222222").unwrap(),crate::durable::RegistrationDefinition {label:"must not append".into()}),CommitOutcome::Rejected(e)if e.code=="RESTORE_RECONCILIATION_REQUIRED")
                );
            }
            assert_eq!(
                image(&package.join("data")),
                before,
                "restore short{short}/cut{cut}: package changed"
            );
        }
        eprintln!("restore native before/after I/O cuts short{short}: {cases}");
    }
}
