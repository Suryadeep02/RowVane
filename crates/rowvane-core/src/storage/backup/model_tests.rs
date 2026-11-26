use super::{
    copy::{self, CopyIo, Side, TreeEntry},
    path::BackupPath,
    *,
};
use crate::storage_model as model;
use crate::{crash_support::*, journal::JournalIo, limits::Limits};
use model::{ModelEvents, ModelFs};
use std::{cell::RefCell, io::Write, rc::Rc};
struct ModelCopy {
    source: ModelFs,
    data: ModelFs,
    package: ModelFs,
    guard: Option<ColdSource<ModelFs>>,
    packaged_source: bool,
    packaged_data: bool,
}
impl ModelCopy {
    fn packaged(&self, side: Side) -> bool {
        match side {
            Side::Source => self.packaged_source,
            Side::Data => self.packaged_data,
            Side::Package => false,
        }
    }
    fn disk(&self, side: Side) -> &ModelFs {
        match side {
            Side::Source => &self.source,
            Side::Data => &self.data,
            Side::Package => &self.package,
        }
    }
}
impl CopyIo for ModelCopy {
    type Reader = model::ModelReadFile;
    type File = model::ModelFile;
    fn prepare_target(&mut self) -> Result<()> {
        self.package.prepare_root()?;
        self.package.sync_parent()?;
        self.package.create_dir_path("data")?;
        self.data.prepare_root()
    }
    fn list(
        &mut self,
        side: Side,
        path: Option<&BackupPath>,
        n: usize,
        _bytes: u64,
    ) -> Result<Vec<TreeEntry>> {
        let mut entries = self
            .disk(side)
            .list_path(path.map_or("", BackupPath::as_str), n)?
            .into_iter()
            .map(|(name, kind, bytes)| TreeEntry {
                name: name.into(),
                kind,
                bytes,
            })
            .collect::<Vec<_>>();
        if self.packaged(side) && path.is_none() {
            if entries.iter().any(|e| e.name == "MANIFEST") {
                return Err(Error::new(
                    "CORRUPT_BACKUP",
                    "ordinary authority in protected data",
                ));
            }
            let (_, kind, bytes) = self
                .package
                .list_path("", 4)?
                .into_iter()
                .find(|(n, _, _)| n == "ENGINE_MANIFEST")
                .ok_or_else(|| Error::new("MISSING_REFERENCED_FILE", "package authority absent"))?;
            if entries.len() >= n {
                return Err(resource());
            }
            entries.push(TreeEntry {
                name: "MANIFEST".into(),
                kind,
                bytes,
            });
        }
        Ok(entries)
    }
    fn kind(&mut self, side: Side, path: &BackupPath) -> Result<StorageEntryKind> {
        if self.packaged(side) && path.as_str() == "MANIFEST" {
            self.package.kind_path("ENGINE_MANIFEST")
        } else {
            self.disk(side).kind_path(path.as_str())
        }
    }
    fn read(&mut self, side: Side, path: &BackupPath) -> Result<Self::Reader> {
        if self.packaged(side) && path.as_str() == "MANIFEST" {
            self.package.read_path("ENGINE_MANIFEST")
        } else {
            self.disk(side).read_path(path.as_str())
        }
    }
    fn read_source_index(&mut self) -> Result<Self::Reader> {
        self.package.read_path("INDEX")
    }
    fn create_dir(&mut self, path: &BackupPath) -> Result<()> {
        self.data.create_dir_path(path.as_str())
    }
    fn create_file(&mut self, side: Side, path: &BackupPath) -> Result<Self::File> {
        if self.packaged(side) && path.as_str() == "MANIFEST" {
            self.package.create_path("ENGINE_MANIFEST")
        } else {
            self.disk(side).create_path(path.as_str())
        }
    }
    fn sync_dir(&mut self, side: Side, path: Option<&BackupPath>) -> Result<()> {
        self.disk(side)
            .sync_dir_path(path.map_or("", BackupPath::as_str))?;
        if matches!(side, Side::Package) && path.is_none() {
            self.data.sync_parent()?;
        }
        Ok(())
    }
    fn rename_completion(&mut self) -> Result<()> {
        self.package.rename_path("COMPLETE.tmp", "COMPLETE")
    }
    fn sync_parent(&mut self) -> Result<()> {
        self.package.sync_parent()
    }
    fn inspect_data(&mut self, limits: &Limits) -> Result<ColdSourceReport> {
        if self.guard.is_none() {
            self.guard = Some(ColdSource::open_with_fs(
                if self.packaged_data {
                    self.data.packaged_read(&self.package)
                } else {
                    self.data.clone()
                },
                limits.clone(),
            )?);
        }
        Ok(self.guard.as_ref().unwrap().report().clone())
    }
}
fn source() -> ModelFs {
    let disk = ModelFs::new();
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    populate(&mut store);
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    success(store.submit(&id(PRODUCER), 2, request()));
    drop(store);
    disk.create_dir_path("opaque").unwrap();
    disk.create_dir_path("opaque/empty").unwrap();
    let mut f = disk.create_path("opaque/note").unwrap();
    f.write_all(b"preserve unknown diagnostics").unwrap();
    f.sync_all().unwrap();
    drop(f);
    disk.sync_dir_path("opaque").unwrap();
    disk.sync_dir_path("").unwrap();
    disk
}
fn run_backup(source: &ModelFs, data: &ModelFs, package: &ModelFs) -> Result<BackupReport> {
    let cold = ColdSource::open_with_fs(source.clone(), Limits::default())?;
    let (_guard, report, limits) = cold.into_backup_parts();
    copy::copy_package(
        &mut ModelCopy {
            source: source.clone(),
            data: data.clone(),
            package: package.clone(),
            guard: None,
            packaged_source: false,
            packaged_data: true,
        },
        &report,
        &limits,
        &BackupLimits::default(),
    )
}
fn run_restore(data: &ModelFs, package: &ModelFs, target: &ModelFs) -> Result<RestoreReport> {
    let mut verify = ModelCopy {
        source: data.clone(),
        data: data.clone(),
        package: package.clone(),
        guard: None,
        packaged_source: false,
        packaged_data: true,
    };
    let report = copy::verify_package(&mut verify, &Limits::default(), &BackupLimits::default())?;
    let cold = verify.guard.take().unwrap();
    let (_guard, _, _) = cold.into_backup_parts();
    drop(verify);
    let mut install = ModelCopy {
        source: data.clone(),
        data: target.clone(),
        package: package.clone(),
        guard: None,
        packaged_source: true,
        packaged_data: false,
    };
    super::restore::restore_to(
        &mut install,
        target.clone(),
        report,
        StoreOptions::default(),
        BackupLimits::default(),
        &mut |_| {},
    )
}
fn attach(disks: &[(&str, &ModelFs)], fail: Option<usize>) -> Rc<RefCell<ModelEvents>> {
    let events = Rc::new(RefCell::new(ModelEvents {
        fail_at: fail,
        ..ModelEvents::default()
    }));
    for (label, disk) in disks {
        disk.observe(label, events.clone());
    }
    events
}
fn crash(disks: &[&ModelFs]) {
    for disk in disks {
        disk.stop_observing();
        disk.crash();
    }
}
fn preserve(seed: &str, events: &Rc<RefCell<ModelEvents>>, disks: &[(&str, &ModelFs)]) {
    let root =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/backup-artifacts");
    std::fs::create_dir_all(&root).unwrap();
    let files = disks
        .iter()
        .map(|(name, disk)| ((*name).to_string(), disk.files()))
        .collect::<std::collections::BTreeMap<_, _>>();
    std::fs::write(
        root.join(format!("failure-{seed}.json")),
        serde_json::to_vec_pretty(
            &serde_json::json!({"seed":seed,"trace":events.borrow().trace,"files":files}),
        )
        .unwrap(),
    )
    .unwrap();
}
#[test]
fn modeled_dropped_unsynchronized_backup_and_restore_cuts_preserve_source_and_guard_every_usable_target()
 {
    let mut oracle = crate::oracle_support::OracleClient::new().unwrap();
    let template = source();
    let original = template.files();
    let mut profiles = Vec::new();
    for short in [false, true] {
        let source = template.fork();
        let data = ModelFs::new();
        let package = ModelFs::new();
        if short {
            data.short_writes(31);
            package.short_writes(31);
        }
        let events = attach(
            &[("source", &source), ("data", &data), ("package", &package)],
            None,
        );
        let expected = run_backup(&source, &data, &package).unwrap();
        let trace = events.borrow().trace.clone();
        crash(&[&source, &data, &package]);
        let valid_data = data.fork();
        let valid_package = package.fork();
        for (cut, point) in trace.iter().enumerate() {
            let seed = format!("backup-v1-short{short}-cut{cut}");
            let source = template.fork();
            let data = ModelFs::new();
            let package = ModelFs::new();
            if short {
                data.short_writes(31);
                package.short_writes(31);
            }
            let events = attach(
                &[("source", &source), ("data", &data), ("package", &package)],
                Some(cut),
            );
            let checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                assert!(
                    run_backup(&source, &data, &package).is_err(),
                    "{seed}:{point}"
                );
                crash(&[&source, &data, &package]);
                assert_eq!(source.files(), original, "{seed}:source");
                let mut verify = ModelCopy {
                    source: source.clone(),
                    data: data.clone(),
                    package: package.clone(),
                    guard: None,
                    packaged_source: false,
                    packaged_data: true,
                };
                match copy::verify_package(
                    &mut verify,
                    &Limits::default(),
                    &BackupLimits::default(),
                ) {
                    Ok(actual) => {
                        assert_eq!(actual, expected, "{seed}");
                        drop(verify);
                        assert!(
                            EngineStore::open_with_fs(data.clone(), StoreOptions::default())
                                .is_err()
                        );
                        let target = ModelFs::new();
                        run_restore(&data, &package, &target).unwrap();
                        let store =
                            EngineStore::open_with_fs(target, StoreOptions::default()).unwrap();
                        assert_oracle(&store, &mut oracle);
                    }
                    Err(_) => assert!(
                        !package.files().contains_key("COMPLETE"),
                        "{seed}:durable completion invalid"
                    ),
                }
            }));
            if let Err(panic) = checked {
                preserve(
                    &seed,
                    &events,
                    &[("source", &source), ("data", &data), ("package", &package)],
                );
                std::panic::resume_unwind(panic);
            }
        }
        let data = valid_data.fork();
        let package = valid_package.fork();
        let target = ModelFs::new();
        if short {
            target.short_writes(31);
        }
        let package_image = package.files();
        let data_image = data.files();
        let events = attach(
            &[("data", &data), ("package", &package), ("target", &target)],
            None,
        );
        assert!(
            run_restore(&data, &package, &target)
                .unwrap()
                .reconciliation_required
        );
        let restore_trace = events.borrow().trace.clone();
        crash(&[&data, &package, &target]);
        let store = EngineStore::open_with_fs(target, StoreOptions::default()).unwrap();
        assert_oracle(&store, &mut oracle);
        drop(store);
        for (cut, point) in restore_trace.iter().enumerate() {
            let seed = format!("restore-v1-short{short}-cut{cut}");
            let data = valid_data.fork();
            let package = valid_package.fork();
            let target = ModelFs::new();
            if short {
                target.short_writes(31);
            }
            let events = attach(
                &[("data", &data), ("package", &package), ("target", &target)],
                Some(cut),
            );
            let checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                assert!(
                    run_restore(&data, &package, &target).is_err(),
                    "{seed}:{point}"
                );
                crash(&[&data, &package, &target]);
                assert_eq!(data.files(), data_image, "{seed}:package data");
                assert_eq!(package.files(), package_image, "{seed}:package");
                if let Ok(mut store) =
                    EngineStore::open_with_fs(target.clone(), StoreOptions::default())
                {
                    assert_eq!(
                        store.lifecycle(),
                        StoreLifecycle::ReconciliationRequired,
                        "{seed}"
                    );
                    assert_oracle(&store, &mut oracle);
                    assert!(
                        matches!(store.submit(&id(PRODUCER),2,request()),CommitOutcome::Rejected(e)if e.code=="RESTORE_RECONCILIATION_REQUIRED")
                    );
                    assert!(
                        matches!(store.checkpoint(),CheckpointOutcome::Rejected(e)if e.code=="RESTORE_RECONCILIATION_REQUIRED")
                    );
                    drop(store);
                    target.crash();
                    assert_eq!(
                        EngineStore::open_with_fs(target.clone(), StoreOptions::default())
                            .unwrap()
                            .lifecycle(),
                        StoreLifecycle::ReconciliationRequired
                    );
                }
            }));
            if let Err(panic) = checked {
                preserve(
                    &seed,
                    &events,
                    &[("data", &data), ("package", &package), ("target", &target)],
                );
                std::panic::resume_unwind(panic);
            }
        }
        profiles.push(serde_json::json!({"short_write_bytes":if short{Some(31)}else{None},"backup_cuts":trace.len(),"restore_cuts":restore_trace.len(),"external_acknowledged_cut":"7","oracle":"match","source_and_package_unchanged":true,"modeled_unsynchronized_loss":true,"power_loss_validated":false}));
    }
    let root =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/backup-artifacts");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(
        root.join(format!("model-{}.json", std::process::id())),
        serde_json::to_vec_pretty(&profiles).unwrap(),
    )
    .unwrap();
    eprintln!(
        "backup persistence model: {}",
        serde_json::to_string(&profiles).unwrap()
    );
}
