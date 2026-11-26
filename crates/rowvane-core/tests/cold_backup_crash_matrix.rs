mod crash_support;
#[allow(dead_code)]
mod oracle_support;
#[path = "../../../testkit/native_crash_supervisor.rs"]
mod supervisor;
use crash_support::*;
use rowvane_core::{limits::Limits, storage::*};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
};
use supervisor::{ColdPhase as Phase, Supervisor};
fn image(root: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Option<Vec<u8>>>) {
        if !dir.exists() {
            return;
        }
        for entry in fs::read_dir(dir).unwrap() {
            let p = entry.unwrap().path();
            let name = p.strip_prefix(root).unwrap().to_str().unwrap().into();
            if p.is_dir() {
                out.insert(name, None);
                walk(root, &p, out);
            } else {
                out.insert(name, Some(fs::read(p).unwrap()));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}
fn pause(phase: Phase) -> ! {
    println!(
        "ROWVANE_PHASE {}",
        serde_json::json!({"phase":phase.name(),"commit":7})
    );
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}
#[test]
fn owned_cold_backup_restore_child() {
    let Some(root) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let root = PathBuf::from(root).canonicalize().unwrap();
    let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../.tools/native-crash-tests")
        .canonicalize()
        .unwrap();
    assert!(root.starts_with(parent));
    let temp = root.parent().unwrap();
    assert_eq!(
        fs::read(temp.join("OWNED_TEST_DIRECTORY")).unwrap(),
        b"rowvane disposable native crash test"
    );
    let phase = Phase::parse(&std::env::var("ROWVANE_CRASH_CHILD_PHASE").unwrap())
        .expect("enumerated cold point");
    if phase.is_backup() {
        let report = ColdSource::open(&root, Limits::default())
            .unwrap()
            .backup_to_observed(temp.join("package"), BackupLimits::default(), |p| {
                if Phase::Backup(p) == phase {
                    pause(phase)
                }
            })
            .unwrap();
        assert_eq!(report.commit, 7);
        assert_eq!(phase, Phase::BackupResponse);
        pause(phase);
    } else {
        let report = restore_backup_observed(
            temp.join("package"),
            temp.join("restored"),
            StoreOptions::default(),
            BackupLimits::default(),
            |p| {
                if Phase::Restore(p) == phase {
                    pause(phase)
                }
            },
        )
        .unwrap();
        assert!(report.reconciliation_required);
        assert_eq!(report.recovered_commit, 7);
        assert_eq!(phase, Phase::RestoreResponse);
        pause(phase);
    }
}
#[test]
fn owned_cold_sigkill_boundaries_preserve_source_completion_and_guarded_replacement() {
    #[cfg(unix)]
    use std::os::unix::process::ExitStatusExt;
    let exe = std::env::current_exe().unwrap();
    let binary_sha = format!("{:x}", Sha256::digest(fs::read(&exe).unwrap()));
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    let mut reports = Vec::new();
    for phase in Phase::ALL {
        let temp = Temp::new();
        fs::write(
            temp.0.join("OWNED_TEST_DIRECTORY"),
            b"rowvane disposable native crash test",
        )
        .unwrap();
        let root = temp.0.join("source");
        let package = temp.0.join("package");
        let target = temp.0.join("restored");
        let mut store =
            EngineStore::initialize(&root, id(INSTANCE), StoreOptions::default()).unwrap();
        populate(&mut store);
        assert!(matches!(
            store.checkpoint(),
            CheckpointOutcome::Completed(_)
        ));
        success(store.submit(&id(PRODUCER), 2, request()));
        drop(store);
        // Independently acknowledged request/cut, outside engine state.
        let mut acknowledged = fs::File::create(temp.0.join("acknowledged.json")).unwrap();
        acknowledged.write_all(&serde_json::to_vec(&serde_json::json!({"producer":PRODUCER,"sequence":"2","request":request(),"acknowledged_cut":"7"})).unwrap()).unwrap();
        acknowledged.sync_all().unwrap();
        drop(acknowledged);
        fs::create_dir(root.join("opaque")).unwrap();
        fs::create_dir(root.join("opaque/empty")).unwrap();
        fs::write(root.join("opaque/note"), b"preserved unknown diagnostic").unwrap();
        // An exact valid incomplete next-frame header must remain in source/package.
        let mut wal = fs::OpenOptions::new()
            .append(true)
            .open(root.join(StorageFile::Wal(1).relative()))
            .unwrap();
        wal.write_all(&include_bytes!("fixtures/journal/frame-v1.bin")[..7])
            .unwrap();
        wal.sync_all().unwrap();
        drop(wal);
        use std::os::unix::fs::PermissionsExt;
        for p in [root.join("opaque"), root.join("opaque/empty")] {
            fs::set_permissions(p, fs::Permissions::from_mode(0o700)).unwrap();
        }
        fs::set_permissions(root.join("opaque/note"), fs::Permissions::from_mode(0o600)).unwrap();
        let before = image(&root);
        if !phase.is_backup() {
            ColdSource::open(&root, Limits::default())
                .unwrap()
                .backup_to(&package, BackupLimits::default())
                .unwrap();
        }
        let package_before = if phase.is_backup() {
            None
        } else {
            Some(image(&package))
        };
        let mut child =
            Supervisor::launch_cold(&exe, &root, phase, &temp.0.join("child-stderr.log"));
        let status = child.kill_and_wait();
        #[cfg(unix)]
        assert_eq!(status.signal(), Some(9));
        assert_eq!(image(&root), before, "{}:source", phase.name());
        let verified = verify_backup(&package, Limits::default(), BackupLimits::default());
        let mut recovered = false;
        if phase.is_backup() {
            assert_eq!(
                verified.is_ok(),
                phase.completion_replaced(),
                "{}",
                phase.name()
            );
            if let Ok(report) = &verified {
                assert_eq!(report.commit, 7);
                let mut logical = image(&package.join("data"));
                assert!(!logical.contains_key("MANIFEST"));
                logical.insert(
                    "MANIFEST".into(),
                    Some(fs::read(package.join("ENGINE_MANIFEST")).unwrap()),
                );
                assert_eq!(logical, before);
            }
        } else {
            assert_eq!(
                image(&package),
                package_before.unwrap(),
                "{}:package",
                phase.name()
            );
            assert!(verified.is_ok());
            match EngineStore::open(&target, StoreOptions::default()) {
                Ok(mut store) => {
                    recovered = true;
                    assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
                    assert_oracle(&store, &mut oracle);
                    assert!(
                        matches!(store.submit(&id(PRODUCER),2,request()),CommitOutcome::Rejected(e)if e.code=="RESTORE_RECONCILIATION_REQUIRED")
                    );
                    assert!(
                        matches!(store.checkpoint(),CheckpointOutcome::Rejected(e)if e.code=="RESTORE_RECONCILIATION_REQUIRED")
                    );
                    drop(store);
                    assert_eq!(
                        EngineStore::open(&target, StoreOptions::default())
                            .unwrap()
                            .lifecycle(),
                        StoreLifecycle::ReconciliationRequired
                    );
                }
                Err(e) => assert!(!phase.authority_installed(), "{}:{}", phase.name(), e.code),
            }
        }
        reports.push(serde_json::json!({"profile":"cold-native-process-crash","seed":"two-table-cut7-torn7-v1","binary_sha256":binary_sha,"os":std::env::consts::OS,"architecture":std::env::consts::ARCH,"filesystem":supervisor::filesystem_name(&root),"phase":phase.name(),"external_acknowledged_cut":"7","source_unchanged":true,"package_verified":verified.is_ok(),"restored_target_readable":recovered,"any_readable_restore_guarded":true,"oracle":"match for every recovered target","power_loss_validated":false}));
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/backup-artifacts");
    fs::create_dir_all(&root).unwrap();
    let path = root.join(format!("native-{}-{binary_sha}.json", std::process::id()));
    fs::write(&path, serde_json::to_vec_pretty(&reports).unwrap()).unwrap();
    eprintln!(
        "cold backup/restore owned SIGKILL boundaries:23; report {}",
        path.display()
    );
}
