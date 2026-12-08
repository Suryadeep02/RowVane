mod crash_support;
#[allow(dead_code)]
mod oracle_support;
use crash_support::*;
use rowvane_core::{Identifier, durable::*, limits::Limits, storage::*};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};
fn image(root: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    fn visit(root: &Path, p: &Path, out: &mut BTreeMap<String, Option<Vec<u8>>>) {
        for e in fs::read_dir(p).unwrap() {
            let e = e.unwrap();
            let name = e
                .path()
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            if e.file_type().unwrap().is_dir() {
                out.insert(name, None);
                visit(root, &e.path(), out);
            } else {
                out.insert(name, Some(fs::read(e.path()).unwrap()));
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}
fn private_file(p: &Path, b: &[u8]) {
    fs::write(p, b).unwrap();
    fs::set_permissions(p, fs::Permissions::from_mode(0o600)).unwrap();
}
fn package(temp: &Temp) -> (PathBuf, PathBuf, BackupReport) {
    let root = temp.0.join("source");
    let mut store = EngineStore::initialize(&root, id(INSTANCE), StoreOptions::default()).unwrap();
    populate(&mut store);
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    success(store.submit(&id(PRODUCER), 2, request()));
    drop(store);
    let package = temp.0.join("package");
    let report = ColdSource::open(&root, Limits::default())
        .unwrap()
        .backup_to(&package, BackupLimits::default())
        .unwrap();
    (root, package, report)
}
fn denied(outcome: CommitOutcome) {
    assert!(
        matches!(outcome,CommitOutcome::Rejected(e)if e.code=="RESTORE_RECONCILIATION_REQUIRED"),
        "restore must refuse before preparation/retry"
    );
}
fn all_mutations_blocked<F: StorageFs>(store: &mut EngineStore<F>) {
    denied(store.create_table(id(TABLE), definition()));
    denied(store.register_view(
        id(VIEW),
        Identifier::new("totals", false).unwrap(),
        JOIN_SQL.into(),
    ));
    denied(store.apply_view_lifecycle(lifecycle_build()));
    denied(store.apply_view_lifecycle(lifecycle_replace()));
    denied(store.register_producer(
        id(PRODUCER),
        RegistrationDefinition {
            label: "crash-writer".into(),
        },
    ));
    denied(store.submit(&id(PRODUCER), 2, request()));
    denied(store.submit(&id(PRODUCER), 1, request()));
    denied(store.submit(
        &id(PRODUCER),
        3,
        Request {
            schema_versions: Default::default(),
            expected_commit: None,
            operations: vec![],
        },
    ));
    assert!(
        matches!(store.checkpoint(),CheckpointOutcome::Rejected(e)if e.code=="RESTORE_RECONCILIATION_REQUIRED")
    );
}

#[test]
fn protected_backup_restores_the_replaced_generation_and_keeps_writes_guarded() {
    let temp = Temp::new();
    let source = temp.0.join("source");
    let package = temp.0.join("package");
    let destination = temp.0.join("restored");
    let mut store =
        EngineStore::initialize(&source, id(INSTANCE), StoreOptions::default()).unwrap();
    populate(&mut store);
    success(store.apply_view_lifecycle(lifecycle_build()));
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    success(store.apply_view_lifecycle(lifecycle_replace()));
    let expected_base = store.base_snapshot().unwrap();
    let expected_view = store.snapshot(LIFECYCLE_VIEW).unwrap();
    drop(store);
    let before = image(&source);
    let stored = ColdSource::open(&source, Limits::default())
        .unwrap()
        .backup_to(&package, BackupLimits::default())
        .unwrap();
    let verified = verify_backup(&package, Limits::default(), BackupLimits::default()).unwrap();
    assert_eq!(stored, verified);
    assert_eq!(image(&source), before);
    restore_backup(
        &package,
        &destination,
        StoreOptions::default(),
        BackupLimits::default(),
    )
    .unwrap();
    let restored = image(&destination);
    let mut store = EngineStore::open(&destination, StoreOptions::default()).unwrap();
    assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
    assert_eq!(store.published_commit(), LIFECYCLE_REPLACE_CUT);
    assert_eq!(store.base_snapshot().unwrap(), expected_base);
    assert_eq!(store.snapshot(LIFECYCLE_VIEW).unwrap(), expected_view);
    assert_lifecycle(&store, 2);
    all_mutations_blocked(&mut store);
    drop(store);
    assert_eq!(image(&destination), restored);
}

#[test]
#[ignore = "requires an exact Stage A reader; run scripts/check-view-lifecycle-compat"]
fn exact_stage_a_reader_refuses_lifecycle_wal_and_checkpoints_without_modifying_history() {
    let probe = std::env::var_os("ROWVANE_STAGE_A_PROBE").expect("exact Stage A reader");
    let temp = Temp::new();
    let root = temp.0.join("engine");
    let run_predecessor = |expected: &str| {
        let before = image(&root);
        let output = std::process::Command::new(&probe)
            .arg(&root)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), expected);
        assert_eq!(image(&root), before);
    };
    let mut store = EngineStore::initialize(&root, id(INSTANCE), StoreOptions::default()).unwrap();
    populate(&mut store);
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);
    run_predecessor("READY 6");
    let mut store = EngineStore::open(&root, StoreOptions::default()).unwrap();
    let creation = success(store.apply_view_lifecycle(lifecycle_build()));
    drop(store);
    run_predecessor("REFUSED UNSUPPORTED_PAYLOAD_VERSION");
    let mut store = EngineStore::open(&root, StoreOptions::default()).unwrap();
    assert_eq!(
        success(store.apply_view_lifecycle(lifecycle_build())),
        creation
    );
    let replacement = success(store.apply_view_lifecycle(lifecycle_replace()));
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);
    run_predecessor("REFUSED UNSUPPORTED_CHECKPOINT_FORMAT");
    let mut store = EngineStore::open(&root, StoreOptions::default()).unwrap();
    assert_lifecycle(&store, 2);
    assert_eq!(
        success(store.apply_view_lifecycle(lifecycle_replace())),
        replacement
    );
    assert_eq!(store.published_commit(), LIFECYCLE_REPLACE_CUT);
}
#[test]
fn native_open_obeys_independent_durable_guard_before_same_cut_retry_or_checkpoint() {
    let temp = Temp::new();
    let root = temp.0.join("guarded");
    let instance = id("11111111-1111-4111-8111-111111111111");
    drop(EngineStore::initialize(&root, instance.clone(), StoreOptions::default()).unwrap());
    private_file(
        &root.join("RESTORE_REQUIRED"),
        include_bytes!("fixtures/backup/RESTORE_REQUIRED-v1.bin"),
    );
    let before = image(&root);
    let mut store = EngineStore::open(&root, StoreOptions::default()).unwrap();
    assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
    let status = store.restore_status().unwrap();
    assert_eq!(status.instance_id, instance);
    assert_eq!(status.commit, 0);
    assert!(status.reconciliation_required);
    assert_eq!(
        status.backup_index_sha256,
        "00a77aa8664e127f21be7fc61e37df71e774082a343e43ffba75571f7d118ccc"
    );
    assert_eq!(store.published_commit(), 0);
    all_mutations_blocked(&mut store);
    assert_eq!(image(&root), before);
    drop(store);
    let mut reopened = EngineStore::open(&root, StoreOptions::default()).unwrap();
    assert_eq!(reopened.lifecycle(), StoreLifecycle::ReconciliationRequired);
    all_mutations_blocked(&mut reopened);
    assert_eq!(image(&root), before);
}
#[test]
fn successful_restore_into_absent_or_empty_directory_preserves_all_bags_and_stays_readonly() {
    let temp = Temp::new();
    let (source, package, expected) = package(&temp);
    let original = image(&source);
    let original_package = image(&package);
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    for empty in [false, true] {
        let target = temp.0.join(format!("restore-{empty}"));
        if empty {
            fs::create_dir(&target).unwrap();
        }
        let report = restore_backup(
            &package,
            &target,
            StoreOptions::default(),
            BackupLimits::default(),
        )
        .unwrap();
        assert_eq!(report.backup, expected);
        assert_eq!(report.recovered_commit, NEW_COMMIT);
        assert_eq!(report.repaired_tail_bytes, 0);
        assert!(report.reconciliation_required);
        let mut store = EngineStore::open(&target, StoreOptions::default()).unwrap();
        assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
        assert_oracle(&store, &mut oracle);
        assert_eq!(
            store.restore_status().unwrap().backup_index_sha256,
            expected.index_sha256
        );
        let before = image(&target);
        all_mutations_blocked(&mut store);
        assert_eq!(image(&target), before);
        drop(store);
        let mut reopened = EngineStore::open(&target, StoreOptions::default()).unwrap();
        assert_cut(&reopened);
        all_mutations_blocked(&mut reopened);
        assert_eq!(image(&source), original);
        assert_eq!(image(&package), original_package);
    }
}
#[test]
fn invalid_package_existing_target_or_overlap_never_overwrites_evidence() {
    for variant in 0..5 {
        let temp = Temp::new();
        let (source, package, _) = package(&temp);
        let target = match variant {
            1 => package.join("nested-restore"),
            2 => source.clone(),
            _ => temp.0.join("restore"),
        };
        if variant == 0 {
            let p = package.join("COMPLETE");
            let mut b = fs::read(&p).unwrap();
            b.pop();
            private_file(&p, &b);
        } else if variant == 3 {
            fs::create_dir(&target).unwrap();
            private_file(&target.join("KEEP"), b"never overwrite");
        } else if variant == 4 {
            fs::remove_file(package.join("data/IDENTITY")).unwrap();
        }
        let source_before = image(&source);
        let package_before = image(&package);
        assert!(
            restore_backup(
                &package,
                &target,
                StoreOptions::default(),
                BackupLimits::default()
            )
            .is_err(),
            "variant{variant}"
        );
        assert_eq!(image(&source), source_before);
        assert_eq!(image(&package), package_before);
        if matches!(variant, 0 | 4) {
            assert!(!target.exists());
        }
        if variant == 3 {
            assert_eq!(fs::read(target.join("KEEP")).unwrap(), b"never overwrite");
        }
    }
}
#[test]
fn rebackup_of_guarded_source_keeps_original_guard_but_new_restore_uses_new_package_guard() {
    let temp = Temp::new();
    let (_source, package, first) = package(&temp);
    let target = temp.0.join("restored-once");
    restore_backup(
        &package,
        &target,
        StoreOptions::default(),
        BackupLimits::default(),
    )
    .unwrap();
    let old = fs::read(target.join("RESTORE_REQUIRED")).unwrap();
    let second = temp.0.join("second-package");
    let report = ColdSource::open(&target, Limits::default())
        .unwrap()
        .backup_to(&second, BackupLimits::default())
        .unwrap();
    assert_eq!(fs::read(second.join("data/RESTORE_REQUIRED")).unwrap(), old);
    assert_ne!(report.index_sha256, first.index_sha256);
    let again = temp.0.join("restored-twice");
    restore_backup(
        &second,
        &again,
        StoreOptions::default(),
        BackupLimits::default(),
    )
    .unwrap();
    let mut store = EngineStore::open(&again, StoreOptions::default()).unwrap();
    assert_eq!(
        store.restore_status().unwrap().backup_index_sha256,
        report.index_sha256
    );
    assert_ne!(fs::read(again.join("RESTORE_REQUIRED")).unwrap(), old);
    all_mutations_blocked(&mut store);
}
mod storage_support;
#[test]
fn malformed_future_or_mismatched_guard_refuses_before_any_recovery_write() {
    use rowvane_core::journal::JournalIo;
    use std::io::Write;
    let golden = include_bytes!("fixtures/backup/RESTORE_REQUIRED-v1.bin");
    for variant in 0..7 {
        let disk = storage_support::ModelFs::new();
        let instance = id("11111111-1111-4111-8111-111111111111");
        drop(
            EngineStore::initialize_with_fs(disk.clone(), instance, StoreOptions::default())
                .unwrap(),
        );
        let mut value: serde_json::Value =
            serde_json::from_slice(&golden[32..golden.len() - 16]).unwrap();
        match variant {
            0 => value["reconciliation_required"] = serde_json::json!(false),
            1 => value["format_version"] = serde_json::json!("2"),
            2 => value["semantic_version"] = serde_json::json!("2"),
            3 => value["instance_id"] = serde_json::json!(INSTANCE),
            4 => value["commit"] = serde_json::json!("1"),
            5 => value["logical_sha256"] = serde_json::json!("0".repeat(64)),
            _ => {
                value.as_object_mut().unwrap().remove("backup_index_sha256");
            }
        }
        let payload = serde_json::to_vec(&value).unwrap();
        let mut bytes = golden[..32].to_vec();
        bytes[16..24].copy_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes[24..28].copy_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
        let crc = crc32c::crc32c(&bytes[..28]);
        bytes[28..32].copy_from_slice(&crc.to_le_bytes());
        bytes.extend_from_slice(&payload);
        bytes.extend_from_slice(&(payload.len() as u64 + 48).to_le_bytes());
        bytes.extend_from_slice(b"RVNREND1");
        let mut fs = disk.clone();
        let mut file = fs.create_file(StorageFile::RestoreRequired).unwrap();
        file.write_all(&bytes).unwrap();
        file.sync_all().unwrap();
        fs.sync_dir(StorageDir::Root).unwrap();
        let before = disk.files();
        let start = disk.trace().len();
        assert!(
            EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).is_err(),
            "variant{variant}"
        );
        assert_eq!(disk.files(), before);
        for op in &disk.trace()[start..] {
            assert!(
                ![
                    "write:",
                    "sync:",
                    "sync-dir:",
                    "truncate:",
                    "rename:",
                    "create:"
                ]
                .iter()
                .any(|x| op.contains(x)),
                "variant{variant}:{op}"
            );
        }
    }
}
#[test]
fn marker_durability_precedes_authority_and_lock_contents_never_replace_the_owned_inode() {
    use std::os::unix::fs::MetadataExt;
    let temp = Temp::new();
    let source = temp.0.join("source");
    let mut store =
        EngineStore::initialize(&source, id(INSTANCE), StoreOptions::default()).unwrap();
    populate(&mut store);
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    success(store.submit(&id(PRODUCER), 2, request()));
    drop(store);
    private_file(&source.join("LOCK"), b"original opaque lock bytes");
    let package = temp.0.join("package");
    ColdSource::open(&source, Limits::default())
        .unwrap()
        .backup_to(&package, BackupLimits::default())
        .unwrap();
    let target = temp.0.join("restore");
    let mut inode = None;
    let mut phases = Vec::new();
    restore_backup_observed(
        &package,
        &target,
        StoreOptions::default(),
        BackupLimits::default(),
        |point| {
            phases.push(point);
            if point == RestorePoint::LockSynchronized {
                let m = fs::metadata(target.join("LOCK")).unwrap();
                inode = Some((m.dev(), m.ino()));
            }
            if point == RestorePoint::MarkerDurable {
                assert!(target.join("RESTORE_REQUIRED").is_file());
                assert!(!target.join("IDENTITY").exists());
                assert!(!target.join("MANIFEST").exists());
            }
            if matches!(
                point,
                RestorePoint::FilesCopied | RestorePoint::Recovered | RestorePoint::Verified
            ) {
                let m = fs::metadata(target.join("LOCK")).unwrap();
                assert_eq!(Some((m.dev(), m.ino())), inode);
                assert_eq!(
                    fs::read(target.join("LOCK")).unwrap(),
                    b"original opaque lock bytes"
                );
                assert_eq!(
                    EngineStore::open(&target, StoreOptions::default())
                        .err()
                        .unwrap()
                        .code,
                    "DATA_DIRECTORY_LOCKED"
                );
            }
        },
    )
    .unwrap();
    assert_eq!(
        phases,
        vec![
            RestorePoint::PackageVerified,
            RestorePoint::TargetPrepared,
            RestorePoint::LockSynchronized,
            RestorePoint::MarkerWritten,
            RestorePoint::MarkerSynchronized,
            RestorePoint::MarkerDurable,
            RestorePoint::FilesCopied,
            RestorePoint::Recovered,
            RestorePoint::Verified
        ]
    );
}
#[test]
fn interrupted_restore_hooks_never_leave_unmarked_readable_history() {
    for point in [
        RestorePoint::PackageVerified,
        RestorePoint::TargetPrepared,
        RestorePoint::LockSynchronized,
        RestorePoint::MarkerWritten,
        RestorePoint::MarkerSynchronized,
        RestorePoint::MarkerDurable,
        RestorePoint::FilesCopied,
        RestorePoint::Recovered,
        RestorePoint::Verified,
    ] {
        let temp = Temp::new();
        let (source, package, _) = package(&temp);
        let source_before = image(&source);
        let package_before = image(&package);
        let target = temp.0.join("restore");
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            restore_backup_observed(
                &package,
                &target,
                StoreOptions::default(),
                BackupLimits::default(),
                |seen| {
                    if seen == point {
                        panic!("owned restore boundary {point:?}");
                    }
                },
            )
        }));
        assert!(result.is_err());
        assert_eq!(image(&source), source_before);
        assert_eq!(image(&package), package_before);
        if target.join("MANIFEST").exists() {
            let mut store = EngineStore::open(&target, StoreOptions::default()).unwrap();
            assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
            assert_cut(&store);
            all_mutations_blocked(&mut store);
        } else {
            assert!(EngineStore::open(&target, StoreOptions::default()).is_err());
        }
    }
}
#[test]
fn valid_torn_tail_is_repaired_only_in_guarded_destination_after_package_verification() {
    use std::io::Write;
    let temp = Temp::new();
    let control = temp.0.join("control");
    let mut store =
        EngineStore::initialize(&control, id(INSTANCE), StoreOptions::default()).unwrap();
    populate(&mut store);
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    success(store.submit(&id(PRODUCER), 2, request()));
    let wal = StorageFile::Wal(2).relative();
    let cut = fs::metadata(control.join(&wal)).unwrap().len() as usize;
    success(store.submit(
        &id(PRODUCER),
        3,
        Request {
            schema_versions: Default::default(),
            expected_commit: None,
            operations: vec![],
        },
    ));
    drop(store);
    let frame = fs::read(control.join(&wal)).unwrap()[cut..].to_vec();
    let source = temp.0.join("source");
    let mut store =
        EngineStore::initialize(&source, id(INSTANCE), StoreOptions::default()).unwrap();
    populate(&mut store);
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    success(store.submit(&id(PRODUCER), 2, request()));
    drop(store);
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(source.join(&wal))
        .unwrap();
    file.write_all(&frame[..frame.len() - 8]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let source_before = image(&source);
    let package = temp.0.join("package");
    ColdSource::open(&source, Limits::default())
        .unwrap()
        .backup_to(&package, BackupLimits::default())
        .unwrap();
    let package_before = image(&package);
    let target = temp.0.join("restore");
    let report = restore_backup(
        &package,
        &target,
        StoreOptions::default(),
        BackupLimits::default(),
    )
    .unwrap();
    assert_eq!(report.repaired_tail_bytes, frame.len() as u64 - 8);
    assert_eq!(report.recovered_commit, NEW_COMMIT);
    assert_eq!(image(&source), source_before);
    assert_eq!(image(&package), package_before);
    let mut store = EngineStore::open(&target, StoreOptions::default()).unwrap();
    assert_cut(&store);
    assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
    all_mutations_blocked(&mut store);
    assert!(
        fs::read_dir(target.join("diagnostics"))
            .unwrap()
            .next()
            .is_some()
    );
    assert_eq!(fs::read(target.join(wal)).unwrap().len(), cut);
}
