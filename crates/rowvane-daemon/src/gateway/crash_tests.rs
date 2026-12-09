use super::*;
use crate::{gateway::ComparisonPackage, supervisor::Supervisor};
use rowvane_core::{
    Identifier, Value as Cell,
    durable::{StableReceipt, request_sha256},
    storage::{CommitPoint, StoreOptions},
};
use std::{
    fs,
    io::Write,
    os::unix::{fs::DirBuilderExt, process::ExitStatusExt},
    path::PathBuf,
};

const CUT: u64 = 3;
const MARKER: &str = "owned RowVane gateway process fixture";

fn id(tail: u64) -> Id {
    Id::new(&format!("24460d1e-a893-4c7d-ad9d-{tail:012x}")).unwrap()
}

fn owned_parent() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/native-gateway-tests")
}

struct Root(PathBuf);

impl Root {
    fn new() -> Self {
        Self::with_options(StoreOptions::default())
    }

    fn with_options(options: StoreOptions) -> Self {
        let parent = owned_parent();
        fs::create_dir_all(&parent).unwrap();
        let root = parent.join(crate::session::random_id().unwrap());
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        fs::DirBuilder::new()
            .mode(0o700)
            .create(root.join("gateway"))
            .unwrap();
        fs::write(root.join("OWNED_TEST_DIRECTORY"), MARKER).unwrap();
        let mut store = EngineStore::initialize(root.join("data"), id(900), options).unwrap();
        let definition = serde_json::from_value(json!({
            "name":"items","primary_key_column_id":id(901),"columns":[
                {"column_id":id(901),"name":"id","type":"int64","nullable":false}
            ],
        }))
        .unwrap();
        assert!(matches!(
            store.create_table(id(902), definition),
            CommitOutcome::Committed(_)
        ));
        assert!(matches!(
            store.register_view(
                id(903),
                Identifier::new("items_count", false).unwrap(),
                "SELECT COUNT(*) AS n FROM items".into()
            ),
            CommitOutcome::Committed(_)
        ));
        let mut gateway = Gateway::open(&root.join("gateway"), &mut store).unwrap();
        gateway
            .ledger
            .register(&id(904), "Process fixture")
            .unwrap();
        assert_eq!(store.published_commit(), CUT);
        Self(root)
    }
}

#[test]
fn encrypted_workspace_backup_verifies_engine_and_gateway_with_one_key() {
    use super::super::{
        backup_workspace, check_reconciliation_decisions, gateway_retention,
        inspect_reconciliation, prepare_reconciliation_decisions, record_reconciliation_decisions,
        restore_workspace_with_startup, verify_workspace_backup,
    };
    use crate::{cli::ApiLimits, startup_config::StartupConfig};
    use rowvane_core::{
        privacy::WorkspaceKey,
        storage::{BackupLimits, CheckpointOutcome, ColdSource},
    };
    use std::os::unix::fs::OpenOptionsExt;
    let options = StoreOptions {
        disk_state: true,
        workspace_key: Some(std::sync::Arc::new(WorkspaceKey::generate().unwrap())),
        ..StoreOptions::default()
    };
    let root = Root::with_options(options.clone());
    let data = root.0.join("data");
    let gateway_path = root.0.join("gateway");
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    let standalone = id(955);
    assert!(matches!(
        store.register_producer(
            standalone.clone(),
            rowvane_core::durable::RegistrationDefinition {
                label: "rotation fixture".into()
            }
        ),
        CommitOutcome::Committed(_)
    ));
    assert!(matches!(
        store.submit(&standalone, 1, request(1, 44).1),
        CommitOutcome::Committed(_)
    ));
    let captured_cut = store.published_commit();
    let mut gateway = Gateway::open(&gateway_path, &mut store).unwrap();
    let (pending, request) = request(1, 987_654_321);
    gateway.ledger.admit(&pending, &request).unwrap();
    drop(gateway);
    drop(store);
    let limits = BackupLimits::default();
    let source = ColdSource::open_with_options(&data, &options).unwrap();
    let inventory =
        serde_json::to_value(gateway_retention(&source, &gateway_path, &limits).unwrap()).unwrap();
    assert_eq!(inventory["body_count"], 1);
    assert!(inventory["stored_body_bytes"].as_u64().unwrap() > 96);
    drop(source);
    let package = root.0.join("encrypted-workspace");
    let backup = backup_workspace(&data, &gateway_path, &package, &options, &limits).unwrap();
    assert_eq!(
        backup.gateway.clients[0].disposition.as_deref(),
        Some("accepted")
    );
    assert_eq!(
        verify_workspace_backup(&package, &options, &limits).unwrap(),
        backup
    );
    assert!(verify_workspace_backup(&package, &StoreOptions::default(), &limits).is_err());
    let standalone = root.0.join("encrypted-engine");
    let engine = ColdSource::open_with_options(&data, &options)
        .unwrap()
        .backup_to(&standalone, limits.clone())
        .unwrap();
    let paired = crate::backup_inventory::workspace(&package, &options, &limits, None).unwrap();
    let isolated =
        crate::backup_inventory::engine(&standalone, &options, limits.clone(), None).unwrap();
    assert_eq!(paired["commit"], captured_cut.to_string());
    assert_eq!(
        paired["reports"],
        json!([{
            "view_id":id(903),"name":"items_count","generation":"1",
        }])
    );
    assert_eq!(paired["reports"], isolated["reports"]);
    assert_eq!(isolated["engine_index_sha256"], engine.index_sha256);
    for inventory in [&paired, &isolated] {
        assert_eq!(inventory["sources"], json!([]));
        assert!(!inventory.to_string().contains("987654321"));
        assert!(inventory.get("authentication").is_none());
        assert!(inventory.get("gateway").is_none());
    }
    let wrong = StoreOptions {
        workspace_key: Some(std::sync::Arc::new(WorkspaceKey::generate().unwrap())),
        ..options.clone()
    };
    for (key, code) in [
        (&StoreOptions::default(), "KEY_REQUIRED"),
        (&wrong, "KEY_AUTHENTICATION"),
    ] {
        assert_eq!(
            crate::backup_inventory::engine(&standalone, key, limits.clone(), None)
                .unwrap_err()
                .code,
            code
        );
        assert_eq!(
            crate::backup_inventory::workspace(&package, key, &limits, None)
                .unwrap_err()
                .code,
            code
        );
    }
    let output = root.0.join("restored-workspace");
    let key_path = root.0.join("wrapped.key");
    let instance = u128::from_str_radix(&id(900).as_str().replace('-', ""), 16).unwrap();
    let packet = options
        .workspace_key
        .as_ref()
        .unwrap()
        .wrap_recovery_key(instance.to_be_bytes(), b"fixture passphrase")
        .unwrap();
    let mut key_file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&key_path)
        .unwrap();
    key_file.write_all(&packet).unwrap();
    key_file.sync_all().unwrap();
    let settings: ApiLimits =
        serde_json::from_value(serde_json::json!({"disk_state":true})).unwrap();
    let key_path = crate::keyfile::anchored_path(&key_path).unwrap();
    let startup = StartupConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        true,
        None,
        Some(&key_path),
        Some(&settings),
    )
    .unwrap();
    let prepared =
        restore_workspace_with_startup(&package, &output, &options, &limits, &startup).unwrap();
    let receipt = serde_json::to_value(prepared).unwrap();
    assert_eq!(receipt["reconciliation_required"], true);
    let config_path = output.join("config.json").canonicalize().unwrap();
    assert_eq!(receipt["config_path"], config_path.to_str().unwrap());
    let config: serde_json::Value =
        serde_json::from_slice(&fs::read(config_path).unwrap()).unwrap();
    assert_eq!(config["key_file"], key_path.to_str().unwrap());
    assert_eq!(config["limits"]["disk_state"], true);
    assert_eq!(fs::read(&key_path).unwrap(), packet);
    assert_eq!(fs::read_dir(output.join("runtime")).unwrap().count(), 0);
    let store = EngineStore::open(output.join("engine"), options.clone()).unwrap();
    assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
    assert_eq!(store.published_commit(), captured_cut);
    drop(store);

    let key = std::sync::Arc::new(
        options
            .workspace_key
            .as_ref()
            .unwrap()
            .generate_replacement()
            .unwrap(),
    );
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    let rotation = store.rotate_key(std::sync::Arc::clone(&key));
    assert!(
        matches!(rotation, CheckpointOutcome::Completed(_)),
        "{rotation:?}"
    );
    let updated = StoreOptions {
        workspace_key: Some(key),
        ..options.clone()
    };
    let mut gateway = Gateway::open(&gateway_path, &mut store).unwrap();
    assert_eq!(gateway.ledger.retention_usage().unwrap().0, 1);
    assert!(gateway.ledger.acknowledge(&pending).is_err());
    drop(gateway);
    drop(store);
    let new_package = root.0.join("rotated-workspace");
    let rotated = backup_workspace(&data, &gateway_path, &new_package, &updated, &limits).unwrap();
    assert_eq!(
        rotated.gateway.clients[0].disposition.as_deref(),
        Some("accepted")
    );
    assert!(verify_workspace_backup(&new_package, &options, &limits).is_err());
    assert!(verify_workspace_backup(&package, &updated, &limits).is_err());
    assert_eq!(
        verify_workspace_backup(&package, &options, &limits).unwrap(),
        backup
    );
    assert_eq!(
        verify_workspace_backup(&new_package, &updated, &limits).unwrap(),
        rotated
    );
    assert_eq!(backup.engine.commit, rotated.engine.commit);
    assert_ne!(backup.engine.logical_sha256, rotated.engine.logical_sha256);
    let comparison = Some(ComparisonPackage {
        path: &new_package,
        options: &updated,
    });
    let report = serde_json::to_value(
        inspect_reconciliation(&output, comparison, &options, &limits).unwrap(),
    )
    .unwrap();
    assert_eq!(report["submission_evidence"][0]["requires_decision"], true);
    let confirmation = root.0.join("decision.json");
    let wrong_comparison = Some(ComparisonPackage {
        path: &new_package,
        options: &options,
    });
    assert!(
        prepare_reconciliation_decisions(
            &output,
            wrong_comparison,
            Some(&confirmation),
            &options,
            &limits
        )
        .is_err()
    );
    assert!(!confirmation.exists());
    let mut prepared = serde_json::to_value(
        prepare_reconciliation_decisions(
            &output,
            comparison,
            Some(&confirmation),
            &options,
            &limits,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(prepared["report_sha256"], report["report_sha256"]);
    assert_eq!(
        prepared["decisions"],
        json!([{
            "slot":1,"generation":"1","sequence":"1","submission_id":pending.id,
            "request_sha256":pending.sha256,"action":null,
        }])
    );
    assert!(!prepared.to_string().contains("987654321"));
    assert!(
        check_reconciliation_decisions(&output, comparison, &confirmation, &options, &limits)
            .is_err()
    );
    prepared["decisions"][0]["action"] = json!("discard");
    fs::write(&confirmation, serde_json::to_vec(&prepared).unwrap()).unwrap();
    let checked = serde_json::to_value(
        check_reconciliation_decisions(&output, comparison, &confirmation, &options, &limits)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(checked["status"], "valid");
    assert_eq!(checked["decision_count"], 1);
    assert!(
        record_reconciliation_decisions(&output, comparison, &confirmation, &options, &limits)
            .is_ok()
    );
}

impl Drop for Root {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("Retained owned gateway test fixture {}", self.0.display());
        } else {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}

fn request(sequence: u64, value: i64) -> (Submission, Request) {
    let request = Request {
        schema_versions: Default::default(),
        expected_commit: None,
        operations: vec![Mutation::Insert {
            table_id: id(902).as_str().into(),
            row: vec![Cell::Int64(Some(value))],
        }],
    };
    let key = Submission {
        client: ClientKey {
            slot: 1,
            generation: 1,
        },
        sequence,
        id: id(904 + sequence),
        sha256: request_sha256(&request).unwrap(),
    };
    (key, request)
}

fn pause(phase: &str, commit: u64) -> ! {
    println!("ROWVANE_PHASE {}", json!({"phase":phase,"commit":commit}));
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}

#[test]
fn owned_gateway_child() {
    let Some(root) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let root = PathBuf::from(root).canonicalize().unwrap();
    assert!(root.starts_with(owned_parent().canonicalize().unwrap()));
    assert_eq!(
        fs::read_to_string(root.join("OWNED_TEST_DIRECTORY")).unwrap(),
        MARKER
    );
    let phase = std::env::var("ROWVANE_CRASH_CHILD_PHASE").unwrap();
    let mut store = EngineStore::open(root.join("data"), StoreOptions::default()).unwrap();
    let mut gateway = Gateway::open(&root.join("gateway"), &mut store).unwrap();
    let (key, request) = request(1, 42);
    if phase == "before_acceptance" {
        pause(&phase, store.published_commit());
    }
    gateway.ledger.admit(&key, &request).unwrap();
    if phase == "accepted" {
        pause(&phase, store.published_commit());
    }
    gateway.ledger.assign(&key).unwrap();
    if phase == "assigned" {
        pause(&phase, store.published_commit());
    }
    let phase_for_engine = phase.clone();
    store.set_observer(move |point, state| {
        if (point, phase_for_engine.as_str()) == (CommitPoint::BeforeAppend, "before_engine_append")
            || (point, phase_for_engine.as_str())
                == (CommitPoint::Synchronized, "engine_synchronized")
            || (point, phase_for_engine.as_str()) == (CommitPoint::Published, "engine_published")
        {
            pause(&phase_for_engine, state.commit());
        }
    });
    assert!(gateway.drive_one(&mut store));
    if phase == "receipt_stored" {
        pause(&phase, store.published_commit());
    }
    gateway.ledger.acknowledge(&key).unwrap();
    assert_eq!(phase, "client_acknowledged");
    pause(&phase, store.published_commit());
}

#[test]
fn owned_process_kills_preserve_the_gateway_receipt_barrier_and_one_engine_effect() {
    let executable = std::env::current_exe().unwrap();
    let child = "gateway::runtime::crash_tests::owned_gateway_child";
    for (phase, observed) in [
        ("before_acceptance", CUT),
        ("accepted", CUT),
        ("assigned", CUT),
        ("before_engine_append", CUT),
        ("engine_synchronized", CUT),
        ("engine_published", CUT + 1),
        ("receipt_stored", CUT + 1),
        ("client_acknowledged", CUT + 1),
    ] {
        let root = Root::new();
        let mut process = Supervisor::launch_controlled(
            &executable,
            &root.0,
            child,
            phase,
            observed,
            &root.0.join("child.stderr"),
        );
        assert_eq!(process.kill_and_wait().signal(), Some(libc::SIGKILL));
        let mut store = EngineStore::open(root.0.join("data"), StoreOptions::default()).unwrap();
        let mut gateway = Gateway::open(&root.0.join("gateway"), &mut store).unwrap();
        let (key, typed) = request(1, 42);
        let before = CUT + u64::from(phase != "before_acceptance");
        if phase == "before_acceptance" {
            assert!(gateway.ledger.lookup(&key).unwrap().is_none());
            assert_eq!(
                gateway.ledger.resolve_or_fence(&key).unwrap().state,
                DeliveryState::Fenced
            );
            assert_eq!(
                gateway.ledger.admit(&key, &typed).unwrap().state,
                DeliveryState::Fenced
            );
        } else {
            while gateway.drive_one(&mut store) {}
            assert!(!gateway.faulted, "{phase}");
            let receipt = gateway.ledger.lookup(&key).unwrap().unwrap();
            assert_eq!(receipt.engine_sequence, Some(1), "{phase}");
            assert_eq!(
                receipt.receipt,
                Some(Receipt::Committed(StableReceipt {
                    commit: DecimalU64::new(CUT + 1),
                    operation_count: DecimalU64::new(1),
                    changed_key_count: DecimalU64::new(1),
                })),
                "{phase}"
            );
            assert_eq!(gateway.ledger.admit(&key, &typed).unwrap(), receipt);
            gateway.ledger.acknowledge(&key).unwrap();
        }
        assert_eq!(store.published_commit(), before, "{phase}");
        let (next, next_typed) = request(2, 43);
        gateway.ledger.admit(&next, &next_typed).unwrap();
        assert!(gateway.drive_one(&mut store));
        assert!(!gateway.drive_one(&mut store));
        assert_eq!(store.published_commit(), before + 1, "{phase}");
        assert_eq!(
            store
                .producer_status(gateway.producer())
                .unwrap()
                .high_water_sequence,
            before + 1 - CUT
        );
        let snapshot = store.snapshot(id(903).as_str()).unwrap();
        assert_eq!(
            snapshot.result.rows().keys().next().unwrap(),
            &vec![Cell::Int128(Some(i128::from(before + 1 - CUT)))]
        );
    }
}

#[test]
fn cold_capture_preserves_a_retained_sqlite_wal_without_delivering_queued_work() {
    use super::super::cold::ColdGateway;
    use rowvane_core::{
        limits::Limits,
        storage::{BackupLimits, ColdSource},
    };
    let executable = std::env::current_exe().unwrap();
    let child = "gateway::runtime::crash_tests::owned_gateway_child";
    for (phase, engine_commit, disposition) in [
        ("accepted", CUT, "accepted"),
        ("engine_synchronized", CUT + 1, "assigned"),
    ] {
        let root = Root::new();
        let mut process = Supervisor::launch_controlled(
            &executable,
            &root.0,
            child,
            phase,
            CUT,
            &root.0.join("child.stderr"),
        );
        assert_eq!(process.kill_and_wait().signal(), Some(libc::SIGKILL));
        let path = root.0.join("gateway");
        let main_before = fs::read(path.join("delivery.sqlite3")).unwrap();
        let wal_before = fs::read(path.join("delivery.sqlite3-wal")).unwrap();
        assert!(!wal_before.is_empty());
        let engine = ColdSource::open(root.0.join("data"), Limits::default()).unwrap();
        assert_eq!(engine.report().commit, engine_commit);
        let gateway = ColdGateway::lock(&path).unwrap();
        let captured = root.0.join("captured");
        let report = gateway
            .capture(&engine, &captured, &BackupLimits::default())
            .unwrap();
        assert_eq!(report.ledger_high_water.get(), 0);
        assert_eq!(
            report.engine_high_water.get(),
            u64::from(engine_commit == CUT + 1)
        );
        assert_eq!(report.clients[0].disposition.as_deref(), Some(disposition));
        assert_eq!(
            fs::read(captured.join("delivery.sqlite3")).unwrap(),
            main_before
        );
        assert_eq!(
            fs::read(captured.join("delivery.sqlite3-wal")).unwrap(),
            wal_before
        );
        assert!(!captured.join("delivery.sqlite3-shm").exists());
        assert_eq!(
            fs::read(path.join("delivery.sqlite3")).unwrap(),
            main_before
        );
        assert_eq!(
            fs::read(path.join("delivery.sqlite3-wal")).unwrap(),
            wal_before
        );
    }
}

#[test]
fn a_paired_backup_binds_both_stopped_sources_and_refuses_an_omitted_gateway_wal() {
    use super::super::{backup_workspace, verify_workspace_backup};
    use rowvane_core::storage::BackupLimits;
    let root = Root::new();
    let executable = std::env::current_exe().unwrap();
    let mut process = Supervisor::launch_controlled(
        &executable,
        &root.0,
        "gateway::runtime::crash_tests::owned_gateway_child",
        "accepted",
        CUT,
        &root.0.join("child.stderr"),
    );
    assert_eq!(process.kill_and_wait().signal(), Some(libc::SIGKILL));
    let data = root.0.join("data");
    let gateway = root.0.join("gateway");
    let destination = root.0.join("workspace-backup");
    let limits = BackupLimits::default();
    let before = fs::read(gateway.join("delivery.sqlite3-wal")).unwrap();
    let saved = backup_workspace(
        &data,
        &gateway,
        &destination,
        &StoreOptions::default(),
        &limits,
    )
    .unwrap();
    assert_eq!(saved.engine.commit.get(), CUT);
    assert_eq!(
        saved.gateway.clients[0].disposition.as_deref(),
        Some("accepted")
    );
    assert_eq!(
        verify_workspace_backup(&destination, &StoreOptions::default(), &limits).unwrap(),
        saved
    );
    assert_eq!(
        fs::read(gateway.join("delivery.sqlite3-wal")).unwrap(),
        before
    );
    fs::rename(
        destination.join("gateway/delivery.sqlite3-wal"),
        root.0.join("preserved-wal"),
    )
    .unwrap();
    assert!(verify_workspace_backup(&destination, &StoreOptions::default(), &limits).is_err());
    assert_eq!(
        fs::read(gateway.join("delivery.sqlite3-wal")).unwrap(),
        before
    );
}

#[test]
fn paired_backup_refuses_a_damaged_or_missing_source_wal_with_committed_gateway_work() {
    use super::super::backup_workspace;
    use rowvane_core::storage::BackupLimits;
    for damage in ["missing", "header", "page"] {
        let root = Root::new();
        let mut process = Supervisor::launch_controlled(
            &std::env::current_exe().unwrap(),
            &root.0,
            "gateway::runtime::crash_tests::owned_gateway_child",
            "accepted",
            CUT,
            &root.0.join("child.stderr"),
        );
        assert_eq!(process.kill_and_wait().signal(), Some(libc::SIGKILL));
        let gateway = root.0.join("gateway");
        let wal = gateway.join("delivery.sqlite3-wal");
        let mut bytes = fs::read(&wal).unwrap();
        if damage == "missing" {
            fs::rename(&wal, root.0.join("original-wal")).unwrap();
        } else {
            let offset = if damage == "header" { 0 } else { 32 + 24 };
            bytes[offset] ^= 1;
            fs::write(&wal, &bytes).unwrap();
        }
        let package = root.0.join("backup");
        let result = backup_workspace(
            &root.0.join("data"),
            &gateway,
            &package,
            &StoreOptions::default(),
            &BackupLimits::default(),
        );
        assert_eq!(
            result.unwrap_err().code,
            "CORRUPT_GATEWAY_WAL",
            "fixture: {damage}"
        );
        assert!(!package.join("COMPLETE").exists());
        if damage == "missing" {
            assert!(!wal.exists());
        } else {
            assert_eq!(fs::read(wal).unwrap(), bytes);
        }
    }
}

#[test]
fn paired_backup_completion_requires_both_verified_components() {
    use super::super::workspace_backup::{
        WorkspaceBackupPoint, backup_workspace_observed, verify_workspace_backup,
    };
    use rowvane_core::storage::BackupLimits;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let root = Root::new();
    let data = root.0.join("data");
    let gateway = root.0.join("gateway");
    let limits = BackupLimits::default();
    for (index, phase) in [
        WorkspaceBackupPoint::GatewayVerified,
        WorkspaceBackupPoint::EngineVerified,
        WorkspaceBackupPoint::CompletionVerified,
        WorkspaceBackupPoint::Published,
    ]
    .into_iter()
    .enumerate()
    {
        let package = root.0.join(format!("interrupted-{index}"));
        let interrupted = catch_unwind(AssertUnwindSafe(|| {
            backup_workspace_observed(
                &data,
                &gateway,
                &package,
                &StoreOptions::default(),
                &limits,
                |point| assert_ne!(point, phase, "owned workspace backup interruption"),
            )
        }));
        assert!(
            interrupted.is_err(),
            "backup returned before the {phase:?} interruption: {interrupted:?}"
        );
        let result = verify_workspace_backup(&package, &StoreOptions::default(), &limits);
        if phase == WorkspaceBackupPoint::Published {
            assert_eq!(result.unwrap().engine.commit.get(), CUT);
        } else {
            assert!(!package.join("COMPLETE").exists());
            assert!(result.is_err());
        }
    }

    let second = Root::new();
    let package = root.0.join("foreign-gateway");
    let result = backup_workspace_observed(
        &data,
        &second.0.join("gateway"),
        &package,
        &StoreOptions::default(),
        &limits,
        |_| {},
    );
    assert_eq!(result.unwrap_err().code, "GATEWAY_ENGINE_MISMATCH");
    assert!(!package.join("COMPLETE").exists());

    for child in ["engine", "gateway"] {
        let package = root.0.join(format!("moved-{child}"));
        let moved = root.0.join(format!("kept-{child}"));
        let result = backup_workspace_observed(
            &data,
            &gateway,
            &package,
            &StoreOptions::default(),
            &limits,
            |point| {
                if point == WorkspaceBackupPoint::CompletionVerified {
                    fs::rename(package.join(child), &moved).unwrap();
                }
            },
        );
        assert!(result.is_err());
        assert!(!package.join("COMPLETE").exists());
        assert!(moved.is_dir());
    }
}

#[test]
fn opening_with_a_divergent_engine_digest_refuses_to_deliver() {
    let root = Root::new();
    let mut store = EngineStore::open(root.0.join("data"), StoreOptions::default()).unwrap();
    let mut gateway = Gateway::open(&root.0.join("gateway"), &mut store).unwrap();
    let (key, typed) = request(1, 42);
    gateway.ledger.admit(&key, &typed).unwrap();
    let assigned = gateway.ledger.assign(&key).unwrap();
    let (_, changed) = request(1, 41);
    let outcome = store.submit(gateway.producer(), 1, changed);
    let CommitOutcome::Committed(DurableReceipt::Data(receipt)) = outcome else {
        panic!("{outcome:?}");
    };
    gateway
        .ledger
        .record_terminal(&assigned, Receipt::Committed(receipt))
        .unwrap();
    drop(gateway);
    assert_eq!(
        Gateway::open(&root.0.join("gateway"), &mut store)
            .err()
            .unwrap()
            .code,
        "GATEWAY_ENGINE_MISMATCH"
    );
    assert_eq!(store.published_commit(), CUT + 1);
}

#[test]
fn a_one_ahead_assignment_cannot_hide_a_retained_receipt_past_the_engine_cut() {
    let root = Root::new();
    let mut store = EngineStore::open(root.0.join("data"), StoreOptions::default()).unwrap();
    let mut gateway = Gateway::open(&root.0.join("gateway"), &mut store).unwrap();
    let (first, typed) = request(1, 42);
    gateway.ledger.admit(&first, &typed).unwrap();
    let assigned = gateway.ledger.assign(&first).unwrap();
    let CommitOutcome::Committed(DurableReceipt::Data(mut receipt)) =
        store.submit(gateway.producer(), assigned.sequence, typed)
    else {
        panic!("commit")
    };
    receipt.commit = DecimalU64::new(CUT + 10);
    gateway
        .ledger
        .record_terminal(&assigned, Receipt::Committed(receipt))
        .unwrap();
    gateway.ledger.acknowledge(&first).unwrap();
    let (second, typed) = request(2, 43);
    gateway.ledger.admit(&second, &typed).unwrap();
    let assigned = gateway.ledger.assign(&second).unwrap();
    assert!(matches!(
        store.submit(gateway.producer(), assigned.sequence, typed),
        CommitOutcome::Committed(_)
    ));
    drop(gateway);
    assert_eq!(
        Gateway::open(&root.0.join("gateway"), &mut store)
            .err()
            .unwrap()
            .code,
        "GATEWAY_ENGINE_MISMATCH"
    );
    assert_eq!(store.published_commit(), CUT + 2);
}

fn legacy_schema(root: &Root) -> rusqlite::Connection {
    let db = rusqlite::Connection::open(root.0.join("gateway/delivery.sqlite3")).unwrap();
    db.execute_batch(
        "DROP INDEX one_legacy_registration;
        ALTER TABLE clients DROP COLUMN retirement_id;
        ALTER TABLE clients DROP COLUMN legacy_registration_id;
        PRAGMA user_version = 1;",
    )
    .unwrap();
    db
}

#[test]
fn a_divergent_legacy_engine_position_refuses_startup_before_migrating_the_schema() {
    let root = Root::new();
    let db = legacy_schema(&root);
    db.execute(
        "UPDATE ledger SET producer_registration_commit = ?1",
        [CUT.saturating_add(1).to_be_bytes()],
    )
    .unwrap();
    drop(db);
    let mut store = EngineStore::open(root.0.join("data"), StoreOptions::default()).unwrap();
    assert_eq!(
        Gateway::open(&root.0.join("gateway"), &mut store)
            .err()
            .unwrap()
            .code,
        "GATEWAY_ENGINE_MISMATCH"
    );
    let db = rusqlite::Connection::open(root.0.join("gateway/delivery.sqlite3")).unwrap();
    let format = db
        .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
        .unwrap();
    assert_eq!(format, 1);
    assert_eq!(store.published_commit(), CUT);
}

#[test]
fn a_legacy_assignment_one_engine_receipt_ahead_migrates_and_keeps_one_effect() {
    let root = Root::new();
    let mut store = EngineStore::open(root.0.join("data"), StoreOptions::default()).unwrap();
    let mut gateway = Gateway::open(&root.0.join("gateway"), &mut store).unwrap();
    let (key, typed) = request(1, 42);
    gateway.ledger.admit(&key, &typed).unwrap();
    let assigned = gateway.ledger.assign(&key).unwrap();
    let CommitOutcome::Committed(DurableReceipt::Data(receipt)) =
        store.submit(gateway.producer(), assigned.sequence, typed)
    else {
        panic!("assigned request must commit");
    };
    drop(gateway);
    drop(legacy_schema(&root));
    let mut gateway = Gateway::open(&root.0.join("gateway"), &mut store).unwrap();
    assert!(gateway.drive_one(&mut store));
    assert!(!gateway.drive_one(&mut store));
    assert_eq!(
        gateway.ledger.lookup(&key).unwrap().unwrap().receipt,
        Some(Receipt::Committed(receipt))
    );
    assert_eq!(store.published_commit(), CUT + 1);
}

#[test]
fn a_guarded_restore_inspects_legacy_pending_work_without_migrating_or_delivering() {
    use rowvane_core::{
        limits::Limits,
        storage::{BackupLimits, ColdSource, restore_backup},
    };
    let root = Root::new();
    let data = root.0.join("data");
    let gateway_path = root.0.join("gateway");
    let mut store = EngineStore::open(&data, StoreOptions::default()).unwrap();
    let mut gateway = Gateway::open(&gateway_path, &mut store).unwrap();
    let (key, typed) = request(1, 42);
    let queued = gateway.ledger.admit(&key, &typed).unwrap();
    drop(gateway);
    drop(store);
    drop(legacy_schema(&root));

    let package = root.0.join("package");
    ColdSource::open(&data, Limits::default())
        .unwrap()
        .backup_to(&package, BackupLimits::default())
        .unwrap();
    let restored = root.0.join("restored");
    restore_backup(
        &package,
        &restored,
        StoreOptions::default(),
        BackupLimits::default(),
    )
    .unwrap();
    let mut store = EngineStore::open(&restored, StoreOptions::default()).unwrap();
    assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
    let mut gateway = Gateway::open(&gateway_path, &mut store).unwrap();
    assert_eq!(gateway.ledger.lookup(&key).unwrap(), Some(queued));
    let slots = gateway
        .execute(GatewayRoute::SlotInventory, &[], store.lifecycle())
        .unwrap();
    assert_eq!(slots["slots"][0]["latest"]["state"], "accepted");
    assert!(!gateway.drive_one(&mut store));
    assert_eq!(store.published_commit(), CUT);
    drop(gateway);
    let db = rusqlite::Connection::open(gateway_path.join("delivery.sqlite3")).unwrap();
    let format = db
        .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
        .unwrap();
    assert_eq!(format, 1);
}

#[test]
fn opening_after_a_rollback_past_producer_registration_does_not_register_or_replay_again() {
    let root = Root::new();
    let mut rolled_back =
        EngineStore::initialize(root.0.join("rolled_back"), id(900), StoreOptions::default())
            .unwrap();
    assert_eq!(
        Gateway::open(&root.0.join("gateway"), &mut rolled_back)
            .err()
            .unwrap()
            .code,
        "GATEWAY_ENGINE_MISMATCH"
    );
    assert_eq!(rolled_back.published_commit(), 0);
}

#[test]
fn missing_or_different_ledger_does_not_allocate_another_managed_producer() {
    let root = Root::new();
    let mut store = EngineStore::open(root.0.join("data"), StoreOptions::default()).unwrap();
    let another = root.0.join("new_gateway");
    fs::DirBuilder::new().mode(0o700).create(&another).unwrap();
    assert_eq!(
        Gateway::open(&another, &mut store).err().unwrap().code,
        "GATEWAY_LEDGER_MISSING"
    );
    assert_eq!(fs::read_dir(&another).unwrap().count(), 0);

    let unchecked = Ledger::open(&another, store.instance_id()).unwrap();
    drop(unchecked);
    assert_eq!(
        Gateway::open(&another, &mut store).err().unwrap().code,
        "GATEWAY_ENGINE_MISMATCH"
    );

    let original = root.0.join("gateway");
    fs::rename(
        original.join("delivery.sqlite3"),
        original.join("retained.sqlite3"),
    )
    .unwrap();
    assert_eq!(
        Gateway::open(&original, &mut store).err().unwrap().code,
        "GATEWAY_LEDGER_MISSING"
    );
    assert_eq!(store.published_commit(), CUT);
    assert!(!original.join("delivery.sqlite3").exists());
}

#[test]
fn paired_restore_preserves_pending_gateway_work_under_the_engine_write_guard() {
    use super::super::{backup_workspace, restore_workspace, workspace_restore_marker};
    use rowvane_core::storage::BackupLimits;
    let root = Root::new();
    let executable = std::env::current_exe().unwrap();
    let mut process = Supervisor::launch_controlled(
        &executable,
        &root.0,
        "gateway::runtime::crash_tests::owned_gateway_child",
        "accepted",
        CUT,
        &root.0.join("child.stderr"),
    );
    assert_eq!(process.kill_and_wait().signal(), Some(libc::SIGKILL));
    let data = root.0.join("data");
    let gateway = root.0.join("gateway");
    let package = root.0.join("package");
    let restored = root.0.join("restored-workspace");
    let limits = BackupLimits::default();
    let backup =
        backup_workspace(&data, &gateway, &package, &StoreOptions::default(), &limits).unwrap();
    let report = restore_workspace(&package, &restored, &StoreOptions::default(), &limits).unwrap();
    assert!(report.reconciliation_required);
    assert_eq!(report.backup, backup);
    assert!(restored.join("WORKSPACE_RESTORE").is_file());
    assert!(!restored.join("WORKSPACE_RESTORE_PENDING").exists());
    let matching = GatewayDirectory::open(&restored.join("gateway")).unwrap();
    let original = GatewayDirectory::open(&gateway).unwrap();
    let marker = workspace_restore_marker(&restored.join("engine"), Some(&matching))
        .unwrap()
        .unwrap();
    assert!(workspace_restore_marker(&restored.join("engine"), None).is_err());
    assert!(workspace_restore_marker(&restored.join("engine"), Some(&original)).is_err());
    assert!(workspace_restore_marker(&data, Some(&matching)).is_err());
    let marker_path = restored.join("WORKSPACE_RESTORE");
    let exact_marker = fs::read(&marker_path).unwrap();
    let mut noncanonical_marker = exact_marker.clone();
    noncanonical_marker.push(b'\n');
    fs::write(&marker_path, noncanonical_marker).unwrap();
    assert!(workspace_restore_marker(&restored.join("engine"), Some(&matching)).is_err());
    fs::write(&marker_path, exact_marker).unwrap();
    let mut store = EngineStore::open(restored.join("engine"), StoreOptions::default()).unwrap();
    assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
    assert_eq!(store.published_commit(), CUT);
    let mut gateway = Gateway::open_bound(&matching, &mut store, Some(&marker)).unwrap();
    assert_eq!(
        serde_json::to_value(gateway.status(store.lifecycle())).unwrap()["restore_position"],
        json!({"registration_commit":"3","engine_high_water":"0","ledger_high_water":"0","ledger_receipt_commit":null})
    );
    let key = request(1, 42).0;
    assert_eq!(
        gateway.ledger.lookup(&key).unwrap().unwrap().state,
        DeliveryState::Accepted
    );
    assert!(!gateway.drive_one(&mut store));
    assert_eq!(store.published_commit(), CUT);
    assert!(restore_workspace(&package, &restored, &StoreOptions::default(), &limits).is_err());
    drop(gateway);
    drop(store);
    for file in &backup.gateway.files {
        assert_eq!(
            fs::read(
                restored
                    .join("gateway")
                    .join(file.name.replacen("delivery", "restored", 1))
            )
            .unwrap(),
            fs::read(package.join("gateway").join(&file.name)).unwrap(),
            "guarded inspection must preserve the original {}",
            file.name,
        );
    }
    // SQLite can leave its rebuildable WAL-index cache empty if startup stops early.
    let shm = restored.join("gateway/restored.sqlite3-shm");
    {
        use std::os::unix::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&shm)
            .unwrap();
    }
    let mut store = EngineStore::open(restored.join("engine"), StoreOptions::default()).unwrap();
    let gateway = Gateway::open_bound(&matching, &mut store, Some(&marker)).unwrap();
    assert_eq!(
        gateway.ledger.lookup(&key).unwrap().unwrap().state,
        DeliveryState::Accepted
    );
    drop(gateway);
    drop(store);

    let restored_wal = restored.join("gateway/restored.sqlite3-wal");
    let retained_wal = restored.join("gateway/original-wal");
    fs::rename(&restored_wal, &retained_wal).unwrap();
    let mut store = EngineStore::open(restored.join("engine"), StoreOptions::default()).unwrap();
    assert!(Gateway::open_bound(&matching, &mut store, Some(&marker)).is_err());
    assert!(!restored_wal.exists());
    drop(store);
    fs::rename(retained_wal, restored_wal).unwrap();
    fs::rename(
        restored.join("WORKSPACE_RESTORE"),
        restored.join("WORKSPACE_RESTORE_PENDING"),
    )
    .unwrap();
    assert!(workspace_restore_marker(&restored.join("engine"), Some(&matching)).is_err());

    let detached = root.0.join("detached-gateway");
    fs::rename(restored.join("gateway"), &detached).unwrap();
    let mut original = EngineStore::open(data, StoreOptions::default()).unwrap();
    assert_eq!(
        Gateway::open(&detached, &mut original).err().unwrap().code,
        "GATEWAY_LEDGER_MISSING"
    );
    assert_eq!(original.published_commit(), CUT);
}

#[test]
fn a_detached_guarded_engine_refuses_the_original_gateway() {
    use super::super::{backup_workspace, restore_workspace, workspace_restore_marker};
    use rowvane_core::storage::BackupLimits;
    let root = Root::new();
    let package = root.0.join("package");
    let restored = root.0.join("restored-workspace");
    let gateway = root.0.join("gateway");
    let limits = BackupLimits::default();
    backup_workspace(
        &root.0.join("data"),
        &gateway,
        &package,
        &StoreOptions::default(),
        &limits,
    )
    .unwrap();
    restore_workspace(&package, &restored, &StoreOptions::default(), &limits).unwrap();
    let detached = root.0.join("detached-engine");
    fs::rename(restored.join("engine"), &detached).unwrap();
    let engine = EngineStore::open(&detached, StoreOptions::default()).unwrap();
    assert_eq!(engine.lifecycle(), StoreLifecycle::ReconciliationRequired);
    let gateway = GatewayDirectory::open(&gateway).unwrap();
    assert!(workspace_restore_marker(&detached, Some(&gateway)).is_err());
    assert!(workspace_restore_marker(&detached, None).is_err());
}

#[test]
fn paired_restore_keeps_both_receipt_positions_after_restart() {
    use super::super::{backup_workspace, restore_workspace, workspace_restore_marker};
    use rowvane_core::storage::BackupLimits;
    let executable = std::env::current_exe().unwrap();
    for (phase, ledger_water, delivery_state) in [
        ("engine_published", "0", "assigned"),
        ("receipt_stored", "1", "engine_committed"),
    ] {
        let root = Root::new();
        let mut process = Supervisor::launch_controlled(
            &executable,
            &root.0,
            "gateway::runtime::crash_tests::owned_gateway_child",
            phase,
            CUT + 1,
            &root.0.join("child.stderr"),
        );
        assert_eq!(process.kill_and_wait().signal(), Some(libc::SIGKILL));
        let limits = BackupLimits::default();
        let package = root.0.join("package");
        let restored = root.0.join("restored");
        backup_workspace(
            &root.0.join("data"),
            &root.0.join("gateway"),
            &package,
            &StoreOptions::default(),
            &limits,
        )
        .unwrap();
        restore_workspace(&package, &restored, &StoreOptions::default(), &limits).unwrap();
        let gateway_dir = GatewayDirectory::open(&restored.join("gateway")).unwrap();
        let data = restored.join("engine");
        let marker = workspace_restore_marker(&data, Some(&gateway_dir))
            .unwrap()
            .unwrap();
        for _ in 0..2 {
            let mut store = EngineStore::open(&data, StoreOptions::default()).unwrap();
            let mut gateway = Gateway::open_bound(&gateway_dir, &mut store, Some(&marker)).unwrap();
            let position = serde_json::to_value(gateway.status(store.lifecycle())).unwrap();
            assert_eq!(position["restore_position"]["engine_high_water"], "1");
            assert_eq!(
                position["restore_position"]["ledger_high_water"],
                ledger_water
            );
            assert_eq!(
                position["restore_position"]["ledger_receipt_commit"],
                if ledger_water == "1" {
                    json!("4")
                } else {
                    Value::Null
                },
            );
            let slots = gateway
                .execute(GatewayRoute::SlotInventory, &[], store.lifecycle())
                .unwrap();
            assert_eq!(slots["slots"][0]["latest"]["state"], delivery_state);
            assert_eq!(slots["slots"][0]["latest"]["engine_sequence"], "1");
            if ledger_water == "1" {
                assert_eq!(slots["slots"][0]["latest"]["receipt"]["commit"], "4");
            }
            assert!(!gateway.drive_one(&mut store));
            assert_eq!(store.published_commit(), CUT + 1);
        }
    }
}

#[test]
fn reconciliation_report_is_stable_and_binds_only_verified_cuts() {
    use super::super::{backup_workspace, inspect_reconciliation, restore_workspace};
    use rowvane_core::{canonical, storage::BackupLimits};
    use sha2::{Digest, Sha256};
    let root = Root::new();
    let data = root.0.join("data");
    let gateway_path = root.0.join("gateway");
    let first = root.0.join("first-package");
    let second = root.0.join("second-package");
    let restored = root.0.join("restored");
    let options = StoreOptions::default();
    let limits = BackupLimits::default();
    let capture = |path| {
        backup_workspace(
            &data,
            &gateway_path,
            path,
            &StoreOptions::default(),
            &limits,
        )
        .unwrap();
    };
    let (first_key, first_request) = request(1, 1122334455);
    let (second_key, second_request) = request(2, 5544332211);
    {
        let mut store = EngineStore::open(&data, options.clone()).unwrap();
        let mut gateway = Gateway::open(&gateway_path, &mut store).unwrap();
        gateway.ledger.admit(&first_key, &first_request).unwrap();
    }
    capture(&first);
    {
        let mut store = EngineStore::open(&data, options.clone()).unwrap();
        let mut gateway = Gateway::open(&gateway_path, &mut store).unwrap();
        assert!(gateway.drive_one(&mut store));
        gateway.ledger.acknowledge(&first_key).unwrap();
        gateway.ledger.admit(&second_key, &second_request).unwrap();
        assert!(gateway.drive_one(&mut store));
    }
    capture(&second);
    restore_workspace(&first, &restored, &options, &limits).unwrap();

    let report = || {
        serde_json::to_value(
            inspect_reconciliation(
                &restored,
                Some(ComparisonPackage {
                    path: &second,
                    options: &options,
                }),
                &options,
                &limits,
            )
            .unwrap(),
        )
        .unwrap()
    };
    let observation = report();
    assert_eq!(report(), observation);
    assert_eq!(observation["restored"]["engine_commit"], "3");
    assert_eq!(observation["comparison"]["engine_commit"], "5");
    assert_eq!(
        observation["restored"]["clients"][0]["disposition"],
        "accepted"
    );
    assert_eq!(
        observation["comparison"]["clients"][0]["disposition"],
        "committed"
    );
    assert_eq!(
        observation["restored"]["clients"][0]["submission_id"],
        json!(first_key.id)
    );
    assert_eq!(
        observation["comparison"]["clients"][0]["submission_id"],
        json!(second_key.id)
    );
    assert_eq!(
        observation["submission_evidence"][0]["comparison_disposition"],
        "unknown"
    );
    assert_eq!(
        observation["submission_evidence"][1]["restored_disposition"],
        "unknown"
    );
    assert!(!observation.to_string().contains("1122334455"));
    assert!(!observation.to_string().contains("5544332211"));
    let mut unsigned = observation;
    let digest = unsigned
        .as_object_mut()
        .unwrap()
        .remove("report_sha256")
        .unwrap();
    assert_eq!(
        digest,
        json!(format!(
            "{:x}",
            Sha256::digest(canonical::encode(&unsigned).unwrap())
        ))
    );
    assert!(
        serde_json::to_value(inspect_reconciliation(&restored, None, &options, &limits).unwrap())
            .unwrap()["comparison"]
            .is_null()
    );

    let later = root.0.join("later-restored");
    restore_workspace(&second, &later, &options, &limits).unwrap();
    let result = inspect_reconciliation(
        &later,
        Some(ComparisonPackage {
            path: &first,
            options: &options,
        }),
        &options,
        &limits,
    );
    assert_eq!(
        result.err().unwrap().code,
        "RECONCILIATION_HISTORY_MISMATCH"
    );
    let open = EngineStore::open(restored.join("engine"), options.clone()).unwrap();
    assert_eq!(open.lifecycle(), StoreLifecycle::ReconciliationRequired);
    assert!(inspect_reconciliation(&restored, None, &options, &limits).is_err());
    drop(open);
    fs::remove_file(second.join("COMPLETE")).unwrap();
    assert!(
        inspect_reconciliation(
            &restored,
            Some(ComparisonPackage {
                path: &second,
                options: &options
            }),
            &options,
            &limits
        )
        .is_err()
    );
}

#[test]
fn reconciliation_report_refuses_a_changed_paired_marker_and_a_gateway_regression() {
    use super::super::{backup_workspace, inspect_reconciliation, restore_workspace};
    use rowvane_core::{canonical, storage::BackupLimits};
    let root = Root::new();
    let executable = std::env::current_exe().unwrap();
    let mut process = Supervisor::launch_controlled(
        &executable,
        &root.0,
        "gateway::runtime::crash_tests::owned_gateway_child",
        "engine_published",
        CUT + 1,
        &root.0.join("child.stderr"),
    );
    assert_eq!(process.kill_and_wait().signal(), Some(libc::SIGKILL));
    let source_engine = root.0.join("data");
    let source_gateway = root.0.join("gateway");
    let older = root.0.join("assigned-package");
    let later = root.0.join("committed-package");
    let workspace = root.0.join("restored");
    let options = StoreOptions::default();
    let limits = BackupLimits::default();
    let capture = |package| {
        backup_workspace(
            &source_engine,
            &source_gateway,
            package,
            &StoreOptions::default(),
            &limits,
        )
        .unwrap()
    };
    assert_eq!(capture(&older).gateway.ledger_high_water.get(), 0);
    {
        let mut store = EngineStore::open(&source_engine, options.clone()).unwrap();
        let mut gateway = Gateway::open(&source_gateway, &mut store).unwrap();
        assert!(gateway.drive_one(&mut store));
        assert_eq!(store.published_commit(), CUT + 1);
    }
    assert_eq!(capture(&later).gateway.ledger_high_water.get(), 1);
    restore_workspace(&later, &workspace, &options, &limits).unwrap();
    assert!(
        inspect_reconciliation(
            &workspace,
            Some(ComparisonPackage {
                path: &older,
                options: &options
            }),
            &options,
            &limits
        )
        .is_err()
    );
    let marker = workspace.join("WORKSPACE_RESTORE");
    let exact = fs::read(&marker).unwrap();
    let mut tampered: Value = serde_json::from_slice(&exact).unwrap();
    tampered["backup"]["engine"]["files"] = json!("9999");
    fs::write(marker, canonical::encode(&tampered).unwrap()).unwrap();
    assert!(inspect_reconciliation(&workspace, None, &options, &limits).is_err());
}

fn decision_phases() -> [(
    super::super::workspace_decisions::DecisionPoint,
    &'static str,
); 3] {
    use super::super::workspace_decisions::DecisionPoint as Phase;
    [
        (Phase::Synchronized, "decision_synchronized"),
        (Phase::Replaced, "decision_replaced"),
        (Phase::Published, "decision_published"),
    ]
}

#[test]
fn owned_reconciliation_decision_child() {
    use super::super::workspace_decisions::record_decisions_observed;
    use rowvane_core::storage::BackupLimits;
    let Some(root) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let root = PathBuf::from(root).canonicalize().unwrap();
    assert!(root.starts_with(owned_parent().canonicalize().unwrap()));
    assert_eq!(
        fs::read_to_string(root.join("OWNED_TEST_DIRECTORY")).unwrap(),
        MARKER
    );
    let phase = std::env::var("ROWVANE_CRASH_CHILD_PHASE").unwrap();
    let (boundary, label) = decision_phases()
        .into_iter()
        .find(|&(_, label)| label == phase)
        .unwrap();
    let workspace = root.join(label);
    record_decisions_observed(
        &workspace,
        None,
        &workspace.join("confirmation.json"),
        &StoreOptions::default(),
        &BackupLimits::default(),
        |point| {
            if point == boundary {
                pause(label, CUT);
            }
        },
    )
    .unwrap();
    panic!("owned decision fixture did not reach {label}");
}

#[test]
fn reconciliation_decisions_are_exact_and_idempotent_across_process_kills() {
    use super::super::{
        backup_workspace, inspect_reconciliation, inspect_reconciliation_decisions,
        record_reconciliation_decisions, restore_workspace,
    };
    use rowvane_core::{canonical, storage::BackupLimits};
    use std::os::unix::fs::OpenOptionsExt;
    let root = Root::new();
    let engine_path = root.0.join("data");
    let gateway_path = root.0.join("gateway");
    let package = root.0.join("package");
    let options = StoreOptions::default();
    let limits = BackupLimits::default();
    let (key, request) = request(1, 42);
    {
        let mut engine = EngineStore::open(&engine_path, options.clone()).unwrap();
        let mut gateway = Gateway::open(&gateway_path, &mut engine).unwrap();
        gateway.ledger.admit(&key, &request).unwrap();
    }
    backup_workspace(
        &engine_path,
        &gateway_path,
        &package,
        &StoreOptions::default(),
        &limits,
    )
    .unwrap();
    let executable = std::env::current_exe().unwrap();
    for (_, phase) in decision_phases() {
        let workspace = root.0.join(phase);
        restore_workspace(&package, &workspace, &options, &limits).unwrap();
        let report = serde_json::to_value(
            inspect_reconciliation(&workspace, None, &options, &limits).unwrap(),
        )
        .unwrap();
        assert_eq!(report["submission_evidence"][0]["requires_decision"], true);
        let action = json!({
            "slot":1, "generation":"1", "sequence":"1", "submission_id":key.id,
            "request_sha256":key.sha256, "action":"reapply", "new_request_sha256":"b".repeat(64),
        });
        let confirmation_path = workspace.join("confirmation.json");
        let mut confirmation = json!({
            "operation_id":id(907), "report_sha256":report["report_sha256"], "decisions":[],
        });
        let write_confirmation = |body: &Value| {
            fs::write(&confirmation_path, serde_json::to_vec(body).unwrap()).unwrap();
        };
        let record = || {
            record_reconciliation_decisions(&workspace, None, &confirmation_path, &options, &limits)
        };
        write_confirmation(&confirmation);
        assert_eq!(record().unwrap_err().code, "RECONCILIATION_DECISIONS");
        confirmation["decisions"] = json!([action.clone(), action.clone()]);
        write_confirmation(&confirmation);
        assert_eq!(record().unwrap_err().code, "RECONCILIATION_DECISIONS");
        confirmation["decisions"] = json!([action]);
        write_confirmation(&confirmation);
        let reserved = workspace.join("WORKSPACE_RECONCILIATION.tmp");
        let reserved_bytes = fs::read(&confirmation_path).unwrap();
        let mut reserved_file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&reserved)
            .unwrap();
        reserved_file.write_all(&reserved_bytes).unwrap();
        drop(reserved_file);
        assert_eq!(
            record_reconciliation_decisions(&workspace, None, &reserved, &options, &limits)
                .unwrap_err()
                .code,
            "RECONCILIATION_DECISIONS",
        );
        assert_eq!(fs::read(reserved).unwrap(), reserved_bytes);

        let mut process = Supervisor::launch_controlled(
            &executable,
            &root.0,
            "gateway::runtime::crash_tests::owned_reconciliation_decision_child",
            phase,
            CUT,
            &root.0.join(format!("{phase}.stderr")),
        );
        assert_eq!(process.kill_and_wait().signal(), Some(libc::SIGKILL));
        let receipt_path = workspace.join("WORKSPACE_RECONCILIATION");
        let existed = fs::read(&receipt_path).ok();
        assert_eq!(existed.is_some(), phase != "decision_synchronized");
        let receipt = record().unwrap();
        assert_eq!(record().unwrap(), receipt);
        assert_eq!(
            inspect_reconciliation_decisions(&workspace, &options, &limits).unwrap(),
            receipt,
        );
        if let Some(bytes) = existed {
            assert_eq!(fs::read(&receipt_path).unwrap(), bytes);
        }
        let before = fs::read(&receipt_path).unwrap();
        confirmation["decisions"][0]["new_request_sha256"] = json!("c".repeat(64));
        write_confirmation(&confirmation);
        assert_eq!(
            record().unwrap_err().code,
            "RECONCILIATION_DECISION_CONFLICT"
        );
        assert_eq!(fs::read(&receipt_path).unwrap(), before);
        let mut damaged: Value = serde_json::from_slice(&before).unwrap();
        damaged["authority_epoch"] = json!(id(999));
        fs::write(&receipt_path, canonical::encode(&damaged).unwrap()).unwrap();
        assert_eq!(
            inspect_reconciliation_decisions(&workspace, &options, &limits)
                .unwrap_err()
                .code,
            "CORRUPT_RECONCILIATION_RECEIPT",
        );
        let engine = EngineStore::open(workspace.join("engine"), options.clone()).unwrap();
        assert_eq!(engine.lifecycle(), StoreLifecycle::ReconciliationRequired);
        assert_eq!(engine.published_commit(), CUT);
    }
}

#[test]
fn reconciliation_does_not_require_a_decision_for_a_verified_rejection() {
    use super::super::{backup_workspace, inspect_reconciliation, restore_workspace};
    use rowvane_core::storage::BackupLimits;
    let root = Root::new();
    let engine_path = root.0.join("data");
    let gateway_path = root.0.join("gateway");
    let clean = root.0.join("clean-package");
    let pending = root.0.join("pending-package");
    let later = root.0.join("rejected-package");
    let options = StoreOptions::default();
    let limits = BackupLimits::default();
    let capture = |path| {
        backup_workspace(
            &engine_path,
            &gateway_path,
            path,
            &StoreOptions::default(),
            &limits,
        )
        .unwrap();
    };
    let (first, first_body) = request(1, 42);
    let (duplicate, duplicate_body) = request(2, 42);
    {
        let mut engine = EngineStore::open(&engine_path, options.clone()).unwrap();
        let mut gateway = Gateway::open(&gateway_path, &mut engine).unwrap();
        gateway.ledger.admit(&first, &first_body).unwrap();
        assert!(gateway.drive_one(&mut engine));
        gateway.ledger.acknowledge(&first).unwrap();
    }
    capture(&clean);
    {
        let mut engine = EngineStore::open(&engine_path, options.clone()).unwrap();
        let mut gateway = Gateway::open(&gateway_path, &mut engine).unwrap();
        gateway.ledger.admit(&duplicate, &duplicate_body).unwrap();
    }
    capture(&pending);
    {
        let mut engine = EngineStore::open(&engine_path, options.clone()).unwrap();
        let mut gateway = Gateway::open(&gateway_path, &mut engine).unwrap();
        assert!(gateway.drive_one(&mut engine));
        assert!(matches!(
            gateway.ledger.acknowledge(&duplicate).unwrap().receipt,
            Some(Receipt::Rejected { .. })
        ));
        assert_eq!(engine.published_commit(), CUT + 1);
    }
    capture(&later);
    for (base, name) in [(&clean, "clean"), (&pending, "pending")] {
        let restored = root.0.join(name);
        restore_workspace(base, &restored, &options, &limits).unwrap();
        let report = serde_json::to_value(
            inspect_reconciliation(
                &restored,
                Some(ComparisonPackage {
                    path: &later,
                    options: &options,
                }),
                &options,
                &limits,
            )
            .unwrap(),
        )
        .unwrap();
        let evidence = report["submission_evidence"].as_array().unwrap();
        let latest = evidence
            .iter()
            .find(|entry| entry["sequence"] == "2")
            .unwrap();
        assert_eq!(latest["comparison_receipt"]["outcome"], "rejected");
        assert_eq!(latest["requires_decision"], false);
    }
}

fn release_phases() -> [(super::super::workspace_release::ReleasePoint, &'static str); 2] {
    use super::super::workspace_release::ReleasePoint as Phase;
    [
        (Phase::GatewaySynchronized, "release_gateway"),
        (Phase::EnginePublished, "release_engine"),
    ]
}

#[test]
fn owned_reconciled_release_child() {
    use super::super::workspace_release::release_workspace_observed;
    let Some(root) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let root = PathBuf::from(root).canonicalize().unwrap();
    assert!(root.starts_with(owned_parent().canonicalize().unwrap()));
    assert_eq!(
        fs::read_to_string(root.join("OWNED_TEST_DIRECTORY")).unwrap(),
        MARKER
    );
    let phase = std::env::var("ROWVANE_CRASH_CHILD_PHASE").unwrap();
    let (boundary, label) = release_phases()
        .into_iter()
        .find(|&(_, label)| label == phase)
        .unwrap();
    let workspace = root.join(label);
    let receipt = fs::read_to_string(workspace.join("expected-digest")).unwrap();
    release_workspace_observed(&workspace, &receipt, StoreOptions::default(), |point| {
        if point == boundary {
            pause(label, CUT);
        }
    })
    .unwrap();
    panic!("owned release fixture did not reach {label}");
}

fn reapplication_request() -> Vec<u8> {
    let (mut key, request) = request(1, 55);
    key.id = id(986);
    serde_json::to_vec(&json!({
        "review":1,
        "submission":{
            "generation":"1","sequence":"1","submission_id":key.id,"sha256":key.sha256,
            "expected_commit":request.expected_commit,"mutations":request.operations,
        }
    }))
    .unwrap()
}

#[test]
fn owned_reviewed_reapplication_child() {
    let Some(root) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let root = PathBuf::from(root).canonicalize().unwrap();
    assert!(root.starts_with(owned_parent().canonicalize().unwrap()));
    assert_eq!(
        fs::read_to_string(root.join("OWNED_TEST_DIRECTORY")).unwrap(),
        MARKER
    );
    let workspace = root.join("release_gateway");
    let data = workspace.join("engine");
    let gateway = GatewayDirectory::open(&workspace.join("gateway")).unwrap();
    let marker = super::super::workspace_restore_marker(&data, Some(&gateway))
        .unwrap()
        .unwrap();
    let mut engine = EngineStore::open(data, StoreOptions::default()).unwrap();
    let mut gateway = Gateway::open_bound(&gateway, &mut engine, Some(&marker)).unwrap();
    let result = gateway
        .execute(
            GatewayRoute::Reapply(1),
            &reapplication_request(),
            engine.lifecycle(),
        )
        .unwrap();
    assert_eq!(result["state"], "accepted");
    pause("reapplication_accepted", engine.published_commit());
}

#[test]
fn reconciled_release_is_guarded_until_both_authorities_are_durable() {
    use super::super::{
        backup_workspace, inspect_reconciliation, inspect_reconciliation_decisions,
        record_reconciliation_decisions, release_workspace, restore_workspace,
        workspace_restore_marker,
    };
    use rowvane_core::storage::BackupLimits;
    let root = Root::new();
    let package = root.0.join("package");
    let options = StoreOptions::default();
    let limits = BackupLimits::default();
    let (old, request_body) = request(1, 42);
    {
        let mut engine = EngineStore::open(root.0.join("data"), options.clone()).unwrap();
        let mut gateway = Gateway::open(&root.0.join("gateway"), &mut engine).unwrap();
        gateway.ledger.admit(&old, &request_body).unwrap();
    }
    backup_workspace(
        &root.0.join("data"),
        &root.0.join("gateway"),
        &package,
        &StoreOptions::default(),
        &limits,
    )
    .unwrap();
    let executable = std::env::current_exe().unwrap();
    for (_, phase) in release_phases() {
        let workspace = root.0.join(phase);
        restore_workspace(&package, &workspace, &options, &limits).unwrap();
        let report = inspect_reconciliation(&workspace, None, &options, &limits).unwrap();
        let confirmation = workspace.join("confirmation.json");
        fs::write(
            &confirmation,
            serde_json::to_vec(&json!({
            "operation_id":id(907), "report_sha256":report.report_sha256, "decisions":[{
                "slot":1, "generation":"1", "sequence":"1", "submission_id":old.id,
                "request_sha256":old.sha256, "action":"reapply",
                "new_request_sha256":request(1, 55).0.sha256,
            }],
            }))
            .unwrap(),
        )
        .unwrap();
        let receipt =
            record_reconciliation_decisions(&workspace, None, &confirmation, &options, &limits)
                .unwrap();
        fs::write(workspace.join("expected-digest"), &receipt.receipt_sha256).unwrap();
        assert!(release_workspace(&workspace, &"f".repeat(64), options.clone()).is_err());
        let mut process = Supervisor::launch_controlled(
            &executable,
            &root.0,
            "gateway::runtime::crash_tests::owned_reconciled_release_child",
            phase,
            CUT,
            &root.0.join(format!("{phase}.stderr")),
        );
        assert_eq!(process.kill_and_wait().signal(), Some(libc::SIGKILL));
        let data = workspace.join("engine");
        let gateway = GatewayDirectory::open(&workspace.join("gateway")).unwrap();
        let marker = workspace_restore_marker(&data, Some(&gateway))
            .unwrap()
            .unwrap();
        let published = phase == "release_engine";
        {
            let mut engine = EngineStore::open(&data, options.clone()).unwrap();
            let delivery = Gateway::open_bound(&gateway, &mut engine, Some(&marker)).unwrap();
            assert_eq!(engine.published_commit(), CUT);
            assert_eq!(engine.write_authority().is_some(), published);
            assert_eq!(engine.lifecycle() == StoreLifecycle::Ready, published);
            assert_eq!(
                delivery.ledger.client_slots().unwrap().is_empty(),
                published
            );
        }
        let first = serde_json::to_value(
            release_workspace(&workspace, &receipt.receipt_sha256, options.clone()).unwrap(),
        )
        .unwrap();
        assert_eq!(first["authority_epoch"], json!(receipt.authority_epoch));
        assert_eq!(
            inspect_reconciliation_decisions(&workspace, &options, &limits).unwrap(),
            receipt
        );
        if phase == "release_gateway" {
            {
                let mut engine = EngineStore::open(&data, options.clone()).unwrap();
                let mut active = Gateway::open_bound(&gateway, &mut engine, Some(&marker)).unwrap();
                active.ledger.register(&id(912), "New browser").unwrap();
            }
            let mut process = Supervisor::launch_controlled(
                &executable,
                &root.0,
                "gateway::runtime::crash_tests::owned_reviewed_reapplication_child",
                "reapplication_accepted",
                CUT,
                &root.0.join("reapplication.stderr"),
            );
            assert_eq!(process.kill_and_wait().signal(), Some(libc::SIGKILL));
            let mut engine = EngineStore::open(&data, options.clone()).unwrap();
            let mut active = Gateway::open_bound(&gateway, &mut engine, Some(&marker)).unwrap();
            let request = reapplication_request();
            let result = active
                .execute(GatewayRoute::Reapply(1), &request, engine.lifecycle())
                .unwrap();
            assert_eq!(result["state"], "accepted");
            let mut other: Value = serde_json::from_slice(&request).unwrap();
            other["submission"]["submission_id"] = json!(id(987));
            let rejected = active
                .execute(
                    GatewayRoute::Reapply(1),
                    &serde_json::to_vec(&other).unwrap(),
                    engine.lifecycle(),
                )
                .unwrap_err();
            assert_eq!(rejected.code, "REAPPLICATION_CONFLICT");
            assert!(active.drive_one(&mut engine));
            assert!(!active.drive_one(&mut engine));
            assert_eq!(engine.published_commit(), CUT + 1);
            let result = active
                .execute(GatewayRoute::Reapply(1), &request, engine.lifecycle())
                .unwrap();
            assert_eq!(result["receipt"]["commit"], "4");
        }
        let committed = root.0.join(format!("{phase}-active-package"));
        backup_workspace(
            &data,
            &gateway.path,
            &committed,
            &StoreOptions::default(),
            &limits,
        )
        .unwrap();
        let before_release = root.0.join(format!("{phase}-before-comparison"));
        restore_workspace(&package, &before_release, &options, &limits).unwrap();
        let comparison = serde_json::to_value(
            inspect_reconciliation(
                &before_release,
                Some(ComparisonPackage {
                    path: &committed,
                    options: &options,
                }),
                &options,
                &limits,
            )
            .unwrap(),
        )
        .unwrap();
        assert!(comparison["restored"]["authority_epoch"].is_null());
        assert_eq!(
            comparison["comparison"]["authority_epoch"],
            json!(receipt.authority_epoch)
        );
        let restored = root.0.join(format!("{phase}-second-restore"));
        restore_workspace(&committed, &restored, &options, &limits).unwrap();
        let next_gateway = GatewayDirectory::open(&restored.join("gateway")).unwrap();
        let next_data = restored.join("engine");
        let next_marker = workspace_restore_marker(&next_data, Some(&next_gateway))
            .unwrap()
            .unwrap();
        let mut next = EngineStore::open(next_data, options.clone()).unwrap();
        assert!(next.write_authority().is_none());
        assert_eq!(next.lifecycle(), StoreLifecycle::ReconciliationRequired);
        assert!(Gateway::open_bound(&next_gateway, &mut next, Some(&next_marker)).is_ok());
        if phase == "release_gateway" {
            let ledger_path = gateway.path.join("active/delivery.sqlite3");
            let ledger_file = rusqlite::Connection::open(&ledger_path).unwrap();
            assert_eq!(
                ledger_file
                    .execute("UPDATE workspace_reapplications SET review = 2", [])
                    .unwrap(),
                1
            );
            drop(ledger_file);
            let mut engine = EngineStore::open(&data, options.clone()).unwrap();
            assert!(Gateway::open_bound(&gateway, &mut engine, Some(&marker)).is_err());
            assert_eq!(engine.published_commit(), CUT + 1);
        }
    }
}

fn paired_restore_phases() -> [(
    super::super::workspace_restore::WorkspaceRestorePoint,
    &'static str,
); 4] {
    use super::super::workspace_restore::WorkspaceRestorePoint as Phase;
    [
        (Phase::GuardSynchronized, "restore_guard"),
        (Phase::EngineRestored, "restore_engine"),
        (Phase::GatewaySynchronized, "restore_gateway"),
        (Phase::Published, "restore_published"),
    ]
}

#[test]
fn owned_paired_restore_child() {
    use super::super::workspace_restore::restore_workspace_observed;
    use rowvane_core::storage::BackupLimits;
    let Some(root) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let root = PathBuf::from(root).canonicalize().unwrap();
    assert!(root.starts_with(owned_parent().canonicalize().unwrap()));
    assert_eq!(
        fs::read_to_string(root.join("OWNED_TEST_DIRECTORY")).unwrap(),
        MARKER
    );
    let phase = std::env::var("ROWVANE_CRASH_CHILD_PHASE").unwrap();
    let (boundary, phase) = paired_restore_phases()
        .into_iter()
        .find(|&(_, name)| name == phase)
        .unwrap();
    restore_workspace_observed(
        &root.join("package"),
        &root.join(phase),
        &StoreOptions::default(),
        &BackupLimits::default(),
        |point| {
            if point == boundary {
                pause(phase, CUT);
            }
        },
    )
    .unwrap();
    panic!("owned restore fixture did not reach {phase}");
}

#[test]
fn paired_restore_process_kills_leave_the_destination_guarded() {
    use super::super::{backup_workspace, restore_workspace, workspace_restore_marker};
    use rowvane_core::storage::BackupLimits;
    let root = Root::new();
    let executable = std::env::current_exe().unwrap();
    let package = root.0.join("package");
    backup_workspace(
        &root.0.join("data"),
        &root.0.join("gateway"),
        &package,
        &StoreOptions::default(),
        &BackupLimits::default(),
    )
    .unwrap();
    let phases = paired_restore_phases();
    for (_, phase) in phases {
        let mut process = Supervisor::launch_controlled(
            &executable,
            &root.0,
            "gateway::runtime::crash_tests::owned_paired_restore_child",
            phase,
            CUT,
            &root.0.join(format!("{phase}.stderr")),
        );
        assert_eq!(process.kill_and_wait().signal(), Some(libc::SIGKILL));
        let destination = root.0.join(phase);
        let engine_path = destination.join("engine");
        let gateway_path = destination.join("gateway");
        let gateway = GatewayDirectory::open(&gateway_path).ok();
        if phase == "restore_guard" {
            assert!(!engine_path.exists());
        } else {
            let mut engine = EngineStore::open(&engine_path, StoreOptions::default()).unwrap();
            assert_eq!(engine.lifecycle(), StoreLifecycle::ReconciliationRequired);
            assert_eq!(engine.published_commit(), CUT);
            let marker = workspace_restore_marker(&engine_path, gateway.as_ref());
            if phase == "restore_published" {
                let marker = marker.unwrap().unwrap();
                let gateway = gateway.unwrap();
                for _ in 0..2 {
                    assert!(Gateway::open_bound(&gateway, &mut engine, Some(&marker)).is_ok());
                }
            } else {
                assert!(marker.is_err());
            }
        }
        assert_eq!(
            destination.join("WORKSPACE_RESTORE_PENDING").exists(),
            phase != "restore_published",
        );
        assert!(
            restore_workspace(
                &package,
                &destination,
                &StoreOptions::default(),
                &BackupLimits::default(),
            )
            .is_err()
        );
    }
    fs::remove_file(package.join("gateway/delivery.sqlite3")).unwrap();
    let invalid = root.0.join("invalid-source");
    assert!(
        restore_workspace(
            &package,
            &invalid,
            &StoreOptions::default(),
            &BackupLimits::default(),
        )
        .is_err()
    );
    assert!(!invalid.exists());
}
