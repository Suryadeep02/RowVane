#[path = "../../../../testkit/native_crash_supervisor.rs"]
mod supervisor;

use super::*;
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
use supervisor::Supervisor;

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
        let parent = owned_parent();
        fs::create_dir_all(&parent).unwrap();
        let root = parent.join(crate::session::random_id().unwrap());
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        fs::DirBuilder::new()
            .mode(0o700)
            .create(root.join("gateway"))
            .unwrap();
        fs::write(root.join("OWNED_TEST_DIRECTORY"), MARKER).unwrap();
        let mut store =
            EngineStore::initialize(root.join("data"), id(900), StoreOptions::default()).unwrap();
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
    use rowvane_core::{limits::Limits, storage::BackupLimits};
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
    let saved =
        backup_workspace(&data, &gateway, &destination, &Limits::default(), &limits).unwrap();
    assert_eq!(saved.engine.commit.get(), CUT);
    assert_eq!(
        saved.gateway.clients[0].disposition.as_deref(),
        Some("accepted")
    );
    assert_eq!(
        verify_workspace_backup(&destination, &Limits::default(), &limits).unwrap(),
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
    assert!(verify_workspace_backup(&destination, &Limits::default(), &limits).is_err());
    assert_eq!(
        fs::read(gateway.join("delivery.sqlite3-wal")).unwrap(),
        before
    );
}

#[test]
fn paired_backup_refuses_a_damaged_or_missing_source_wal_with_committed_gateway_work() {
    use super::super::backup_workspace;
    use rowvane_core::{limits::Limits, storage::BackupLimits};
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
            &Limits::default(),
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
    use rowvane_core::{limits::Limits, storage::BackupLimits};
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
        assert!(
            catch_unwind(AssertUnwindSafe(|| backup_workspace_observed(
                &data,
                &gateway,
                &package,
                &Limits::default(),
                &limits,
                |point| assert_ne!(point, phase, "owned workspace backup interruption")
            )))
            .is_err()
        );
        let result = verify_workspace_backup(&package, &Limits::default(), &limits);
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
        &Limits::default(),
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
            &Limits::default(),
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
