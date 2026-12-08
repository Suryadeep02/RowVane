mod crash_support;
#[allow(dead_code)]
mod oracle_support;
use crash_support::*;
use rowvane_core::{
    durable::{DecimalU64, ProducerSlotAction, ProducerSlotKey, ProducerSlotRequest},
    limits::Limits,
    storage::*,
};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};
#[derive(Debug, Eq, PartialEq)]
enum Image {
    Directory,
    File(Vec<u8>),
    Link(PathBuf),
}
fn tree(root: &Path) -> BTreeMap<String, Image> {
    fn visit(root: &Path, path: &Path, out: &mut BTreeMap<String, Image>) {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let rel = entry
                .path()
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                out.insert(rel, Image::Directory);
                visit(root, &entry.path(), out);
            } else if kind.is_symlink() {
                out.insert(rel, Image::Link(fs::read_link(entry.path()).unwrap()));
            } else {
                out.insert(rel, Image::File(fs::read(entry.path()).unwrap()));
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}
fn packaged_tree(package: &Path) -> BTreeMap<String, Image> {
    assert!(!package.join("data/MANIFEST").exists());
    let mut tree = tree(&package.join("data"));
    tree.insert(
        "MANIFEST".into(),
        Image::File(fs::read(package.join("ENGINE_MANIFEST")).unwrap()),
    );
    tree
}
fn private_file(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}
fn directory(path: &Path) {
    fs::create_dir(path).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}
fn source(root: &Path) {
    let mut store = EngineStore::initialize(root, id(INSTANCE), StoreOptions::default()).unwrap();
    populate(&mut store);
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    success(store.submit(&id(PRODUCER), 2, request()));
    drop(store);
}

#[test]
fn decimal_catalog_fences_old_readers_before_interpreting_typed_history() {
    use rowvane_core::{
        Value,
        database::Mutation,
        durable::{Request, TableDefinition},
    };

    let temp = Temp::new();
    let root = temp.0.join("engine");
    let options = StoreOptions::default();
    let mut store = EngineStore::initialize(&root, id(INSTANCE), options.clone()).unwrap();
    populate(&mut store);
    drop(store);
    decimal_predecessor(&root, true);
    let mut store = EngineStore::open(&root, options.clone()).unwrap();
    let decimal_table = id("948e8fee-d3f1-43de-89f3-b0279d41a801");
    let primary = "948e8fee-d3f1-43de-89f3-b0279d41a802";
    let definition: TableDefinition = serde_json::from_value(serde_json::json!({
        "name":"payments", "primary_key_column_id":primary,
        "columns":[
            {"column_id":primary,"name":"id","type":"int64","nullable":false},
            {"column_id":"948e8fee-d3f1-43de-89f3-b0279d41a803","name":"amount","type":"decimal(6,2)","nullable":false}
        ]
    })).unwrap();
    success(store.create_table(decimal_table.clone(), definition));
    let view = id("948e8fee-d3f1-43de-89f3-b0279d41a804");
    success(store.register_view(
        view.clone(),
        rowvane_core::Identifier::new("doubled_payments", false).unwrap(),
        "SELECT amount + amount AS doubled, amount - amount AS difference FROM payments WHERE amount + amount < amount".into(),
    ));
    let amount: Value =
        serde_json::from_str(r#"{"type":"decimal(6,2)","value":"-1650.75"}"#).unwrap();
    let request = Request {
        schema_versions: Default::default(),
        expected_commit: Some(DecimalU64::new(store.published_commit())),
        operations: vec![Mutation::Insert {
            table_id: decimal_table.as_str().into(),
            row: vec![Value::Int64(Some(1)), amount.clone()],
        }],
    };
    let receipt = success(store.submit(&id(PRODUCER), 2, request.clone()));
    let expected = store.snapshot(view.as_str()).unwrap();
    let exact: Value =
        serde_json::from_str(r#"{"type":"decimal(6,2)","value":"-3301.50"}"#).unwrap();
    let zero: Value = serde_json::from_str(r#"{"type":"decimal(6,2)","value":"0.00"}"#).unwrap();
    assert_eq!(
        expected.result.rows(),
        &BTreeMap::from([(vec![exact, zero], 1)])
    );
    let overflow: Value =
        serde_json::from_str(r#"{"type":"decimal(6,2)","value":"-9000.00"}"#).unwrap();
    assert!(matches!(store.submit(
        &id(PRODUCER), 3, Request {
            schema_versions: Default::default(),
            expected_commit: Some(DecimalU64::new(receipt.commit())),
            operations: vec![Mutation::Insert { table_id: decimal_table.as_str().into(), row: vec![Value::Int64(Some(2)), overflow] }],
        },
    ), CommitOutcome::Rejected(error) if error.code == "NUMERIC_OVERFLOW"));
    assert_eq!(store.snapshot(view.as_str()).unwrap(), expected);
    drop(store);
    decimal_predecessor(&root, false);
    let mut reopened = EngineStore::open(&root, options.clone()).unwrap();
    assert_eq!(
        success(reopened.submit(&id(PRODUCER), 2, request.clone())),
        receipt
    );
    assert!(matches!(
        reopened.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(reopened);
    decimal_predecessor(&root, false);
    let mut reopened = EngineStore::open(&root, options).unwrap();
    assert_eq!(success(reopened.submit(&id(PRODUCER), 2, request)), receipt);
    assert_eq!(reopened.snapshot(view.as_str()).unwrap(), expected);
    assert_eq!(
        reopened
            .database()
            .table_rows(decimal_table.as_str())
            .unwrap()[&Value::Int64(Some(1))][1],
        amount
    );
}

fn decimal_predecessor(root: &Path, compatible: bool) {
    check_predecessor(root, "ROWVANE_DECIMAL_PREDECESSOR", compatible);
}

fn check_predecessor(root: &Path, variable: &str, compatible: bool) {
    if let Some(binary) = std::env::var_os(variable) {
        let before = tree(root);
        let output = std::process::Command::new(binary)
            .args(["status", "--data-dir"])
            .arg(root)
            .output()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.success(), compatible, "{stderr}");
        if !compatible {
            assert!(stderr.contains("UNSUPPORTED_PAYLOAD_VERSION"), "{stderr}");
        }
        assert_eq!(before, tree(root));
    }
}

#[test]
fn timestamp_catalog_refuses_the_previous_reader_and_recovers_exact_instants() {
    use rowvane_core::{
        Identifier, Value,
        database::Mutation,
        durable::{Request, TableDefinition},
    };
    const PREDECESSOR: &str = "ROWVANE_TIMESTAMP_PREDECESSOR";
    let temp = Temp::new();
    let root = temp.0.join("engine");
    let options = StoreOptions::default();
    let mut store = EngineStore::initialize(&root, id(INSTANCE), options.clone()).unwrap();
    populate(&mut store);
    drop(store);
    check_predecessor(&root, PREDECESSOR, true);

    let mut store = EngineStore::open(&root, options.clone()).unwrap();
    let table = id("66770000-0000-4000-8000-000000000001");
    let view = id("66770000-0000-4000-8000-000000000005");
    let definition: TableDefinition = serde_json::from_value(serde_json::json!({
        "name": "events", "primary_key_column_id":"66770000-0000-4000-8000-000000000002",
        "columns":[
            {"column_id":"66770000-0000-4000-8000-000000000002","name":"id","type":"int64","nullable":false},
            {"column_id":"66770000-0000-4000-8000-000000000003","name":"occurred","type":"timestamp_utc","nullable":true},
            {"column_id":"66770000-0000-4000-8000-000000000004","name":"observed","type":"timestamp_utc","nullable":false}
        ],
    })).unwrap();
    success(store.create_table(table.clone(), definition));
    success(store.register_view(
        view.clone(),
        Identifier::new("earlier", false).unwrap(),
        "SELECT occurred FROM events WHERE occurred < observed".into(),
    ));
    let insert = |key, occurred| Mutation::Insert {
        table_id: table.as_str().into(),
        row: vec![
            Value::Int64(Some(key)),
            Value::TimestampUtc(occurred),
            Value::TimestampUtc(Some(0)),
        ],
    };
    let request = Request {
        schema_versions: Default::default(),
        expected_commit: None,
        operations: vec![
            insert(1, Some(i64::MIN)),
            insert(2, None),
            insert(3, Some(0)),
            insert(4, Some(i64::MAX)),
        ],
    };
    let receipt = success(store.submit(&id(PRODUCER), 2, request.clone()));
    let snapshot = store.snapshot(view.as_str()).unwrap();
    assert_eq!(
        snapshot.result.rows(),
        &BTreeMap::from([(vec![Value::TimestampUtc(Some(i64::MIN))], 1)])
    );
    drop(store);
    check_predecessor(&root, PREDECESSOR, false);
    let mut store = EngineStore::open(&root, options.clone()).unwrap();
    assert_eq!(
        success(store.submit(&id(PRODUCER), 2, request.clone())),
        receipt
    );
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);
    check_predecessor(&root, PREDECESSOR, false);
    let mut store = EngineStore::open(&root, options).unwrap();
    assert_eq!(success(store.submit(&id(PRODUCER), 2, request)), receipt);
    assert_eq!(store.snapshot(view.as_str()).unwrap(), snapshot);
}

#[test]
fn integer_average_on_loaded_history_requires_the_decimal_reader() {
    use rowvane_core::{Value, durable::ViewLifecycleRequest, types::DecimalType};

    let temp = Temp::new();
    let root = temp.0.join("engine");
    let options = StoreOptions::default();
    let mut store = EngineStore::initialize(&root, id(INSTANCE), options.clone()).unwrap();
    populate(&mut store);
    drop(store);
    decimal_predecessor(&root, true);
    let ViewLifecycleRequest::Build(mut build) = lifecycle_build() else {
        unreachable!();
    };
    build.sql = "SELECT AVG(amount) AS average FROM facts".into();
    let mut store = EngineStore::open(&root, options.clone()).unwrap();
    let request = ViewLifecycleRequest::Build(build);
    let receipt = success(store.apply_view_lifecycle(request.clone()));
    let expected = store.snapshot(LIFECYCLE_VIEW).unwrap();
    let kind = DecimalType::new(38, 6).unwrap();
    assert_eq!(
        expected.result.rows(),
        &BTreeMap::from([(vec![Value::Decimal(kind, Some(10_000_000))], 1)])
    );
    drop(store);
    decimal_predecessor(&root, false);
    let mut store = EngineStore::open(&root, options.clone()).unwrap();
    assert_eq!(
        success(store.apply_view_lifecycle(request.clone())),
        receipt
    );
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);
    decimal_predecessor(&root, false);
    let mut store = EngineStore::open(&root, options).unwrap();
    assert_eq!(success(store.apply_view_lifecycle(request)), receipt);
    assert_eq!(store.snapshot(LIFECYCLE_VIEW).unwrap(), expected);
}

#[test]
fn reconciled_authority_survives_checkpoint_restart_and_a_new_restore() {
    use rowvane_core::durable::RegistrationDefinition;
    let temp = Temp::new();
    let original = temp.0.join("original");
    let package = temp.0.join("package");
    let restored = temp.0.join("restored");
    let next_package = temp.0.join("next-package");
    let replacement = temp.0.join("replacement");
    let options = StoreOptions::default();
    let limits = BackupLimits::default();
    source(&original);
    ColdSource::open(&original, Limits::default())
        .unwrap()
        .backup_to(&package, limits.clone())
        .unwrap();
    restore_backup(&package, &restored, options.clone(), limits.clone()).unwrap();
    let epoch = id("bcb37bd1-35bc-4188-9c5a-9a6572ff2d99");
    let decision_hash = "a".repeat(64);
    let probe = |code: &str| {
        if let Some(executable) = std::env::var_os("ROWVANE_RELEASE_PREDECESSOR") {
            let contents = tree(&restored);
            let output = std::process::Command::new(executable)
                .arg("status")
                .arg("--data-dir")
                .arg(&restored)
                .output()
                .unwrap();
            assert!(!output.status.success());
            assert!(String::from_utf8_lossy(&output.stderr).contains(code));
            assert_eq!(tree(&restored), contents);
        }
    };
    let restore_guard;
    {
        let mut store = EngineStore::open(&restored, options.clone()).unwrap();
        restore_guard = store.restore_status().unwrap().clone();
        assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
        let mut wrong = restore_guard.clone();
        wrong.commit += 1;
        assert!(
            store
                .authorize_reconciled_writes(&wrong, epoch.clone(), &decision_hash)
                .is_err()
        );
        assert!(
            store
                .authorize_reconciled_writes(&restore_guard, epoch.clone(), "not-a-digest")
                .is_err()
        );
        assert_eq!(store.lifecycle(), StoreLifecycle::ReconciliationRequired);
        store
            .authorize_reconciled_writes(&restore_guard, epoch.clone(), &decision_hash)
            .unwrap();
        assert_eq!(store.lifecycle(), StoreLifecycle::Ready);
        assert_eq!(store.published_commit(), restore_guard.commit);
        assert_eq!(store.write_authority().unwrap().epoch, epoch);
    }
    probe("UNSUPPORTED_STORAGE_FORMAT");
    {
        let mut store = EngineStore::open(&restored, options.clone()).unwrap();
        store
            .authorize_reconciled_writes(&restore_guard, epoch.clone(), &decision_hash)
            .unwrap();
        assert!(
            store
                .authorize_reconciled_writes(&restore_guard, epoch.clone(), &"b".repeat(64))
                .is_err()
        );
        success(store.register_producer(
            id("698510cf-2f2b-44f1-bae7-3e9881bd366d"),
            RegistrationDefinition {
                label: "post-restore".into(),
            },
        ));
        assert!(matches!(
            store.checkpoint(),
            CheckpointOutcome::Completed(_)
        ));
    }
    probe("UNSUPPORTED_STORAGE_FORMAT");
    {
        let store = EngineStore::open(&restored, options.clone()).unwrap();
        assert_eq!(store.published_commit(), restore_guard.commit + 1);
        assert_eq!(store.write_authority().unwrap().epoch, epoch);
    }
    ColdSource::open(&restored, Limits::default())
        .unwrap()
        .backup_to(&next_package, limits.clone())
        .unwrap();
    restore_backup(&next_package, &replacement, options.clone(), limits).unwrap();
    let next = EngineStore::open(&replacement, options).unwrap();
    assert_eq!(next.published_commit(), restore_guard.commit + 1);
    assert_eq!(next.lifecycle(), StoreLifecycle::ReconciliationRequired);
    assert!(next.write_authority().is_none());
}
#[test]
fn cold_restore_preserves_generation_fences_and_the_predecessor_refuses_new_history() {
    let temp = Temp::new();
    let root = temp.0.join("source");
    let predecessor = std::env::var_os("ROWVANE_PRODUCER_PREDECESSOR");
    let check_predecessor = |code: Option<&str>| {
        if let Some(bin) = &predecessor {
            let before = tree(&root);
            let output = std::process::Command::new(bin)
                .arg("status")
                .arg("--data-dir")
                .arg(&root)
                .output()
                .unwrap();
            assert_eq!(output.status.success(), code.is_none());
            if let Some(code) = code {
                let error = String::from_utf8(output.stderr).unwrap();
                assert!(error.contains(code), "{error}");
            }
            assert_eq!(tree(&root), before);
        }
    };
    let mut store = EngineStore::initialize(&root, id(INSTANCE), StoreOptions::default()).unwrap();
    populate(&mut store);
    let before = store.base_snapshot().unwrap();
    let producer = id(PRODUCER);
    let status = store.producer_status(&producer).unwrap();
    drop(store);
    check_predecessor(None);
    let mut store = EngineStore::open(&root, StoreOptions::default()).unwrap();
    let key = ProducerSlotKey {
        slot: 1,
        generation: DecimalU64::new(1),
    };
    let adopted = success(store.apply_producer_slot(ProducerSlotRequest {
        key,
        operation_id: id("11111111-1111-4111-8111-111111111115"),
        expected_commit: DecimalU64::new(OLD_COMMIT),
        action: ProducerSlotAction::Adopt {
            producer_id: producer.clone(),
        },
    }));
    assert_eq!(
        store.producer_status_in_slot(key).unwrap().latest_receipt,
        status.latest_receipt
    );
    drop(store);
    check_predecessor(Some("UNSUPPORTED_PAYLOAD_VERSION"));
    let mut store = EngineStore::open(&root, StoreOptions::default()).unwrap();
    let retired = success(store.apply_producer_slot(ProducerSlotRequest {
        key,
        operation_id: id("11111111-1111-4111-8111-111111111116"),
        expected_commit: DecimalU64::new(adopted.commit()),
        action: ProducerSlotAction::Retire {
            last_sequence: DecimalU64::new(status.high_water_sequence),
            last_request_sha256: status.latest_request_sha256,
        },
    }));
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);
    check_predecessor(Some("UNSUPPORTED_CHECKPOINT_FORMAT"));
    let package = temp.0.join("package");
    let backup = ColdSource::open(&root, Limits::default())
        .unwrap()
        .backup_to(&package, BackupLimits::default())
        .unwrap();
    assert_eq!(backup.commit, retired.commit());
    let restored = temp.0.join("restored");
    restore_backup(
        &package,
        &restored,
        StoreOptions::default(),
        BackupLimits::default(),
    )
    .unwrap();
    let source = ColdSource::open(restored, Limits::default()).unwrap();
    assert_eq!(source.base_snapshot().unwrap(), before);
    assert_eq!(source.report().logical_sha256, backup.logical_sha256);
    assert!(source.restore_status().is_some());
    let slot = source.producer_slots().next().unwrap();
    assert_eq!(slot.receipt.key, key);
    assert_eq!(slot.receipt.producer_id, producer);
    assert!(!slot.receipt.active);
}

#[test]
fn left_join_view_semantics_survive_replay_and_checkpoint_and_fence_the_previous_reader() {
    use rowvane_core::{
        Identifier, Value,
        database::Mutation,
        durable::{
            BuildViewRequest, DurableState, ReplaceViewRequest, Request, Transition,
            ViewLifecycleRequest,
        },
    };
    let temp = Temp::new();
    let root = temp.0.join("engine");
    let options = StoreOptions::default();
    let mut store = EngineStore::initialize(&root, id(INSTANCE), options.clone()).unwrap();
    populate(&mut store);
    drop(store);
    let predecessor = std::env::var_os("ROWVANE_JOIN_PREDECESSOR");
    let check_predecessor = |expect_success: bool| {
        if let Some(binary) = &predecessor {
            let before = tree(&root);
            let output = std::process::Command::new(binary)
                .args(["status", "--data-dir"])
                .arg(&root)
                .output()
                .unwrap();
            let error = String::from_utf8(output.stderr).unwrap();
            assert_eq!(output.status.success(), expect_success, "{error}");
            if !expect_success {
                assert!(error.contains("UNSUPPORTED_SEMANTICS"), "{error}");
            }
            assert_eq!(tree(&root), before);
        }
    };
    check_predecessor(true);
    let mut store = EngineStore::open(&root, options.clone()).unwrap();
    success(store.submit(
        &id(PRODUCER),
        2,
        Request {
            schema_versions: Default::default(),
            expected_commit: Some(DecimalU64::new(OLD_COMMIT)),
            operations: vec![Mutation::Delete {
                table_id: LABELS.into(),
                key: Value::Int64(Some(2)),
            }],
        },
    ));
    let sql = "SELECT f.id, l.id AS label_id FROM facts f LEFT JOIN labels l ON f.id=l.id";
    let build = ViewLifecycleRequest::Build(BuildViewRequest {
        operation_id: id("47800000-0000-4000-8000-000000000002"),
        view_id: id(LIFECYCLE_VIEW),
        name: Identifier::new("left_facts", false).unwrap(),
        sql: sql.into(),
        expected_commit: Some(DecimalU64::new(store.published_commit())),
    });
    success(store.apply_view_lifecycle(build));
    let replace = ViewLifecycleRequest::Replace(ReplaceViewRequest {
        operation_id: id("47800000-0000-4000-8000-000000000003"),
        view_id: id(VIEW),
        expected_generation: DecimalU64::new(1),
        sql: sql.into(),
        expected_commit: Some(DecimalU64::new(store.published_commit())),
    });
    let receipt = success(store.apply_view_lifecycle(replace.clone()));
    success(store.submit(
        &id(PRODUCER),
        3,
        Request {
            schema_versions: Default::default(),
            expected_commit: Some(DecimalU64::new(store.published_commit())),
            operations: vec![Mutation::Insert {
                table_id: LABELS.into(),
                row: vec![Value::Int64(Some(2))],
            }],
        },
    ));
    let matched = vec![Value::Int64(Some(2)), Value::Int64(Some(2))];
    for view in [LIFECYCLE_VIEW, VIEW] {
        let snapshot = store.snapshot(view).unwrap();
        assert_eq!(snapshot.result.rows().get(&matched), Some(&1));
    }
    let unmatch = Request {
        schema_versions: Default::default(),
        expected_commit: Some(DecimalU64::new(store.published_commit())),
        operations: vec![Mutation::Delete {
            table_id: LABELS.into(),
            key: Value::Int64(Some(2)),
        }],
    };
    let unmatch_receipt = success(store.submit(&id(PRODUCER), 4, unmatch.clone()));
    let check = |store: &EngineStore| {
        for (view, generation) in [(LIFECYCLE_VIEW, 1), (VIEW, 2)] {
            let snapshot = store.snapshot(view).unwrap();
            assert_eq!(snapshot.generation, generation);
            assert!(snapshot.columns[1].nullable);
            assert_eq!(
                snapshot.result.rows(),
                &BTreeMap::from([
                    (vec![Value::Int64(Some(1)), Value::Int64(Some(1))], 1),
                    (vec![Value::Int64(Some(2)), Value::Int64(None)], 1),
                ])
            );
            let state = store.pin_read_state();
            let (_, definition, _) = state
                .catalog_views()
                .find(|(id, _, _)| id.as_str() == view)
                .unwrap();
            assert_eq!(definition.plan_semantic_version, "2");
        }
    };
    check(&store);
    let mut damaged = store.pin_read_state().snapshot_state().unwrap();
    for entry in &mut damaged.catalog {
        if let Transition::ViewLifecycle(view) = entry {
            view.definition.plan_semantic_version = "1".into();
        }
    }
    assert!(
        matches!(DurableState::from_snapshot(damaged, options.limits.clone()),
        Err(error) if error.code == "CORRUPT_CHECKPOINT")
    );
    drop(store);
    check_predecessor(false);
    let mut store = EngineStore::open(&root, options.clone()).unwrap();
    check(&store);
    assert_eq!(
        success(store.submit(&id(PRODUCER), 4, unmatch.clone())),
        unmatch_receipt
    );
    assert_eq!(
        success(store.apply_view_lifecycle(replace.clone())),
        receipt
    );
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);
    check_predecessor(false);
    let mut store = EngineStore::open(&root, options).unwrap();
    check(&store);
    assert_eq!(
        success(store.submit(&id(PRODUCER), 4, unmatch)),
        unmatch_receipt
    );
    assert_eq!(success(store.apply_view_lifecycle(replace)), receipt);
}

#[test]
fn counted_values_preserve_the_commit_on_capacity_refusal_and_recover_exactly() {
    use rowvane_core::{
        Identifier, Value,
        database::Mutation,
        durable::{BuildViewRequest, ReplaceViewRequest, Request, ViewLifecycleRequest},
    };
    let temp = Temp::new();
    let root = temp.0.join("engine");
    let mut options = StoreOptions::default();
    options.limits.max_groups = 3;
    let check_predecessor = |expect_success: bool| {
        if let Some(binary) = std::env::var_os("ROWVANE_COUNTED_PREDECESSOR") {
            let before = tree(&root);
            let output = std::process::Command::new(binary)
                .args(["status", "--data-dir"])
                .arg(&root)
                .output()
                .unwrap();
            let error = String::from_utf8(output.stderr).unwrap();
            assert_eq!(output.status.success(), expect_success, "{error}");
            if !expect_success {
                assert!(error.contains("UNSUPPORTED_SEMANTICS"), "{error}");
            }
            assert_eq!(tree(&root), before);
        }
    };
    let mut store = EngineStore::initialize(&root, id(INSTANCE), options.clone()).unwrap();
    populate(&mut store);
    drop(store);
    check_predecessor(true);
    let mut store = EngineStore::open(&root, options.clone()).unwrap();
    success(store.apply_view_lifecycle(ViewLifecycleRequest::Build(BuildViewRequest {
        operation_id: id("47800000-0000-4000-8000-000000000081"),
        view_id: id(LIFECYCLE_VIEW),
        name: Identifier::new("extremes", false).unwrap(),
        sql: "SELECT MIN(amount) AS low, MAX(amount) AS high, COUNT(DISTINCT amount) AS prices FROM facts".into(),
        expected_commit: Some(DecimalU64::new(store.published_commit())),
    })));
    let replace = ViewLifecycleRequest::Replace(ReplaceViewRequest {
        operation_id: id("47800000-0000-4000-8000-000000000082"),
        view_id: id(BASE_VIEW),
        expected_generation: DecimalU64::new(1),
        sql: "SELECT DISTINCT amount FROM facts".into(),
        expected_commit: Some(DecimalU64::new(store.published_commit())),
    });
    let replacement_receipt = success(store.apply_view_lifecycle(replace.clone()));
    let producer = id(PRODUCER);
    let cut = store.published_commit();
    let before = store.base_snapshot().unwrap();
    let original = store.snapshot(LIFECYCLE_VIEW).unwrap();
    let prior = store.producer_status(&producer).unwrap();
    let mut request = Request {
        schema_versions: Default::default(),
        expected_commit: Some(DecimalU64::new(cut)),
        operations: vec![
            Mutation::Delete {
                table_id: TABLE.into(),
                key: Value::Int64(Some(1)),
            },
            Mutation::Insert {
                table_id: TABLE.into(),
                row: row(3, Some(20)),
            },
        ],
    };
    let mut oversized = request.clone();
    oversized.operations.push(Mutation::Insert {
        table_id: TABLE.into(),
        row: row(4, Some(30)),
    });
    assert!(
        matches!(store.submit(&producer, 2, oversized), CommitOutcome::Rejected(error)
        if error.code == "AGGREGATE_VALUE_LIMIT")
    );
    assert_eq!(store.published_commit(), cut);
    assert_eq!(store.producer_status(&producer).unwrap(), prior);
    assert_eq!(store.base_snapshot().unwrap(), before);
    assert_eq!(store.snapshot(LIFECYCLE_VIEW).unwrap(), original);
    // A second row of the same value consumes multiplicity without another distinct slot.
    request.operations.push(Mutation::Insert {
        table_id: TABLE.into(),
        row: row(4, Some(20)),
    });
    let receipt = success(store.submit(&producer, 2, request.clone()));
    let check = |store: &EngineStore| {
        assert_eq!(
            store.snapshot(LIFECYCLE_VIEW).unwrap().result.rows(),
            &BTreeMap::from([(
                vec![
                    Value::Int64(Some(20)),
                    Value::Int64(Some(20)),
                    Value::Int128(Some(1))
                ],
                1,
            )])
        );
        assert_eq!(
            store.snapshot(BASE_VIEW).unwrap().result.rows(),
            &BTreeMap::from([
                (vec![Value::Int64(None)], 1),
                (vec![Value::Int64(Some(20))], 1),
            ])
        );
        let state = store.pin_read_state();
        for (view, generation) in [(LIFECYCLE_VIEW, 1), (BASE_VIEW, 2)] {
            let (_, definition, actual_generation) = state
                .catalog_views()
                .find(|(id, _, _)| id.as_str() == view)
                .unwrap();
            assert_eq!(definition.plan_semantic_version, "3");
            assert_eq!(actual_generation, generation);
        }
    };
    check(&store);
    drop(store);
    check_predecessor(false);
    let mut store = EngineStore::open(&root, options.clone()).unwrap();
    check(&store);
    assert_eq!(
        success(store.submit(&producer, 2, request.clone())),
        receipt
    );
    assert_eq!(
        success(store.apply_view_lifecycle(replace.clone())),
        replacement_receipt
    );
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);
    check_predecessor(false);
    let mut recovered = EngineStore::open(&root, options.clone()).unwrap();
    check(&recovered);
    assert_eq!(success(recovered.submit(&producer, 2, request)), receipt);
    assert_eq!(
        success(recovered.apply_view_lifecycle(replace)),
        replacement_receipt
    );
    drop(recovered);

    let package = temp.0.join("package");
    let backup = ColdSource::open(&root, options.limits.clone())
        .unwrap()
        .backup_to(&package, BackupLimits::default())
        .unwrap();
    assert_eq!(backup.commit, receipt.commit());
    let target = temp.0.join("restored");
    restore_backup(&package, &target, options.clone(), BackupLimits::default()).unwrap();
    let restored = EngineStore::open(&target, options).unwrap();
    assert_eq!(restored.lifecycle(), StoreLifecycle::ReconciliationRequired);
    check(&restored);
}
#[test]
fn cold_package_copies_every_regular_file_and_empty_directory_without_shared_inodes() {
    let temp = Temp::new();
    let root = temp.0.join("source");
    source(&root);
    private_file(&root.join("unknown-note"), b"opaque retained bytes\0\xff");
    directory(&root.join("a"));
    directory(&root.join("a/empty"));
    private_file(&root.join("a/nested"), &vec![b'x'; 100_000]);
    private_file(&root.join("a-b"), b"sibling order");
    private_file(
        &root.join("diagnostics/private-tail"),
        b"retained diagnostic",
    );
    private_file(
        &root.join("checkpoints/checkpoint-00000000000000000999-00000000000000000000.tmp"),
        b"partial orphan",
    );
    fs::set_permissions(root.join("unknown-note"), fs::Permissions::from_mode(0o400)).unwrap();
    let before = tree(&root);
    let source = ColdSource::open(&root, Limits::default()).unwrap();
    let expected = source.report().clone();
    let destination = temp.0.join("package");
    let report = source
        .backup_to(&destination, BackupLimits::default())
        .unwrap();
    assert_eq!(report.commit, NEW_COMMIT);
    assert_eq!(report.instance_id, id(INSTANCE));
    assert_eq!(report.logical_sha256, expected.logical_sha256);
    assert_eq!(report.derived_sha256, expected.derived_sha256);
    assert_eq!(
        verify_backup(&destination, Limits::default(), BackupLimits::default()).unwrap(),
        report
    );
    assert_eq!(tree(&root), before);
    assert_eq!(packaged_tree(&destination), before);
    assert!(destination.join("COMPLETE").is_file());
    assert!(destination.join("INDEX").is_file());
    let files = before
        .values()
        .filter(|x| matches!(x, Image::File(_)))
        .count() as u64;
    assert_eq!(report.files, files);
    assert_eq!(report.directories, before.len() as u64 - files);
    for (path, item) in &before {
        if let Image::File(bytes) = item {
            let copied = if path == "MANIFEST" {
                destination.join("ENGINE_MANIFEST")
            } else {
                destination.join("data").join(path)
            };
            assert_eq!(fs::metadata(&copied).unwrap().len(), bytes.len() as u64);
            assert_ne!(
                (
                    fs::metadata(root.join(path)).unwrap().dev(),
                    fs::metadata(root.join(path)).unwrap().ino()
                ),
                (
                    fs::metadata(&copied).unwrap().dev(),
                    fs::metadata(&copied).unwrap().ino()
                )
            );
        }
    }
}
#[test]
fn backup_refuses_overlap_preexisting_target_and_unsupported_link_without_changing_source() {
    for variant in 0..4 {
        let temp = Temp::new();
        let root = temp.0.join("source");
        source(&root);
        let target = match variant {
            0 => root.clone(),
            1 => root.join("nested-package"),
            _ => temp.0.join("package"),
        };
        if variant == 2 {
            directory(&target);
            private_file(&target.join("keep"), b"do not overwrite");
        }
        if variant == 3 {
            std::os::unix::fs::symlink(root.join("IDENTITY"), root.join("unexpected-link"))
                .unwrap();
        }
        let before = tree(&root);
        let cold = ColdSource::open(&root, Limits::default()).unwrap();
        let error = cold
            .backup_to(&target, BackupLimits::default())
            .unwrap_err();
        assert_eq!(
            error.code,
            match variant {
                0 | 1 => "BACKUP_PATH_OVERLAP",
                2 => "DIRECTORY_NOT_EMPTY",
                _ => "BACKUP_UNSUPPORTED_ENTRY",
            }
        );
        assert_eq!(tree(&root), before);
        if variant == 2 {
            assert_eq!(fs::read(target.join("keep")).unwrap(), b"do not overwrite");
        } else if variant == 3 {
            assert!(!target.join("COMPLETE").exists());
        }
    }
}
#[test]
fn backup_resource_bounds_refuse_instead_of_omitting_files_or_publishing_completion() {
    for variant in 0..5 {
        let temp = Temp::new();
        let root = temp.0.join("source");
        source(&root);
        directory(&root.join("deep"));
        private_file(&root.join("deep/content"), b"must not omit");
        let before = tree(&root);
        let mut limits = BackupLimits::default();
        match variant {
            0 => limits.max_entries = 1,
            1 => limits.max_depth = 1,
            2 => limits.max_path_bytes = 8,
            3 => limits.max_total_bytes = 1,
            _ => limits.max_staged_bytes = 128,
        };
        let target = temp.0.join("package");
        let cold = ColdSource::open(&root, Limits::default()).unwrap();
        assert_eq!(
            cold.backup_to(&target, limits).unwrap_err().code,
            "BACKUP_RESOURCE_LIMIT"
        );
        assert!(!target.join("COMPLETE").exists());
        assert_eq!(tree(&root), before);
    }
}
#[test]
fn package_verification_refuses_omitted_corrupt_and_extra_data_without_modifying_evidence() {
    for variant in 0..7 {
        let temp = Temp::new();
        let root = temp.0.join("source");
        source(&root);
        let package = temp.0.join("package");
        ColdSource::open(&root, Limits::default())
            .unwrap()
            .backup_to(&package, BackupLimits::default())
            .unwrap();
        match variant {
            0 => fs::remove_file(package.join("data/IDENTITY")).unwrap(),
            1 => {
                let p = package.join("data").join(StorageFile::Wal(2).relative());
                let mut b = fs::read(&p).unwrap();
                *b.last_mut().unwrap() ^= 1;
                private_file(&p, &b);
            }
            2 => private_file(&package.join("data/extra"), b"unindexed"),
            3 => directory(&package.join("data/empty-extra")),
            4 => {
                let p = package.join("INDEX");
                let mut b = fs::read(&p).unwrap();
                b.pop();
                private_file(&p, &b);
            }
            5 => {
                let p = package.join("COMPLETE");
                let mut b = fs::read(&p).unwrap();
                b[24] ^= 1;
                private_file(&p, &b);
            }
            _ => private_file(
                &package.join("unexpected-root-file"),
                b"not part of the package",
            ),
        }
        let before = tree(&package);
        assert!(
            verify_backup(&package, Limits::default(), BackupLimits::default()).is_err(),
            "variant{variant}"
        );
        assert_eq!(tree(&package), before);
    }
}
#[test]
fn cold_copy_keeps_valid_incomplete_eof_in_both_source_and_package_without_repair() {
    use rowvane_core::durable::Request;
    use std::io::Write;
    let temp = Temp::new();
    let control = temp.0.join("control");
    source(&control);
    let wal = StorageFile::Wal(2).relative();
    let offset = fs::metadata(control.join(&wal)).unwrap().len() as usize;
    let mut store = EngineStore::open(&control, StoreOptions::default()).unwrap();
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
    let frame = fs::read(control.join(&wal)).unwrap()[offset..].to_vec();
    let root = temp.0.join("source");
    source(&root);
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(root.join(&wal))
        .unwrap();
    file.write_all(&frame[..frame.len() - 8]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let before = tree(&root);
    let cold = ColdSource::open(&root, Limits::default()).unwrap();
    assert_eq!(cold.report().commit, NEW_COMMIT);
    assert_eq!(cold.report().incomplete_tail_bytes, frame.len() as u64 - 8);
    let package = temp.0.join("package");
    let report = cold.backup_to(&package, BackupLimits::default()).unwrap();
    assert_eq!(report.commit, NEW_COMMIT);
    assert_eq!(tree(&root), before);
    assert_eq!(packaged_tree(&package), before);
    assert_eq!(
        verify_backup(&package, Limits::default(), BackupLimits::default()).unwrap(),
        report
    );
}
#[test]
fn special_fifo_entry_is_refused_without_opening_or_dropping_it() {
    use std::{
        ffi::CString,
        os::unix::{ffi::OsStrExt, fs::FileTypeExt},
    };
    let temp = Temp::new();
    let root = temp.0.join("source");
    source(&root);
    let before = tree(&root);
    let fifo = root.join("fifo");
    let path = CString::new(fifo.as_os_str().as_bytes()).unwrap();
    // SAFETY: CString owns a valid NUL-terminated path for this call; mode is
    // owner-only and the selected leaf is inside this test's new directory.
    assert_eq!(
        unsafe { libc::mkfifo(path.as_ptr(), 0o600) },
        0,
        "owned FIFO: {}",
        std::io::Error::last_os_error()
    );
    let package = temp.0.join("package");
    assert_eq!(
        ColdSource::open(&root, Limits::default())
            .unwrap()
            .backup_to(&package, BackupLimits::default())
            .unwrap_err()
            .code,
        "BACKUP_UNSUPPORTED_ENTRY"
    );
    assert!(fs::symlink_metadata(&fifo).unwrap().file_type().is_fifo());
    assert!(!package.join("COMPLETE").exists());
    fs::remove_file(fifo).unwrap();
    assert_eq!(tree(&root), before);
}
#[cfg(target_os = "linux")]
#[test]
fn actual_non_utf8_file_is_explicitly_refused_on_linux_and_preserved() {
    use std::{ffi::OsString, os::unix::ffi::OsStringExt};
    let temp = Temp::new();
    let root = temp.0.join("source");
    source(&root);
    let opaque = root.join(OsString::from_vec(vec![0xff, 0xfe]));
    private_file(&opaque, b"opaque-name evidence");
    let package = temp.0.join("package");
    assert_eq!(
        ColdSource::open(&root, Limits::default())
            .unwrap()
            .backup_to(&package, BackupLimits::default())
            .unwrap_err()
            .code,
        "BACKUP_UNSUPPORTED_ENTRY"
    );
    assert_eq!(fs::read(opaque).unwrap(), b"opaque-name evidence");
    assert!(!package.join("COMPLETE").exists());
}
