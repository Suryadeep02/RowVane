mod crash_support;
#[allow(dead_code)]
mod oracle_support;
#[path = "../../../testkit/native_crash_supervisor.rs"]
mod supervisor;

use crash_support::{INSTANCE, PRODUCER, TABLE, Temp, VIEW, definition, id, success};
use rowvane_core::{
    DataType, Identifier, Value,
    durable::{
        AddColumnRequest, DecimalU64, DurableReceipt, RegistrationDefinition, ReplaceViewRequest,
        Request, SourceBatch, SourceOutcome, StoredColumn, ViewLifecycleRequest,
    },
    storage::{
        BackupLimits, CheckpointOutcome, ColdSource, CommitOutcome, CommitPoint, EngineStore,
        StoreOptions, restore_backup,
    },
};
use std::{fs, io::Write, path::Path};
use supervisor::{Phase, Supervisor};

const OWNED: &[u8] = b"rowvane disposable migration crash test";

fn append_paid() -> AddColumnRequest {
    AddColumnRequest {
        operation_id: id("77660000-0000-4000-8000-000000000004"),
        table_id: id(TABLE),
        expected_schema_version: DecimalU64::new(1),
        column: StoredColumn {
            column_id: id("77660000-0000-4000-8000-000000000005"),
            name: Identifier::new("paid", false).unwrap(),
            data_type: DataType::Bool,
            nullable: false,
        },
        default: Some(Value::Bool(Some(false))),
    }
}

#[test]
fn migration_retries_and_historical_producer_receipts_survive_checkpoint() {
    let root = Temp::new();
    let data = root.0.join("schema");
    let options = StoreOptions::default();
    let producer = id(PRODUCER);
    let mut store = EngineStore::initialize(&data, id(INSTANCE), options.clone()).unwrap();
    success(store.create_table(id(TABLE), definition()));
    success(store.register_view(
        id(VIEW),
        Identifier::new("totals", false).unwrap(),
        "SELECT SUM(amount) AS total FROM facts".into(),
    ));
    success(store.register_producer(
        producer.clone(),
        RegistrationDefinition {
            label: "client".into(),
        },
    ));
    let request = |version: Option<u64>, row: Vec<Value>| -> Request {
        let mut json = serde_json::json!({
            "expected_commit": null,
            "operations": [{"op":"upsert", "table_id":TABLE, "row":row}],
        });
        if let Some(version) = version {
            json["schema_versions"] = serde_json::json!({ (TABLE):version.to_string() });
        }
        serde_json::from_value(json).unwrap()
    };
    let old = request(None, vec![Value::Int64(Some(1)), Value::Int64(Some(7))]);
    let old_receipt = success(store.submit(&producer, 1, old.clone()));
    let append = append_paid();
    let pinned = store.pin_read_state();
    assert_eq!(
        pinned
            .check_schema_migration(append.clone(), 1, u64::MAX)
            .err()
            .unwrap()
            .code,
        "WORK_LIMIT"
    );
    let prediction = pinned
        .check_schema_migration(append.clone(), 250_000, 16 * 1_048_576)
        .unwrap();
    assert!(!prediction.already_committed);
    assert_eq!(prediction.row_count.get(), 1);
    assert_eq!(pinned.database().table_schema_version(TABLE).unwrap(), 1);
    let migration = success(store.apply_schema_migration(append.clone()));
    assert_eq!(
        migration,
        DurableReceipt::SchemaMigration(prediction.receipt)
    );
    assert_eq!(migration.commit(), old_receipt.commit() + 1);
    assert_eq!(pinned.database().table_schema_version(TABLE).unwrap(), 1);
    assert_eq!(
        pinned
            .database()
            .table_rows(TABLE)
            .unwrap()
            .values()
            .next()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        pinned.database().snapshot(VIEW).unwrap().result,
        store.snapshot(VIEW).unwrap().result
    );
    assert_eq!(
        store.base_snapshot().unwrap()[0].rows[0][2],
        Value::Bool(Some(false))
    );
    assert_eq!(
        success(store.submit(&producer, 1, old.clone())),
        old_receipt
    );
    assert!(matches!(store.submit(&producer, 2, old.clone()),
        CommitOutcome::Rejected(error) if error.code == "SCHEMA_VERSION_STALE"));
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    assert_eq!(
        success(store.apply_schema_migration(append.clone())),
        migration
    );
    let mut conflict = append;
    conflict.default = Some(Value::Bool(Some(true)));
    assert!(matches!(store.apply_schema_migration(conflict),
        CommitOutcome::Rejected(error) if error.code == "MIGRATION_CONFLICT"));
    assert_eq!(success(store.submit(&producer, 1, old)), old_receipt);
    let current = request(
        Some(2),
        vec![
            Value::Int64(Some(1)),
            Value::Int64(Some(9)),
            Value::Bool(Some(true)),
        ],
    );
    let current_receipt = success(store.submit(&producer, 2, current.clone()));
    assert_eq!(current_receipt.commit(), migration.commit() + 1);
    assert_eq!(
        store.base_snapshot().unwrap()[0].rows[0][2],
        Value::Bool(Some(true))
    );
    success(
        store.apply_view_lifecycle(ViewLifecycleRequest::Replace(ReplaceViewRequest {
            operation_id: id("77660000-0000-4000-8000-00000000000b"),
            view_id: id(VIEW),
            sql: "SELECT COUNT(paid) AS paid_count, SUM(amount) AS total FROM facts".into(),
            expected_commit: None,
            expected_generation: DecimalU64::new(1),
        })),
    );
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    let truth = oracle.exchange(&serde_json::json!({
        "tables":store.base_snapshot().unwrap(),
        "queries":[{"id":VIEW,"types":["int128","int128"],"sql":"SELECT COUNT(paid), SUM(amount) FROM facts"}],
    })).unwrap();
    assert_eq!(truth["outcome"], "ok", "{truth}");
    let expected: Vec<Value> =
        serde_json::from_value(truth["results"][0]["rows"][0]["values"].clone()).unwrap();
    assert_eq!(
        store.snapshot(VIEW).unwrap().result.rows().get(&expected),
        Some(&1)
    );
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    let mut store = EngineStore::open(&data, options).unwrap();
    assert_eq!(
        success(store.submit(&producer, 2, current)),
        current_receipt
    );
    assert_eq!(
        store.snapshot(VIEW).unwrap().result.rows().get(&expected),
        Some(&1)
    );
}

#[test]
fn versioned_sources_keep_revision_fingerprints_across_schema_versions() {
    const SOURCE: &str = "77660000-0000-4000-8000-000000000006";
    let root = Temp::new();
    let data = root.0.join("source-schema");
    let options = StoreOptions::default();
    let mut store = EngineStore::initialize(&data, id(INSTANCE), options.clone()).unwrap();
    success(store.create_table(id(TABLE), definition()));
    let registration = serde_json::from_value(serde_json::json!({
        "table_id":TABLE, "partitions":1, "mode":"versioned",
    }))
    .unwrap();
    success(store.register_source(id(SOURCE), registration));
    let batch =
        |offset: u64, version: Option<u64>, revision: u64, rows: Vec<Vec<Value>>| -> SourceBatch {
            let mut request = serde_json::json!({
                "source_id":SOURCE, "epoch":"1", "partition":0, "offset":offset.to_string(),
                "events":rows.into_iter().map(|row| serde_json::json!({
                    "revision":revision.to_string(), "change":{"op":"upsert","row":row},
                })).collect::<Vec<_>>(),
            });
            if let Some(version) = version {
                request["schema_version"] = serde_json::json!(version.to_string());
            }
            serde_json::from_value(request).unwrap()
        };
    let row = |key, amount| vec![Value::Int64(Some(key)), Value::Int64(Some(amount))];
    let old = batch(1, None, 1, vec![row(1, 7), row(2, 8)]);
    let receipt = success(store.submit_source(old.clone()));
    success(store.apply_schema_migration(append_paid()));
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    assert_eq!(success(store.submit_source(old)), receipt);
    assert!(
        matches!(store.submit_source(batch(2, None, 2, vec![row(1, 8)])),
        CommitOutcome::Rejected(error) if error.code == "SCHEMA_VERSION_STALE")
    );
    let extended = |amount, paid| {
        let mut value = row(1, amount);
        value.push(Value::Bool(Some(paid)));
        value
    };
    assert!(
        matches!(store.submit_source(batch(2, Some(2), 1, vec![extended(7, true)])),
        CommitOutcome::Rejected(error) if error.code == "SOURCE_REVISION_CONFLICT")
    );
    let DurableReceipt::Source(duplicate) =
        success(store.submit_source(batch(2, Some(2), 1, vec![extended(7, false)])))
    else {
        panic!("expected a source receipt");
    };
    assert_eq!(duplicate.outcomes, [SourceOutcome::Duplicate]);
    let update = batch(3, Some(2), 2, vec![extended(9, true)]);
    let receipt = success(store.submit_source(update.clone()));
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    let mut store = EngineStore::open(&data, options).unwrap();
    assert_eq!(success(store.submit_source(update)), receipt);
    assert_eq!(
        store.base_snapshot().unwrap()[0].rows,
        [
            extended(9, true),
            vec![
                Value::Int64(Some(2)),
                Value::Int64(Some(8)),
                Value::Bool(Some(false)),
            ]
        ]
    );
}

#[test]
fn migration_crash_child() {
    let Some(data) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let data = std::path::PathBuf::from(data).canonicalize().unwrap();
    let owned = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../.tools/native-crash-tests")
        .canonicalize()
        .unwrap();
    assert!(data.starts_with(owned));
    assert_eq!(
        fs::read(data.parent().unwrap().join("OWNED_TEST_DIRECTORY")).unwrap(),
        OWNED
    );
    let phase = Phase::parse(&std::env::var("ROWVANE_CRASH_CHILD_PHASE").unwrap()).unwrap();
    let pause = move |commit| {
        println!(
            "ROWVANE_PHASE {}",
            serde_json::json!({"phase":phase.name(),"commit":commit})
        );
        std::io::stdout().flush().unwrap();
        loop {
            std::thread::park();
        }
    };
    let mut store = EngineStore::open(&data, StoreOptions::default()).unwrap();
    store.set_observer(move |point, state| {
        let step = match point {
            CommitPoint::Prepared => Phase::Prepared,
            CommitPoint::BeforeAppend => Phase::BeforeAppend,
            CommitPoint::Written => Phase::Written,
            CommitPoint::Synchronized => Phase::Synchronized,
            CommitPoint::Published => Phase::Published,
        };
        if step == phase {
            pause(state.commit());
        }
    });
    let receipt = success(store.apply_schema_migration(append_paid()));
    assert_eq!(phase, Phase::Response);
    pause(receipt.commit());
}

#[test]
fn migration_process_kills_preserve_one_schema_and_retry_receipt() {
    use std::os::unix::process::ExitStatusExt;
    let executable = std::env::current_exe().unwrap();
    for phase in Phase::ALL {
        let root = Temp::new();
        fs::write(root.0.join("OWNED_TEST_DIRECTORY"), OWNED).unwrap();
        let data = root.0.join("db");
        let options = StoreOptions::default();
        let mut store = EngineStore::initialize(&data, id(INSTANCE), options.clone()).unwrap();
        success(store.create_table(id(TABLE), definition()));
        success(store.register_producer(
            id(PRODUCER),
            RegistrationDefinition {
                label: "owner".into(),
            },
        ));
        let initial: Request = serde_json::from_value(serde_json::json!({
            "expected_commit":null, "operations":[{"op":"insert","table_id":TABLE,
                "row":[Value::Int64(Some(1)),Value::Int64(Some(7))]}],
        }))
        .unwrap();
        let before = success(store.submit(&id(PRODUCER), 1, initial)).commit();
        drop(store);
        let observed = before + u64::from(matches!(phase, Phase::Published | Phase::Response));
        let mut child = Supervisor::launch_controlled(
            &executable,
            &data,
            "migration_crash_child",
            phase.name(),
            observed,
            &root.0.join("child-stderr.log"),
        );
        assert_eq!(child.kill_and_wait().signal(), Some(9));
        let mut store = EngineStore::open(&data, options.clone()).unwrap();
        let version = store.table_schema_version(&id(TABLE)).unwrap().get();
        match phase {
            Phase::Prepared | Phase::BeforeAppend => assert_eq!(version, 1),
            Phase::Written => assert!((1..=2).contains(&version)),
            _ => assert_eq!(version, 2),
        }
        assert_eq!(store.published_commit(), before + version - 1);
        assert_eq!(
            store.base_snapshot().unwrap()[0].rows[0].len(),
            version as usize + 1
        );
        let receipt = success(store.apply_schema_migration(append_paid()));
        assert_eq!(receipt.commit(), before + 1);
        assert_eq!(
            success(store.apply_schema_migration(append_paid())),
            receipt
        );
        assert_eq!(
            store.base_snapshot().unwrap()[0].rows[0][2],
            Value::Bool(Some(false))
        );
        if phase == Phase::Response {
            drop(store);
            check_predecessor(&data, "UNSUPPORTED_PAYLOAD_VERSION");
            let mut store = EngineStore::open(&data, options.clone()).unwrap();
            let checkpoint = store.checkpoint();
            assert!(
                matches!(checkpoint, CheckpointOutcome::Completed(_)),
                "{checkpoint:?}"
            );
            drop(store);
            check_predecessor(&data, "UNSUPPORTED_CHECKPOINT_FORMAT");
            let package = root.0.join("package");
            ColdSource::open(&data, rowvane_core::limits::Limits::default())
                .unwrap()
                .backup_to(&package, BackupLimits::default())
                .unwrap();
            let restored = root.0.join("restored");
            restore_backup(
                &package,
                &restored,
                options.clone(),
                BackupLimits::default(),
            )
            .unwrap();
            let store = EngineStore::open(&restored, options).unwrap();
            assert_eq!(store.table_schema_version(&id(TABLE)).unwrap().get(), 2);
            assert_eq!(
                store.base_snapshot().unwrap()[0].rows[0][2],
                Value::Bool(Some(false))
            );
        }
    }
}

fn check_predecessor(data: &Path, expected: &str) {
    let Some(binary) = std::env::var_os("ROWVANE_MIGRATION_PREDECESSOR") else {
        return;
    };
    fn files(path: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
        let mut files_by_path = std::collections::BTreeMap::new();
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                files_by_path.extend(files(&entry.path()));
            } else {
                files_by_path.insert(entry.path(), fs::read(entry.path()).unwrap());
            }
        }
        files_by_path
    }
    let before = files(data);
    let output = std::process::Command::new(binary)
        .args(["status", "--data-dir"])
        .arg(data)
        .output()
        .unwrap();
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(
        !output.status.success() && error.contains(expected),
        "{error}"
    );
    assert_eq!(files(data), before);
}

#[test]
fn checkpoint_can_skip_a_view_generation_superseded_before_a_migration() {
    let root = Temp::new();
    let data = root.0.join("schema-generations");
    let options = StoreOptions::default();
    let name = |value| Identifier::new(value, false).unwrap();
    let mut store = EngineStore::initialize(&data, id(INSTANCE), options.clone()).unwrap();
    let labels = id("77660000-0000-4000-8000-00000000000c");
    let mut dimension = definition();
    dimension.name = name("labels");
    dimension.columns.truncate(1);
    success(store.create_table(id(TABLE), definition()));
    success(store.create_table(labels.clone(), dimension));
    let query = "SELECT amount FROM facts JOIN labels ON facts.id = labels.id";
    success(store.register_view(id(VIEW), name("amounts"), query.into()));
    let replace = |operation, generation, sql| {
        ViewLifecycleRequest::Replace(ReplaceViewRequest {
            operation_id: id(operation),
            view_id: id(VIEW),
            sql,
            expected_commit: None,
            expected_generation: DecimalU64::new(generation),
        })
    };
    let qualified = query.replacen("amount", "facts.amount", 1);
    success(store.apply_view_lifecycle(replace(
        "77660000-0000-4000-8000-00000000000d",
        1,
        qualified.clone(),
    )));
    let mut addition = append_paid();
    addition.table_id = labels;
    addition.column.name = name("amount");
    addition.column.data_type = DataType::Int64;
    addition.column.nullable = true;
    addition.default = None;
    success(store.apply_schema_migration(addition));
    success(store.apply_view_lifecycle(replace(
        "77660000-0000-4000-8000-00000000000e",
        2,
        qualified,
    )));
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    let store = EngineStore::open(&data, options).unwrap();
    assert_eq!(store.snapshot(VIEW).unwrap().generation, 3);
}
