mod crash_support;
#[allow(dead_code)]
mod oracle_support;
#[path = "../../../testkit/native_crash_supervisor.rs"]
mod supervisor;

use crash_support::*;
use rowvane_core::{
    DataType, Identifier, Value,
    database::Mutation,
    durable::{
        DecimalU64, DurableReceipt, DurableState, Request, SourceBatch, SourceChange,
        SourceDefinition, SourceEvent, SourceMode, SourceOutcome, StoredColumn, TableDefinition,
    },
    storage::{
        BackupLimits, CheckpointOutcome, ColdSource, CommitOutcome, CommitPoint, EngineStore,
        StoreOptions, restore_backup,
    },
};
use std::{fs, io::Write, path::Path};
use supervisor::{Phase, Supervisor};

const SOURCE: &str = "1484a103-40ac-4c15-af46-fbe0ffef40da";
const KEY: &str = "febd1c1c-22dd-4acf-bbee-be5012aeaaba";
const CONTENT: &str = "f7a1d09d-851c-42b9-830c-ccb72cb152f8";

fn upsert(revision: u64, value: i64) -> SourceEvent {
    SourceEvent {
        revision: Some(DecimalU64::new(revision)),
        change: SourceChange::Upsert {
            row: vec![Value::Int64(Some(1)), Value::Int64(Some(value))],
        },
    }
}

fn batch(partition: u32, offset: u64, event: SourceEvent) -> SourceBatch {
    SourceBatch {
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        partition,
        offset: DecimalU64::new(offset),
        events: vec![event],
    }
}

fn prepare(data: &Path, mode: SourceMode, options: StoreOptions) -> EngineStore {
    let mut store = EngineStore::initialize(data, id(INSTANCE), options).unwrap();
    success(store.create_table(
        id(TABLE),
        TableDefinition {
            name: Identifier::new("facts", false).unwrap(),
            primary_key_column_id: id(KEY),
            columns: vec![
                StoredColumn {
                    column_id: id(KEY),
                    name: Identifier::new("id", false).unwrap(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
                StoredColumn {
                    column_id: id(CONTENT),
                    name: Identifier::new("amount", false).unwrap(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
            ],
        },
    ));
    success(store.register_view(
        id(VIEW),
        Identifier::new("totals", false).unwrap(),
        "SELECT amount, COUNT(*) AS n FROM facts GROUP BY amount".into(),
    ));
    success(store.register_producer(
        id(PRODUCER),
        rowvane_core::durable::RegistrationDefinition {
            label: "Ordinary writer".into(),
        },
    ));
    success(store.register_source(
        id(SOURCE),
        SourceDefinition {
            table_id: id(TABLE),
            partitions: 2,
            mode,
        },
    ));
    store
}

#[test]
fn versioned_source_preserves_offsets_revisions_and_tombstones_through_recovery() {
    let root = Temp::new();
    let data = root.0.join("source");
    let options = StoreOptions::default();
    let mut store = prepare(&data, SourceMode::Versioned, options.clone());
    let source_write = |store: &mut EngineStore, input| match success(store.submit_source(input)) {
        DurableReceipt::Source(receipt) => receipt,
        receipt => panic!("unexpected receipt {receipt:?}"),
    };
    let start = store.published_commit();
    let first = source_write(&mut store, batch(0, 1, upsert(3, 30)));
    assert_eq!(first.commit.get(), start + 1);
    assert_eq!(first.outcomes, vec![SourceOutcome::Applied]);
    let stale = source_write(&mut store, batch(0, 2, upsert(2, 20)));
    assert_eq!(stale.outcomes, vec![SourceOutcome::Stale]);
    let duplicate = source_write(&mut store, batch(0, 3, upsert(3, 30)));
    assert_eq!(duplicate.outcomes, vec![SourceOutcome::Duplicate]);
    assert_eq!(
        source_write(&mut store, batch(0, 3, upsert(3, 30))),
        duplicate
    );
    assert_eq!(store.published_commit(), start + 3);

    let conflict = store.submit_source(batch(0, 4, upsert(3, 31)));
    assert!(
        matches!(conflict, CommitOutcome::Rejected(error) if error.code == "SOURCE_REVISION_CONFLICT")
    );
    let gap = store.submit_source(batch(0, 5, upsert(4, 40)));
    assert!(matches!(gap, CommitOutcome::Rejected(error) if error.code == "SOURCE_OFFSET_GAP"));
    assert_eq!(
        store
            .source_status(&id(SOURCE), 0)
            .unwrap()
            .high_water
            .get(),
        3
    );
    let direct = store.submit(
        &id(PRODUCER),
        1,
        Request {
            expected_commit: None,
            operations: vec![Mutation::Delete {
                table_id: TABLE.into(),
                key: Value::Int64(Some(1)),
            }],
        },
    );
    assert!(matches!(direct, CommitOutcome::Rejected(error) if error.code == "SOURCE_OWNS_TABLE"));

    let deleted = source_write(
        &mut store,
        batch(
            0,
            4,
            SourceEvent {
                revision: Some(DecimalU64::new(4)),
                change: SourceChange::Delete {
                    key: Value::Int64(Some(1)),
                },
            },
        ),
    );
    assert_eq!(deleted.outcomes, vec![SourceOutcome::Applied]);
    let late = source_write(&mut store, batch(1, 1, upsert(1, 10)));
    assert_eq!(late.outcomes, vec![SourceOutcome::Stale]);
    assert!(store.snapshot(VIEW).unwrap().result.rows().is_empty());
    let mut damaged = store.pin_read_state().snapshot_state().unwrap();
    damaged.sources[0].revisions.clear();
    assert!(
        matches!(DurableState::from_snapshot(damaged, options.limits.clone()),
        Err(error) if error.code == "CORRUPT_CHECKPOINT")
    );
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);

    let mut recovered = EngineStore::open(&data, options).unwrap();
    assert_eq!(recovered.published_commit(), start + 5);
    assert!(recovered.snapshot(VIEW).unwrap().result.rows().is_empty());
    assert_eq!(
        source_write(&mut recovered, batch(1, 1, upsert(1, 10))),
        late
    );
    let late = source_write(&mut recovered, batch(0, 5, upsert(3, 30)));
    assert_eq!(late.outcomes, vec![SourceOutcome::Stale]);
    assert!(recovered.snapshot(VIEW).unwrap().result.rows().is_empty());
}

#[test]
fn ordered_batches_stage_the_net_effect_and_invalid_events_leave_the_offset_available() {
    let root = Temp::new();
    let data = root.0.join("source");
    let mut options = StoreOptions::default();
    options.limits.max_batch_ops = 2;
    let mut store = prepare(&data, SourceMode::ArrivalOrder, options.clone());
    let starting_cut = store.published_commit();
    let mut first = batch(0, 1, upsert(1, 20));
    assert!(matches!(store.submit_source(first.clone()),
        CommitOutcome::Rejected(error) if error.code == "SOURCE_REVISION_MODE"));
    first.events[0].revision = None;
    let delete = SourceEvent {
        revision: None,
        change: SourceChange::Delete {
            key: Value::Int64(Some(1)),
        },
    };
    first.events.push(delete);
    let mut oversized = first.clone();
    oversized.events.push(first.events[0].clone());
    assert!(matches!(store.submit_source(oversized),
        CommitOutcome::Rejected(error) if error.code == "SOURCE_BATCH_LIMIT"));
    let mut old_epoch = first.clone();
    old_epoch.epoch = DecimalU64::new(2);
    assert!(matches!(store.submit_source(old_epoch),
        CommitOutcome::Rejected(error) if error.code == "SOURCE_EPOCH_STALE"));
    assert_eq!(store.published_commit(), starting_cut);
    assert_eq!(
        store
            .source_status(&id(SOURCE), 0)
            .unwrap()
            .high_water
            .get(),
        0
    );
    let DurableReceipt::Source(receipt) = success(store.submit_source(first.clone())) else {
        panic!("expected a source receipt")
    };
    assert_eq!(receipt.outcomes, [SourceOutcome::Applied; 2]);
    assert_eq!(receipt.changed_key_count.get(), 0);
    assert!(store.snapshot(VIEW).unwrap().result.rows().is_empty());
    drop(store);
    let mut recovered = EngineStore::open(&data, options).unwrap();
    assert_eq!(
        success(recovered.submit_source(first)),
        DurableReceipt::Source(receipt)
    );
    assert_eq!(recovered.published_commit(), starting_cut + 1);
    assert!(recovered.snapshot(VIEW).unwrap().result.rows().is_empty());
}

#[test]
fn source_at_its_tombstone_limit_rejects_a_new_key_without_advancing() {
    let root = Temp::new();
    let data = root.0.join("source");
    let mut options = StoreOptions::default();
    options.limits.max_batch_ops = 5_000;
    let mut store = prepare(&data, SourceMode::Versioned, options);
    let tombstone = |key, revision| SourceEvent {
        revision: Some(DecimalU64::new(revision)),
        change: SourceChange::Delete {
            key: Value::Int64(Some(key)),
        },
    };
    for partition_offset in 0..20 {
        let mut input = batch(0, partition_offset + 1, tombstone(0, 1));
        let start = (partition_offset * 5_000) as i64;
        input.events = (start..start + 5_000)
            .map(|key| tombstone(key, 1))
            .collect();
        success(store.submit_source(input));
    }
    let cut = store.published_commit();
    let mut over_limit = batch(0, 21, tombstone(0, 2));
    over_limit.events.push(tombstone(100_000, 1));
    assert!(matches!(store.submit_source(over_limit),
        CommitOutcome::Rejected(error) if error.code == "SOURCE_KEY_LIMIT"));
    assert_eq!(store.published_commit(), cut);
    assert_eq!(
        store
            .source_status(&id(SOURCE), 0)
            .unwrap()
            .high_water
            .get(),
        20
    );
    let DurableReceipt::Source(updated) =
        success(store.submit_source(batch(0, 21, tombstone(0, 2))))
    else {
        panic!("expected a source receipt")
    };
    assert_eq!(updated.outcomes, [SourceOutcome::Applied]);
    assert_eq!(updated.changed_key_count.get(), 0);
    assert!(store.snapshot(VIEW).unwrap().result.rows().is_empty());
}

#[test]
fn source_crash_child() {
    let Some(root) = std::env::var_os("ROWVANE_CRASH_CHILD_ROOT") else {
        return;
    };
    let root = std::path::PathBuf::from(root).canonicalize().unwrap();
    let owned = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../.tools/native-crash-tests")
        .canonicalize()
        .unwrap();
    assert!(root.starts_with(owned));
    assert_eq!(
        fs::read(root.parent().unwrap().join("OWNED_TEST_DIRECTORY")).unwrap(),
        b"rowvane disposable native crash test"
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
    let mut store = EngineStore::open(root, StoreOptions::default()).unwrap();
    store.set_observer(move |point, state| {
        let current = match point {
            CommitPoint::Prepared => Phase::Prepared,
            CommitPoint::BeforeAppend => Phase::BeforeAppend,
            CommitPoint::Written => Phase::Written,
            CommitPoint::Synchronized => Phase::Synchronized,
            CommitPoint::Published => Phase::Published,
        };
        if current == phase {
            pause(state.commit());
        }
    });
    let receipt = success(store.submit_source(batch(0, 1, upsert(3, 30))));
    assert_eq!(phase, Phase::Response);
    pause(receipt.commit());
}

#[test]
fn owned_process_kills_recover_source_offset_and_effect_together() {
    use std::os::unix::process::ExitStatusExt;

    let executable = std::env::current_exe().unwrap();
    for phase in Phase::ALL {
        let root = Temp::new();
        fs::write(
            root.0.join("OWNED_TEST_DIRECTORY"),
            b"rowvane disposable native crash test",
        )
        .unwrap();
        let data = root.0.join("db");
        let store = prepare(&data, SourceMode::Versioned, StoreOptions::default());
        let before = store.published_commit();
        drop(store);
        let observed = before + u64::from(matches!(phase, Phase::Published | Phase::Response));
        let mut child = Supervisor::launch_controlled(
            &executable,
            &data,
            "source_crash_child",
            phase.name(),
            observed,
            &root.0.join("child-stderr.log"),
        );
        assert_eq!(child.kill_and_wait().signal(), Some(9));
        let mut store = EngineStore::open(&data, StoreOptions::default()).unwrap();
        let offset = store
            .source_status(&id(SOURCE), 0)
            .unwrap()
            .high_water
            .get();
        match phase {
            Phase::Prepared | Phase::BeforeAppend => assert_eq!(offset, 0),
            Phase::Written => assert!(offset <= 1),
            _ => assert_eq!(offset, 1),
        }
        assert_eq!(store.published_commit(), before + offset);
        assert_eq!(
            store.snapshot(VIEW).unwrap().result.rows().len(),
            offset as usize
        );
        let input = batch(0, 1, upsert(3, 30));
        let receipt = success(store.submit_source(input.clone()));
        assert_eq!(receipt.commit(), before + 1);
        assert_eq!(success(store.submit_source(input)), receipt);
        assert_eq!(store.snapshot(VIEW).unwrap().result.rows().len(), 1);
    }
}

#[test]
fn a_cold_package_preserves_source_state_and_an_old_reader_refuses_new_formats() {
    let temp = Temp::new();
    let data = temp.0.join("source");
    let options = StoreOptions::default();
    let mut store = prepare(&data, SourceMode::Versioned, options.clone());
    let input = batch(0, 1, upsert(3, 30));
    let receipt = success(store.submit_source(input.clone()));
    let cut = store.published_commit();
    drop(store);

    let predecessor = std::env::var_os("ROWVANE_SOURCE_PREDECESSOR");
    let check_predecessor = |expected: &str| {
        fn files(path: &Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
            let mut result = Vec::new();
            for entry in fs::read_dir(path).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    result.extend(files(&entry.path()));
                } else {
                    result.push((entry.path(), fs::read(entry.path()).unwrap()));
                }
            }
            result.sort_by(|left, right| left.0.cmp(&right.0));
            result
        }
        if let Some(binary) = &predecessor {
            let before = files(&data);
            let output = std::process::Command::new(binary)
                .args(["status", "--data-dir"])
                .arg(&data)
                .output()
                .unwrap();
            assert!(!output.status.success());
            let error = String::from_utf8(output.stderr).unwrap();
            assert!(error.contains(expected), "{error}");
            assert_eq!(files(&data), before);
        }
    };
    check_predecessor("UNSUPPORTED_PAYLOAD_VERSION");
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    let position = store.source_status(&id(SOURCE), 0).unwrap();
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);
    check_predecessor("UNSUPPORTED_CHECKPOINT_FORMAT");

    let package = temp.0.join("package");
    let backup = ColdSource::open(&data, options.limits.clone())
        .unwrap()
        .backup_to(&package, BackupLimits::default())
        .unwrap();
    assert_eq!(backup.commit, cut);
    let restored = temp.0.join("restored");
    restore_backup(
        &package,
        &restored,
        options.clone(),
        BackupLimits::default(),
    )
    .unwrap();
    let mut restored = EngineStore::open(&restored, options).unwrap();
    assert_eq!(restored.source_status(&id(SOURCE), 0).unwrap(), position);
    assert_eq!(restored.snapshot(VIEW).unwrap().result.rows().len(), 1);
    assert!(
        matches!(restored.submit_source(input), CommitOutcome::Rejected(error)
        if error.code == "RESTORE_RECONCILIATION_REQUIRED")
    );
    assert_eq!(receipt.commit(), cut);
}
