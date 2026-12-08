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
        DecimalU64, DurableReceipt, DurableState, Request, RollingClock, SourceBatch, SourceChange,
        SourceControl, SourceControlAction, SourceDefinition, SourceEvent, SourceMode,
        SourceOutcome, StoredColumn, TableDefinition,
    },
    limits::Limits,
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

fn rolling_clock(sequence: u64, time: i64) -> RollingClock {
    RollingClock {
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        sequence: DecimalU64::new(sequence),
        time: Value::TimestampUtc(Some(time)),
    }
}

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
        schema_version: None,
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        partition,
        offset: DecimalU64::new(offset),
        events: vec![event],
    }
}

fn control(partition: u32, sequence: u64, offset: u64, watermark: Option<i64>) -> SourceControl {
    SourceControl {
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        partition,
        sequence: DecimalU64::new(sequence),
        expected_offset: DecimalU64::new(offset),
        action: match watermark {
            Some(micros) => SourceControlAction::AdvanceWatermark {
                watermark: Value::TimestampUtc(Some(micros)),
            },
            None => SourceControlAction::EndPartition,
        },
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
            retention: Default::default(),
        },
    ));
    store
}

#[test]
fn partition_controls_preserve_the_watermark_and_receipts_through_checkpoint() {
    let root = Temp::new();
    let data = root.0.join("source-time");
    let options = StoreOptions::default();
    drop(prepare(&data, SourceMode::Versioned, options.clone()));
    check_source_predecessor(&data, "ROWVANE_WATERMARK_PREDECESSOR", None);
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    let source = id(SOURCE);
    let reject = |store: &mut EngineStore, request, expected| {
        let cut = store.published_commit();
        let outcome = store.apply_source_control(request);
        assert!(
            matches!(outcome, CommitOutcome::Rejected(ref error) if error.code == expected),
            "{outcome:?}"
        );
        assert_eq!(store.published_commit(), cut);
    };

    let first = control(0, 1, 0, Some(30));
    let first_receipt = success(store.apply_source_control(first.clone()));
    assert_eq!(store.source_clock(&source).unwrap().watermark, None);
    let data_request = batch(1, 1, upsert(1, 18));
    let data_receipt = success(store.submit_source(data_request.clone()));
    reject(
        &mut store,
        control(1, 1, 0, Some(10)),
        "SOURCE_OFFSET_CONFLICT",
    );
    success(store.apply_source_control(control(1, 1, 1, Some(10))));
    assert_eq!(store.source_clock(&source).unwrap().watermark, Some(10));
    reject(
        &mut store,
        control(1, 2, 1, Some(9)),
        "WATERMARK_REGRESSION",
    );
    reject(&mut store, control(0, 3, 0, Some(50)), "SOURCE_CONTROL_GAP");
    let end = control(1, 2, 1, None);
    let end_receipt = success(store.apply_source_control(end.clone()));
    assert_eq!(store.source_clock(&source).unwrap().watermark, Some(30));
    assert!(!store.source_clock(&source).unwrap().complete);
    assert_eq!(success(store.submit_source(data_request)), data_receipt);
    assert!(matches!(store.submit_source(batch(1, 2, upsert(2, 19))),
        CommitOutcome::Rejected(error) if error.code == "SOURCE_PARTITION_ENDED"));
    let final_control = control(0, 2, 0, None);
    let final_receipt = success(store.apply_source_control(final_control.clone()));
    let clock = store.source_clock(&source).unwrap();
    assert_eq!(clock.watermark, Some(30));
    assert!(clock.complete);
    reject(&mut store, first, "SOURCE_CONTROL_EXPIRED");
    assert!(first_receipt.commit() < final_receipt.commit());
    let result = store.snapshot(VIEW).unwrap();
    drop(store);
    check_source_predecessor(
        &data,
        "ROWVANE_WATERMARK_PREDECESSOR",
        Some("UNSUPPORTED_PAYLOAD_VERSION"),
    );

    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    assert_eq!(store.source_clock(&source).unwrap(), clock);
    assert_eq!(success(store.apply_source_control(end)), end_receipt);
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    check_source_predecessor(
        &data,
        "ROWVANE_WATERMARK_PREDECESSOR",
        Some("UNSUPPORTED_CHECKPOINT_FORMAT"),
    );
    let mut store = EngineStore::open(&data, options).unwrap();
    assert_eq!(store.source_clock(&source).unwrap(), clock);
    assert_eq!(
        success(store.apply_source_control(final_control)),
        final_receipt
    );
    assert_eq!(store.snapshot(VIEW).unwrap(), result);
    drop(store);
    let package = root.0.join("package");
    let limits = Limits::default();
    ColdSource::open(&data, limits)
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
    let restored = EngineStore::open(&restored, StoreOptions::default()).unwrap();
    assert_eq!(restored.source_clock(&source).unwrap(), clock);
    assert_eq!(restored.snapshot(VIEW).unwrap(), result);
}

#[test]
fn checkpoint_accounts_for_pruned_data_on_both_sides_of_a_source_control() {
    let root = Temp::new();
    let data = root.0.join("sparse-control");
    let options = StoreOptions::default();
    let mut store = prepare(&data, SourceMode::Versioned, options.clone());
    success(store.submit_source(batch(0, 1, upsert(1, 1))));
    success(store.apply_source_control(control(0, 1, 1, Some(10))));
    success(store.submit_source(batch(0, 2, upsert(2, 2))));
    success(store.submit_source(batch(0, 3, upsert(3, 3))));
    let advance = control(0, 2, 3, Some(20));
    let receipt = success(store.apply_source_control(advance.clone()));
    success(store.submit_source(batch(0, 4, upsert(4, 4))));
    success(store.apply_source_control(control(1, 1, 0, None)));
    success(store.submit_source(batch(0, 5, upsert(5, 5))));
    let source = id(SOURCE);
    let status = store.source_status(&source, 0).unwrap();
    assert_eq!(
        success(store.apply_source_control(advance.clone())),
        receipt
    );
    assert!(matches!(store.apply_source_control(control(0, 2, 3, None)),
        CommitOutcome::Rejected(error) if error.code == "SOURCE_CONTROL_CONFLICT"));
    assert_eq!(status.clock.watermark, Some(20));
    assert!(!status.clock.complete);
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    let mut store = EngineStore::open(&data, options).unwrap();
    assert_eq!(store.source_status(&source, 0).unwrap(), status);
    assert!(store.source_status(&source, 1).unwrap().partition_ended);
    assert_eq!(success(store.apply_source_control(advance)), receipt);
    let mut snapshot = store.pin_read_state().snapshot_state().unwrap();
    let control = &mut snapshot.sources[0].controls[0];
    control.request.action = SourceControlAction::EndPartition;
    control.request_sha256 = control.request.fingerprint().unwrap();
    assert_eq!(
        DurableState::from_snapshot(snapshot, Limits::default())
            .unwrap_err()
            .code,
        "CORRUPT_CHECKPOINT"
    );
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
    let pinned = store.pin_read_state();
    let pinned_snapshot = pinned.snapshot_state().unwrap();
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
            schema_versions: Default::default(),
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
    assert_eq!(pinned.snapshot_state().unwrap(), pinned_snapshot);
}

#[test]
fn checkpoint_reopens_with_existing_source_memory_caps() {
    let root = Temp::new();
    let data = root.0.join("bounded-source");
    let options = StoreOptions::default();
    let mut store = prepare(&data, SourceMode::Versioned, options.clone());
    success(store.submit_source(batch(0, 1, upsert(1, 10))));
    for chunk in 0..4 {
        let mut tombstones = batch(0, chunk + 2, upsert(1, 10));
        let first_key = 2 + (chunk as i64) * 1_000;
        tombstones.events = (first_key..first_key + 1_000)
            .map(|key| SourceEvent {
                revision: Some(DecimalU64::new(1)),
                change: SourceChange::Delete {
                    key: Value::Int64(Some(key)),
                },
            })
            .collect();
        success(store.submit_source(tombstones));
    }
    let last = batch(0, 6, upsert(2, 20));
    let receipt = success(store.submit_source(last.clone()));
    let status = store.source_status(&id(SOURCE), 0).unwrap();
    let result = store.snapshot(VIEW).unwrap();
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);

    // The historical charge alone is 4,001 markers * 192 bytes. Its paged
    // allocation upper bound is larger, while the configured logical cap holds.
    for state_cap in [true, false] {
        let limited = |cap| {
            let mut bounded = options.clone();
            if state_cap {
                bounded.limits.max_state_bytes = cap;
            } else {
                bounded.limits.max_staged_bytes = cap;
            }
            bounded
        };
        let mut reopened = EngineStore::open(&data, limited(1_048_576)).unwrap();
        assert_eq!(reopened.snapshot(VIEW).unwrap(), result);
        assert_eq!(reopened.source_status(&id(SOURCE), 0).unwrap(), status);
        assert_eq!(success(reopened.submit_source(last.clone())), receipt);
        drop(reopened);
        assert!(matches!(EngineStore::open(&data, limited(700_000)),
            Err(error) if error.code == "RECOVERY_RESOURCE_INCOMPATIBLE"));
    }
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
    let control_case = root.parent().unwrap().join("source-control-test").is_file();
    let rolling_case = root.parent().unwrap().join("rolling-clock-test").is_file();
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
    let receipt = if rolling_case {
        success(store.apply_rolling_clock(rolling_clock(2, 11)))
    } else if control_case {
        success(store.apply_source_control(control(1, 1, 0, Some(10))))
    } else {
        success(store.submit_source(batch(0, 1, upsert(3, 30))))
    };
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
fn owned_process_kills_recover_the_control_receipt_and_window_expiration_together() {
    use std::os::unix::process::ExitStatusExt;

    let executable = std::env::current_exe().unwrap();
    let source = id(SOURCE);
    for phase in Phase::ALL {
        let root = Temp::new();
        fs::write(
            root.0.join("OWNED_TEST_DIRECTORY"),
            b"rowvane disposable native crash test",
        )
        .unwrap();
        fs::write(root.0.join("source-control-test"), b"").unwrap();
        let data = root.0.join("db");
        let mut store =
            EngineStore::initialize(&data, id(INSTANCE), StoreOptions::default()).unwrap();
        let mut table = definition();
        table.columns[1].name = Identifier::new("occurred", false).unwrap();
        table.columns[1].data_type = DataType::TimestampUtc;
        table.columns[1].nullable = false;
        success(store.create_table(id(TABLE), table));
        success(store.register_source(
            id(SOURCE),
            SourceDefinition {
                table_id: id(TABLE),
                partitions: 2,
                mode: SourceMode::Versioned,
                retention: Default::default(),
            },
        ));
        success(store.register_view(id(VIEW), Identifier::new("buckets", false).unwrap(),
            "SELECT TUMBLE_START(occurred, 10, 0, 0, 0) AS bucket, COUNT(*) AS total FROM facts GROUP BY TUMBLE_START(occurred, 10, 0, 0, 0)".into()));
        success(store.submit_source(batch(
            0,
            1,
            SourceEvent {
                revision: Some(DecimalU64::new(1)),
                change: SourceChange::Upsert {
                    row: vec![Value::Int64(Some(1)), Value::TimestampUtc(Some(0))],
                },
            },
        )));
        let before = success(store.apply_source_control(control(0, 1, 1, Some(20)))).commit();
        assert_eq!(store.snapshot(VIEW).unwrap().result.rows().len(), 1);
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
        let status = store.source_status(&source, 1).unwrap();
        let sequence = status.control_sequence.get();
        match phase {
            Phase::Prepared | Phase::BeforeAppend => assert_eq!(sequence, 0),
            Phase::Written => assert!(sequence <= 1),
            _ => assert_eq!(sequence, 1),
        }
        assert_eq!(store.published_commit(), before + sequence);
        assert_eq!(status.clock.watermark, (sequence == 1).then_some(10));
        assert_eq!(
            store.snapshot(VIEW).unwrap().result.rows().len(),
            (1 - sequence) as usize
        );
        let input = control(1, 1, 0, Some(10));
        let receipt = success(store.apply_source_control(input.clone()));
        assert_eq!(receipt.commit(), before + 1);
        assert_eq!(success(store.apply_source_control(input)), receipt);
        assert_eq!(store.source_clock(&source).unwrap().watermark, Some(10));
        assert!(store.snapshot(VIEW).unwrap().result.rows().is_empty());
        assert_eq!(store.base_snapshot().unwrap()[0].rows.len(), 1);
    }
}

fn check_source_predecessor(data: &Path, variable: &str, expected: Option<&str>) {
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
    if let Some(binary) = std::env::var_os(variable) {
        let before = files(data);
        let output = std::process::Command::new(binary)
            .args(["status", "--data-dir"])
            .arg(data)
            .output()
            .unwrap();
        let error = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.success(), expected.is_none(), "{error}");
        if let Some(expected) = expected {
            assert!(error.contains(expected), "{error}");
        }
        assert_eq!(files(data), before);
    }
}

#[test]
fn owned_process_kills_recover_the_rolling_clock_and_crossing_rows_together() {
    use std::os::unix::process::ExitStatusExt;

    let executable = std::env::current_exe().unwrap();
    let source = id(SOURCE);
    let view = Identifier::new("rolling", false).unwrap();
    for phase in Phase::ALL {
        let root = Temp::new();
        fs::write(
            root.0.join("OWNED_TEST_DIRECTORY"),
            b"rowvane disposable native crash test",
        )
        .unwrap();
        fs::write(root.0.join("rolling-clock-test"), b"").unwrap();
        let data = root.0.join("db");
        let options = StoreOptions::default();
        let mut store = EngineStore::initialize(&data, id(INSTANCE), options.clone()).unwrap();
        let mut table = definition();
        table.columns[1].name = Identifier::new("occurred", false).unwrap();
        table.columns[1].data_type = DataType::TimestampUtc;
        table.columns[1].nullable = false;
        success(store.create_table(id(TABLE), table));
        success(store.register_source(
            source.clone(),
            SourceDefinition {
                table_id: id(TABLE),
                partitions: 1,
                mode: SourceMode::ArrivalOrder,
                retention: Default::default(),
            },
        ));
        success(store.apply_rolling_clock(rolling_clock(1, 10)));
        if phase == Phase::Prepared {
            drop(store);
            check_source_predecessor(
                &data,
                "ROWVANE_ROLLING_PREDECESSOR",
                Some("UNSUPPORTED_PAYLOAD_VERSION"),
            );
            store = EngineStore::open(&data, options.clone()).unwrap();
        }
        success(store.register_view(
            id(VIEW),
            view.clone(),
            "SELECT id FROM facts WHERE ROLLING_LAST(occurred, 10, 2)".into(),
        ));
        let event = |key, instant| SourceEvent {
            revision: None,
            change: SourceChange::Upsert {
                row: vec![Value::Int64(Some(key)), Value::TimestampUtc(Some(instant))],
            },
        };
        success(store.submit_source(batch(0, 1, event(1, 1))));
        let before = success(store.submit_source(batch(0, 2, event(2, 11)))).commit();
        let snapshot = |store: &EngineStore, key| {
            assert_eq!(
                store.snapshot(VIEW).unwrap().result.rows(),
                &std::collections::BTreeMap::from([(vec![Value::Int64(Some(key))], 1)])
            );
            assert_eq!(store.base_snapshot().unwrap()[0].rows.len(), 2);
        };
        snapshot(&store, 1);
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
        let mut store = EngineStore::open(&data, options.clone()).unwrap();
        let status = store
            .source_status(&source, 0)
            .unwrap()
            .rolling_clock
            .unwrap();
        let sequence = status.sequence.get();
        match phase {
            Phase::Prepared | Phase::BeforeAppend => assert_eq!(sequence, 1),
            Phase::Written => assert!((1..=2).contains(&sequence)),
            _ => assert_eq!(sequence, 2),
        }
        assert_eq!(store.published_commit(), before + sequence - 1);
        assert_eq!(status.time, Value::TimestampUtc(Some(9 + sequence as i64)));
        snapshot(&store, sequence as i64);
        let request = rolling_clock(2, 11);
        let receipt = success(store.apply_rolling_clock(request.clone()));
        assert_eq!(receipt.commit(), before + 1);
        assert_eq!(success(store.apply_rolling_clock(request)), receipt);
        snapshot(&store, 2);

        if phase == Phase::Response {
            let checkpoint = store.checkpoint();
            assert!(
                matches!(checkpoint, CheckpointOutcome::Completed(_)),
                "{checkpoint:?}"
            );
            drop(store);
            check_source_predecessor(
                &data,
                "ROWVANE_ROLLING_PREDECESSOR",
                Some("UNSUPPORTED_CHECKPOINT_FORMAT"),
            );
            let package = root.0.join("rolling-package");
            ColdSource::open(&data, Limits::default())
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
            snapshot(&store, 2);
            assert_eq!(
                store
                    .source_status(&source, 0)
                    .unwrap()
                    .rolling_clock
                    .unwrap()
                    .latest_receipt
                    .commit
                    .get(),
                receipt.commit()
            );
        }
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

    check_source_predecessor(
        &data,
        "ROWVANE_SOURCE_PREDECESSOR",
        Some("UNSUPPORTED_PAYLOAD_VERSION"),
    );
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    let position = store.source_status(&id(SOURCE), 0).unwrap();
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    drop(store);
    check_source_predecessor(
        &data,
        "ROWVANE_SOURCE_PREDECESSOR",
        Some("UNSUPPORTED_CHECKPOINT_FORMAT"),
    );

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
