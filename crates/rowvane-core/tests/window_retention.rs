mod crash_support;
#[allow(dead_code)]
mod oracle_support;

use crash_support::{INSTANCE, TABLE, Temp, VIEW, definition, id, success};
use rowvane_core::{
    DataType, Identifier, Value,
    durable::{
        BuildViewRequest, DecimalU64, DurableReceipt, DurableState, ReplaceViewRequest,
        SourceBatch, SourceChange, SourceControl, SourceControlAction, SourceDefinition,
        SourceEvent, SourceMode, SourceOutcome, SourceRetention, ViewLifecycleRequest,
    },
    limits::Limits,
    storage::{
        BackupLimits, CheckpointOutcome, ColdSource, CommitOutcome, EngineStore, StoreOptions,
        restore_backup,
    },
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
};

const SOURCE: &str = "77220000-0000-4000-8000-000000000001";
const LONG: &str = "77220000-0000-4000-8000-000000000002";
const SHORTER: &str = "77220000-0000-4000-8000-000000000003";

fn window(retention: u64) -> String {
    let start = format!("TUMBLE_START(occurred, 10, 3, 2, {retention})");
    format!("SELECT {start} AS bucket, COUNT(*) AS n FROM facts GROUP BY {start}")
}

fn report(sequence: u64, time: i64) -> SourceControl {
    SourceControl {
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        partition: 0,
        sequence: DecimalU64::new(sequence),
        expected_offset: DecimalU64::new(1),
        action: SourceControlAction::AdvanceWatermark {
            watermark: Value::TimestampUtc(Some(time)),
        },
    }
}

fn upsert(key: i64, revision: u64, time: i64) -> SourceEvent {
    SourceEvent {
        revision: Some(DecimalU64::new(revision)),
        change: SourceChange::Upsert {
            row: vec![Value::Int64(Some(key)), Value::TimestampUtc(Some(time))],
        },
    }
}

fn batch(offset: u64, events: Vec<SourceEvent>) -> SourceBatch {
    SourceBatch {
        schema_version: None,
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        partition: 0,
        offset: DecimalU64::new(offset),
        events,
    }
}

#[test]
fn large_narrow_cohort_retires_after_a_checkpoint_with_the_default_budget() {
    let root = Temp::new();
    let data = root.0.join("large-retirement");
    let options = StoreOptions::default();
    let mut store = EngineStore::initialize(&data, id(INSTANCE), options.clone()).unwrap();
    let mut table = definition();
    table.columns[1].name = Identifier::new("occurred", false).unwrap();
    table.columns[1].data_type = DataType::TimestampUtc;
    table.columns[1].nullable = false;
    success(store.create_table(id(TABLE), table));
    success(store.register_source(
        id(SOURCE),
        SourceDefinition {
            table_id: id(TABLE),
            partitions: 1,
            mode: SourceMode::Versioned,
            retention: SourceRetention::WindowOnly,
        },
    ));
    success(store.register_view(
        id(VIEW),
        Identifier::new("buckets", false).unwrap(),
        window(20),
    ));
    for offset in 1..=32 {
        let events = (0..1_000)
            .map(|key| upsert(key * 32 + offset as i64 - 1, 1, 0))
            .collect();
        success(store.submit_source(batch(offset, events)));
    }
    assert_eq!(store.database().table_rows(TABLE).unwrap().len(), 32_000);
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    let retirement = SourceControl {
        expected_offset: DecimalU64::new(32),
        ..report(1, 23)
    };
    let receipt = success(store.apply_source_control(retirement.clone()));
    assert!(store.database().table_rows(TABLE).unwrap().is_empty());
    drop(store);

    let mut store = EngineStore::open(&data, options).unwrap();
    assert_eq!(store.recovery_report().replayed_frames, 1);
    assert!(store.database().table_rows(TABLE).unwrap().is_empty());
    assert_eq!(
        store
            .source_status(&id(SOURCE), 0)
            .unwrap()
            .retired_keys
            .get(),
        32_000
    );
    assert_eq!(success(store.apply_source_control(retirement)), receipt);
}

#[test]
fn window_only_sources_retire_data_after_all_views_and_fence_revisions() {
    let root = Temp::new();
    let data = root.0.join("retained");
    let options = StoreOptions::default();
    let mut store = EngineStore::initialize(&data, id(INSTANCE), options.clone()).unwrap();
    let mut table = definition();
    table.columns[1].name = Identifier::new("occurred", false).unwrap();
    table.columns[1].data_type = DataType::TimestampUtc;
    table.columns[1].nullable = false;
    success(store.create_table(id(TABLE), table));
    let definition = |mode| {
        serde_json::from_value::<SourceDefinition>(serde_json::json!({
            "table_id": TABLE, "partitions": 2, "mode":mode, "retention":"window_only",
        }))
        .unwrap()
    };
    assert!(
        matches!(store.register_source(id(SOURCE), definition("arrival_order")),
        CommitOutcome::Rejected(error) if error.code == "SOURCE_RETENTION_MODE")
    );
    success(store.register_source(id(SOURCE), definition("versioned")));
    drop(store);
    predecessor_refuses(&data);
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    let name = |value| Identifier::new(value, false).unwrap();
    assert!(
        matches!(store.register_view(id(VIEW), name("ordinary"), "SELECT id FROM facts".into()),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_ONLY_SOURCE")
    );
    success(store.register_view(id(VIEW), name("short"), window(20)));
    success(store.register_view(id(LONG), name("long"), window(40)));
    let first = batch(1, vec![upsert(1, 2, 0), upsert(2, 1, 25), upsert(3, 1, 0)]);
    let first_receipt = success(store.submit_source(first.clone()));
    success(store.apply_source_control(report(1, 23)));
    assert_eq!(store.source_clock(&id(SOURCE)).unwrap().watermark, None);
    let waiting = invalid_retirement_checkpoint(&store, false);
    success(store.apply_source_control(SourceControl {
        partition: 1,
        expected_offset: DecimalU64::new(0),
        ..report(1, i64::MAX)
    }));
    let live = invalid_retirement_checkpoint(&store, true);
    assert_eq!(
        (waiting.as_deref(), live.as_deref()),
        (Some("CORRUPT_CHECKPOINT"), Some("CORRUPT_CHECKPOINT"))
    );
    assert_eq!(store.snapshot(VIEW).unwrap().result.rows().len(), 1);
    assert_eq!(store.snapshot(LONG).unwrap().result.rows().len(), 2);
    assert_eq!(store.base_snapshot().unwrap()[0].rows.len(), 3);
    let retire = report(2, 43);
    let before_short = store.snapshot(VIEW).unwrap();
    let before_long = store.snapshot(LONG).unwrap();
    let before_rows = store.base_snapshot().unwrap();
    drop(store);
    let mut limited = options.clone();
    limited.limits.max_delta_rows = 1;
    let mut store = EngineStore::open(&data, limited).unwrap();
    assert!(matches!(store.apply_source_control(retire.clone()),
        CommitOutcome::Rejected(error) if error.code == "DELTA_LIMIT"
            && error.message == "source retirement exceeds the staged row limit"));
    assert_eq!(store.published_commit(), before_long.commit);
    let status = store.source_status(&id(SOURCE), 0).unwrap();
    assert_eq!(status.control_sequence.get(), 1);
    assert_eq!(status.clock.watermark, Some(23));
    assert_eq!(status.retired_keys.get(), 0);
    assert_eq!(store.snapshot(VIEW).unwrap(), before_short);
    assert_eq!(store.snapshot(LONG).unwrap(), before_long);
    assert_eq!(store.base_snapshot().unwrap(), before_rows);
    drop(store);
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    let retirement = success(store.apply_source_control(retire.clone()));
    assert_eq!(
        store
            .source_status(&id(SOURCE), 0)
            .unwrap()
            .retired_keys
            .get(),
        2
    );
    assert_eq!(
        store.base_snapshot().unwrap()[0].rows,
        [vec![Value::Int64(Some(2)), Value::TimestampUtc(Some(25))]]
    );
    assert_eq!(success(store.submit_source(first)), first_receipt);
    assert!(
        matches!(store.submit_source(batch(2, vec![upsert(1, 3, 50)])),
        CommitOutcome::Rejected(error) if error.code == "SOURCE_RETIRED_KEY")
    );
    assert!(
        matches!(store.submit_source(batch(2, vec![upsert(1, 2, 1)])),
        CommitOutcome::Rejected(error) if error.code == "SOURCE_REVISION_CONFLICT")
    );
    assert_eq!(
        store
            .source_status(&id(SOURCE), 0)
            .unwrap()
            .high_water
            .get(),
        1
    );
    let attach = |retention| {
        ViewLifecycleRequest::Build(BuildViewRequest {
            operation_id: id("77220000-0000-4000-8000-000000000004"),
            view_id: id(SHORTER),
            name: name("extra"),
            sql: window(retention),
            expected_commit: None,
        })
    };
    assert!(matches!(store.apply_view_lifecycle(attach(45)),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_RETENTION_INCOMPATIBLE"));
    success(store.apply_view_lifecycle(attach(30)));
    assert_eq!(store.snapshot(SHORTER).unwrap().result.rows().len(), 1);
    let replace = |sql| {
        ViewLifecycleRequest::Replace(ReplaceViewRequest {
            operation_id: id("77220000-0000-4000-8000-000000000008"),
            view_id: id(SHORTER),
            sql,
            expected_commit: None,
            expected_generation: DecimalU64::new(1),
        })
    };
    assert!(
        matches!(store.apply_view_lifecycle(replace(window(30).replace(", 3,", ", 4,"))),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_RETENTION_INCOMPATIBLE")
    );
    success(store.apply_view_lifecycle(replace(window(29))));
    assert_eq!(store.snapshot(SHORTER).unwrap().generation, 2);
    let expected = store.base_snapshot().unwrap();
    drop(store);
    predecessor_refuses(&data);
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    assert_eq!(success(store.apply_source_control(retire)), retirement);
    assert_eq!(store.base_snapshot().unwrap(), expected);
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    predecessor_refuses(&data);
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    assert_eq!(store.base_snapshot().unwrap(), expected);
    assert_eq!(
        store
            .source_status(&id(SOURCE), 0)
            .unwrap()
            .retired_keys
            .get(),
        2
    );
    assert!(
        matches!(store.submit_source(batch(2, vec![upsert(1, 3, 50)])),
        CommitOutcome::Rejected(error) if error.code == "SOURCE_RETIRED_KEY")
    );
    let mut wider = attach(45);
    let ViewLifecycleRequest::Build(request) = &mut wider else {
        unreachable!();
    };
    request.view_id = id("77220000-0000-4000-8000-000000000005");
    request.operation_id = id("77220000-0000-4000-8000-000000000006");
    request.name = name("wider");
    assert!(matches!(store.apply_view_lifecycle(wider),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_RETENTION_INCOMPATIBLE"));
    let duplicate = batch(2, vec![upsert(1, 2, 0), upsert(1, 1, 0)]);
    let duplicate_receipt = success(store.submit_source(duplicate.clone()));
    let DurableReceipt::Source(receipt) = &duplicate_receipt else {
        panic!("source batch receipt expected");
    };
    assert_eq!(
        receipt.outcomes,
        [SourceOutcome::Duplicate, SourceOutcome::Stale]
    );
    assert_eq!(receipt.changed_key_count.get(), 0);
    success(store.apply_source_control(SourceControl {
        expected_offset: DecimalU64::new(2),
        ..report(3, 43)
    }));
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    assert_eq!(success(store.submit_source(duplicate)), duplicate_receipt);
    drop(store);
    let package = root.0.join("retention-package");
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
    assert_eq!(store.base_snapshot().unwrap(), expected);
    let status = store.source_status(&id(SOURCE), 0).unwrap();
    assert_eq!(status.latest_receipt.as_ref(), Some(receipt));
    assert_eq!(status.retired_keys.get(), 2);
}

fn invalid_retirement_checkpoint(store: &EngineStore, include_summary: bool) -> Option<String> {
    let mut snapshot =
        serde_json::to_value(store.pin_read_state().snapshot_state().unwrap()).unwrap();
    let rows = snapshot["tables"][0]["rows"].as_array_mut().unwrap();
    let index = rows.iter().position(|row| row[0]["value"] == "2").unwrap();
    let before = rows.remove(index);
    let time: i64 = before[1]["value"].as_str().unwrap().parse().unwrap();
    let commit = snapshot["sources"][0]["controls"][0]["receipt"]["commit"].clone();
    let marker = &mut snapshot["sources"][0]["revisions"][1];
    marker["deleted"] = serde_json::json!(true);
    marker["retirement"] = serde_json::json!({
        "commit":commit, "partition":0, "sequence":"1",
        "instants":[{"column":1, "timestamp":time}]
    });
    if include_summary {
        let mut digest = Sha256::new();
        digest.update(b"rowvane-retired-upserts-v1\0");
        digest.update([0]);
        digest.update(2i64.to_le_bytes());
        digest.update(1u64.to_le_bytes());
        digest.update(marker["sha256"].as_str().unwrap().as_bytes());
        digest.update(1u64.to_le_bytes());
        digest.update(1u64.to_le_bytes());
        digest.update(time.to_le_bytes());
        snapshot["sources"][0]["controls"][0]["retirement"] = serde_json::json!({
            "count":"1", "sha256":format!("{:x}", digest.finalize()),
        });
    }
    let snapshot = serde_json::from_value(snapshot).unwrap();
    DurableState::from_snapshot(snapshot, Limits::default())
        .err()
        .map(|error| error.code)
}

fn predecessor_refuses(data: &Path) {
    fn tree(path: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
        let mut files = std::collections::BTreeMap::new();
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                files.extend(tree(&entry.path()));
            } else {
                files.insert(entry.path(), fs::read(entry.path()).unwrap());
            }
        }
        files
    }
    if let Some(binary) = std::env::var_os("ROWVANE_RETENTION_PREDECESSOR") {
        let before = tree(data);
        let output = std::process::Command::new(binary)
            .args(["status", "--data-dir"])
            .arg(data)
            .output()
            .unwrap();
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(
            !output.status.success() && error.contains("UNSUPPORTED_PAYLOAD_VERSION"),
            "{error}"
        );
        assert_eq!(tree(data), before);
    }
}

#[test]
fn retention_proof_cannot_name_a_catalog_commit() {
    let root = Temp::new();
    let store_path = root.0.join("wrong-commit");
    let mut store =
        EngineStore::initialize(&store_path, id(INSTANCE), StoreOptions::default()).unwrap();
    let mut table = definition();
    table.columns[1].name = Identifier::new("occurred", false).unwrap();
    table.columns[1].data_type = DataType::TimestampUtc;
    table.columns[1].nullable = false;
    success(store.create_table(id(TABLE), table));
    let registration = serde_json::from_value(serde_json::json!({
        "table_id":TABLE, "partitions":1, "mode":"versioned", "retention":"window_only",
    }))
    .unwrap();
    success(store.register_source(id(SOURCE), registration));
    success(store.submit_source(batch(1, vec![upsert(1, 1, 0)])));
    success(store.apply_source_control(report(1, 23)));
    success(
        store.apply_view_lifecycle(ViewLifecycleRequest::Build(BuildViewRequest {
            operation_id: id("77220000-0000-4000-8000-000000000011"),
            view_id: id(VIEW),
            name: Identifier::new("late_view", false).unwrap(),
            sql: window(20),
            expected_commit: None,
        })),
    );
    let view_commit = store.published_commit();
    success(store.apply_source_control(report(2, 23)));
    assert_eq!(store.base_snapshot().unwrap()[0].rows.len(), 1);
    assert!(store.snapshot(VIEW).unwrap().result.rows().is_empty());

    let mut snapshot =
        serde_json::to_value(store.pin_read_state().snapshot_state().unwrap()).unwrap();
    snapshot["tables"][0]["rows"] = serde_json::json!([]);
    let marker = &mut snapshot["sources"][0]["revisions"][0];
    marker["deleted"] = serde_json::json!(true);
    marker["retirement"] = serde_json::json!({
        "commit":view_commit.to_string(), "partition":0, "sequence":"1",
        "instants":[{"column":1, "timestamp":0}]
    });
    let snapshot = serde_json::from_value(snapshot).unwrap();
    assert!(
        matches!(DurableState::from_snapshot(snapshot, Limits::default()),
        Err(error) if error.code == "CORRUPT_CHECKPOINT")
    );
}

#[test]
fn a_large_same_instant_cohort_retires_with_the_default_journal_limit() {
    use rowvane_core::durable::StoredColumn;

    let root = Temp::new();
    let data = root.0.join("wide-cohort");
    let options = StoreOptions::default();
    let mut store = EngineStore::initialize(&data, id(INSTANCE), options.clone()).unwrap();
    let mut table = definition();
    table.columns[1].name = Identifier::new("occurred", false).unwrap();
    table.columns[1].data_type = DataType::TimestampUtc;
    table.columns[1].nullable = false;
    table.columns.push(StoredColumn {
        column_id: id("77220000-0000-4000-8000-000000000007"),
        name: Identifier::new("note", false).unwrap(),
        data_type: DataType::Text,
        nullable: false,
    });
    success(store.create_table(id(TABLE), table));
    let registration = serde_json::from_value(serde_json::json!({
        "table_id":TABLE, "partitions":1, "mode":"versioned", "retention":"window_only",
    }))
    .unwrap();
    success(store.register_source(id(SOURCE), registration));
    success(store.register_view(
        id(VIEW),
        Identifier::new("wide", false).unwrap(),
        window(20),
    ));
    let text = "x".repeat(16_384);
    for offset in 1..=60 {
        let events = (0..10)
            .map(|position| SourceEvent {
                revision: Some(DecimalU64::new(1)),
                change: SourceChange::Upsert {
                    row: vec![
                        Value::Int64(Some(10 * offset as i64 + position)),
                        Value::TimestampUtc(Some(0)),
                        Value::Text(Some(text.clone())),
                    ],
                },
            })
            .collect();
        success(store.submit_source(batch(offset, events)));
    }
    assert_eq!(store.base_snapshot().unwrap()[0].rows.len(), 600);
    let request = SourceControl {
        expected_offset: DecimalU64::new(60),
        ..report(1, 23)
    };
    let receipt = success(store.apply_source_control(request.clone()));
    assert!(store.base_snapshot().unwrap()[0].rows.is_empty());
    assert!(store.snapshot(VIEW).unwrap().result.rows().is_empty());
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    let mut store = EngineStore::open(&data, options).unwrap();
    assert_eq!(success(store.apply_source_control(request)), receipt);
    assert_eq!(
        store
            .source_status(&id(SOURCE), 0)
            .unwrap()
            .retired_keys
            .get(),
        600
    );
    let snapshot = serde_json::to_value(store.pin_read_state().snapshot_state().unwrap()).unwrap();
    let mut changed_time = snapshot.clone();
    changed_time["sources"][0]["revisions"][0]["retirement"]["instants"][0]["timestamp"] =
        serde_json::json!(1);
    let mut changed_revision = snapshot.clone();
    changed_revision["sources"][0]["revisions"][0]["revision"] = serde_json::json!("2");
    let mut changed_key = snapshot;
    changed_key["sources"][0]["revisions"][0]["key"]["value"] = serde_json::json!("9");
    for (field, snapshot) in [
        ("instant", changed_time),
        ("revision", changed_revision),
        ("key", changed_key),
    ] {
        let snapshot = serde_json::from_value(snapshot).unwrap();
        assert!(
            matches!(DurableState::from_snapshot(snapshot, Limits::default()),
            Err(error) if error.code == "CORRUPT_CHECKPOINT"),
            "changed retirement {field}"
        );
    }
    let mut other = definition();
    other.name = Identifier::new("other", false).unwrap();
    success(store.create_table(id("77220000-0000-4000-8000-000000000009"), other));
    let commit = store.published_commit();
    let replace = ViewLifecycleRequest::Replace(ReplaceViewRequest {
        operation_id: id("77220000-0000-4000-8000-000000000010"),
        view_id: id(VIEW),
        sql: "SELECT id FROM other".into(),
        expected_commit: None,
        expected_generation: DecimalU64::new(1),
    });
    assert!(matches!(store.apply_view_lifecycle(replace),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_RETENTION_INCOMPATIBLE"));
    assert_eq!(store.published_commit(), commit);
    assert_eq!(store.snapshot(VIEW).unwrap().generation, 1);
}
