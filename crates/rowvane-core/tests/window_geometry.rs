use rowvane_core::window::{TumblingWindow, WindowBounds, WindowPhase};
use rowvane_core::{
    Column, DataType, Identifier, Schema,
    sql::{Catalog, CatalogTable, Output, bind},
};
use rowvane_core::{
    Value,
    database::{Batch, Database, Mutation},
    limits::Limits,
};
use std::collections::BTreeMap;

mod crash_support;
#[allow(dead_code)]
mod oracle_support;

#[test]
fn tumbling_membership_uses_floor_division_and_half_open_edges() {
    let window = TumblingWindow::new(10, 3, 7, 20).unwrap();
    for (time, start, end) in [
        (-8, -17, -7),
        (-7, -7, 3),
        (2, -7, 3),
        (3, 3, 13),
        (13, 13, 23),
    ] {
        assert_eq!(window.bounds(time).unwrap(), WindowBounds { start, end });
    }
    let negative = TumblingWindow::new(2, -1, 0, 0).unwrap();
    assert_eq!(
        negative.bounds(0).unwrap(),
        WindowBounds { start: -1, end: 1 }
    );
}

#[test]
fn window_finality_and_expiration_use_the_exact_frontiers() {
    let window = TumblingWindow::new(10, 3, 7, 20).unwrap();
    let bounds = window.bounds(0).unwrap();
    for (watermark, expected) in [
        (None, WindowPhase::Open),
        (Some(9), WindowPhase::Open),
        (Some(10), WindowPhase::Final),
        (Some(22), WindowPhase::Final),
        (Some(23), WindowPhase::Expired),
    ] {
        assert_eq!(window.phase(bounds, watermark), expected);
    }
    let no_retention = TumblingWindow::new(10, 3, 7, 7).unwrap();
    assert_eq!(no_retention.phase(bounds, Some(10)), WindowPhase::Expired);
}

#[test]
fn widened_window_math_preserves_boundaries_and_rejects_unrepresentable_windows() {
    assert_eq!(
        TumblingWindow::new(0, 0, 0, 0).unwrap_err().code,
        "INVALID_WINDOW"
    );
    assert_eq!(
        TumblingWindow::new(10, 0, 4, 3).unwrap_err().code,
        "INVALID_WINDOW"
    );

    let window = TumblingWindow::new(1, i64::MAX, u64::MAX, u64::MAX).unwrap();
    let bounds = window.bounds(i64::MIN).unwrap();
    assert_eq!(
        bounds,
        WindowBounds {
            start: i64::MIN,
            end: i64::MIN + 1
        }
    );
    assert_eq!(window.phase(bounds, Some(i64::MAX)), WindowPhase::Open);
    assert_eq!(window.bounds(i64::MAX).unwrap_err().code, "WINDOW_RANGE");
    let wide = TumblingWindow::new(u64::MAX, i64::MIN, 0, 0).unwrap();
    assert_eq!(
        wide.bounds(0).unwrap(),
        WindowBounds {
            start: i64::MIN,
            end: i64::MAX
        }
    );
    assert_eq!(wide.bounds(i64::MAX).unwrap_err().code, "WINDOW_RANGE");
    assert_eq!(
        TumblingWindow::new(10, 0, 0, 0)
            .unwrap()
            .bounds(i64::MIN)
            .unwrap_err()
            .code,
        "WINDOW_RANGE"
    );
}

fn catalog(nullable: bool) -> Catalog {
    let id = |name| Identifier::new(name, false).unwrap();
    let columns = vec![
        Column {
            name: id("id"),
            data_type: DataType::Int64,
            nullable: false,
        },
        Column {
            name: id("occurred"),
            data_type: DataType::TimestampUtc,
            nullable,
        },
        Column {
            name: id("amount"),
            data_type: DataType::Int64,
            nullable: false,
        },
    ];
    let schema = Schema::new(columns, 0).unwrap();
    Catalog {
        tables: BTreeMap::from([(
            id("events"),
            CatalogTable {
                id: "events-id".into(),
                name: id("events"),
                schema,
            },
        )]),
    }
}

#[test]
fn binder_keeps_the_bucket_first_without_replacing_timestamp_values() {
    let plan = bind("SELECT TUMBLE_START(occurred, 10, -3, 2, 20) AS bucket, amount, MIN(occurred) AS earliest FROM events GROUP BY amount, TUMBLE_START(events.occurred, 10, -3, 2, 20)", &catalog(false)).unwrap();
    assert_eq!(plan.group_by, [3, 2]);
    assert!(matches!(plan.outputs[0], Output::Column(3)));
    assert_eq!(plan.output_schema[0].data_type, DataType::TimestampUtc);
    assert!(!plan.output_schema[0].nullable);
    assert!(matches!(
        plan.outputs[2],
        Output::Aggregate {
            column: Some(1),
            ..
        }
    ));
}

#[test]
fn binder_refuses_ambiguous_window_policies_and_non_timestamp_arguments() {
    let valid = "SELECT TUMBLE_START(occurred, 10, 0, 2, 20) AS bucket, COUNT(*) AS total FROM events GROUP BY TUMBLE_START(occurred, 10, 0, 2, 20)";
    assert!(bind(valid, &catalog(true)).is_err());
    for sql in [
        valid.replacen("10, 0", "11, 0", 1),
        valid.replace("occurred,", "amount,"),
        valid.replace("2, 20", "2, 1"),
        valid.replace("10, 0", "amount, 0"),
        valid.replace(" AS bucket", ""),
        "SELECT COUNT(*) AS total FROM events GROUP BY TUMBLE_START(occurred, 10, 0, 2, 20)".into(),
        "SELECT TUMBLE_START(occurred, 10, 0, 2, 20) AS bucket FROM events".into(),
    ] {
        assert!(bind(&sql, &catalog(false)).is_err(), "accepted {sql}");
    }
}

#[test]
fn corrections_retract_the_original_bucket_and_keep_original_values_for_aggregates() {
    let mut db = Database::new(Limits::default());
    let table = "75120000-0000-4000-8000-000000000001";
    let view = "75120000-0000-4000-8000-000000000002";
    let events = catalog(false).tables.pop_first().unwrap().1;
    db.create_table(table, events.name, events.schema).unwrap();
    let policy = "TUMBLE_START(occurred, 10, 3, 2, 20)";
    db.register_view(view, Identifier::new("volumes", false).unwrap(),
        &format!("SELECT {policy} AS bucket, SUM(amount) AS total, MIN(occurred) AS earliest FROM events GROUP BY {policy}")).unwrap();
    let row = |id, time, amount| {
        vec![
            Value::Int64(Some(id)),
            Value::TimestampUtc(Some(time)),
            Value::Int64(Some(amount)),
        ]
    };
    db.apply_batch(&Batch {
        expected_commit: None,
        operations: vec![
            Mutation::Insert {
                table_id: table.into(),
                row: row(1, -7, 10),
            },
            Mutation::Insert {
                table_id: table.into(),
                row: row(2, 2, 14),
            },
            Mutation::Insert {
                table_id: table.into(),
                row: row(3, 3, 20),
            },
        ],
    })
    .unwrap();
    let answer = |bucket, total, earliest| {
        vec![
            Value::TimestampUtc(Some(bucket)),
            Value::Int128(Some(total)),
            Value::TimestampUtc(Some(earliest)),
        ]
    };
    assert_eq!(
        db.snapshot(view).unwrap().result.rows(),
        &BTreeMap::from([(answer(-7, 24, -7), 1), (answer(3, 20, 3), 1)])
    );
    db.apply_batch(&Batch {
        expected_commit: None,
        operations: vec![
            Mutation::Upsert {
                table_id: table.into(),
                row: row(1, 8, 17),
            },
            Mutation::Delete {
                table_id: table.into(),
                key: Value::Int64(Some(2)),
            },
        ],
    })
    .unwrap();
    assert_eq!(
        db.snapshot(view).unwrap().result.rows(),
        &BTreeMap::from([(answer(3, 37, 3), 1)])
    );
}

#[test]
fn durable_tumbling_watermarks_reject_closed_changes_and_expire_only_window_output() {
    use crash_support::{INSTANCE, Temp, id, success};
    use rowvane_core::{
        durable::{
            BuildViewRequest, DecimalU64, ReplaceViewRequest, SourceBatch, SourceChange,
            SourceControl, SourceControlAction, SourceDefinition, SourceEvent, SourceMode,
            StoredColumn, TableDefinition, ViewLifecycleRequest,
        },
        storage::{
            BackupLimits, CheckpointOutcome, ColdSource, CommitOutcome, EngineStore, StoreOptions,
            restore_backup,
        },
    };
    const TABLE: &str = "75120000-0000-4000-8000-000000000001";
    const WINDOW: &str = "75120000-0000-4000-8000-000000000002";
    const SOURCE: &str = "75120000-0000-4000-8000-000000000003";
    const ORDINARY: &str = "75120000-0000-4000-8000-000000000004";
    const LENIENT: &str = "75120000-0000-4000-8000-000000000000";
    let root = Temp::new();
    let data = root.0.join("tumbling");
    let options = StoreOptions::default();
    let mut store = EngineStore::initialize(&data, id(INSTANCE), options.clone()).unwrap();
    let events = catalog(false).tables.pop_first().unwrap().1;
    let keys = [
        id("75120000-0000-4000-8000-000000000011"),
        id("75120000-0000-4000-8000-000000000012"),
        id("75120000-0000-4000-8000-000000000013"),
    ];
    success(
        store.create_table(
            id(TABLE),
            TableDefinition {
                name: events.name,
                primary_key_column_id: keys[0].clone(),
                columns: events
                    .schema
                    .columns()
                    .iter()
                    .zip(keys)
                    .map(|(col, column_id)| StoredColumn {
                        column_id,
                        name: col.name.clone(),
                        data_type: col.data_type,
                        nullable: col.nullable,
                    })
                    .collect(),
            },
        ),
    );
    let policy = "TUMBLE_START(occurred, 10, 3, 2, 20)";
    let query =
        format!("SELECT {policy} AS bucket, SUM(amount) AS value FROM events GROUP BY {policy}");
    let window_name = Identifier::new("volumes", false).unwrap();
    assert!(
        matches!(store.register_view(id(WINDOW), window_name.clone(), query.clone()),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_SOURCE_REQUIRED")
    );
    success(store.register_source(
        id(SOURCE),
        SourceDefinition {
            table_id: id(TABLE),
            partitions: 2,
            mode: SourceMode::Versioned,
            retention: Default::default(),
        },
    ));
    success(store.register_view(id(WINDOW), window_name, query.clone()));
    success(store.register_view(
        id(LENIENT),
        Identifier::new("long_retention", false).unwrap(),
        query.replace("3, 2, 20", "3, 10, 100"),
    ));
    success(store.register_view(
        id(ORDINARY),
        Identifier::new("all_events", false).unwrap(),
        "SELECT id, amount FROM events".into(),
    ));
    let change = |key, revision, instant, amount| SourceEvent {
        revision: Some(DecimalU64::new(revision)),
        change: SourceChange::Upsert {
            row: vec![
                Value::Int64(Some(key)),
                Value::TimestampUtc(Some(instant)),
                Value::Int64(Some(amount)),
            ],
        },
    };
    let batch = |offset, events| SourceBatch {
        schema_version: None,
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        partition: 0,
        offset: DecimalU64::new(offset),
        events,
    };
    let control = |sequence, offset, time| SourceControl {
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        partition: 0,
        sequence: DecimalU64::new(sequence),
        expected_offset: DecimalU64::new(offset),
        action: SourceControlAction::AdvanceWatermark {
            watermark: Value::TimestampUtc(Some(time)),
        },
    };
    success(store.submit_source(batch(1, vec![change(1, 1, 0, 15), change(2, 1, 4, 20)])));
    success(store.apply_source_control(control(1, 1, 5)));
    assert_eq!(store.source_clock(&id(SOURCE)).unwrap().watermark, None);
    let other = |sequence, time| SourceControl {
        partition: 1,
        ..control(sequence, 0, time)
    };
    success(store.apply_source_control(other(1, 5)));
    assert_eq!(store.source_clock(&id(SOURCE)).unwrap().watermark, Some(5));
    let ordinary = store.snapshot(ORDINARY).unwrap();
    let before = store.snapshot(WINDOW).unwrap();
    let lenient = store.snapshot(LENIENT).unwrap();
    for last in [change(2, 3, 8, 90), change(2, 3, 4, 20)] {
        assert!(
            matches!(store.submit_source(batch(2, vec![change(2, 2, 0, 70), last])),
            CommitOutcome::Rejected(error) if error.code == "WINDOW_FINAL")
        );
        assert_eq!(
            store
                .source_status(&id(SOURCE), 0)
                .unwrap()
                .high_water
                .get(),
            1
        );
        assert_eq!(store.snapshot(ORDINARY).unwrap(), ordinary);
    }
    assert!(
        matches!(store.submit_source(batch(2, vec![change(2, 2, 7, 50), change(1, 2, 8, 70)])),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_FINAL")
    );
    assert_eq!(store.snapshot(ORDINARY).unwrap(), ordinary);
    assert_eq!(store.snapshot(WINDOW).unwrap(), before);
    assert_eq!(store.snapshot(LENIENT).unwrap(), lenient);
    assert!(
        matches!(store.submit_source(batch(2, vec![change(2, 2, 0, 50)])),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_FINAL")
    );
    assert_eq!(
        store
            .source_status(&id(SOURCE), 0)
            .unwrap()
            .high_water
            .get(),
        1
    );
    success(store.submit_source(batch(2, vec![change(2, 2, 7, 50)])));
    success(store.apply_source_control(control(2, 2, 23)));
    assert_eq!(store.source_clock(&id(SOURCE)).unwrap().watermark, Some(5));
    assert_eq!(store.snapshot(WINDOW).unwrap().result.rows().len(), 2);
    let expire = other(2, 23);
    let receipt = success(store.apply_source_control(expire.clone()));
    let expected = store.snapshot(WINDOW).unwrap();
    assert_eq!(
        expected.result.rows(),
        &BTreeMap::from([(
            vec![Value::TimestampUtc(Some(3)), Value::Int128(Some(50))],
            1
        )])
    );
    assert_eq!(store.snapshot(ORDINARY).unwrap().result.rows().len(), 2);
    assert_eq!(store.base_snapshot().unwrap()[0].rows.len(), 2);
    assert!(matches!(store.submit_source(batch(3, vec![SourceEvent {
        revision: Some(DecimalU64::new(2)),
        change: SourceChange::Delete { key: Value::Int64(Some(1)) },
    }])), CommitOutcome::Rejected(error) if error.code == "WINDOW_FINAL"));
    assert_eq!(store.snapshot(LENIENT).unwrap().result.rows().len(), 2);
    let check_oracle = |store: &EngineStore| {
        let mut oracle = oracle_support::OracleClient::new().unwrap();
        let response = oracle.exchange(&serde_json::json!({"tables": store.base_snapshot().unwrap(), "queries":[{
            "id":WINDOW,"types":["timestamp_utc","int128"],
            "sql":"WITH times AS (SELECT CAST(occurred AS HUGEINT) - 3 AS shifted, amount FROM events),
             buckets AS (SELECT CAST(3 + 10 * (shifted // 10 - CASE WHEN shifted < 0 AND shifted % 10 <> 0 THEN 1 ELSE 0 END) AS BIGINT) AS bucket, amount FROM times)
             SELECT bucket, SUM(amount) AS value FROM buckets WHERE bucket + 10 + 20 > 23 GROUP BY bucket"
        }]})).unwrap();
        assert_eq!(response["outcome"], "ok", "{response}");
        let rows = response["results"][0]["rows"].as_array().unwrap();
        let bag = rows
            .iter()
            .map(|row| {
                (
                    serde_json::from_value(row["values"].clone()).unwrap(),
                    row["multiplicity"].as_str().unwrap().parse().unwrap(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(store.snapshot(WINDOW).unwrap().result.rows(), &bag);
    };
    check_oracle(&store);
    drop(store);
    assert_window_predecessor(&data);
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    assert_eq!(success(store.apply_source_control(expire.clone())), receipt);
    assert_eq!(store.snapshot(WINDOW).unwrap(), expected);
    let build = ViewLifecycleRequest::Build(BuildViewRequest {
        operation_id: id("75120000-0000-4000-8000-000000000015"),
        view_id: id("75120000-0000-4000-8000-000000000016"),
        name: Identifier::new("new_volumes", false).unwrap(),
        sql: query.clone(),
        expected_commit: Some(DecimalU64::new(store.published_commit())),
    });
    let replace = ViewLifecycleRequest::Replace(ReplaceViewRequest {
        operation_id: id("75120000-0000-4000-8000-000000000017"),
        view_id: id(WINDOW),
        sql: query,
        expected_commit: None,
        expected_generation: DecimalU64::new(1),
    });
    success(store.apply_view_lifecycle(build));
    success(store.apply_view_lifecycle(replace));
    let replaced = store.snapshot(WINDOW).unwrap();
    assert_eq!(replaced.generation, 2);
    assert_eq!(replaced.result, expected.result);
    assert_eq!(
        store
            .snapshot("75120000-0000-4000-8000-000000000016")
            .unwrap()
            .result,
        expected.result
    );
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    assert_window_predecessor(&data);
    let mut store = EngineStore::open(&data, options).unwrap();
    assert_eq!(success(store.apply_source_control(expire)), receipt);
    assert_eq!(store.snapshot(WINDOW).unwrap(), replaced);
    check_oracle(&store);
    drop(store);
    let package = root.0.join("window-package");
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
    let store = EngineStore::open(&restored, StoreOptions::default()).unwrap();
    assert_eq!(store.snapshot(WINDOW).unwrap(), replaced);
    assert_eq!(store.source_clock(&id(SOURCE)).unwrap().watermark, Some(23));
}

fn assert_window_predecessor(data: &std::path::Path) {
    use std::{
        fs,
        path::{Path, PathBuf},
    };
    fn files(path: &Path) -> Vec<(PathBuf, Vec<u8>)> {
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
    if let Some(reader) = std::env::var_os("ROWVANE_TUMBLE_PREDECESSOR") {
        let before = files(data);
        let output = std::process::Command::new(reader)
            .args(["status", "--data-dir"])
            .arg(data)
            .output()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            !output.status.success() && stderr.contains("UNSUPPORTED_PAYLOAD_VERSION"),
            "{stderr}"
        );
        assert_eq!(files(data), before);
    }
}
