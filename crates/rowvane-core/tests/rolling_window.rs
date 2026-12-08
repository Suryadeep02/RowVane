use rowvane_core::{
    Column, DataType, Identifier, Schema,
    sql::{Catalog, CatalogTable, bind},
    window::{RollingPhase, RollingWindow},
};
use std::collections::BTreeMap;

mod crash_support;
#[allow(dead_code)]
mod oracle_support;

fn timed_facts() -> rowvane_core::durable::TableDefinition {
    let mut table = crash_support::definition();
    table.columns[1].name = Identifier::new("occurred", false).unwrap();
    table.columns[1].data_type = DataType::TimestampUtc;
    table.columns[1].nullable = false;
    table
}

fn catalog(nullable: bool) -> Catalog {
    let ident = |name| Identifier::new(name, false).unwrap();
    let schema = Schema::new(
        vec![
            Column {
                name: ident("id"),
                data_type: DataType::Int64,
                nullable: false,
            },
            Column {
                name: ident("occurred"),
                data_type: DataType::TimestampUtc,
                nullable,
            },
        ],
        0,
    )
    .unwrap();
    Catalog {
        tables: BTreeMap::from([(
            ident("events"),
            CatalogTable {
                id: "events-id".into(),
                name: ident("events"),
                schema,
            },
        )]),
    }
}

#[test]
fn rolling_binds_a_single_mandatory_typed_predicate() {
    let catalog = catalog(false);
    let simple = "SELECT COUNT(*) AS n FROM events WHERE ROLLING_LAST(occurred, 10, 3)";
    let plan = bind(simple, &catalog).unwrap();
    assert!(plan.predicate.is_none());
    let serialized = serde_json::to_value(plan).unwrap();
    assert_eq!(serialized["rolling"]["input_column"], 1);
    assert_eq!(serialized["rolling"]["geometry"]["horizon"], "10");
    assert_eq!(serialized["rolling"]["geometry"]["future"], "3");
    let ordinary = bind("SELECT COUNT(*) AS n FROM events WHERE id >= 1", &catalog).unwrap();
    let combined = bind(
        "SELECT COUNT(*) AS n FROM events WHERE (id >= 1 AND (ROLLING_LAST(events.occurred, 10, 0)))",
        &catalog,
    )
    .unwrap();
    assert_eq!(combined.predicate, ordinary.predicate);
    assert!(
        serde_json::to_value(ordinary)
            .unwrap()
            .get("rolling")
            .is_none()
    );
}

#[test]
fn rolling_rejects_nullable_timestamps_and_unbounded_or_optional_membership() {
    let sql = "SELECT id FROM events WHERE ROLLING_LAST(occurred, 10, 3)";
    assert!(bind(sql, &catalog(true)).is_err());
    let catalog = catalog(false);
    for invalid in [
        sql.replace("occurred,", "id,"),
        sql.replace("10, 3", "0, 3"),
        sql.replace("10, 3", "10, -1"),
        sql.replace("10, 3", "18446744073709551616, 3"),
        sql.replace("10, 3", "id, 3"),
        format!("{sql} OR id = 1"),
        format!("{sql} AND ROLLING_LAST(occurred, 20, 3)"),
        sql.replace("WHERE ", "WHERE NOT "),
        "SELECT e.id FROM events e JOIN events f ON e.id = f.id WHERE ROLLING_LAST(e.occurred, 10, 3)".into(),
        "SELECT TUMBLE_START(occurred, 10, 0, 0, 20) AS bucket, COUNT(*) FROM events WHERE ROLLING_LAST(occurred, 10, 3) GROUP BY TUMBLE_START(occurred, 10, 0, 0, 20)".into(),
    ] {
        assert!(bind(&invalid, &catalog).is_err(), "{invalid}");
    }
}

#[test]
fn rolling_membership_has_an_open_left_and_closed_right_edge() {
    let window = RollingWindow::new(10, 3).unwrap();
    for (instant, expected) in [
        (-1, RollingPhase::Expired),
        (0, RollingPhase::Expired),
        (1, RollingPhase::Active),
        (10, RollingPhase::Active),
        (11, RollingPhase::Future),
        (13, RollingPhase::Future),
        (14, RollingPhase::TooFarAhead),
    ] {
        assert_eq!(window.phase(instant, 10), expected);
    }
    assert_eq!(window.phase(13, 23), RollingPhase::Expired);
    assert_eq!(RollingWindow::new(0, 0).unwrap_err().code, "INVALID_WINDOW");
    let wide = RollingWindow::new(u64::MAX, u64::MAX).unwrap();
    assert_eq!(wide.phase(i64::MAX, i64::MIN), RollingPhase::Future);
    assert_eq!(wide.phase(i64::MIN, i64::MAX), RollingPhase::Expired);
    assert_eq!(wide.phase(i64::MIN + 1, i64::MAX), RollingPhase::Active);
    let no_future = RollingWindow::new(1, 0).unwrap();
    assert_eq!(no_future.phase(i64::MIN, i64::MIN), RollingPhase::Active);
    assert_eq!(
        no_future.phase(i64::MIN + 1, i64::MIN),
        RollingPhase::TooFarAhead
    );
}

#[test]
fn a_clock_jump_over_a_future_cohort_replays_at_the_original_budget() {
    use crash_support::{INSTANCE, TABLE, Temp, VIEW, id, success};
    use rowvane_core::{
        Value,
        durable::{
            BuildViewRequest, DecimalU64, RollingClock, SourceBatch, SourceChange, SourceEvent,
            ViewLifecycleRequest,
        },
        storage::{EngineStore, StoreOptions},
    };

    let source = id("77440000-0000-4000-8000-000000000001");
    let clock = |sequence, time| RollingClock {
        source_id: source.clone(),
        epoch: DecimalU64::new(1),
        sequence: DecimalU64::new(sequence),
        time: Value::TimestampUtc(Some(time)),
    };
    let sql = "SELECT id FROM facts WHERE ROLLING_LAST(occurred, 10, 3)";
    for (rows, staged_bytes, loaded_view) in [(1_000, 180_000, true), (1_500, 280_000, false)] {
        let temp = Temp::new();
        let mut options = StoreOptions::default();
        options.limits.max_staged_bytes = staged_bytes;
        let mut store = EngineStore::initialize(&temp.0, id(INSTANCE), options.clone()).unwrap();
        success(store.create_table(id(TABLE), timed_facts()));
        let definition = serde_json::from_value(serde_json::json!({
            "table_id": TABLE, "partitions": 1, "mode": "arrival_order",
        }))
        .unwrap();
        success(store.register_source(source.clone(), definition));
        success(store.apply_rolling_clock(clock(1, 10)));
        let name = Identifier::new("rolling", false).unwrap();
        if !loaded_view {
            success(store.register_view(id(VIEW), name.clone(), sql.into()));
        }
        for offset in 1..=rows {
            success(store.submit_source(SourceBatch {
                schema_version: None,
                source_id: source.clone(),
                epoch: DecimalU64::new(1),
                partition: 0,
                offset: DecimalU64::new(offset),
                events: vec![SourceEvent {
                    revision: None,
                    change: SourceChange::Upsert {
                        row: vec![
                            Value::Int64(Some(offset as i64 - 1)),
                            Value::TimestampUtc(Some(13)),
                        ],
                    },
                }],
            }));
        }
        if loaded_view {
            success(
                store.apply_view_lifecycle(ViewLifecycleRequest::Build(BuildViewRequest {
                    operation_id: id("77440000-0000-4000-8000-000000000008"),
                    view_id: id(VIEW),
                    name,
                    sql: sql.into(),
                    expected_commit: None,
                })),
            );
        }
        let jump = clock(2, 23);
        let receipt = success(store.apply_rolling_clock(jump.clone()));
        assert_eq!(receipt.commit(), rows + 5);
        drop(store);

        let mut recovered = EngineStore::open(&temp.0, options).unwrap();
        assert_eq!(recovered.published_commit(), rows + 5);
        assert!(recovered.snapshot(VIEW).unwrap().result.rows().is_empty());
        assert_eq!(
            recovered.database().table_rows(TABLE).unwrap().len(),
            rows as usize
        );
        assert_eq!(success(recovered.apply_rolling_clock(jump)), receipt);
    }
}

#[test]
fn public_database_keeps_an_empty_catalog_when_the_rolling_clock_is_missing() {
    use crash_support::{TABLE, VIEW};
    use rowvane_core::{database::Database, limits::Limits};
    let mut database = Database::new(Limits::default());
    let table = timed_facts();
    let schema = table.schema().unwrap();
    database.create_table(TABLE, table.name, schema).unwrap();
    let name = Identifier::new("window", false).unwrap();
    let sql = "SELECT id FROM facts WHERE ROLLING_LAST(occurred, 10, 3)";
    let before = database.commit();
    assert_eq!(
        database
            .register_view(VIEW, name.clone(), sql)
            .unwrap_err()
            .code,
        "ROLLING_CLOCK_REQUIRED"
    );
    assert_eq!(
        database
            .build_view(VIEW, name.clone(), sql, None)
            .unwrap_err()
            .code,
        "ROLLING_CLOCK_REQUIRED"
    );
    assert_eq!(database.commit(), before);
    let before = database
        .register_view(VIEW, name, "SELECT id FROM facts")
        .unwrap()
        .commit;
    assert_eq!(
        database.replace_view(VIEW, 1, sql, None).unwrap_err().code,
        "ROLLING_CLOCK_REQUIRED"
    );
    assert_eq!(database.commit(), before);
    assert_eq!(database.snapshot(VIEW).unwrap().generation, 1);
}

#[test]
fn checkpoint_refuses_an_out_of_bounds_intermediate_event_under_a_known_clock() {
    use crash_support::{INSTANCE, TABLE, Temp, VIEW, id, success};
    use rowvane_core::{
        Value,
        durable::{
            DecimalU64, DurableState, ReplaceViewRequest, RollingClock, SourceBatch, SourceChange,
            SourceEvent, SourceOutcome, ViewLifecycleRequest,
        },
        limits::Limits,
        storage::{EngineStore, StoreOptions},
    };
    const SOURCE: &str = "77440000-0000-4000-8000-000000000007";
    let root = Temp::new();
    let mut store =
        EngineStore::initialize(root.0.join("proof"), id(INSTANCE), StoreOptions::default())
            .unwrap();
    success(store.create_table(id(TABLE), timed_facts()));
    let definition = serde_json::from_value(serde_json::json!({
        "table_id":TABLE, "partitions":1, "mode":"arrival_order",
    }))
    .unwrap();
    success(store.register_source(id(SOURCE), definition));
    success(store.apply_rolling_clock(RollingClock {
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        sequence: DecimalU64::new(1),
        time: Value::TimestampUtc(Some(10)),
    }));
    success(store.register_view(
        id(VIEW),
        Identifier::new("proof", false).unwrap(),
        "SELECT id FROM facts WHERE ROLLING_LAST(occurred, 10, 3)".into(),
    ));
    let event = |instant| SourceEvent {
        revision: None,
        change: SourceChange::Upsert {
            row: vec![Value::Int64(Some(1)), Value::TimestampUtc(Some(instant))],
        },
    };
    success(store.submit_source(SourceBatch {
        schema_version: None,
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        offset: DecimalU64::new(1),
        partition: 0,
        events: vec![event(11), event(12)],
    }));
    let snapshot = store.pin_read_state().snapshot_state().unwrap();
    DurableState::from_snapshot(snapshot.clone(), Limits::default()).unwrap();
    for timestamp in [0, 14] {
        let mut invalid = snapshot.clone();
        let receipt = &mut invalid.sources[0].positions[0];
        receipt.request.events[0] = event(timestamp);
        receipt.request_sha256 = receipt.request.fingerprint().unwrap();
        assert!(
            matches!(DurableState::from_snapshot(invalid, Limits::default()),
            Err(error) if error.code == "CORRUPT_CHECKPOINT"),
            "intermediate timestamp {timestamp}"
        );
    }
    for timestamp in [0, 14] {
        let mut invalid = snapshot.clone();
        let receipt = &mut invalid.sources[0].positions[0];
        receipt.request.events = vec![event(timestamp)];
        receipt.request_sha256 = receipt.request.fingerprint().unwrap();
        receipt.receipt.outcomes = vec![SourceOutcome::Applied];
        receipt.receipt.changed_key_count = DecimalU64::new(0);
        receipt.changes.clear();
        assert!(
            matches!(DurableState::from_snapshot(invalid, Limits::default()),
            Err(error) if error.code == "CORRUPT_CHECKPOINT"),
            "omitted mutation at {timestamp}"
        );
    }
    success(
        store.apply_view_lifecycle(ViewLifecycleRequest::Replace(ReplaceViewRequest {
            operation_id: id("77440000-0000-4000-8000-000000000011"),
            view_id: id(VIEW),
            sql: "SELECT id FROM facts".into(),
            expected_commit: None,
            expected_generation: DecimalU64::new(1),
        })),
    );
    success(store.apply_rolling_clock(RollingClock {
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        sequence: DecimalU64::new(2),
        time: Value::TimestampUtc(Some(11)),
    }));
    let snapshot = store.pin_read_state().snapshot_state().unwrap();
    DurableState::from_snapshot(snapshot.clone(), Limits::default()).unwrap();
    let mut invalid = snapshot;
    let receipt = &mut invalid.sources[0].positions[0];
    receipt.request.events[0] = event(15);
    receipt.request_sha256 = receipt.request.fingerprint().unwrap();
    assert!(
        matches!(DurableState::from_snapshot(invalid, Limits::default()),
        Err(error) if error.code == "CORRUPT_CHECKPOINT"),
        "old rolling view enforced a lower future ceiling"
    );
}

#[test]
fn durable_clock_retracts_and_activates_rows_and_advances_after_end() {
    use crash_support::{INSTANCE, TABLE, Temp, VIEW, id, success};
    use rowvane_core::{
        Value,
        durable::{
            BuildViewRequest, DecimalU64, RollingClock, SourceBatch, SourceChange, SourceControl,
            SourceControlAction, SourceEvent, StoredColumn, ViewLifecycleRequest,
        },
        storage::{CheckpointOutcome, CommitOutcome, EngineStore, StoreOptions},
    };

    const SOURCE: &str = "77440000-0000-4000-8000-000000000001";
    let root = Temp::new();
    let path = root.0.join("rolling");
    let options = StoreOptions::default();
    let mut store = EngineStore::initialize(&path, id(INSTANCE), options.clone()).unwrap();
    let ident = |name| Identifier::new(name, false).unwrap();
    let mut table = timed_facts();
    table.columns.push(StoredColumn {
        column_id: id("77440000-0000-4000-8000-000000000002"),
        name: ident("amount"),
        data_type: DataType::Int64,
        nullable: true,
    });
    success(store.create_table(id(TABLE), table));
    let registration = serde_json::from_value(serde_json::json!({
        "table_id":TABLE, "partitions":1, "mode":"arrival_order",
    }))
    .unwrap();
    success(store.register_source(id(SOURCE), registration));
    let query = "SELECT COUNT(*) AS n, COUNT(amount) AS values_seen, SUM(amount) AS total, COUNT(DISTINCT amount) AS distinct_values FROM facts WHERE ROLLING_LAST(occurred, 10, 3)";
    let clock = |sequence, time| RollingClock {
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        sequence: DecimalU64::new(sequence),
        time: Value::TimestampUtc(Some(time)),
    };
    assert!(
        matches!(store.register_view(id(VIEW), ident("rolling"), query.into()),
        CommitOutcome::Rejected(error) if error.code == "ROLLING_CLOCK_REQUIRED")
    );
    success(store.apply_rolling_clock(clock(1, 10)));
    success(store.register_view(id(VIEW), ident("rolling"), query.into()));
    let upsert = |key, time, amount| SourceEvent {
        revision: None,
        change: SourceChange::Upsert {
            row: vec![
                Value::Int64(Some(key)),
                Value::TimestampUtc(Some(time)),
                Value::Int64(amount),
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
    success(store.submit_source(batch(
        1,
        vec![
            upsert(1, 1, None),
            upsert(2, 10, Some(4)),
            upsert(3, 10, Some(4)),
            upsert(4, 11, Some(8)),
            upsert(5, 13, Some(9)),
        ],
    )));
    let expected = |rows, non_null, sum, distinct| {
        BTreeMap::from([(
            vec![
                Value::Int128(Some(rows)),
                Value::Int128(Some(non_null)),
                Value::Int128(sum),
                Value::Int128(Some(distinct)),
            ],
            1,
        )])
    };
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    let mut compare = |store: &EngineStore, clock: i64| {
        let response = oracle.exchange(&serde_json::json!({
            "tables":store.base_snapshot().unwrap(),
            "queries":[{"id":VIEW,"types":["int128","int128","int128","int128"],
                "sql":format!("SELECT COUNT(*), COUNT(amount), SUM(amount), COUNT(DISTINCT amount) FROM facts WHERE occurred > {} AND occurred <= {clock}", clock - 10)}]
        })).unwrap();
        assert_eq!(response["outcome"], "ok", "{response}");
        let bag = response["results"][0]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    serde_json::from_value(row["values"].clone()).unwrap(),
                    row["multiplicity"].as_str().unwrap().parse().unwrap(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(store.snapshot(VIEW).unwrap().result.rows(), &bag);
    };
    assert_eq!(
        store.snapshot(VIEW).unwrap().result.rows(),
        &expected(3, 2, Some(8), 1)
    );
    compare(&store, 10);
    assert!(
        matches!(store.submit_source(batch(2, vec![upsert(6, 14, None)])),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_FUTURE_LIMIT")
    );
    assert!(
        matches!(store.submit_source(batch(2, vec![upsert(6, 0, None)])),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_EXPIRED")
    );
    let before = store.snapshot(VIEW).unwrap();
    let position = store.source_status(&id(SOURCE), 0).unwrap();
    let rows = store.base_snapshot().unwrap();
    drop(store);
    let mut limited = options.clone();
    limited.limits.max_delta_rows = 1;
    let mut store = EngineStore::open(&path, limited).unwrap();
    assert!(matches!(store.apply_rolling_clock(clock(2, 11)),
        CommitOutcome::Rejected(error) if error.code == "DELTA_LIMIT"));
    assert_eq!(store.source_status(&id(SOURCE), 0).unwrap(), position);
    assert_eq!(store.base_snapshot().unwrap(), rows);
    assert_eq!(store.snapshot(VIEW).unwrap(), before);
    drop(store);
    let mut store = EngineStore::open(&path, options.clone()).unwrap();
    success(store.apply_rolling_clock(clock(2, 11)));
    assert_eq!(
        store.snapshot(VIEW).unwrap().result.rows(),
        &expected(3, 3, Some(16), 2)
    );
    compare(&store, 11);
    assert!(matches!(store.apply_rolling_clock(clock(3, 10)),
        CommitOutcome::Rejected(error) if error.code == "ROLLING_CLOCK_REGRESSION"));
    success(store.submit_source(batch(2, vec![upsert(2, 10, None)])));
    assert_eq!(
        store.snapshot(VIEW).unwrap().result.rows(),
        &expected(3, 2, Some(12), 2)
    );
    compare(&store, 11);
    let loaded = |sql: String| {
        ViewLifecycleRequest::Build(BuildViewRequest {
            operation_id: id("77440000-0000-4000-8000-000000000003"),
            view_id: id("77440000-0000-4000-8000-000000000004"),
            name: ident("loaded"),
            sql,
            expected_commit: None,
        })
    };
    assert!(
        matches!(store.apply_view_lifecycle(loaded(query.replace(", 10, 3)", ", 10, 1)"))),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_FUTURE_LIMIT")
    );
    success(store.apply_view_lifecycle(loaded(query.into())));
    assert_eq!(
        store
            .snapshot("77440000-0000-4000-8000-000000000004")
            .unwrap()
            .result,
        store.snapshot(VIEW).unwrap().result
    );
    success(store.apply_view_lifecycle(ViewLifecycleRequest::Build(BuildViewRequest {
        operation_id: id("77440000-0000-4000-8000-000000000005"),
        view_id: id("77440000-0000-4000-8000-000000000006"),
        name: ident("tumbling"),
        sql: "SELECT TUMBLE_START(occurred, 10, 0, 0, 40) AS bucket, COUNT(*) AS n FROM facts GROUP BY TUMBLE_START(occurred, 10, 0, 0, 40)".into(),
        expected_commit: None,
    })));
    success(store.apply_source_control(SourceControl {
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        partition: 0,
        sequence: DecimalU64::new(1),
        expected_offset: DecimalU64::new(2),
        action: SourceControlAction::AdvanceWatermark {
            watermark: Value::TimestampUtc(Some(20)),
        },
    }));
    assert!(
        matches!(store.submit_source(batch(3, vec![upsert(2, 10, Some(5))])),
        CommitOutcome::Rejected(error) if error.code == "WINDOW_FINAL")
    );
    success(store.apply_source_control(SourceControl {
        source_id: id(SOURCE),
        epoch: DecimalU64::new(1),
        partition: 0,
        sequence: DecimalU64::new(2),
        expected_offset: DecimalU64::new(2),
        action: SourceControlAction::EndPartition,
    }));
    assert!(store.source_clock(&id(SOURCE)).unwrap().complete);
    let previous = store.snapshot(VIEW).unwrap();
    drop(store);
    let mut store = EngineStore::open(&path, options.clone()).unwrap();
    assert_eq!(store.snapshot(VIEW).unwrap(), previous);
    let last = success(store.apply_rolling_clock(clock(3, 23)));
    assert_eq!(
        store.snapshot(VIEW).unwrap().result.rows(),
        &expected(0, 0, None, 0)
    );
    assert_eq!(store.base_snapshot().unwrap()[0].rows.len(), 5);
    compare(&store, 23);
    let checkpoint = store.checkpoint();
    assert!(
        matches!(checkpoint, CheckpointOutcome::Completed(_)),
        "{checkpoint:?}"
    );
    drop(store);
    let mut store = EngineStore::open(&path, options.clone()).unwrap();
    assert_eq!(success(store.apply_rolling_clock(clock(3, 23))), last);
    assert_eq!(
        store.snapshot(VIEW).unwrap().result.rows(),
        &expected(0, 0, None, 0)
    );
    assert_eq!(store.base_snapshot().unwrap()[0].rows.len(), 5);
    drop(store);
    let mut read_only_work = options;
    read_only_work.limits.max_work = 0;
    let mut store = EngineStore::open(&path, read_only_work).unwrap();
    assert_eq!(success(store.apply_rolling_clock(clock(3, 23))), last);
    assert!(matches!(store.apply_rolling_clock(clock(3, 24)),
        CommitOutcome::Rejected(error) if error.code == "ROLLING_CLOCK_CONFLICT"));
}
