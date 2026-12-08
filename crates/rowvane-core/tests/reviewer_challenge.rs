#![cfg(unix)]

mod crash_support;
mod database_support;
mod oracle_support;

use crash_support::{INSTANCE, PRODUCER, Temp, id as durable_id, success};
use database_support::{delete, i, id, insert, t, upsert};
use rowvane_core::{
    DataType, Row, Value,
    database::Mutation,
    durable::{DecimalU64, RegistrationDefinition, Request, StoredColumn, TableDefinition},
    storage::{CommitOutcome, EngineStore, StoreOptions},
};
use serde_json::json;
use std::{collections::BTreeMap, time::Duration};

const SENSORS: &str = "88000000-0000-4000-8000-000000000001";
const READINGS: &str = "88000000-0000-4000-8000-000000000002";
const GROUPED: &str = "88000000-0000-4000-8000-000000000003";
const GLOBAL: &str = "88000000-0000-4000-8000-000000000004";
const PROJECTED: &str = "88000000-0000-4000-8000-000000000005";
const GROUPED_SQL: &str = "SELECT s.zone, SUM(r.units) AS units_sum, COUNT(*) AS readings_total, COUNT(r.units) AS quantified FROM readings AS r INNER JOIN sensors AS s ON r.sensor_id = s.id GROUP BY s.zone";
const GLOBAL_SQL: &str = "SELECT SUM(r.units) AS units_sum, COUNT(*) AS readings_total, COUNT(r.units) AS quantified FROM readings AS r INNER JOIN sensors AS s ON r.sensor_id = s.id";
const PROJECTION_SQL: &str =
    "SELECT s.zone, r.units FROM readings AS r INNER JOIN sensors AS s ON r.sensor_id = s.id";

type Bag = BTreeMap<Row, i128>;

fn column(serial: u64, name: &str, data_type: DataType, nullable: bool) -> StoredColumn {
    StoredColumn {
        column_id: durable_id(&format!("88000000-0000-4000-8000-{serial:012}")),
        name: id(name),
        data_type,
        nullable,
    }
}

fn definition(name: &str, columns: Vec<StoredColumn>) -> TableDefinition {
    TableDefinition {
        name: id(name),
        primary_key_column_id: columns[0].column_id.clone(),
        columns,
    }
}

fn totals(sum: Option<i128>, count: i128, quantified: i128) -> Row {
    vec![
        Value::Int128(sum),
        Value::Int128(Some(count)),
        Value::Int128(Some(quantified)),
    ]
}

fn zone(segment: Option<&str>) -> Value {
    Value::Text(segment.map(str::to_owned))
}

fn group(segment: Option<&str>, sum: Option<i128>, count: i128, quantified: i128) -> Row {
    [vec![zone(segment)], totals(sum, count, quantified)].concat()
}

fn reading(key: i64, sensor: i64, units: Option<i64>) -> Row {
    vec![i(key), i(sensor), Value::Int64(units)]
}

fn request(cut: u64, operations: Vec<Mutation>) -> Request {
    Request {
        schema_versions: Default::default(),
        expected_commit: Some(DecimalU64::new(cut)),
        operations,
    }
}

fn assert_cut(store: &EngineStore, cut: u64, groups: &Bag, all: Row, projection: &Bag) {
    let global = Bag::from([(all, 1)]);
    for (view, expected) in [
        (GROUPED, groups),
        (GLOBAL, &global),
        (PROJECTED, projection),
    ] {
        let snapshot = store.database().snapshot_ref(view).unwrap();
        assert_eq!(snapshot.commit, cut);
        assert_eq!(snapshot.generation, 1);
        assert_eq!(snapshot.result.rows(), expected, "{view} at {cut}");
    }
}

#[test]
fn independent_sensor_challenge_preserves_exact_bags_and_rollback_across_reopen() {
    let temp = Temp::new();
    let root = temp.0.join("reviewer-case");
    let options = StoreOptions::default();
    let mut store = EngineStore::initialize(&root, durable_id(INSTANCE), options.clone()).unwrap();
    let producer = durable_id(PRODUCER);
    success(store.create_table(
        durable_id(SENSORS),
        definition(
            "sensors",
            vec![
                column(10, "id", DataType::Int64, false),
                column(11, "zone", DataType::Text, true),
            ],
        ),
    ));
    success(store.create_table(
        durable_id(READINGS),
        definition(
            "readings",
            vec![
                column(12, "id", DataType::Int64, false),
                column(13, "sensor_id", DataType::Int64, false),
                column(14, "units", DataType::Int64, true),
            ],
        ),
    ));
    for (view, name, sql) in [
        (GROUPED, "by_zone", GROUPED_SQL),
        (GLOBAL, "all_readings", GLOBAL_SQL),
        (PROJECTED, "reading_rows", PROJECTION_SQL),
    ] {
        success(store.register_view(durable_id(view), id(name), sql.into()));
    }
    success(store.register_producer(
        producer.clone(),
        RegistrationDefinition {
            label: "Synthetic challenge".into(),
        },
    ));
    assert_cut(&store, 6, &Bag::new(), totals(None, 0, 0), &Bag::new());

    success(store.submit(
        &producer,
        1,
        request(
            6,
            vec![
                insert(SENSORS, vec![i(1), t("Lichen")]),
                insert(SENSORS, vec![i(2), t("Quartz")]),
                insert(SENSORS, vec![i(3), zone(None)]),
                insert(READINGS, reading(11, 1, Some(8))),
                insert(READINGS, reading(12, 1, Some(8))),
                insert(READINGS, reading(13, 1, None)),
                insert(READINGS, reading(14, 2, None)),
                insert(READINGS, reading(15, 3, Some(0))),
                insert(READINGS, reading(16, 4, Some(9))),
            ],
        ),
    ));
    assert_cut(
        &store,
        7,
        &Bag::from([
            (group(None, Some(0), 1, 1), 1),
            (group(Some("Lichen"), Some(16), 3, 2), 1),
            (group(Some("Quartz"), None, 1, 0), 1),
        ]),
        totals(Some(16), 5, 3),
        &Bag::from([
            (vec![zone(None), i(0)], 1),
            (vec![t("Lichen"), i(8)], 2),
            (vec![t("Lichen"), Value::Int64(None)], 1),
            (vec![t("Quartz"), Value::Int64(None)], 1),
        ]),
    );

    success(store.submit(
        &producer,
        2,
        request(
            7,
            vec![
                insert(SENSORS, vec![i(4), t("Quartz")]),
                upsert(READINGS, reading(16, 4, Some(-3))),
                upsert(SENSORS, vec![i(1), t("Slate")]),
                upsert(READINGS, reading(12, 1, None)),
                delete(READINGS, 15),
                upsert(READINGS, reading(14, 2, Some(3))),
            ],
        ),
    ));
    let grouped = Bag::from([
        (group(Some("Quartz"), Some(0), 2, 2), 1),
        (group(Some("Slate"), Some(8), 3, 1), 1),
    ]);
    let projected = Bag::from([
        (vec![t("Quartz"), i(-3)], 1),
        (vec![t("Quartz"), i(3)], 1),
        (vec![t("Slate"), i(8)], 1),
        (vec![t("Slate"), Value::Int64(None)], 2),
    ]);
    assert_cut(&store, 8, &grouped, totals(Some(8), 5, 3), &projected);
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    oracle.set_timeout(Duration::from_secs(5));
    let checked = oracle.exchange(&json!({
        "tables": store.base_snapshot().unwrap(),
        "queries": [{"id": "zone", "sql": GROUPED_SQL, "types": ["text", "int128", "int128", "int128"]}],
    })).unwrap();
    assert_eq!(checked["outcome"], "ok", "{checked}");
    assert_eq!(checked["version"], "2.0.0");
    let oracle_bag: Bag = checked["results"][0]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                serde_json::from_value(row["values"].clone()).unwrap(),
                row["multiplicity"].as_str().unwrap().parse().unwrap(),
            )
        })
        .collect();
    assert_eq!(oracle_bag, grouped);

    let published = store.producer_status(&producer).unwrap();
    let refused = store.submit(
        &producer,
        3,
        request(
            8,
            vec![
                upsert(READINGS, reading(11, 1, Some(100))),
                insert(READINGS, reading(13, 1, Some(5))),
            ],
        ),
    );
    assert!(matches!(refused, CommitOutcome::Rejected(error) if error.code == "DUPLICATE_KEY"));
    assert_eq!(store.producer_status(&producer).unwrap(), published);
    assert_cut(&store, 8, &grouped, totals(Some(8), 5, 3), &projected);

    success(store.submit(
        &producer,
        3,
        request(
            8,
            vec![
                delete(SENSORS, 1),
                delete(SENSORS, 2),
                delete(SENSORS, 4),
                delete(READINGS, 11),
            ],
        ),
    ));
    assert_cut(&store, 9, &Bag::new(), totals(None, 0, 0), &Bag::new());
    let published = store.producer_status(&producer).unwrap();
    drop(store);
    let reopened = EngineStore::open(&root, options).unwrap();
    assert_cut(&reopened, 9, &Bag::new(), totals(None, 0, 0), &Bag::new());
    assert_eq!(reopened.producer_status(&producer).unwrap(), published);
}
