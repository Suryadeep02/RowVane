mod database_support;
mod oracle_support;

use database_support::*;
use rowvane_core::{DataType, Row, Value, database::Database, limits::Limits};
use serde_json::json;
use std::collections::BTreeMap;

fn revenue(
    segment: &str,
    total: Option<i128>,
    order_count: i128,
    priced_count: i128,
) -> (Row, i128) {
    (
        vec![
            t(segment),
            Value::Int128(total),
            Value::Int128(Some(order_count)),
            Value::Int128(Some(priced_count)),
        ],
        1,
    )
}

fn verify_oracle(db: &Database, oracle: &mut oracle_support::OracleClient) {
    let checked = oracle.exchange(&json!({
        "tables": db.base_snapshot().unwrap(),
        "queries": [{"id": "revenue", "sql": REVENUE, "types": ["text", "int128", "int128", "int128"]}],
    })).unwrap();
    assert_eq!(checked["outcome"], "ok", "{checked}");
    let expected: BTreeMap<Row, i128> = checked["results"][0]["rows"]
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
    assert_eq!(db.snapshot_ref(VIEW).unwrap().result.rows(), &expected);
}

#[test]
fn the_explicit_build_materializes_loaded_rows_and_maintains_later_retractions() {
    let mut db = orders(Limits::default());
    customers(&mut db);
    seed_demo(&mut db);
    let before = db.commit();
    assert_eq!(
        db.register_view(VIEW, id("revenue"), REVENUE)
            .unwrap_err()
            .code,
        "VIEW_REQUIRES_EMPTY_INPUT"
    );
    assert_eq!(
        db.build_view(VIEW, id("revenue"), REVENUE, Some(before - 1))
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    assert_eq!(db.commit(), before);

    let built = db
        .build_view(VIEW, id("revenue"), REVENUE, Some(before))
        .unwrap();
    assert_eq!(built.commit, before + 1);
    assert_eq!(built.generation, 1);
    assert_eq!(
        db.register_view(VIEW, id("revenue"), REVENUE)
            .unwrap_err()
            .code,
        "CATALOG_CONFLICT"
    );
    assert_eq!(db.commit(), built.commit);
    assert_eq!(
        db.snapshot_ref(VIEW).unwrap().result.rows(),
        &BTreeMap::from([
            revenue("Business", Some(20000), 2, 1),
            revenue("Retail", Some(20000), 3, 3),
        ])
    );
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    oracle.set_timeout(std::time::Duration::from_secs(5));
    verify_oracle(&db, &mut oracle);

    db.apply_batch(&batch(vec![delete(ORDERS, 103)])).unwrap();
    assert_eq!(
        db.snapshot_ref(VIEW).unwrap().result.rows(),
        &BTreeMap::from([
            revenue("Business", None, 1, 0),
            revenue("Retail", Some(20000), 3, 3),
        ])
    );
    verify_oracle(&db, &mut oracle);
}

#[test]
fn replacing_a_loaded_build_does_not_create_a_stage_a_registration_receipt() {
    let mut db = orders(Limits::default());
    let original = "SELECT amount_minor FROM orders";
    let replacement = "SELECT COUNT(*) AS total FROM orders";
    db.apply_batch(&batch(vec![insert(ORDERS, order(1, 1, None))]))
        .unwrap();
    let built = db.build_view(VIEW, id("amounts"), original, None).unwrap();
    db.replace_view(VIEW, built.generation, replacement, None)
        .unwrap();
    let snapshot = db.snapshot(VIEW).unwrap();
    for sql in [original, replacement] {
        assert_eq!(
            db.register_view(VIEW, id("amounts"), sql).unwrap_err().code,
            "CATALOG_CONFLICT"
        );
    }
    assert_eq!(db.snapshot(VIEW).unwrap(), snapshot);
}

#[test]
fn replacement_switches_schema_and_results_together_and_preserves_the_creation_receipt() {
    let mut db = orders(Limits::default());
    const ORIGINAL: &str = "SELECT amount_minor FROM orders";
    const REPLACEMENT: &str = "SELECT COUNT(*) AS total FROM orders";
    let created = db.register_view(VIEW, id("amounts"), ORIGINAL).unwrap();
    db.apply_batch(&batch(vec![
        insert(ORDERS, order(1, 1, Some(17))),
        insert(ORDERS, order(2, 1, Some(17))),
        insert(ORDERS, order(3, 1, None)),
    ]))
    .unwrap();
    let old = db.snapshot(VIEW).unwrap();
    let replaced = db
        .replace_view(VIEW, 1, REPLACEMENT, Some(old.commit))
        .unwrap();
    assert_eq!(replaced.commit, old.commit + 1);
    assert_eq!(replaced.generation, 2);
    let current = db.snapshot(VIEW).unwrap();
    assert_eq!(current.commit, replaced.commit);
    assert_eq!(current.generation, 2);
    assert_eq!(current.columns[0].data_type, DataType::Int128);
    assert_eq!(
        current.result.rows(),
        &BTreeMap::from([(vec![Value::Int128(Some(3))], 1)])
    );
    assert_eq!(old.generation, 1);
    assert_eq!(old.columns[0].data_type, DataType::Int64);
    assert_eq!(
        old.result.rows(),
        &BTreeMap::from([(vec![i(17)], 2), (vec![Value::Int64(None)], 1)])
    );
    assert_eq!(
        db.replace_view(VIEW, 1, "unsupported draft", None)
            .unwrap_err()
            .code,
        "VIEW_GENERATION_STALE"
    );
    assert_eq!(
        db.register_view(VIEW, id("amounts"), ORIGINAL).unwrap(),
        created
    );
    assert_eq!(
        db.register_view(VIEW, id("amounts"), REPLACEMENT)
            .unwrap_err()
            .code,
        "CATALOG_CONFLICT"
    );
    assert_eq!(
        db.replace_view(VIEW, 2, ORIGINAL, Some(old.commit))
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    assert_eq!(
        db.replace_view(VIEW, 2, "SELECT absent FROM orders", None)
            .unwrap_err()
            .code,
        "UNKNOWN_COLUMN"
    );
    assert_eq!(db.snapshot(VIEW).unwrap(), current);
    db.apply_batch(&batch(vec![delete(ORDERS, 1)])).unwrap();
    let maintained = db.snapshot(VIEW).unwrap();
    assert_eq!(maintained.generation, 2);
    assert_eq!(
        maintained.result.rows(),
        &BTreeMap::from([(vec![Value::Int128(Some(2))], 1)])
    );
    assert_eq!(
        old.result.rows(),
        &BTreeMap::from([(vec![i(17)], 2), (vec![Value::Int64(None)], 1)])
    );
}

#[test]
fn over_budget_build_and_replacement_preserve_the_published_root() {
    let limits = Limits {
        max_join_bucket: 1,
        ..Limits::default()
    };
    let mut db = orders(limits);
    customers(&mut db);
    db.register_view(VIEW, id("total"), "SELECT COUNT(*) AS total FROM orders")
        .unwrap();
    db.apply_batch(&batch(vec![
        insert(CUSTOMERS, vec![i(1), t("Business")]),
        insert(ORDERS, order(1, 1, Some(5))),
        insert(ORDERS, order(2, 1, Some(5))),
    ]))
    .unwrap();
    let original = db.snapshot(VIEW).unwrap();
    assert_eq!(
        db.build_view(VIEW2, id("revenue"), REVENUE, None)
            .unwrap_err()
            .code,
        "JOIN_BUCKET_LIMIT"
    );
    assert_eq!(db.snapshot(VIEW2).unwrap_err().code, "UNKNOWN_VIEW");
    assert_eq!(
        db.replace_view(VIEW, 1, REVENUE, None).unwrap_err().code,
        "JOIN_BUCKET_LIMIT"
    );
    assert_eq!(db.snapshot(VIEW).unwrap(), original);
    assert_eq!(db.commit(), original.commit);
}
