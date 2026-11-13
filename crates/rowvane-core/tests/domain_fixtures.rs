mod database_support;
use database_support::*;
use rowvane_core::{DataType, Value, database::Database, limits::Limits};

#[test]
fn inventory_movements_are_observations_and_negative_stock_is_valid() {
    let mut db = Database::new(Limits::default());
    db.create_table(
        ORDERS,
        id("movements"),
        schema(&[
            ("id", DataType::Int64, false),
            ("sku", DataType::Text, false),
            ("quantity", DataType::Int64, false),
        ]),
    )
    .unwrap();
    db.register_view(
        VIEW,
        id("stock"),
        "SELECT sku, SUM(quantity) AS stock FROM movements GROUP BY sku",
    )
    .unwrap();
    db.apply_batch(&batch(vec![
        insert(ORDERS, vec![i(1), t("A"), i(10)]),
        insert(ORDERS, vec![i(2), t("A"), i(-3)]),
    ]))
    .unwrap();
    db.apply_batch(&batch(vec![upsert(ORDERS, vec![i(2), t("A"), i(-4)])]))
        .unwrap();
    assert_eq!(
        db.snapshot(VIEW)
            .unwrap()
            .result
            .rows()
            .get(&vec![t("A"), Value::Int128(Some(6))]),
        Some(&1)
    );
    db.apply_batch(&batch(vec![delete(ORDERS, 1), delete(ORDERS, 2)]))
        .unwrap();
    assert!(db.snapshot(VIEW).unwrap().result.rows().is_empty());
    db.apply_batch(&batch(vec![insert(ORDERS, vec![i(3), t("A"), i(-2)])]))
        .unwrap();
    assert_eq!(
        db.snapshot(VIEW)
            .unwrap()
            .result
            .rows()
            .get(&vec![t("A"), Value::Int128(Some(-2))]),
        Some(&1)
    );
}

#[test]
fn service_request_counts_follow_filter_transitions_and_group_lifetime() {
    let mut db = Database::new(Limits::default());
    db.create_table(
        ORDERS,
        id("tickets"),
        schema(&[
            ("id", DataType::Int64, false),
            ("priority", DataType::Text, false),
            ("state", DataType::Text, false),
        ]),
    )
    .unwrap();
    db.register_view(
        VIEW,
        id("open_tickets"),
        "SELECT priority, COUNT(*) AS open_count FROM tickets WHERE state='open' GROUP BY priority",
    )
    .unwrap();
    db.apply_batch(&batch(vec![
        insert(ORDERS, vec![i(1), t("high"), t("open")]),
        insert(ORDERS, vec![i(2), t("low"), t("closed")]),
        insert(ORDERS, vec![i(3), t("high"), t("open")]),
    ]))
    .unwrap();
    let count = |priority: &str, n: i128| vec![t(priority), Value::Int128(Some(n))];
    assert_eq!(
        db.snapshot(VIEW)
            .unwrap()
            .result
            .rows()
            .get(&count("high", 2)),
        Some(&1)
    );
    db.apply_batch(&batch(vec![
        upsert(ORDERS, vec![i(2), t("low"), t("open")]),
        delete(ORDERS, 1),
    ]))
    .unwrap();
    assert_eq!(
        db.snapshot(VIEW)
            .unwrap()
            .result
            .rows()
            .get(&count("high", 1)),
        Some(&1)
    );
    db.apply_batch(&batch(vec![upsert(
        ORDERS,
        vec![i(3), t("high"), t("closed")],
    )]))
    .unwrap();
    let result = db.snapshot(VIEW).unwrap();
    assert_eq!(result.result.rows().len(), 1);
    assert_eq!(result.result.rows().get(&count("low", 1)), Some(&1));
}
