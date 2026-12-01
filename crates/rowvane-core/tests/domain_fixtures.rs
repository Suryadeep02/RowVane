mod database_support;
use database_support::*;
use rowvane_core::{DataType, Value, database::Database, limits::Limits};
use std::collections::BTreeMap;

#[test]
fn current_dimension_restatement_and_at_sale_attribution_hold_at_the_same_cut() {
    let mut db = Database::new(Limits::default());
    customers(&mut db);
    db.create_table(
        ORDERS,
        id("orders"),
        schema(&[
            ("id", DataType::Int64, false),
            ("customer_id", DataType::Int64, false),
            ("amount_minor", DataType::Int64, false),
            ("segment_at_sale", DataType::Text, false),
        ]),
    )
    .unwrap();
    db.register_view(VIEW, id("current_revenue"),
        "SELECT c.segment, SUM(o.amount_minor) AS total FROM orders o JOIN customers c ON o.customer_id=c.id GROUP BY c.segment",
    ).unwrap();
    db.register_view(
        VIEW2,
        id("at_sale_revenue"),
        "SELECT segment_at_sale, SUM(amount_minor) AS total FROM orders GROUP BY segment_at_sale",
    )
    .unwrap();
    db.apply_batch(&batch(vec![
        insert(CUSTOMERS, vec![i(1), t("Retail")]),
        insert(ORDERS, vec![i(1), i(1), i(100), t("Retail")]),
    ]))
    .unwrap();
    let attributed = |segment| BTreeMap::from([(vec![t(segment), Value::Int128(Some(100))], 1)]);
    for engine_view in [VIEW, VIEW2] {
        assert_eq!(
            db.snapshot(engine_view).unwrap().result.rows(),
            &attributed("Retail")
        );
    }
    db.apply_batch(&batch(vec![upsert(CUSTOMERS, vec![i(1), t("Enterprise")])]))
        .unwrap();
    let current = db.snapshot(VIEW).unwrap();
    let at_sale = db.snapshot(VIEW2).unwrap();
    assert_eq!(current.commit, at_sale.commit);
    assert_eq!(current.result.rows(), &attributed("Enterprise"));
    assert_eq!(at_sale.result.rows(), &attributed("Retail"));
}

#[test]
fn unmatched_order_remains_in_the_base_across_join_appearance_and_retraction() {
    let mut db = orders(Limits::default());
    customers(&mut db);
    db.register_view(VIEW, id("revenue"), REVENUE).unwrap();
    db.apply_batch(&batch(vec![insert(ORDERS, order(101, 7, Some(100)))]))
        .unwrap();
    assert_eq!(db.table_rows(ORDERS).unwrap().len(), 1);
    assert!(db.snapshot(VIEW).unwrap().result.rows().is_empty());
    db.apply_batch(&batch(vec![insert(CUSTOMERS, vec![i(7), t("Retail")])]))
        .unwrap();
    assert_eq!(
        db.snapshot(VIEW).unwrap().result.rows(),
        &BTreeMap::from([(
            vec![
                t("Retail"),
                Value::Int128(Some(100)),
                Value::Int128(Some(1)),
                Value::Int128(Some(1))
            ],
            1,
        )])
    );
    db.apply_batch(&batch(vec![delete(CUSTOMERS, 7)])).unwrap();
    assert_eq!(
        db.table_rows(ORDERS).unwrap().get(&i(101)),
        Some(&order(101, 7, Some(100)))
    );
    assert!(db.snapshot(VIEW).unwrap().result.rows().is_empty());
}

#[test]
fn refunds_are_facts_and_cancelled_rows_retract_from_the_filtered_result() {
    let mut db = Database::new(Limits::default());
    db.create_table(
        ORDERS,
        id("adjustments"),
        schema(&[
            ("id", DataType::Int64, false),
            ("amount", DataType::Int64, false),
            ("state", DataType::Text, false),
        ]),
    )
    .unwrap();
    db.register_view(
        VIEW,
        id("active_total"),
        "SELECT SUM(amount) AS total, COUNT(*) AS n FROM adjustments WHERE state='active'",
    )
    .unwrap();
    let steps = [
        (insert(ORDERS, vec![i(1), i(100), t("active")]), 100, 1),
        (upsert(ORDERS, vec![i(1), i(80), t("active")]), 80, 1),
        (insert(ORDERS, vec![i(2), i(-20), t("active")]), 60, 2),
        (upsert(ORDERS, vec![i(1), i(80), t("cancelled")]), -20, 1),
    ];
    for (operation, total, count) in steps {
        db.apply_batch(&batch(vec![operation])).unwrap();
        assert_eq!(
            db.snapshot(VIEW).unwrap().result.rows(),
            &BTreeMap::from([(
                vec![Value::Int128(Some(total)), Value::Int128(Some(count))],
                1,
            )])
        );
    }
    assert_eq!(
        db.table_rows(ORDERS).unwrap().get(&i(1)),
        Some(&vec![i(1), i(80), t("cancelled")])
    );
}

#[test]
fn fixed_unit_amounts_remain_separate_by_currency() {
    let mut db = Database::new(Limits::default());
    db.create_table(
        ORDERS,
        id("payments"),
        schema(&[
            ("id", DataType::Int64, false),
            ("currency", DataType::Text, false),
            ("amount_minor", DataType::Int64, true),
        ]),
    )
    .unwrap();
    db.register_view(
        VIEW,
        id("currency_totals"),
        "SELECT currency, SUM(amount_minor) AS total FROM payments GROUP BY currency",
    )
    .unwrap();
    db.apply_batch(&batch(vec![
        insert(ORDERS, vec![i(1), t("INR"), i(200)]),
        insert(ORDERS, vec![i(2), t("USD"), i(100)]),
        insert(ORDERS, vec![i(3), t("USD"), i(50)]),
    ]))
    .unwrap();
    assert_eq!(
        db.snapshot(VIEW).unwrap().result.rows(),
        &BTreeMap::from([
            (vec![t("INR"), Value::Int128(Some(200))], 1),
            (vec![t("USD"), Value::Int128(Some(150))], 1),
        ])
    );
}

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
