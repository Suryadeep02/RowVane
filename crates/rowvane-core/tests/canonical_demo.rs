mod database_support;
use database_support::*;
use rowvane_core::{
    DataType, Row, Value,
    database::{Database, TraceRecord},
    limits::Limits,
};
fn aggregate(segment: &str, sum: i128, count: i128, priced: i128) -> (Row, i128) {
    (
        vec![
            t(segment),
            Value::Int128(Some(sum)),
            Value::Int128(Some(count)),
            Value::Int128(Some(priced)),
        ],
        1,
    )
}

#[test]
fn complete_s0_to_s5_story_matches_hand_computed_results_after_every_batch() {
    let mut db = orders(Limits::default());
    customers(&mut db);
    db.register_view(VIEW, id("revenue"), REVENUE).unwrap();
    seed_demo(&mut db);
    let states = vec![
        (
            None,
            vec![
                aggregate("Business", 20000, 2, 1),
                aggregate("Retail", 20000, 3, 3),
            ],
        ),
        (
            Some(batch(vec![upsert(ORDERS, order(102, 1, Some(4500)))])),
            vec![
                aggregate("Business", 20000, 2, 1),
                aggregate("Retail", 21500, 3, 3),
            ],
        ),
        (
            Some(batch(vec![upsert(CUSTOMERS, vec![i(1), t("Business")])])),
            vec![
                aggregate("Business", 36500, 4, 3),
                aggregate("Retail", 5000, 1, 1),
            ],
        ),
        (
            Some(batch(vec![delete(ORDERS, 103)])),
            vec![
                aggregate("Business", 16500, 3, 2),
                aggregate("Retail", 5000, 1, 1),
            ],
        ),
        (
            Some(batch(vec![
                upsert(CUSTOMERS, vec![i(3), t("Business")]),
                upsert(ORDERS, order(104, 3, Some(6000))),
            ])),
            vec![aggregate("Business", 22500, 4, 3)],
        ),
        (
            Some(batch(vec![insert(CUSTOMERS, vec![i(99), t("Business")])])),
            vec![aggregate("Business", 29500, 5, 4)],
        ),
    ];
    for (index, (batch, want)) in states.into_iter().enumerate() {
        if let Some(batch) = batch {
            db.apply_batch(&batch).unwrap();
        }
        let snapshot = db.snapshot(VIEW).unwrap();
        let actual: Vec<_> = snapshot
            .result
            .rows()
            .iter()
            .map(|(r, w)| (r.clone(), *w))
            .collect();
        assert_eq!(actual, want, "S{index}");
        assert_eq!(snapshot.commit, db.commit());
    }
}

#[test]
fn recorded_trace_observes_the_actual_join_terms_and_aggregate_deltas() {
    let mut db = orders(Limits::default());
    customers(&mut db);
    db.register_view(VIEW, id("revenue"), REVENUE).unwrap();
    seed_demo(&mut db);
    let correction = batch(vec![upsert(ORDERS, order(102, 1, Some(4500)))]);
    let (candidate, trace) = db.prepare_recorded(&correction).unwrap();
    assert_eq!(
        candidate.receipt(),
        db.prepare(&correction).unwrap().receipt()
    );
    assert_eq!(trace.omitted_records.get(), 0);
    assert!(trace.records.iter().any(|record| matches!(record,
        TraceRecord::SourceChange { table_id, before: Some(before), after: Some(after), .. }
        if table_id == ORDERS && before[2] == i(3000) && after[2] == i(4500)
    )));
    for (weight, amount) in [(-1, 3000), (1, 4500)] {
        assert!(trace.records.iter().any(|record| matches!(record,
            TraceRecord::RowDelta { view_id, operator: "join", row, weight: observed }
            if view_id == VIEW && *observed == weight && row[2] == i(amount)
        )));
    }
    for (weight, total) in [(-1, 20000), (1, 21500)] {
        assert!(trace.records.iter().any(|record| matches!(record,
            TraceRecord::RowDelta { view_id, operator: "aggregate", row, weight: observed }
            if view_id == VIEW && *observed == weight && row[0] == t("Retail") && row[1] == Value::Int128(Some(total))
        )));
    }
    db.publish(candidate).unwrap();
    let (candidate, trace) = db
        .prepare_recorded(&batch(vec![upsert(CUSTOMERS, vec![i(1), t("Business")])]))
        .unwrap();
    let original_left_probes = trace.records.iter().filter(|record| matches!(record,
        TraceRecord::JoinProbe { view_id, arrangement: "old_left", key, matched_distinct_rows }
        if view_id == VIEW && *key == i(1) && matched_distinct_rows.get() == 2
    )).count();
    assert_eq!(original_left_probes, 2);
    db.publish(candidate).unwrap();
    db.apply_batch(&batch(vec![delete(ORDERS, 103)])).unwrap();
    let (candidate, trace) = db
        .prepare_recorded(&batch(vec![
            upsert(CUSTOMERS, vec![i(3), t("Business")]),
            upsert(ORDERS, order(104, 3, Some(6000))),
        ]))
        .unwrap();
    assert!(trace.records.iter().any(|record| matches!(record,
        TraceRecord::JoinProbe { arrangement: "delta_right", key, matched_distinct_rows, .. }
        if *key == i(3) && matched_distinct_rows.get() == 2
    )));
    db.publish(candidate).unwrap();
    let snapshot = db.snapshot(VIEW).unwrap();
    assert_eq!(snapshot.result.rows().len(), 1);
    assert!(
        snapshot
            .result
            .rows()
            .contains_key(&aggregate("Business", 22500, 4, 3).0)
    );
}

#[test]
fn recorded_trace_truncates_without_rejecting_or_changing_the_candidate() {
    let mut db = orders(Limits::default());
    customers(&mut db);
    db.register_view(VIEW, id("revenue"), REVENUE).unwrap();
    let operations = (1..=300)
        .map(|key| insert(ORDERS, order(key, 1, Some(1))))
        .collect();
    let batch = batch(operations);
    let (candidate, trace) = db.prepare_recorded(&batch).unwrap();
    assert_eq!(candidate.receipt(), db.prepare(&batch).unwrap().receipt());
    assert!(trace.records.len() <= 48);
    assert!(trace.omitted_records.get() > 0);
    assert!(serde_json::to_vec(&trace).unwrap().len() <= 65_536);
    db.publish(candidate).unwrap();
    assert!(db.snapshot(VIEW).unwrap().result.rows().is_empty());
}

#[test]
fn recorded_trace_count_limit_omits_additional_small_records() {
    let mut db = Database::new(Limits::default());
    db.create_table(
        ORDERS,
        id("keys"),
        schema(&[("id", DataType::Int64, false)]),
    )
    .unwrap();
    let operations = (1..=49).map(|key| insert(ORDERS, vec![i(key)])).collect();
    let (_, trace) = db.prepare_recorded(&batch(operations)).unwrap();
    assert_eq!(trace.records.len(), 48);
    assert_eq!(trace.omitted_records.get(), 1);
}

#[test]
fn recorded_trace_byte_limit_can_omit_a_single_large_record() {
    let mut db = orders(Limits::default());
    customers(&mut db);
    let large = "\u{1}".repeat(16_384);
    let batch = batch(vec![insert(CUSTOMERS, vec![i(1), t(&large)])]);
    let (candidate, trace) = db.prepare_recorded(&batch).unwrap();
    assert_eq!(candidate.receipt(), db.prepare(&batch).unwrap().receipt());
    assert!(trace.records.is_empty());
    assert_eq!(trace.omitted_records.get(), 1);
    db.publish(candidate).unwrap();
}
