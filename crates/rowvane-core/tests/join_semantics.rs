use rowvane_core::{
    Row, Value,
    bag::Delta,
    limits::Limits,
    operators::{Arrangement, WorkBudget, join_delta},
    sql::{Join, JoinKind},
};
fn i(v: i64) -> Value {
    Value::Int64(Some(v))
}
fn t(v: &str) -> Value {
    Value::Text(Some(v.into()))
}
fn l(id: i64, key: Option<i64>, amount: i64) -> Row {
    vec![i(id), Value::Int64(key), i(amount)]
}
fn r(key: Option<i64>, segment: &str) -> Row {
    vec![Value::Int64(key), t(segment)]
}
fn d(rows: Vec<(Row, i128)>) -> Delta {
    let mut d = Delta::default();
    for (row, w) in rows {
        d.add(row, w).unwrap();
    }
    d
}
fn budget() -> WorkBudget {
    WorkBudget::new(&Limits::default())
}
fn empty() -> (Arrangement, Arrangement) {
    (
        Arrangement::new(1, 3).unwrap(),
        Arrangement::new(0, 2).unwrap(),
    )
}
fn join() -> Join {
    Join {
        left: 1,
        right: 3,
        kind: JoinKind::Inner,
    }
}
fn entries(delta: &Delta) -> Vec<(Row, i128)> {
    delta.iter().map(|(r, w)| (r.clone(), *w)).collect()
}

#[test]
fn one_correction_keeps_untouched_buckets_and_limits_skew_work() {
    let (left, _) = empty();
    let seed = d((1..=2_000)
        .map(|key| (l(key, Some(if key <= 1000 { 7 } else { key }), 5), 1))
        .collect());
    let old = left.apply(&seed, &mut budget()).unwrap();
    let old_row = l(531, Some(7), 5);
    let revised_row = l(531, Some(7), 8);
    let change = d(vec![(old_row.clone(), -1), (revised_row.clone(), 1)]);
    let cap = Limits {
        max_work: 300,
        ..Limits::default()
    };
    let new = old.apply(&change, &mut WorkBudget::new(&cap)).unwrap();
    assert_eq!(old.bucket(&i(7)).unwrap().rows().get(&old_row), Some(&1));
    assert_eq!(new.bucket(&i(7)).unwrap().rows().get(&old_row), None);
    assert_eq!(
        new.bucket(&i(7)).unwrap().rows().get(&revised_row),
        Some(&1)
    );
    assert_eq!(new.bucket(&i(7)).unwrap().rows().len(), 1_000);
    assert!(std::ptr::eq(
        old.bucket(&i(1300)).unwrap(),
        new.bucket(&i(1300)).unwrap()
    ));
}

#[test]
fn both_new_inputs_produce_the_new_new_match_and_weight_product() {
    let (left, right) = empty();
    let result = join_delta(
        &left,
        &right,
        &d(vec![(l(1, Some(7), 10), 2)]),
        &d(vec![(r(Some(7), "A"), 3)]),
        &join(),
        &mut budget(),
    )
    .unwrap();
    assert_eq!(
        entries(&result),
        vec![(vec![i(1), i(7), i(10), i(7), t("A")], 6)]
    );
}

#[test]
fn both_inputs_delete_one_old_match_exactly_once() {
    let (left, right) = empty();
    let dl = d(vec![(l(1, Some(7), 10), 1)]);
    let dr = d(vec![(r(Some(7), "A"), 1)]);
    let left = left.apply(&dl, &mut budget()).unwrap();
    let right = right.apply(&dr, &mut budget()).unwrap();
    let result = join_delta(
        &left,
        &right,
        &dl.scaled(-1).unwrap(),
        &dr.scaled(-1).unwrap(),
        &join(),
        &mut budget(),
    )
    .unwrap();
    assert_eq!(
        entries(&result),
        vec![(vec![i(1), i(7), i(10), i(7), t("A")], -1)]
    );
}

#[test]
fn simultaneous_amount_and_segment_change_has_no_mixed_cross_outputs() {
    let (left, right) = empty();
    let old_l = l(1, Some(7), 100);
    let old_r = r(Some(7), "A");
    let left = left
        .apply(&d(vec![(old_l.clone(), 1)]), &mut budget())
        .unwrap();
    let right = right
        .apply(&d(vec![(old_r.clone(), 1)]), &mut budget())
        .unwrap();
    let change = join_delta(
        &left,
        &right,
        &d(vec![(old_l, -1), (l(1, Some(7), 150), 1)]),
        &d(vec![(old_r, -1), (r(Some(7), "B"), 1)]),
        &join(),
        &mut budget(),
    )
    .unwrap();
    assert_eq!(
        entries(&change),
        vec![
            (vec![i(1), i(7), i(100), i(7), t("A")], -1),
            (vec![i(1), i(7), i(150), i(7), t("B")], 1)
        ]
    );
}

#[test]
fn null_keys_do_not_match_each_other() {
    let (left, right) = empty();
    let change = join_delta(
        &left,
        &right,
        &d(vec![(l(1, None, 10), 1)]),
        &d(vec![(r(None, "A"), 1)]),
        &join(),
        &mut budget(),
    )
    .unwrap();
    assert!(change.is_empty());
    let indexed = right
        .apply(&d(vec![(r(None, "A"), 1)]), &mut budget())
        .unwrap();
    assert!(indexed.bucket(&Value::Int64(None)).is_none());
}

#[test]
fn many_to_many_matches_and_key_movement_preserve_full_rows() {
    let (left, right) = empty();
    let dl = d(vec![(l(1, Some(7), 10), 1), (l(2, Some(7), 20), 1)]);
    let dr = d(vec![(r(Some(7), "A"), 1), (r(Some(7), "B"), 1)]);
    let all = join_delta(&left, &right, &dl, &dr, &join(), &mut budget()).unwrap();
    assert_eq!(
        entries(&all),
        vec![
            (vec![i(1), i(7), i(10), i(7), t("A")], 1),
            (vec![i(1), i(7), i(10), i(7), t("B")], 1),
            (vec![i(2), i(7), i(20), i(7), t("A")], 1),
            (vec![i(2), i(7), i(20), i(7), t("B")], 1)
        ]
    );
    let left = left
        .apply(&d(vec![(l(1, Some(7), 10), 1)]), &mut budget())
        .unwrap();
    let right = right
        .apply(
            &d(vec![(r(Some(7), "A"), 1), (r(Some(8), "B"), 1)]),
            &mut budget(),
        )
        .unwrap();
    let moved = join_delta(
        &left,
        &right,
        &d(vec![(l(1, Some(7), 10), -1), (l(1, Some(8), 10), 1)]),
        &Delta::default(),
        &join(),
        &mut budget(),
    )
    .unwrap();
    assert_eq!(
        entries(&moved),
        vec![
            (vec![i(1), i(7), i(10), i(7), t("A")], -1),
            (vec![i(1), i(8), i(10), i(8), t("B")], 1)
        ]
    );
}

#[test]
fn bucket_limit_invalid_retraction_and_fanout_failure_preserve_indexes() {
    let (left, right) = empty();
    let right = right
        .apply(&d(vec![(r(Some(7), "A"), 1)]), &mut budget())
        .unwrap();
    let before = right.clone();
    let mut tiny = WorkBudget::new(&Limits {
        max_join_bucket: 1,
        ..Limits::default()
    });
    assert_eq!(
        right
            .apply(&d(vec![(r(Some(7), "B"), 1)]), &mut tiny)
            .unwrap_err()
            .code,
        "JOIN_BUCKET_LIMIT"
    );
    assert_eq!(right, before);
    assert!(
        right
            .apply(&d(vec![(r(Some(7), "missing"), -1)]), &mut budget())
            .is_err()
    );
    assert_eq!(right, before);
    let mut tiny = WorkBudget::new(&Limits {
        max_work: 1,
        ..Limits::default()
    });
    assert_eq!(
        join_delta(
            &left,
            &right,
            &d(vec![(l(1, Some(7), 10), 1)]),
            &Delta::default(),
            &join(),
            &mut tiny
        )
        .unwrap_err()
        .code,
        "WORK_LIMIT"
    );
    assert_eq!(right, before);
}

#[test]
fn join_products_overflow_before_a_result_can_publish() {
    let (left, right) = empty();
    assert_eq!(
        join_delta(
            &left,
            &right,
            &d(vec![(l(1, Some(7), 10), i128::MAX)]),
            &d(vec![(r(Some(7), "A"), 2)]),
            &join(),
            &mut budget()
        )
        .unwrap_err()
        .code,
        "NUMERIC_OVERFLOW"
    );
}
