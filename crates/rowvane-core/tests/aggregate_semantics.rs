mod common;
use rowvane_core::{
    Row, Value,
    bag::{Delta, Relation},
    limits::Limits,
    operators::{AggregateState, WorkBudget},
    sql::{Plan, bind},
};

fn i(v: i128) -> Value {
    Value::Int128(Some(v))
}
fn n() -> Value {
    Value::Int128(None)
}

#[test]
fn one_group_changes_under_a_budget_smaller_than_the_group_count() {
    let plan = bind(
        "SELECT id, SUM(amount) AS total FROM orders GROUP BY id",
        &common::catalog(),
    )
    .unwrap();
    let dimensions = delta(
        (1..=1_000)
            .map(|key| (row(key, None, Some(5)), 1))
            .collect(),
    );
    let before = AggregateState::new(&plan)
        .unwrap()
        .apply(&dimensions, &plan, &mut WorkBudget::new(&Limits::default()))
        .unwrap()
        .0;
    let correction = delta(vec![
        (row(531, None, Some(5)), -1),
        (row(531, None, None), 1),
    ]);
    let limits = Limits {
        max_work: 300,
        ..Limits::default()
    };
    let (after, changed) = before
        .apply(&correction, &plan, &mut WorkBudget::new(&limits))
        .unwrap();
    let previous = before.initial_result(&plan).unwrap();
    assert_eq!(
        previous.rows().get(&vec![Value::Int64(Some(531)), i(5)]),
        Some(&1)
    );
    assert_eq!(
        previous.apply(&changed).unwrap(),
        after.initial_result(&plan).unwrap()
    );
    assert_eq!(
        after
            .initial_result(&plan)
            .unwrap()
            .rows()
            .get(&vec![Value::Int64(Some(531)), n()]),
        Some(&1)
    );
    assert_eq!(changed.len(), 2);
}

#[test]
fn integer_average_rounds_half_to_even_at_six_places() {
    let p = bind("SELECT AVG(amount) AS mean FROM orders", &common::catalog()).unwrap();
    let limits = Limits::default();
    let expected = |value| {
        serde_json::from_value::<Value>(serde_json::json!({
            "type": "decimal(38,6)", "value": value,
        }))
        .unwrap()
    };
    assert_eq!(
        entries(&AggregateState::new(&p).unwrap().initial_result(&p).unwrap()),
        vec![(vec![expected(None)], 1)]
    );
    for (amount, mean) in [
        (1, "0.007812"),
        (3, "0.023438"),
        (-1, "-0.007812"),
        (-3, "-0.023438"),
    ] {
        let mut state = AggregateState::new(&p).unwrap();
        let mut result = state.initial_result(&p).unwrap();
        advance(
            &mut state,
            &mut result,
            &delta(vec![
                (row(1, None, Some(0)), 127),
                (row(2, None, Some(amount)), 1),
                (row(3, None, None), 1),
            ]),
            &p,
        );
        assert_eq!(entries(&result), vec![(vec![expected(Some(mean))], 1)]);
        let (_, changes) = state
            .apply(
                &delta(vec![(row(2, None, Some(amount)), -1)]),
                &p,
                &mut WorkBudget::new(&limits),
            )
            .unwrap();
        assert_eq!(
            entries(&result.apply(&changes).unwrap()),
            vec![(vec![expected(Some("0.000000"))], 1)]
        );
    }
}

#[test]
fn decimal_average_and_sum_use_exact_weighted_arithmetic() {
    use rowvane_core::{DataType, Schema, types::DecimalType};
    let mut catalog = common::catalog();
    let orders = catalog
        .tables
        .values_mut()
        .find(|table| table.name.as_str() == "orders")
        .unwrap();
    let mut columns = orders.schema.columns().to_vec();
    let kind = DecimalType::new(28, 0).unwrap();
    columns[2].data_type = DataType::Decimal(kind);
    orders.schema = Schema::new(columns, 0).unwrap();
    let mut amount = row(1, None, None);
    let max = 10i128.pow(28) - 1;
    amount[2] = Value::Decimal(kind, Some(max));
    let very_wide = delta(vec![(amount.clone(), 10i128.pow(25))]);
    let limits = Limits::default();
    let avg = bind("SELECT AVG(amount) AS mean FROM orders", &catalog).unwrap();
    let mut state = AggregateState::new(&avg).unwrap();
    let mut result = state.initial_result(&avg).unwrap();
    advance(&mut state, &mut result, &very_wide, &avg);
    let mean_type = DecimalType::new(38, 6).unwrap();
    let mean = Value::Decimal(mean_type, Some(max * 1_000_000));
    assert_eq!(entries(&result), vec![(vec![mean], 1)]);
    let mut negative = amount.clone();
    negative[0] = Value::Int64(Some(2));
    negative[2] = Value::Decimal(kind, Some(-max));
    let cancellation = delta(vec![(negative.clone(), 10i128.pow(25))]);
    let mut budget = WorkBudget::new(&limits);
    state.apply(&cancellation, &avg, &mut budget).unwrap();
    for (limited, code) in [
        (
            Limits {
                max_work: budget.used() - 1,
                ..limits.clone()
            },
            "WORK_LIMIT",
        ),
        (
            Limits {
                max_staged_bytes: budget.staged_bytes() - 1,
                ..limits.clone()
            },
            "MEMORY_LIMIT",
        ),
    ] {
        let error = state
            .apply(&cancellation, &avg, &mut WorkBudget::new(&limited))
            .unwrap_err();
        assert_eq!(error.code, code);
    }
    advance(&mut state, &mut result, &cancellation, &avg);
    assert_eq!(
        entries(&result),
        vec![(vec![Value::Decimal(mean_type, Some(0))], 1)]
    );
    advance(
        &mut state,
        &mut result,
        &delta(vec![
            (amount.clone(), -10i128.pow(25)),
            (negative, -10i128.pow(25)),
        ]),
        &avg,
    );
    assert_eq!(
        entries(&result),
        vec![(vec![Value::Decimal(mean_type, None)], 1)]
    );
    let sum = bind("SELECT SUM(amount) AS total FROM orders", &catalog).unwrap();
    let state = AggregateState::new(&sum).unwrap();
    assert_eq!(
        state
            .apply(&very_wide, &sum, &mut WorkBudget::new(&limits))
            .unwrap_err()
            .code,
        "NUMERIC_OVERFLOW"
    );
    let mut result = state.initial_result(&sum).unwrap();
    let mut state = state;
    advance(
        &mut state,
        &mut result,
        &delta(vec![(amount.clone(), 2)]),
        &sum,
    );
    let total_type = DecimalType::new(38, 0).unwrap();
    assert_eq!(
        entries(&result),
        vec![(vec![Value::Decimal(total_type, Some(max * 2))], 1)]
    );
    advance(&mut state, &mut result, &delta(vec![(amount, -2)]), &sum);
    assert_eq!(
        entries(&result),
        vec![(vec![Value::Decimal(total_type, None)], 1)]
    );
}
fn key(v: Option<i64>) -> Value {
    Value::Int64(v)
}
fn row(id: i64, group: Option<i64>, amount: Option<i64>) -> Row {
    vec![
        key(Some(id)),
        key(group),
        key(amount),
        Value::Bool(Some(true)),
    ]
}
fn delta(rows: Vec<(Row, i128)>) -> Delta {
    let mut d = Delta::default();
    for (r, w) in rows {
        d.add(r, w).unwrap();
    }
    d
}
fn plan(grouped: bool) -> Plan {
    bind(if grouped {"SELECT customer_id, COUNT(*) AS n, COUNT(amount) AS priced, SUM(amount) AS total FROM orders GROUP BY customer_id"}
        else {"SELECT COUNT(*) AS n, COUNT(amount) AS priced, SUM(amount) AS total FROM orders"},&common::catalog()).unwrap()
}
fn advance(state: &mut AggregateState, result: &mut Relation, d: &Delta, p: &Plan) {
    let (next, change) = state
        .apply(d, p, &mut WorkBudget::new(&Limits::default()))
        .unwrap();
    *result = result.apply(&change).unwrap();
    *state = next;
}
fn entries(result: &Relation) -> Vec<(Row, i128)> {
    result.rows().iter().map(|(r, w)| (r.clone(), *w)).collect()
}

#[test]
fn empty_global_aggregate_is_one_row_while_empty_grouped_result_is_absent() {
    let p = plan(false);
    let state = AggregateState::new(&p).unwrap();
    assert_eq!(
        entries(&state.initial_result(&p).unwrap()),
        vec![(vec![i(0), i(0), n()], 1)]
    );
    let p = plan(true);
    let state = AggregateState::new(&p).unwrap();
    assert!(state.initial_result(&p).unwrap().rows().is_empty());
}

#[test]
fn counted_value_costs_include_retained_entries_even_for_a_duplicate() {
    let p = bind(
        "SELECT MIN(amount) AS low, MAX(amount) AS high, COUNT(DISTINCT amount) AS n FROM orders",
        &common::catalog(),
    )
    .unwrap();
    let limits = Limits::default();
    let mut observations = Vec::new();
    for distinct in [1, 8, 32] {
        let seed = delta(
            (0..distinct)
                .map(|value| (row(value, None, Some(value)), 1))
                .collect(),
        );
        let (state, _) = AggregateState::new(&p)
            .unwrap()
            .apply(&seed, &p, &mut WorkBudget::new(&limits))
            .unwrap();
        let mut budget = WorkBudget::new(&limits);
        let (_, change) = state
            .apply(
                &delta(vec![(row(1_000, None, Some(0)), 1)]),
                &p,
                &mut budget,
            )
            .unwrap();
        assert!(change.is_empty());
        assert!(budget.used() >= 3 * distinct as u64);
        observations.push((3 * distinct, budget.used(), budget.staged_bytes()));
    }
    assert!(
        observations
            .windows(2)
            .all(|pair| pair[0].1 < pair[1].1 && pair[0].2 < pair[1].2)
    );
    eprintln!("retained counted entries, duplicate-update work and staged bytes: {observations:?}");
}

#[test]
fn stateful_distinct_and_counted_values_refuse_incompatible_operator_paths() {
    let catalog = common::catalog();
    let min_sql = "SELECT MIN(amount) AS low FROM orders";
    let first = bind(min_sql, &catalog).unwrap();
    let limits = Limits::default();
    let input = delta(vec![
        (row(1, Some(7), Some(42)), 1),
        (row(2, Some(7), Some(42)), 1),
    ]);
    let (state, _) = AggregateState::new(&first)
        .unwrap()
        .apply(&input, &first, &mut WorkBudget::new(&limits))
        .unwrap();
    let mut different = catalog.clone();
    let orders = different
        .tables
        .values_mut()
        .find(|table| table.name.as_str() == "orders")
        .unwrap();
    let mut columns = orders.schema.columns().to_vec();
    columns[2].data_type = rowvane_core::DataType::Text;
    orders.schema = rowvane_core::Schema::new(columns, 0).unwrap();
    let second = bind(min_sql, &different).unwrap();
    assert_eq!(
        state.initial_result(&second).unwrap_err().code,
        "INVALID_PLAN"
    );
    let distinct = bind("SELECT DISTINCT amount FROM orders", &catalog).unwrap();
    assert_eq!(
        rowvane_core::operators::project(&input, &distinct, &mut WorkBudget::new(&limits))
            .unwrap_err()
            .code,
        "INVALID_PLAN"
    );
}

#[test]
fn projected_distinct_limit_refuses_a_whole_batch() {
    use rowvane_core::{
        Identifier,
        database::{Batch, Database, Mutation},
    };
    let table = "c3d9ee0d-d97d-47e5-8e0d-9116c29de6b0";
    let view = "1d48fd88-e19b-473f-b78a-3f26d1fe174e";
    let name = |text| Identifier::new(text, false).unwrap();
    let mut db = Database::new(Limits {
        max_groups: 1,
        ..Limits::default()
    });
    db.create_table(
        table,
        name("orders"),
        common::catalog().tables[&name("orders")].schema.clone(),
    )
    .unwrap();
    db.register_view(
        view,
        name("customers"),
        "SELECT DISTINCT customer_id FROM orders",
    )
    .unwrap();
    let insert = |key, customer, amount| Mutation::Insert {
        table_id: table.into(),
        row: row(key, Some(customer), Some(amount)),
    };
    let remove = |key| Mutation::Delete {
        table_id: table.into(),
        key: Value::Int64(Some(key)),
    };
    db.apply_batch(&Batch {
        operations: vec![insert(1, 7, 20), insert(2, 7, 25)],
        expected_commit: None,
    })
    .unwrap();
    let before = db.base_snapshot().unwrap();
    let result = db.snapshot(view).unwrap();
    assert_eq!(
        db.apply_batch(&Batch {
            operations: vec![remove(1), insert(3, 9, 10)],
            expected_commit: Some(result.commit)
        })
        .unwrap_err()
        .code,
        "GROUP_LIMIT"
    );
    assert_eq!(db.base_snapshot().unwrap(), before);
    assert_eq!(db.snapshot(view).unwrap(), result);
    db.apply_batch(&Batch {
        operations: vec![remove(1), remove(2), insert(3, 9, 10)],
        expected_commit: Some(result.commit),
    })
    .unwrap();
    assert_eq!(
        entries(&db.snapshot(view).unwrap().result),
        vec![(vec![key(Some(9))], 1)]
    );
}

#[test]
fn null_zero_and_last_member_are_distinct_group_states() {
    let p = plan(true);
    let mut state = AggregateState::new(&p).unwrap();
    let mut result = state.initial_result(&p).unwrap();
    let a = row(1, Some(7), None);
    let b = row(2, Some(7), Some(0));
    for (d, want) in [
        (
            delta(vec![(a.clone(), 1)]),
            vec![(vec![key(Some(7)), i(1), i(0), n()], 1)],
        ),
        (
            delta(vec![(b.clone(), 1)]),
            vec![(vec![key(Some(7)), i(2), i(1), i(0)], 1)],
        ),
        (
            delta(vec![(b, -1)]),
            vec![(vec![key(Some(7)), i(1), i(0), n()], 1)],
        ),
        (delta(vec![(a, -1)]), vec![]),
    ] {
        advance(&mut state, &mut result, &d, &p);
        assert_eq!(entries(&result), want);
    }
}

#[test]
fn global_last_row_deletion_reinstates_zero_null_singleton_without_i64_negation_overflow() {
    let p = plan(false);
    let mut state = AggregateState::new(&p).unwrap();
    let mut result = state.initial_result(&p).unwrap();
    let minimum = row(1, None, Some(i64::MIN));
    advance(
        &mut state,
        &mut result,
        &delta(vec![(minimum.clone(), 1)]),
        &p,
    );
    assert_eq!(
        entries(&result),
        vec![(vec![i(1), i(1), i(i128::from(i64::MIN))], 1)]
    );
    advance(&mut state, &mut result, &delta(vec![(minimum, -1)]), &p);
    assert_eq!(entries(&result), vec![(vec![i(0), i(0), n()], 1)]);
}

#[test]
fn hidden_groups_consolidate_identical_visible_rows_and_retract_one_copy() {
    let p = bind(
        "SELECT COUNT(*) AS n FROM orders GROUP BY customer_id",
        &common::catalog(),
    )
    .unwrap();
    let mut state = AggregateState::new(&p).unwrap();
    let mut result = state.initial_result(&p).unwrap();
    let a = row(1, Some(1), Some(10));
    let b = row(2, Some(2), Some(10));
    advance(
        &mut state,
        &mut result,
        &delta(vec![(a.clone(), 1), (b, 1)]),
        &p,
    );
    assert_eq!(entries(&result), vec![(vec![i(1)], 2)]);
    advance(&mut state, &mut result, &delta(vec![(a, -1)]), &p);
    assert_eq!(entries(&result), vec![(vec![i(1)], 1)]);
}

#[test]
fn null_keys_form_one_group_and_zero_sum_does_not_mean_empty() {
    let p = plan(true);
    let mut state = AggregateState::new(&p).unwrap();
    let mut result = state.initial_result(&p).unwrap();
    advance(
        &mut state,
        &mut result,
        &delta(vec![
            (row(1, None, Some(5)), 1),
            (row(2, None, Some(-5)), 1),
        ]),
        &p,
    );
    assert_eq!(
        entries(&result),
        vec![(vec![key(None), i(2), i(2), i(0)], 1)]
    );
}

#[test]
fn group_key_replacement_is_one_complete_output_transition() {
    let p = plan(true);
    let mut state = AggregateState::new(&p).unwrap();
    let mut result = state.initial_result(&p).unwrap();
    let old = row(1, Some(1), Some(5));
    advance(
        &mut state,
        &mut result,
        &delta(vec![(old.clone(), 1), (row(2, Some(2), Some(10)), 1)]),
        &p,
    );
    advance(
        &mut state,
        &mut result,
        &delta(vec![(old, -1), (row(1, Some(2), Some(7)), 1)]),
        &p,
    );
    assert_eq!(
        entries(&result),
        vec![(vec![key(Some(2)), i(2), i(2), i(17)], 1)]
    );
}

#[test]
fn overflow_negative_counts_and_group_limit_preserve_old_state() {
    let p = plan(true);
    let state = AggregateState::new(&p).unwrap();
    let before = state.clone();
    let bad = delta(vec![(row(1, Some(1), Some(i64::MAX)), i128::MAX)]);
    assert_eq!(
        state
            .apply(&bad, &p, &mut WorkBudget::new(&Limits::default()))
            .unwrap_err()
            .code,
        "NUMERIC_OVERFLOW"
    );
    assert_eq!(state, before);
    assert!(
        state
            .apply(
                &delta(vec![(row(1, Some(1), None), -1)]),
                &p,
                &mut WorkBudget::new(&Limits::default())
            )
            .is_err()
    );
    assert_eq!(state, before);
    let too_many = delta(vec![
        (row(1, Some(1), Some(1)), 1),
        (row(2, Some(2), Some(1)), 1),
    ]);
    let mut budget = WorkBudget::new(&Limits {
        max_groups: 1,
        ..Limits::default()
    });
    assert_eq!(
        state.apply(&too_many, &p, &mut budget).unwrap_err().code,
        "GROUP_LIMIT"
    );
    assert_eq!(state, before);
}
