mod common;
use rowvane_core::{
    DataType, Value,
    bag::Delta,
    limits::Limits,
    operators::{WorkBudget, evaluate, project},
    sql::{BinaryOp, Expr, ExprKind, bind},
};

fn boolean(v: Option<bool>) -> Expr {
    Expr {
        kind: ExprKind::Literal(Value::Bool(v)),
        data_type: DataType::Bool,
        nullable: v.is_none(),
    }
}
fn binary(op: BinaryOp, left: Expr, right: Expr) -> Expr {
    Expr {
        nullable: left.nullable || right.nullable,
        kind: ExprKind::Binary {
            op,
            left: Box::new(left),
            right: Box::new(right),
        },
        data_type: DataType::Bool,
    }
}

#[test]
fn sql_three_valued_and_or_truth_tables_are_exact() {
    for (l, r, and, or) in [
        (Some(true), Some(true), Some(true), Some(true)),
        (Some(true), Some(false), Some(false), Some(true)),
        (Some(false), Some(true), Some(false), Some(true)),
        (Some(false), Some(false), Some(false), Some(false)),
        (Some(true), None, None, Some(true)),
        (None, Some(true), None, Some(true)),
        (Some(false), None, Some(false), None),
        (None, Some(false), Some(false), None),
        (None, None, None, None),
    ] {
        assert_eq!(
            evaluate(&binary(BinaryOp::And, boolean(l), boolean(r)), &[]).unwrap(),
            Value::Bool(and)
        );
        assert_eq!(
            evaluate(&binary(BinaryOp::Or, boolean(l), boolean(r)), &[]).unwrap(),
            Value::Bool(or)
        );
    }
}

#[test]
fn not_null_tests_and_regular_null_comparison_differ() {
    let c = common::catalog();
    let row = vec![
        Value::Int64(Some(1)),
        Value::Int64(None),
        Value::Int64(None),
        Value::Bool(None),
    ];
    for (query, want) in [
        ("amount = NULL", None),
        ("NOT (amount = NULL)", None),
        ("amount IS NULL", Some(true)),
        ("amount IS NOT NULL", Some(false)),
        ("active = FALSE OR amount IS NULL", Some(true)),
    ] {
        let p = bind(&format!("SELECT id FROM orders WHERE {query}"), &c).unwrap();
        assert_eq!(
            evaluate(p.predicate.as_ref().unwrap(), &row).unwrap(),
            Value::Bool(want)
        );
    }
}

#[test]
fn exact_comparisons_cover_every_selected_operator_and_type() {
    let c = common::catalog();
    let row = vec![
        Value::Int64(Some(1)),
        Value::Int64(Some(2)),
        Value::Int64(Some(i64::MIN)),
        Value::Bool(Some(true)),
    ];
    for (predicate, want) in [
        ("amount = -9223372036854775808", true),
        ("amount != -9223372036854775808", false),
        ("amount <> 0", true),
        ("amount < 0", true),
        ("amount <= -9223372036854775808", true),
        ("amount > 0", false),
        ("amount >= 0", false),
        ("active = TRUE", true),
    ] {
        let p = bind(&format!("SELECT id FROM orders WHERE {predicate}"), &c).unwrap();
        assert_eq!(
            evaluate(p.predicate.as_ref().unwrap(), &row).unwrap(),
            Value::Bool(Some(want))
        );
    }
    let p = bind("SELECT id FROM customers WHERE segment < 'z'", &c).unwrap();
    assert_eq!(
        evaluate(
            p.predicate.as_ref().unwrap(),
            &[Value::Int64(Some(1)), Value::Text(Some("A".into()))]
        )
        .unwrap(),
        Value::Bool(Some(true))
    );
}

fn order(id: i64, customer: Option<i64>, active: Option<bool>) -> Vec<Value> {
    vec![
        Value::Int64(Some(id)),
        Value::Int64(customer),
        Value::Int64(Some(10)),
        Value::Bool(active),
    ]
}

#[test]
fn filtered_projection_consolidates_duplicates_and_preserves_signed_weight() {
    let p = bind(
        "SELECT customer_id FROM orders WHERE active = TRUE",
        &common::catalog(),
    )
    .unwrap();
    let mut input = Delta::default();
    input.add(order(1, Some(7), Some(true)), 2).unwrap();
    input.add(order(2, Some(7), Some(true)), -1).unwrap();
    input.add(order(3, None, None), 5).unwrap();
    input.add(order(4, None, Some(false)), 1).unwrap();
    let mut budget = WorkBudget::new(&Limits::default());
    let output = project(&input, &p, &mut budget).unwrap();
    let actual: Vec<_> = output.iter().map(|(r, w)| (r.clone(), *w)).collect();
    assert_eq!(actual, vec![(vec![Value::Int64(Some(7))], 1)]);
    assert!(budget.used() > 4);
}

#[test]
fn operator_limits_reject_without_mutating_the_input() {
    let p = bind(
        "SELECT id FROM orders WHERE active = TRUE",
        &common::catalog(),
    )
    .unwrap();
    let mut input = Delta::default();
    for id in 1..=3 {
        input.add(order(id, Some(7), Some(true)), 1).unwrap();
    }
    let before = input.clone();
    let mut budget = WorkBudget::new(&Limits {
        max_work: 1,
        ..Limits::default()
    });
    assert_eq!(
        project(&input, &p, &mut budget).unwrap_err().code,
        "WORK_LIMIT"
    );
    assert_eq!(input, before);
    let mut budget = WorkBudget::new(&Limits {
        max_delta_rows: 2,
        ..Limits::default()
    });
    assert_eq!(
        project(&input, &p, &mut budget).unwrap_err().code,
        "DELTA_LIMIT"
    );
    assert_eq!(input, before);
}

#[test]
fn malformed_row_access_and_wrong_scalar_type_return_errors() {
    let p = bind("SELECT id FROM orders WHERE amount=1", &common::catalog()).unwrap();
    assert!(evaluate(p.predicate.as_ref().unwrap(), &[]).is_err());
    assert!(
        evaluate(
            p.predicate.as_ref().unwrap(),
            &[
                Value::Int64(Some(1)),
                Value::Int64(None),
                Value::Text(Some("1".into()))
            ]
        )
        .is_err()
    );
}
