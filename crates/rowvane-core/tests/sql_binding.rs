mod common;
use rowvane_core::{
    DataType, Value,
    sql::{AggregateKind, BinaryOp, ExprKind, Output, bind},
};

#[test]
fn binds_join_and_projection_to_stable_positions_and_precise_result_schema() {
    let p=bind("SELECT c.segment, SUM(o.amount) AS total, COUNT(*) AS n, COUNT(o.amount) AS priced FROM orders o INNER JOIN customers c ON c.id=o.customer_id GROUP BY c.segment",&common::catalog()).unwrap();
    assert_eq!(p.inputs[0].id, "orders-id");
    assert_eq!(p.inputs[1].offset, 4);
    assert_eq!(
        (
            p.join.as_ref().unwrap().left,
            p.join.as_ref().unwrap().right
        ),
        (1, 4)
    );
    assert_eq!(p.group_by, vec![5]);
    assert_eq!(
        p.outputs,
        vec![
            Output::Column(5),
            Output::Aggregate {
                kind: AggregateKind::Sum,
                column: Some(2)
            },
            Output::Aggregate {
                kind: AggregateKind::Count,
                column: None
            },
            Output::Aggregate {
                kind: AggregateKind::Count,
                column: Some(2)
            }
        ]
    );
    assert_eq!(p.output_schema[0].data_type, DataType::Text);
    assert_eq!(p.output_schema[1].data_type, DataType::Int128);
    assert!(p.output_schema[1].nullable);
    assert!(!p.output_schema[2].nullable);
}

#[test]
fn left_join_preserves_input_schema_and_binds_nullable_right_references() {
    let catalog = common::catalog();
    for keyword in ["LEFT JOIN", "LEFT OUTER JOIN"] {
        let query = format!(
            "SELECT o.id, c.id AS customer FROM orders o {keyword} customers c \
             ON c.id = o.customer_id WHERE c.id > 1"
        );
        let plan = bind(&query, &catalog).unwrap();
        assert_eq!(
            serde_json::to_value(&plan.join).unwrap(),
            serde_json::json!({
                "left": 1, "right": 4, "kind": "left",
            })
        );
        assert!(!plan.inputs[1].schema.columns()[0].nullable);
        assert!(!plan.output_schema[0].nullable);
        assert!(plan.output_schema[1].nullable);
        let predicate = plan.predicate.unwrap();
        let ExprKind::Binary { left, right, .. } = predicate.kind else {
            panic!("comparison missing");
        };
        assert!(predicate.nullable && left.nullable && !right.nullable);
    }
    let inner = bind(
        "SELECT c.id FROM orders o JOIN customers c ON c.id = o.customer_id",
        &catalog,
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&inner.join).unwrap(),
        serde_json::json!({"left":1,"right":4})
    );
    assert!(!inner.output_schema[0].nullable);
}

#[test]
fn null_comparison_infers_the_other_operand_type_in_both_orders() {
    for sql in [
        "SELECT id FROM customers WHERE segment = NULL",
        "SELECT id FROM customers WHERE NULL = segment",
    ] {
        let p = bind(sql, &common::catalog()).unwrap();
        let ExprKind::Binary {
            op: BinaryOp::Eq,
            left,
            right,
        } = p.predicate.unwrap().kind
        else {
            panic!("comparison missing")
        };
        assert_eq!(left.data_type, DataType::Text);
        assert_eq!(right.data_type, DataType::Text);
        assert!(
            matches!(left.kind, ExprKind::Literal(Value::Text(None)))
                || matches!(right.kind, ExprKind::Literal(Value::Text(None)))
        );
    }
}

#[test]
fn global_aggregate_and_hidden_group_identity_remain_distinct() {
    let c = common::catalog();
    let global = bind("SELECT COUNT(*) AS n, SUM(amount) AS total FROM orders", &c).unwrap();
    assert!(global.group_by.is_empty());
    let grouped = bind("SELECT COUNT(*) AS n FROM orders GROUP BY customer_id", &c).unwrap();
    assert_eq!(grouped.group_by, vec![1]);
    assert_eq!(grouped.outputs.len(), 1);
}

#[test]
fn rejects_ambiguous_scope_bad_grouping_aliases_and_type_coercion() {
    let c = common::catalog();
    for (sql, code) in [
        (
            "SELECT id FROM orders o JOIN customers c ON o.customer_id=c.id",
            "AMBIGUOUS_COLUMN",
        ),
        ("SELECT orders.id FROM orders o", "UNKNOWN_COLUMN"),
        ("SELECT missing FROM orders", "UNKNOWN_COLUMN"),
        ("SELECT id FROM absent", "UNKNOWN_TABLE"),
        (
            "SELECT id AS same, amount AS SAME FROM orders",
            "DUPLICATE_OUTPUT",
        ),
        (
            "SELECT id, SUM(amount) AS total FROM orders",
            "INVALID_GROUPING",
        ),
        (
            "SELECT id, SUM(amount) AS total FROM orders GROUP BY customer_id",
            "INVALID_GROUPING",
        ),
        (
            "SELECT SUM(segment) AS total FROM customers",
            "TYPE_MISMATCH",
        ),
        ("SELECT id FROM orders WHERE active < TRUE", "TYPE_MISMATCH"),
        ("SELECT id FROM orders WHERE amount='1'", "TYPE_MISMATCH"),
        ("SELECT id FROM orders WHERE amount=1.5", "UNSUPPORTED_SQL"),
        ("SELECT SUM(amount) FROM orders", "AGGREGATE_ALIAS_REQUIRED"),
    ] {
        assert_eq!(bind(sql, &c).unwrap_err().code, code, "{sql}");
    }
}

#[test]
fn permits_unquoted_identifier_folding_and_exact_negative_boundary_literal() {
    let p = bind(
        "SELECT ID FROM ORDERS WHERE amount = -9223372036854775808",
        &common::catalog(),
    )
    .unwrap();
    assert_eq!(p.outputs, vec![Output::Column(0)]);
    let ExprKind::Binary { right, .. } = p.predicate.unwrap().kind else {
        panic!("comparison missing")
    };
    assert_eq!(right.kind, ExprKind::Literal(Value::Int64(Some(i64::MIN))));
}

#[test]
fn unsupported_expression_reports_a_utf8_safe_source_range() {
    let sql = "SELECT id FROM customers WHERE segment = 'é' OR segment = ABS('ñ')";
    let err = bind(sql, &common::catalog()).unwrap_err();
    let span = err.details.unwrap();
    assert_eq!(&sql[span.start..span.end], "ABS");
}

#[test]
fn quoted_identifiers_preserve_case_while_other_quote_dialects_reject() {
    use rowvane_core::{Column, Identifier, Schema, sql::CatalogTable};
    let mut c = common::catalog();
    let name = Identifier::new("Odd Name", true).unwrap();
    let schema = Schema::new(
        vec![
            Column {
                name: Identifier::new("id", false).unwrap(),
                data_type: DataType::Int64,
                nullable: false,
            },
            Column {
                name: Identifier::new("Case", true).unwrap(),
                data_type: DataType::Text,
                nullable: true,
            },
        ],
        0,
    )
    .unwrap();
    c.tables.insert(
        name.clone(),
        CatalogTable {
            id: "odd-id".into(),
            name,
            schema,
        },
    );
    assert!(bind("SELECT \"Case\" FROM \"Odd Name\"", &c).is_ok());
    assert_eq!(
        bind("SELECT Case FROM \"Odd Name\"", &c).unwrap_err().code,
        "UNKNOWN_COLUMN"
    );
    assert!(bind("SELECT id FROM `orders`", &c).is_err());
}
