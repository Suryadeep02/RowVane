mod database_support;
use database_support::*;
use rowvane_core::{
    DataType, Row, Schema, Value,
    bag::Delta,
    database::{Batch, Database, Mutation},
    limits::Limits,
    operators::{AggregateState, WorkBudget, filter, project},
    sql::{Catalog, CatalogTable, bind},
};
fn facts_schema() -> Schema {
    schema(&[
        ("id", DataType::Int64, false),
        ("category", DataType::Text, false),
    ])
}
fn catalog() -> Catalog {
    let mut c = Catalog::default();
    c.tables.insert(
        id("facts"),
        CatalogTable {
            id: ORDERS.into(),
            name: id("facts"),
            schema: facts_schema(),
        },
    );
    c
}
fn delta(row: Row) -> Delta {
    let mut d = Delta::default();
    d.add(row, 1).unwrap();
    d
}

#[test]
fn hidden_large_group_keys_cannot_bypass_staging_limits() {
    let plan = bind(
        "SELECT COUNT(*) AS n FROM facts GROUP BY category",
        &catalog(),
    )
    .unwrap();
    let state = AggregateState::new(&plan).unwrap();
    let before = state.clone();
    let input = delta(vec![i(1), t(&"x".repeat(16_384))]);
    let result = state.apply(
        &input,
        &plan,
        &mut WorkBudget::new(&Limits {
            max_staged_bytes: 512,
            ..Limits::default()
        }),
    );
    assert_eq!(
        result.err().map(|e| e.code).as_deref(),
        Some("MEMORY_LIMIT")
    );
    assert_eq!(state, before);
}

#[test]
fn normalized_images_and_candidate_growth_are_independently_reserved() {
    let mut db = Database::new(Limits {
        max_staged_bytes: 20_000,
        ..Limits::default()
    });
    db.create_table(ORDERS, id("facts"), facts_schema())
        .unwrap();
    let commit = db.commit();
    let input = Batch {
        expected_commit: None,
        operations: vec![Mutation::Insert {
            table_id: ORDERS.into(),
            row: vec![i(1), t(&"x".repeat(16_384))],
        }],
    };
    assert_eq!(
        db.prepare(&input).err().map(|e| e.code).as_deref(),
        Some("MEMORY_LIMIT")
    );
    assert_eq!(db.commit(), commit);
    assert!(db.base_snapshot().unwrap()[0].rows.is_empty());
}

#[test]
fn join_delta_indexes_reserve_both_key_and_row_copies() {
    let arrangement = rowvane_core::operators::Arrangement::new(1, 2).unwrap();
    let input = delta(vec![i(1), t(&"x".repeat(16_384))]);
    let mut budget = WorkBudget::new(&Limits {
        max_staged_bytes: 20_000,
        ..Limits::default()
    });
    assert_eq!(
        arrangement
            .apply(&input, &mut budget)
            .err()
            .map(|e| e.code)
            .as_deref(),
        Some("MEMORY_LIMIT")
    );
    assert!(arrangement.bucket(&t(&"x".repeat(16_384))).is_none());
}

#[test]
fn catalog_creation_checks_work_and_staging_before_publication() {
    for (limits, code) in [
        (
            Limits {
                max_staged_bytes: 0,
                ..Limits::default()
            },
            "MEMORY_LIMIT",
        ),
        (
            Limits {
                max_work: 0,
                ..Limits::default()
            },
            "WORK_LIMIT",
        ),
    ] {
        let mut db = Database::new(limits);
        assert_eq!(
            db.create_table(ORDERS, id("facts"), facts_schema())
                .unwrap_err()
                .code,
            code
        );
        assert_eq!(db.commit(), 0);
        assert!(db.base_snapshot().unwrap().is_empty());
    }
}

#[test]
fn view_catalog_admission_counts_new_plan_and_unrelated_loaded_state() {
    let mut db = Database::new(Limits {
        max_staged_bytes: 10_000,
        ..Limits::default()
    });
    db.create_table(ORDERS, id("facts"), facts_schema())
        .unwrap();
    db.create_table(CUSTOMERS, id("empty"), facts_schema())
        .unwrap();
    db.apply_batch(&batch(vec![insert(
        ORDERS,
        vec![i(1), t("unrelated loaded row")],
    )]))
    .unwrap();
    let before = db.base_snapshot().unwrap();
    let commit = db.commit();
    let query = format!(
        "SELECT id FROM empty WHERE category = '{}'",
        "x".repeat(16_384)
    );
    assert_eq!(
        db.register_view(VIEW, id("too_large"), &query)
            .unwrap_err()
            .code,
        "MEMORY_LIMIT"
    );
    assert_eq!(db.commit(), commit);
    assert_eq!(db.base_snapshot().unwrap(), before);
    assert!(db.snapshot(VIEW).is_err());
    // Identity lookup precedes allocation admission for an already created item.
    assert_eq!(
        db.create_table(ORDERS, id("facts"), facts_schema())
            .unwrap()
            .commit,
        1
    );
}

#[test]
fn public_operators_refuse_wrong_width_type_and_forbidden_null_without_a_predicate() {
    let projection = bind("SELECT id FROM facts", &catalog()).unwrap();
    let aggregate = bind("SELECT COUNT(*) AS n FROM facts", &catalog()).unwrap();
    let state = AggregateState::new(&aggregate).unwrap();
    for (row, code) in [
        (vec![], "ROW_SHAPE"),
        (vec![i(1), t("ok"), i(3)], "ROW_SHAPE"),
        (vec![t("wrong"), t("ok")], "TYPE_MISMATCH"),
        (vec![Value::Int64(None), t("ok")], "NULL_VIOLATION"),
    ] {
        let input = delta(row);
        assert_eq!(
            project(
                &input,
                &projection,
                &mut WorkBudget::new(&Limits::default())
            )
            .unwrap_err()
            .code,
            code
        );
        assert_eq!(
            filter(
                &input,
                &projection,
                &mut WorkBudget::new(&Limits::default())
            )
            .unwrap_err()
            .code,
            code
        );
        assert_eq!(
            state
                .apply(&input, &aggregate, &mut WorkBudget::new(&Limits::default()))
                .unwrap_err()
                .code,
            code
        );
    }
}
