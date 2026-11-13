#![allow(dead_code)]
use rowvane_core::{
    Column, DataType, Identifier, Row, Schema, Value,
    database::{Batch, Database, Mutation},
    limits::Limits,
};
pub const ORDERS: &str = "11111111-1111-4111-8111-111111111111";
pub const CUSTOMERS: &str = "22222222-2222-4222-8222-222222222222";
pub const VIEW: &str = "33333333-3333-4333-8333-333333333333";
pub const VIEW2: &str = "44444444-4444-4444-8444-444444444444";
pub fn id(name: &str) -> Identifier {
    Identifier::new(name, false).unwrap()
}
pub fn i(v: i64) -> Value {
    Value::Int64(Some(v))
}
pub fn t(v: &str) -> Value {
    Value::Text(Some(v.into()))
}
pub fn schema(columns: &[(&str, DataType, bool)]) -> Schema {
    Schema::new(
        columns
            .iter()
            .map(|(n, ty, nullable)| Column {
                name: id(n),
                data_type: *ty,
                nullable: *nullable,
            })
            .collect(),
        0,
    )
    .unwrap()
}
pub fn orders(limits: Limits) -> Database {
    let mut db = Database::new(limits);
    db.create_table(
        ORDERS,
        id("orders"),
        schema(&[
            ("id", DataType::Int64, false),
            ("customer_id", DataType::Int64, false),
            ("amount_minor", DataType::Int64, true),
        ]),
    )
    .unwrap();
    db
}
pub fn customers(db: &mut Database) {
    db.create_table(
        CUSTOMERS,
        id("customers"),
        schema(&[
            ("id", DataType::Int64, false),
            ("segment", DataType::Text, false),
        ]),
    )
    .unwrap();
}
pub fn order(id: i64, c: i64, amount: Option<i64>) -> Row {
    vec![i(id), i(c), Value::Int64(amount)]
}
pub fn insert(table: &str, row: Row) -> Mutation {
    Mutation::Insert {
        table_id: table.into(),
        row,
    }
}
pub fn upsert(table: &str, row: Row) -> Mutation {
    Mutation::Upsert {
        table_id: table.into(),
        row,
    }
}
pub fn delete(table: &str, key: i64) -> Mutation {
    Mutation::Delete {
        table_id: table.into(),
        key: i(key),
    }
}
pub fn batch(operations: Vec<Mutation>) -> Batch {
    Batch {
        expected_commit: None,
        operations,
    }
}
pub fn seed_demo(db: &mut Database) {
    db.apply_batch(&batch(demo_operations())).unwrap();
}
pub fn demo_operations() -> Vec<Mutation> {
    vec![
        insert(CUSTOMERS, vec![i(1), t("Retail")]),
        insert(CUSTOMERS, vec![i(2), t("Business")]),
        insert(CUSTOMERS, vec![i(3), t("Retail")]),
        insert(ORDERS, order(101, 1, Some(12000))),
        insert(ORDERS, order(102, 1, Some(3000))),
        insert(ORDERS, order(103, 2, Some(20000))),
        insert(ORDERS, order(104, 3, Some(5000))),
        insert(ORDERS, order(105, 99, Some(7000))),
        insert(ORDERS, order(106, 2, None)),
    ]
}
pub const REVENUE: &str = "SELECT c.segment, SUM(o.amount_minor) AS total_minor, COUNT(*) AS order_count, COUNT(o.amount_minor) AS priced_count FROM orders o JOIN customers c ON o.customer_id=c.id GROUP BY c.segment";
