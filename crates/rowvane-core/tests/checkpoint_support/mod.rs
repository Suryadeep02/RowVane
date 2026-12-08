#![allow(dead_code)]
use rowvane_core::{
    DataType, Identifier, Row, Value, database::Mutation, durable::*, limits::Limits,
};
pub const INSTANCE: &str = "44444444-4444-4444-8444-444444444444";
pub const TABLE: &str = "11111111-1111-4111-8111-111111111111";
pub const PRODUCER: &str = "22222222-2222-4222-8222-222222222222";
pub const VIEW: &str = "33333333-3333-4333-8333-333333333333";
pub fn id(text: &str) -> Id {
    Id::new(text).unwrap()
}
fn name(text: &str) -> Identifier {
    Identifier::new(text, false).unwrap()
}
fn done(state: &mut DurableState, prepared: DurablePreparation) {
    let DurablePreparation::Pending(candidate) = prepared else {
        panic!("fresh fixture operation")
    };
    state.publish(*candidate).unwrap();
}
pub fn fixture() -> DurableState {
    let mut state = DurableState::new(Limits::default());
    let key = id("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb");
    let prepared = state
        .prepare_table(
            id(TABLE),
            TableDefinition {
                name: name("items"),
                primary_key_column_id: key.clone(),
                columns: vec![
                    StoredColumn {
                        column_id: id("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
                        name: name("note"),
                        data_type: DataType::Text,
                        nullable: true,
                    },
                    StoredColumn {
                        column_id: key,
                        name: name("id"),
                        data_type: DataType::Int64,
                        nullable: false,
                    },
                ],
            },
        )
        .unwrap();
    done(&mut state, prepared);
    let prepared = state
        .prepare_producer(
            id(PRODUCER),
            RegistrationDefinition {
                label: "fixture".into(),
            },
        )
        .unwrap();
    done(&mut state, prepared);
    let prepared = state
        .prepare_view(
            id(VIEW),
            name("stats"),
            "SELECT COUNT(*) AS n, SUM(id) AS total FROM items".into(),
        )
        .unwrap();
    done(&mut state, prepared);
    let rows = vec![
        vec![
            Value::Text(Some("é\n\"".into())),
            Value::Int64(Some(i64::MIN)),
        ],
        vec![Value::Text(None), Value::Int64(Some(i64::MAX))],
    ];
    let prepared = state
        .prepare_submit(
            &id(PRODUCER),
            1,
            Request {
                schema_versions: Default::default(),
                expected_commit: Some(DecimalU64::new(3)),
                operations: rows
                    .into_iter()
                    .map(|row| Mutation::Insert {
                        table_id: TABLE.into(),
                        row,
                    })
                    .collect(),
            },
        )
        .unwrap();
    done(&mut state, prepared);
    assert_eq!(state.commit(), 4);
    state
}
pub fn verify(state: &DurableState) {
    use std::collections::BTreeMap;
    assert_eq!(state.commit(), 4);
    assert!(
        state.database().table_rows(TABLE).unwrap().iter().eq([
            (
                Value::Int64(Some(i64::MIN)),
                vec![
                    Value::Text(Some("é\n\"".into())),
                    Value::Int64(Some(i64::MIN))
                ]
            ),
            (
                Value::Int64(Some(i64::MAX)),
                vec![Value::Text(None), Value::Int64(Some(i64::MAX))]
            )
        ]
        .iter()
        .map(|(key, row)| (key, row)))
    );
    assert_eq!(
        state.database().snapshot(VIEW).unwrap().result.rows(),
        &BTreeMap::<Row, i128>::from([(vec![Value::Int128(Some(2)), Value::Int128(Some(-1))], 1)])
    );
    assert_eq!(
        state
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        1
    );
}
