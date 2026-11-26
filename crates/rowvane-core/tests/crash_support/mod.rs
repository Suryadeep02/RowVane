#![allow(dead_code)] // Shared fixture for native and modeled crash profiles.
use rowvane_core::{DataType, Identifier, Row, Value, database::Mutation, durable::*, storage::*};
use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
pub const TABLE: &str = "11111111-1111-4111-8111-111111111111";
pub const PRODUCER: &str = "22222222-2222-4222-8222-222222222222";
pub const VIEW: &str = "33333333-3333-4333-8333-333333333333";
pub const BASE_VIEW: &str = "44444444-4444-4444-8444-444444444444";
pub const INSTANCE: &str = "55555555-5555-4555-8555-555555555555";
pub fn id(value: &str) -> Id {
    Id::new(value).unwrap()
}
fn name(value: &str) -> Identifier {
    Identifier::new(value, false).unwrap()
}
pub fn row(key: i64, amount: Option<i64>) -> Row {
    vec![Value::Int64(Some(key)), Value::Int64(amount)]
}
pub fn definition() -> TableDefinition {
    TableDefinition {
        name: name("facts"),
        primary_key_column_id: id("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
        columns: vec![
            StoredColumn {
                column_id: id("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
                name: name("id"),
                data_type: DataType::Int64,
                nullable: false,
            },
            StoredColumn {
                column_id: id("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"),
                name: name("amount"),
                data_type: DataType::Int64,
                nullable: true,
            },
        ],
    }
}
pub fn success(outcome: CommitOutcome) -> DurableReceipt {
    match outcome {
        CommitOutcome::Committed(receipt) => receipt,
        _ => panic!("expected committed outcome: {outcome:?}"),
    }
}
pub fn populate<F: StorageFs>(store: &mut EngineStore<F>) {
    assert_eq!(
        success(store.create_table(id(TABLE), definition())).commit(),
        1
    );
    assert_eq!(
        success(store.register_view(
            id(VIEW),
            name("totals"),
            "SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts".into()
        ))
        .commit(),
        2
    );
    assert_eq!(
        success(store.register_view(
            id(BASE_VIEW),
            name("all_facts"),
            "SELECT id, amount FROM facts".into()
        ))
        .commit(),
        3
    );
    assert_eq!(
        success(store.register_producer(
            id(PRODUCER),
            RegistrationDefinition {
                label: "crash-writer".into()
            }
        ))
        .commit(),
        4
    );
    assert_eq!(
        success(store.submit(
            &id(PRODUCER),
            1,
            Request {
                expected_commit: Some(DecimalU64::new(4)),
                operations: vec![
                    Mutation::Insert {
                        table_id: TABLE.into(),
                        row: row(1, Some(10))
                    },
                    Mutation::Insert {
                        table_id: TABLE.into(),
                        row: row(2, None)
                    }
                ]
            }
        ))
        .commit(),
        5
    );
}
pub fn request() -> Request {
    Request {
        expected_commit: Some(DecimalU64::new(5)),
        operations: vec![
            Mutation::Upsert {
                table_id: TABLE.into(),
                row: row(1, Some(20)),
            },
            Mutation::Delete {
                table_id: TABLE.into(),
                key: Value::Int64(Some(2)),
            },
            Mutation::Insert {
                table_id: TABLE.into(),
                row: row(3, Some(-5)),
            },
        ],
    }
}
pub fn expected_rows(commit: u64) -> Vec<Row> {
    match commit {
        5 => vec![row(1, Some(10)), row(2, None)],
        6 => vec![row(1, Some(20)), row(3, Some(-5))],
        _ => panic!("not an allowed crash cut: {commit}"),
    }
}
pub fn assert_cut<F: StorageFs>(store: &EngineStore<F>) {
    let cut = store.published_commit();
    let expected = expected_rows(cut);
    let base = store.base_snapshot();
    assert_eq!(base.len(), 1);
    assert_eq!(base[0].id, TABLE);
    assert_eq!(base[0].rows, expected);
    let projected = store.snapshot(BASE_VIEW).unwrap();
    assert_eq!(projected.commit, cut);
    assert_eq!(
        projected.result.rows(),
        &expected
            .into_iter()
            .map(|row| (row, 1))
            .collect::<BTreeMap<_, _>>()
    );
    let aggregate = store.snapshot(VIEW).unwrap();
    assert_eq!(aggregate.commit, cut);
    assert_eq!(
        aggregate.result.rows(),
        &BTreeMap::from([(
            vec![
                Value::Int128(Some(2)),
                Value::Int128(Some(if cut == 5 { 10 } else { 15 }))
            ],
            1
        )])
    );
    assert_eq!(
        store
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        cut - 4
    );
}
pub fn assert_oracle<F: StorageFs>(
    store: &EngineStore<F>,
    client: &mut crate::oracle_support::OracleClient,
) {
    assert_cut(store);
    let mut expected = store.base_snapshot();
    expected[0].rows = expected_rows(store.published_commit());
    let response=client.exchange(&serde_json::json!({"tables":expected,"queries":[{"id":VIEW,"sql":"SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts","types":["int128","int128"]},{"id":BASE_VIEW,"sql":"SELECT id, amount FROM facts","types":["int64","int64"]}]})).unwrap();
    assert_eq!(response["outcome"], "ok");
    assert_eq!(response["version"], "2.0.0");
    assert_eq!(response["results"].as_array().unwrap().len(), 2);
    for result in response["results"].as_array().unwrap() {
        let snapshot = store.snapshot(result["id"].as_str().unwrap()).unwrap();
        let bag = result["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|wire| {
                (
                    serde_json::from_value::<Row>(wire["values"].clone()).unwrap(),
                    wire["multiplicity"]
                        .as_str()
                        .unwrap()
                        .parse::<i128>()
                        .unwrap(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(snapshot.result.rows(), &bag);
    }
}
pub struct Temp(pub PathBuf);
impl Temp {
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let parent =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.tools/native-crash-tests");
        fs::create_dir_all(&parent).unwrap();
        loop {
            let path = parent.join(format!(
                "{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("temporary directory: {error}"),
            }
        }
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.0);
        } else {
            eprintln!("preserved crash reproduction: {}", self.0.display());
        }
    }
}
