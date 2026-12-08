mod database_support;
mod oracle_support;
use database_support::*;
use oracle_support::OracleClient;
use rowvane_core::{
    DataType, Row, Value,
    database::{BaseSnapshot, Database, Mutation},
    limits::Limits,
    types::DecimalType,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::time::Duration;

#[derive(Clone)]
struct Model {
    tables: Vec<(BaseSnapshot, BTreeMap<Value, Row>)>,
}
impl Model {
    fn empty(db: &Database) -> Self {
        let tables = db
            .base_snapshot()
            .unwrap()
            .into_iter()
            .map(|table| {
                assert!(table.rows.is_empty());
                (table, BTreeMap::new())
            })
            .collect();
        Self { tables }
    }
    fn apply(&mut self, operations: &[Mutation]) {
        for operation in operations {
            let (table_id, row, key, insert_only) = match operation {
                Mutation::Insert { table_id, row } => (table_id, Some(row), None, true),
                Mutation::Upsert { table_id, row } => (table_id, Some(row), None, false),
                Mutation::Delete { table_id, key } => (table_id, None, Some(key), false),
            };
            let (table, rows) = self
                .tables
                .iter_mut()
                .find(|(t, _)| &t.id == table_id)
                .unwrap();
            if let Some(row) = row {
                let key = row[table.schema.primary_key()].clone();
                if insert_only {
                    assert!(!rows.contains_key(&key));
                }
                rows.insert(key, row.clone());
            } else {
                rows.remove(key.unwrap());
            }
        }
    }
    fn contains(&self, table_id: &str, key: &Value) -> bool {
        self.tables
            .iter()
            .find(|(t, _)| t.id == table_id)
            .unwrap()
            .1
            .contains_key(key)
    }
    fn snapshots(&self) -> Vec<BaseSnapshot> {
        self.tables
            .iter()
            .map(|(metadata, rows)| {
                let mut t = metadata.clone();
                t.rows = rows.values().cloned().collect();
                t
            })
            .collect()
    }
}

struct Check<'a> {
    id: &'static str,
    sql: &'a str,
    types: &'static [&'static str],
    nullable: &'static [bool],
}
fn verify(
    db: &Database,
    model: &Model,
    checks: &[Check<'_>],
    client: &mut OracleClient,
    context: &str,
    history: &[Vec<Mutation>],
) {
    let payload = json!({"tables":model.snapshots(),"queries":checks.iter().map(|q|json!({"id":q.id,"sql":q.sql,"types":q.types})).collect::<Vec<_>>()});
    let result = (|| -> Result<(), String> {
        if db.base_snapshot().unwrap() != model.snapshots() {
            return Err("BASE_MODEL_MISMATCH".into());
        }
        let response = client.exchange(&payload)?;
        if response["outcome"] != "ok" {
            return Err(format!("CHECKER_ERROR: {}", response["code"]));
        }
        if response["version"] != "2.0.0" {
            return Err("CHECKER_VERSION".into());
        }
        let results = response["results"].as_array().ok_or("CHECKER_PROTOCOL")?;
        if results.len() != checks.len() {
            return Err("CHECKER_PROTOCOL".into());
        }
        for check in checks {
            let matches: Vec<_> = results.iter().filter(|r| r["id"] == check.id).collect();
            if matches.len() != 1 {
                return Err("CHECKER_PROTOCOL: query identity".into());
            }
            let expected = matches[0];
            let snapshot = db.snapshot(check.id).map_err(|e| e.to_string())?;
            if snapshot.commit != db.commit() {
                return Err("SNAPSHOT_CUT_MISMATCH".into());
            }
            let columns = expected["columns"].as_array().ok_or("CHECKER_PROTOCOL")?;
            if columns.len() != snapshot.columns.len() {
                return Err("SCHEMA_WIDTH_MISMATCH".into());
            }
            for (index, column) in snapshot.columns.iter().enumerate() {
                let kind = column.data_type.to_string();
                if columns[index]["name"] != column.name.as_str()
                    || columns[index]["type"] != kind
                    || check.types[index] != kind
                    || check.nullable[index] != column.nullable
                {
                    return Err(format!("SCHEMA_MISMATCH: {}", check.id));
                }
            }
            let mut expected_rows = BTreeMap::new();
            for wire in expected["rows"].as_array().ok_or("CHECKER_PROTOCOL")? {
                let row: Row =
                    serde_json::from_value(wire["values"].clone()).map_err(|e| e.to_string())?;
                let weight = wire["multiplicity"]
                    .as_str()
                    .ok_or("CHECKER_PROTOCOL")?
                    .parse::<i128>()
                    .map_err(|e| e.to_string())?;
                if weight <= 0 || expected_rows.insert(row, weight).is_some() {
                    return Err("CHECKER_PROTOCOL: invalid bag".into());
                }
            }
            if &expected_rows != snapshot.result.rows() {
                return Err(format!(
                    "RESULT_MISMATCH {}: expected {:?}; actual {:?}",
                    check.id,
                    expected_rows,
                    snapshot.result.rows()
                ));
            }
        }
        Ok(())
    })();
    if let Err(error) = result {
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/oracle-failures");
        let _ = std::fs::create_dir_all(&root);
        let failure = json!({"context":context,"error":error,"expected_base":model.snapshots(),"actual_base":db.base_snapshot().unwrap(),"queries":payload["queries"],"history":history});
        let _ = std::fs::write(
            root.join(format!("{context}.json")),
            serde_json::to_vec_pretty(&failure).unwrap(),
        );
        panic!("{context}: {error}; preserved target/oracle-failures replay");
    }
}

#[test]
fn oracle_subprocess_returns_complete_typed_results_for_a_published_cut() {
    let mut db = orders(Limits::default());
    db.apply_batch(&batch(vec![
        insert(ORDERS, order(1, 7, Some(i64::MAX))),
        insert(ORDERS, order(2, 7, Some(1))),
    ]))
    .unwrap();
    let mut client = OracleClient::new().unwrap();
    let response=client.exchange(&json!({"tables":db.base_snapshot().unwrap(),"queries":[{"id":"q","sql":"SELECT SUM(amount_minor) AS total, COUNT(*) AS n FROM orders","types":["int128","int128"]}]})).unwrap();
    assert_eq!(response["outcome"], "ok");
    assert_eq!(response["version"], "2.0.0");
    assert_eq!(
        response["results"][0]["rows"],
        json!([{"values":[{"type":"int128","value":"9223372036854775808"},{"type":"int128","value":"2"}],"multiplicity":"1"}])
    );
}

#[test]
fn left_join_first_last_and_simultaneous_matches_agree_with_duckdb() {
    let mut db = Database::new(Limits::default());
    for (table, name, columns) in [
        (
            ORDERS,
            "orders",
            [
                ("id", DataType::Int64, false),
                ("customer_id", DataType::Int64, true),
                ("label", DataType::Text, false),
            ],
        ),
        (
            CUSTOMERS,
            "customers",
            [
                ("id", DataType::Int64, false),
                ("customer_id", DataType::Int64, true),
                ("segment", DataType::Text, false),
            ],
        ),
    ] {
        db.create_table(table, id(name), schema(&columns)).unwrap();
    }
    let checks = [
        Check {
            id: VIEW,
            sql: "SELECT o.id AS order_id, c.segment FROM orders o LEFT JOIN customers c ON o.customer_id = c.customer_id",
            types: &["int64", "text"],
            nullable: &[false, true],
        },
        Check {
            id: VIEW2,
            sql: "SELECT o.id AS order_id, COUNT(*) AS rows, COUNT(c.id) AS matched, MIN(c.segment) AS first, COUNT(DISTINCT c.segment) AS segments FROM orders o LEFT OUTER JOIN customers c ON o.customer_id = c.customer_id GROUP BY o.id",
            types: &["int64", "int128", "int128", "text", "int128"],
            nullable: &[false, false, false, true, false],
        },
        Check {
            id: "44444444-4444-4444-8444-444444444445",
            sql: "SELECT o.id AS order_id FROM orders o LEFT JOIN customers c ON o.customer_id = c.customer_id WHERE c.id IS NULL",
            types: &["int64"],
            nullable: &[false],
        },
    ];
    for (idx, query) in checks.iter().enumerate() {
        db.register_view(query.id, id(&format!("left_join_{idx}")), query.sql)
            .unwrap();
    }
    let row = |key, foreign, label| vec![i(key), Value::Int64(foreign), t(label)];
    let history = [
        vec![
            insert(ORDERS, row(1, Some(7), "first")),
            insert(ORDERS, row(2, None, "null key")),
            insert(CUSTOMERS, row(30, None, "null key")),
        ],
        vec![insert(CUSTOMERS, row(31, Some(7), "duplicate"))],
        vec![insert(CUSTOMERS, row(32, Some(7), "duplicate"))],
        vec![delete(CUSTOMERS, 31)],
        vec![delete(CUSTOMERS, 32)],
        vec![
            upsert(ORDERS, row(1, Some(8), "moved")),
            upsert(CUSTOMERS, row(30, Some(8), "new match")),
        ],
        vec![
            upsert(ORDERS, row(1, Some(7), "moved again")),
            upsert(CUSTOMERS, row(30, None, "null again")),
            delete(ORDERS, 2),
        ],
    ];
    let mut model = Model::empty(&db);
    let mut oracle = OracleClient::new().unwrap();
    for (index, operations) in history.iter().enumerate() {
        db.apply_batch(&batch(operations.clone())).unwrap();
        model.apply(operations);
        verify(
            &db,
            &model,
            &checks,
            &mut oracle,
            &format!("left-join-{index}"),
            &history[..=index],
        );
    }
}

#[test]
fn revenue_templates_preserve_or_restate_attribution_as_declared() {
    let mut db = Database::new(Limits::default());
    db.create_table(
        ORDERS,
        id("orders"),
        schema(&[
            ("id", DataType::Int64, false),
            ("customer_id", DataType::Int64, false),
            ("amount_minor", DataType::Int64, true),
            ("segment_at_purchase", DataType::Text, false),
        ]),
    )
    .unwrap();
    customers(&mut db);
    let templates: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("../../../fixtures/revenue-templates.json")).unwrap();
    assert_eq!(templates.len(), 2);
    let checks = [
        Check {
            id: VIEW,
            sql: templates[0]["sql"].as_str().unwrap(),
            types: &["text", "int128", "int128"],
            nullable: &[true, true, false],
        },
        Check {
            id: VIEW2,
            sql: templates[1]["sql"].as_str().unwrap(),
            types: &["text", "int128", "int128"],
            nullable: &[false, true, false],
        },
    ];
    for (query, template) in checks.iter().zip(&templates) {
        db.register_view(query.id, id(template["name"].as_str().unwrap()), query.sql)
            .unwrap();
    }
    let history = [
        vec![
            insert(CUSTOMERS, vec![i(7), t("Retail")]),
            insert(ORDERS, vec![i(1), i(7), i(1200), t("Retail")]),
        ],
        vec![upsert(CUSTOMERS, vec![i(7), t("Business")])],
    ];
    let mut model = Model::empty(&db);
    let mut oracle = OracleClient::new().unwrap();
    for (index, operations) in history.iter().enumerate() {
        db.apply_batch(&batch(operations.clone())).unwrap();
        model.apply(operations);
        verify(
            &db,
            &model,
            &checks,
            &mut oracle,
            &format!("revenue-templates-{index}"),
            &history[..=index],
        );
    }
    let result = |segment| {
        BTreeMap::from([(
            vec![
                t(segment),
                Value::Int128(Some(1200)),
                Value::Int128(Some(1)),
            ],
            1,
        )])
    };
    assert_eq!(
        db.snapshot(VIEW).unwrap().result.rows(),
        &result("Business")
    );
    assert_eq!(db.snapshot(VIEW2).unwrap().result.rows(), &result("Retail"));
}

#[test]
fn counted_aggregates_and_distinct_preserve_duplicates_and_nulls_under_retractions() {
    let mut db = Database::new(Limits::default());
    db.create_table(
        ORDERS,
        id("orders"),
        schema(&[
            ("id", DataType::Int64, false),
            ("bucket", DataType::Int64, false),
            ("amount", DataType::Int64, true),
            ("segment", DataType::Text, true),
        ]),
    )
    .unwrap();
    let checks = [
        Check {
            id: VIEW,
            sql: "SELECT bucket, MIN(amount) AS low, MAX(segment) AS high, COUNT(DISTINCT amount) AS prices, COUNT(DISTINCT segment) AS segments FROM orders GROUP BY bucket",
            types: &["int64", "int64", "text", "int128", "int128"],
            nullable: &[false, true, true, false, false],
        },
        Check {
            id: VIEW2,
            sql: "SELECT DISTINCT bucket, amount, segment FROM orders",
            types: &["int64", "int64", "text"],
            nullable: &[false, true, true],
        },
        Check {
            id: "44444444-4444-4444-8444-444444444445",
            sql: "SELECT MIN(segment) AS first, MAX(amount) AS high, COUNT(DISTINCT amount) AS prices FROM orders",
            types: &["text", "int64", "int128"],
            nullable: &[true, true, false],
        },
    ];
    for (index, query) in checks.iter().enumerate() {
        db.register_view(query.id, id(&format!("counted_{index}")), query.sql)
            .unwrap();
    }
    let row = |id_value, bucket, amount, segment: Option<&str>| {
        vec![
            i(id_value),
            i(bucket),
            Value::Int64(amount),
            Value::Text(segment.map(str::to_owned)),
        ]
    };
    let history = [
        vec![
            insert(ORDERS, row(1, 7, Some(-10), Some("Z"))),
            insert(ORDERS, row(2, 7, Some(-10), Some("Z"))),
            insert(ORDERS, row(3, 7, Some(10), Some("A"))),
            insert(ORDERS, row(4, 7, None, None)),
            insert(ORDERS, row(5, 7, None, None)),
            insert(ORDERS, row(6, 9, None, None)),
        ],
        vec![delete(ORDERS, 1), delete(ORDERS, 4)],
        vec![delete(ORDERS, 2)],
        vec![
            delete(ORDERS, 3),
            insert(ORDERS, row(7, 7, Some(10), Some("A"))),
            upsert(ORDERS, row(6, 7, Some(15), Some("Ö"))),
        ],
        vec![delete(ORDERS, 7), delete(ORDERS, 6)],
        vec![delete(ORDERS, 5)],
    ];
    let mut model = Model::empty(&db);
    let mut oracle = OracleClient::new().unwrap();
    verify(&db, &model, &checks, &mut oracle, "counted-empty", &[]);
    for (index, operations) in history.iter().enumerate() {
        db.apply_batch(&batch(operations.clone())).unwrap();
        model.apply(operations);
        verify(
            &db,
            &model,
            &checks,
            &mut oracle,
            &format!("counted-{index}"),
            &history[..=index],
        );
    }
}

#[test]
fn oracle_matches_decimal_aggregates_after_corrections() {
    let mut db = Database::new(Limits::default());
    let amount = DecimalType::new(28, 2).unwrap();
    db.create_table(
        ORDERS,
        id("orders"),
        schema(&[
            ("id", DataType::Int64, false),
            ("currency", DataType::Text, false),
            ("amount", DataType::Decimal(amount), true),
        ]),
    )
    .unwrap();
    let template: serde_json::Value =
        serde_json::from_str(include_str!("../../../fixtures/currency-totals.json")).unwrap();
    const MEAN: &str = "44444444-4444-4444-8444-444444444445";
    let checks = [
        Check {
            id: VIEW,
            sql: "SELECT currency, SUM(amount) AS total, MIN(amount) AS low, MAX(amount) AS high, COUNT(DISTINCT amount) AS prices FROM orders GROUP BY currency",
            types: &[
                "text",
                "decimal(38,2)",
                "decimal(28,2)",
                "decimal(28,2)",
                "int128",
            ],
            nullable: &[false, true, true, true, false],
        },
        Check {
            id: VIEW2,
            sql: template["sql"].as_str().unwrap(),
            types: &["text", "decimal(38,2)", "int128"],
            nullable: &[false, true, false],
        },
        Check {
            id: MEAN,
            // DuckDB AVG returns DOUBLE. Compute the quotient and remainder of
            // the exact sum scaled to six places, using DuckDB integer division.
            sql: "WITH totals AS (
                    SELECT currency, CAST(SUM(amount) * 100 AS HUGEINT) * 10000 AS scaled, COUNT(amount) AS n
                    FROM orders GROUP BY currency
                  ), parts AS (
                    SELECT currency, SIGN(scaled) AS direction, n,
                           ABS(scaled) // NULLIF(n, 0) AS q, ABS(scaled) % NULLIF(n, 0) AS r
                    FROM totals
                  ) SELECT currency, CAST(direction *
                    (q + CASE WHEN 2*r > n OR (2*r = n AND q % 2 = 1) THEN 1 ELSE 0 END)
                    * 0.000001 AS DECIMAL(38,6)) AS mean FROM parts",
            types: &["text", "decimal(38,6)"],
            nullable: &[false, true],
        },
    ];
    db.register_view(VIEW, id("currency_totals"), checks[0].sql)
        .unwrap();
    db.register_view(VIEW2, id(template["name"].as_str().unwrap()), checks[1].sql)
        .unwrap();
    db.register_view(
        MEAN,
        id("currency_average"),
        "SELECT currency, AVG(amount) AS mean FROM orders GROUP BY currency",
    )
    .unwrap();
    let order = |key, currency: &str, value: Option<&str>| {
        vec![
            i(key),
            t(currency),
            value.map_or(Value::Decimal(amount, None), |input| {
                Value::parse_decimal(amount, input).unwrap()
            }),
        ]
    };
    let history = [
        vec![
            insert(
                ORDERS,
                order(1, "USD", Some("99999999999999999999999999.99")),
            ),
            insert(
                ORDERS,
                order(2, "USD", Some("99999999999999999999999999.99")),
            ),
            insert(ORDERS, order(3, "EUR", Some("-0.01"))),
            insert(ORDERS, order(4, "EUR", None)),
        ],
        vec![
            delete(ORDERS, 2),
            upsert(ORDERS, order(1, "EUR", Some("0.01"))),
        ],
        vec![delete(ORDERS, 1), delete(ORDERS, 3)],
        vec![delete(ORDERS, 4)],
        (10..42)
            .map(|key| {
                insert(
                    ORDERS,
                    order(key, "GBP", Some(if key == 10 { "-0.01" } else { "0.00" })),
                )
            })
            .collect(),
        vec![upsert(ORDERS, order(10, "GBP", Some("-0.03")))],
        vec![delete(ORDERS, 10)],
    ];
    let mut model = Model::empty(&db);
    let mut oracle = OracleClient::new().unwrap();
    verify(&db, &model, &checks, &mut oracle, "decimal-empty", &[]);
    for (index, operations) in history.iter().enumerate() {
        db.apply_batch(&batch(operations.clone())).unwrap();
        model.apply(operations);
        verify(
            &db,
            &model,
            &checks,
            &mut oracle,
            &format!("decimal-{index}"),
            &history[..=index],
        );
    }
}

#[test]
fn checker_failures_are_classified_without_becoming_successful_comparisons() {
    let mut client = OracleClient::new().unwrap();
    let response=client.exchange(&json!({"tables":[],"queries":[{"id":"q","sql":"SELECT * FROM read_csv('/private/tmp/oracle-private-sentinel.csv')","types":["int64"]}]})).unwrap();
    assert_eq!(response["outcome"], "checker_error");
    assert_eq!(response["code"], "PERMISSION_DENIED");
}

#[test]
fn oracle_matches_utc_column_comparison_and_join_after_corrections() {
    let mut db = Database::new(Limits::default());
    let time = DataType::TimestampUtc;
    db.create_table(
        ORDERS,
        id("events"),
        schema(&[
            ("id", DataType::Int64, false),
            ("occurred", time, true),
            ("observed", time, false),
        ]),
    )
    .unwrap();
    db.create_table(
        CUSTOMERS,
        id("labels"),
        schema(&[
            ("id", DataType::Int64, false),
            ("instant", time, true),
            ("code", DataType::Text, false),
        ]),
    )
    .unwrap();
    for (sql, code) in [
        (
            "SELECT occurred FROM events WHERE occurred = 0",
            "TYPE_MISMATCH",
        ),
        (
            "SELECT occurred FROM events JOIN labels ON events.occurred = labels.id",
            "TYPE_MISMATCH",
        ),
        (
            "SELECT occurred - observed AS elapsed FROM events",
            "UNSUPPORTED_SQL",
        ),
        ("SELECT SUM(occurred) AS total FROM events", "TYPE_MISMATCH"),
        ("SELECT AVG(occurred) AS mean FROM events", "TYPE_MISMATCH"),
    ] {
        assert_eq!(
            rowvane_core::sql::bind(sql, db.catalog()).unwrap_err().code,
            code
        );
    }
    let checks = [Check {
        id: VIEW,
        sql: "SELECT e.occurred, l.code FROM events e LEFT JOIN labels l ON e.occurred = l.instant WHERE e.occurred < e.observed OR e.occurred IS NULL",
        types: &["timestamp_utc", "text"],
        nullable: &[true, true],
    }];
    db.register_view(VIEW, id("event_labels"), checks[0].sql)
        .unwrap();
    let stamp = |time| Value::TimestampUtc(time);
    let event = |id, occurred, observed| vec![i(id), stamp(occurred), stamp(Some(observed))];
    let label = |id, instant, code| vec![i(id), stamp(instant), t(code)];
    let history = [
        vec![
            insert(ORDERS, event(1, Some(i64::MIN), 1)),
            insert(ORDERS, event(2, None, 1)),
            insert(ORDERS, event(3, Some(i64::MAX), 1)),
            insert(CUSTOMERS, label(1, Some(i64::MIN), "edge")),
            insert(CUSTOMERS, label(2, Some(i64::MIN), "edge")),
            insert(CUSTOMERS, label(3, None, "unexpected")),
        ],
        vec![
            delete(CUSTOMERS, 2),
            upsert(ORDERS, event(1, Some(0), 1)),
            upsert(ORDERS, event(3, Some(0), 1)),
            insert(CUSTOMERS, label(4, Some(0), "epoch")),
        ],
        vec![delete(CUSTOMERS, 4), delete(ORDERS, 2)],
    ];
    let mut oracle = OracleClient::new().unwrap();
    let mut model = Model::empty(&db);
    for (index, operations) in history.iter().enumerate() {
        db.apply_batch(&batch(operations.clone())).unwrap();
        model.apply(operations);
        verify(
            &db,
            &model,
            &checks,
            &mut oracle,
            &format!("utc-{index}"),
            &history[..=index],
        );
    }
}

#[test]
fn checker_timeout_terminates_its_owned_child_and_reports_no_match() {
    let mut client = OracleClient::new().unwrap();
    assert_eq!(
        client.exchange(&json!({"tables":[],"queries":[]})).unwrap()["outcome"],
        "ok"
    );
    client.set_timeout(Duration::from_millis(100));
    let error=client.exchange(&json!({"tables":[],"queries":[{"id":"q","sql":"SELECT SUM(random()) AS n FROM range(1000000000)","types":["int128"]}]})).unwrap_err();
    assert_eq!(error, "CHECKER_TIMEOUT");
    assert!(client.exited());
}

#[test]
#[should_panic(expected = "RESULT_MISMATCH")]
fn comparison_rejects_an_intentionally_wrong_result_as_a_mismatch() {
    let mut db = orders(Limits::default());
    db.register_view(VIEW, id("counts"), "SELECT COUNT(*) AS n FROM orders")
        .unwrap();
    let mut model = Model::empty(&db);
    let operations = vec![insert(ORDERS, order(1, 1, None))];
    db.apply_batch(&batch(operations.clone())).unwrap();
    model.apply(&operations);
    // Same declared schema, deliberately different semantics: NULL contributes
    // to COUNT(*) but not COUNT(amount_minor). A set-only/empty comparison must fail.
    let checks = [Check {
        id: VIEW,
        sql: "SELECT COUNT(amount_minor) AS n FROM orders",
        types: &["int128"],
        nullable: &[false],
    }];
    verify(
        &db,
        &model,
        &checks,
        &mut OracleClient::new().unwrap(),
        "intentional-mismatch",
        &[operations],
    );
}

#[test]
fn independent_oracle_matches_every_canonical_demo_commit() {
    let mut db = orders(Limits::default());
    customers(&mut db);
    db.register_view(VIEW, id("revenue"), REVENUE).unwrap();
    let checks = [Check {
        id: VIEW,
        sql: REVENUE,
        types: &["text", "int128", "int128", "int128"],
        nullable: &[false, true, false, false],
    }];
    let mut model = Model::empty(&db);
    let mut client = OracleClient::new().unwrap();
    let mut history = Vec::new();
    verify(&db, &model, &checks, &mut client, "demo-empty", &history);
    let steps = vec![
        demo_operations(),
        vec![upsert(ORDERS, order(102, 1, Some(4500)))],
        vec![upsert(CUSTOMERS, vec![i(1), t("Business")])],
        vec![delete(ORDERS, 103)],
        vec![
            upsert(CUSTOMERS, vec![i(3), t("Business")]),
            upsert(ORDERS, order(104, 3, Some(6000))),
        ],
        vec![insert(CUSTOMERS, vec![i(99), t("Business")])],
    ];
    for (index, operations) in steps.into_iter().enumerate() {
        model.apply(&operations);
        db.apply_batch(&batch(operations.clone())).unwrap();
        history.push(operations);
        verify(
            &db,
            &model,
            &checks,
            &mut client,
            &format!("demo-S{index}"),
            &history,
        );
    }
}

struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}
const VIEW3: &str = "55555555-5555-4555-8555-555555555555";
const VIEW4: &str = "66666666-6666-4666-8666-666666666666";
const GLOBAL: &str = "SELECT COUNT(*) AS n, COUNT(amount_minor) AS priced, SUM(amount_minor) AS total FROM orders WHERE amount_minor >= 0 OR amount_minor IS NULL";
const PROJECTION: &str = "SELECT customer_id FROM orders WHERE amount_minor <> 0";
const HIDDEN: &str = "SELECT COUNT(*) AS n FROM orders GROUP BY customer_id";

#[test]
fn independent_key_permutations_and_inverse_batches_preserve_exact_bags() {
    let permutations = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let facts = [
        insert(CUSTOMERS, vec![i(1), t("A")]),
        insert(ORDERS, order(1, 1, Some(i64::MIN))),
        insert(ORDERS, order(2, 1, None)),
    ];
    let mut reference = None;
    let checks = [Check {
        id: VIEW,
        sql: REVENUE,
        types: &["text", "int128", "int128", "int128"],
        nullable: &[false, true, false, false],
    }];
    let mut client = OracleClient::new().unwrap();
    for (index, permutation) in permutations.into_iter().enumerate() {
        let mut db = orders(Limits::default());
        customers(&mut db);
        db.register_view(VIEW, id("revenue"), REVENUE).unwrap();
        let mut model = Model::empty(&db);
        let empty = db.snapshot(VIEW).unwrap().result;
        let operations = permutation
            .into_iter()
            .map(|i| facts[i].clone())
            .collect::<Vec<_>>();
        model.apply(&operations);
        db.apply_batch(&batch(operations.clone())).unwrap();
        let mut history = vec![operations];
        verify(
            &db,
            &model,
            &checks,
            &mut client,
            &format!("permutation-{index}"),
            &history,
        );
        let result = db.snapshot(VIEW).unwrap().result;
        if let Some(reference) = &reference {
            assert_eq!(&result, reference);
        } else {
            reference = Some(result);
        }
        let inverse = vec![delete(CUSTOMERS, 1), delete(ORDERS, 1), delete(ORDERS, 2)];
        model.apply(&inverse);
        db.apply_batch(&batch(inverse.clone())).unwrap();
        history.push(inverse);
        verify(
            &db,
            &model,
            &checks,
            &mut client,
            &format!("inverse-{index}"),
            &history,
        );
        assert_eq!(db.snapshot(VIEW).unwrap().result, empty);
    }
}

#[test]
fn generated_mutation_prefixes_match_independent_base_model_and_four_sql_queries() {
    let seeds = std::env::var("ROWVANE_ORACLE_SEEDS")
        .map(|s| s.parse::<u64>().unwrap())
        .unwrap_or(16);
    let steps = std::env::var("ROWVANE_ORACLE_STEPS")
        .map(|s| s.parse::<usize>().unwrap())
        .unwrap_or(64);
    assert!(seeds > 0 && steps > 0);
    for seed in 1..=seeds {
        let mut db = Database::new(Limits::default());
        db.create_table(
            ORDERS,
            id("orders"),
            schema(&[
                ("id", DataType::Int64, false),
                ("customer_id", DataType::Int64, true),
                ("amount_minor", DataType::Int64, true),
            ]),
        )
        .unwrap();
        db.create_table(
            CUSTOMERS,
            id("customers"),
            schema(&[
                ("id", DataType::Int64, false),
                ("segment", DataType::Text, true),
            ]),
        )
        .unwrap();
        let checks = [
            Check {
                id: VIEW,
                sql: REVENUE,
                types: &["text", "int128", "int128", "int128"],
                nullable: &[true, true, false, false],
            },
            Check {
                id: VIEW2,
                sql: GLOBAL,
                types: &["int128", "int128", "int128"],
                nullable: &[false, false, true],
            },
            Check {
                id: VIEW3,
                sql: PROJECTION,
                types: &["int64"],
                nullable: &[true],
            },
            Check {
                id: VIEW4,
                sql: HIDDEN,
                types: &["int128"],
                nullable: &[false],
            },
        ];
        for (index, check) in checks.iter().enumerate() {
            db.register_view(check.id, id(&format!("query_{index}")), check.sql)
                .unwrap();
        }
        let mut model = Model::empty(&db);
        let mut client = OracleClient::new().unwrap();
        let mut random = Random(seed);
        let mut history = Vec::new();
        verify(
            &db,
            &model,
            &checks,
            &mut client,
            &format!("seed-{seed}-empty"),
            &history,
        );
        for step in 0..steps {
            let before_commit = db.commit();
            let operations = if step % 13 == 5 {
                vec![
                    upsert(CUSTOMERS, vec![i(1), t("must-not-partially-apply")]),
                    upsert(ORDERS, vec![i(1), i(1), t("wrong amount type")]),
                ]
            } else {
                let mut operations = Vec::new();
                let mut preview = model.clone();
                for _ in 0..1 + random.next() % 4 {
                    let which = random.next() % 4;
                    let key =
                        1 + (random.next() % if which.is_multiple_of(2) { 12 } else { 4 }) as i64;
                    let table = if which.is_multiple_of(2) {
                        ORDERS
                    } else {
                        CUSTOMERS
                    };
                    let operation = if which >= 2 {
                        delete(table, key)
                    } else {
                        let row = if table == ORDERS {
                            let customer = match random.next() % 7 {
                                0 => Value::Int64(None),
                                n => i(n as i64),
                            };
                            let amount = match random.next() % 8 {
                                0 => None,
                                1 => Some(i64::MIN),
                                2 => Some(i64::MAX),
                                3 => Some(0),
                                n => Some(n as i64 - 5),
                            };
                            vec![i(key), customer, Value::Int64(amount)]
                        } else {
                            let segment = match random.next() % 5 {
                                0 => Value::Text(None),
                                1 => t("A"),
                                2 => t("B"),
                                3 => t("é"),
                                _ => t("e\u{301}"),
                            };
                            vec![i(key), segment]
                        };
                        if !preview.contains(table, &i(key)) && random.next().is_multiple_of(2) {
                            insert(table, row)
                        } else {
                            upsert(table, row)
                        }
                    };
                    preview.apply(std::slice::from_ref(&operation));
                    operations.push(operation);
                }
                operations
            };
            let result = db.apply_batch(&batch(operations.clone()));
            history.push(operations.clone());
            if step % 13 == 5 {
                assert_eq!(result.unwrap_err().code, "TYPE_MISMATCH");
                assert_eq!(db.commit(), before_commit);
            } else {
                assert_eq!(
                    result
                        .unwrap_or_else(|e| panic!("seed {seed}, step {step}: {e}"))
                        .commit,
                    before_commit + 1
                );
                model.apply(&operations);
            }
            verify(
                &db,
                &model,
                &checks,
                &mut client,
                &format!("seed-{seed}-step-{step}"),
                &history,
            );
        }
    }
}
