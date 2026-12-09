use super::*;
use serde_json::json;
use std::{collections::BTreeMap, path::Path};

fn cut(document: &Value) -> Value {
    json!({
        "instance_id": document["instance_id"],
        "run_id": document["run_id"],
        "published_commit": document["published_commit"],
    })
}

async fn preview(address: SocketAddr, auth: &str, expected: &Value, sql: &str) -> (u16, Value) {
    let body = json!({"expected": expected, "sql": sql}).to_string();
    let request = format!(
        "POST /api/v1/queries/preview HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    exchange(address, &request).await
}

async fn get(address: SocketAddr, auth: &str, route: &str) -> Value {
    let request = format!("GET /api/v1/{route} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (code, reply) = exchange(address, &request).await;
    assert_eq!(code, 200, "{reply}");
    reply
}

fn persisted_bytes(path: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        let file_type = entry.file_type().unwrap();
        if file_type.is_dir() {
            files.extend(persisted_bytes(&entry.path()));
        } else if file_type.is_file() {
            files.insert(entry.path(), fs::read(entry.path()).unwrap());
        }
    }
    files
}

#[tokio::test]
async fn query_preview_matches_a_durable_left_join_without_writing_the_workspace() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("0c66a3af-338d-4fa4-8fd2-{n:012x}");
    let (orders, customers, producer, view) = (id(1), id(2), id(3), id(4));
    for (table, name, first, second, ty) in [
        (&orders, "orders", 11, "customer", "int64"),
        (&customers, "customers", 13, "label", "text"),
    ] {
        catalog_fixture_post(
            address,
            &auth,
            "catalog/tables",
            json!({
                "table_id": table, "definition": {
                    "name": name, "primary_key_column_id": id(first),
                    "columns": [
                        {"column_id":id(first),"name":"id","type":"int64","nullable":false},
                        {"column_id":id(first+1),"name":second,"type":ty,"nullable":false},
                    ],
                },
            }),
        )
        .await;
    }
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({"producer_id":producer,"definition":{"label":"query preview fixture"}}),
    )
    .await;
    let int = |value: &str| json!({"type":"int64","value":value});
    let text = |value: Option<&str>| json!({"type":"text","value":value});
    let large = "9007199254740993";
    let loaded = catalog_fixture_post(
        address,
        &auth,
        "transactions",
        json!({
            "producer_id":producer,"sequence":"1","expected_commit":null,"mutations":[
                {"op":"insert","table_id":orders,"row":[int("1"),int("23")]},
                {"op":"insert","table_id":orders,"row":[int("2"),int("23")]},
                {"op":"insert","table_id":orders,"row":[int("3"),int(large)]},
                {"op":"insert","table_id":customers,"row":[int("23"),text(Some("current"))]},
            ],
        }),
    )
    .await;
    let cut = cut(&loaded);
    let sql = "SELECT o.customer, c.label FROM orders o LEFT JOIN customers c ON o.customer = c.id";
    let before_status = get(address, &auth, "status").await;
    let before_catalog = get(address, &auth, "catalog").await;
    let data = roots.0.join("data");
    let before = persisted_bytes(&data);
    assert!(!before.is_empty());
    assert_eq!(preview(address, "", &cut, sql).await.0, 401);
    let (code, sample) = preview(address, &auth, &cut, sql).await;
    assert_eq!(code, 200, "{sample}");
    assert_eq!(sample["instance_id"], cut["instance_id"]);
    assert_eq!(sample["run_id"], cut["run_id"]);
    assert_eq!(sample["published_commit"], cut["published_commit"]);
    assert_eq!(sample["total_rows"], "2");
    assert_eq!(sample["total_multiplicity"], "3");
    assert_eq!(sample["truncated"], false);
    assert_eq!(
        sample["rows"],
        json!([
            {"values":[int("23"),text(Some("current"))],"multiplicity":"2"},
            {"values":[int(large),text(None)],"multiplicity":"1"},
        ])
    );
    assert_eq!(
        sample["columns"],
        json!([
            {"name":"customer","data_type":"int64","nullable":false},
            {"name":"label","data_type":"text","nullable":true},
        ])
    );
    let after_status = get(address, &auth, "status").await;
    let after_catalog = get(address, &auth, "catalog").await;
    for field in [
        "published_commit",
        "event_cursor",
        "usage",
        "checkpoint",
        "wal",
    ] {
        assert_eq!(before_status[field], after_status[field]);
    }
    for field in ["published_commit", "operations", "tables", "views"] {
        assert_eq!(before_catalog[field], after_catalog[field]);
    }
    assert!(
        persisted_bytes(&data) == before,
        "preview changed persisted workspace bytes"
    );
    let built = catalog_fixture_post(
        address,
        &auth,
        "catalog/view-builds",
        json!({
            "view_id":view,"operation_id":id(5),"name":"checked report",
            "expected_commit":cut["published_commit"],"sql":sql,
        }),
    )
    .await;
    let result = get(address, &auth, &format!("views/{view}/snapshot")).await;
    assert_eq!(built["published_commit"], result["published_commit"]);
    assert_eq!(result["columns"], sample["columns"]);
    assert_eq!(result["rows"], sample["rows"]);
    let (code, stale) = preview(address, &auth, &cut, sql).await;
    assert_eq!(code, 409, "{stale}");
    assert_eq!(stale["error"]["code"], "QUERY_CUT_CHANGED");
    assert!(stale.get("rows").is_none());
    let corrected = catalog_fixture_post(address, &auth, "transactions", json!({
        "producer_id":producer,"sequence":"2","expected_commit":built["published_commit"],"mutations":[
            {"op":"insert","table_id":customers,"row":[int(large),text(Some("joined later"))]},
        ],
    })).await;
    let current = json!({
        "instance_id":corrected["instance_id"],"run_id":corrected["run_id"],
        "published_commit":corrected["published_commit"],
    });
    let (code, updated) = preview(address, &auth, &current, sql).await;
    assert_eq!(code, 200, "{updated}");
    assert_eq!(
        updated["rows"][1]["values"],
        json!([int(large), text(Some("joined later"))])
    );
    assert_eq!(
        updated["rows"],
        get(address, &auth, &format!("views/{view}/snapshot")).await["rows"]
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn query_preview_cli_requires_consent_before_printing_encrypted_rows() {
    let options = StoreOptions {
        workspace_key: Some(std::sync::Arc::new(
            rowvane_core::privacy::WorkspaceKey::generate().unwrap(),
        )),
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let server = Server::bind_options(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
        None,
        None,
        options,
    )
    .await
    .unwrap();
    let (address, auth, stop, task) = start_submit_server(server, &roots.0).await;
    let id = |n| format!("ee430cdb-1a8f-40b9-9c07-{n:012x}");
    let (table, key, producer) = (id(1), id(2), id(3));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"items","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"item","type":"text","nullable":false},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({"producer_id":producer,"definition":{"label":"encrypted preview fixture"}}),
    )
    .await;
    let sample = "preview-local-fixture";
    let row = json!([{"type":"text","value":sample}]);
    let loaded = catalog_fixture_post(
        address,
        &auth,
        "transactions",
        json!({
            "producer_id":producer,"sequence":"1","expected_commit":null,"mutations":[
                {"table_id":table,"op":"insert","row":row},
            ],
        }),
    )
    .await;
    let sql_file = roots.0.join("draft.sql");
    fs::write(&sql_file, "SELECT item FROM items").unwrap();
    let args = [
        "preview-query",
        "--runtime-dir",
        "runtime",
        "--input",
        "draft.sql",
    ];
    let refused = run_cli(&roots.0, &args).await;
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    let message = String::from_utf8_lossy(&refused.stderr);
    assert!(
        message.contains("PLAINTEXT_EXPORT_CONFIRMATION"),
        "{message}"
    );
    assert!(!message.contains(sample));

    let consent = [args.as_slice(), &["--confirm-plaintext", "yes"]].concat();
    let confirmed = submit_receipt(run_cli(&roots.0, &consent).await);
    assert_eq!(cut(&confirmed), cut(&loaded));
    assert_eq!(confirmed["total_rows"], "1");
    assert_eq!(confirmed["total_multiplicity"], "1");
    assert_eq!(
        confirmed["rows"],
        json!([{"values":row,"multiplicity":"1"}])
    );
    fs::write(&sql_file, [0xff]).unwrap();
    let invalid = run_cli(&roots.0, &consent).await;
    assert!(!invalid.status.success() && invalid.stdout.is_empty());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("QUERY_INPUT"));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn query_preview_cli_discards_a_held_reply_after_runtime_alias_moves() {
    use std::{os::unix::fs::symlink, time::Duration};

    let roots = Roots::new();
    let other = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let (_, _, stop_other, other_task) = start_client_server(&other).await;
    let table = "ee430cdb-1a8f-40b9-9c07-000000000011";
    let key = "ee430cdb-1a8f-40b9-9c07-000000000012";
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"items","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
            ]},
        }),
    )
    .await;
    fs::write(
        roots.0.join("draft.sql"),
        "SELECT COUNT(*) AS original FROM items",
    )
    .unwrap();
    let alias = roots.0.join("selected");
    symlink(".", &alias).unwrap();
    let session_path = roots.0.join("runtime/session.json");
    let session = fs::read_to_string(&session_path).unwrap();
    let mut relayed: Value = serde_json::from_str(&session).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let alternate = other.0.clone();
    let relay = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (socket, method, request) = relay_request(socket, address).await;
        assert_eq!(method, "GET /api/v1/status HTTP/1.1\r\n");
        let (code, reply) = exchange_text(address, &request).await;
        assert_eq!(code, 200);
        relay_reply(socket, code, &reply).await;

        let (socket, _) = listener.accept().await.unwrap();
        let (socket, method, request) = relay_request(socket, address).await;
        assert_eq!(method, "POST /api/v1/queries/preview HTTP/1.1\r\n");
        let (code, reply) = exchange_text(address, &request).await;
        assert_eq!(code, 200);
        let staged = alias.with_extension("next");
        symlink(alternate, &staged).unwrap();
        fs::rename(staged, alias).unwrap();
        relay_reply(socket, code, &reply).await;
    });
    let output = timeout(
        Duration::from_secs(5),
        run_cli(
            &roots.0,
            &[
                "preview-query",
                "--runtime-dir",
                "selected/runtime",
                "--input",
                "draft.sql",
            ],
        ),
    )
    .await
    .unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && output.stdout.is_empty() && error.contains("WORKSPACE_CHANGED"),
        "{error}"
    );
    relay.await.unwrap();
    fs::write(&session_path, session).unwrap();
    stop.send(()).unwrap();
    stop_other.send(()).unwrap();
    task.await.unwrap().unwrap();
    other_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn query_preview_bounds_input_scans_and_join_candidates_even_with_no_view_slot() {
    let options = StoreOptions {
        limits: rowvane_core::limits::Limits {
            max_views: 1,
            ..Default::default()
        },
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let server = Server::bind_options(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
        None,
        None,
        options,
    )
    .await
    .unwrap();
    let (address, auth, stop, task) = start_submit_server(server, &roots.0).await;
    let id = |number| format!("d24b2f15-31c8-4c04-9eac-{number:012x}");
    let (left, right, empty, scans, producer) = (id(1), id(2), id(3), id(4), id(5));
    for (table, name, key) in [
        (&left, "left_items", id(11)),
        (&right, "right_items", id(12)),
        (&empty, "empty_items", id(13)),
        (&scans, "scan_items", id(14)),
    ] {
        catalog_fixture_post(
            address,
            &auth,
            "catalog/tables",
            json!({
                "table_id":table,"definition":{"name":name,"primary_key_column_id":key,"columns":[
                    {"column_id":key,"name":"id","type":"int64","nullable":false},
                ]},
            }),
        )
        .await;
    }
    let registered = catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":id(6),"name":"reserved_view","sql":"SELECT id FROM left_items",
        }),
    )
    .await;
    let (code, zero) = preview(
        address,
        &auth,
        &cut(&registered),
        "SELECT COUNT(*) AS n FROM empty_items",
    )
    .await;
    assert_eq!(code, 200, "{zero}");
    assert_eq!(
        zero["rows"],
        json!([{"values":[{"type":"int128","value":"0"}],"multiplicity":"1"}])
    );
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({"producer_id":producer,"definition":{"label":"bounded previews fixture"}}),
    )
    .await;
    let mut loaded = Value::Null;
    for (sequence, table, start, end) in [
        (1, &left, 0, 100),
        (2, &right, 0, 101),
        (3, &scans, 0, 1000),
        (4, &scans, 1000, 2000),
        (5, &scans, 2000, 2001),
    ] {
        let mutations: Vec<_> = (start..end)
            .map(|key| {
                json!({
                    "op":"insert","table_id":table,"row":[{"type":"int64","value":key.to_string()}],
                })
            })
            .collect();
        loaded = catalog_fixture_post(address, &auth, "transactions", json!({
            "producer_id":producer,"sequence":sequence.to_string(),"expected_commit":null,"mutations":mutations,
        })).await;
    }
    let cut = cut(&loaded);
    for sql in [
        "SELECT l.id FROM left_items l INNER JOIN right_items r ON l.id = r.id",
        "SELECT s.id FROM scan_items s INNER JOIN empty_items e ON s.id = e.id",
        "SELECT s.id FROM scan_items s LEFT JOIN empty_items e ON s.id = e.id",
    ] {
        let (code, result) = preview(address, &auth, &cut, sql).await;
        assert_eq!(code, 413, "{result}");
        assert_eq!(result["error"]["code"], "QUERY_PREVIEW_LIMIT");
        assert!(result.get("rows").is_none());
    }
    let (code, bounded) = preview(address, &auth, &cut, "SELECT id FROM left_items").await;
    assert_eq!(code, 200, "{bounded}");
    assert_eq!(bounded["total_rows"], "100");
    assert_eq!(bounded["rows"].as_array().unwrap().len(), 20);
    assert_eq!(bounded["truncated"], true);
    assert_eq!(bounded["rows"][19]["values"][0]["value"], "19");
    let mut wrong_run = cut.clone();
    wrong_run["run_id"] = json!(id(99));
    let (code, result) = preview(address, &auth, &wrong_run, "SELECT id FROM left_items").await;
    assert_eq!(code, 409);
    assert!(result.get("rows").is_none());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn query_preview_refuses_cold_and_clocked_queries() {
    for disk_state in [false, true] {
        let options = StoreOptions {
            disk_state,
            ..StoreOptions::default()
        };
        let roots = Roots::with_options(options.clone());
        let server = Server::bind_options(
            "127.0.0.1:0".parse().unwrap(),
            &roots.0.join("data"),
            &roots.0.join("runtime"),
            None,
            None,
            options,
        )
        .await
        .unwrap();
        let (address, auth, stop, task) = start_submit_server(server, &roots.0).await;
        let id = |n| format!("d93b1a7e-b2b4-41ea-ba84-{n:012x}");
        let (table, key, time) = (id(1), id(2), id(3));
        let created = catalog_fixture_post(address, &auth, "catalog/tables", json!({
            "table_id":table,"definition":{"name":"readings","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":time,"name":"observed","type":"timestamp_utc","nullable":false},
            ]},
        })).await;
        let statement = if disk_state {
            "SELECT id FROM readings"
        } else {
            "SELECT TUMBLE_START(observed, 60000000, 0, 0, 60000000) AS bucket, COUNT(*) AS total FROM readings GROUP BY TUMBLE_START(observed, 60000000, 0, 0, 60000000)"
        };
        let (code, refused) = preview(address, &auth, &cut(&created), statement).await;
        assert_eq!(code, 400, "{refused}");
        assert_eq!(refused["error"]["code"], "QUERY_PREVIEW_UNSUPPORTED");
        if !disk_state {
            let registered = catalog_fixture_post(address, &auth, "sources", json!({
                "source_id":id(4),"definition":{"table_id":table,"mode":"versioned","partitions":1,"retention":"window_only"},
            })).await;
            let (code, refused) =
                preview(address, &auth, &cut(&registered), "SELECT id FROM readings").await;
            assert_eq!(code, 409, "{refused}");
            assert_eq!(refused["error"]["code"], "WINDOW_ONLY_SOURCE");
        }
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn query_preview_returns_a_whole_prefix_and_refuses_an_unfit_first_row() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |number| format!("69675468-4004-42a4-a9ed-{number:012x}");
    let (table, key, text_column, producer) = (id(1), id(2), id(3), id(4));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"items","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":text_column,"name":"payload","type":"text","nullable":false},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({"producer_id":producer,"definition":{"label":"preview encoding fixture"}}),
    )
    .await;
    let escaped = "\u{1}".repeat(16_384);
    let mut loaded = Value::Null;
    for sequence in 1..=2 {
        let start = (sequence - 1) * 6;
        let mutations: Vec<_> = (start..start + 6)
            .map(|i| {
                json!({
                    "op":"insert","table_id":table,"row":[
                        {"type":"int64","value":i.to_string()},{"type":"text","value":escaped},
                    ],
                })
            })
            .collect();
        loaded = catalog_fixture_post(address, &auth, "transactions", json!({
            "producer_id":producer,"sequence":sequence.to_string(),"expected_commit":null,"mutations":mutations,
        })).await;
    }
    let checked = cut(&loaded);
    let (code, prefix) = preview(address, &auth, &checked, "SELECT id, payload FROM items").await;
    assert_eq!(code, 200);
    assert_eq!(prefix["total_rows"], "12");
    assert_eq!(prefix["total_multiplicity"], "12");
    assert_eq!(prefix["truncated"], true);
    let rows = prefix["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 10);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row["values"][0]["value"], i.to_string());
        assert_eq!(row["values"][1]["value"].as_str().unwrap(), escaped);
    }
    assert!(prefix.to_string().len() <= 1_048_576);
    let projections = (0..12)
        .map(|i| format!("payload AS col{i}"))
        .collect::<Vec<_>>();
    let sql = format!("SELECT {} FROM items WHERE id = 0", projections.join(", "));
    let (code, refused) = preview(address, &auth, &checked, &sql).await;
    assert_eq!(code, 413, "{refused}");
    assert_eq!(refused["error"]["code"], "RESPONSE_LIMIT");
    assert!(refused.get("rows").is_none());

    let invalid_alias = format!("SELECT id AS {} FROM items", "a".repeat(16_385));
    let (code, reserved) = preview(address, &auth, &checked, &invalid_alias).await;
    assert_eq!(code, 400);
    assert!(reserved.get("rows").is_none());
    assert_eq!(cut(&get(address, &auth, "status").await), checked);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
