use super::*;
use serde_json::json;

fn cut(reply: &Value) -> Value {
    json!({
        "instance_id": reply["instance_id"],
        "run_id": reply["run_id"],
        "published_commit": reply["published_commit"],
    })
}

async fn inspect(
    address: SocketAddr,
    auth: &str,
    table: &str,
    expected: &Value,
    query: Value,
) -> (u16, Value) {
    exchange(
        address,
        &inspect_request(address, auth, table, expected, query),
    )
    .await
}

fn inspect_request(
    address: SocketAddr,
    auth: &str,
    table: &str,
    expected: &Value,
    query: Value,
) -> String {
    let body = json!({"expected": expected, "query": query}).to_string();
    format!(
        "POST /api/v1/tables/{table}/inspect HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    )
}

fn integer(value: i64) -> Value {
    json!({"type": "int64", "value": value.to_string()})
}

fn text(value: Option<&str>) -> Value {
    json!({"type": "text", "value": value})
}

#[tokio::test]
async fn table_inspection_reads_a_bounded_exact_cut_without_a_view_or_write_authority() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |number| format!("81cdab5e-bda9-4de3-9e4c-{number:012x}");
    let (table, key, label, source) = (id(1), id(2), id(3), id(4));
    let definition = json!({
        "name": "Loaded items",
        "primary_key_column_id": key,
        "columns": [
            {"column_id": key, "name": "id", "type": "int64", "nullable": false},
            {"column_id": label, "name": "label", "type": "text", "nullable": true},
        ],
    });
    let created = catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({"table_id": table, "definition": definition}),
    )
    .await;
    let preview = || json!({"kind": "preview"});
    let lookup = |key| json!({"kind": "lookup", "key": key});
    let (_, empty) = inspect(address, &auth, &table, &cut(&created), preview()).await;
    assert_eq!(empty["total_rows"], "0", "{empty}");
    assert_eq!(empty["rows"], json!([]));
    assert_eq!(empty["truncated"], false);

    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id": source,
            "definition": {"table_id": table, "mode": "versioned", "partitions": 1},
        }),
    )
    .await;
    let large = 9_007_199_254_740_993;
    let events: Vec<_> = std::iter::once(large)
        .chain((-1..21).rev())
        .map(|id| {
            json!({
                "revision": "1",
                "change": {"op": "upsert", "row": [integer(id), text(None)]},
            })
        })
        .collect();
    let loaded = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id": source, "epoch": "1", "partition": 0,
            "offset": "1", "schema_version": "1", "events": events,
        }),
    )
    .await;
    let expected = cut(&loaded);
    for field in ["instance_id", "run_id"] {
        let mut changed = expected.clone();
        changed[field] = json!(id(99));
        let (code, stale) = inspect(address, &auth, &table, &changed, preview()).await;
        assert_eq!(code, 409, "{stale}");
        assert_eq!(stale["error"]["code"], "TABLE_CUT_CHANGED");
        assert!(stale.get("rows").is_none());
    }
    assert_eq!(
        inspect(address, "", &table, &expected, preview()).await.0,
        401
    );
    assert_eq!(
        inspect(address, &auth, &id(99), &expected, preview())
            .await
            .0,
        404
    );
    let (code, sample) = inspect(address, &auth, &table, &expected, preview()).await;
    assert_eq!(code, 200, "{sample}");
    assert_eq!(cut(&sample), expected);
    assert_eq!(sample["table_id"], table);
    assert_eq!(sample["schema_version"], "1");
    assert_eq!(sample["definition"], definition);
    assert_eq!(sample["storage"], "memory");
    assert_eq!(sample["total_rows"], "23");
    assert_eq!(sample["truncated"], true);
    let ordered: Vec<_> = (-1..19)
        .map(|id| json!([integer(id), text(None)]))
        .collect();
    assert_eq!(sample["rows"], json!(ordered));

    let (code, found) = inspect(address, &auth, &table, &expected, lookup(integer(large))).await;
    assert_eq!(code, 200, "{found}");
    assert_eq!(cut(&found), expected);
    assert_eq!(found["rows"], json!([[integer(large), text(None)]]));
    assert_eq!(found["truncated"], false);
    let (code, missed) = inspect(
        address,
        &auth,
        &table,
        &expected,
        lookup(integer(large - 1)),
    )
    .await;
    assert_eq!(code, 200, "{missed}");
    assert_eq!(missed["rows"], json!([]));
    assert_eq!(missed["truncated"], false);
    for wrong in [
        text(Some("lookup-secret")),
        json!({"type":"int64","value":null}),
    ] {
        let (code, reply) = inspect(address, &auth, &table, &expected, lookup(wrong)).await;
        assert_eq!(code, 400, "{reply}");
        assert!(!reply.to_string().contains("lookup-secret"));
    }

    let migrated = catalog_fixture_post(
        address,
        &auth,
        "catalog/migrations",
        json!({
            "operation_id": id(5), "table_id": table, "expected_schema_version": "1",
            "column": {"column_id": id(6), "name": "active", "type": "bool", "nullable": true},
        }),
    )
    .await;
    let (code, stale) = inspect(address, &auth, &table, &expected, preview()).await;
    assert_eq!(code, 409, "{stale}");
    assert!(stale.get("rows").is_none());
    let (code, migrated_row) = inspect(
        address,
        &auth,
        &table,
        &cut(&migrated),
        lookup(integer(large)),
    )
    .await;
    assert_eq!(code, 200, "{migrated_row}");
    assert_eq!(migrated_row["schema_version"], "2");
    assert_eq!(
        migrated_row["definition"]["columns"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        migrated_row["rows"],
        json!([[integer(large), text(None), {"type":"bool","value":null}]])
    );
    let corrected = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id": source, "epoch": "1", "partition": 0, "offset": "2", "schema_version": "2",
            "events": [{
                "revision": "2", "change": {"op": "upsert", "row": [
                    integer(large), text(Some("corrected")), {"type":"bool","value":false},
                ]},
            }],
        }),
    )
    .await;
    let latest = cut(&corrected);
    let (code, corrected_row) =
        inspect(address, &auth, &table, &latest, lookup(integer(large))).await;
    assert_eq!(code, 200, "{corrected_row}");
    assert_eq!(cut(&corrected_row), latest);
    assert_eq!(
        corrected_row["rows"],
        json!([[integer(large), text(Some("corrected")), {"type":"bool","value":false}]])
    );
    assert_eq!(corrected_row["total_rows"], "23");
    let status = format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (code, status) = exchange(address, &status).await;
    assert_eq!(code, 200);
    assert_eq!(cut(&status), latest);
    assert!(
        status["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("table_inspection"))
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn table_inspection_text_keys_work_in_encrypted_memory_and_disk_keeps_metadata_only() {
    let id = |number| format!("02d9140d-5f31-41b2-9903-{number:012x}");
    let (table, key, note, producer) = (id(1), id(2), id(3), id(4));
    let definition = json!({
        "name": "Source items",
        "primary_key_column_id": key,
        "columns": [
            {"column_id": note, "name": "Note", "type": "text", "nullable": true},
            {"column_id": key, "name": "Code", "type": "text", "nullable": false},
        ],
    });
    let ordered = ["", "escaped\r\n\"'\\", "\u{e000}", "\u{10000}"];
    let private_content = "local fixture row";
    for disk_state in [false, true] {
        let options = StoreOptions {
            disk_state,
            workspace_key: (!disk_state).then(|| {
                std::sync::Arc::new(rowvane_core::privacy::WorkspaceKey::generate().unwrap())
            }),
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
        catalog_fixture_post(
            address,
            &auth,
            "catalog/tables",
            json!({"table_id": table, "definition": definition}),
        )
        .await;
        catalog_fixture_post(
            address,
            &auth,
            "producers",
            json!({"producer_id": producer, "definition": {"label": "inspection fixture"}}),
        )
        .await;
        let insertions: Vec<_> = ordered.iter().rev().map(|key| json!({
            "op": "insert", "table_id": table, "row": [text(Some(private_content)), text(Some(key))],
        })).collect();
        let loaded = catalog_fixture_post(
            address,
            &auth,
            "transactions",
            json!({
                "producer_id": producer, "sequence": "1", "expected_commit": null, "mutations": insertions,
            }),
        )
        .await;
        let cut = cut(&loaded);
        let (code, preview) =
            inspect(address, &auth, &table, &cut, json!({"kind":"preview"})).await;
        assert_eq!(code, 200, "{preview}");
        assert_eq!(preview["total_rows"], "4");
        assert_eq!(preview["definition"], definition);
        assert_eq!(preview["truncated"], false);
        let projected: Vec<_> = ordered
            .iter()
            .map(|key| json!([text(Some(private_content)), text(Some(key))]))
            .collect();
        if disk_state {
            assert_eq!(preview["storage"], "disk");
            assert_eq!(preview["rows"], json!([]));
        } else {
            assert_eq!(preview["storage"], "memory");
            assert_eq!(preview["rows"], json!(projected));
        }
        for (index, key) in ordered.iter().enumerate() {
            let (code, reply) = inspect(
                address,
                &auth,
                &table,
                &cut,
                json!({"kind":"lookup","key":text(Some(key))}),
            )
            .await;
            assert_eq!(code, 200, "{reply}");
            assert_eq!(reply["truncated"], false);
            assert_eq!(
                reply["rows"],
                if disk_state {
                    json!([])
                } else {
                    json!([projected[index]])
                },
            );
        }
        let (code, invalid) = inspect(
            address,
            &auth,
            &table,
            &cut,
            json!({"kind":"lookup","key":text(Some(&"x".repeat(16_385)))}),
        )
        .await;
        assert_eq!(code, 400);
        assert_eq!(invalid["error"]["code"], "INVALID_BODY");
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn table_inspection_caps_the_actual_encoded_prefix_and_preserves_later_lookup() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |number| format!("33ef60f7-5d5f-4ae1-a933-{number:012x}");
    let (table, key, payload_column, producer) = (id(1), id(2), id(3), id(4));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id": table, "definition": {
                "name": "Wide rows", "primary_key_column_id": key, "columns": [
                    {"column_id":key,"name":"id","type":"int64","nullable":false},
                    {"column_id":payload_column,"name":"payload","type":"text","nullable":false},
                ],
            },
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({"producer_id": producer, "definition": {"label": "bounded output fixture"}}),
    )
    .await;
    let payload = "\u{1}".repeat(16_384);
    let mut latest = Value::Null;
    for sequence in 1..=2 {
        let start = (sequence - 1) * 6;
        let mutations: Vec<_> = (start..start + 6)
            .map(|key| json!({"op":"insert","table_id":table,"row":[integer(key),text(Some(&payload))]}))
            .collect();
        latest = catalog_fixture_post(
            address, &auth, "transactions",
            json!({"producer_id":producer,"sequence":sequence.to_string(),"expected_commit":null,"mutations":mutations}),
        ).await;
    }
    let cut = cut(&latest);
    let request = inspect_request(address, &auth, &table, &cut, json!({"kind":"preview"}));
    let (code, wire) = exchange_text(address, &request).await;
    assert_eq!(code, 200);
    assert!(wire.len() <= 1_048_576);
    let reply: Value = serde_json::from_str(&wire).unwrap();
    assert_eq!(reply["total_rows"], "12");
    assert_eq!(reply["truncated"], true);
    let rows = reply["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 10, "fit the largest whole prefix");
    for (key, row) in rows.iter().enumerate() {
        assert_eq!(row[0], integer(key as i64));
        assert_eq!(row[1]["value"].as_str().unwrap(), payload);
    }
    let (code, last) = inspect(
        address,
        &auth,
        &table,
        &cut,
        json!({"kind":"lookup","key":integer(11)}),
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(last["rows"], json!([[integer(11), text(Some(&payload))]]));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
