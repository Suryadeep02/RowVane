use super::*;
use serde_json::json;

fn cut(reply: &Value) -> Value {
    json!({
        "instance_id":reply["instance_id"],
        "run_id":reply["run_id"],
        "published_commit":reply["published_commit"],
    })
}

async fn inspect(
    address: SocketAddr,
    auth: &str,
    source: &str,
    expected: &Value,
    key: Value,
) -> (u16, Value) {
    let body = json!({"expected":expected,"key":key}).to_string();
    let request = format!(
        "POST /api/v1/sources/{source}/keys/inspect HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    );
    exchange(address, &request).await
}

async fn key_capacity(address: SocketAddr, auth: &str) -> (u16, Value) {
    exchange(
        address,
        &format!("GET /api/v1/sources?key-capacity=yes HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await
}

async fn key_capacity_projection(
    address: SocketAddr,
    auth: &str,
    source: &str,
    expected: &Value,
    keys: Value,
) -> (u16, Value) {
    key_capacity_body(
        address,
        auth,
        source,
        json!({"expected":expected,"keys":keys}),
    )
    .await
}

async fn key_capacity_body(
    address: SocketAddr,
    auth: &str,
    source: &str,
    body: Value,
) -> (u16, Value) {
    let body = body.to_string();
    exchange(address, &format!(
        "POST /api/v1/sources/{source}/keys/capacity HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    )).await
}

#[tokio::test]
async fn source_key_reports_the_accepted_revision_after_migration_delete_and_restart() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("89f93988-8e04-4dcb-aa90-{n:012x}");
    let (table, source, primary, label) = (id(1), id(2), id(3), id(4));
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"readings","primary_key_column_id":primary,"columns":[
            {"column_id":primary,"name":"id","type":"int64","nullable":false},
            {"column_id":label,"name":"label","type":"text","nullable":true},
        ]},
    })).await;
    let registered = catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({"source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1}}),
    )
    .await;
    let key_value = "9007199254740993";
    let key = || json!({"type":"int64","value":key_value});
    let expected = cut(&registered);
    assert_eq!(key_capacity(address, "").await.0, 401);
    let (code, capacity) = key_capacity(address, &auth).await;
    assert_eq!(code, 200, "{capacity}");
    assert_eq!(cut(&capacity), expected);
    assert_eq!(
        capacity["key_capacity"],
        json!([{"source_id":source,"retained_keys":"0","key_limit":"100000","remaining_keys":"100000"}])
    );
    let legacy = format!("GET /api/v1/sources HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    assert!(
        exchange(address, &legacy)
            .await
            .1
            .get("key_capacity")
            .is_none()
    );
    assert_eq!(inspect(address, "", &source, &expected, key()).await.0, 401);
    let (code, unseen) = inspect(address, &auth, &source, &expected, key()).await;
    assert_eq!(code, 200, "{unseen}");
    assert_eq!(unseen["state"], "unseen");
    assert_eq!(unseen["revision"], Value::Null);
    assert_eq!(unseen["revision_schema_version"], Value::Null);
    assert_eq!(unseen["retirement"], Value::Null);

    let payload = "private fixture value";
    let revision = "9007199254741001";
    let upsert = json!({"op":"upsert","row":[key(),{"type":"text","value":payload}]});
    let batch = |offset, schema_version, revision, change| {
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":offset,"schema_version":schema_version,
            "events":[{"revision":revision,"change":change}],
        })
    };
    let inserted = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        batch("1", "1", revision, upsert.clone()),
    )
    .await;
    let (code, live) = inspect(address, &auth, &source, &cut(&inserted), key()).await;
    assert_eq!(code, 200, "{live}");
    assert_eq!(live["state"], "live");
    assert_eq!(live["revision"], revision);
    assert_eq!(live["revision_schema_version"], "1");
    assert_eq!(live["table_id"], table);
    assert_eq!(live["source_id"], source);
    assert_eq!(live["epoch"], "1");
    assert_eq!(cut(&live), cut(&inserted));
    let (_, capacity) = key_capacity(address, &auth).await;
    assert_eq!(cut(&capacity), cut(&inserted));
    assert_eq!(capacity["key_capacity"][0]["retained_keys"], "1");
    assert_eq!(capacity["key_capacity"][0]["remaining_keys"], "99999");
    assert!(!live.to_string().contains(key_value));
    assert!(!live.to_string().contains(payload));
    assert!(live.get("key").is_none());
    assert!(live.get("row").is_none());
    assert!(live.get("sha256").is_none());
    let stale = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        batch("2", "1", "2", upsert),
    )
    .await;
    assert_eq!(
        inspect(address, &auth, &source, &cut(&stale), key())
            .await
            .1["revision"],
        revision
    );

    let migrated = catalog_fixture_post(
        address,
        &auth,
        "catalog/migrations",
        json!({
            "operation_id":id(5),"table_id":table,"expected_schema_version":"1",
            "column":{"column_id":id(6),"name":"enabled","type":"bool","nullable":true},
        }),
    )
    .await;
    let (code, retained) = inspect(address, &auth, &source, &cut(&migrated), key()).await;
    assert_eq!(code, 200);
    assert_eq!(retained["schema_version"], "2");
    assert_eq!(retained["revision_schema_version"], "1");
    let (code, stale_cut) = inspect(address, &auth, &source, &cut(&stale), key()).await;
    assert_eq!(code, 409);
    assert_eq!(stale_cut["error"]["code"], "SOURCE_KEY_CUT_CHANGED");
    let delete = "9007199254741002";
    let removed = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        batch("3", "2", delete, json!({"op":"delete","key":key()})),
    )
    .await;
    let (code, tombstone) = inspect(address, &auth, &source, &cut(&removed), key()).await;
    assert_eq!(code, 200);
    assert_eq!(tombstone["state"], "deleted");
    assert_eq!(tombstone["revision"], delete);
    assert_eq!(tombstone["revision_schema_version"], "2");
    assert_eq!(tombstone["retirement"], Value::Null);
    let (_, capacity) = key_capacity(address, &auth).await;
    assert_eq!(cut(&capacity), cut(&removed));
    assert_eq!(capacity["key_capacity"][0]["retained_keys"], "1");
    assert_eq!(capacity["key_capacity"][0]["remaining_keys"], "99999");
    let ignored = catalog_fixture_post(address, &auth, "source-batches", batch(
        "4","2",revision,json!({"op":"upsert","row":[key(),{"type":"text","value":"too late"},{"type":"bool","value":null}]}),
    )).await;
    let (code, still_deleted) = inspect(address, &auth, &source, &cut(&ignored), key()).await;
    assert_eq!(code, 200);
    assert_eq!(still_deleted["revision"], delete);
    assert_eq!(still_deleted["state"], "deleted");
    let checkpoint = catalog_fixture_post(address, &auth, "admin/checkpoints", json!({})).await;
    assert_eq!(checkpoint["published_commit"], ignored["published_commit"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    let get = format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let status = exchange(address, &get).await.1;
    assert_ne!(status["run_id"], ignored["run_id"]);
    assert_eq!(status["published_commit"], ignored["published_commit"]);
    let (_, capacity) = key_capacity(address, &auth).await;
    assert_eq!(cut(&capacity), cut(&status));
    assert_eq!(capacity["key_capacity"][0]["retained_keys"], "1");
    let data = roots.0.join("data");
    let before = persisted_bytes(&data);
    let catalog = format!("GET /api/v1/catalog HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (_, original) = exchange(address, &catalog).await;
    assert_eq!(
        inspect(address, &auth, &source, &cut(&ignored), key())
            .await
            .0,
        409
    );
    let (code, recovered) = inspect(address, &auth, &source, &cut(&status), key()).await;
    assert_eq!(code, 200);
    assert_eq!(recovered["state"], still_deleted["state"]);
    assert_eq!(recovered["revision"], still_deleted["revision"]);
    assert_eq!(
        recovered["revision_schema_version"],
        still_deleted["revision_schema_version"]
    );
    assert_eq!(cut(&exchange(address, &get).await.1), cut(&status));
    let (_, after) = exchange(address, &catalog).await;
    for field in ["operations", "views", "tables"] {
        assert_eq!(original[field], after[field]);
    }
    assert!(
        persisted_bytes(&data) == before,
        "key inspection changed persisted workspace bytes"
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_key_distinguishes_window_retirement_from_delete_and_prints_only_metadata() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("5a69fa14-4bc6-411b-ad64-{n:012x}");
    let (table, source, key_column, time_column) = (id(1), id(2), id(3), id(4));
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"events","primary_key_column_id":key_column,"columns":[
            {"column_id":key_column,"name":"id","type":"text","nullable":false},
            {"column_id":time_column,"name":"occurred","type":"timestamp_utc","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(address, &auth, "sources", json!({
        "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1,"retention":"window_only"},
    })).await;
    catalog_fixture_post(address, &auth, "catalog/views", json!({
        "view_id":id(5),"name":"Counts",
        "sql":"SELECT TUMBLE_START(occurred,10,0,0,20) AS bucket, COUNT(*) AS n FROM events GROUP BY TUMBLE_START(occurred,10,0,0,20)",
    })).await;
    let crlf = "fixture\r\nexact";
    let lf = "fixture\nexact";
    let text = |value| json!({"type":"text","value":value});
    let time = |value| json!({"type":"timestamp_utc","value":value});
    let inserted = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"1","events":[
                {"revision":"101","change":{"op":"upsert","row":[text(crlf),time("2")]}},
                {"revision":"102","change":{"op":"upsert","row":[text(lf),time("42")]}},
                {"revision":"0","change":{"op":"upsert","row":[text(""),time("42")]}},
            ],
        }),
    )
    .await;
    for (value, revision) in [(crlf, "101"), (lf, "102"), ("", "0")] {
        let (code, live) = inspect(address, &auth, &source, &cut(&inserted), text(value)).await;
        assert_eq!(code, 200, "{live}");
        assert_eq!(live["state"], "live");
        assert_eq!(live["revision"], revision);
    }
    catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"2","events":[
                {"revision":"201","change":{"op":"delete","key":text(lf)}},
                {"revision":"0","change":{"op":"delete","key":text("missing at delete")}},
            ],
        }),
    )
    .await;
    let advanced = catalog_fixture_post(
        address,
        &auth,
        "source-controls",
        json!({
            "source_id":source,"epoch":"1","partition":0,"sequence":"1","expected_offset":"2",
            "action":{"op":"advance_watermark","watermark":time("30")},
        }),
    )
    .await;
    let latest = cut(&advanced);
    let (_, capacity) = key_capacity(address, &auth).await;
    assert_eq!(cut(&capacity), latest);
    assert_eq!(capacity["key_capacity"][0]["retained_keys"], "4");
    assert_eq!(capacity["key_capacity"][0]["remaining_keys"], "99996");
    let chosen = json!([
        text(crlf),
        text(lf),
        text("missing at delete"),
        text("fixture\rexact"),
        text("")
    ]);
    assert_eq!(
        key_capacity_projection(address, "", &source, &latest, chosen.clone())
            .await
            .0,
        401
    );
    let (code, projection) =
        key_capacity_projection(address, &auth, &source, &latest, chosen).await;
    assert_eq!(code, 200, "{projection}");
    assert_eq!(cut(&projection), latest);
    assert_eq!(projection["source_id"], source);
    assert_eq!(projection["table_id"], table);
    assert_eq!(projection["epoch"], "1");
    assert_eq!(projection["schema_version"], "1");
    assert_eq!(projection["retained_keys"], "4");
    assert_eq!(projection["remaining_keys"], "99996");
    assert_eq!(projection["key_limit"], "100000");
    assert_eq!(
        projection["unseen"],
        json!([false, false, false, true, false])
    );
    assert!(!projection.to_string().contains("fixture"));
    assert!(!projection.to_string().contains("missing at delete"));
    for body in [
        json!([latest, [text("x")]]),
        json!({"expected":[latest["instance_id"],latest["run_id"],latest["published_commit"]],"keys":[text("x")]}),
        json!({"expected":latest,"keys":[["text","x"]]}),
    ] {
        let (code, error) = key_capacity_body(address, &auth, &source, body).await;
        assert_eq!(code, 400, "{error}");
        assert_eq!(error["error"]["code"], "INVALID_BODY");
    }
    assert_eq!(
        key_capacity_projection(address, &auth, &source, &cut(&inserted), json!([text("x")]))
            .await
            .0,
        409
    );
    assert_eq!(
        key_capacity_projection(
            address,
            &auth,
            &source,
            &latest,
            json!(vec![text("x"); 257])
        )
        .await
        .0,
        400
    );
    assert_eq!(
        key_capacity_projection(
            address,
            &auth,
            &source,
            &latest,
            json!([{"type":"int64","value":"1"}])
        )
        .await
        .0,
        400
    );
    let (code, retired) = inspect(address, &auth, &source, &latest, text(crlf)).await;
    assert_eq!(code, 200, "{retired}");
    assert_eq!(retired["state"], "retired");
    assert_eq!(retired["revision"], "101");
    assert_eq!(retired["revision_schema_version"], "1");
    assert_eq!(
        retired["retirement"],
        json!({
            "commit":advanced["published_commit"],"partition":0,"control_sequence":"1",
        })
    );
    let (_, deleted) = inspect(address, &auth, &source, &latest, text(lf)).await;
    assert_eq!(deleted["state"], "deleted");
    assert_eq!(deleted["retirement"], Value::Null);
    assert_eq!(deleted["revision"], "201");
    let (_, unseen) = inspect(address, &auth, &source, &latest, text("fixture\rexact")).await;
    assert_eq!(unseen["state"], "unseen");
    for (invalid, expected_code) in [
        (json!({"type":"int64","value":"1"}), "SOURCE_KEY_TYPE"),
        (json!({"type":"text","value":null}), "SOURCE_KEY_TYPE"),
        (
            json!({"type":"text","value":"x".repeat(16_385)}),
            "INVALID_BODY",
        ),
    ] {
        let (code, error) = inspect(address, &auth, &source, &latest, invalid).await;
        assert_eq!(code, 400, "{error}");
        assert_eq!(error["error"]["code"], expected_code);
    }

    let input = roots.0.join("key.json");
    fs::write(&input, text(crlf).to_string()).unwrap();
    let args = [
        "inspect-source-key",
        "--runtime-dir",
        "runtime",
        "--source",
        &source,
        "--key-file",
        "key.json",
    ];
    let output = run_cli(&roots.0, &args).await;
    let marker = submit_receipt(output);
    assert_eq!(marker["retirement"], retired["retirement"]);
    assert_eq!(marker["revision"], "101");
    assert_eq!(marker["key_type"], "text");
    assert_eq!(cut(&marker), latest);
    assert!(!marker.to_string().contains("fixture"));
    for (value, state) in [("", "live"), ("missing at delete", "deleted")] {
        fs::write(&input, text(value).to_string()).unwrap();
        let metadata = submit_receipt(run_cli(&roots.0, &args).await);
        assert_eq!(metadata["state"], state);
        assert_eq!(metadata["revision"], "0");
    }
    fs::write(&input, "{\"type\":\"int64\",\"value\":1}").unwrap();
    let refused = run_cli(&roots.0, &args).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("SOURCE_KEY_INPUT"));
    catalog_fixture_post(address, &auth, "admin/checkpoints", json!({})).await;
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let status = format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let current = cut(&exchange(address, &status).await.1);
    let (code, recovered) = inspect(address, &auth, &source, &current, text(crlf)).await;
    assert_eq!(code, 200);
    assert_eq!(recovered["state"], "retired");
    assert_eq!(recovered["revision"], retired["revision"]);
    assert_eq!(recovered["retirement"], retired["retirement"]);
    for (value, state) in [("", "live"), ("missing at delete", "deleted")] {
        let (code, marker) = inspect(address, &auth, &source, &current, text(value)).await;
        assert_eq!(code, 200);
        assert_eq!(marker["state"], state);
        assert_eq!(marker["revision"], "0");
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_key_refuses_arrival_order_without_exposing_a_row() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("6fec34e4-a568-4bc3-85ec-{n:012x}");
    let (table, source, key) = (id(1), id(2), id(3));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"items","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"text","nullable":false},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(address, &auth, "sources", json!({
        "source_id":source,"definition":{"table_id":table,"mode":"arrival_order","partitions":1},
    })).await;
    let key = json!({"type":"text","value":"private-fixture"});
    let loaded = catalog_fixture_post(address, &auth, "source-batches", json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"1","events":[{"revision":null,"change":{"op":"upsert","row":[key]}}],
    })).await;
    let (code, error) = inspect(address, &auth, &source, &cut(&loaded), key.clone()).await;
    assert_eq!(code, 400);
    assert_eq!(error["error"]["code"], "SOURCE_REVISIONS_UNAVAILABLE");
    assert!(!error.to_string().contains("private-fixture"));
    let (code, error) =
        key_capacity_projection(address, &auth, &source, &cut(&loaded), json!([key.clone()])).await;
    assert_eq!(code, 400);
    assert_eq!(error["error"]["code"], "SOURCE_REVISIONS_UNAVAILABLE");
    assert!(!error.to_string().contains("private-fixture"));
    fs::write(
        roots.0.join("arrival.ndjson"),
        format!(
            "{}\n",
            json!({"revision":null,"change":{"op":"delete","key":key}})
        ),
    )
    .unwrap();
    let prepared = run_cli(
        &roots.0,
        &[
            "prepare-import",
            "--runtime-dir",
            "runtime",
            "--table-name",
            "items",
            "--source",
            &source,
            "--format",
            "ndjson",
            "--mode",
            "arrival_order",
            "--input",
            "arrival.ndjson",
        ],
    )
    .await;
    assert!(
        prepared.status.success(),
        "{}",
        String::from_utf8_lossy(&prepared.stderr)
    );
    fs::write(roots.0.join("arrival.json"), prepared.stdout).unwrap();
    let refused = run_cli(
        &roots.0,
        &[
            "check-import",
            "--runtime-dir",
            "runtime",
            "--manifest",
            "arrival.json",
            "--input",
            "arrival.ndjson",
            "--include-key-capacity",
            "yes",
        ],
    )
    .await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("IMPORT_KEY_CAPACITY_UNAVAILABLE"));
    let (code, unknown) = inspect(address, &auth, &id(99), &cut(&loaded), key).await;
    assert_eq!(code, 404);
    assert_eq!(unknown["error"]["code"], "UNKNOWN_SOURCE");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
