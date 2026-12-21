use super::*;
use serde_json::json;

fn cut(reply: &Value) -> Value {
    json!({"instance_id":reply["instance_id"],"run_id":reply["run_id"],
        "published_commit":reply["published_commit"]})
}

async fn get(address: SocketAddr, auth: &str, path: &str) -> Value {
    let request = format!("GET /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (code, mut reply) = exchange(address, &request).await;
    assert_eq!(code, 200, "{reply}");
    reply.as_object_mut().unwrap().remove("request_id");
    reply
}

async fn check(address: SocketAddr, auth: &str, expected: &Value, request: &Value) -> (u16, Value) {
    check_body(
        address,
        auth,
        json!({"expected":expected,"request":request}),
    )
    .await
}

async fn check_body(address: SocketAddr, auth: &str, body: Value) -> (u16, Value) {
    let body = body.to_string();
    exchange(address, &format!(
        "POST /api/v1/source-batches/check HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    )).await
}

fn report_request(request: &Value, view: &str, generation: &str, expected: &Value) -> Value {
    json!({
        "expected":cut(expected),"request":request,
        "report_impact":{"view_id":view,"generation":generation},
    })
}

#[tokio::test]
async fn source_batch_check_matches_publication_without_advancing_source_or_wal() {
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
    let id = |number| format!("c76e64ce-7d29-4d13-9812-{number:012x}");
    let (table, key, source, view, note) = (id(1), id(2), id(3), id(4), id(5));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition": {"name":"orders","primary_key_column_id":key,
            "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false},
            {"column_id":note,"name":"note","type":"text","nullable":true}]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        }),
    )
    .await;
    let notes_view = id(8);
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":notes_view,"name":"notes","sql":"SELECT note FROM orders",
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"order_notes","sql":"SELECT id, note FROM orders",
        }),
    )
    .await;
    let event = |revision: u64, id: i64, note: &str| {
        json!({
            "revision":revision.to_string(),"change":{"op":"upsert","row":[
                {"type":"int64","value":id.to_string()},{"type":"text","value":note},
            ]},
        })
    };
    let batch = |offset: &str, events| {
        json!({
           "source_id":source,"epoch":"1","partition":0,"offset":offset,"events":events,
        })
    };
    catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        batch("1", vec![event(9, 1, "unchanged"), event(11, 2, "current")]),
    )
    .await;
    let before = get(address, &auth, "status").await;
    let snapshot = format!("views/{view}/snapshot");
    let source_position = format!("sources/{source}/partitions/0");
    let rows = get(address, &auth, &snapshot).await["rows"].clone();
    let wal = roots.0.join("data/wal/wal-00000000000000000001.log");
    let history = fs::read(&wal).unwrap();
    let proposed = batch(
        "2",
        vec![
            event(9, 1, "unchanged"),
            event(10, 2, "older note"),
            event(12, 3, "unpublished private note"),
        ],
    );

    assert_eq!(check(address, "", &cut(&before), &proposed).await.0, 401);
    let mut wrong_run = cut(&before);
    wrong_run["run_id"] = json!(id(99));
    let (code, stale) = check(address, &auth, &wrong_run, &proposed).await;
    assert_eq!(code, 409, "{stale}");
    assert_eq!(stale["error"]["code"], "SOURCE_BATCH_CUT_CHANGED");
    let (code, preview) = check(address, &auth, &cut(&before), &proposed).await;
    assert_eq!(code, 200, "{preview}");
    assert_eq!(cut(&preview), cut(&before));
    assert_eq!(preview["state"], "would_apply");
    assert_eq!(preview["source_id"], source);
    assert_eq!(preview["offset"], "2");
    let expected_digest =
        serde_json::from_value::<rowvane_core::durable::SourceBatch>(proposed.clone())
            .unwrap()
            .fingerprint()
            .unwrap();
    assert_eq!(preview["request_sha256"], expected_digest);
    assert_eq!(
        preview["outcomes"],
        json!(["duplicate", "stale", "applied"])
    );
    assert_eq!(preview["changed_key_count"], "1");
    assert!(preview["receipt_commit"].is_null());
    assert!(!preview.to_string().contains("unpublished private note"));
    assert!(preview.get("report_impact").is_none());
    let (code, typed) = check_body(
        address,
        &auth,
        report_request(&proposed, &view, "1", &before),
    )
    .await;
    assert_eq!(code, 200, "{typed}");
    assert_eq!(typed["request_sha256"], expected_digest);
    assert_eq!(typed["outcomes"], preview["outcomes"]);
    assert_eq!(
        typed["report_impact"],
        json!({
            "view_id":view,"generation":"1","changed_distinct_rows":"1","added_multiplicity":"1","removed_multiplicity":"0",
        })
    );
    assert!(!typed.to_string().contains("unpublished private note"));
    let cancelling = batch(
        "2",
        vec![event(12, 1, "temporary"), event(13, 1, "unchanged")],
    );
    let (code, cancelled) = check_body(
        address,
        &auth,
        report_request(&cancelling, &view, "1", &before),
    )
    .await;
    assert_eq!(code, 200, "{cancelled}");
    assert_eq!(cancelled["outcomes"], json!(["applied", "applied"]));
    assert_eq!(cancelled["report_impact"]["changed_distinct_rows"], "0");
    assert_eq!(cancelled["report_impact"]["added_multiplicity"], "0");
    assert_eq!(cancelled["report_impact"]["removed_multiplicity"], "0");
    let mut null_note = event(13, 2, "unused");
    null_note["change"]["row"][1]["value"] = Value::Null;
    let repeated = batch("2", vec![event(12, 3, "unchanged"), null_note]);
    let (code, repeated) = check_body(
        address,
        &auth,
        report_request(&repeated, &notes_view, "1", &before),
    )
    .await;
    assert_eq!(code, 200, "{repeated}");
    assert_eq!(
        repeated["report_impact"],
        json!({
            "view_id":notes_view,"generation":"1","changed_distinct_rows":"3","added_multiplicity":"2","removed_multiplicity":"1",
        })
    );
    let (code, stale_report) = check_body(
        address,
        &auth,
        report_request(&proposed, &view, "2", &before),
    )
    .await;
    assert_eq!(code, 409, "{stale_report}");
    assert_eq!(stale_report["error"]["code"], "VIEW_GENERATION_STALE");
    fs::write(roots.0.join("proposed.json"), proposed.to_string()).unwrap();
    let args = [
        "check-source-batch",
        "--runtime-dir",
        "runtime",
        "--request",
        "proposed.json",
    ];
    let from_file = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(from_file["state"], "would_apply");
    assert_eq!(from_file["outcomes"], preview["outcomes"]);
    assert!(!from_file.to_string().contains("unpublished private note"));
    assert_eq!(fs::read(&wal).unwrap(), history);
    assert_eq!(
        get(address, &auth, "status").await["event_cursor"],
        before["event_cursor"]
    );
    assert_eq!(
        get(address, &auth, &source_position).await["high_water"],
        "1"
    );
    assert_eq!(get(address, &auth, &snapshot).await["rows"], rows);

    let published = catalog_fixture_post(address, &auth, "source-batches", proposed.clone()).await;
    assert_eq!(published["receipt"]["outcomes"], preview["outcomes"]);
    assert_eq!(
        published["receipt"]["changed_key_count"],
        preview["changed_key_count"]
    );
    let (code, stale) = check(address, &auth, &cut(&before), &proposed).await;
    assert_eq!(code, 409, "{stale}");
    assert_eq!(stale["error"]["code"], "SOURCE_BATCH_CUT_CHANGED");
    let after_history = fs::read(&wal).unwrap();
    let (code, exact) = check(address, &auth, &cut(&published), &proposed).await;
    assert_eq!(code, 200, "{exact}");
    assert_eq!(exact["state"], "already_committed");
    assert_eq!(exact["receipt_commit"], published["receipt"]["commit"]);
    assert_eq!(exact["request_sha256"], expected_digest);
    let (code, replay) = check_body(
        address,
        &auth,
        report_request(&proposed, &view, "1", &published),
    )
    .await;
    assert_eq!(code, 200, "{replay}");
    assert_eq!(replay["state"], "already_committed");
    assert!(replay.get("report_impact").is_none());
    let retained = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(retained["state"], "already_committed");
    assert_eq!(retained["receipt_commit"], published["receipt"]["commit"]);
    let conflict = batch("3", vec![event(11, 2, "conflicting private note")]);
    let (code, error) = check(address, &auth, &cut(&published), &conflict).await;
    assert_ne!(code, 200, "{error}");
    assert_eq!(error["error"]["code"], "SOURCE_REVISION_CONFLICT");
    assert!(!error.to_string().contains("conflicting private note"));
    assert_eq!(fs::read(&wal).unwrap(), after_history);
    fs::write(roots.0.join("proposed.json"), conflict.to_string()).unwrap();
    let refused = run_cli(&roots.0, &args).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    let error = String::from_utf8_lossy(&refused.stderr);
    assert!(
        error.contains("SOURCE_REVISION_CONFLICT") && !error.contains("conflicting private note"),
        "{error}"
    );
    let migrated = catalog_fixture_post(
        address,
        &auth,
        "catalog/migrations",
        json!({
            "operation_id":id(6),"table_id":table,"expected_schema_version":"1",
            "column":{"column_id":id(7),"name":"checked","type":"bool","nullable":true},
        }),
    )
    .await;
    let (_, old_schema) = check(address, &auth, &cut(&migrated), &proposed).await;
    assert_eq!(old_schema["state"], "already_committed");
    assert_eq!(old_schema["receipt_commit"], exact["receipt_commit"]);
    let ended = catalog_fixture_post(
        address,
        &auth,
        "source-controls",
        json!({
            "source_id":source,"epoch":"1","partition":0,"sequence":"1","expected_offset":"2",
            "action":{"op":"end_partition"},
        }),
    )
    .await;
    let (_, ended_replay) = check(address, &auth, &cut(&ended), &proposed).await;
    assert_eq!(ended_replay["state"], "already_committed");
    assert_eq!(ended_replay["receipt_commit"], exact["receipt_commit"]);
    let (code, ended_error) = check(address, &auth, &cut(&ended), &conflict).await;
    assert_eq!(code, 409, "{ended_error}");
    assert_eq!(ended_error["error"]["code"], "SOURCE_PARTITION_ENDED");
    assert_eq!(
        get(address, &auth, &source_position).await["high_water"],
        "2"
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_batch_join_impact_consolidates_multiplicities_and_shares_the_work_budget() {
    const WORK: usize = 512;
    let options = StoreOptions {
        limits: rowvane_core::limits::Limits {
            max_work: WORK as u64,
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
    let id = |n| format!("c3cd0793-d193-49d8-bc7f-{n:012x}");
    let (facts, dims, joined, grouped) = (id(1), id(2), id(3), id(4));
    for (base, source, table, field) in [
        (10, &facts, "facts", "dim_id"),
        (20, &dims, "dims", "label"),
    ] {
        catalog_fixture_post(address, &auth, "catalog/tables", json!({
            "table_id":id(base),"definition":{"name":table,"primary_key_column_id":id(base + 1),"columns":[
                {"column_id":id(base + 1),"name":"id","type":"int64","nullable":false},
                {"column_id":id(base + 2),"name":field,"type":"int64","nullable":false},
            ]},
        })).await;
        catalog_fixture_post(address, &auth, "sources", json!({
            "source_id":source,"definition":{"table_id":id(base),"mode":"versioned","partitions":1},
        })).await;
    }
    for (view, name, sql) in [
        (
            &joined,
            "labels",
            "SELECT d.label FROM facts f INNER JOIN dims d ON f.dim_id = d.id",
        ),
        (
            &grouped,
            "counts",
            "SELECT d.label, COUNT(*) AS n FROM facts f INNER JOIN dims d ON f.dim_id = d.id GROUP BY d.label",
        ),
    ] {
        catalog_fixture_post(
            address,
            &auth,
            "catalog/views",
            json!({
                "view_id":view,"name":name,"sql":sql,
            }),
        )
        .await;
    }
    let event = |revision: &str, key: &str, value: &str| {
        json!({
            "revision":revision,"change":{"op":"upsert","row":[
                {"type":"int64","value":key},{"type":"int64","value":value}
            ]},
        })
    };
    let batch = |source: &str, offset: &str, events: Vec<Value>| {
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":offset,"events":events,
        })
    };
    let dimensions = vec![event("2", "1", "100"), event("2", "2", "200")];
    let references = vec![
        event("1", "1", "1"),
        event("1", "2", "1"),
        event("1", "3", "1"),
        event("1", "4", "1"),
        event("1", "5", "2"),
    ];
    for seed in [
        batch(&dims, "1", dimensions),
        batch(&facts, "1", references),
    ] {
        catalog_fixture_post(address, &auth, "source-batches", seed).await;
    }
    let before = get(address, &auth, "status").await;
    assert!(
        before["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("source_batch_report_impact"))
    );
    let source_path = format!("sources/{dims}/partitions/0");
    let joined_path = format!("views/{joined}/snapshot");
    let grouped_path = format!("views/{grouped}/snapshot");
    let original_source = get(address, &auth, &source_path).await;
    let original_join = get(address, &auth, &joined_path).await;
    let original_counts = get(address, &auth, &grouped_path).await;
    let history = persisted_bytes(&roots.0.join("data"));
    let labels = |first, second| {
        json!([
            {"values":[{"type":"int64","value":"100"}],"multiplicity":first},
            {"values":[{"type":"int64","value":"200"}],"multiplicity":second},
        ])
    };
    assert_eq!(original_join["rows"], labels("4", "1"));
    let swap = |stale| {
        let mut events = vec![event("1", "1", "0"); stale];
        events.extend([event("3", "1", "200"), event("3", "2", "100")]);
        batch(&dims, "2", events)
    };
    // Swapping the two labels cancels one copy in each direction.
    for (view, distinct, copies) in [(&joined, "2", "3"), (&grouped, "4", "2")] {
        let request = report_request(&swap(0), view, "1", &before);
        let (code, result) = check_body(address, &auth, request).await;
        assert_eq!(code, 200, "{result}");
        assert_eq!(
            result["report_impact"],
            json!({
                "view_id":view,"generation":"1","changed_distinct_rows":distinct,
                "added_multiplicity":copies,"removed_multiplicity":copies,
            })
        );
    }
    // Find the last ordinary check that fits, without pinning internal operator costs.
    // Each stale revision consumes one unit and leaves the same two label changes.
    let (mut fits, mut exceeds) = (0, WORK);
    while fits + 1 < exceeds {
        let midpoint = (fits + exceeds) / 2;
        let (code, result) = check(address, &auth, &cut(&before), &swap(midpoint)).await;
        if code == 200 {
            fits = midpoint;
        } else {
            assert_eq!(
                result["error"]["code"], "SOURCE_BATCH_CHECK_LIMIT",
                "{result}"
            );
            exceeds = midpoint;
        }
    }
    let at_limit = swap(fits);
    assert_eq!(check(address, &auth, &cut(&before), &at_limit).await.0, 200);
    let selected = report_request(&at_limit, &joined, "1", &before);
    let (code, refused) = check_body(address, &auth, selected).await;
    assert_eq!(code, 413);
    assert_eq!(refused["error"]["code"], "SOURCE_BATCH_CHECK_LIMIT");
    assert_eq!(get(address, &auth, &source_path).await, original_source);
    assert_eq!(get(address, &auth, &joined_path).await, original_join);
    assert_eq!(get(address, &auth, &grouped_path).await, original_counts);
    assert_eq!(
        get(address, &auth, "status").await["event_cursor"],
        before["event_cursor"]
    );
    assert_eq!(persisted_bytes(&roots.0.join("data")), history);
    catalog_fixture_post(address, &auth, "source-batches", swap(0)).await;
    assert_eq!(
        get(address, &auth, &joined_path).await["rows"],
        labels("1", "4")
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn bounded_batch_checks_do_not_make_large_valid_publications_unavailable() {
    let options = StoreOptions {
        limits: rowvane_core::limits::Limits {
            max_batch_ops: 1_001,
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
    let id = |number| format!("3f58069d-2701-4bde-896c-{number:012x}");
    let (table, key, source) = (id(1), id(2), id(3));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"keys","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
            ]},
        }),
    )
    .await;
    let current = catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        }),
    )
    .await;
    let request = json!({"source_id":source,"epoch":"1","partition":0,"offset":"1","events":
        (0..1_001).map(|key| json!({"revision":"1","change":{"op":"upsert","row":[
            {"type":"int64","value":key.to_string()},
        ]}})).collect::<Vec<_>>(),
    });
    let (code, refused) = check(address, &auth, &cut(&current), &request).await;
    assert_eq!(code, 413, "{refused}");
    assert_eq!(refused["error"]["code"], "SOURCE_BATCH_CHECK_LIMIT");
    assert_eq!(cut(&get(address, &auth, "status").await), cut(&current));
    let submitted = catalog_fixture_post(address, &auth, "source-batches", request.clone()).await;
    assert_eq!(submitted["receipt"]["changed_key_count"], "1001");
    let (code, refused_replay) = check(address, &auth, &cut(&submitted), &request).await;
    assert_eq!(code, 413, "{refused_replay}");
    assert_eq!(refused_replay["error"]["code"], "SOURCE_BATCH_CHECK_LIMIT");
    assert_eq!(cut(&get(address, &auth, "status").await), cut(&submitted));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_batch_check_applies_the_normalized_journal_frame_limit() {
    let id = |number| format!("5d27fef0-b9e6-45c7-b0e1-{number:012x}");
    let (table, key, note, source, view) = (id(1), id(2), id(3), id(4), id(5));
    let options = StoreOptions {
        max_payload_bytes: 4_096,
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
        json!({
            "table_id":table,"definition":{"name":"payloads","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":note,"name":"message","type":"text","nullable":false},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        }),
    )
    .await;
    let current = catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({"view_id":view,"name":"messages","sql":"SELECT message FROM payloads"}),
    )
    .await;
    let request = json!({"source_id":source,"epoch":"1","partition":0,"offset":"1","events":[
        {"revision":"1","change":{"op":"upsert","row":[
            {"type":"int64","value":"1"},{"type":"text","value":"x".repeat(3_000)},
        ]}},
    ]});
    assert!(request.to_string().len() < 4_096);
    let (status, preview) = check(address, &auth, &cut(&current), &request).await;
    let selected = report_request(&request, &view, "1", &current);
    let (selected_status, refusal) = check_body(address, &auth, selected).await;
    let body = request.to_string();
    let (actual_status, actual) = exchange(address, &format!(
        "POST /api/v1/source-batches HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len(),
    )).await;
    assert_eq!(actual["error"]["code"], "FRAME_LIMIT", "{actual}");
    assert_eq!(status, actual_status, "{preview}");
    assert_eq!(preview["error"]["code"], "FRAME_LIMIT", "{preview}");
    assert_eq!(selected_status, actual_status);
    assert_eq!(refusal["error"]["code"], "FRAME_LIMIT");
    assert!(refusal.get("report_impact").is_none());
    assert_eq!(cut(&get(address, &auth, "status").await), cut(&current));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_batch_check_refuses_a_final_window_without_editing_the_source_or_journal() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |number| format!("62d0d005-f86a-4729-b102-{number:012x}");
    let (table, key, timestamp, source, view) = (id(1), id(2), id(3), id(4), id(5));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"events","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":timestamp,"name":"occurred","type":"timestamp_utc","nullable":false},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        }),
    )
    .await;
    catalog_fixture_post(address, &auth, "catalog/views", json!({
        "view_id":view,"name":"events_per_window",
        "sql":"SELECT TUMBLE_START(occurred,10,0,0,100) AS bucket, COUNT(*) AS n FROM events GROUP BY TUMBLE_START(occurred,10,0,0,100)",
    })).await;
    let time = |value: &str| json!({"type":"timestamp_utc","value":value});
    let batch = |offset: &str, revision: &str, occurred: &str| {
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":offset,"events":[{
                "revision":revision,"change":{"op":"upsert","row":[{"type":"int64","value":"1"},time(occurred)]},
            }],
        })
    };
    let original = batch("1", "4", "2");
    catalog_fixture_post(address, &auth, "source-batches", original.clone()).await;
    let watermark = catalog_fixture_post(
        address,
        &auth,
        "source-controls",
        json!({
            "source_id":source,"epoch":"1","partition":0,"sequence":"1","expected_offset":"1",
            "action":{"op":"advance_watermark","watermark":time("22")},
        }),
    )
    .await;
    let wal = roots.0.join("data/wal/wal-00000000000000000001.log");
    let history = fs::read(&wal).unwrap();
    let (code, checked) = check(address, &auth, &cut(&watermark), &batch("2", "5", "25")).await;
    assert_eq!(code, 409, "{checked}");
    assert_eq!(checked["error"]["code"], "WINDOW_FINAL");
    let (_, retained) = check(address, &auth, &cut(&watermark), &original).await;
    assert_eq!(retained["state"], "already_committed");
    assert_eq!(fs::read(&wal).unwrap(), history);
    assert_eq!(cut(&get(address, &auth, "status").await), cut(&watermark));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
