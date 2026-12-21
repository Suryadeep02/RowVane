use super::*;
use serde_json::json;

fn id(n: u32) -> String {
    format!("15b7f101-281d-43a5-a857-651d{n:08x}")
}

fn cut(value: &Value) -> Value {
    json!({"instance_id":value["instance_id"], "run_id":value["run_id"], "published_commit":value["published_commit"]})
}

async fn get(address: SocketAddr, auth: &str, path: &str) -> Value {
    let (status, response) = exchange(
        address,
        &format!("GET /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(status, 200, "{response}");
    response
}

async fn check(address: SocketAddr, auth: &str, cut: &Value, request: &Value) -> (u16, Value) {
    check_body(address, auth, json!({"expected":cut,"request":request})).await
}

async fn check_body(address: SocketAddr, auth: &str, body: Value) -> (u16, Value) {
    let body = body.to_string();
    exchange(address, &format!(
        "POST /api/v1/transactions/check HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )).await
}

#[tokio::test]
async fn direct_transaction_check_matches_commit_and_retained_replay_without_mutating_the_cut() {
    let options = StoreOptions {
        workspace_key: Some(std::sync::Arc::new(
            rowvane_core::privacy::WorkspaceKey::generate().unwrap(),
        )),
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    prepare_batch(&roots);
    let root = &roots.0;
    let server = Server::bind_options(
        "127.0.0.1:0".parse().unwrap(),
        &root.join("data"),
        &root.join("runtime"),
        None,
        None,
        options,
    )
    .await
    .unwrap();
    let (address, auth, stop, task) = start_submit_server(server, root).await;
    let table = id(1);
    let source_table = id(2);
    let key = id(3);
    let note = id(4);
    for (table, name) in [(&table, "items"), (&source_table, "imported")] {
        catalog_fixture_post(
            address,
            &auth,
            "catalog/tables",
            json!({
                "table_id":table, "definition":{"name":name,"primary_key_column_id":key,"columns":[
                    {"column_id":key,"name":"id","type":"int64","nullable":false},
                    {"column_id":note,"name":"note","type":"text","nullable":true},
                ]},
            }),
        )
        .await;
    }
    catalog_fixture_post(address, &auth, "sources", json!({
        "source_id":id(5),"definition":{"table_id":source_table,"mode":"versioned","partitions":1},
    })).await;
    let producer =
        submit_receipt(run_client(root, "register-client", false).await)["producer_id"].clone();
    let producer_route = format!("producers/{}/status", producer.as_str().unwrap());
    let before = get(address, &auth, "status").await;
    let before_producer = get(address, &auth, &producer_route).await;
    let engine = root.join("data");
    let client = root.join("client");
    let before_engine = persisted_bytes(&engine);
    let before_client = persisted_bytes(&client);
    let mutation = json!({"op":"insert","table_id":table,"row":[
        {"type":"int64","value":"9007199254740993"},{"type":"text","value":"private proposed value"},
    ]});
    let batch = json!({"expected_commit":before["published_commit"],"mutations":[mutation]});
    let mut request = batch.clone();
    request["producer_id"] = producer.clone();
    request["sequence"] = json!("1");

    assert_eq!(check(address, "", &cut(&before), &request).await.0, 401);
    let stale = json!({"instance_id":before["instance_id"],"run_id":id(98),"published_commit":before["published_commit"]});
    let (status, changed) = check(address, &auth, &stale, &request).await;
    assert_eq!(status, 409, "{changed}");
    assert_eq!(changed["error"]["code"], "TRANSACTION_CHECK_CUT_CHANGED");
    let (status, preview) = check(address, &auth, &cut(&before), &request).await;
    assert_eq!(status, 200, "{preview}");
    assert_eq!(cut(&preview), cut(&before));
    assert_eq!(preview["state"], "would_commit");
    assert_eq!(preview["sequence"], "1");
    assert_eq!(preview["producer_id"], producer);
    assert_eq!(preview["operation_count"], "1");
    assert_eq!(preview["changed_key_count"], "1");
    assert!(preview["receipt_commit"].is_null());
    assert!(!preview.to_string().contains("private proposed value"));

    let mut source_owned = request.clone();
    source_owned["mutations"][0]["table_id"] = json!(source_table);
    let mut wrong_schema = request.clone();
    wrong_schema["schema_versions"] = json!({table:"2"});
    let mut large = request.clone();
    large["mutations"] = json!(vec![mutation; 1001]);
    for (invalid, code) in [
        (source_owned, "SOURCE_OWNS_TABLE"),
        (wrong_schema, "SCHEMA_VERSION_STALE"),
        (large, "TRANSACTION_CHECK_LIMIT"),
    ] {
        let (status, refused) = check(address, &auth, &cut(&before), &invalid).await;
        assert_ne!(status, 200, "{refused}");
        assert_eq!(refused["error"]["code"], code);
    }

    fs::write(root.join("batch.json"), batch.to_string()).unwrap();
    let cli = submit_receipt(run_client(root, "check-transaction", true).await);
    assert_eq!(cli["request_sha256"], preview["request_sha256"]);
    assert_eq!(cli["state"], "would_commit");
    assert_eq!(cut(&cli), cut(&preview));
    assert_eq!(
        get(address, &auth, &producer_route).await["high_water_sequence"],
        before_producer["high_water_sequence"]
    );
    assert_eq!(
        get(address, &auth, "status").await["event_cursor"],
        before["event_cursor"]
    );
    assert!(
        persisted_bytes(&engine) == before_engine,
        "check changed engine files"
    );
    assert!(
        persisted_bytes(&client) == before_client,
        "check changed client files"
    );

    let receipt = submit_receipt(run_submit(root, true).await);
    assert_eq!(receipt["request_sha256"], preview["request_sha256"]);
    assert_eq!(
        receipt["receipt"]["operation_count"],
        preview["operation_count"]
    );
    assert_eq!(
        receipt["receipt"]["changed_key_count"],
        preview["changed_key_count"]
    );
    let after = get(address, &auth, "status").await;
    assert_ne!(cut(&before), cut(&after));
    let (status, stale) = check(address, &auth, &cut(&before), &request).await;
    assert_eq!(status, 409, "{stale}");
    let (status, replay) = check(address, &auth, &cut(&after), &request).await;
    assert_eq!(status, 200, "{replay}");
    assert_eq!(replay["state"], "already_committed");
    assert_eq!(replay["receipt_commit"], receipt["receipt"]["commit"]);
    assert_eq!(replay["request_sha256"], receipt["request_sha256"]);
    let mut duplicate = request.clone();
    duplicate["sequence"] = json!("2");
    duplicate["expected_commit"] = after["published_commit"].clone();
    let committed_bytes = persisted_bytes(&engine);
    let (status, conflict) = check(address, &auth, &cut(&after), &duplicate).await;
    assert_ne!(status, 200);
    assert_eq!(conflict["error"]["code"], "DUPLICATE_KEY");
    assert!(
        persisted_bytes(&engine) == committed_bytes,
        "refused check wrote an engine file"
    );
    let confirmed_bytes = persisted_bytes(&client);
    catalog_fixture_post(address, &auth, "producer-slots", json!({
        "key":{"slot":1,"generation":"1"},"operation_id":id(6),"expected_commit":after["published_commit"],
        "action":{"operation":"adopt","producer_id":producer},
    })).await;
    let adopted = run_client(root, "inspect-client", false).await;
    assert!(!adopted.status.success());
    assert!(String::from_utf8_lossy(&adopted.stderr).contains("PRODUCER_GENERATION_REQUIRED"));
    let check_adopted = run_client(root, "check-transaction", true).await;
    assert!(!check_adopted.status.success());
    assert!(
        String::from_utf8_lossy(&check_adopted.stderr).contains("PRODUCER_GENERATION_REQUIRED")
    );
    assert!(
        persisted_bytes(&client) == confirmed_bytes,
        "adoption check modified the direct client"
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn direct_transaction_report_impact_matches_actual_aggregate_replacement() {
    let roots = Roots::new();
    prepare_batch(&roots);
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let (table, key, note, view) = (id(20), id(21), id(22), id(23));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table, "definition":{"name":"items","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":note,"name":"note","type":"text","nullable":true},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"note_count","sql":"SELECT COUNT(note) AS written FROM items",
        }),
    )
    .await;
    let producer =
        submit_receipt(run_client(root, "register-client", false).await)["producer_id"].clone();
    let producer_route = format!("producers/{}/status", producer.as_str().unwrap());
    fs::write(
        root.join("batch.json"),
        json!({
            "mutations":[{"op":"insert","table_id":table,"row":[
                {"type":"int64","value":"1"},{"type":"text","value":null},
            ]}],
        })
        .to_string(),
    )
    .unwrap();
    assert_eq!(
        submit_receipt(run_submit(root, true).await)["sequence"],
        "1"
    );
    let before = get(address, &auth, "status").await;
    let before_producer = get(address, &auth, &producer_route).await;
    let report_route = format!("views/{view}/snapshot");
    let original = get(address, &auth, &report_route).await;
    assert_eq!(original["rows"][0]["values"][0]["value"], "0");
    let batch = json!({"expected_commit":before["published_commit"],
        "mutations":[{"op":"upsert","table_id":table,"row":[
            {"type":"int64","value":"1"},{"type":"text","value":"private corrected note"},
        ]}],
    });
    let mut proposal = batch.clone();
    proposal["producer_id"] = producer;
    proposal["sequence"] = json!("2");
    let mut checked = json!({"expected":cut(&before),"request":proposal,"report_impact":{
        "view_id":view,"generation":original["generation"],
    }});
    let before_engine = persisted_bytes(&root.join("data"));
    let (status, preview) = check_body(address, &auth, checked.clone()).await;
    assert_eq!(status, 200, "{preview}");
    assert_eq!(preview["state"], "would_commit");
    assert_eq!(cut(&preview), cut(&before));
    assert!(
        before["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("transaction_report_impact"))
    );
    assert_eq!(
        preview["report_impact"],
        json!({
            "view_id":view,"generation":original["generation"],"changed_distinct_rows":"2",
            "added_multiplicity":"1","removed_multiplicity":"1",
        })
    );
    assert!(!preview.to_string().contains("private corrected note"));
    assert!(preview.get("report_rows").is_none());
    let mut with_rows = checked.clone();
    with_rows["include_report_rows"] = json!(true);
    let mut without_selector = with_rows.clone();
    without_selector
        .as_object_mut()
        .unwrap()
        .remove("report_impact");
    let (status, invalid) = check_body(address, &auth, without_selector).await;
    assert_eq!(status, 400, "{invalid}");
    assert_eq!(invalid["error"]["code"], "INVALID_BODY");
    let (status, typed) = check_body(address, &auth, with_rows).await;
    assert_eq!(status, 200, "{typed}");
    assert_eq!(typed["report_impact"], preview["report_impact"]);
    assert_eq!(typed["request_sha256"], preview["request_sha256"]);
    assert_eq!(typed["report_rows"]["columns"], original["columns"]);
    assert_eq!(typed["report_rows"]["truncated"], false);
    assert_eq!(
        typed["report_rows"]["rows"],
        json!([
            {"values":[{"type":"int128","value":"0"}],"delta":"-1"},
            {"values":[{"type":"int128","value":"1"}],"delta":"1"},
        ])
    );
    assert_eq!(
        get(address, &auth, &report_route).await["rows"],
        original["rows"]
    );
    assert_eq!(
        get(address, &auth, "status").await["event_cursor"],
        before["event_cursor"]
    );
    assert_eq!(
        get(address, &auth, &producer_route).await["high_water_sequence"],
        before_producer["high_water_sequence"]
    );
    assert_eq!(persisted_bytes(&root.join("data")), before_engine);

    fs::write(root.join("batch.json"), batch.to_string()).unwrap();
    let cli_args = [
        "check-transaction",
        "--runtime-dir",
        "runtime",
        "--client-dir",
        "client",
        "--request",
        "batch.json",
    ];
    let generation = original["generation"].as_str().unwrap();
    for extra in [
        vec!["--report-view", &view],
        vec!["--report-generation", generation],
    ] {
        let incomplete = run_cli(root, &[cli_args.as_slice(), &extra].concat()).await;
        assert!(!incomplete.status.success());
        assert!(
            String::from_utf8_lossy(&incomplete.stderr)
                .contains("--report-view and --report-generation must be used together")
        );
    }
    let client_files = persisted_bytes(&root.join("client"));
    let cli = submit_receipt(
        run_cli(
            root,
            &[
                cli_args.as_slice(),
                &["--report-view", &view, "--report-generation", generation],
            ]
            .concat(),
        )
        .await,
    );
    assert_eq!(cut(&cli), cut(&preview));
    assert_eq!(cli["report_impact"], preview["report_impact"]);
    assert_eq!(cli["request_sha256"], preview["request_sha256"]);
    assert_eq!(persisted_bytes(&root.join("client")), client_files);

    let (status, ordinary) = check(address, &auth, &cut(&before), &proposal).await;
    assert_eq!(status, 200, "{ordinary}");
    assert!(ordinary.get("report_impact").is_none());
    assert_eq!(ordinary["request_sha256"], preview["request_sha256"]);
    let committed = catalog_fixture_post(address, &auth, "transactions", proposal).await;
    let after = get(address, &auth, &report_route).await;
    assert_eq!(
        after["rows"].as_array().unwrap().len(),
        original["rows"].as_array().unwrap().len()
    );
    assert_eq!(after["rows"][0]["values"][0]["value"], "1");
    let replacement = catalog_fixture_post(address, &auth, "catalog/view-replacements", json!({
        "operation_id":id(24), "view_id":view, "expected_generation":original["generation"],
        "expected_commit":committed["receipt"]["commit"], "sql":"SELECT COUNT(*) AS items FROM items",
    })).await;
    assert_eq!(replacement["generation"], "2");
    let current = get(address, &auth, "status").await;
    let after_replace = persisted_bytes(&root.join("data"));
    let (status, old_cut) = check_body(address, &auth, checked.clone()).await;
    assert_eq!(status, 409);
    assert_eq!(old_cut["error"]["code"], "TRANSACTION_CHECK_CUT_CHANGED");
    checked["expected"] = cut(&current);
    checked["include_report_rows"] = json!(true);
    let (status, replay) = check_body(address, &auth, checked.clone()).await;
    assert_eq!(status, 200, "{replay}");
    assert_eq!(replay["state"], "already_committed");
    assert_eq!(replay["receipt_commit"], committed["receipt"]["commit"]);
    assert_eq!(replay["request_sha256"], preview["request_sha256"]);
    assert!(replay.get("report_impact").is_none());
    assert!(replay.get("report_rows").is_none());

    checked["request"] =
        json!({"producer_id":checked["request"]["producer_id"], "sequence":"3", "mutations":[]});
    let (status, stale) = check_body(address, &auth, checked.clone()).await;
    assert_eq!(status, 409);
    assert_eq!(stale["error"]["code"], "VIEW_GENERATION_STALE");
    checked["report_impact"]["view_id"] = json!(id(25));
    let (status, missing) = check_body(address, &auth, checked.clone()).await;
    assert_eq!(status, 404);
    assert_eq!(missing["error"]["code"], "UNKNOWN_VIEW");
    checked["report_impact"]["view_id"] = json!(view);
    for invalid_generation in [json!("0"), json!("02"), json!(2)] {
        checked["report_impact"]["generation"] = invalid_generation;
        let (status, invalid) = check_body(address, &auth, checked.clone()).await;
        assert_eq!(status, 400);
        assert_eq!(invalid["error"]["code"], "INVALID_BODY");
    }
    checked["report_impact"]["generation"] = json!("2");
    let (status, no_change) = check_body(address, &auth, checked).await;
    assert_eq!(status, 200, "{no_change}");
    assert_eq!(
        no_change["report_impact"],
        json!({
            "view_id":view, "generation":"2", "changed_distinct_rows":"0",
            "added_multiplicity":"0", "removed_multiplicity":"0",
        })
    );
    assert_eq!(cut(&no_change), cut(&current));
    assert_eq!(no_change["report_rows"]["rows"], json!([]));
    assert_eq!(no_change["report_rows"]["truncated"], false);
    assert_eq!(persisted_bytes(&root.join("data")), after_replace);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn disk_transaction_check_refuses_without_opening_rows_or_initializing_client_files() {
    let options = StoreOptions {
        disk_state: true,
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    prepare_batch(&roots);
    let root = &roots.0;
    let server = Server::bind_options(
        "127.0.0.1:0".parse().unwrap(),
        &root.join("data"),
        &root.join("runtime"),
        None,
        None,
        options,
    )
    .await
    .unwrap();
    let (address, auth, stop, task) = start_submit_server(server, root).await;
    let missing = run_client(root, "inspect-client", false).await;
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("CLIENT_NOT_REGISTERED"));
    assert!(!root.join("client/client.lock").exists());
    let registered = submit_receipt(run_client(root, "register-client", false).await);
    let ready = submit_receipt(run_client(root, "inspect-client", false).await);
    assert_eq!(ready["state"], "synchronized");
    assert_eq!(ready["producer_id"], registered["producer_id"]);
    let before = get(address, &auth, "status").await;
    assert!(
        !before["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("transaction_check"))
    );
    assert!(
        !before["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("transaction_report_impact"))
    );
    let files = persisted_bytes(&root.join("data"));
    let request = json!({"producer_id":registered["producer_id"],"sequence":"1","mutations":[]});
    let (status, refusal) = check(address, &auth, &cut(&before), &request).await;
    assert_eq!(status, 400, "{refusal}");
    assert_eq!(refusal["error"]["code"], "TRANSACTION_CHECK_UNSUPPORTED");
    let (status, refusal) = check_body(address, &auth, json!({
        "expected":cut(&before), "request":request, "report_impact":{"view_id":id(99),"generation":"1"},
    })).await;
    assert_eq!(status, 400, "{refusal}");
    assert_eq!(refusal["error"]["code"], "TRANSACTION_CHECK_UNSUPPORTED");
    let command = run_client(root, "check-transaction", true).await;
    assert!(!command.status.success());
    assert!(String::from_utf8_lossy(&command.stderr).contains("TRANSACTION_CHECK_UNSUPPORTED"));
    assert!(
        persisted_bytes(&root.join("data")) == files,
        "disk check modified engine files"
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
