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
    let body = json!({"expected":cut,"request":request}).to_string();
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
    let files = persisted_bytes(&root.join("data"));
    let request = json!({"producer_id":registered["producer_id"],"sequence":"1","mutations":[]});
    let (status, refusal) = check(address, &auth, &cut(&before), &request).await;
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
