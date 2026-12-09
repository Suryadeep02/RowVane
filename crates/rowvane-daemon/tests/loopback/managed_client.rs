use super::*;
use serde_json::json;
use std::{path::Path, process::Output};

fn id(n: u32) -> String {
    format!("623ec317-11cd-4008-8a0d-9612{n:08x}")
}

async fn client(root: &Path, directory: &str, command: &str, extra: &[&str]) -> Output {
    let mut args = vec![
        command,
        "--runtime-dir",
        "runtime",
        "--client-dir",
        directory,
    ];
    args.extend_from_slice(extra);
    run_cli(root, &args).await
}

async fn lose_reply(
    root: &Path,
    address: SocketAddr,
    command: &str,
    extra: &[&str],
    route: &'static str,
) -> Value {
    let runtime = root.join("runtime/session.json");
    let original = fs::read(&runtime).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&original).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&runtime, relayed.to_string()).unwrap();
    let drop = tokio::spawn(drop_first_reply(listener, address, route, true));
    let result = client(root, "client", command, extra).await;
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    let committed = drop.await.unwrap().unwrap();
    fs::write(runtime, original).unwrap();
    committed
}

#[tokio::test]
async fn native_managed_clients_recover_activation_submit_and_retirement_and_reuse_the_slot() {
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    for directory in ["next-client", "legacy-client"] {
        fs::DirBuilder::new()
            .mode(0o700)
            .create(root.join(directory))
            .unwrap();
    }
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let table = id(1);
    let key = id(2);
    let report = id(3);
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
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":report, "name":"item_count", "sql":"SELECT COUNT(*) AS total FROM items",
        }),
    )
    .await;
    let listed =
        submit_receipt(run_cli(root, &["list-producer-slots", "--runtime-dir", "runtime"]).await);
    assert_eq!(listed["slots"], json!([]));
    let activation = lose_reply(
        root,
        address,
        "register-client",
        &["--slot", "1", "--generation", "1"],
        "POST /api/v1/producer-slots ",
    )
    .await;
    let producer = activation["receipt"]["producer_id"].clone();
    let local_path = root.join("client/client-state.json");
    let pending_activation: Value =
        serde_json::from_slice(&fs::read(&local_path).unwrap()).unwrap();
    assert_eq!(pending_activation["version"], 2);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    let registered = submit_receipt(
        client(
            root,
            "client",
            "register-client",
            &["--slot", "1", "--generation", "1"],
        )
        .await,
    );
    assert_eq!(registered["producer_id"], producer);
    assert_eq!(registered["key"], json!({"slot":1,"generation":"1"}));
    assert_eq!(registered["receipt"], activation["receipt"]);
    assert_eq!(
        registered["published_commit"],
        activation["published_commit"]
    );
    let batch = |id: &str| json!({"mutations":[{"op":"insert","table_id":table,"row":[{"type":"int64","value":id}]}]});
    fs::write(root.join("batch.json"), batch("17").to_string()).unwrap();
    let checked = submit_receipt(
        client(
            root,
            "client",
            "check-transaction",
            &["--request", "batch.json"],
        )
        .await,
    );
    assert_eq!(checked["state"], "would_commit");
    assert_eq!(checked["key"], registered["key"]);
    assert_eq!(checked["producer_id"], producer);
    let impact = submit_receipt(
        client(
            root,
            "client",
            "check-transaction",
            &[
                "--request",
                "batch.json",
                "--report-view",
                &report,
                "--report-generation",
                "1",
            ],
        )
        .await,
    );
    assert_eq!(impact["key"], registered["key"]);
    assert_eq!(impact["published_commit"], checked["published_commit"]);
    assert_eq!(impact["request_sha256"], checked["request_sha256"]);
    assert_eq!(
        impact["report_impact"],
        json!({
            "view_id":report, "generation":"1", "changed_distinct_rows":"2",
            "added_multiplicity":"1", "removed_multiplicity":"1",
        })
    );
    let submitted = lose_reply(
        root,
        address,
        "submit",
        &["--request", "batch.json"],
        "POST /api/v1/producer-slots/transactions ",
    )
    .await;
    let retained = submit_receipt(client(root, "client", "inspect-client", &[]).await);
    assert_eq!(retained["state"], "pending_committed");
    assert_eq!(retained["key"], registered["key"]);
    assert_eq!(retained["pending"]["receipt"], submitted["receipt"]);
    let rejected_retirement = client(root, "client", "retire-client", &[]).await;
    assert!(!rejected_retirement.status.success());
    assert!(String::from_utf8_lossy(&rejected_retirement.stderr).contains("PENDING_REQUEST"));
    let confirmed = submit_receipt(client(root, "client", "submit", &[]).await);
    assert_eq!(confirmed["receipt"], submitted["receipt"]);
    assert_eq!(confirmed["request_sha256"], checked["request_sha256"]);
    assert_eq!(confirmed["sequence"], "1");

    let retirement = lose_reply(
        root,
        address,
        "retire-client",
        &[],
        "POST /api/v1/producer-slots ",
    )
    .await;
    assert_eq!(retirement["receipt"]["active"], false);
    let retired = submit_receipt(client(root, "client", "retire-client", &[]).await);
    assert_eq!(retired["receipt"], retirement["receipt"]);
    let inspected = submit_receipt(client(root, "client", "inspect-client", &[]).await);
    assert_eq!(inspected["state"], "retired");
    assert_eq!(inspected["confirmed"]["receipt"], confirmed["receipt"]);

    let next = submit_receipt(
        client(
            root,
            "next-client",
            "register-client",
            &["--slot", "1", "--generation", "2"],
        )
        .await,
    );
    assert_eq!(next["producer_id"], producer);
    assert_eq!(next["key"], json!({"slot":1,"generation":"2"}));
    let stale = client(root, "client", "submit", &["--request", "batch.json"]).await;
    assert!(!stale.status.success());
    assert!(String::from_utf8_lossy(&stale.stderr).contains("CLIENT_RETIRED"));
    let previous =
        json!({"key":registered["key"],"sequence":"1","mutations":batch("17")["mutations"]})
            .to_string();
    let request = format!(
        "POST /api/v1/producer-slots/transactions HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{previous}",
        previous.len()
    );
    let (code, stale) = exchange(address, &request).await;
    assert_eq!(code, 409);
    assert_eq!(stale["error"]["code"], "PRODUCER_GENERATION_STALE");
    fs::write(root.join("batch.json"), batch("18").to_string()).unwrap();
    let next_write =
        submit_receipt(client(root, "next-client", "submit", &["--request", "batch.json"]).await);
    assert_eq!(next_write["sequence"], "1");
    assert_eq!(next_write["key"], next["key"]);

    let legacy = submit_receipt(client(root, "legacy-client", "register-client", &[]).await);
    let legacy_state: Value =
        serde_json::from_slice(&fs::read(root.join("legacy-client/client-state.json")).unwrap())
            .unwrap();
    assert_eq!(legacy_state["version"], 1);
    assert!(legacy.get("key").is_none());
    fs::write(root.join("batch.json"), batch("19").to_string()).unwrap();
    let legacy_write = submit_receipt(
        client(
            root,
            "legacy-client",
            "submit",
            &["--request", "batch.json"],
        )
        .await,
    );
    assert_eq!(legacy_write["producer_id"], legacy["producer_id"]);
    assert_eq!(legacy_write["sequence"], "1");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_managed_lifecycle_refreshes_only_a_definitively_unpublished_operation() {
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    for (command, flags, unrelated) in [
        (
            "register-client",
            &["--slot", "1", "--generation", "1"][..],
            id(9),
        ),
        ("retire-client", &[][..], id(10)),
    ] {
        let session_path = root.join("runtime/session.json");
        let original = fs::read(&session_path).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut relayed: Value = serde_json::from_slice(&original).unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&session_path, relayed.to_string()).unwrap();
        let auth = auth.clone();
        let supervisor =
            tokio::spawn(async move {
                timeout(std::time::Duration::from_secs(10), async {
                    let mut refused: Option<Value> = None;
                    loop {
                        let (stream, _) = listener.accept().await.unwrap();
                        let (stream, first, request) = relay_request(stream, address).await;
                        let lifecycle = first.starts_with("POST /api/v1/producer-slots ");
                        if lifecycle && refused.is_none() {
                            catalog_fixture_post(address, &auth, "producers", json!({
                            "producer_id":unrelated,"definition":{"label":"Independent app"},
                        })).await;
                        }
                        let (status, response) = exchange_text(address, &request).await;
                        relay_reply(stream, status, &response).await;
                        if lifecycle {
                            let body: Value =
                                serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1)
                                    .unwrap();
                            if let Some(first) = refused {
                                assert_eq!(status, 200, "{response}");
                                assert_ne!(body["operation_id"], first["operation_id"]);
                                assert_eq!(body["action"], first["action"]);
                                assert_eq!(body["key"], first["key"]);
                                assert_eq!(
                                    body["expected_commit"]
                                        .as_str()
                                        .unwrap()
                                        .parse::<u64>()
                                        .unwrap(),
                                    first["expected_commit"]
                                        .as_str()
                                        .unwrap()
                                        .parse::<u64>()
                                        .unwrap()
                                        + 1
                                );
                                break body;
                            }
                            assert_eq!(status, 409, "{response}");
                            let rejection: Value = serde_json::from_str(&response).unwrap();
                            assert_eq!(rejection["error"]["code"], "CONFLICT");
                            refused = Some(body);
                        }
                    }
                })
                .await
                .unwrap()
            });
        let receipt = submit_receipt(client(root, "client", command, flags).await);
        let published = supervisor.await.unwrap();
        fs::write(session_path, original).unwrap();
        assert_eq!(
            receipt["receipt"]["operation_id"],
            published["operation_id"]
        );
        assert_eq!(receipt["receipt"]["active"], command == "register-client");
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_managed_client_refuses_a_different_producer_at_the_same_slot_generation() {
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    let (_, _, stop, task) = start_client_server(&roots).await;
    let registered = submit_receipt(
        client(
            root,
            "client",
            "register-client",
            &["--slot", "1", "--generation", "1"],
        )
        .await,
    );
    let local_path = root.join("client/client-state.json");
    let mut corrupted: Value = serde_json::from_slice(&fs::read(&local_path).unwrap()).unwrap();
    corrupted["producer_id"] = json!(id(90));
    corrupted["managed"]["activation_receipt"]["producer_id"] = json!(id(90));
    fs::write(&local_path, corrupted.to_string()).unwrap();
    let saved = fs::read(&local_path).unwrap();
    for (command, flags) in [
        ("submit", &["--request", "batch.json"][..]),
        ("inspect-client", &[][..]),
    ] {
        let refusal = client(root, "client", command, flags).await;
        assert!(!refusal.status.success());
        assert!(String::from_utf8_lossy(&refusal.stderr).contains("CLIENT_RECONCILE"));
        assert_eq!(fs::read(&local_path).unwrap(), saved);
    }
    let observed =
        submit_receipt(run_cli(root, &["list-producer-slots", "--runtime-dir", "runtime"]).await);
    assert_eq!(observed["published_commit"], registered["published_commit"]);
    assert_eq!(
        observed["slots"][0]["producer_id"],
        registered["producer_id"]
    );
    assert_eq!(observed["slots"][0]["high_water_sequence"], "0");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
