use super::*;
use serde_json::json;
use std::{os::unix::fs::PermissionsExt, path::Path, process::Output};

const TABLE: &str = "97adc180-6771-48f5-863a-ff8304f11ad1";
const KEY: &str = "97adc180-6771-48f5-863a-ff8304f11ad2";
const AMOUNT: &str = "97adc180-6771-48f5-863a-ff8304f11ad3";
const SOURCE: &str = "97adc180-6771-48f5-863a-ff8304f11ad4";
const VIEW: &str = "97adc180-6771-48f5-863a-ff8304f11ad5";

async fn catalog(address: SocketAddr, auth: &str, mode: &str) {
    catalog_fixture_post(
        address,
        auth,
        "catalog/tables",
        json!({
            "table_id":TABLE,"definition":{"name":"items","primary_key_column_id":KEY,"columns":[
                {"column_id":KEY,"name":"id","type":"int64","nullable":false},
                {"column_id":AMOUNT,"name":"amount","type":"int64","nullable":false}
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        auth,
        "sources",
        json!({
            "source_id":SOURCE,"definition":{"table_id":TABLE,"partitions":2,"mode":mode},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        auth,
        "catalog/views",
        json!({
            "view_id":VIEW,"name":"Amounts","sql":"SELECT id, amount FROM items",
        }),
    )
    .await;
}

fn batch(partition: u32, offset: &str, amount: &str, revision: Option<&str>) -> Value {
    json!({
        "source_id":SOURCE,"epoch":"1","partition":partition,"offset":offset,
        "events":[{"revision":revision,"change":{"op":"upsert","row":[
            {"type":"int64","value":"136"},{"type":"int64","value":amount}
        ]}}],
    })
}

fn write_request(root: &Path, document: &Value) {
    fs::write(root.join("request.json"), document.to_string()).unwrap();
}

async fn prepare(root: &Path, output: &str) -> Output {
    run_cli(
        root,
        &[
            "prepare-source-batch",
            "--runtime-dir",
            "runtime",
            "--request",
            "request.json",
            "--output",
            output,
        ],
    )
    .await
}

async fn submit(root: &Path, binding: &str) -> Output {
    run_cli(
        root,
        &[
            "submit-source-batch",
            "--runtime-dir",
            "runtime",
            "--request",
            "request.json",
            "--binding",
            binding,
        ],
    )
    .await
}

fn refused(output: Output, code: &str) {
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && output.stdout.is_empty() && error.contains(code),
        "{error}"
    );
}

async fn read(address: SocketAddr, auth: &str, route: &str) -> Value {
    let (code, document) = exchange(
        address,
        &format!("GET /api/v1/{route} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(code, 200, "{document}");
    document
}

async fn position(address: SocketAddr, auth: &str, partition: u32) -> Value {
    let mut document = read(
        address,
        auth,
        &format!("sources/{SOURCE}/partitions/{partition}"),
    )
    .await;
    document.as_object_mut().unwrap().remove("request_id");
    document
}

async fn relay_session(root: &Path) -> (tokio::net::TcpListener, Vec<u8>) {
    let path = root.join("runtime/session.json");
    let original = fs::read(&path).unwrap();
    let mut session: Value = serde_json::from_slice(&original).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    session["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(path, session.to_string()).unwrap();
    (listener, original)
}

#[tokio::test]
async fn prepared_source_batch_publishes_once_and_rejects_changed_input() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog(address, &auth, "versioned").await;
    let original = batch(0, "1", "6702", Some("1"));
    write_request(root, &original);
    let before = position(address, &auth, 0).await;
    let binding = submit_receipt(prepare(root, "binding.json").await);
    let path = root.join("binding.json");
    let bytes = fs::read(&path).unwrap();
    assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), binding);
    assert_eq!(binding["instance_id"], before["instance_id"]);
    assert_eq!(binding["lineage"]["kind"], "original");
    assert_eq!(binding["published_commit"], before["published_commit"]);
    assert_eq!(binding["source_id"], SOURCE);
    assert_eq!(binding["offset"], "1");
    assert_eq!(binding["partition"], 0);
    assert_eq!(binding["request_sha256"].as_str().unwrap().len(), 64);
    assert!(binding.get("events").is_none());
    assert!(binding.get("bearer_token").is_none());
    for invalid in [
        br#"{"format_version":"1","format_version":"1"}"#.to_vec(),
        vec![b' '; 4097],
    ] {
        fs::write(root.join("invalid.json"), invalid).unwrap();
        refused(
            submit(root, "invalid.json").await,
            "SOURCE_BATCH_BINDING_INPUT",
        );
    }
    refused(
        prepare(root, "binding.json").await,
        "SOURCE_BATCH_DESTINATION",
    );
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_eq!(position(address, &auth, 0).await, before);

    write_request(root, &batch(0, "1", "9999", Some("1")));
    refused(
        submit(root, "binding.json").await,
        "SOURCE_BATCH_BINDING_MISMATCH",
    );
    assert_eq!(position(address, &auth, 0).await, before);
    fs::write(
        root.join("request.json"),
        serde_json::to_vec_pretty(&original).unwrap(),
    )
    .unwrap();
    let result = submit_receipt(submit(root, "binding.json").await);
    assert_eq!(result["replayed_receipt"], false);
    assert_eq!(result["source_id"], SOURCE);
    assert_eq!(result["request_sha256"], binding["request_sha256"]);
    assert_eq!(result["receipt"]["outcomes"], json!(["applied"]));
    assert_eq!(result["receipt"]["changed_key_count"], "1");
    let later = position(address, &auth, 0).await;
    assert_eq!(later["high_water"], "1");
    assert_eq!(later["latest_receipt"], result["receipt"]);
    let report = read(address, &auth, &format!("views/{VIEW}/snapshot")).await;
    assert_eq!(report["rows"][0]["values"][1]["value"], "6702");
    let replayed = submit_receipt(submit(root, "binding.json").await);
    assert_eq!(replayed["replayed_receipt"], true);
    assert_eq!(replayed["receipt"], result["receipt"]);
    assert_eq!(position(address, &auth, 0).await, later);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert!(!root.join("runtime/imports").exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_batch_retries_the_same_binding_after_uncertain_delivery_and_restart() {
    for admitted in [false, true] {
        let roots = Roots::new();
        let root = &roots.0;
        let (address, auth, stop, task) = start_client_server(&roots).await;
        catalog(address, &auth, "arrival_order").await;
        write_request(root, &batch(1, "1", "887", None));
        submit_receipt(prepare(root, "binding.json").await);
        let (listener, original) = relay_session(root).await;
        let session: Value = serde_json::from_slice(&original).unwrap();
        let first_run = session["run_id"].clone();
        let relay = tokio::spawn(drop_first_reply(
            listener,
            address,
            "POST /api/v1/source-batches ",
            admitted,
        ));
        refused(
            submit(root, "binding.json").await,
            "SOURCE_BATCH_OUTCOME_UNKNOWN",
        );
        let lost = relay.await.unwrap();
        let observed = position(address, &auth, 1).await;
        assert_eq!(observed["high_water"], if admitted { "1" } else { "0" });
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();

        let (address, auth, stop, task) = start_client_server(&roots).await;
        let result = submit_receipt(submit(root, "binding.json").await);
        assert_ne!(result["run_id"], first_run);
        assert_eq!(result["replayed_receipt"], admitted);
        assert_eq!(result["receipt"]["offset"], "1");
        if let Some(lost) = lost {
            assert_eq!(result["receipt"], lost["receipt"]);
        }
        assert_eq!(
            position(address, &auth, 1).await["latest_receipt"],
            result["receipt"]
        );
        assert_eq!(position(address, &auth, 0).await["high_water"], "0");
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn source_batch_checks_latest_receipt_before_schema_and_terminal_state() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog(address, &auth, "versioned").await;

    let original = batch(0, "1", "800", Some("1"));
    write_request(root, &original);
    submit_receipt(prepare(root, "first.json").await);
    let first = submit_receipt(submit(root, "first.json").await);
    write_request(root, &batch(0, "1", "801", Some("1")));
    refused(
        prepare(root, "conflict.json").await,
        "SOURCE_OFFSET_CONFLICT",
    );
    write_request(root, &batch(0, "3", "803", Some("3")));
    refused(prepare(root, "gap.json").await, "SOURCE_OFFSET_GAP");
    let next = batch(0, "2", "820", Some("2"));
    write_request(root, &next);
    submit_receipt(prepare(root, "before-migration.json").await);
    catalog_fixture_post(
        address,
        &auth,
        "catalog/migrations",
        json!({
            "operation_id":"97adc180-6771-48f5-863a-ff8304f11ad6",
            "table_id":TABLE,"expected_schema_version":"1",
            "column":{"column_id":"97adc180-6771-48f5-863a-ff8304f11ad7",
                "name":"active","type":"bool","nullable":true},
        }),
    )
    .await;
    let at_migration = position(address, &auth, 0).await;
    assert_eq!(at_migration["schema_version"], "2");
    refused(
        submit(root, "before-migration.json").await,
        "SCHEMA_VERSION_STALE",
    );
    write_request(root, &original);
    let replay = submit_receipt(submit(root, "first.json").await);
    assert_eq!(replay["receipt"], first["receipt"]);
    assert_eq!(replay["replayed_receipt"], true);
    assert_eq!(position(address, &auth, 0).await, at_migration);

    let mut second = next;
    second["schema_version"] = json!("2");
    second["events"][0]["change"]["row"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"bool","value":true}));
    write_request(root, &second);
    submit_receipt(prepare(root, "second.json").await);
    let committed = submit_receipt(submit(root, "second.json").await);
    assert_eq!(committed["receipt"]["offset"], "2");
    let report = read(address, &auth, &format!("views/{VIEW}/snapshot")).await;
    assert_eq!(report["rows"][0]["values"][1]["value"], "820");
    write_request(root, &original);
    refused(submit(root, "first.json").await, "SOURCE_OFFSET_EXPIRED");

    let mut third = second.clone();
    third["offset"] = json!("3");
    third["events"][0]["revision"] = json!("3");
    write_request(root, &third);
    submit_receipt(prepare(root, "third.json").await);
    catalog_fixture_post(
        address,
        &auth,
        "source-controls",
        json!({
            "source_id":SOURCE,"epoch":"1","partition":0,"sequence":"1",
            "expected_offset":"2","action":{"op":"end_partition"},
        }),
    )
    .await;
    let ended = position(address, &auth, 0).await;
    assert_eq!(ended["partition_ended"], true);
    refused(submit(root, "third.json").await, "SOURCE_PARTITION_ENDED");
    refused(
        prepare(root, "after-ended.json").await,
        "SOURCE_PARTITION_ENDED",
    );
    write_request(root, &second);
    let replay = submit_receipt(submit(root, "second.json").await);
    assert_eq!(replay["receipt"], committed["receipt"]);
    assert_eq!(replay["replayed_receipt"], true);
    assert_eq!(position(address, &auth, 0).await, ended);
    for absent in ["conflict.json", "gap.json", "after-ended.json"] {
        assert!(!root.join(absent).exists());
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_batch_follows_the_released_authority_and_rejects_original_bindings() {
    let roots = Roots::new();
    let root = &roots.0;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("gateway"))
        .unwrap();
    let start = async |data, gateway| {
        let server = Server::bind_gateway(
            "127.0.0.1:0".parse().unwrap(),
            &root.join(data),
            &root.join("runtime"),
            &root.join(gateway),
        )
        .await
        .unwrap();
        start_submit_server(server, root).await
    };
    let (address, auth, stop, task) = start("data", "gateway").await;
    catalog(address, &auth, "versioned").await;
    let original = batch(0, "1", "208", Some("1"));
    write_request(root, &original);
    let binding = submit_receipt(prepare(root, "original.json").await);
    let first = submit_receipt(submit(root, "original.json").await);
    let second = batch(0, "2", "305", Some("2"));
    write_request(root, &second);
    submit_receipt(prepare(root, "before-backup.json").await);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    submit_receipt(
        run_cli(
            root,
            &[
                "backup-workspace",
                "--data-dir",
                "data",
                "--gateway-dir",
                "gateway",
                "--package",
                "backup",
            ],
        )
        .await,
    );
    submit_receipt(
        run_cli(
            root,
            &[
                "restore-workspace",
                "--package",
                "backup",
                "--workspace-dir",
                "restored",
            ],
        )
        .await,
    );
    let (address, auth, stop, task) = start("restored/engine", "restored/gateway").await;
    let guarded = position(address, &auth, 0).await;
    assert_eq!(guarded["instance_id"], binding["instance_id"]);
    assert_eq!(guarded["latest_receipt"], first["receipt"]);
    refused(
        submit(root, "before-backup.json").await,
        "SOURCE_BATCH_BINDING_MISMATCH",
    );
    refused(
        prepare(root, "guarded.json").await,
        "SOURCE_BATCH_UNAVAILABLE",
    );
    write_request(root, &original);
    refused(
        submit(root, "original.json").await,
        "SOURCE_BATCH_BINDING_MISMATCH",
    );
    assert_eq!(position(address, &auth, 0).await, guarded);
    assert!(!root.join("guarded.json").exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    submit_receipt(
        run_cli(
            root,
            &[
                "prepare-workspace-decisions",
                "--workspace-dir",
                "restored",
                "--output",
                "decisions.json",
            ],
        )
        .await,
    );
    let decision = submit_receipt(
        run_cli(
            root,
            &[
                "record-workspace-decisions",
                "--workspace-dir",
                "restored",
                "--decisions",
                "decisions.json",
            ],
        )
        .await,
    );
    let released = submit_receipt(
        run_cli(
            root,
            &[
                "release-workspace",
                "--workspace-dir",
                "restored",
                "--receipt-sha256",
                decision["receipt_sha256"].as_str().unwrap(),
            ],
        )
        .await,
    );
    let (address, auth, stop, task) = start("restored/engine", "restored/gateway").await;
    write_request(root, &second);
    refused(
        submit(root, "before-backup.json").await,
        "SOURCE_BATCH_BINDING_MISMATCH",
    );
    let current = submit_receipt(prepare(root, "released.json").await);
    assert_eq!(current["instance_id"], binding["instance_id"]);
    assert_eq!(current["lineage"]["kind"], "released");
    assert_eq!(
        current["lineage"]["authority_epoch"],
        released["authority_epoch"]
    );
    let applied = submit_receipt(submit(root, "released.json").await);
    assert_eq!(applied["replayed_receipt"], false);
    assert_eq!(applied["receipt"]["offset"], "2");
    let repeated = submit_receipt(submit(root, "released.json").await);
    assert_eq!(repeated["receipt"], applied["receipt"]);
    assert_eq!(repeated["replayed_receipt"], true);
    assert_eq!(
        position(address, &auth, 0).await["latest_receipt"],
        applied["receipt"]
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_batch_checks_a_racing_replay_and_an_inconsistent_commit_reply() {
    for exact_race in [true, false] {
        let roots = Roots::new();
        let root = &roots.0;
        let (address, auth, stop, task) = start_client_server(&roots).await;
        catalog(address, &auth, "versioned").await;
        write_request(root, &batch(0, "1", "811", Some("1")));
        let binding = submit_receipt(prepare(root, "binding.json").await);
        let (listener, original) = relay_session(root).await;
        let relay = tokio::spawn(async move {
            timeout(std::time::Duration::from_secs(10), async {
                for expected in [
                    "GET /api/v1/status ",
                    "GET /api/v1/sources/",
                    "POST /api/v1/source-batches ",
                ] {
                    let (stream, _) = listener.accept().await.unwrap();
                    let (stream, first, forwarded) = relay_request(stream, address).await;
                    assert!(first.starts_with(expected), "{first}");
                    let (code, mut response) = exchange_text(address, &forwarded).await;
                    assert_eq!(code, 200, "{response}");
                    if first.starts_with("POST ") {
                        let actual: Value = serde_json::from_str(&response).unwrap();
                        assert_eq!(actual["replayed_receipt"], false);
                        if exact_race {
                            // The matching writer commits after the CLI observed the prior offset.
                            let (code, replay) = exchange_text(address, &forwarded).await;
                            assert_eq!(code, 200, "{replay}");
                            let document: Value = serde_json::from_str(&replay).unwrap();
                            assert_eq!(document["replayed_receipt"], true);
                            response = replay;
                        } else {
                            let mut contradictory = actual.clone();
                            contradictory["receipt"]["changed_key_count"] = json!("2");
                            response = contradictory.to_string();
                        }
                        relay_reply(stream, code, &response).await;
                        return actual;
                    }
                    relay_reply(stream, code, &response).await;
                }
                unreachable!("fixture must see the batch submission");
            })
            .await
            .unwrap()
        });
        let result = submit(root, "binding.json").await;
        let actual = relay.await.unwrap();
        if exact_race {
            let replayed = submit_receipt(result);
            assert_eq!(replayed["receipt"], actual["receipt"]);
            assert_eq!(replayed["replayed_receipt"], true);
        } else {
            refused(result, "SOURCE_BATCH_OUTCOME_UNKNOWN");
        }
        fs::write(root.join("runtime/session.json"), original).unwrap();
        let retained = submit_receipt(submit(root, "binding.json").await);
        assert_eq!(retained["receipt"], actual["receipt"]);
        assert_eq!(retained["request_sha256"], binding["request_sha256"]);
        assert_eq!(retained["replayed_receipt"], true);
        let latest = position(address, &auth, 0).await;
        assert_eq!(latest["published_commit"], actual["published_commit"]);
        assert_eq!(latest["high_water"], "1");
        assert_eq!(latest["latest_receipt"], retained["receipt"]);
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn source_batch_refuses_a_position_claiming_a_retained_offset_without_evidence() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog(address, &auth, "versioned").await;
    write_request(root, &batch(0, "1", "871", Some("1")));
    submit_receipt(prepare(root, "binding.json").await);
    let before = position(address, &auth, 0).await;
    let (listener, original) = relay_session(root).await;
    let relay = tokio::spawn(async move {
        timeout(std::time::Duration::from_secs(10), async {
            for expected in ["GET /api/v1/status ", "GET /api/v1/sources/"] {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, first, forwarded) = relay_request(stream, address).await;
                assert!(first.starts_with(expected), "{first}");
                let (code, response) = exchange_text(address, &forwarded).await;
                assert_eq!(code, 200);
                let mut reply: Value = serde_json::from_str(&response).unwrap();
                if first.starts_with("GET /api/v1/sources/") {
                    reply["high_water"] = json!("1");
                }
                relay_reply(stream, code, &reply.to_string()).await;
            }
        })
        .await
        .unwrap();
    });
    refused(submit(root, "binding.json").await, "SOURCE_BATCH_PROTOCOL");
    relay.await.unwrap();
    fs::write(root.join("runtime/session.json"), original).unwrap();
    assert_eq!(position(address, &auth, 0).await, before);
    let committed = submit_receipt(submit(root, "binding.json").await);
    assert_eq!(committed["replayed_receipt"], false);
    assert_eq!(committed["receipt"]["offset"], "1");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_batch_submission_accepts_a_large_configured_receipt() {
    let options = StoreOptions {
        limits: rowvane_core::limits::Limits {
            max_batch_ops: 13_000,
            ..Default::default()
        },
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let root = &roots.0;
    let start = async || {
        let server = Server::bind_options(
            "127.0.0.1:0".parse().unwrap(),
            &root.join("data"),
            &root.join("runtime"),
            None,
            None,
            options.clone(),
        )
        .await
        .unwrap();
        start_submit_server(server, root).await
    };
    let (address, auth, stop, task) = start().await;
    catalog(address, &auth, "versioned").await;
    let event = json!({
        "revision":"1","change":{"op":"delete","key":{"type":"int64","value":"1"}},
    });
    write_request(
        root,
        &json!({
            "source_id":SOURCE,"epoch":"1","partition":0,"offset":"1","events":vec![event;12_300],
        }),
    );
    submit_receipt(prepare(root, "binding.json").await);
    let output = submit(root, "binding.json").await;
    let response_bytes = output.stdout.len();
    let committed = submit_receipt(output);
    assert!(!committed["replayed_receipt"].as_bool().unwrap());
    assert!(response_bytes > 128 * 1024);
    let outcomes = committed["receipt"]["outcomes"].as_array().unwrap();
    assert_eq!(outcomes.len(), 12_300);
    assert_eq!(outcomes.first().unwrap(), "applied");
    assert_eq!(outcomes.last().unwrap(), "duplicate");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start().await;
    let (listener, _) = relay_session(root).await;
    let relay = tokio::spawn(async move {
        timeout(std::time::Duration::from_secs(10), async {
            for expected in ["GET /api/v1/status ", "GET /api/v1/sources/"] {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, first, forwarded) = relay_request(stream, address).await;
                assert!(first.starts_with(expected), "{first}");
                let (code, response) = exchange_text(address, &forwarded).await;
                relay_reply(stream, code, &response).await;
            }
        })
        .await
        .unwrap();
    });
    let retained = submit_receipt(submit(root, "binding.json").await);
    relay.await.unwrap();
    assert_ne!(retained["run_id"], committed["run_id"]);
    assert_eq!(retained["replayed_receipt"], true);
    assert_eq!(retained["receipt"], committed["receipt"]);
    assert_eq!(
        position(address, &auth, 0).await["latest_receipt"],
        retained["receipt"]
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
