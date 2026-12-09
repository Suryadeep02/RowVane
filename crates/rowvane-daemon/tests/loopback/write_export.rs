use super::*;
use serde_json::json;
use std::{os::unix::fs::PermissionsExt, path::Path, process::Output, time::Duration};

const TABLE: &str = "065bbec2-c08a-4615-b58d-0be824d8b6e1";
const KEY: &str = "065bbec2-c08a-4615-b58d-0be824d8b6e2";
const VIEW: &str = "065bbec2-c08a-4615-b58d-0be824d8b6e3";

async fn catalog(address: SocketAddr, auth: &str) {
    catalog_fixture_post(
        address,
        auth,
        "catalog/tables",
        json!({
            "table_id":TABLE,"definition":{"name":"items","primary_key_column_id":KEY,"columns":[
                {"column_id":KEY,"name":"id","type":"int64","nullable":false},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        auth,
        "catalog/views",
        json!({"view_id":VIEW,"name":"Items","sql":"SELECT id FROM items"}),
    )
    .await;
}

fn insert(value: &str) -> Value {
    json!({"op":"insert","table_id":TABLE,"row":[{"type":"int64","value":value}]})
}

async fn prepare(root: &Path, file: &str) -> Output {
    run_cli(
        root,
        &[
            "prepare-write-proof",
            "--runtime-dir",
            "runtime",
            "--client-dir",
            "client",
            "--output",
            file,
        ],
    )
    .await
}

async fn check(root: &Path, proof: &str) -> Output {
    run_cli(
        root,
        &[
            "check-write-proof",
            "--runtime-dir",
            "runtime",
            "--proof",
            proof,
        ],
    )
    .await
}

async fn export(root: &Path, proof: &str, name: &str, extra: &[&str]) -> Output {
    let mut args = vec![
        "export-live-results",
        "--runtime-dir",
        "runtime",
        "--view-name",
        "Items",
        "--name",
        name,
        "--after-write",
        proof,
    ];
    args.extend_from_slice(extra);
    run_cli(root, &args).await
}

fn refused(output: Output, code: &str) {
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && output.stdout.is_empty() && error.contains(code),
        "{error}"
    );
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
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
async fn write_export_after_a_lost_slot_reply_survives_restart_and_requires_the_active_generation()
{
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog(address, &auth).await;
    let registered = submit_receipt(
        run_cli(
            root,
            &[
                "register-client",
                "--runtime-dir",
                "runtime",
                "--client-dir",
                "client",
                "--slot",
                "1",
                "--generation",
                "1",
            ],
        )
        .await,
    );
    refused(prepare(root, "empty.json").await, "WRITE_PROOF_NO_RECEIPT");
    assert!(!root.join("empty.json").exists());
    fs::write(
        root.join("batch.json"),
        json!({"mutations":[insert("17")]}).to_string(),
    )
    .unwrap();

    let route = "POST /api/v1/producer-slots/transactions ";
    let (listener, session) = relay_session(root).await;
    let drop = tokio::spawn(drop_first_reply(listener, address, route, false));
    assert!(!run_submit(root, true).await.status.success());
    assert!(drop.await.unwrap().is_none());
    fs::write(root.join("runtime/session.json"), &session).unwrap();
    let client = root.join("client/client-state.json");
    let pending = fs::read(&client).unwrap();
    refused(prepare(root, "empty.json").await, "WRITE_PROOF_NO_RECEIPT");
    assert_eq!(fs::read(&client).unwrap(), pending);
    assert!(!root.join("empty.json").exists());

    let (listener, session) = relay_session(root).await;
    let drop = tokio::spawn(drop_first_reply(listener, address, route, true));
    assert!(!run_submit(root, false).await.status.success());
    let write = drop.await.unwrap().unwrap();
    fs::write(root.join("runtime/session.json"), session).unwrap();
    let retained_client = fs::read(&client).unwrap();
    let path = root.join("proof.json");
    let proof = submit_receipt(prepare(root, "proof.json").await);
    assert_eq!(proof, read_json(&path));
    assert_eq!(proof["format_version"], "1");
    assert_eq!(proof["lineage"], json!({"kind":"original"}));
    assert_eq!(proof["producer_id"], registered["producer_id"]);
    assert_eq!(proof["key"], registered["key"]);
    assert_eq!(proof["sequence"], "1");
    assert_eq!(proof["receipt"], write["receipt"]);
    assert_eq!(
        proof["request_sha256"],
        read_json(&client)["pending"]["sha256"]
    );
    assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    refused(prepare(root, "proof.json").await, "WRITE_PROOF_DESTINATION");
    for reserved in ["client/client-state.tmp", "runtime/proof.json"] {
        refused(prepare(root, reserved).await, "WRITE_PROOF_DESTINATION");
        assert!(!root.join(reserved).exists());
    }
    assert_eq!(fs::read(&client).unwrap(), retained_client);
    assert_eq!(read_json(&path), proof);

    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (_, _, stop, task) = start_client_server(&roots).await;
    let manifest = submit_receipt(
        export(
            root,
            "proof.json",
            "checked.ndjson",
            &["--expect-generation", "1"],
        )
        .await,
    );
    assert_eq!(manifest["view_id"], VIEW);
    assert_eq!(manifest["generation"], "1");
    assert_eq!(manifest["published_commit"], write["receipt"]["commit"]);
    assert_eq!(manifest["total_rows"], "1");
    let exports = root.join("runtime/exports");
    let rows = fs::read_to_string(exports.join("checked.ndjson")).unwrap();
    assert!(rows.contains(r#""value":"17""#));
    assert_eq!(
        read_json(&exports.join("checked.ndjson.manifest.json")),
        manifest
    );
    assert_eq!(fs::read(&client).unwrap(), retained_client);
    assert_eq!(
        submit_receipt(run_submit(root, false).await)["receipt"],
        write["receipt"]
    );

    submit_receipt(run_client(root, "retire-client", false).await);
    refused(
        export(root, "proof.json", "retired.ndjson", &[]).await,
        "WRITE_PROOF_MISMATCH",
    );
    assert!(!exports.join("retired.ndjson").exists());
    assert!(!exports.join("retired.ndjson.manifest.json").exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn write_export_rechecks_the_direct_receipt_atomically_when_the_snapshot_opens() {
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog(address, &auth).await;
    submit_receipt(run_client(root, "register-client", false).await);
    fs::write(
        root.join("batch.json"),
        json!({"mutations":[insert("21")]}).to_string(),
    )
    .unwrap();
    let write = submit_receipt(run_submit(root, true).await);
    let proof = submit_receipt(prepare(root, "first.json").await);
    assert_eq!(proof["receipt"], write["receipt"]);
    assert_eq!(proof["request_sha256"], write["request_sha256"]);
    assert!(proof.get("key").is_none());
    let mut wrong_digest = proof.clone();
    wrong_digest["request_sha256"] = json!("a".repeat(64));
    fs::write(root.join("wrong.json"), wrong_digest.to_string()).unwrap();
    refused(
        export(root, "wrong.json", "wrong.ndjson", &[]).await,
        "WRITE_PROOF_MISMATCH",
    );
    assert!(!root.join("runtime/exports").exists());

    let producer = proof["producer_id"].clone();
    let (listener, session) = relay_session(root).await;
    let supersede = tokio::spawn(async move {
        timeout(Duration::from_secs(10), async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, first, request) = relay_request(stream, address).await;
                let opens =
                    first.starts_with(&format!("POST /api/v1/views/{VIEW}/snapshot-handles "));
                if opens {
                    let next = catalog_fixture_post(
                        address,
                        &auth,
                        "transactions",
                        json!({
                            "producer_id":producer,"sequence":"2","mutations":[insert("22")],
                        }),
                    )
                    .await;
                    assert_eq!(next["sequence"], "2");
                }
                let (code, response) = exchange_text(address, &request).await;
                if opens {
                    assert_eq!(code, 409, "{response}");
                    assert!(
                        serde_json::from_str::<Value>(&response)
                            .unwrap()
                            .get("handle")
                            .is_none()
                    );
                }
                relay_reply(stream, code, &response).await;
                if opens {
                    break;
                }
            }
        })
        .await
        .unwrap();
    });
    refused(
        export(root, "first.json", "superseded.ndjson", &[]).await,
        "WRITE_PROOF_MISMATCH",
    );
    supersede.await.unwrap();
    fs::write(root.join("runtime/session.json"), session).unwrap();
    assert!(!root.join("runtime/exports").exists());
    refused(prepare(root, "later.json").await, "CLIENT_RECONCILE");
    assert!(!root.join("later.json").exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn write_export_refuses_an_original_receipt_on_the_guarded_and_released_restore() {
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("gateway"))
        .unwrap();
    let start = async |data: &str, gateway: &str| {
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
    catalog(address, &auth).await;
    submit_receipt(run_client(root, "register-client", false).await);
    fs::write(
        root.join("batch.json"),
        json!({"mutations":[insert("31")]}).to_string(),
    )
    .unwrap();
    let write = submit_receipt(run_submit(root, true).await);
    let original = submit_receipt(prepare(root, "original.json").await);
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

    let read_receipt = async |address: SocketAddr, auth: &str| {
        let route = format!(
            "/api/v1/producers/{}/status",
            original["producer_id"].as_str().unwrap()
        );
        let (code, status) = exchange(
            address,
            &format!("GET {route} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
        )
        .await;
        assert_eq!(code, 200, "{status}");
        assert_eq!(status["instance_id"], original["instance_id"]);
        assert_eq!(status["latest_request_sha256"], original["request_sha256"]);
        assert_eq!(status["latest_receipt"], write["receipt"]);
    };
    let (address, auth, stop, task) = start("restored/engine", "restored/gateway").await;
    read_receipt(address, &auth).await;
    refused(check(root, "original.json").await, "WRITE_PROOF_MISMATCH");
    refused(
        export(root, "original.json", "original.ndjson", &[]).await,
        "WRITE_PROOF_MISMATCH",
    );
    assert!(!root.join("runtime/exports").exists());
    let guarded = submit_receipt(prepare(root, "guarded.json").await);
    assert_eq!(guarded["lineage"]["kind"], "guarded");
    assert_eq!(guarded["receipt"], original["receipt"]);
    let guarded_export = submit_receipt(export(root, "guarded.json", "guarded.ndjson", &[]).await);
    assert_eq!(
        guarded_export["published_commit"],
        original["published_commit"]
    );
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
    submit_receipt(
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
    read_receipt(address, &auth).await;
    for proof in ["original.json", "guarded.json"] {
        refused(check(root, proof).await, "WRITE_PROOF_MISMATCH");
        refused(
            export(root, proof, "released.ndjson", &[]).await,
            "WRITE_PROOF_MISMATCH",
        );
    }
    assert!(!root.join("runtime/exports/released.ndjson").exists());
    assert!(
        !root
            .join("runtime/exports/released.ndjson.manifest.json")
            .exists()
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn write_export_rejects_malformed_documents_and_conflicting_handoff_flags() {
    let roots = Roots::new();
    let root = &roots.0;
    for malformed in [
        b"{\"format_version\":\"1\",\"format_version\":\"1\"}".to_vec(),
        b"null".to_vec(),
        vec![b' '; 4097],
    ] {
        fs::write(root.join("invalid.json"), malformed).unwrap();
        refused(
            export(root, "invalid.json", "missing.ndjson", &[]).await,
            "WRITE_PROOF_INPUT",
        );
    }
    for flags in [
        &["--after", "source.json"][..],
        &["--wait-for", "requirements.json", "--timeout", "3"][..],
        &["--timeout", "3"][..],
    ] {
        refused(
            export(root, "invalid.json", "missing.ndjson", flags).await,
            "use one of --after",
        );
    }
    assert!(!root.join("runtime/exports").exists());
}

#[tokio::test]
async fn write_export_keeps_consent_and_accepts_a_later_cut_from_other_writers() {
    let options = StoreOptions {
        workspace_key: Some(std::sync::Arc::new(
            rowvane_core::privacy::WorkspaceKey::generate().unwrap(),
        )),
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let root = &roots.0;
    prepare_batch(&roots);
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
    catalog(address, &auth).await;
    submit_receipt(run_client(root, "register-client", false).await);
    fs::write(
        root.join("batch.json"),
        json!({"mutations":[insert("41")]}).to_string(),
    )
    .unwrap();
    let first = submit_receipt(run_submit(root, true).await);
    let proof = submit_receipt(prepare(root, "proof.json").await);
    assert_eq!(proof["receipt"], first["receipt"]);
    refused(
        export(root, "proof.json", "report.ndjson", &[]).await,
        "PLAINTEXT_EXPORT_CONFIRMATION",
    );
    assert!(!root.join("runtime/exports").exists());

    let mut later = fs::DirBuilder::new();
    later.mode(0o700).create(root.join("other-client")).unwrap();
    fs::write(
        root.join("other.json"),
        json!({"mutations":[insert("42")]}).to_string(),
    )
    .unwrap();
    let other = submit_receipt(
        run_cli(
            root,
            &[
                "submit",
                "--runtime-dir",
                "runtime",
                "--client-dir",
                "other-client",
                "--request",
                "other.json",
            ],
        )
        .await,
    );
    assert_ne!(other["producer_id"], first["producer_id"]);
    let consent = ["--confirm-plaintext", "yes"];
    let manifest = submit_receipt(export(root, "proof.json", "report.ndjson", &consent).await);
    assert_eq!(manifest["published_commit"], other["receipt"]["commit"]);
    assert_eq!(manifest["total_rows"], "2");
    let data = root.join("runtime/exports/report.ndjson");
    let before = fs::read(&data).unwrap();
    let permission = data.metadata().unwrap().permissions().mode() & 0o777;
    assert_eq!(permission, 0o600);
    refused(
        export(root, "proof.json", "report.ndjson", &consent).await,
        "EXPORT_DESTINATION",
    );
    assert_eq!(fs::read(data).unwrap(), before);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn write_export_refuses_a_lease_if_the_session_changes_during_view_discovery() {
    export_refuses_retired_session(true).await;
}

#[tokio::test]
async fn fenced_export_refuses_a_lease_if_the_session_changes_during_view_discovery() {
    export_refuses_retired_session(false).await;
}

async fn export_refuses_retired_session(after_write: bool) {
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog(address, &auth).await;
    submit_receipt(run_client(root, "register-client", false).await);
    let commit = submit_receipt(run_submit(root, true).await);
    submit_receipt(prepare(root, "proof.json").await);
    let proof = read_json(&root.join("proof.json"));

    let replacement = Roots::new();
    let (_, _, stop_replacement, replacement_task) = start_client_server(&replacement).await;
    let replacement_session = fs::read(replacement.0.join("runtime/session.json")).unwrap();
    let (listener, session) = relay_session(root).await;
    let session_path = root.join("runtime/session.json");
    let (done, mut finished) = oneshot::channel();
    let relay = tokio::spawn(async move {
        let mut discovered = false;
        loop {
            let stream = tokio::select! {
                _ = &mut finished => return (discovered, false),
                accepted = listener.accept() => accepted.unwrap().0,
            };
            let (stream, first, request) = relay_request(stream, address).await;
            if first.starts_with("POST ") {
                relay_reply(
                    stream,
                    409,
                    r#"{"error":{"code":"UNEXPECTED_LEASE","message":"old session"}}"#,
                )
                .await;
                return (discovered, true);
            }
            let (code, response) = exchange_text(address, &request).await;
            if first.starts_with("GET /api/v1/catalog ") {
                discovered = true;
                fs::write(&session_path, &replacement_session).unwrap();
            }
            relay_reply(stream, code, &response).await;
        }
    });
    let output = if after_write {
        export(
            root,
            "proof.json",
            "switched.ndjson",
            &["--expect-generation", "1"],
        )
        .await
    } else {
        run_cli(
            root,
            &[
                "export-live-results",
                "--runtime-dir",
                "runtime",
                "--view-name",
                "Items",
                "--name",
                "switched.ndjson",
                "--expect-instance",
                proof["instance_id"].as_str().unwrap(),
                "--min-commit",
                commit["receipt"]["commit"].as_str().unwrap(),
            ],
        )
        .await
    };
    let _ = done.send(());
    let (discovered, opened) = relay.await.unwrap();
    fs::write(root.join("runtime/session.json"), session).unwrap();
    assert!(discovered);
    refused(output, "WORKSPACE_CHANGED");
    assert!(!opened);
    assert!(!root.join("runtime/exports").exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    stop_replacement.send(()).unwrap();
    replacement_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn write_proof_check_is_read_only_while_all_snapshot_handles_are_in_use() {
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog(address, &auth).await;
    submit_receipt(run_client(root, "register-client", false).await);
    fs::write(
        root.join("batch.json"),
        json!({"mutations":[insert("51")]}).to_string(),
    )
    .unwrap();
    let write = submit_receipt(run_submit(root, true).await);
    let proof = submit_receipt(prepare(root, "proof.json").await);
    let state_file = root.join("client/client-state.json");
    let client_before = fs::read(&state_file).unwrap();
    let wal_bytes = || {
        fs::read_dir(root.join("data/wal"))
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (entry.file_name(), fs::read(entry.path()).unwrap())
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let log_before = wal_bytes();
    assert!(!log_before.is_empty());
    let route = format!("views/{VIEW}/snapshot-handles");
    let mut handles = Vec::new();
    for _ in 0..4 {
        handles.push(catalog_fixture_post(address, &auth, &route, json!({"page_size":"1"})).await);
    }
    refused(
        export(root, "proof.json", "busy.ndjson", &[]).await,
        "SNAPSHOT_LEASE_LIMIT",
    );
    let checked = submit_receipt(check(root, "proof.json").await);
    assert_eq!(checked["instance_id"], proof["instance_id"]);
    assert_eq!(
        checked["run_id"],
        read_json(&root.join("runtime/session.json"))["run_id"]
    );
    assert_eq!(checked["published_commit"], write["receipt"]["commit"]);
    assert_eq!(checked["proof"], proof);
    assert_eq!(checked["state"], "retained");
    assert!(!root.join("runtime/exports").exists());
    assert_eq!(fs::read(&state_file).unwrap(), client_before);
    assert_eq!(wal_bytes(), log_before);

    let request = format!(
        "POST /api/v1/write-proofs/check HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{proof}",
        proof.to_string().len()
    );
    assert_eq!(exchange(address, &request).await.0, 401);
    let padded = format!("{proof}{}", " ".repeat(4096));
    let request = format!(
        "POST /api/v1/write-proofs/check HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{padded}",
        padded.len()
    );
    let (code, reply) = exchange(address, &request).await;
    assert_eq!(code, 413, "{reply}");
    assert_eq!(reply["error"]["code"], "REQUEST_LIMIT");
    for handle in handles {
        let route = format!(
            "/api/v1/snapshot-handles/{}",
            handle["handle"].as_str().unwrap()
        );
        assert_eq!(
            exchange(
                address,
                &format!("DELETE {route} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n")
            )
            .await
            .0,
            200
        );
    }
    fs::write(
        root.join("batch.json"),
        json!({"mutations":[insert("52")]}).to_string(),
    )
    .unwrap();
    let second = submit_receipt(run_submit(root, true).await);
    assert_eq!(second["sequence"], "2");
    refused(check(root, "proof.json").await, "WRITE_PROOF_MISMATCH");
    assert!(!root.join("runtime/exports").exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
