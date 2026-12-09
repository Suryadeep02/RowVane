use super::*;
use serde_json::json;
use std::{
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::Path,
};

const TABLE: &str = "fd9cad5c-038e-4781-9a8d-ac093b63c6c3";
const KEY: &str = "fd9cad5c-038e-4781-9a8d-ac093b63c6c4";
const ROWS: &str = "fd9cad5c-038e-4781-9a8d-ac093b63c6c5";
const TOTAL: &str = "fd9cad5c-038e-4781-9a8d-ac093b63c6c6";

fn insert(value: &str) -> Value {
    json!({"op":"insert","table_id":TABLE,"row":[{"type":"int64","value":value}]})
}

async fn prepare_views(address: SocketAddr, auth: &str) {
    catalog_fixture_post(
        address,
        auth,
        "catalog/tables",
        json!({"table_id":TABLE,"definition":{"name":"items","primary_key_column_id":KEY,
            "columns":[{"column_id":KEY,"name":"id","type":"int64","nullable":false}],
        }}),
    )
    .await;
    for (id, name, sql) in [
        (ROWS, "Item rows", "SELECT id FROM items"),
        (
            TOTAL,
            "Item count",
            "SELECT COUNT(*) AS item_count FROM items",
        ),
    ] {
        catalog_fixture_post(
            address,
            auth,
            "catalog/views",
            json!({"view_id":id,"name":name,"sql":sql}),
        )
        .await;
    }
}

async fn pair(root: &Path, output: &str, flags: &[&str]) -> std::process::Output {
    let mut args = vec![
        "export-live-report-pair",
        "--runtime-dir",
        "runtime",
        "--request",
        "reports.json",
        "--name",
        output,
    ];
    args.extend_from_slice(flags);
    run_cli(root, &args).await
}

fn write_request(root: &Path, second_generation: &str) {
    fs::write(
        root.join("reports.json"),
        json!({
            "format_version":"1", "views":[
                {"view_id":ROWS,"generation":"1"},
                {"view_id":TOTAL,"generation":second_generation},
            ]
        })
        .to_string(),
    )
    .unwrap();
}

fn refused(output: std::process::Output, code: &str) {
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && output.stdout.is_empty() && error.contains(code),
        "{error}"
    );
}

async fn relay_session(runtime: &Path) -> (tokio::net::TcpListener, Vec<u8>) {
    let path = runtime.join("session.json");
    let original = fs::read(&path).unwrap();
    let mut replacement: Value = serde_json::from_slice(&original).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    replacement["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(path, replacement.to_string()).unwrap();
    (listener, original)
}

#[tokio::test]
async fn report_pair_stays_at_one_cut_when_a_new_write_arrives_before_download() {
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    prepare_views(address, &auth).await;
    submit_receipt(run_client(root, "register-client", false).await);
    fs::write(
        root.join("batch.json"),
        json!({"mutations":[insert("1")]}).to_string(),
    )
    .unwrap();
    let first = submit_receipt(run_submit(root, true).await);
    submit_receipt(
        run_cli(
            root,
            &[
                "prepare-write-proof",
                "--runtime-dir",
                "runtime",
                "--client-dir",
                "client",
                "--output",
                "proof.json",
            ],
        )
        .await,
    );
    write_request(root, "1");

    let (listener, session) = relay_session(&root.join("runtime")).await;
    let (done, mut finished) = oneshot::channel();
    let producer = first["producer_id"].clone();
    let relay = tokio::spawn(async move {
        let mut later = None;
        let mut downloaded = 0;
        let mut released = 0;
        loop {
            let stream = tokio::select! {
                _ = &mut finished => return (later, downloaded, released),
                accepted = listener.accept() => accepted.unwrap().0,
            };
            let (mut stream, first, request) = relay_request(stream, address).await;
            if first.contains("/export HTTP") {
                let mut upstream = TcpStream::connect(address).await.unwrap();
                upstream.write_all(request.as_bytes()).await.unwrap();
                tokio::io::copy(&mut upstream, &mut stream).await.unwrap();
                downloaded += 1;
                continue;
            }
            let (code, response) = exchange_text(address, &request).await;
            if first.starts_with("POST /api/v1/report-snapshots ") && code == 200 {
                assert!(later.is_none());
                let write = catalog_fixture_post(
                    address,
                    &auth,
                    "transactions",
                    json!({
                        "producer_id":producer,"sequence":"2","mutations":[insert("2")],
                    }),
                )
                .await;
                later = Some(write["receipt"]["commit"].clone());
            }
            if first.starts_with("DELETE /api/v1/snapshot-handles/") && code == 200 {
                released += 1;
            }
            relay_reply(stream, code, &response).await;
        }
    });
    let output = pair(root, "bundle", &["--after-write", "proof.json"]).await;
    let _ = done.send(());
    let (later, downloaded, released) = relay.await.unwrap();
    fs::write(root.join("runtime/session.json"), session).unwrap();
    let complete = submit_receipt(output);
    let commit = first["receipt"]["commit"].as_str().unwrap();
    assert_eq!(complete["published_commit"], commit);
    assert!(
        later.unwrap().as_str().unwrap().parse::<u64>().unwrap() > commit.parse::<u64>().unwrap()
    );
    assert_eq!((downloaded, released), (2, 2));
    let directory = root.join("runtime/exports/bundle");
    let manifest: Value =
        serde_json::from_slice(&fs::read(directory.join("complete.json")).unwrap()).unwrap();
    assert_eq!(manifest, complete);
    assert_eq!(
        directory.metadata().unwrap().permissions().mode() & 0o777,
        0o700
    );
    for id in [ROWS, TOTAL] {
        let input = format!("runtime/exports/bundle/{id}.ndjson");
        let verify = submit_receipt(
            run_cli(
                root,
                &[
                    "verify-results",
                    "--input",
                    &input,
                    "--expect-view",
                    id,
                    "--expect-generation",
                    "1",
                    "--min-commit",
                    commit,
                ],
            )
            .await,
        );
        assert_eq!(verify["published_commit"], commit);
        assert_eq!(verify["total_rows"], "1");
        let data = fs::read_to_string(root.join(&input)).unwrap();
        assert!(data.contains(r#""value":"1""#));
        assert!(!data.contains(r#""value":"2""#));
        assert_eq!(
            root.join(input).metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    refused(pair(root, "bundle", &[]).await, "EXPORT_DESTINATION");
    let unchanged: Value =
        serde_json::from_slice(&fs::read(directory.join("complete.json")).unwrap()).unwrap();
    assert_eq!(unchanged, manifest);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn report_pair_rejects_a_stale_generation_and_rolls_back_with_one_lease_left() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    prepare_views(address, &auth).await;
    write_request(root, "2");
    refused(pair(root, "stale", &[]).await, "VIEW_GENERATION_CHANGED");
    assert!(!root.join("runtime/exports/stale").exists());

    write_request(root, "1");
    let route = format!("views/{ROWS}/snapshot-handles");
    let mut handles = Vec::new();
    for _ in 0..3 {
        handles.push(catalog_fixture_post(address, &auth, &route, json!({"page_size":"1"})).await);
    }
    refused(pair(root, "busy", &[]).await, "SNAPSHOT_LEASE_LIMIT");
    assert!(!root.join("runtime/exports/busy").exists());
    handles.push(catalog_fixture_post(address, &auth, &route, json!({"page_size":"1"})).await);
    for handle in handles {
        let path = format!(
            "/api/v1/snapshot-handles/{}",
            handle["handle"].as_str().unwrap()
        );
        let (code, _) = exchange(
            address,
            &format!("DELETE {path} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
        )
        .await;
        assert_eq!(code, 200);
    }
    let output = submit_receipt(pair(root, "retry", &[]).await);
    assert_eq!(output["reports"].as_array().unwrap().len(), 2);
    assert!(root.join("runtime/exports/retry/complete.json").is_file());
    assert_no_spools(root);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

fn assert_no_spools(root: &Path) {
    match fs::read_dir(root.join("runtime/exports")) {
        Ok(mut entries) => assert!(!entries.any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_str()
                .unwrap()
                .starts_with(".rowvane-export-")
        })),
        Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::NotFound),
    }
}

#[tokio::test]
async fn report_pair_cleans_up_after_an_incomplete_reply_or_a_destination_race() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    prepare_views(address, &auth).await;
    write_request(root, "1");
    for scenario in ["truncated", "race", "malformed"] {
        let truncate = scenario == "truncated";
        let (listener, session) = relay_session(&root.join("runtime")).await;
        let collision = root.join("runtime/exports/race");
        let (done, mut finished) = oneshot::channel();
        let relay = tokio::spawn(async move {
            let mut last = String::new();
            let mut released = 0;
            let mut injected = false;
            let mut empty_directory = None;
            loop {
                let stream = tokio::select! {
                    _ = &mut finished => return (injected, released, empty_directory),
                    accepted = listener.accept() => accepted.unwrap().0,
                };
                let (mut stream, first, request) = relay_request(stream, address).await;
                if first.contains("/export HTTP") {
                    if truncate && first.contains(&last) {
                        stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nContent-Length: 12\r\nConnection: close\r\n\r\n{").await.unwrap();
                        injected = true;
                    } else {
                        let mut upstream = TcpStream::connect(address).await.unwrap();
                        upstream.write_all(request.as_bytes()).await.unwrap();
                        let copied = tokio::io::copy(&mut upstream, &mut stream).await;
                        if let Err(error) = copied {
                            assert!(
                                truncate
                                    && matches!(
                                        error.kind(),
                                        std::io::ErrorKind::BrokenPipe
                                            | std::io::ErrorKind::ConnectionReset
                                    ),
                                "{error}"
                            );
                        }
                    }
                    continue;
                }
                let (code, mut response) = exchange_text(address, &request).await;
                if first.starts_with("POST /api/v1/report-snapshots ") && code == 200 {
                    let mut reply: Value = serde_json::from_str(&response).unwrap();
                    last = reply["snapshots"][1]["handle"].as_str().unwrap().to_owned();
                    if scenario == "race" {
                        fs::create_dir(&collision).unwrap();
                        empty_directory = Some(collision.metadata().unwrap().ino());
                        injected = true;
                    }
                    if scenario == "malformed" {
                        reply["snapshots"][1]
                            .as_object_mut()
                            .unwrap()
                            .remove("columns");
                        response = reply.to_string();
                        injected = true;
                    }
                }
                if first.starts_with("DELETE /api/v1/snapshot-handles/") && code == 200 {
                    released += 1;
                }
                relay_reply(stream, code, &response).await;
            }
        });
        let code = if scenario == "race" {
            "EXPORT_DESTINATION"
        } else {
            "EXPORT_INCOMPLETE"
        };
        let output = pair(root, scenario, &[]).await;
        let _ = done.send(());
        let (injected, released, empty_directory) = relay.await.unwrap();
        fs::write(root.join("runtime/session.json"), session).unwrap();
        assert!(injected);
        assert_eq!(released, 2);
        refused(output, code);
        let target = root.join("runtime/exports").join(scenario);
        assert!(!target.join("complete.json").exists());
        if scenario != "race" {
            assert!(!target.exists());
        } else {
            assert_eq!(Some(target.metadata().unwrap().ino()), empty_directory);
            assert_eq!(fs::read_dir(target).unwrap().count(), 0);
        }
        assert_no_spools(root);
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn report_pair_accepts_a_source_proof_and_requires_encrypted_export_consent() {
    let options = StoreOptions {
        workspace_key: Some(std::sync::Arc::new(
            rowvane_core::privacy::WorkspaceKey::generate().unwrap(),
        )),
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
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
    prepare_views(address, &auth).await;
    let source = "fd9cad5c-038e-4781-9a8d-ac093b63c6c7";
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":TABLE,"mode":"versioned","partitions":1},
        }),
    )
    .await;
    let batch = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"1","events":[
                {"revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":"31"}]}},
            ],
        }),
    )
    .await;
    fs::write(
        root.join("sources.json"),
        json!({
            "format_version":"1","instance_id":batch["instance_id"],"lineage":{"kind":"original"},
            "positions":[{"source_id":source,"partition":0,"epoch":"1","min_offset":"1"}],
        })
        .to_string(),
    )
    .unwrap();
    let proof = submit_receipt(
        run_cli(
            root,
            &[
                "wait-source",
                "--runtime-dir",
                "runtime",
                "--requirements",
                "sources.json",
                "--timeout",
                "3",
                "--output",
                "proof.json",
            ],
        )
        .await,
    );
    write_request(root, "1");
    refused(
        pair(root, "public", &["--after", "proof.json"]).await,
        "PLAINTEXT_EXPORT_CONFIRMATION",
    );
    assert!(!root.join("runtime/exports/public").exists());
    assert_no_spools(root);
    refused(
        pair(
            root,
            "../../data/unencrypted-reports",
            &["--after", "proof.json", "--confirm-plaintext", "yes"],
        )
        .await,
        "EXPORT_DESTINATION",
    );
    assert!(!root.join("data/unencrypted-reports").exists());
    let report = submit_receipt(
        pair(
            root,
            "private",
            &["--after", "proof.json", "--confirm-plaintext", "yes"],
        )
        .await,
    );
    assert_eq!(report["published_commit"], proof["published_commit"]);
    assert_eq!(report["instance_id"], proof["instance_id"]);
    let rows =
        fs::read_to_string(root.join(format!("runtime/exports/private/{ROWS}.ndjson"))).unwrap();
    assert!(rows.contains(r#""value":"31""#));
    let count =
        fs::read_to_string(root.join(format!("runtime/exports/private/{TOTAL}.ndjson"))).unwrap();
    assert!(count.contains(r#""value":"1""#));
    assert_eq!(
        fs::read_dir(root.join("runtime/exports/private"))
            .unwrap()
            .count(),
        5
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
