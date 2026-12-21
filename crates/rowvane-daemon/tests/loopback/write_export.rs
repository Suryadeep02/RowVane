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

fn positional(record: &Value, fields: &[&str]) -> Value {
    Value::Array(fields.iter().map(|field| record[*field].clone()).collect())
}

async fn dual_export(root: &Path, name: &str, extra: &[&str]) -> Output {
    let mut args = vec![
        "export-live-results",
        "--runtime-dir",
        "runtime",
        "--view-name",
        "Combined",
        "--name",
        name,
        "--after",
        "source-proof.json",
        "--after-write",
        "write-proof.json",
    ];
    args.extend_from_slice(extra);
    run_cli(root, &args).await
}

const EMPTY_SOURCE: &str = "065bbec2-c08a-4615-b58d-0be824d8b6ea";

async fn create_empty_source(address: SocketAddr, auth: &str) {
    let table = "065bbec2-c08a-4615-b58d-0be824d8b6eb";
    let key = "065bbec2-c08a-4615-b58d-0be824d8b6ec";
    catalog_fixture_post(address, auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"another_source","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"id","type":"int64","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(address, auth, "sources", json!({
        "source_id":EMPTY_SOURCE,"definition":{"table_id":table,"mode":"versioned","partitions":1},
    })).await;
}

async fn empty_source_proof(root: &Path, scope: &Value, output: &str) -> Value {
    fs::write(
        root.join("source-requirement.json"),
        json!({
            "format_version":"1","instance_id":scope["instance_id"],"lineage":scope["lineage"],
            "positions":[{"source_id":EMPTY_SOURCE,"epoch":"1","partition":0,"min_offset":"0"}],
        })
        .to_string(),
    )
    .unwrap();
    submit_receipt(
        run_cli(
            root,
            &[
                "wait-source",
                "--runtime-dir",
                "runtime",
                "--requirements",
                "source-requirement.json",
                "--timeout",
                "3",
                "--output",
                output,
            ],
        )
        .await,
    )
}

#[tokio::test]
async fn dual_export_checks_write_and_source_progress_together() {
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog(address, &auth).await;
    submit_receipt(run_client(root, "register-client", false).await);
    let source_table = "065bbec2-c08a-4615-b58d-0be824d8b6e5";
    let source = "065bbec2-c08a-4615-b58d-0be824d8b6e6";
    let source_key = "065bbec2-c08a-4615-b58d-0be824d8b6e7";
    let time_key = "065bbec2-c08a-4615-b58d-0be824d8b6e8";
    let view = "065bbec2-c08a-4615-b58d-0be824d8b6e9";
    let timestamp = |value: &str| json!({"type":"timestamp_utc","value":value});
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":source_table,"definition":{"name":"progress_items","primary_key_column_id":source_key,"columns":[
            {"column_id":source_key,"name":"id","type":"int64","nullable":false},
            {"column_id":time_key,"name":"observed_at","type":"timestamp_utc","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(address, &auth, "sources", json!({
        "source_id":source,"definition":{"table_id":source_table,"mode":"versioned","partitions":1},
    })).await;
    catalog_fixture_post(address, &auth, "catalog/views", json!({
        "view_id":view,"name":"Combined","sql":"SELECT items.id FROM items JOIN progress_items ON items.id=progress_items.id",
    })).await;
    fs::write(
        root.join("batch.json"),
        json!({"mutations":[insert("51")]}).to_string(),
    )
    .unwrap();
    submit_receipt(run_submit(root, true).await);
    let write = submit_receipt(prepare(root, "write-proof.json").await);
    catalog_fixture_post(address, &auth, "source-batches", json!({
        "source_id":source,"epoch":"1","partition":0,"offset":"1","events":[{
            "revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":"51"},timestamp("100")]},
        }],
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "source-controls",
        json!({
            "source_id":source,"epoch":"1","partition":0,"sequence":"1","expected_offset":"1",
            "action":{"op":"advance_watermark","watermark":timestamp("100")},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "source-clocks",
        json!({
            "source_id":source,"epoch":"1","sequence":"1","time":timestamp("100"),
        }),
    )
    .await;
    fs::write(
        root.join("requirements.json"),
        json!({
            "format_version":"3","instance_id":write["instance_id"],"lineage":write["lineage"],
            "positions":[{"source_id":source,"epoch":"1","partition":0,"min_offset":"1"}],
            "watermarks":[{"source_id":source,"epoch":"1","min_watermark":timestamp("100")}],
            "rolling_clocks":[{"source_id":source,"epoch":"1","min_rolling_time":timestamp("100")}],
        })
        .to_string(),
    )
    .unwrap();
    let source_proof = submit_receipt(
        run_cli(
            root,
            &[
                "wait-source",
                "--runtime-dir",
                "runtime",
                "--requirements",
                "requirements.json",
                "--timeout",
                "3",
                "--output",
                "source-proof.json",
            ],
        )
        .await,
    );

    // A proof with fields belonging to another lineage must not be normalized
    // into a valid Original proof by typed deserialization.
    let unexpected_lineage = json!({"kind":"original","authority_epoch":source_table});
    let mut invalid_source = source_proof.clone();
    invalid_source["lineage"] = unexpected_lineage.clone();
    fs::write(root.join("source-proof.json"), invalid_source.to_string()).unwrap();
    refused(
        dual_export(
            root,
            "bad-source-both.ndjson",
            &["--include-lineage", "yes"],
        )
        .await,
        "SOURCE_HANDOFF_INPUT",
    );
    refused(
        run_cli(
            root,
            &[
                "export-live-results",
                "--runtime-dir",
                "runtime",
                "--view",
                view,
                "--name",
                "bad-source.ndjson",
                "--include-lineage",
                "yes",
                "--after",
                "source-proof.json",
            ],
        )
        .await,
        "SOURCE_HANDOFF_INPUT",
    );
    fs::write(root.join("source-proof.json"), source_proof.to_string()).unwrap();
    let mut invalid_write = write.clone();
    invalid_write["lineage"] = unexpected_lineage.clone();
    fs::write(root.join("write-proof.json"), invalid_write.to_string()).unwrap();
    refused(
        dual_export(root, "bad-write-both.ndjson", &["--include-lineage", "yes"]).await,
        "WRITE_PROOF_INPUT",
    );
    refused(
        run_cli(
            root,
            &[
                "export-live-results",
                "--runtime-dir",
                "runtime",
                "--view",
                view,
                "--name",
                "bad-write.ndjson",
                "--include-lineage",
                "yes",
                "--after-write",
                "write-proof.json",
            ],
        )
        .await,
        "WRITE_PROOF_INPUT",
    );
    fs::write(root.join("write-proof.json"), write.to_string()).unwrap();
    assert!(!root.join("runtime/exports").exists());

    // Positional arrays can deserialize as structs. Every record in a proof
    // file must retain the typed object shape emitted by the writer.
    for (field, fields) in [
        (
            "positions",
            &[
                "source_id",
                "table_id",
                "epoch",
                "partition",
                "min_offset",
                "high_water",
            ][..],
        ),
        (
            "watermarks",
            &[
                "source_id",
                "table_id",
                "epoch",
                "min_watermark",
                "observed_watermark",
                "source_complete",
            ][..],
        ),
        (
            "rolling_clocks",
            &[
                "source_id",
                "table_id",
                "epoch",
                "min_rolling_time",
                "observed_clock",
            ][..],
        ),
    ] {
        let mut malformed = source_proof.clone();
        malformed[field][0] = positional(&source_proof[field][0], fields);
        fs::write(root.join("source-proof.json"), malformed.to_string()).unwrap();
        refused(
            dual_export(root, &format!("positional-{field}.ndjson"), &[]).await,
            "SOURCE_HANDOFF_INPUT",
        );
    }
    let mut malformed = source_proof.clone();
    malformed["rolling_clocks"][0]["observed_clock"] = positional(
        &source_proof["rolling_clocks"][0]["observed_clock"],
        &["time", "sequence"],
    );
    let positional_source = positional(
        &source_proof,
        &[
            "format_version",
            "instance_id",
            "lineage",
            "run_id",
            "published_commit",
            "positions",
            "watermarks",
            "rolling_clocks",
        ],
    );
    for value in [malformed, positional_source] {
        fs::write(root.join("source-proof.json"), value.to_string()).unwrap();
        refused(
            dual_export(root, "positional-source.ndjson", &[]).await,
            "SOURCE_HANDOFF_INPUT",
        );
    }
    fs::write(root.join("source-proof.json"), source_proof.to_string()).unwrap();
    let mut malformed = write.clone();
    malformed["receipt"] = positional(
        &write["receipt"],
        &["commit", "operation_count", "changed_key_count"],
    );
    let positional_write = positional(
        &write,
        &[
            "format_version",
            "instance_id",
            "lineage",
            "published_commit",
            "producer_id",
            "key",
            "sequence",
            "request_sha256",
            "receipt",
        ],
    );
    for value in [malformed, positional_write] {
        fs::write(root.join("write-proof.json"), value.to_string()).unwrap();
        refused(
            dual_export(root, "positional-write.ndjson", &[]).await,
            "WRITE_PROOF_INPUT",
        );
    }
    let mut null_key = write.clone();
    null_key["key"] = Value::Null;
    fs::write(root.join("write-proof.json"), null_key.to_string()).unwrap();
    assert_eq!(
        submit_receipt(check(root, "write-proof.json").await)["state"],
        "retained"
    );
    fs::write(root.join("write-proof.json"), write.to_string()).unwrap();
    assert!(!root.join("runtime/exports").exists());

    let manifest = submit_receipt(
        dual_export(
            root,
            "both.ndjson",
            &["--include-lineage", "yes", "--expect-generation", "1"],
        )
        .await,
    );
    assert_eq!(manifest["view_id"], view);
    assert_eq!(manifest["generation"], "1");
    assert_eq!(
        manifest["published_commit"],
        source_proof["published_commit"]
    );
    assert_eq!(manifest["write_lineage"], write["lineage"]);
    assert_eq!(manifest["total_rows"], "1");
    let data = root.join("runtime/exports/both.ndjson");
    let bytes = fs::read(&data).unwrap();
    assert!(String::from_utf8_lossy(&bytes).contains(r#""value":"51""#));
    assert_eq!(
        read_json(&root.join("runtime/exports/both.ndjson.manifest.json")),
        manifest
    );
    assert!(!dual_export(root, "both.ndjson", &[]).await.status.success());
    assert_eq!(fs::read(data).unwrap(), bytes);

    // Check the daemon directly so a client precheck cannot conceal missing
    // validation against the root that actually owns the report.
    let guard = json!({"proof":source_proof,"generation":"1","minimum":{
        "instance_id":source_proof["instance_id"],"run_id":source_proof["run_id"],
        "published_commit":source_proof["published_commit"],
    }});
    let input = json!({"page_size":"1","after_write":write,"after_source":guard});
    let open = async |input: Value| {
        let payload = input.to_string();
        let request = format!(
            "POST /api/v1/views/{view}/snapshot-handles HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{payload}",
            payload.len()
        );
        exchange(address, &request).await
    };
    for (field, value) in [
        (
            "positions",
            json!([{
                "source_id":source,"table_id":source_table,"epoch":"1","partition":0,
                "min_offset":"2","high_water":"2",
            }]),
        ),
        (
            "watermarks",
            json!([{
                "source_id":source,"table_id":source_table,"epoch":"1",
                "min_watermark":timestamp("100"),"observed_watermark":timestamp("101"),"source_complete":false,
            }]),
        ),
        (
            "rolling_clocks",
            json!([{
                "source_id":source,"table_id":source_table,"epoch":"1",
                "min_rolling_time":timestamp("100"),"observed_clock":{"sequence":"1","time":timestamp("101")},
            }]),
        ),
        (
            "lineage",
            json!({"kind":"released","authority_epoch":source_table}),
        ),
    ] {
        let mut forged = input.clone();
        forged["after_source"]["proof"][field] = value;
        let (code, response) = open(forged).await;
        assert_eq!(code, 409, "{field}: {response}");
        assert_eq!(response["error"]["code"], "SOURCE_HANDOFF_MISMATCH");
        assert!(response.get("handle").is_none());
    }
    let mut stale_generation = input.clone();
    stale_generation["after_source"]["generation"] = json!("2");
    let (code, response) = open(stale_generation).await;
    assert_eq!(code, 409, "{response}");
    assert_eq!(response["error"]["code"], "VIEW_GENERATION_CHANGED");
    assert!(response.get("handle").is_none());
    let mut source_only = input.clone();
    source_only.as_object_mut().unwrap().remove("after_write");
    let (code, response) = open(source_only).await;
    assert_eq!(code, 400, "{response}");
    assert!(response.get("handle").is_none());
    for combined in [false, true] {
        let mut malformed = input.clone();
        malformed["after_write"]["lineage"] = unexpected_lineage.clone();
        if !combined {
            malformed.as_object_mut().unwrap().remove("after_source");
        }
        let (code, response) = open(malformed).await;
        assert_eq!(code, 400, "{response}");
        assert!(response.get("handle").is_none());
        let mut positional_input = input.clone();
        positional_input["after_write"]["receipt"] = positional(
            &write["receipt"],
            &["commit", "operation_count", "changed_key_count"],
        );
        if !combined {
            positional_input
                .as_object_mut()
                .unwrap()
                .remove("after_source");
        }
        let (code, response) = open(positional_input).await;
        assert_eq!(code, 400, "{response}");
        assert!(response.get("handle").is_none());
    }
    let mut malformed = input.clone();
    malformed["after_source"]["proof"]["lineage"] = unexpected_lineage;
    let (code, response) = open(malformed).await;
    assert_eq!(code, 400, "{response}");
    assert!(response.get("handle").is_none());

    let mut stale = source_proof.clone();
    stale["positions"][0]["epoch"] = json!("2");
    fs::write(root.join("source-proof.json"), stale.to_string()).unwrap();
    refused(
        dual_export(root, "stale.ndjson", &[]).await,
        "SOURCE_HANDOFF_MISMATCH",
    );
    assert!(!root.join("runtime/exports/stale.ndjson").exists());
    fs::write(root.join("source-proof.json"), source_proof.to_string()).unwrap();

    // Progress from a separate ordered source write does not supersede the
    // retained direct producer receipt.
    let later = catalog_fixture_post(
        address,
        &auth,
        "source-clocks",
        json!({
            "source_id":source,"epoch":"1","sequence":"2","time":timestamp("101"),
        }),
    )
    .await;
    let advanced = submit_receipt(dual_export(root, "later.ndjson", &[]).await);
    assert_eq!(advanced["published_commit"], later["published_commit"]);
    assert_eq!(advanced["format"], "rowvane-results-v1");
    assert!(advanced.get("write_lineage").is_none());

    // Retire the client session after the verified stream, while releasing
    // its lease. A combined guard must still fence publication.
    let (listener, session) = relay_session(root).await;
    let session_file = root.join("runtime/session.json");
    let replacement = session.clone();
    let retired = tokio::spawn(async move {
        timeout(Duration::from_secs(10), async {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (mut stream, first, request) = relay_request(stream, address).await;
                let releasing = first.starts_with("DELETE /api/v1/snapshot-handles/");
                if releasing {
                    fs::write(&session_file, &replacement).unwrap();
                }
                let mut target = TcpStream::connect(address).await.unwrap();
                target.write_all(request.as_bytes()).await.unwrap();
                tokio::io::copy(&mut target, &mut stream).await.unwrap();
                if releasing {
                    break;
                }
            }
        })
        .await
        .unwrap()
    });
    refused(
        dual_export(root, "retired-session.ndjson", &[]).await,
        "WORKSPACE_CHANGED",
    );
    retired.await.unwrap();
    fs::write(root.join("runtime/session.json"), session).unwrap();
    assert!(!root.join("runtime/exports/retired-session.ndjson").exists());
    assert!(
        !root
            .join("runtime/exports/retired-session.ndjson.manifest.json")
            .exists()
    );

    // Supersede the receipt after source preflight, immediately before opening
    // the snapshot. The pinned daemon must refuse the request.
    let (listener, session) = relay_session(root).await;
    let producer = write["producer_id"].clone();
    let supersede = tokio::spawn(async move {
        timeout(Duration::from_secs(10), async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, first, request) = relay_request(stream, address).await;
                let opens =
                    first.starts_with(&format!("POST /api/v1/views/{view}/snapshot-handles "));
                if opens {
                    catalog_fixture_post(
                        address,
                        &auth,
                        "transactions",
                        json!({
                            "producer_id":producer,"sequence":"2","mutations":[insert("52")],
                        }),
                    )
                    .await;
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
        .unwrap()
    });
    refused(
        dual_export(root, "superseded.ndjson", &[]).await,
        "WRITE_PROOF_MISMATCH",
    );
    supersede.await.unwrap();
    fs::write(root.join("runtime/session.json"), session).unwrap();
    assert!(!root.join("runtime/exports/superseded.ndjson").exists());
    assert!(
        !root
            .join("runtime/exports/superseded.ndjson.manifest.json")
            .exists()
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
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
    create_empty_source(address, &auth).await;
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
    empty_source_proof(root, &proof, "source-proof.json").await;
    assert_eq!(proof, read_json(&path));
    let mut malformed_key = proof.clone();
    malformed_key["key"] = positional(&proof["key"], &["slot", "generation"]);
    fs::write(root.join("malformed-key.json"), malformed_key.to_string()).unwrap();
    refused(check(root, "malformed-key.json").await, "WRITE_PROOF_INPUT");
    refused(
        export(
            root,
            "malformed-key.json",
            "malformed-key.ndjson",
            &["--after", "source-proof.json"],
        )
        .await,
        "WRITE_PROOF_INPUT",
    );
    assert!(!root.join("runtime/exports").exists());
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
    let combined = submit_receipt(
        export(
            root,
            "proof.json",
            "checked-both.ndjson",
            &["--after", "source-proof.json"],
        )
        .await,
    );
    assert_eq!(combined["published_commit"], manifest["published_commit"]);

    submit_receipt(run_client(root, "retire-client", false).await);
    refused(
        export(root, "proof.json", "retired.ndjson", &[]).await,
        "WRITE_PROOF_MISMATCH",
    );
    assert!(!exports.join("retired.ndjson").exists());
    assert!(!exports.join("retired.ndjson.manifest.json").exists());
    refused(
        export(
            root,
            "proof.json",
            "retired-both.ndjson",
            &["--after", "source-proof.json"],
        )
        .await,
        "WRITE_PROOF_MISMATCH",
    );
    assert!(!exports.join("retired-both.ndjson").exists());
    assert!(!exports.join("retired-both.ndjson.manifest.json").exists());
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
    let mut positional_write = proof.clone();
    positional_write["receipt"] = positional(
        &proof["receipt"],
        &["commit", "operation_count", "changed_key_count"],
    );
    let raw_open = async |write: Value| {
        let body = json!({"page_size":"1","after_write":write}).to_string();
        exchange(address,&format!(
            "POST /api/v1/views/{VIEW}/snapshot-handles HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()
        )).await
    };
    let (code, response) = raw_open(positional_write.clone()).await;
    assert_eq!(code, 400, "{response}");
    assert!(response.get("handle").is_none());
    let body = positional_write.to_string();
    let (code, response) = exchange(address, &format!(
        "POST /api/v1/write-proofs/check HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len()
    )).await;
    assert_eq!(code, 400, "{response}");
    assert_eq!(response["error"]["code"], "WRITE_PROOF_INPUT");
    let mut explicit_null = proof.clone();
    explicit_null["key"] = Value::Null;
    let (code, response) = raw_open(explicit_null).await;
    assert_eq!(code, 200, "{response}");
    let handle = response["handle"].as_str().unwrap();
    let (code, response) = exchange(
        address,
        &format!(
            "DELETE /api/v1/snapshot-handles/{handle} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"
        ),
    )
    .await;
    assert_eq!(code, 200, "{response}");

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
    create_empty_source(address, &auth).await;
    submit_receipt(run_client(root, "register-client", false).await);
    fs::write(
        root.join("batch.json"),
        json!({"mutations":[insert("31")]}).to_string(),
    )
    .unwrap();
    let write = submit_receipt(run_submit(root, true).await);
    let original = submit_receipt(prepare(root, "original.json").await);
    empty_source_proof(root, &original, "original-source.json").await;
    let archive = submit_receipt(
        export(
            root,
            "original.json",
            "trusted.ndjson",
            &["--include-lineage", "yes"],
        )
        .await,
    );
    assert_eq!(archive["format"], "rowvane-results-v2");
    assert_eq!(archive["write_lineage"], original["lineage"]);
    assert_eq!(
        submit_receipt(
            export(
                root,
                "original.json",
                "original-both.ndjson",
                &["--after", "original-source.json"]
            )
            .await
        )["published_commit"],
        original["published_commit"]
    );
    let legacy = submit_receipt(export(root, "original.json", "legacy.ndjson", &[]).await);
    assert_eq!(legacy["format"], "rowvane-results-v1");
    assert!(legacy.get("write_lineage").is_none());
    let header: Value = serde_json::from_str(
        fs::read_to_string(root.join("runtime/exports/trusted.ndjson"))
            .unwrap()
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(header["write_lineage"], archive["write_lineage"]);
    assert_eq!(header["format"], archive["format"]);
    fs::rename(root.join("runtime/exports"), root.join("original-archives")).unwrap();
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
    refused(
        export(
            root,
            "original.json",
            "original-both.ndjson",
            &["--after", "original-source.json"],
        )
        .await,
        "EXPORT_LINEAGE_MISMATCH",
    );
    assert!(!root.join("runtime/exports").exists());
    let guarded = submit_receipt(prepare(root, "guarded.json").await);
    empty_source_proof(root, &guarded, "guarded-source.json").await;
    refused(
        export(
            root,
            "guarded.json",
            "mismatched-both.ndjson",
            &["--after", "original-source.json"],
        )
        .await,
        "WRITE_PROOF_MISMATCH",
    );
    assert!(!root.join("runtime/exports").exists());
    assert_eq!(
        submit_receipt(
            export(
                root,
                "guarded.json",
                "guarded-both.ndjson",
                &["--after", "guarded-source.json"]
            )
            .await
        )["published_commit"],
        original["published_commit"]
    );
    assert_eq!(guarded["lineage"]["kind"], "guarded");
    assert_eq!(guarded["receipt"], original["receipt"]);
    let guarded_export = submit_receipt(
        export(
            root,
            "guarded.json",
            "guarded.ndjson",
            &["--include-lineage", "yes"],
        )
        .await,
    );
    assert_eq!(
        guarded_export["published_commit"],
        original["published_commit"]
    );
    assert_eq!(guarded_export["write_lineage"], guarded["lineage"]);
    let compare = async |before: &str, after: &str, output: &str| {
        run_cli(
            root,
            &[
                "compare-results",
                "--before",
                before,
                "--after",
                after,
                "--output",
                output,
            ],
        )
        .await
    };
    refused(
        compare(
            "original-archives/trusted.ndjson",
            "runtime/exports/guarded.ndjson",
            "refused.ndjson",
        )
        .await,
        "COMPARE_LINEAGE_MISMATCH",
    );
    assert!(!root.join("refused.ndjson").exists());
    refused(
        compare(
            "original-archives/legacy.ndjson",
            "original-archives/trusted.ndjson",
            "refused.ndjson",
        )
        .await,
        "COMPARE_LINEAGE_MISMATCH",
    );
    assert!(!root.join("refused.ndjson").exists());
    assert_eq!(
        submit_receipt(
            compare(
                "original-archives/legacy.ndjson",
                "original-archives/legacy.ndjson",
                "legacy-diff.ndjson"
            )
            .await
        )["added_rows"],
        "0"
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
    let export_branch = async |name: &str| {
        submit_receipt(
            run_cli(
                root,
                &[
                    "export-live-results",
                    "--runtime-dir",
                    "runtime",
                    "--view",
                    VIEW,
                    "--name",
                    name,
                    "--include-lineage",
                    "yes",
                ],
            )
            .await,
        )
    };
    let equal = export_branch("released-trusted.ndjson").await;
    assert_eq!(equal["instance_id"], archive["instance_id"]);
    assert_eq!(equal["published_commit"], archive["published_commit"]);
    assert_eq!(
        equal["write_lineage"],
        json!({"kind":"released","authority_epoch":released["authority_epoch"]})
    );
    for before in [
        "original-archives/trusted.ndjson",
        "runtime/exports/guarded.ndjson",
    ] {
        refused(
            compare(
                before,
                "runtime/exports/released-trusted.ndjson",
                "refused.ndjson",
            )
            .await,
            "COMPARE_LINEAGE_MISMATCH",
        );
        assert!(!root.join("refused.ndjson").exists());
    }
    let auth = format!(
        "{auth}X-RowVane-Write-Epoch: {}\r\n",
        released["authority_epoch"].as_str().unwrap()
    );
    catalog_fixture_post(
        address,
        &auth,
        "transactions",
        json!({
            "producer_id":original["producer_id"],"sequence":"2","mutations":[insert("32")],
        }),
    )
    .await;
    let higher = export_branch("higher.ndjson").await;
    assert!(
        higher["published_commit"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > archive["published_commit"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
    );
    refused(
        compare(
            "original-archives/trusted.ndjson",
            "runtime/exports/higher.ndjson",
            "refused.ndjson",
        )
        .await,
        "COMPARE_LINEAGE_MISMATCH",
    );
    assert!(!root.join("refused.ndjson").exists());
    let changed = submit_receipt(
        compare(
            "runtime/exports/released-trusted.ndjson",
            "runtime/exports/higher.ndjson",
            "same-branch-changes.ndjson",
        )
        .await,
    );
    assert_eq!(changed["added_rows"], "1");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (_, _, stop, task) = start("restored/engine", "restored/gateway").await;
    let restarted = export_branch("restarted.ndjson").await;
    assert_ne!(restarted["run_id"], higher["run_id"]);
    assert_eq!(restarted["write_lineage"], higher["write_lineage"]);
    let diff = submit_receipt(
        compare(
            "runtime/exports/higher.ndjson",
            "runtime/exports/restarted.ndjson",
            "same-history.ndjson",
        )
        .await,
    );
    assert_eq!(diff["write_lineage"], higher["write_lineage"]);
    assert_eq!(diff["added_rows"], "0");
    assert_eq!(diff["removed_rows"], "0");
    assert_eq!(
        submit_receipt(
            run_cli(
                root,
                &[
                    "verify-results",
                    "--input",
                    "runtime/exports/restarted.ndjson"
                ]
            )
            .await
        ),
        restarted,
    );
    fs::copy(
        root.join("runtime/exports/restarted.ndjson"),
        root.join("tampered.ndjson"),
    )
    .unwrap();
    let mut tampered = restarted.clone();
    tampered["write_lineage"] = json!({"kind":"original"});
    fs::write(
        root.join("tampered.ndjson.manifest.json"),
        tampered.to_string(),
    )
    .unwrap();
    refused(
        run_cli(
            root,
            &[
                "verify-results",
                "--input",
                "tampered.ndjson",
                "--output",
                "refused-proof.json",
            ],
        )
        .await,
        "EXPORT_INCOMPLETE",
    );
    assert!(!root.join("refused-proof.json").exists());
    refused(
        compare(
            "runtime/exports/higher.ndjson",
            "tampered.ndjson",
            "refused.ndjson",
        )
        .await,
        "EXPORT_INCOMPLETE",
    );
    assert!(!root.join("refused.ndjson").exists());
    let bytes = fs::read(root.join("same-history.ndjson")).unwrap();
    assert!(
        !compare(
            "runtime/exports/higher.ndjson",
            "runtime/exports/restarted.ndjson",
            "same-history.ndjson"
        )
        .await
        .status
        .success()
    );
    assert_eq!(fs::read(root.join("same-history.ndjson")).unwrap(), bytes);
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
        json!({
            "format_version":"1","instance_id":TABLE,
            "lineage":{"kind":"original","authority_epoch":KEY},
            "published_commit":"1","producer_id":VIEW,"sequence":"1",
            "request_sha256":"a".repeat(64),
            "receipt":{"commit":"1","operation_count":"1","changed_key_count":"1"},
        })
        .to_string()
        .into_bytes(),
        json!({
            "format_version":"1","instance_id":TABLE,"lineage":{"kind":"original"},
            "published_commit":"1","producer_id":VIEW,"sequence":"1",
            "request_sha256":"a".repeat(64),"receipt":["1","1","1"],
        })
        .to_string()
        .into_bytes(),
    ] {
        fs::write(root.join("invalid.json"), malformed).unwrap();
        refused(
            export(root, "invalid.json", "missing.ndjson", &[]).await,
            "WRITE_PROOF_INPUT",
        );
    }
    refused(
        export(
            root,
            "invalid.json",
            "missing.ndjson",
            &["--after", "source.json"],
        )
        .await,
        "SOURCE_HANDOFF_INPUT",
    );
    for flags in [
        &["--wait-for", "requirements.json", "--timeout", "3"][..],
        &["--timeout", "3"][..],
    ] {
        refused(
            export(root, "invalid.json", "missing.ndjson", flags).await,
            "use --after",
        );
    }
    assert!(!root.join("runtime/exports").exists());
}

#[tokio::test]
async fn lineage_export_refuses_inconsistent_status_before_downloading_or_publishing() {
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
    submit_receipt(run_submit(root, true).await);
    let proof = submit_receipt(prepare(root, "proof.json").await);
    let source_table = "065bbec2-c08a-4615-b58d-0be824d8b6e5";
    let source = "065bbec2-c08a-4615-b58d-0be824d8b6e6";
    let source_key = "065bbec2-c08a-4615-b58d-0be824d8b6e7";
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":source_table,"definition":{"name":"progress_items","primary_key_column_id":source_key,"columns":[
            {"column_id":source_key,"name":"id","type":"int64","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(address, &auth, "sources", json!({
        "source_id":source,"definition":{"table_id":source_table,"mode":"versioned","partitions":1},
    })).await;
    fs::write(
        root.join("requirements.json"),
        json!({
            "format_version":"1","instance_id":proof["instance_id"],"lineage":proof["lineage"],
            "positions":[{"source_id":source,"epoch":"1","partition":0,"min_offset":"0"}],
        })
        .to_string(),
    )
    .unwrap();
    submit_receipt(
        run_cli(
            root,
            &[
                "wait-source",
                "--runtime-dir",
                "runtime",
                "--requirements",
                "requirements.json",
                "--timeout",
                "3",
                "--output",
                "source-proof.json",
            ],
        )
        .await,
    );
    let released =
        json!({"kind":"released","authority_epoch":"065bbec2-c08a-4615-b58d-0be824d8b6e8"});
    let guarded = json!({"kind":"guarded","backup_index_sha256":"a".repeat(64)});
    let original = json!({"kind":"original"});
    let authority = released["authority_epoch"].clone();
    let both = &[
        "--after",
        "source-proof.json",
        "--after-write",
        "proof.json",
    ][..];
    for (name, lineage, epoch, guard, include, expect_open, expect_success) in [
        (
            "different.ndjson",
            Some(released.clone()),
            Some(authority.clone()),
            &[][..],
            true,
            true,
            false,
        ),
        ("missing.ndjson", None, None, &[][..], true, false, false),
        (
            "null.ndjson",
            Some(Value::Null),
            None,
            &[][..],
            true,
            false,
            false,
        ),
        (
            "extra.ndjson",
            Some(json!({"kind":"original","unexpected":true})),
            None,
            &[][..],
            true,
            false,
            false,
        ),
        (
            "digest.ndjson",
            Some(json!({"kind":"guarded","backup_index_sha256":"bad"})),
            None,
            &[][..],
            true,
            false,
            false,
        ),
        (
            "write-proof.ndjson",
            Some(guarded.clone()),
            None,
            &["--after-write", "proof.json"][..],
            true,
            false,
            false,
        ),
        (
            "source-proof.ndjson",
            Some(guarded.clone()),
            None,
            &["--after", "source-proof.json"][..],
            true,
            false,
            false,
        ),
        (
            "wait-proof.ndjson",
            Some(guarded.clone()),
            None,
            &["--wait-for", "requirements.json", "--timeout", "3"][..],
            true,
            false,
            false,
        ),
        (
            "original-extra-authority.ndjson",
            Some(original.clone()),
            Some(authority.clone()),
            &["--after-write", "proof.json"][..],
            true,
            false,
            false,
        ),
        (
            "original-null-authority.ndjson",
            Some(original.clone()),
            Some(Value::Null),
            &["--after", "source-proof.json"][..],
            true,
            false,
            false,
        ),
        (
            "guarded-extra-authority.ndjson",
            Some(guarded),
            Some(authority.clone()),
            &[][..],
            true,
            false,
            false,
        ),
        (
            "released-missing-authority.ndjson",
            Some(released.clone()),
            None,
            &[][..],
            true,
            false,
            false,
        ),
        (
            "released-wrong-authority.ndjson",
            Some(released),
            Some(json!(source)),
            &[][..],
            true,
            false,
            false,
        ),
        (
            "dual-extra-authority.ndjson",
            Some(original.clone()),
            Some(authority.clone()),
            both,
            true,
            false,
            false,
        ),
        (
            "dual-legacy-extra-authority.ndjson",
            Some(original),
            Some(authority),
            both,
            false,
            false,
            false,
        ),
        ("legacy.ndjson", None, None, &[][..], false, true, true),
        (
            "legacy-source.ndjson",
            None,
            None,
            &["--after", "source-proof.json"][..],
            false,
            true,
            true,
        ),
        (
            "legacy-write.ndjson",
            None,
            None,
            &["--after-write", "proof.json"][..],
            false,
            true,
            true,
        ),
    ] {
        let (listener, session) = relay_session(root).await;
        let (done, mut finished) = oneshot::channel();
        let relay = tokio::spawn(async move {
            let (mut opened, mut downloaded, mut released) = (false, false, false);
            loop {
                let stream = tokio::select! {
                    _ = &mut finished => return (opened, downloaded, released),
                    accepted = listener.accept() => accepted.unwrap().0,
                };
                let (mut stream, first, request) = relay_request(stream, address).await;
                if first.starts_with("GET /api/v1/status ") {
                    let (code, mut reply) = exchange(address, &request).await;
                    assert_eq!(code, 200);
                    if let Some(lineage) = &lineage {
                        reply["write_lineage"] = lineage.clone();
                    } else {
                        reply.as_object_mut().unwrap().remove("write_lineage");
                    }
                    if let Some(epoch) = &epoch {
                        reply["authority_epoch"] = epoch.clone();
                    } else {
                        reply.as_object_mut().unwrap().remove("authority_epoch");
                    }
                    relay_reply(stream, code, &reply.to_string()).await;
                } else {
                    opened |= first.starts_with("POST /api/v1/views/")
                        && first.contains("/snapshot-handles ");
                    downloaded |= first.starts_with("GET /api/v1/snapshot-handles/")
                        && first.contains("/export ");
                    released |= first.starts_with("DELETE /api/v1/snapshot-handles/");
                    let mut target = TcpStream::connect(address).await.unwrap();
                    target.write_all(request.as_bytes()).await.unwrap();
                    tokio::io::copy(&mut target, &mut stream).await.unwrap();
                }
            }
        });
        let mut args = vec![
            "export-live-results",
            "--runtime-dir",
            "runtime",
            "--view",
            VIEW,
            "--name",
            name,
        ];
        if include {
            args.extend(["--include-lineage", "yes"]);
        }
        args.extend_from_slice(guard);
        let output = run_cli(root, &args).await;
        let _ = done.send(());
        let (opened, downloaded, released) = relay.await.unwrap();
        fs::write(root.join("runtime/session.json"), session).unwrap();
        if !expect_success {
            assert!(
                !output.status.success(),
                "lineage-aware export accepted contradictory or absent status for {name}"
            );
            refused(output, "EXPORT_LINEAGE_MISMATCH");
            assert!(!root.join("runtime/exports").exists());
            assert!(!downloaded);
        } else {
            let legacy = submit_receipt(output);
            assert_eq!(legacy["format"], "rowvane-results-v1");
            assert!(legacy.get("write_lineage").is_none());
            assert!(downloaded);
        }
        assert_eq!(opened, expect_open, "unexpected lease opening for {name}");
        assert_eq!(released, expect_open, "unexpected lease release for {name}");
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_exports_reject_noncanonical_inventory_lineage_before_opening() {
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog(address, &auth).await;
    create_empty_source(address, &auth).await;
    submit_receipt(run_client(root, "register-client", false).await);
    fs::write(
        root.join("batch.json"),
        json!({"mutations":[insert("51")]}).to_string(),
    )
    .unwrap();
    submit_receipt(run_submit(root, true).await);
    let proof = submit_receipt(prepare(root, "proof.json").await);
    empty_source_proof(root, &proof, "source-proof.json").await;
    let source_args = [
        "export-live-results",
        "--runtime-dir",
        "runtime",
        "--view",
        VIEW,
        "--name",
        "source-inventory.ndjson",
        "--include-lineage",
        "yes",
        "--after",
        "source-proof.json",
    ];
    let combined_args = [
        "export-live-results",
        "--runtime-dir",
        "runtime",
        "--view",
        VIEW,
        "--name",
        "combined-inventory.ndjson",
        "--include-lineage",
        "yes",
        "--after",
        "source-proof.json",
        "--after-write",
        "proof.json",
    ];
    let wait_args = [
        "wait-source",
        "--runtime-dir",
        "runtime",
        "--requirements",
        "source-requirement.json",
        "--timeout",
        "3",
        "--output",
        "bad-source-proof.json",
    ];
    for (args, code) in [
        (&source_args[..], "SOURCE_HANDOFF_MISMATCH"),
        (&combined_args[..], "SOURCE_HANDOFF_MISMATCH"),
        (&wait_args[..], "SOURCE_WAIT_LINEAGE_CHANGED"),
    ] {
        let (listener, original_session) = relay_session(root).await;
        let (finished, mut done) = oneshot::channel();
        let relay = tokio::spawn(async move {
            let (mut checked, mut opened) = (false, false);
            loop {
                let stream = tokio::select! {
                    _ = &mut done => return (checked,opened),
                    accepted = listener.accept() => accepted.unwrap().0,
                };
                let (mut stream, first, request) = relay_request(stream, address).await;
                if first.starts_with("GET /api/v1/sources ") {
                    let (status, mut inventory) = exchange(address, &request).await;
                    assert_eq!(status, 200);
                    inventory["lineage"]["authority_epoch"] = json!(EMPTY_SOURCE);
                    checked = true;
                    relay_reply(stream, status, &inventory.to_string()).await;
                } else {
                    opened |= first.starts_with("POST /api/v1/views/")
                        && first.contains("/snapshot-handles ");
                    let mut target = TcpStream::connect(address).await.unwrap();
                    target.write_all(request.as_bytes()).await.unwrap();
                    tokio::io::copy(&mut target, &mut stream).await.unwrap();
                }
            }
        });
        let output = run_cli(root, args).await;
        let _ = finished.send(());
        let (checked, opened) = relay.await.unwrap();
        fs::write(root.join("runtime/session.json"), original_session).unwrap();
        refused(output, code);
        assert!(checked);
        assert!(!opened);
        assert!(!root.join("runtime/exports").exists());
        assert!(!root.join("bad-source-proof.json").exists());
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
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
    create_empty_source(address, &auth).await;
    submit_receipt(run_client(root, "register-client", false).await);
    fs::write(
        root.join("batch.json"),
        json!({"mutations":[insert("41")]}).to_string(),
    )
    .unwrap();
    let first = submit_receipt(run_submit(root, true).await);
    let proof = submit_receipt(prepare(root, "proof.json").await);
    empty_source_proof(root, &proof, "source-proof.json").await;
    assert_eq!(proof["receipt"], first["receipt"]);
    refused(
        export(root, "proof.json", "report.ndjson", &[]).await,
        "PLAINTEXT_EXPORT_CONFIRMATION",
    );
    refused(
        export(
            root,
            "proof.json",
            "trusted.ndjson",
            &["--include-lineage", "yes"],
        )
        .await,
        "PLAINTEXT_EXPORT_CONFIRMATION",
    );
    assert!(!root.join("runtime/exports").exists());
    refused(
        export(
            root,
            "proof.json",
            "both.ndjson",
            &["--after", "source-proof.json"],
        )
        .await,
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
    let combined = submit_receipt(
        export(
            root,
            "proof.json",
            "both.ndjson",
            &["--after", "source-proof.json", "--confirm-plaintext", "yes"],
        )
        .await,
    );
    assert_eq!(combined["published_commit"], other["receipt"]["commit"]);
    assert_eq!(combined["total_rows"], "2");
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
    let trusted = submit_receipt(
        export(
            root,
            "proof.json",
            "trusted.ndjson",
            &["--confirm-plaintext", "yes", "--include-lineage", "yes"],
        )
        .await,
    );
    assert_eq!(trusted["format"], "rowvane-results-v2");
    assert_eq!(trusted["write_lineage"], proof["lineage"]);
    assert_eq!(trusted["published_commit"], manifest["published_commit"]);
    assert_eq!(
        fs::metadata(root.join("runtime/exports/trusted.ndjson"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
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
