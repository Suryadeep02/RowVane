use super::*;
use serde_json::json;
use std::time::Duration;

fn write_json(root: &Roots, path: &str, value: &Value) {
    fs::write(root.0.join(path), value.to_string()).unwrap();
}

async fn wait_sources(root: &std::path::Path, file: &str, seconds: &str) -> std::process::Output {
    run_cli(
        root,
        &[
            "wait-source",
            "--runtime-dir",
            "runtime",
            "--requirements",
            file,
            "--timeout",
            seconds,
        ],
    )
    .await
}

fn assert_refused(output: std::process::Output, code: &str) {
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && output.stdout.is_empty() && error.contains(code),
        "{error}",
    );
}

async fn relay_inventory(root: &Roots) -> (tokio::net::TcpListener, String) {
    let path = root.0.join("runtime/session.json");
    let original = fs::read_to_string(&path).unwrap();
    let mut session: Value = serde_json::from_str(&original).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    session["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(path, session.to_string()).unwrap();
    (listener, original)
}

async fn expect_inventory_get(
    listener: &tokio::net::TcpListener,
    address: SocketAddr,
    auth: &str,
) -> TcpStream {
    let (socket, _) = listener.accept().await.unwrap();
    let (socket, method, request) = relay_request(socket, address).await;
    assert_eq!(method, "GET /api/v1/sources HTTP/1.1\r\n");
    assert!(
        request
            .to_ascii_lowercase()
            .contains(&auth.to_ascii_lowercase())
    );
    socket
}

#[tokio::test]
async fn source_handoff_waits_for_two_partitions_across_restart_then_exports_joined_rows() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("8fa86852-466e-4105-a725-{n:012x}");
    let (orders, labels, order_source, label_source, view) = (id(1), id(2), id(3), id(4), id(5));
    for (table, source, name, first, data, kind) in [
        (&orders, &order_source, "orders", 11, "amount", "int64"),
        (&labels, &label_source, "labels", 21, "label", "text"),
    ] {
        catalog_fixture_post(address, &auth, "catalog/tables", json!({
            "table_id":table,"definition":{"name":name,"primary_key_column_id":id(first),"columns":[
                {"column_id":id(first),"name":"id","type":"int64","nullable":false},
                {"column_id":id(first+1),"name":data,"type":kind,"nullable":false},
            ]},
        })).await;
        catalog_fixture_post(address, &auth, "sources", json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        })).await;
    }
    let registered = catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"Feed report",
            "sql":"SELECT o.amount, l.label FROM orders o INNER JOIN labels l ON o.id = l.id",
        }),
    )
    .await;
    let requirements = json!({
        "format_version":"1","instance_id":registered["instance_id"],"lineage":{"kind":"original"},"positions":[
            {"source_id":order_source,"epoch":"1","partition":0,"min_offset":"1"},
            {"source_id":label_source,"epoch":"1","partition":0,"min_offset":"1"},
        ],
    });
    write_json(&roots, "feeds.json", &requirements);
    let working = roots.0.clone();
    let mut waiter = tokio::spawn(async move { wait_sources(&working, "feeds.json", "12").await });
    assert!(
        timeout(Duration::from_millis(350), &mut waiter)
            .await
            .is_err(),
        "the wait finished before either partition met its offset",
    );
    let big = "9007199254740993";
    let initial = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":order_source,"epoch":"1","partition":0,"offset":"1","events":[
                {"revision":"1","change":{"op":"upsert","row":[
                    {"type":"int64","value":"1"},{"type":"int64","value":big},
                ]}},
            ],
        }),
    )
    .await;
    assert!(
        timeout(Duration::from_millis(350), &mut waiter)
            .await
            .is_err(),
        "the wait finished while the label partition was still below target",
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let completed = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":label_source,"epoch":"1","partition":0,"offset":"1","events":[
                {"revision":"1","change":{"op":"upsert","row":[
                    {"type":"int64","value":"1"},{"type":"text","value":"confirmed region"},
                ]}},
            ],
        }),
    )
    .await;
    assert_ne!(initial["run_id"], completed["run_id"]);
    let output = timeout(Duration::from_secs(6), waiter)
        .await
        .unwrap()
        .unwrap();
    let proof = submit_receipt(output);
    assert_eq!(proof["format_version"], "1");
    assert_eq!(proof["lineage"], json!({"kind":"original"}));
    assert_eq!(proof["instance_id"], registered["instance_id"]);
    assert_eq!(proof["run_id"], completed["run_id"]);
    assert_eq!(proof["published_commit"], completed["published_commit"]);
    assert_eq!(
        proof["positions"],
        json!([
            {"source_id":order_source,"table_id":orders,"epoch":"1","partition":0,"min_offset":"1","high_water":"1"},
            {"source_id":label_source,"table_id":labels,"epoch":"1","partition":0,"min_offset":"1","high_water":"1"},
        ])
    );
    assert!(!roots.0.join("runtime/exports").exists());
    write_json(&roots, "proof.json", &proof);
    let later = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":label_source,"epoch":"1","partition":0,"offset":"2","events":[
                {"revision":"2","change":{"op":"upsert","row":[
                    {"type":"int64","value":"1"},{"type":"text","value":"corrected region"},
                ]}},
            ],
        }),
    )
    .await;
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (_, _, stop, task) = start_client_server(&roots).await;
    let export = run_cli(
        &roots.0,
        &[
            "export-live-results",
            "--runtime-dir",
            "runtime",
            "--view-name",
            "Feed report",
            "--name",
            "confirmed.ndjson",
            "--after",
            "proof.json",
        ],
    )
    .await;
    let manifest = submit_receipt(export);
    assert_eq!(manifest["instance_id"], proof["instance_id"]);
    assert_ne!(manifest["run_id"], proof["run_id"]);
    assert_eq!(manifest["published_commit"], later["published_commit"]);
    let export_path = roots.0.join("runtime/exports/confirmed.ndjson");
    let saved = fs::read_to_string(&export_path).unwrap();
    let lines: Vec<_> = saved
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(
        lines[1],
        json!({"kind":"row","values":[
                {"type":"int64","value":big},{"type":"text","value":"corrected region"},
    ],"multiplicity":"1"})
    );
    assert_eq!(
        submit_receipt(
            run_cli(
                &roots.0,
                &[
                    "verify-results",
                    "--input",
                    "runtime/exports/confirmed.ndjson"
                ]
            )
            .await
        ),
        manifest,
    );
    use std::os::unix::fs::PermissionsExt;
    for path in [
        export_path,
        roots
            .0
            .join("runtime/exports/confirmed.ndjson.manifest.json"),
    ] {
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_handoff_refuses_bad_requirements_and_a_partition_that_ended_before_target() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |number| format!("ceb99482-71a7-4a01-9c01-{number:012x}");
    let (table, source, key) = (id(1), id(2), id(3));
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
    let registered = catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        }),
    )
    .await;
    let source_target = |epoch, partition, min| {
        json!({
            "source_id":source,"epoch":epoch,"partition":partition,"min_offset":min,
        })
    };
    let input = |targets| {
        json!({
            "format_version":"1","instance_id":registered["instance_id"],"lineage":{"kind":"original"},"positions":targets,
        })
    };
    let valid = source_target(json!("1"), 0, json!("1"));
    let mut wrong_instance = input(json!([valid]));
    wrong_instance["instance_id"] = json!(id(99));
    let mut unknown = valid.clone();
    unknown["source_id"] = json!(id(88));
    let mut missing_history = input(json!([valid]));
    missing_history.as_object_mut().unwrap().remove("lineage");
    for (requirements, code) in [
        (input(json!([])), "SOURCE_WAIT_INPUT"),
        (missing_history, "SOURCE_WAIT_INPUT"),
        (input(json!([valid, valid])), "SOURCE_WAIT_INPUT"),
        (
            input(json!([source_target(json!("01"), 0, json!("1"))])),
            "SOURCE_WAIT_INPUT",
        ),
        (
            input(json!([source_target(json!("1"), 0, json!(1))])),
            "SOURCE_WAIT_INPUT",
        ),
        (
            input(json!([source_target(json!("1"), 32, json!("1"))])),
            "SOURCE_WAIT_INPUT",
        ),
        (
            input(json!([source_target(json!("2"), 0, json!("1"))])),
            "SOURCE_WAIT_EPOCH_CHANGED",
        ),
        (
            input(json!([source_target(json!("1"), 1, json!("1"))])),
            "SOURCE_PARTITION",
        ),
        (input(json!([unknown])), "UNKNOWN_SOURCE"),
        (wrong_instance, "WORKSPACE_CHANGED"),
    ] {
        write_json(&roots, "required.json", &requirements);
        assert_refused(wait_sources(&roots.0, "required.json", "3").await, code);
    }
    let ended = catalog_fixture_post(
        address,
        &auth,
        "source-controls",
        json!({
            "source_id":source,"epoch":"1","partition":0,"sequence":"1","expected_offset":"0",
            "action":{"op":"end_partition"},
        }),
    )
    .await;
    write_json(&roots, "required.json", &input(json!([valid])));
    assert_refused(
        wait_sources(&roots.0, "required.json", "3").await,
        "SOURCE_WAIT_ENDED",
    );
    write_json(
        &roots,
        "required.json",
        &input(json!([source_target(json!("1"), 0, json!("0"))])),
    );
    let reached = submit_receipt(wait_sources(&roots.0, "required.json", "3").await);
    assert_eq!(reached["published_commit"], ended["published_commit"]);
    assert_eq!(reached["positions"][0]["high_water"], "0");
    assert!(!roots.0.join("runtime/exports").exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_handoff_rejects_wrong_or_old_proofs_before_creating_export_artifacts() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |number| format!("5c80899d-25b1-4c8a-b686-{number:012x}");
    let (table, source, key, view) = (id(1), id(2), id(3), id(4));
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
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        }),
    )
    .await;
    let registered = catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"Items","sql":"SELECT id FROM items",
        }),
    )
    .await;
    let loaded = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"1","events":[
                {"revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":"1"}]}},
            ],
        }),
    )
    .await;
    let receipt = |instance: Value, commit: Value, position: Value| {
        json!({
            "format_version":"1","instance_id":instance,"run_id":registered["run_id"],"lineage":{"kind":"original"},
            "published_commit":commit,"positions":[position],
        })
    };
    let position = |table, epoch, min, offset| {
        json!({
            "source_id":source,"table_id":table,"epoch":epoch,"partition":0,"min_offset":min,"high_water":offset,
        })
    };
    let same_instance = registered["instance_id"].clone();
    let current = loaded["published_commit"].clone();
    for (proof, code) in [
        (
            receipt(
                json!(id(99)),
                current.clone(),
                position(&table, "1", "0", "0"),
            ),
            "SOURCE_HANDOFF_MISMATCH",
        ),
        (
            receipt(
                same_instance.clone(),
                json!("5"),
                position(&table, "1", "0", "0"),
            ),
            "SOURCE_HANDOFF_MISMATCH",
        ),
        (
            receipt(
                same_instance.clone(),
                current.clone(),
                position(&id(9), "1", "0", "0"),
            ),
            "SOURCE_HANDOFF_MISMATCH",
        ),
        (
            receipt(
                same_instance.clone(),
                current.clone(),
                position(&table, "2", "0", "0"),
            ),
            "SOURCE_HANDOFF_MISMATCH",
        ),
        (
            receipt(
                same_instance.clone(),
                current.clone(),
                position(&table, "1", "0", "2"),
            ),
            "SOURCE_HANDOFF_MISMATCH",
        ),
        (
            receipt(
                same_instance.clone(),
                current.clone(),
                position(&table, "1", "0", "0"),
            ),
            "SOURCE_HANDOFF_MISMATCH",
        ),
        (
            receipt(
                same_instance.clone(),
                current.clone(),
                position(&table, "1", "1", "0"),
            ),
            "SOURCE_HANDOFF_INPUT",
        ),
    ] {
        write_json(&roots, "proof.json", &proof);
        assert_refused(
            run_cli(
                &roots.0,
                &[
                    "export-live-results",
                    "--runtime-dir",
                    "runtime",
                    "--view",
                    &view,
                    "--name",
                    "refused.ndjson",
                    "--after",
                    "proof.json",
                ],
            )
            .await,
            code,
        );
        assert!(!roots.0.join("runtime/exports").exists(), "{code}");
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_handoff_cancels_a_held_authenticated_get_at_the_overall_deadline() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let status = exchange(
        address,
        &format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await
    .1;
    write_json(
        &roots,
        "required.json",
        &json!({
            "format_version":"1","instance_id":status["instance_id"],"lineage":{"kind":"original"},"positions":[
                {"source_id":"439e7c15-2c1a-474c-9fa7-1c21f7f39820","epoch":"1","partition":0,"min_offset":"1"},
            ],
        }),
    );
    let (listener, original) = relay_inventory(&roots).await;
    let relay = tokio::spawn(async move {
        let mut socket = expect_inventory_get(&listener, address, &auth).await;
        let mut byte = [0; 1];
        assert_eq!(
            socket.read(&mut byte).await.unwrap(),
            0,
            "the waiter should close the held socket"
        );
    });
    let start = tokio::time::Instant::now();
    let result = timeout(
        Duration::from_secs(4),
        wait_sources(&roots.0, "required.json", "1"),
    )
    .await
    .unwrap();
    assert_refused(result, "SOURCE_WAIT_TIMEOUT");
    assert!(start.elapsed() >= Duration::from_millis(950));
    timeout(Duration::from_secs(2), relay)
        .await
        .unwrap()
        .unwrap();
    fs::write(roots.0.join("runtime/session.json"), original).unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_handoff_requires_one_coherent_inventory_and_preserves_exact_large_offsets() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let status = exchange(
        address,
        &format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await
    .1;
    let source = "6b6152d9-9ca1-4c37-b7b8-706d60327814";
    let table = "6b6152d9-9ca1-4c37-b7b8-706d60327815";
    let minimum = "9007199254740993";
    let below = "9007199254740992";
    write_json(
        &roots,
        "required.json",
        &json!({
            "format_version":"1","instance_id":status["instance_id"],"lineage":{"kind":"original"},"positions":[
                {"source_id":source,"epoch":"1","partition":0,"min_offset":minimum},
                {"source_id":source,"epoch":"1","partition":1,"min_offset":minimum},
            ],
        }),
    );
    let inventory = |commit, first, second| {
        json!({
            "instance_id":status["instance_id"],"run_id":status["run_id"],"published_commit":commit,
            "lineage":{"kind":"original"},
            "sources":[{"source_id":source,"table_id":table,"mode":"versioned","retention":"keep_rows",
                "epoch":"1","schema_version":"1","partitions":[
                    {"partition":0,"high_water":first,"partition_ended":false},
                    {"partition":1,"high_water":second,"partition_ended":false},
                ],
            }],
        })
    };
    let first_cut = "18014398509481990";
    let later_cut = "18014398509481991";
    for (replies, refusal) in [
        (
            vec![
                inventory(first_cut, minimum, below),
                inventory(later_cut, minimum, minimum),
            ],
            None,
        ),
        (
            vec![
                inventory(first_cut, minimum, below),
                inventory(later_cut, below, minimum),
            ],
            Some("SOURCE_WAIT_REGRESSED"),
        ),
        (
            vec![
                inventory(first_cut, minimum, below),
                inventory(first_cut, minimum, minimum),
            ],
            Some("SOURCE_WAIT_REGRESSED"),
        ),
        (
            vec![
                inventory(later_cut, minimum, below),
                inventory(first_cut, minimum, minimum),
            ],
            Some("WORKSPACE_CHANGED"),
        ),
        (
            vec![inventory("15", minimum, minimum)],
            Some("SOURCE_WAIT_PROTOCOL"),
        ),
    ] {
        let (listener, original) = relay_inventory(&roots).await;
        let auth = auth.clone();
        let responses = tokio::spawn(async move {
            for reply in replies {
                let socket = expect_inventory_get(&listener, address, &auth).await;
                relay_reply(socket, 200, &reply.to_string()).await;
            }
        });
        let output = timeout(
            Duration::from_secs(4),
            wait_sources(&roots.0, "required.json", "3"),
        )
        .await
        .unwrap();
        match refusal {
            Some(code) => assert_refused(output, code),
            None => {
                let proof = submit_receipt(output);
                assert_eq!(proof["published_commit"], later_cut);
                assert_eq!(proof["positions"][0]["high_water"], minimum);
                assert_eq!(proof["positions"][1]["high_water"], minimum);
            }
        }
        responses.await.unwrap();
        fs::write(roots.0.join("runtime/session.json"), original).unwrap();
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_handoff_refuses_a_proof_from_before_a_divergent_paired_restore() {
    let roots = Roots::new();
    fs::DirBuilder::new()
        .mode(0o700)
        .create(roots.0.join("gateway"))
        .unwrap();
    let serve = async |data: &str, gateway: &str| {
        let server = Server::bind_gateway(
            "127.0.0.1:0".parse().unwrap(),
            &roots.0.join(data),
            &roots.0.join("runtime"),
            &roots.0.join(gateway),
        )
        .await
        .unwrap();
        start_submit_server(server, &roots.0).await
    };
    let (address, auth, stop, task) = serve("data", "gateway").await;
    let id = |n| format!("b6f260af-5733-47bf-885f-{n:012x}");
    let (table, source, key, name, view) = (id(1), id(2), id(3), id(4), id(5));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"items","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":name,"name":"label","type":"text","nullable":false},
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
    let before = catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"Items","sql":"SELECT label FROM items",
        }),
    )
    .await;
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    submit_receipt(
        run_cli(
            &roots.0,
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
    let (address, auth, stop, task) = serve("data", "gateway").await;
    let batch = |payload| {
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"1","events":[
                {"revision":"1","change":{"op":"upsert","row":[
                    {"type":"int64","value":"1"},{"type":"text","value":payload},
                ]}},
            ],
        })
    };
    catalog_fixture_post(address, &auth, "source-batches", batch("original branch")).await;
    write_json(
        &roots,
        "required.json",
        &json!({
            "format_version":"1","instance_id":before["instance_id"],"lineage":{"kind":"original"},"positions":[
                {"source_id":source,"epoch":"1","partition":0,"min_offset":"1"},
            ],
        }),
    );
    let original = submit_receipt(wait_sources(&roots.0, "required.json", "3").await);
    write_json(&roots, "old-proof.json", &original);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    submit_receipt(
        run_cli(
            &roots.0,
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
    let report = submit_receipt(
        run_cli(
            &roots.0,
            &["inspect-workspace-recovery", "--workspace-dir", "restored"],
        )
        .await,
    );
    let (_, _, stop, task) = serve("restored/engine", "restored/gateway").await;
    let guarded =
        submit_receipt(run_cli(&roots.0, &["list-sources", "--runtime-dir", "runtime"]).await);
    assert_eq!(guarded["lineage"]["kind"], "guarded");
    let digest = guarded["lineage"]["backup_index_sha256"].as_str().unwrap();
    assert_eq!(digest.len(), 64);
    write_json(
        &roots,
        "guarded-requirements.json",
        &json!({
            "format_version":"1","instance_id":guarded["instance_id"],"lineage":guarded["lineage"],
            "positions":[{"source_id":source,"epoch":"1","partition":0,"min_offset":"0"}],
        }),
    );
    let guard_proof =
        submit_receipt(wait_sources(&roots.0, "guarded-requirements.json", "3").await);
    assert_eq!(guard_proof["published_commit"], before["published_commit"]);
    assert_eq!(guard_proof["lineage"], guarded["lineage"]);
    write_json(&roots, "guarded-proof.json", &guard_proof);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    write_json(
        &roots,
        "decisions.json",
        &json!({
            "operation_id":id(6),"report_sha256":report["report_sha256"],"decisions":[],
        }),
    );
    let decision = submit_receipt(
        run_cli(
            &roots.0,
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
    let release = submit_receipt(
        run_cli(
            &roots.0,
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
    let (address, auth, stop, task) = serve("restored/engine", "restored/gateway").await;
    let authority = release["authority_epoch"].as_str().unwrap();
    let auth = format!("{auth}X-RowVane-Write-Epoch: {authority}\r\n");
    let alternate =
        catalog_fixture_post(address, &auth, "source-batches", batch("restored branch")).await;
    assert_eq!(alternate["instance_id"], original["instance_id"]);
    assert_eq!(alternate["published_commit"], original["published_commit"]);
    let export = async |proof: &str| {
        run_cli(
            &roots.0,
            &[
                "export-live-results",
                "--runtime-dir",
                "runtime",
                "--view",
                &view,
                "--name",
                "checked.ndjson",
                "--after",
                proof,
            ],
        )
        .await
    };
    assert_refused(export("old-proof.json").await, "SOURCE_HANDOFF_MISMATCH");
    assert_refused(
        export("guarded-proof.json").await,
        "SOURCE_HANDOFF_MISMATCH",
    );
    assert!(!roots.0.join("runtime/exports").exists());
    assert_refused(
        wait_sources(&roots.0, "required.json", "3").await,
        "SOURCE_WAIT_LINEAGE_CHANGED",
    );
    let inventory =
        submit_receipt(run_cli(&roots.0, &["list-sources", "--runtime-dir", "runtime"]).await);
    assert_eq!(
        inventory["lineage"],
        json!({"kind":"released","authority_epoch":authority})
    );
    let mut rebound: Value =
        serde_json::from_slice(&fs::read(roots.0.join("required.json")).unwrap()).unwrap();
    rebound["lineage"] = inventory["lineage"].clone();
    write_json(&roots, "rebound.json", &rebound);
    let new = submit_receipt(wait_sources(&roots.0, "rebound.json", "3").await);
    write_json(&roots, "new-proof.json", &new);
    submit_receipt(export("new-proof.json").await);
    assert!(
        fs::read_to_string(roots.0.join("runtime/exports/checked.ndjson"))
            .unwrap()
            .contains("restored branch")
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
