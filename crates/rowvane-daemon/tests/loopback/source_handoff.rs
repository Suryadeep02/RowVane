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

async fn scheduled_export(
    root: &std::path::Path,
    view_name: &str,
    name: &str,
    requirements: &str,
    timeout: &str,
) -> std::process::Output {
    run_cli(
        root,
        &[
            "export-live-results",
            "--runtime-dir",
            "runtime",
            "--view-name",
            view_name,
            "--name",
            name,
            "--wait-for",
            requirements,
            "--timeout",
            timeout,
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

#[tokio::test]
async fn rolling_report_export_waits_for_logical_time_after_the_source_ends() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("620226a6-674e-4cef-91b8-{n:012x}");
    let (table, source, view, key, seen) = (id(1), id(2), id(3), id(4), id(5));
    let timestamp = |value: &str| json!({"type":"timestamp_utc","value":value});
    let registered = catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"delivery_times","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"id","type":"int64","nullable":false},
            {"column_id":seen,"name":"observed_at","type":"timestamp_utc","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        }),
    )
    .await;
    let clock = |sequence: &str, value: &str| {
        json!({
            "source_id":source,"epoch":"1","sequence":sequence,"time":timestamp(value),
        })
    };
    catalog_fixture_post(address, &auth, "source-clocks", clock("1", "100")).await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"Active deliveries",
            "sql":"SELECT id FROM delivery_times WHERE ROLLING_LAST(observed_at, 10, 5)",
        }),
    )
    .await;
    let events = [("1", "91"), ("2", "104")].map(|(id, time)| json!({
        "revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":id},timestamp(time)]},
    }));
    catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"1","events":events,
        }),
    )
    .await;
    for (sequence, action) in [
        (
            "1",
            json!({"op":"advance_watermark","watermark":timestamp("150")}),
        ),
        ("2", json!({"op":"end_partition"})),
    ] {
        catalog_fixture_post(address, &auth, "source-controls", json!({
            "source_id":source,"epoch":"1","partition":0,"sequence":sequence,"expected_offset":"1","action":action,
        })).await;
    }
    write_json(
        &roots,
        "rolling-wait.json",
        &json!({
            "format_version":"3","instance_id":registered["instance_id"],"lineage":{"kind":"original"},
            "positions":[{"source_id":source,"epoch":"1","partition":0,"min_offset":"1"}],
            "watermarks":[{"source_id":source,"epoch":"1","min_watermark":timestamp("104")}],
            "rolling_clocks":[{"source_id":source,"epoch":"1","min_rolling_time":timestamp("104")}],
        }),
    );
    let below = submit_receipt(
        run_cli(
            root,
            &[
                "check-source-progress",
                "--runtime-dir",
                "runtime",
                "--requirements",
                "rolling-wait.json",
            ],
        )
        .await,
    );
    assert_eq!(below["status"], "waiting");
    assert_eq!(below["positions"][0]["partition_ended"], true);
    assert_eq!(below["watermarks"][0]["state"], "reached");
    assert_eq!(below["watermarks"][0]["source_complete"], true);
    assert_eq!(
        below["rolling_clocks"][0]["observed_clock"],
        json!({"time":timestamp("100"),"sequence":"1"})
    );
    assert_eq!(below["rolling_clocks"][0]["state"], "waiting");
    let inventory = submit_receipt(
        run_cli(
            root,
            &[
                "list-sources",
                "--runtime-dir",
                "runtime",
                "--rolling-clocks",
                "yes",
            ],
        )
        .await,
    );
    assert_eq!(inventory["published_commit"], below["published_commit"]);
    assert_eq!(
        inventory["rolling_clocks"],
        json!([{
            "source_id":source,"rolling_clock":{"time":timestamp("100"),"sequence":"1"},
        }])
    );
    assert_eq!(
        inventory["clocks"][0]["clock"]["watermark"],
        timestamp("150")
    );
    let (relay, original_session) = relay_inventory(&roots).await;
    let swapped = id(90);
    let response_relay = tokio::spawn(async move {
        for index in 0..3 {
            let (stream, _) = relay.accept().await.unwrap();
            let (stream, request, forwarded) = relay_request(stream, address).await;
            let (status, raw) = exchange_text(address, &forwarded).await;
            assert_eq!(status, 200, "{raw}");
            let mut value: Value = serde_json::from_str(&raw).unwrap();
            if index == 2 {
                assert!(request.starts_with("GET /api/v1/sources/"));
                value["source_id"] = json!(swapped);
            }
            relay_reply(stream, status, &value.to_string()).await;
        }
    });
    let rejected = run_cli(
        root,
        &[
            "prepare-source-clock",
            "--runtime-dir",
            "runtime",
            "--source",
            &source,
            "--time",
            "104",
        ],
    )
    .await;
    response_relay.await.unwrap();
    fs::write(root.join("runtime/session.json"), original_session).unwrap();
    assert_refused(rejected, "WORKSPACE_CHANGED");

    assert_refused(
        scheduled_export(
            root,
            "Active deliveries",
            "timeout.ndjson",
            "rolling-wait.json",
            "1",
        )
        .await,
        "SOURCE_WAIT_TIMEOUT",
    );
    assert!(!root.join("runtime/exports/timeout.ndjson").exists());

    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    submit_receipt(
        run_cli(
            root,
            &["backup", "--data-dir", "data", "--package", "old-clock"],
        )
        .await,
    );
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let working = root.clone();
    let mut export = tokio::spawn(async move {
        scheduled_export(
            &working,
            "Active deliveries",
            "rolling.ndjson",
            "rolling-wait.json",
            "5",
        )
        .await
    });
    assert!(
        timeout(Duration::from_millis(250), &mut export)
            .await
            .is_err()
    );
    let committed = catalog_fixture_post(address, &auth, "source-clocks", clock("2", "104")).await;
    let result = submit_receipt(
        timeout(Duration::from_secs(6), export)
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(result["published_commit"], committed["commit_id"]);
    assert_eq!(result["generation"], "1");
    assert_eq!(result["total_rows"], "1");
    let file = fs::read_to_string(root.join("runtime/exports/rolling.ndjson")).unwrap();
    let rows: Vec<Value> = file
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|item| item["kind"] == "row")
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["values"], json!([{"type":"int64","value":"2"}]));
    let proof = submit_receipt(wait_sources(root, "rolling-wait.json", "3").await);
    assert_eq!(proof["format_version"], "3");
    assert_eq!(
        proof["rolling_clocks"][0]["observed_clock"],
        json!({"time":timestamp("104"),"sequence":"2"})
    );
    let mut forged = proof.clone();
    forged["rolling_clocks"][0]["observed_clock"]["time"] = timestamp("105");
    write_json(&roots, "forged-clock-proof.json", &forged);
    let view_id = view.as_str();
    let checked_export = |name, file| async move {
        run_cli(
            root,
            &[
                "export-live-results",
                "--runtime-dir",
                "runtime",
                "--view",
                view_id,
                "--name",
                name,
                "--after",
                file,
            ],
        )
        .await
    };
    assert_refused(
        checked_export("forged.ndjson", "forged-clock-proof.json").await,
        "SOURCE_HANDOFF_MISMATCH",
    );
    write_json(&roots, "rolling-proof.json", &proof);
    submit_receipt(checked_export("confirmed.ndjson", "rolling-proof.json").await);
    let advanced = catalog_fixture_post(address, &auth, "source-clocks", clock("3", "104")).await;
    let later = submit_receipt(checked_export("later.ndjson", "rolling-proof.json").await);
    assert_eq!(later["published_commit"], advanced["published_commit"]);
    assert_eq!(later["total_rows"], "1");
    let mut different_history = proof.clone();
    different_history["lineage"] = json!({"kind":"released","authority_epoch":id(91)});
    write_json(&roots, "different-history.json", &different_history);
    assert_refused(
        checked_export("different-history.ndjson", "different-history.json").await,
        "SOURCE_HANDOFF_MISMATCH",
    );
    assert!(
        !root
            .join("runtime/exports/different-history.ndjson")
            .exists()
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    submit_receipt(
        run_cli(
            root,
            &["backup", "--data-dir", "data", "--package", "new-clock"],
        )
        .await,
    );
    for (package, expected) in [("old-clock", "waiting"), ("new-clock", "ready")] {
        let verified = submit_receipt(
            run_cli(
                root,
                &[
                    "inspect-backup",
                    "--package",
                    package,
                    "--requirements",
                    "rolling-wait.json",
                ],
            )
            .await,
        );
        assert_eq!(verified["source_progress"]["status"], expected);
    }
    let (_, _, stop, task) = start_client_server(&roots).await;
    let restarted = submit_receipt(checked_export("restarted.ndjson", "rolling-proof.json").await);
    assert_eq!(restarted["published_commit"], advanced["published_commit"]);
    assert_ne!(restarted["run_id"], proof["run_id"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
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
    let working = roots.0.clone();
    let mut scheduled = tokio::spawn(async move {
        scheduled_export(
            &working,
            "Feed report",
            "scheduled.ndjson",
            "feeds.json",
            "12",
        )
        .await
    });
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
    assert!(
        timeout(Duration::from_millis(250), &mut scheduled)
            .await
            .is_err(),
        "the scheduled export finished before both inputs reached the required offsets",
    );
    assert!(!roots.0.join("runtime/exports").exists());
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
    let scheduled_manifest = submit_receipt(
        timeout(Duration::from_secs(6), scheduled)
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        scheduled_manifest["published_commit"],
        completed["published_commit"]
    );
    assert_eq!(scheduled_manifest["run_id"], completed["run_id"]);
    let scheduled_path = roots.0.join("runtime/exports/scheduled.ndjson");
    let scheduled_rows = fs::read_to_string(&scheduled_path).unwrap();
    let scheduled_row: Value =
        serde_json::from_str(scheduled_rows.lines().nth(1).unwrap()).unwrap();
    assert_eq!(
        scheduled_row["values"],
        json!([
            {"type":"int64","value":big},{"type":"text","value":"confirmed region"},
        ])
    );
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
    fs::write(
        roots.0.join("revised-report.sql"),
        "SELECT o.amount, l.label FROM orders o INNER JOIN labels l ON o.id = l.id WHERE o.amount > 0\n",
    ).unwrap();
    let replacement = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-view",
                "--runtime-dir",
                "runtime",
                "--view",
                view.as_str(),
                "--input",
                "revised-report.sql",
            ],
        )
        .await,
    );
    write_json(&roots, "replacement.json", &replacement);
    submit_receipt(
        run_cli(
            &roots.0,
            &[
                "replace-view",
                "--runtime-dir",
                "runtime",
                "--request",
                "replacement.json",
            ],
        )
        .await,
    );
    let revised = submit_receipt(
        scheduled_export(&roots.0, "Feed report", "revised.ndjson", "feeds.json", "3").await,
    );
    assert_ne!(revised["generation"], scheduled_manifest["generation"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let scheduled_commit = scheduled_manifest["published_commit"].as_str().unwrap();
    let generation = scheduled_manifest["generation"].as_str().unwrap();
    let instance = scheduled_manifest["instance_id"].as_str().unwrap();
    let acceptance = [
        "verify-results",
        "--input",
        "runtime/exports/scheduled.ndjson",
        "--expect-instance",
        instance,
        "--expect-view",
        view.as_str(),
        "--expect-generation",
        generation,
        "--min-commit",
        scheduled_commit,
        "--sha256",
        scheduled_manifest["sha256"].as_str().unwrap(),
        "--output",
        "verified-report.json",
    ];
    let accepted = run_cli(&roots.0, &acceptance).await;
    let receipt_bytes = accepted.stdout.clone();
    assert_eq!(submit_receipt(accepted), scheduled_manifest);
    let receipt = roots.0.join("verified-report.json");
    assert_eq!(fs::read(&receipt).unwrap(), receipt_bytes);
    assert_eq!(
        fs::metadata(&receipt).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_refused(
        run_cli(&roots.0, &acceptance).await,
        "EXPORT_VERIFICATION_DESTINATION",
    );
    assert_eq!(fs::read(&receipt).unwrap(), receipt_bytes);

    let wrong_id = id(700);
    for (option, expectation) in [
        ("--expect-instance", wrong_id.as_str()),
        ("--expect-view", wrong_id.as_str()),
        (
            "--expect-generation",
            revised["generation"].as_str().unwrap(),
        ),
        (
            "--min-commit",
            revised["published_commit"].as_str().unwrap(),
        ),
    ] {
        assert_refused(
            run_cli(
                &roots.0,
                &[
                    "verify-results",
                    "--input",
                    "runtime/exports/scheduled.ndjson",
                    option,
                    expectation,
                    "--output",
                    "refused-report.json",
                ],
            )
            .await,
            "EXPORT_CUT_MISMATCH",
        );
        assert!(!roots.0.join("refused-report.json").exists());
    }
    assert_refused(
        run_cli(
            &roots.0,
            &[
                "verify-results",
                "--input",
                "runtime/exports/revised.ndjson",
                "--expect-generation",
                generation,
                "--output",
                "refused-report.json",
            ],
        )
        .await,
        "EXPORT_CUT_MISMATCH",
    );
    let partial = roots.0.join("partial.ndjson");
    fs::write(&partial, scheduled_rows.lines().next().unwrap()).unwrap();
    fs::copy(
        roots
            .0
            .join("runtime/exports/scheduled.ndjson.manifest.json"),
        roots.0.join("partial.ndjson.manifest.json"),
    )
    .unwrap();
    assert_refused(
        run_cli(
            &roots.0,
            &[
                "verify-results",
                "--input",
                "partial.ndjson",
                "--expect-view",
                view.as_str(),
                "--output",
                "refused-report.json",
            ],
        )
        .await,
        "EXPORT_INCOMPLETE",
    );
    assert!(!roots.0.join("refused-report.json").exists());
    let plain = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "verify-results",
                "--input",
                "runtime/exports/scheduled.ndjson",
            ],
        )
        .await,
    );
    assert_eq!(plain, scheduled_manifest);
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
    assert_refused(
        scheduled_export(&roots.0, "Items", "bad.ndjson", "required.json", "3").await,
        "WORKSPACE_CHANGED",
    );
    write_json(&roots, "required.json", &input(json!([valid])));
    assert_refused(
        scheduled_export(&roots.0, "Items", "../bad.ndjson", "required.json", "1").await,
        "EXPORT_DESTINATION",
    );
    assert_refused(
        scheduled_export(&roots.0, "Items", "late.ndjson", "required.json", "1").await,
        "SOURCE_WAIT_TIMEOUT",
    );
    assert_refused(
        run_cli(
            &roots.0,
            &[
                "wait-source",
                "--runtime-dir",
                "runtime",
                "--requirements",
                "required.json",
                "--timeout",
                "1",
                "--output",
                "missing-proof.json",
            ],
        )
        .await,
        "SOURCE_WAIT_TIMEOUT",
    );
    assert!(!roots.0.join("missing-proof.json").exists());
    for options in [
        vec!["--wait-for", "required.json"],
        vec!["--timeout", "1"],
        vec![
            "--after",
            "missing-proof.json",
            "--wait-for",
            "required.json",
            "--timeout",
            "1",
        ],
    ] {
        let mut command = vec![
            "export-live-results",
            "--runtime-dir",
            "runtime",
            "--view-name",
            "Items",
            "--name",
            "bad.ndjson",
        ];
        command.extend(options);
        assert_refused(
            run_cli(&roots.0, &command).await,
            "use --after PROOF or --wait-for",
        );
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
    assert_refused(
        scheduled_export(&roots.0, "Items", "blocked.ndjson", "required.json", "3").await,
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
async fn scheduled_export_requires_plaintext_consent_and_keeps_a_completed_pair_on_retry() {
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
    let id = |n| format!("028280a1-5956-44ac-91ea-{n:012x}");
    let (table, source, view, key) = (id(1), id(2), id(3), id(4));
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"private_items","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"label","type":"text","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"Private items","sql":"SELECT label FROM private_items",
        }),
    )
    .await;
    let loaded = catalog_fixture_post(address, &auth, "source-batches", json!({
        "source_id":source,"epoch":"1","partition":0,"offset":"1","events":[
            {"revision":"1","change":{"op":"upsert","row":[{"type":"text","value":"private fixture row"}]}},
        ],
    })).await;
    let requirements = |offset| {
        json!({
            "format_version":"1","instance_id":loaded["instance_id"],"lineage":{"kind":"original"},
            "positions":[{"source_id":source,"epoch":"1","partition":0,"min_offset":offset}],
        })
    };
    write_json(&roots, "required.json", &requirements("2"));
    assert_refused(
        scheduled_export(
            &roots.0,
            "Private items",
            "report.ndjson",
            "required.json",
            "1",
        )
        .await,
        "PLAINTEXT_EXPORT_CONFIRMATION",
    );
    assert!(!roots.0.join("runtime/exports").exists());
    write_json(&roots, "required.json", &requirements("1"));
    let export = [
        "export-live-results",
        "--runtime-dir",
        "runtime",
        "--view",
        view.as_str(),
        "--name",
        "report.ndjson",
        "--wait-for",
        "required.json",
        "--timeout",
        "3",
        "--confirm-plaintext",
        "yes",
    ];
    let completed = submit_receipt(run_cli(&roots.0, &export).await);
    assert_eq!(completed["published_commit"], loaded["published_commit"]);
    let directory = roots.0.join("runtime/exports");
    let output = directory.join("report.ndjson");
    let receipt = directory.join("report.ndjson.manifest.json");
    let rows = fs::read_to_string(&output).unwrap();
    let receipt_bytes = fs::read(&receipt).unwrap();
    let row: Value = serde_json::from_str(rows.lines().nth(1).unwrap()).unwrap();
    assert_eq!(
        row["values"],
        json!([{"type":"text","value":"private fixture row"}])
    );
    write_json(&roots, "required.json", &requirements("2"));
    let retry = run_cli(&roots.0, &export).await;
    assert_refused(retry, "EXPORT_DESTINATION");
    assert_eq!(fs::read_to_string(output).unwrap(), rows);
    assert_eq!(fs::read(receipt).unwrap(), receipt_bytes);
    assert_eq!(fs::read_dir(directory).unwrap().count(), 2);
    let existing = roots
        .0
        .join("runtime/exports/manifest-only.ndjson.manifest.json");
    fs::write(&existing, b"previous completion file").unwrap();
    let mut occupied = export;
    let name = occupied.iter().position(|flag| *flag == "--name").unwrap() + 1;
    occupied[name] = "manifest-only.ndjson";
    assert_refused(run_cli(&roots.0, &occupied).await, "EXPORT_DESTINATION");
    assert_eq!(fs::read(existing).unwrap(), b"previous completion file");
    assert!(
        !roots
            .0
            .join("runtime/exports/manifest-only.ndjson")
            .exists()
    );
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
    let ended_inventory = |commit, first, second| {
        let mut inventory = inventory(commit, first, second);
        inventory["sources"][0]["partitions"][0]["partition_ended"] = json!(true);
        inventory
    };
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
        (
            vec![
                ended_inventory(first_cut, minimum, below),
                inventory(first_cut, minimum, below),
            ],
            Some("SOURCE_WAIT_REGRESSED"),
        ),
        (
            vec![
                ended_inventory(first_cut, minimum, below),
                ended_inventory(later_cut, "9007199254740994", minimum),
            ],
            Some("SOURCE_WAIT_REGRESSED"),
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
    let list_reviews = || async {
        run_cli(
            &roots.0,
            &["list-workspace-reapplications", "--runtime-dir", "runtime"],
        )
        .await
    };
    let (_, _, stop, task) = serve("restored/engine", "restored/gateway").await;
    let guarded =
        submit_receipt(run_cli(&roots.0, &["list-sources", "--runtime-dir", "runtime"]).await);
    assert_eq!(guarded["lineage"]["kind"], "guarded");
    assert_refused(list_reviews().await, "WORKSPACE_REAPPLICATION_UNAVAILABLE");
    let digest = guarded["lineage"]["backup_index_sha256"].as_str().unwrap();
    assert_eq!(digest.len(), 64);
    assert_refused(
        scheduled_export(&roots.0, "Items", "old-cut.ndjson", "required.json", "3").await,
        "SOURCE_WAIT_LINEAGE_CHANGED",
    );
    assert!(!roots.0.join("runtime/exports").exists());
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
    let prepare = |destination: &'static str| {
        let root = &roots.0;
        async move {
            run_cli(
                root,
                &[
                    "prepare-workspace-decisions",
                    "--workspace-dir",
                    "restored",
                    "--output",
                    destination,
                ],
            )
            .await
        }
    };
    let draft = submit_receipt(prepare("decisions.json").await);
    assert_eq!(draft["report_sha256"], report["report_sha256"]);
    assert_eq!(draft["decisions"], json!([]));
    let draft_path = roots.0.join("decisions.json");
    let draft_bytes = std::fs::read(&draft_path).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&draft_bytes).unwrap(),
        draft
    );
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(&draft_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_refused(
        prepare("decisions.json").await,
        "RECONCILIATION_DRAFT_OUTPUT",
    );
    assert_eq!(std::fs::read(&draft_path).unwrap(), draft_bytes);
    std::os::unix::fs::symlink("restored", roots.0.join("restore-alias")).unwrap();
    for reserved in [
        "restore-alias/WORKSPACE_RECONCILIATION",
        "restored/WORKSPACE_RECONCILIATION.tmp",
        "restore-alias/gateway/delivery.sqlite3",
    ] {
        assert_refused(prepare(reserved).await, "RECONCILIATION_DRAFT_OUTPUT");
        assert!(!roots.0.join(reserved).exists());
    }
    let check = || async {
        run_cli(
            &roots.0,
            &[
                "check-workspace-decisions",
                "--workspace-dir",
                "restored",
                "--decisions",
                "decisions.json",
            ],
        )
        .await
    };
    let checked = submit_receipt(check().await);
    assert_eq!(checked["status"], "valid");
    assert_eq!(checked["operation_id"], draft["operation_id"]);
    assert_eq!(checked["report_sha256"], draft["report_sha256"]);
    assert_eq!(checked["decision_count"], 0);
    let receipt_path = roots.0.join("restored/WORKSPACE_RECONCILIATION");
    assert!(!receipt_path.exists());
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
    let recorded = std::fs::read(&receipt_path).unwrap();
    let checked = submit_receipt(check().await);
    assert_eq!(checked["status"], "already_recorded");
    assert_eq!(checked["receipt_sha256"], decision["receipt_sha256"]);
    assert_eq!(std::fs::read(&receipt_path).unwrap(), recorded);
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
    let reviews = submit_receipt(list_reviews().await);
    assert_eq!(reviews["authority_epoch"], authority);
    assert_eq!(reviews["instance_id"], guarded["instance_id"]);
    assert_eq!(reviews["published_commit"], guard_proof["published_commit"]);
    assert_eq!(reviews["reapplications"], json!([]));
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

#[tokio::test]
async fn source_handoff_waits_for_the_effective_watermark_and_checks_it_before_export() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("933f347d-1ebe-4a2a-84cd-{n:012x}");
    let (table, source, view) = (id(1), id(2), id(3));
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"deliveries","primary_key_column_id":id(4),"columns":[
            {"column_id":id(4),"name":"id","type":"int64","nullable":false},
            {"column_id":id(5),"name":"recorded_at","type":"timestamp_utc","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":2},
        }),
    )
    .await;
    let registered = catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"Delivery report","sql":"SELECT id, recorded_at FROM deliveries",
        }),
    )
    .await;
    let threshold = "9007199254740993";
    catalog_fixture_post(address, &auth, "catalog/views", json!({
        "view_id":id(6),"name":"Delivery windows",
        "sql":"SELECT TUMBLE_START(recorded_at, 10, 0, 0, 10000) AS bucket, COUNT(*) AS deliveries FROM deliveries GROUP BY TUMBLE_START(recorded_at, 10, 0, 0, 10000)",
    })).await;
    let timestamp = |value| json!({"type":"timestamp_utc","value":value});
    let requirements = json!({
        "format_version":"2","instance_id":registered["instance_id"],"lineage":{"kind":"original"},
        "positions":[
            {"source_id":source,"epoch":"1","partition":0,"min_offset":"1"},
            {"source_id":source,"epoch":"1","partition":1,"min_offset":"1"},
        ],
        "watermarks":[{"source_id":source,"epoch":"1","min_watermark":timestamp(threshold)}],
    });
    write_json(&roots, "watermarks.json", &requirements);
    for (partition, key) in [(0, "1"), (1, "2")] {
        catalog_fixture_post(
            address,
            &auth,
            "source-batches",
            json!({
                "source_id":source,"epoch":"1","partition":partition,"offset":"1","events":[
                    {"revision":"1","change":{"op":"upsert","row":[
                        {"type":"int64","value":key},timestamp("9007199254740000"),
                    ]}},
                ],
            }),
        )
        .await;
    }
    let control = |partition, sequence, action| {
        json!({
            "source_id":source,"epoch":"1","partition":partition,"sequence":sequence,
            "expected_offset":"1","action":action,
        })
    };
    let advance = |value| json!({"op":"advance_watermark","watermark":timestamp(value)});
    let first = catalog_fixture_post(
        address,
        &auth,
        "source-controls",
        control(0, "1", advance("9007199254740995")),
    )
    .await;
    let root = &roots.0;
    let check = |file| async move {
        run_cli(
            root,
            &[
                "check-source-progress",
                "--runtime-dir",
                "runtime",
                "--requirements",
                file,
            ],
        )
        .await
    };
    let waiting = submit_receipt(check("watermarks.json").await);
    assert_eq!(waiting["kind"], "rowvane-source-progress-v1");
    assert_eq!(waiting["status"], "waiting");
    assert_eq!(waiting["published_commit"], first["published_commit"]);
    assert_eq!(waiting["positions"][0]["state"], "reached");
    assert_eq!(waiting["positions"][1]["state"], "reached");
    assert_eq!(waiting["watermarks"][0]["state"], "waiting");
    assert!(waiting["watermarks"][0]["observed_watermark"].is_null());
    let (code, _) = exchange(
        address,
        &format!("GET /api/v1/source-progress HTTP/1.1\r\nHost: {address}\r\n\r\n",),
    )
    .await;
    assert_eq!(code, 401);
    let mut base =
        submit_receipt(run_cli(root, &["list-sources", "--runtime-dir", "runtime"]).await);
    let mut with_clocks = submit_receipt(
        run_cli(
            root,
            &[
                "list-sources",
                "--runtime-dir",
                "runtime",
                "--watermarks",
                "yes",
            ],
        )
        .await,
    );
    let clocks = with_clocks
        .as_object_mut()
        .unwrap()
        .remove("clocks")
        .unwrap();
    base.as_object_mut().unwrap().remove("request_id");
    with_clocks.as_object_mut().unwrap().remove("request_id");
    assert_eq!(with_clocks, base);
    assert_eq!(
        clocks,
        json!([{"source_id":source,"clock":{"watermark":null,"complete":false}}])
    );
    catalog_fixture_post(
        address,
        &auth,
        "source-controls",
        control(1, "1", advance("9007199254740992")),
    )
    .await;

    let working = roots.0.clone();
    let mut waiter =
        tokio::spawn(async move { wait_sources(&working, "watermarks.json", "12").await });
    assert!(
        timeout(Duration::from_millis(350), &mut waiter)
            .await
            .is_err(),
        "offsets and the faster partition must not substitute for the effective watermark"
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    assert!(
        timeout(Duration::from_millis(300), &mut waiter)
            .await
            .is_err()
    );
    let reached = catalog_fixture_post(
        address,
        &auth,
        "source-controls",
        control(1, "2", advance(threshold)),
    )
    .await;
    assert_ne!(reached["run_id"], first["run_id"]);
    let proof = submit_receipt(
        timeout(Duration::from_secs(6), waiter)
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(proof["format_version"], "2");
    assert_eq!(proof["run_id"], reached["run_id"]);
    assert_eq!(proof["published_commit"], reached["published_commit"]);
    assert_eq!(
        proof["watermarks"],
        json!([{
            "source_id":source,"table_id":table,"epoch":"1","min_watermark":timestamp(threshold),
            "observed_watermark":timestamp(threshold),"source_complete":false,
        }])
    );
    assert_eq!(proof["positions"][0]["high_water"], "1");
    assert_eq!(proof["positions"][1]["high_water"], "1");
    assert!(!roots.0.join("runtime/exports").exists());
    let save_proof = |file| async move {
        run_cli(
            root,
            &[
                "wait-source",
                "--runtime-dir",
                "runtime",
                "--requirements",
                "watermarks.json",
                "--timeout",
                "3",
                "--output",
                file,
            ],
        )
        .await
    };
    let saved = save_proof("clock-proof.json").await;
    let bytes = saved.stdout.clone();
    assert_eq!(submit_receipt(saved), proof);
    let proof_path = root.join("clock-proof.json");
    assert_eq!(fs::read(&proof_path).unwrap(), bytes);
    use std::os::unix::fs::{PermissionsExt, symlink};
    assert_eq!(
        fs::metadata(&proof_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_refused(
        save_proof("clock-proof.json").await,
        "SOURCE_PROOF_DESTINATION",
    );
    symlink("clock-proof.json", root.join("occupied-proof.json")).unwrap();
    assert_refused(
        save_proof("occupied-proof.json").await,
        "SOURCE_PROOF_DESTINATION",
    );
    assert_eq!(fs::read(&proof_path).unwrap(), bytes);
    let ready = submit_receipt(check("watermarks.json").await);
    assert_eq!(ready["status"], "ready");
    assert_eq!(
        ready["watermarks"][0]["observed_watermark"],
        timestamp(threshold)
    );
    assert_eq!(ready["watermarks"][0]["state"], "reached");
    let requirements_body = requirements.to_string();
    let request = |headers: &str, body: &str| {
        format!(
            "POST /api/v1/source-progress/check HTTP/1.1\r\nHost: {address}\r\n{headers}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )
    };
    let (code, _) = exchange(address, &request("", &requirements_body)).await;
    assert_eq!(code, 401);
    let (code, returned) = exchange(address, &request(&auth, &requirements_body)).await;
    assert_eq!(code, 200, "{returned}");
    assert_eq!(returned["report"], ready);
    assert_eq!(returned["published_commit"], ready["published_commit"]);
    let duplicate = requirements_body.replacen(
        "\"format_version\":\"2\"",
        "\"format_version\":\"1\",\"format_version\":\"2\"",
        1,
    );
    let (code, invalid) = exchange(address, &request(&auth, &duplicate)).await;
    assert_eq!(code, 400, "{invalid}");
    assert_eq!(invalid["error"]["code"], "SOURCE_WAIT_INPUT");
    let oversized = format!("{requirements_body}{}", " ".repeat(256 * 1024));
    let huge_request = request(&auth, &oversized);
    let (headers, _) = huge_request.split_once("\r\n\r\n").unwrap();
    let (code, _) = exchange(address, &format!("{headers}\r\n\r\n")).await;
    assert_eq!(code, 413);

    let correction = json!({
        "source_id":source,"epoch":"1","partition":0,"offset":"2","events":[
            {"revision":"2","change":{"op":"upsert","row":[
                {"type":"int64","value":"1"},timestamp("9007199254740001"),
            ]}},
        ],
    })
    .to_string();
    let (code, refusal) = exchange(address, &format!(
        "POST /api/v1/source-batches HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{correction}",
        correction.len(),
    )).await;
    assert_ne!(code, 200, "{refusal}");
    assert_eq!(refusal["error"]["code"], "WINDOW_FINAL");
    assert_eq!(submit_receipt(check("watermarks.json").await), ready);

    let root = &roots.0;
    let view_id = view.as_str();
    let export = |name| async move {
        run_cli(
            root,
            &[
                "export-live-results",
                "--runtime-dir",
                "runtime",
                "--view",
                view_id,
                "--name",
                name,
                "--after",
                "watermark-proof.json",
            ],
        )
        .await
    };
    let mut inflated = proof.clone();
    inflated["watermarks"][0]["observed_watermark"] = timestamp("9007199254740994");
    write_json(&roots, "watermark-proof.json", &inflated);
    assert_refused(export("inflated.ndjson").await, "SOURCE_HANDOFF_MISMATCH");
    assert!(!roots.0.join("runtime/exports").exists());
    let mut lineage_changed = proof.clone();
    lineage_changed["lineage"] = json!({"kind":"released","authority_epoch":id(20)});
    write_json(&roots, "watermark-proof.json", &lineage_changed);
    assert_refused(
        export("changed-lineage.ndjson").await,
        "SOURCE_HANDOFF_MISMATCH",
    );
    assert!(!roots.0.join("runtime/exports").exists());
    write_json(&roots, "watermark-proof.json", &ready);
    assert_refused(export("report.ndjson").await, "SOURCE_HANDOFF_INPUT");
    assert!(!roots.0.join("runtime/exports").exists());
    write_json(&roots, "watermark-proof.json", &proof);
    let delivered = submit_receipt(export("delivered.ndjson").await);
    assert_eq!(delivered["published_commit"], proof["published_commit"]);
    assert_eq!(delivered["total_rows"], "2");

    let end = || json!({"op":"end_partition"});
    catalog_fixture_post(address, &auth, "source-controls", control(0, "2", end())).await;
    catalog_fixture_post(address, &auth, "source-controls", control(1, "3", end())).await;
    let mut too_late = requirements;
    too_late["positions"] = json!([]);
    too_late["watermarks"][0]["min_watermark"] = timestamp("9007199254740996");
    let mut unmet = too_late.clone();
    unmet["positions"] = json!([
        {"source_id":source,"epoch":"1","partition":0,"min_offset":"2"},
        {"source_id":source,"epoch":"1","partition":1,"min_offset":"1"},
    ]);
    write_json(&roots, "unmet.json", &unmet);
    let blocked = submit_receipt(check("unmet.json").await);
    assert_eq!(blocked["status"], "blocked");
    assert_eq!(blocked["positions"][0]["state"], "ended_below_threshold");
    assert_eq!(blocked["positions"][1]["state"], "reached");
    assert_eq!(
        blocked["watermarks"][0]["observed_watermark"],
        timestamp("9007199254740995")
    );
    assert_eq!(blocked["watermarks"][0]["state"], "ended_below_threshold");
    let mut malformed = unmet;
    malformed["watermarks"][0]["min_watermark"] = json!({"type":"timestamp_utc","value":null});
    write_json(&roots, "bad-clock.json", &malformed);
    assert_refused(check("bad-clock.json").await, "SOURCE_WAIT_INPUT");
    write_json(&roots, "unreachable.json", &too_late);
    assert_refused(
        wait_sources(&roots.0, "unreachable.json", "2").await,
        "SOURCE_WAIT_ENDED",
    );
    let still_valid = submit_receipt(export("after-end.ndjson").await);
    assert_eq!(still_valid["total_rows"], "2");
    assert!(
        still_valid["published_commit"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > delivered["published_commit"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
#[tokio::test]
async fn scheduled_export_refuses_a_replaced_generation_while_its_sources_catch_up() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("e1857735-93ca-4dba-a742-{n:012x}");
    let (table, source, view, key) = (id(1), id(2), id(3), id(4));
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"inventory","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"sku","type":"int64","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        }),
    )
    .await;
    let first = catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"Inventory report","sql":"SELECT sku FROM inventory",
        }),
    )
    .await;
    let before =
        submit_receipt(run_cli(&roots.0, &["list-views", "--runtime-dir", "runtime"]).await);
    let first_generation = before["views"][0]["generation"]
        .as_str()
        .unwrap()
        .to_owned();
    write_json(
        &roots,
        "generation-requirements.json",
        &json!({
            "format_version":"1","instance_id":first["instance_id"],"lineage":{"kind":"original"},
            "positions":[{"source_id":source,"epoch":"1","partition":0,"min_offset":"1"}],
        }),
    );
    fs::write(
        roots.0.join("replacement.sql"),
        "SELECT sku FROM inventory WHERE sku > 10\n",
    )
    .unwrap();
    let replacement = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-view",
                "--runtime-dir",
                "runtime",
                "--view",
                view.as_str(),
                "--input",
                "replacement.sql",
            ],
        )
        .await,
    );
    write_json(&roots, "generation-replacement.json", &replacement);

    let working = roots.0.clone();
    let previous = first_generation.clone();
    let mut export = tokio::spawn(async move {
        run_cli(
            &working,
            &[
                "export-live-results",
                "--runtime-dir",
                "runtime",
                "--view-name",
                "Inventory report",
                "--name",
                "old-generation.ndjson",
                "--wait-for",
                "generation-requirements.json",
                "--timeout",
                "10",
                "--expect-generation",
                previous.as_str(),
            ],
        )
        .await
    });
    assert!(
        timeout(Duration::from_millis(350), &mut export)
            .await
            .is_err(),
        "the exact-generation export should still be waiting for the source"
    );
    assert!(!roots.0.join("runtime/exports").exists());
    submit_receipt(
        run_cli(
            &roots.0,
            &[
                "replace-view",
                "--runtime-dir",
                "runtime",
                "--request",
                "generation-replacement.json",
            ],
        )
        .await,
    );
    let stale_before_progress = run_cli(
        &roots.0,
        &[
            "export-live-results",
            "--runtime-dir",
            "runtime",
            "--view",
            view.as_str(),
            "--name",
            "stale-before-progress.ndjson",
            "--wait-for",
            "generation-requirements.json",
            "--timeout",
            "1",
            "--expect-generation",
            first_generation.as_str(),
        ],
    )
    .await;
    assert_refused(stale_before_progress, "VIEW_GENERATION_CHANGED");
    assert!(!roots.0.join("runtime/exports").exists());
    catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"1","events":[
                {"revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":"2"}]}},
                {"revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":"12"}]}},
            ],
        }),
    )
    .await;
    let refused = timeout(Duration::from_secs(5), export)
        .await
        .unwrap()
        .unwrap();
    assert_refused(refused, "VIEW_GENERATION_CHANGED");
    assert!(
        !roots
            .0
            .join("runtime/exports/old-generation.ndjson")
            .exists()
    );
    assert!(
        !roots
            .0
            .join("runtime/exports/old-generation.ndjson.manifest.json")
            .exists()
    );

    let current =
        submit_receipt(run_cli(&roots.0, &["list-views", "--runtime-dir", "runtime"]).await);
    let generation = current["views"][0]["generation"].as_str().unwrap();
    assert_ne!(generation, first_generation);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (address, _, stop, task) = start_client_server(&roots).await;
    let accepted = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "export-live-results",
                "--runtime-dir",
                "runtime",
                "--view",
                view.as_str(),
                "--name",
                "current-generation.ndjson",
                "--wait-for",
                "generation-requirements.json",
                "--timeout",
                "3",
                "--expect-generation",
                generation,
            ],
        )
        .await,
    );
    assert_eq!(accepted["generation"], generation);
    assert_eq!(accepted["total_rows"], "1");
    let verified = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "verify-results",
                "--input",
                "runtime/exports/current-generation.ndjson",
                "--expect-generation",
                generation,
                "--expect-view",
                view.as_str(),
            ],
        )
        .await,
    );
    assert_eq!(verified, accepted);
    let (listener, live_session) = relay_inventory(&roots).await;
    let exchange_during_pin = async {
        let pin_route = format!("POST /api/v1/views/{view}/snapshot-handles ");
        for prefix in [
            "GET /api/v1/status ",
            "GET /api/v1/catalog ",
            pin_route.as_str(),
            "DELETE /api/v1/snapshot-handles/",
        ] {
            let (socket, _) = listener.accept().await.unwrap();
            let (socket, method, forwarded) = relay_request(socket, address).await;
            assert!(method.starts_with(prefix), "{method}");
            let (code, mut response) = exchange(address, &forwarded).await;
            assert_eq!(code, 200, "{response}");
            if prefix.starts_with("GET /api/v1/catalog") {
                response["views"][0]["generation"] = json!(first_generation);
            }
            if prefix == pin_route {
                assert_eq!(response["generation"], generation);
            }
            relay_reply(socket, code, &response.to_string()).await;
        }
    };
    let command = [
        "export-live-results",
        "--runtime-dir",
        "runtime",
        "--view",
        view.as_str(),
        "--name",
        "lease-race.ndjson",
        "--expect-generation",
        first_generation.as_str(),
    ];
    let ((), refused) = timeout(Duration::from_secs(5), async {
        tokio::join!(exchange_during_pin, run_cli(&roots.0, &command))
    })
    .await
    .unwrap();
    fs::write(roots.0.join("runtime/session.json"), live_session).unwrap();
    assert_refused(refused, "VIEW_GENERATION_CHANGED");
    let exports = roots.0.join("runtime/exports");
    assert_eq!(fs::read_dir(exports).unwrap().count(), 2);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn scheduled_export_binds_a_name_only_in_the_requirements_workspace() {
    let roots = Roots::new();
    let other = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let (target, target_auth, stop_target, target_task) = start_client_server(&other).await;
    let id = |n| format!("44f52c12-6672-4ed8-a78a-{n:012x}");
    let (table, source, portable_view, wanted_view, key) = (id(1), id(2), id(3), id(4), id(5));
    let setup = async |address, auth: &str, name| {
        catalog_fixture_post(address, auth, "catalog/tables", json!({
            "table_id":table,"definition":{"name":"items","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
            ]},
        })).await;
        catalog_fixture_post(address, auth, "sources", json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        })).await;
        catalog_fixture_post(
            address,
            auth,
            "catalog/views",
            json!({
                "view_id":portable_view,"name":name,"sql":"SELECT id FROM items",
            }),
        )
        .await
    };
    setup(address, &auth, "Requested").await;
    setup(target, &target_auth, "Different report").await;
    let shared_generation = "1";
    let correct = catalog_fixture_post(
        target,
        &target_auth,
        "catalog/views",
        json!({
            "view_id":wanted_view,"name":"Requested","sql":"SELECT id FROM items WHERE id > 1",
        }),
    )
    .await;
    fs::write(
        other.0.join("target-report.sql"),
        "SELECT id FROM items WHERE id > 2\n",
    )
    .unwrap();
    let updated = submit_receipt(
        run_cli(
            &other.0,
            &[
                "prepare-view",
                "--runtime-dir",
                "runtime",
                "--view",
                wanted_view.as_str(),
                "--input",
                "target-report.sql",
            ],
        )
        .await,
    );
    write_json(&other, "target-replacement.json", &updated);
    let replaced = submit_receipt(
        run_cli(
            &other.0,
            &[
                "replace-view",
                "--runtime-dir",
                "runtime",
                "--request",
                "target-replacement.json",
            ],
        )
        .await,
    );
    write_json(
        &roots,
        "target-requirements.json",
        &json!({
            "format_version":"1","instance_id":correct["instance_id"],"lineage":{"kind":"original"},
            "positions":[{"source_id":source,"epoch":"1","partition":0,"min_offset":"0"}],
        }),
    );
    let (listener, _) = relay_inventory(&roots).await;
    let target_session = fs::read(other.0.join("runtime/session.json")).unwrap();
    let rotate_during_read = async {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let (socket, method, request) = relay_request(socket, address).await;
            let (code, response) = exchange(address, &request).await;
            assert_eq!(code, 200, "{method} {response}");
            if method.starts_with("GET /api/v1/sources ") {
                fs::write(roots.0.join("runtime/session.json"), &target_session).unwrap();
                relay_reply(socket, code, &response.to_string()).await;
                return;
            }
            relay_reply(socket, code, &response.to_string()).await;
        }
    };
    let command = [
        "export-live-results",
        "--runtime-dir",
        "runtime",
        "--view-name",
        "Requested",
        "--name",
        "bound.ndjson",
        "--wait-for",
        "target-requirements.json",
        "--timeout",
        "5",
        "--expect-generation",
        shared_generation,
    ];
    let ((), refused) = timeout(Duration::from_secs(8), async {
        tokio::join!(rotate_during_read, run_cli(&roots.0, &command))
    })
    .await
    .unwrap();
    assert_refused(refused, "VIEW_GENERATION_CHANGED");
    assert!(!roots.0.join("runtime/exports").exists());

    let mut corrected = command;
    corrected[corrected.len() - 1] = replaced["generation"].as_str().unwrap();
    let completed = submit_receipt(run_cli(&roots.0, &corrected).await);
    assert_eq!(completed["view_id"], wanted_view);
    assert_eq!(completed["instance_id"], correct["instance_id"]);
    assert_eq!(completed["generation"], replaced["generation"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    stop_target.send(()).unwrap();
    target_task.await.unwrap().unwrap();
}
