use super::*;
use serde_json::json;

#[tokio::test]
async fn checked_finalization_refuses_an_intervening_sibling_end_and_recovers_its_exact_retry() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("c826ec63-2477-4598-9e17-{n:012x}");
    let (table, source, key) = (id(1), id(2), id(3));
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"finite_input","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"id","type":"int64","nullable":false},
        ]},
    })).await;
    let setup = catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":2},
        }),
    )
    .await;
    let end = |partition| {
        json!({
            "source_id":source,"epoch":"1","partition":partition,"sequence":"1",
            "expected_offset":"0","action":{"op":"end_partition"},
        })
    };
    let body = |cut: &Value| {
        json!({"expected":{"instance_id":cut["instance_id"],"run_id":cut["run_id"],"published_commit":cut["published_commit"]},
            "request":end(0)}).to_string()
    };
    let command = |address, auth: &str, path, body: &str| {
        let body = if path == "finalize" {
            let mut envelope: Value = serde_json::from_str(body).unwrap();
            envelope
                .as_object_mut()
                .unwrap()
                .entry("authority_epoch")
                .or_insert(Value::Null);
            envelope.to_string()
        } else {
            body.to_owned()
        };
        format!(
            "POST /api/v1/source-controls/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )
    };
    let (status, first) = exchange(address, &command(address, &auth, "check", &body(&setup))).await;
    assert_eq!(status, 200, "{first}");
    assert_eq!(first["projection"]["clock"]["complete"], false);
    let second = catalog_fixture_post(address, &auth, "source-controls", end(1)).await;
    let before = persisted_bytes(&roots.0.join("data"));
    let (status, moved) =
        exchange(address, &command(address, &auth, "finalize", &body(&setup))).await;
    assert_eq!(status, 409, "{moved}");
    assert_eq!(moved["error"]["code"], "SOURCE_CONTROL_CHECK_CUT_CHANGED");
    assert_eq!(persisted_bytes(&roots.0.join("data")), before);
    let fresh = body(&second);
    let (status, projected) = exchange(address, &command(address, &auth, "check", &fresh)).await;
    assert_eq!(status, 200);
    assert_eq!(projected["projection"]["clock"]["complete"], true);
    fs::write(roots.0.join("checked-end.json"), projected.to_string()).unwrap();
    let mut mismatched = end(0);
    mismatched["sequence"] = json!("2");
    fs::write(roots.0.join("mismatched-end.json"), mismatched.to_string()).unwrap();
    let wrong_request = run_cli(
        &roots.0,
        &[
            "source-control",
            "--runtime-dir",
            "runtime",
            "--request",
            "mismatched-end.json",
            "--after-check",
            "checked-end.json",
        ],
    )
    .await;
    assert!(!wrong_request.status.success() && wrong_request.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&wrong_request.stderr).contains("SOURCE_CONTROL_CHECK_MISMATCH")
    );
    assert_eq!(persisted_bytes(&roots.0.join("data")), before);
    let (status, applied) = exchange(address, &command(address, &auth, "finalize", &fresh)).await;
    assert_eq!(status, 200, "{applied}");
    assert_eq!(applied["replayed_receipt"], false);
    let (status, too_late) =
        exchange(address, &command(address, &auth, "finalize", &body(&setup))).await;
    assert_eq!(status, 409, "{too_late}");
    assert_eq!(
        too_late["error"]["code"],
        "SOURCE_CONTROL_CHECK_CUT_CHANGED"
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    let mut wrong_instance: Value = serde_json::from_str(&fresh).unwrap();
    wrong_instance["expected"]["instance_id"] = json!(id(6));
    let (status, refusal) = exchange(
        address,
        &command(address, &auth, "finalize", &wrong_instance.to_string()),
    )
    .await;
    assert_eq!(status, 409, "{refusal}");
    let mut wrong_authority: Value = serde_json::from_str(&fresh).unwrap();
    wrong_authority["authority_epoch"] = json!(id(7));
    let (status, refusal) = exchange(
        address,
        &command(address, &auth, "finalize", &wrong_authority.to_string()),
    )
    .await;
    assert_eq!(status, 409, "{refusal}");
    assert_eq!(
        refusal["error"]["code"],
        "SOURCE_CONTROL_CHECK_AUTHORITY_CHANGED"
    );
    let (status, replay) = exchange(address, &command(address, &auth, "finalize", &fresh)).await;
    assert_eq!(status, 200, "{replay}");
    assert_eq!(replay["replayed_receipt"], true);
    assert_eq!(replay["commit_id"], applied["commit_id"]);
    assert_eq!(replay["published_commit"], applied["published_commit"]);
    assert_ne!(replay["run_id"], applied["run_id"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn ending_one_partition_forecasts_the_next_source_watermark_without_writing() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("33bcaa79-f93b-4231-9e28-{n:012x}");
    let (table, source, view, key, seen) = (id(1), id(2), id(3), id(4), id(5));
    let time = |value: &str| json!({"type":"timestamp_utc","value":value});
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"finished_events","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"id","type":"int64","nullable":false},
            {"column_id":seen,"name":"observed_at","type":"timestamp_utc","nullable":false},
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
    catalog_fixture_post(address, &auth, "catalog/views", json!({
        "view_id":view,"name":"Finished event windows",
        "sql":"SELECT TUMBLE_START(observed_at, 10, 0, 0, 100) AS bucket, COUNT(*) AS n FROM finished_events GROUP BY TUMBLE_START(observed_at, 10, 0, 0, 100)",
    })).await;
    let request = |partition, sequence: &str, action| {
        json!({
            "source_id":source,"epoch":"1","partition":partition,"sequence":sequence,"expected_offset":"0","action":action,
        })
    };
    for (partition, minimum) in [(0, "120"), (1, "140")] {
        catalog_fixture_post(
            address,
            &auth,
            "source-controls",
            request(
                partition,
                "1",
                json!({"op":"advance_watermark","watermark":time(minimum)}),
            ),
        )
        .await;
    }
    let status_request = format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (code, status) = exchange(address, &status_request).await;
    assert_eq!(code, 200);
    let exact = request(0, "2", json!({"op":"end_partition"}));
    let body = json!({
        "expected":{"instance_id":status["instance_id"],"run_id":status["run_id"],"published_commit":status["published_commit"]},
        "request":exact,
    }).to_string();
    let bytes = persisted_bytes(&roots.0.join("data"));
    let check = |auth: &str| {
        format!(
            "POST /api/v1/source-controls/check HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )
    };
    let (code, _) = exchange(address, &check("")).await;
    assert_eq!(code, 401);
    let (code, preview) = exchange(address, &check(&auth)).await;
    assert_eq!(code, 200, "{preview}");
    assert_eq!(preview["state"], "would_commit");
    assert_eq!(preview["published_commit"], status["published_commit"]);
    assert_eq!(preview["expected_offset"], "0");
    assert_eq!(
        preview["projection"],
        json!({
            "partition_ended":true,"clock":{"watermark":time("140"),"complete":false},"retired_rows":"0",
        })
    );
    assert_eq!(persisted_bytes(&roots.0.join("data")), bytes);
    assert_eq!(
        exchange(address, &status_request).await.1["event_cursor"],
        status["event_cursor"]
    );
    let root = &roots.0;
    let batch = |offset, id| {
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":offset,"events":[{
                "revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":id},time("152")]},
            }],
        })
    };
    catalog_fixture_post(address, &auth, "source-batches", batch("1", "1")).await;
    let (code, moved) = exchange(address, &check(&auth)).await;
    assert_eq!(code, 409);
    assert_eq!(moved["error"]["code"], "SOURCE_CONTROL_CHECK_CUT_CHANGED");
    let send = |path, document: &Value| {
        let body = document.to_string();
        format!(
            "POST /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )
    };
    let (code, conflict) = exchange(address, &send("source-controls", &exact)).await;
    assert_ne!(code, 200);
    assert_eq!(conflict["error"]["code"], "SOURCE_OFFSET_CONFLICT");

    let prepared = submit_receipt(
        run_cli(
            root,
            &[
                "prepare-source-control",
                "--runtime-dir",
                "runtime",
                "--source",
                &source,
                "--partition",
                "0",
                "--end-partition",
                "yes",
            ],
        )
        .await,
    );
    assert_eq!(prepared["expected_offset"], "1");
    assert_eq!(prepared["sequence"], "2");
    fs::write(root.join("end-first.json"), prepared.to_string()).unwrap();
    let check_file = |file| async move {
        submit_receipt(
            run_cli(
                root,
                &[
                    "check-source-control",
                    "--runtime-dir",
                    "runtime",
                    "--request",
                    file,
                ],
            )
            .await,
        )
    };
    let observed = check_file("end-first.json").await;
    assert_eq!(observed["projection"], preview["projection"]);
    let first = catalog_fixture_post(address, &auth, "source-controls", prepared).await;
    let (code, refused) = exchange(address, &send("source-batches", &batch("2", "2"))).await;
    assert_ne!(code, 200);
    assert_eq!(refused["error"]["code"], "SOURCE_PARTITION_ENDED");

    let final_request = request(1, "2", json!({"op":"end_partition"}));
    fs::write(root.join("end-last.json"), final_request.to_string()).unwrap();
    let final_preview = check_file("end-last.json").await;
    assert_eq!(
        final_preview["projection"]["clock"],
        json!({"watermark":time("140"),"complete":true})
    );
    let final_commit = catalog_fixture_post(address, &auth, "source-controls", final_request).await;
    let path =
        format!("GET /api/v1/sources/{source}/clocks HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (code, live) = exchange(address, &path).await;
    assert_eq!(code, 200);
    assert_eq!(live["clock"], final_preview["projection"]["clock"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (_, _, stop, task) = start_client_server(&roots).await;
    for (file, original) in [
        ("end-first.json", first),
        ("end-last.json", final_commit.clone()),
    ] {
        let known = check_file(file).await;
        assert_eq!(known["state"], "already_committed");
        assert_eq!(known["receipt_commit"], original["commit_id"]);
        assert!(known.get("projection").is_none());
        let replayed = submit_receipt(
            run_cli(
                root,
                &[
                    "source-control",
                    "--runtime-dir",
                    "runtime",
                    "--request",
                    file,
                ],
            )
            .await,
        );
        assert_eq!(replayed["receipt"]["commit"], original["commit_id"]);
        assert_eq!(replayed["published_commit"], final_commit["commit_id"]);
        assert_eq!(replayed["replayed_receipt"], true);
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn window_only_finalization_forecasts_only_newly_retired_base_rows() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("02d4f4ca-c3db-4b8a-bb9b-{n:012x}");
    let (table, source, view, key, seen) = (id(1), id(2), id(3), id(4), id(5));
    let time = |value: &str| json!({"type":"timestamp_utc","value":value});
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"delivery_events","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"id","type":"int64","nullable":false},
            {"column_id":seen,"name":"observed_at","type":"timestamp_utc","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(address, &auth, "sources", json!({
        "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":2,"retention":"window_only"},
    })).await;
    catalog_fixture_post(address, &auth, "catalog/views", json!({
        "view_id":view,"name":"Expiring deliveries",
        "sql":"SELECT TUMBLE_START(observed_at, 10, 0, 0, 20) AS bucket, COUNT(*) AS n FROM delivery_events GROUP BY TUMBLE_START(observed_at, 10, 0, 0, 20)",
    })).await;
    let events = [("1", "11"), ("2", "62")].map(|(id, micros)| json!({
        "revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":id},time(micros)]},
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
    for (partition, offset, watermark) in [(0, "1", "20"), (1, "0", "55")] {
        catalog_fixture_post(address, &auth, "source-controls", json!({
            "source_id":source,"epoch":"1","partition":partition,"sequence":"1","expected_offset":offset,
            "action":{"op":"advance_watermark","watermark":time(watermark)},
        })).await;
    }
    let path =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let before = exchange(address, &path).await.1;
    assert_eq!(before["rows"].as_array().unwrap().len(), 2);
    let ending = json!({"source_id":source,"epoch":"1","partition":0,"sequence":"2","expected_offset":"1","action":{"op":"end_partition"}});
    fs::write(root.join("ending.json"), ending.to_string()).unwrap();
    let check = || async {
        submit_receipt(
            run_cli(
                root,
                &[
                    "check-source-control",
                    "--runtime-dir",
                    "runtime",
                    "--request",
                    "ending.json",
                ],
            )
            .await,
        )
    };
    let bytes = persisted_bytes(&root.join("data"));
    let preview = check().await;
    assert_eq!(
        preview["projection"],
        json!({
            "partition_ended":true,"clock":{"watermark":time("55"),"complete":false},"retired_rows":"1",
        })
    );
    assert_eq!(persisted_bytes(&root.join("data")), bytes);
    assert_eq!(exchange(address, &path).await.1["rows"], before["rows"]);
    let applied = catalog_fixture_post(address, &auth, "source-controls", ending).await;
    let after = exchange(address, &path).await.1;
    assert_eq!(after["published_commit"], applied["commit_id"]);
    let rows = after["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["values"][0], time("60"));
    assert_eq!(check().await["state"], "already_committed");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
