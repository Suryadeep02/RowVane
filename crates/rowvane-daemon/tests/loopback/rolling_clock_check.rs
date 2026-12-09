use super::*;
use serde_json::json;

fn id(value: u32) -> String {
    format!("f3d7c27b-bd59-48be-98a2-f000{value:08x}")
}

fn cut(value: &Value) -> Value {
    json!({"instance_id":value["instance_id"],"run_id":value["run_id"],"published_commit":value["published_commit"]})
}

fn clock(source: &str, sequence: &str, time: &str) -> Value {
    json!({"source_id":source,"epoch":"1","sequence":sequence,"time":{"type":"timestamp_utc","value":time}})
}

async fn read(address: SocketAddr, auth: &str, path: &str) -> Value {
    let (status, mut reply) = exchange(
        address,
        &format!("GET /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(status, 200, "{reply}");
    reply.as_object_mut().unwrap().remove("request_id");
    reply
}

async fn check(
    address: SocketAddr,
    auth: &str,
    expected: &Value,
    request: &Value,
    view: &str,
    generation: &str,
) -> (u16, Value) {
    let body = json!({"expected":expected,"request":request,"report_impact":{"view_id":view,"generation":generation}}).to_string();
    exchange(address, &format!(
        "POST /api/v1/source-clocks/check HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    )).await
}

#[tokio::test]
async fn rolling_clock_check_projects_exact_expiry_and_activation_and_keeps_the_receipt() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let (table, source, key, timestamp, rows, total, unrelated) =
        (id(1), id(2), id(3), id(4), id(5), id(6), id(7));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"events","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":timestamp,"name":"seen_at","type":"timestamp_utc","nullable":false},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({"source_id":source,
        "definition":{"table_id":table,"mode":"versioned","partitions":1}}),
    )
    .await;
    catalog_fixture_post(address, &auth, "source-clocks", clock(&source, "1", "100")).await;
    for (view, name, sql) in [
        (
            &rows,
            "Current events",
            "SELECT id FROM events WHERE ROLLING_LAST(seen_at, 10, 5)",
        ),
        (
            &total,
            "Current total",
            "SELECT SUM(id) AS total FROM events WHERE ROLLING_LAST(seen_at, 10, 5)",
        ),
        (&unrelated, "All events", "SELECT id FROM events"),
    ] {
        catalog_fixture_post(
            address,
            &auth,
            "catalog/views",
            json!({"view_id":view,"name":name,"sql":sql}),
        )
        .await;
    }
    let events = [("1", "91"), ("2", "104")].map(|(id, timestamp)| {
        json!({"revision":"1","change":{"op":"upsert","row":[
            {"type":"int64","value":id},{"type":"timestamp_utc","value":timestamp},
        ]}})
    });
    catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"1","events":events,
        }),
    )
    .await;
    let before = read(address, &auth, "status").await;
    let request = clock(&source, "2", "104");
    let original_rows = read(address, &auth, &format!("views/{rows}/snapshot")).await;
    let original_sum = read(address, &auth, &format!("views/{total}/snapshot")).await;
    let position = format!("sources/{source}/partitions/0");
    let before_position = read(address, &auth, &position).await;
    let before_disk = persisted_bytes(&root.join("data"));
    assert_eq!(original_rows["rows"][0]["values"][0]["value"], "1");
    assert_eq!(original_sum["rows"][0]["values"][0]["value"], "1");

    assert_eq!(
        check(address, "", &cut(&before), &request, &rows, "1")
            .await
            .0,
        401
    );
    let (status, preview) = check(address, &auth, &cut(&before), &request, &rows, "1").await;
    assert_eq!(status, 200, "{preview}");
    assert_eq!(cut(&preview), cut(&before));
    assert_eq!(preview["state"], "would_commit");
    assert_eq!(preview["source_id"], source);
    assert_eq!(preview["sequence"], "2");
    assert_eq!(preview["epoch"], "1");
    assert!(preview["receipt_commit"].is_null());
    assert_eq!(
        preview["report_impact"],
        json!({"view_id":rows,"generation":"1",
        "changed_distinct_rows":"2","added_multiplicity":"1","removed_multiplicity":"1"})
    );
    let (status, aggregate) = check(address, &auth, &cut(&before), &request, &total, "1").await;
    assert_eq!(status, 200, "{aggregate}");
    assert_eq!(aggregate["request_sha256"], preview["request_sha256"]);
    assert_eq!(aggregate["report_impact"]["removed_multiplicity"], "1");
    assert_eq!(aggregate["report_impact"]["added_multiplicity"], "1");
    for (view, generation, code) in [
        (&unrelated, "1", "ROLLING_REPORT_MISMATCH"),
        (&rows, "2", "VIEW_GENERATION_STALE"),
    ] {
        let (status, rejected) =
            check(address, &auth, &cut(&before), &request, view, generation).await;
        assert_ne!(status, 200, "{rejected}");
        assert_eq!(rejected["error"]["code"], code);
    }
    assert_eq!(read(address, &auth, &position).await, before_position);
    assert_eq!(
        read(address, &auth, "status").await["event_cursor"],
        before["event_cursor"]
    );
    assert_eq!(persisted_bytes(&root.join("data")), before_disk);

    let prepared = submit_receipt(
        run_cli(
            root,
            &[
                "prepare-source-clock",
                "--runtime-dir",
                "runtime",
                "--source",
                &source,
                "--time",
                "1970-01-01T00:00:00.000104Z",
            ],
        )
        .await,
    );
    assert_eq!(prepared, request);
    fs::write(root.join("clock.json"), request.to_string()).unwrap();
    let cli_args = [
        "check-source-clock",
        "--runtime-dir",
        "runtime",
        "--request",
        "clock.json",
        "--report-view",
        &rows,
        "--report-generation",
        "1",
    ];
    let cli = submit_receipt(run_cli(root, &cli_args).await);
    assert_eq!(cli["report_impact"], preview["report_impact"]);
    assert_eq!(cli["request_sha256"], preview["request_sha256"]);
    assert_eq!(persisted_bytes(&root.join("data")), before_disk);
    let committed = catalog_fixture_post(address, &auth, "source-clocks", request.clone()).await;
    assert_eq!(
        read(address, &auth, &format!("views/{rows}/snapshot")).await["rows"][0]["values"][0]["value"],
        "2"
    );
    assert_eq!(
        read(address, &auth, &format!("views/{total}/snapshot")).await["rows"][0]["values"][0]["value"],
        "2"
    );
    let (status, moved) = check(address, &auth, &cut(&before), &request, &rows, "1").await;
    assert_eq!(status, 409);
    assert_eq!(moved["error"]["code"], "ROLLING_CLOCK_CHECK_CUT_CHANGED");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (_, _, stop, task) = start_client_server(&roots).await;
    let replay = submit_receipt(run_cli(root, &cli_args).await);
    assert_eq!(replay["state"], "already_committed");
    assert_eq!(replay["receipt_commit"], committed["receipt"]["commit"]);
    assert_eq!(replay["request_sha256"], preview["request_sha256"]);
    assert!(replay.get("report_impact").is_none());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
