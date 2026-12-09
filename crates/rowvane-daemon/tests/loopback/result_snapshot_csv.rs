use super::*;
use serde_json::json;

async fn snapshot(address: SocketAddr, auth: &str, view: &str) -> Value {
    let request =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (code, reply) = exchange(address, &request).await;
    assert_eq!(code, 200, "{reply}");
    reply
}

#[tokio::test]
async fn verified_result_csv_snapshot_loads_exact_rows_into_another_workspace() {
    let original = Roots::new();
    let id = |number| format!("5d072d05-8307-46d6-91b0-{number:012x}");
    let destination = Roots::with_instance(Id::new(&id(90)).unwrap(), StoreOptions::default());
    let (address, auth, stop, task) = start_client_server(&original).await;
    let (original_table, original_view, producer) = (id(1), id(2), id(3));
    let (target_table, target_view, target_source) = (id(4), id(5), id(6));
    let columns = |first: u64| {
        let schema = [
            ("Stock note", "text", true),
            ("sku", "int64", false),
            ("amount", "decimal(28,4)", false),
            ("checked_at", "timestamp_utc", false),
            ("active", "bool", true),
        ];
        schema.into_iter().enumerate().map(|(index, (name, kind, nullable))| {
            json!({"column_id":id(first + index as u64),"name":name,"type":kind,"nullable":nullable})
        }).collect::<Vec<_>>()
    };
    let sql = r#"SELECT "Stock note", sku, amount, checked_at, active FROM inventory"#;
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":original_table,"definition":{"name":"inventory","primary_key_column_id":id(11),"columns":columns(10)},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":original_view,"name":"verified_inventory","sql":sql,
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({
            "producer_id":producer,"definition":{"label":"Snapshot export fixture"},
        }),
    )
    .await;
    let empty_table = id(7);
    let empty_source = id(8);
    submit_receipt(run_live_export(&original.0, &original_view, "empty.ndjson", false).await);
    let empty = submit_receipt(
        run_cli(
            &original.0,
            &[
                "convert-results",
                "--input",
                "runtime/exports/empty.ndjson",
                "--output",
                "empty.csv",
                "--format",
                "csv_snapshot",
                "--primary-key",
                "sku",
                "--table-id",
                &empty_table,
                "--table-name",
                "Empty imported inventory",
                "--source",
                &empty_source,
                "--batch-rows",
                "1000",
            ],
        )
        .await,
    );
    assert_eq!(empty["total_rows"], "0");
    assert!(empty["import_manifest"]["transaction_rows"].is_null());
    fs::copy(
        original.0.join("empty.csv"),
        destination.0.join("empty.csv"),
    )
    .unwrap();
    fs::write(
        destination.0.join("empty-catalog.json"),
        empty["catalog_manifest"].to_string(),
    )
    .unwrap();
    fs::write(
        destination.0.join("empty-import.json"),
        empty["import_manifest"].to_string(),
    )
    .unwrap();
    let rows = [
        (None, "-9223372036854775808", "9007199254740993.0001", "-1", None),
        (Some("null"), "2", "-0.9900", "9223372036854775807", Some(false)),
        (Some(""), "3", "0.0000", "0", Some(true)),
        (Some("\\N,\"café\"\r\nsecond"), "9007199254740993", "1.2340", "1735732800000000", None),
    ].map(|(note, sku, price, instant, active)| json!([
        {"type":"text","value":note}, {"type":"int64","value":sku}, {"type":"decimal(28,4)","value":price},
        {"type":"timestamp_utc","value":instant}, {"type":"bool","value":active},
    ]));
    catalog_fixture_post(address, &auth, "transactions", json!({
        "producer_id":producer,"sequence":"1","expected_commit":null,"mutations":rows.iter().map(|row|
            json!({"op":"insert","table_id":original_table,"row":row})).collect::<Vec<_>>(),
    })).await;
    let source_snapshot = snapshot(address, &auth, &original_view).await;
    let file = "runtime/exports/inventory.ndjson";
    let export = submit_receipt(
        run_live_export(&original.0, &original_view, "inventory.ndjson", false).await,
    );
    let conversion = submit_receipt(
        run_cli(
            &original.0,
            &[
                "convert-results",
                "--input",
                file,
                "--output",
                "inventory.csv",
                "--format",
                "csv_snapshot",
                "--primary-key",
                "sku",
                "--table-id",
                &target_table,
                "--table-name",
                "inventory",
                "--source",
                &target_source,
                "--batch-rows",
                "3",
            ],
        )
        .await,
    );
    assert_eq!(conversion["published_commit"], export["published_commit"]);
    assert_eq!(conversion["total_rows"], "4");
    assert_eq!(conversion["primary_key"], "sku");
    assert_eq!(
        conversion["import_manifest"]["transaction_rows"],
        json!([3, 1])
    );
    let csv = fs::read(original.0.join("inventory.csv")).unwrap();
    let text = std::str::from_utf8(&csv).unwrap();
    assert!(text.contains("null,-9223372036854775808,9007199254740993.0001,-1,null\r\n"));
    assert!(text.contains("\"null\",2,-0.9900,9223372036854775807,false\r\n"));
    assert!(text.contains("\"\",3,0.0000,0,true\r\n"));
    assert!(text.contains("\"\\N,\"\"café\"\"\r\nsecond\",9007199254740993,1.2340"));
    let shared = destination.0.join("inventory.csv");
    fs::write(&shared, csv).unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&destination).await;
    fs::write(
        destination.0.join("catalog.json"),
        conversion["catalog_manifest"].to_string(),
    )
    .unwrap();
    fs::write(
        destination.0.join("import.json"),
        conversion["import_manifest"].to_string(),
    )
    .unwrap();
    let created = submit_receipt(
        run_cli(
            &destination.0,
            &[
                "apply-catalog",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "catalog.json",
            ],
        )
        .await,
    );
    assert_ne!(created["instance_id"], source_snapshot["instance_id"]);
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":target_view,"name":"copied_inventory","sql":sql,
        }),
    )
    .await;
    let manifest = run_cli(
        &destination.0,
        &[
            "prepare-import",
            "--runtime-dir",
            "runtime",
            "--table",
            &target_table,
            "--source",
            &target_source,
            "--format",
            "csv_snapshot",
            "--mode",
            "versioned",
            "--input",
            "inventory.csv",
            "--batch-rows",
            "3",
        ],
    )
    .await;
    assert!(
        manifest.status.success(),
        "{}",
        String::from_utf8_lossy(&manifest.stderr)
    );
    let prepared: Value = serde_json::from_slice(&manifest.stdout).unwrap();
    assert_eq!(prepared, conversion["import_manifest"]);
    let checked = submit_receipt(
        run_cli(
            &destination.0,
            &[
                "check-import",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "import.json",
                "--input",
                "inventory.csv",
            ],
        )
        .await,
    );
    assert_eq!(checked["remaining_records"], 4);
    let args = [
        "ingest-live-file",
        "--runtime-dir",
        "runtime",
        "--manifest",
        "import.json",
        "--input",
        "inventory.csv",
    ];
    let receipt = submit_receipt(run_cli(&destination.0, &args).await);
    assert_eq!(receipt["high_water"], "2");
    assert_eq!(
        snapshot(address, &auth, &target_view).await["rows"],
        source_snapshot["rows"]
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&destination).await;
    let replay = submit_receipt(run_cli(&destination.0, &args).await);
    assert_eq!(replay, receipt);
    assert_eq!(
        snapshot(address, &auth, &target_view).await["rows"],
        source_snapshot["rows"]
    );
    let applied = submit_receipt(
        run_cli(
            &destination.0,
            &[
                "apply-catalog",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "empty-catalog.json",
            ],
        )
        .await,
    );
    let empty_check = submit_receipt(
        run_cli(
            &destination.0,
            &[
                "check-import",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "empty-import.json",
                "--input",
                "empty.csv",
            ],
        )
        .await,
    );
    assert_eq!(empty_check["remaining_records"], 0);
    assert_eq!(empty_check["published_commit"], applied["published_commit"]);
    let args = [
        "ingest-live-file",
        "--runtime-dir",
        "runtime",
        "--manifest",
        "empty-import.json",
        "--input",
        "empty.csv",
    ];
    let registered = submit_receipt(run_cli(&destination.0, &args).await);
    assert_eq!(registered["high_water"], "0");
    assert_eq!(
        submit_receipt(run_cli(&destination.0, &args).await),
        registered
    );
    let table = submit_receipt(
        run_cli(
            &destination.0,
            &[
                "inspect-table",
                "--runtime-dir",
                "runtime",
                "--table",
                &empty_table,
            ],
        )
        .await,
    );
    assert_eq!(table["rows"], json!([]));
    assert_eq!(table["total_rows"], "0");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
