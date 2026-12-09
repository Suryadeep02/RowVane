use super::*;
use serde_json::json;

fn write(root: &Roots, name: &str, value: &Value) {
    fs::write(root.0.join(name), value.to_string()).unwrap();
}

async fn insert_existing_row(
    address: SocketAddr,
    auth: &str,
    table: &str,
    producer: &str,
) -> Value {
    catalog_fixture_post(
        address,
        auth,
        "producers",
        json!({
            "producer_id":producer,"definition":{"label":"existing row fixture"},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        auth,
        "transactions",
        json!({
            "producer_id":producer,"sequence":"1","expected_commit":null,"mutations":[
                {"op":"insert","table_id":table,"row":[{"type":"int64","value":"11"}]},
            ],
        }),
    )
    .await
}

fn assert_unclaimed_table_required(output: std::process::Output) {
    assert!(
        !output.status.success(),
        "expected source enrollment refusal, got {}",
        String::from_utf8_lossy(&output.stdout),
    );
    assert!(output.stdout.is_empty());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("SOURCE_OWNERSHIP_CONFLICT"), "{error}");
}

fn scope(status: &Value) -> Value {
    json!({
        "instance_id":status["instance_id"], "run_id":status["run_id"],
        "published_commit":status["published_commit"],
    })
}

async fn check_enrollment(
    address: SocketAddr,
    auth: &str,
    expected: &Value,
    entries: &Value,
) -> (u16, Value) {
    let body = json!({"expected":expected,"entries":entries}).to_string();
    exchange(address, &format!(
        "POST /api/v1/sources/check-registration HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    )).await
}

fn source_entry(source: &str, table: &str, planned_table: bool) -> Value {
    json!({
        "source_id":source,
        "definition":{"table_id":table,"mode":"versioned","partitions":1},
        "planned_table":planned_table,
    })
}

#[tokio::test]
async fn a_fresh_import_refuses_a_populated_target_before_creating_progress() {
    let roots = Roots::new();
    write(
        &roots,
        "schema.json",
        &json!({
            "name":"existing_inventory","primary_key":"id",
            "columns":[{"name":"id","type":"int64","nullable":false}],
        }),
    );
    fs::write(roots.0.join("sheet.csv"), b"id\n12\n").unwrap();
    let plan = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-csv-snapshot",
                "--schema",
                "schema.json",
                "--input",
                "sheet.csv",
            ],
        )
        .await,
    );
    write(&roots, "plan.json", &plan);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    submit_receipt(
        run_cli(
            &roots.0,
            &[
                "apply-catalog",
                "--runtime-dir",
                "runtime",
                "--plan",
                "plan.json",
            ],
        )
        .await,
    );
    let table = plan["table_id"].as_str().unwrap();
    let before = insert_existing_row(
        address,
        &auth,
        table,
        "dfca0aa5-6be5-4da5-840d-43a6a9adef01",
    )
    .await;
    let prepare = [
        "prepare-import",
        "--runtime-dir",
        "runtime",
        "--table",
        table,
        "--source",
        plan["source_id"].as_str().unwrap(),
        "--format",
        "csv_snapshot",
        "--mode",
        "versioned",
    ];
    let mut ordinary = prepare.to_vec();
    ordinary.extend(["--input", "sheet.csv"]);
    assert_unclaimed_table_required(run_cli(&roots.0, &ordinary).await);
    let mut explicit = prepare.to_vec();
    explicit.extend([
        "--input",
        "unopened.csv",
        "--segment",
        "1",
        "--previous-offset",
        "0",
        "--output",
        "refused.json",
    ]);
    assert_unclaimed_table_required(run_cli(&roots.0, &explicit).await);
    assert!(!roots.0.join("refused.json").exists());
    assert!(!roots.0.join("runtime/imports").exists());
    let mut segment = plan["import_manifest"].clone();
    segment["format_version"] = json!("2");
    segment["segment"] = json!("1");
    segment["previous_offset"] = json!("0");
    write(&roots, "segment.json", &segment);

    for command in ["check-import", "ingest-live-file"] {
        assert_unclaimed_table_required(
            run_cli(
                &roots.0,
                &[
                    command,
                    "--runtime-dir",
                    "runtime",
                    "--manifest",
                    "segment.json",
                    "--input",
                    "sheet.csv",
                ],
            )
            .await,
        );
        assert!(!roots.0.join("runtime/imports").exists());
    }
    let after =
        submit_receipt(run_cli(&roots.0, &["list-sources", "--runtime-dir", "runtime"]).await);
    assert_eq!(after["published_commit"], before["published_commit"]);
    assert_eq!(after["sources"], json!([]));
    let session_path = roots.0.join("runtime/session.json");
    let original_session = fs::read(&session_path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut session: Value = serde_json::from_slice(&original_session).unwrap();
    session["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, session.to_string()).unwrap();
    let prior_api = async {
        for prefix in ["GET /api/v1/status ", "GET /api/v1/catalog "] {
            let (socket, _) = listener.accept().await.unwrap();
            let (socket, method, request) = relay_request(socket, address).await;
            assert!(method.starts_with(prefix), "{method}");
            let (code, mut response) = exchange(address, &request).await;
            assert_eq!(code, 200, "{response}");
            if prefix.contains("/status") {
                response["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|capability| capability != "source_enrollment_check");
            }
            relay_reply(socket, code, &response.to_string()).await;
        }
    };
    let ((), prepared) = timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(prior_api, run_cli(&roots.0, &ordinary))
    })
    .await
    .unwrap();
    fs::write(session_path, original_session).unwrap();
    assert_eq!(submit_receipt(prepared), plan["import_manifest"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn online_preparation_can_save_a_manifest_and_repeat_after_source_registration() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("9ce57d4a-0931-4077-b58c-{n:012x}");
    let (table, source, key) = (id(1), id(2), id(3));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"Stock Sheet","primary_key_column_id":key,
                "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false}]},
        }),
    )
    .await;
    fs::write(roots.0.join("stock.csv"), b"id\r\n9\r\n12\r\n").unwrap();
    let prepare = [
        "prepare-import",
        "--runtime-dir",
        "runtime",
        "--table-name",
        "Stock Sheet",
        "--source",
        source.as_str(),
        "--format",
        "csv_snapshot",
        "--mode",
        "versioned",
        "--input",
        "stock.csv",
        "--batch-rows",
        "2",
        "--segment",
        "1",
        "--previous-offset",
        "0",
    ];
    let mut save = prepare.to_vec();
    save.extend(["--output", "stock-manifest.json"]);
    let prepared = run_cli(&roots.0, &save).await;
    let stdout = prepared.stdout.clone();
    let manifest = submit_receipt(prepared);
    assert_eq!(manifest["transaction_rows"], json!([2]));
    let file = roots.0.join("stock-manifest.json");
    assert_eq!(fs::read(&file).unwrap(), stdout);
    assert_eq!(
        fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert!(!roots.0.join("runtime/imports").exists());

    symlink("stock-manifest.json", roots.0.join("alias.json")).unwrap();
    for path in ["stock-manifest.json", "alias.json"] {
        let mut occupied = prepare.to_vec();
        occupied.extend(["--output", path]);
        let refused = run_cli(&roots.0, &occupied).await;
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("IMPORT_MANIFEST_DESTINATION"));
        assert_eq!(fs::read(&file).unwrap(), stdout);
    }
    let checked = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "check-import",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "stock-manifest.json",
                "--input",
                "stock.csv",
            ],
        )
        .await,
    );
    assert_eq!(checked["remaining_records"], 2);
    let ingest = || {
        run_cli(
            &roots.0,
            &[
                "ingest-live-file",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "stock-manifest.json",
                "--input",
                "stock.csv",
            ],
        )
    };
    let applied = submit_receipt(ingest().await);
    assert_eq!(applied["high_water"], "1");
    let repeated = run_cli(&roots.0, &prepare).await;
    assert_eq!(repeated.stdout, stdout);
    assert_eq!(submit_receipt(repeated), manifest);
    let replay = submit_receipt(ingest().await);
    assert_eq!(replay, applied);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn explicit_preparation_preserves_a_registered_sources_retention() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("befafab9-da04-4f45-bf27-{n:012x}");
    let (table, key, source) = (id(1), id(2), id(3));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"rolling_input","primary_key_column_id":key,
                "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false}]},
        }),
    )
    .await;
    let registered = catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned",
                "partitions":1,"retention":"window_only"},
        }),
    )
    .await;
    fs::write(
        roots.0.join("window-changes.csv"),
        b"op,revision,id\nupsert,1,1\n",
    )
    .unwrap();
    let manifest = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-import",
                "--runtime-dir",
                "runtime",
                "--table",
                table.as_str(),
                "--source",
                source.as_str(),
                "--format",
                "csv",
                "--mode",
                "versioned",
                "--input",
                "window-changes.csv",
                "--segment",
                "1",
                "--previous-offset",
                "0",
                "--output",
                "window-changes.json",
            ],
        )
        .await,
    );
    assert_eq!(manifest["retention"], "window_only");
    let standalone = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-import",
                "--runtime-dir",
                "runtime",
                "--table",
                table.as_str(),
                "--source",
                source.as_str(),
                "--format",
                "csv",
                "--mode",
                "versioned",
                "--input",
                "window-changes.csv",
                "--output",
                "window-standalone.json",
            ],
        )
        .await,
    );
    assert_eq!(standalone["retention"], manifest["retention"]);
    let observed = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "check-import",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "window-standalone.json",
                "--input",
                "window-changes.csv",
            ],
        )
        .await,
    );
    assert_eq!(observed["remaining_records"], 1);
    assert_eq!(observed["published_commit"], registered["published_commit"]);
    assert!(!roots.0.join("runtime/imports").exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_apply_refuses_impossible_enrollment_before_creating_other_tables() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("82864838-f39f-4d4b-b7ef-{n:012x}");
    let (existing, unrelated, source, producer, key) = (id(1), id(2), id(3), id(4), id(5));
    let definition = |name, column| {
        json!({
            "name":name,"primary_key_column_id":column,
            "columns":[{"column_id":column,"name":"id","type":"int64","nullable":false}],
        })
    };
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":existing,"definition":definition("existing_inventory", key),
        }),
    )
    .await;
    let before = insert_existing_row(address, &auth, &existing, &producer).await;
    write(
        &roots,
        "requires-empty.json",
        &json!({
            "format_version":"2",
            "tables":[{"table_id":unrelated,"definition":definition("unrelated", id(6))}],
            "views":[],
            "sources":[{"source_id":source,"definition":{
                "table_id":existing,"mode":"versioned","partitions":1,"retention":"keep_rows",
            }}],
        }),
    );
    for command in ["check-catalog", "apply-catalog"] {
        assert_unclaimed_table_required(
            run_cli(
                &roots.0,
                &[
                    command,
                    "--runtime-dir",
                    "runtime",
                    "--manifest",
                    "requires-empty.json",
                ],
            )
            .await,
        );
    }
    let catalog =
        submit_receipt(run_cli(&roots.0, &["list-tables", "--runtime-dir", "runtime"]).await);
    assert_eq!(catalog["published_commit"], before["published_commit"]);
    assert_eq!(catalog["tables"].as_array().unwrap().len(), 1);
    assert_eq!(catalog["tables"][0]["table_id"], existing);
    let inventory =
        submit_receipt(run_cli(&roots.0, &["list-sources", "--runtime-dir", "runtime"]).await);
    assert_eq!(inventory["sources"], json!([]));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_enrollment_checks_authentication_cut_and_receipt_before_rows() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |n| format!("f393db31-f0ec-47b2-a2df-{n:012x}");
    let (table, planned_table, source, planned_source, key) = (id(1), id(2), id(3), id(4), id(5));
    let table_definition = |name, key| {
        json!({
            "name":name,"primary_key_column_id":key,
            "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false}],
        })
    };
    let before = catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":table_definition("existing", key),
        }),
    )
    .await;
    let fresh = source_entry(&source, &table, false);
    let planned = source_entry(&planned_source, &planned_table, true);
    let entries = json!([fresh, planned]);
    let expected = scope(&before);
    let (status, _) = check_enrollment(address, "", &expected, &entries).await;
    assert_eq!(status, 401);
    let (status, observed) = check_enrollment(address, &auth, &expected, &entries).await;
    assert_eq!(status, 200, "{observed}");
    assert_eq!(scope(&observed), expected);
    assert_eq!(
        observed["entries"],
        json!([
            {"source_id":source,"state":"would_register"},
            {"source_id":planned_source,"state":"would_register"},
        ])
    );
    let wal = roots.0.join("data/wal/wal-00000000000000000001.log");
    let log = fs::read(&wal).unwrap();
    let bad_entries = [
        json!([]),
        json!([fresh, fresh]),
        json!([source_entry(&planned_source, &table, true)]),
        json!([source_entry(&id(50), &table, false), fresh]),
    ];
    for entries in bad_entries {
        let (code, error) = check_enrollment(address, &auth, &expected, &entries).await;
        assert_eq!(code, 400, "{error}");
        assert_eq!(error["error"]["code"], "SOURCE_ENROLLMENT_INPUT");
    }
    assert_eq!(fs::read(&wal).unwrap(), log);
    let populated = insert_existing_row(address, &auth, &table, &id(7)).await;
    let (code, old_cut) = check_enrollment(address, &auth, &expected, &entries).await;
    assert_eq!(code, 409, "{old_cut}");
    assert_eq!(old_cut["error"]["code"], "SOURCE_ENROLLMENT_CUT_CHANGED");
    let (code, refused) = check_enrollment(address, &auth, &scope(&populated), &entries).await;
    assert_eq!(code, 409, "{refused}");
    assert_eq!(refused["error"]["code"], "SOURCE_OWNERSHIP_CONFLICT");
    let body = json!({"source_id":source,"definition":fresh["definition"]}).to_string();
    let (code, rejected) = exchange(address, &format!(
        "POST /api/v1/sources HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    )).await;
    assert_eq!(code, 409, "{rejected}");
    assert_eq!(rejected["error"]["code"], "SOURCE_OWNERSHIP_CONFLICT");

    write(
        &roots,
        "planned.json",
        &json!({
            "format_version":"2","views":[],
            "tables":[{"table_id":planned_table,"definition":table_definition("new_table", id(8))}],
            "sources":[{"source_id":planned_source,"definition":planned["definition"]}],
        }),
    );
    let applied = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "apply-catalog",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "planned.json",
            ],
        )
        .await,
    );
    assert_eq!(applied["applied"], 2);
    let loaded = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":planned_source,"epoch":"1","partition":0,"offset":"1","events":[{
                "revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":"12"}]},
            }],
        }),
    )
    .await;
    let registered = source_entry(&planned_source, &planned_table, false);
    let (code, replay) =
        check_enrollment(address, &auth, &scope(&loaded), &json!([registered])).await;
    assert_eq!(code, 200, "{replay}");
    assert_eq!(
        replay["entries"],
        json!([{"source_id":planned_source,"state":"already_registered"}])
    );
    let (code, other_source) = check_enrollment(
        address,
        &auth,
        &scope(&loaded),
        &json!([source_entry(&source, &planned_table, false)]),
    )
    .await;
    assert_eq!(code, 409, "{other_source}");
    assert_eq!(other_source["error"]["code"], "SOURCE_OWNERSHIP_CONFLICT");
    let (code, reused_id) = check_enrollment(
        address,
        &auth,
        &scope(&loaded),
        &json!([source_entry(&planned_source, &table, false)]),
    )
    .await;
    assert_eq!(code, 409, "{reused_id}");
    assert_eq!(reused_id["error"]["code"], "SOURCE_REGISTRATION_CONFLICT");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_group_of_fresh_sources_cannot_oversubscribe_enrollment_capacity() {
    use rowvane_core::durable::MAX_SOURCES;

    let options = StoreOptions {
        limits: rowvane_core::limits::Limits {
            max_tables: MAX_SOURCES + 1,
            ..Default::default()
        },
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
    let id = |n| format!("ce8c68cf-aa32-4757-9a42-{n:012x}");
    let mut tables = Vec::new();
    let mut sources = Vec::new();
    for index in 0..MAX_SOURCES - 1 {
        let (table, key, source) = (id(index + 1), id(index + 101), id(index + 201));
        tables.push(json!({"table_id":table,"definition":{
            "name":format!("source_table_{index}"),"primary_key_column_id":key,
            "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false}],
        }}));
        sources.push(json!({"source_id":source,"definition":{
            "table_id":table,"mode":"versioned","partitions":1,
        }}));
    }
    write(
        &roots,
        "near-capacity.json",
        &json!({
            "format_version":"2","tables":tables,"sources":sources,"views":[],
        }),
    );
    let applied = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "apply-catalog",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "near-capacity.json",
            ],
        )
        .await,
    );
    assert_eq!(applied["applied"], 2 * (MAX_SOURCES - 1));
    let inventory =
        submit_receipt(run_cli(&roots.0, &["list-sources", "--runtime-dir", "runtime"]).await);
    assert_eq!(inventory["published_commit"], applied["published_commit"]);
    let expected = scope(&inventory);
    let existing = source_entry(&id(201), &id(1), false);
    let first = source_entry(&id(501), &id(401), true);
    let second = source_entry(&id(502), &id(402), true);
    let (code, allowance) =
        check_enrollment(address, &auth, &expected, &json!([existing, first])).await;
    assert_eq!(code, 200, "{allowance}");
    assert_eq!(allowance["entries"][0]["state"], "already_registered");
    assert_eq!(allowance["entries"][1]["state"], "would_register");
    let (code, refused) =
        check_enrollment(address, &auth, &expected, &json!([existing, first, second])).await;
    assert_eq!(code, 507, "{refused}");
    assert_eq!(refused["error"]["code"], "SOURCE_LIMIT");
    let after =
        submit_receipt(run_cli(&roots.0, &["list-sources", "--runtime-dir", "runtime"]).await);
    assert_eq!(scope(&after), expected);
    assert_eq!(after["sources"].as_array().unwrap().len(), MAX_SOURCES - 1);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_enrollment_reports_cold_storage_without_creating_any_state() {
    let options = StoreOptions {
        disk_state: true,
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
    let status_request = format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (_, before) = exchange(address, &status_request).await;
    assert!(
        before["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("disk_backed_base"))
    );
    let entries = json!([source_entry(
        "3a342aa1-6941-45f0-a7cb-20bd69114301",
        "3a342aa1-6941-45f0-a7cb-20bd69114302",
        true,
    )]);
    let (code, refused) = check_enrollment(address, &auth, &scope(&before), &entries).await;
    assert_eq!(code, 400, "{refused}");
    assert_eq!(refused["error"]["code"], "UNSUPPORTED_STORAGE_FORMAT");
    let (_, after) = exchange(address, &status_request).await;
    assert_eq!(scope(&after), scope(&before));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
