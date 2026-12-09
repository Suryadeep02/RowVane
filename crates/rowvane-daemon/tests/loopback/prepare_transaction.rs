use super::*;
use serde_json::json;
use std::{os::unix::fs::PermissionsExt, path::Path, process::Output};

const TABLE_NAME: &str = "Inventory stock";
const LARGE: &str = "9007199254740993";
const PRICE: &str = "9007199254740993.20";
const MIN_MICROS: &str = "-9223372036854775808";

fn id(n: u32) -> String {
    format!("49a2710f-f51c-49ee-8770-804c{n:08x}")
}

fn cell(kind: &str, value: impl serde::Serialize) -> Value {
    json!({"type":kind, "value":value})
}

async fn get(address: SocketAddr, auth: &str, path: &str) -> Value {
    let (code, reply) = exchange(
        address,
        &format!("GET /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(code, 200, "{reply}");
    reply
}

async fn prepare(root: &Path, output: &str) -> Output {
    run_cli(
        root,
        &[
            "prepare-transaction",
            "--runtime-dir",
            "runtime",
            "--input",
            "named.json",
            "--output",
            output,
        ],
    )
    .await
}

fn input(root: &Path, value: &Value) {
    fs::write(root.join("named.json"), value.to_string()).unwrap();
}

fn refused(output: Output, code: &str) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && output.stdout.is_empty() && stderr.contains(code),
        "{stderr}"
    );
    assert!(!stderr.contains("private-value"));
}

async fn relay_session(root: &Path) -> (tokio::net::TcpListener, PathBuf, Vec<u8>) {
    let path = root.join("runtime/session.json");
    let original = fs::read(&path).unwrap();
    let mut selected: Value = serde_json::from_slice(&original).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    selected["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&path, selected.to_string()).unwrap();
    (listener, path, original)
}

async fn stock_catalog(address: SocketAddr, auth: &str) {
    catalog_fixture_post(
        address,
        auth,
        "catalog/tables",
        json!({
            "table_id":id(1),
            "definition":{"name":TABLE_NAME,"primary_key_column_id":id(2),"columns":[
                {"column_id":id(2),"name":"Stock code","type":"text","nullable":false},
                {"column_id":id(3),"name":"Units","type":"int64","nullable":false},
                {"column_id":id(4),"name":"Price","type":"decimal(21,2)","nullable":true},
                {"column_id":id(5),"name":"Received at","type":"timestamp_utc","nullable":true},
                {"column_id":id(6),"name":"Active","type":"bool","nullable":false},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        auth,
        "catalog/views",
        json!({
            "view_id":id(7),"name":"Stock report",
            "sql":"SELECT \"Stock code\", \"Units\", \"Price\", \"Received at\", \"Active\" FROM \"Inventory stock\"",
        }),
    )
    .await;
}

async fn add_comment(address: SocketAddr, auth: &str) -> Value {
    catalog_fixture_post(
        address,
        auth,
        "catalog/migrations",
        json!({
            "operation_id":id(8),"table_id":id(1),"expected_schema_version":"1",
            "column":{"column_id":id(9),"name":"Comment","type":"text","nullable":true},
        }),
    )
    .await
}

fn named_rows() -> Value {
    json!({"format_version":"1","mutations":[
        {"op":"upsert","table":TABLE_NAME,"row":{
            "Units":LARGE,"Price":PRICE,"Active":true,
            "Comment":null,"Stock code":"0012","Received at":MIN_MICROS,
        }},
        {"op":"delete","table":TABLE_NAME,"key":"old"},
        {"op":"insert","table":TABLE_NAME,"row":{
            "Active":false,"Stock code":"0024","Comment":"back room",
            "Received at":null,"Price":null,"Units":"0",
        }},
    ]})
}

#[tokio::test]
async fn prepare_transaction_resolves_migrated_columns_and_submits_the_same_request() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    stock_catalog(address, &auth).await;
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({"producer_id":id(10),"definition":{"label":"catalog fixture"}}),
    )
    .await;
    let seed: Vec<_> = ["0012", "old"]
        .map(|key| {
            json!({"op":"insert","table_id":id(1),"row":[
                cell("text",key),cell("int64","1"),cell("decimal(21,2)","1.50"),
                cell("timestamp_utc","5"),cell("bool",false),
            ]})
        })
        .into();
    catalog_fixture_post(
        address,
        &auth,
        "transactions",
        json!({"producer_id":id(10),"sequence":"1","mutations":seed}),
    )
    .await;
    let migrated = add_comment(address, &auth).await;
    let before = get(address, &auth, "status").await;
    let engine = root.join("data");
    let engine_before = persisted_bytes(&engine);
    input(root, &named_rows());
    let prepared = submit_receipt(prepare(root, "batch.json").await);
    assert_eq!(prepared["instance_id"], before["instance_id"]);
    assert_eq!(prepared["run_id"], before["run_id"]);
    assert_eq!(prepared["published_commit"], migrated["published_commit"]);
    assert_eq!(prepared["operation_count"], "3");
    assert!(!prepared.to_string().contains("back room"));
    let batch_path = root.join("batch.json");
    assert_eq!(
        batch_path.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    let batch: Value = serde_json::from_slice(&fs::read(&batch_path).unwrap()).unwrap();
    assert!(batch.get("expected_commit").is_none());
    assert_eq!(batch["schema_versions"], json!({id(1):"2"}));
    assert_eq!(
        batch["mutations"][0],
        json!({"op":"upsert","table_id":id(1),"row":[
            cell("text","0012"),cell("int64",LARGE),cell("decimal(21,2)",PRICE),
            cell("timestamp_utc",MIN_MICROS),cell("bool",true),cell("text",json!(null)),
        ]}),
    );
    assert_eq!(
        batch["mutations"][1],
        json!({"op":"delete","table_id":id(1),"key":cell("text","old")}),
    );
    assert_eq!(batch["mutations"][2]["op"], "insert");
    assert_eq!(
        batch["mutations"][2]["row"][2],
        cell("decimal(21,2)", json!(null))
    );
    assert_eq!(
        batch["mutations"][2]["row"][3],
        cell("timestamp_utc", json!(null))
    );
    assert_eq!(
        get(address, &auth, "status").await["published_commit"],
        before["published_commit"]
    );
    assert_eq!(
        get(address, &auth, "status").await["event_cursor"],
        before["event_cursor"]
    );
    assert_eq!(persisted_bytes(&engine), engine_before);
    assert!(!root.join("client").exists());

    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("client"))
        .unwrap();
    submit_receipt(run_client(root, "register-client", false).await);
    let checked = submit_receipt(run_client(root, "check-transaction", true).await);
    assert_eq!(checked["state"], "would_commit");
    assert_eq!(checked["request_sha256"], prepared["request_sha256"]);
    let (listener, path, original_session) = relay_session(root).await;
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/transactions ",
        true,
    ));
    assert!(!run_submit(root, true).await.status.success());
    let committed = relay.await.unwrap().unwrap();
    fs::write(&path, original_session).unwrap();
    assert_eq!(committed["receipt"]["changed_key_count"], "3");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    fs::rename(&batch_path, root.join("prepared-before-restart.json")).unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let receipt = submit_receipt(run_submit(root, false).await);
    assert_eq!(receipt["receipt"], committed["receipt"]);
    assert_eq!(receipt["request_sha256"], prepared["request_sha256"]);
    assert_eq!(receipt["receipt"]["changed_key_count"], "3");
    let view = get(address, &auth, &format!("views/{}/snapshot", id(7))).await;
    assert_eq!(view["published_commit"], receipt["receipt"]["commit"]);
    assert_eq!(view["rows"].as_array().unwrap().len(), 2);
    let row = |key: &str| {
        view["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["values"][0]["value"] == key)
    };
    assert!(row("old").is_none());
    assert_eq!(row("0012").unwrap()["values"][1]["value"], LARGE);
    assert_eq!(row("0012").unwrap()["values"][2]["value"], PRICE);
    assert_eq!(row("0012").unwrap()["values"][3]["value"], MIN_MICROS);
    assert_eq!(row("0024").unwrap()["values"][1]["value"], "0");
    assert!(row("0024").unwrap()["values"][2]["value"].is_null());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepare_transaction_refuses_inexact_named_rows_without_saving_or_exposing_values() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    stock_catalog(address, &auth).await;
    add_comment(address, &auth).await;
    let before = get(address, &auth, "status").await;
    let before_engine = persisted_bytes(&root.join("data"));
    let original = named_rows();
    for (column, bad) in [
        ("Stock code", json!(null)),
        ("Units", json!(9007199254740993u64)),
        ("Units", json!("9223372036854775808")),
        ("Units", json!("01")),
        ("Units", json!("private-value")),
        ("Price", json!("9007199254740993.2")),
        ("Price", json!("10000000000000000000.00")),
        ("Received at", json!("-9223372036854775809")),
        ("Received at", json!("2026-12-10T12:00:00Z")),
        ("Active", json!("true")),
        ("Comment", json!(false)),
        ("Comment", json!("x".repeat(16_385))),
    ] {
        let mut invalid = original.clone();
        invalid["mutations"][0]["row"][column] = bad;
        input(root, &invalid);
        let output = prepare(root, "invalid.json").await;
        assert!(String::from_utf8_lossy(&output.stderr).contains(column));
        refused(output, "TRANSACTION_PREPARATION_VALUE");
        assert!(!root.join("invalid.json").exists());
    }
    let mut missing = original.clone();
    missing["mutations"][0]["row"]
        .as_object_mut()
        .unwrap()
        .remove("Comment");
    input(root, &missing);
    refused(
        prepare(root, "invalid.json").await,
        "missing column \"Comment\"",
    );
    let mut extra = original.clone();
    extra["mutations"][0]["row"]["private-value"] = json!("ignored?");
    input(root, &extra);
    refused(
        prepare(root, "invalid.json").await,
        "contains an unknown column",
    );
    let mut unknown_table = original.clone();
    unknown_table["mutations"][1]["table"] = json!("inventory stock");
    input(root, &unknown_table);
    refused(prepare(root, "invalid.json").await, "TABLE_NAME_NOT_FOUND");
    let mut invalid_key = original.clone();
    invalid_key["mutations"][1]["key"] = json!({"Stock code":"old"});
    input(root, &invalid_key);
    refused(
        prepare(root, "invalid.json").await,
        "TRANSACTION_PREPARATION_VALUE",
    );

    for document in [
        r#"{"format_version":"1","format_version":"1","mutations":[]}"#,
        r#"{"format_version":"1","mutations":[{"op":"upsert","table":"Inventory stock","row":{"Units":"1","Units":"2"}}]}"#,
        r#"{"format_version":"1","mutations":[{"op":"delete","table":"Inventory stock","key":"old","row":{}}]}"#,
        r#"{"format_version":"1","mutations":[{"op":"insert","table":"Inventory stock","row":{},"key":"old"}]}"#,
        r#"{"format_version":"1","expected_commit":"03","mutations":[]}"#,
    ] {
        fs::write(root.join("named.json"), document).unwrap();
        refused(prepare(root, "invalid.json").await, "INVALID_BODY");
    }
    let mut future = original.clone();
    future["format_version"] = json!("2");
    input(root, &future);
    refused(
        prepare(root, "invalid.json").await,
        "TRANSACTION_PREPARATION_FORMAT",
    );
    assert!(!root.join("invalid.json").exists());
    assert!(!root.join("client").exists());
    assert_eq!(
        get(address, &auth, "status").await["published_commit"],
        before["published_commit"]
    );
    assert_eq!(persisted_bytes(&root.join("data")), before_engine);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepare_transaction_preserves_explicit_cut_and_refuses_wrong_ownership_or_destination() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    stock_catalog(address, &auth).await;
    let migrated = add_comment(address, &auth).await;
    let mut document = named_rows();
    document["expected_commit"] = migrated["published_commit"].clone();
    input(root, &document);
    let before = get(address, &auth, "status").await;
    let runtime_before = persisted_bytes(&root.join("runtime"));
    let prepared = submit_receipt(prepare(root, "batch.json").await);
    assert_eq!(prepared["published_commit"], migrated["published_commit"]);
    let output = root.join("batch.json");
    let original = fs::read(&output).unwrap();
    let batch: Value = serde_json::from_slice(&original).unwrap();
    assert_eq!(batch["expected_commit"], document["expected_commit"]);
    refused(
        prepare(root, "batch.json").await,
        "TRANSACTION_PREPARATION_PATH",
    );
    refused(
        prepare(root, "runtime/new.json").await,
        "TRANSACTION_PREPARATION_PATH",
    );
    std::os::unix::fs::symlink(&output, root.join("linked.json")).unwrap();
    refused(
        prepare(root, "linked.json").await,
        "TRANSACTION_PREPARATION_PATH",
    );
    assert_eq!(fs::read(&output).unwrap(), original);
    assert_eq!(persisted_bytes(&root.join("runtime")), runtime_before);

    let source = catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({"source_id":id(11),"definition":{"table_id":id(1),"mode":"versioned","partitions":1}}),
    )
    .await;
    assert_ne!(source["published_commit"], before["published_commit"]);
    refused(prepare(root, "stale.json").await, "CONFLICT");
    document["expected_commit"] = source["published_commit"].clone();
    input(root, &document);
    refused(prepare(root, "owned.json").await, "SOURCE_OWNS_TABLE");
    assert!(!root.join("stale.json").exists());
    assert!(!root.join("owned.json").exists());
    assert!(!root.join("client").exists());
    assert_eq!(
        get(address, &auth, "status").await["published_commit"],
        source["published_commit"]
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepare_transaction_leaves_older_schema_requests_guarded_after_migration() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    stock_catalog(address, &auth).await;
    let mut document = named_rows();
    for index in [0, 2] {
        document["mutations"][index]["row"]
            .as_object_mut()
            .unwrap()
            .remove("Comment");
    }
    input(root, &document);
    submit_receipt(prepare(root, "batch.json").await);
    let old = fs::read(root.join("batch.json")).unwrap();
    let batch: Value = serde_json::from_slice(&old).unwrap();
    assert_eq!(batch["schema_versions"], json!({id(1):"1"}));
    add_comment(address, &auth).await;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("client"))
        .unwrap();
    submit_receipt(run_client(root, "register-client", false).await);
    let before = get(address, &auth, "status").await;
    let client_before = persisted_bytes(&root.join("client"));
    refused(
        run_client(root, "check-transaction", true).await,
        "SCHEMA_VERSION_STALE",
    );
    assert_eq!(persisted_bytes(&root.join("client")), client_before);
    refused(run_submit(root, true).await, "SCHEMA_VERSION_STALE");
    assert_eq!(
        get(address, &auth, "status").await["published_commit"],
        before["published_commit"]
    );
    assert_eq!(fs::read(root.join("batch.json")).unwrap(), old);
    input(root, &named_rows());
    let updated = submit_receipt(prepare(root, "fresh.json").await);
    let checked = submit_receipt(
        run_cli(
            root,
            &[
                "check-transaction",
                "--runtime-dir",
                "runtime",
                "--client-dir",
                "client",
                "--request",
                "fresh.json",
            ],
        )
        .await,
    );
    assert_eq!(checked["request_sha256"], updated["request_sha256"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepare_transaction_checks_catalog_and_source_inventory_at_the_same_live_cut() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    stock_catalog(address, &auth).await;
    add_comment(address, &auth).await;
    input(root, &named_rows());
    let ownership = json!({"source_id":id(11),"definition":{"table_id":id(1),"mode":"versioned","partitions":1}}).to_string();
    let change = format!(
        "POST /api/v1/sources HTTP/1.1\r\nHost: {address}\r\n{auth}Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{ownership}",
        ownership.len()
    );
    let (listener, path, original) = relay_session(root).await;
    let relay = tokio::spawn(relay_manifest_reads(
        listener,
        address,
        2,
        true,
        None,
        vec![change],
    ));
    refused(prepare(root, "owned.json").await, "SOURCE_OWNS_TABLE");
    relay.await.unwrap();
    fs::write(&path, &original).unwrap();
    assert!(!root.join("owned.json").exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepare_transaction_refuses_output_after_the_checked_session_retires() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    stock_catalog(address, &auth).await;
    add_comment(address, &auth).await;
    input(root, &named_rows());
    let (listener, path, original) = relay_session(root).await;
    let relay = tokio::spawn(async move {
        timeout(std::time::Duration::from_secs(5), async {
            for route in ["status", "catalog", "sources"] {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, first, forwarded) = relay_request(stream, address).await;
                assert_eq!(first, format!("GET /api/v1/{route} HTTP/1.1\r\n"));
                let (code, reply) = exchange_text(address, &forwarded).await;
                assert_eq!(code, 200);
                if route == "sources" {
                    let replacement = path.with_file_name("next");
                    fs::copy(&path, &replacement).unwrap();
                    fs::write(&replacement, &original).unwrap();
                    fs::rename(replacement, &path).unwrap();
                }
                relay_reply(stream, code, &reply).await;
            }
        })
        .await
        .unwrap();
    });
    refused(prepare(root, "retired.json").await, "WORKSPACE_CHANGED");
    relay.await.unwrap();
    assert!(!root.join("retired.json").exists());
    assert!(fs::read_dir(root).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".rowvane-export-")
    }));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepare_transaction_bounds_named_input_and_generated_transaction_before_publication() {
    const BODY_LIMIT: usize = 1_048_576;
    const ROWS: usize = 64;
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    stock_catalog(address, &auth).await;
    add_comment(address, &auth).await;
    let before = get(address, &auth, "status").await;
    let ops_limit = before["limits"]["max_batch_ops"]
        .as_str()
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let deletes: Vec<_> = (0..=ops_limit)
        .map(|key| json!({"op":"delete","table":TABLE_NAME,"key":key.to_string()}))
        .collect();
    input(root, &json!({"format_version":"1","mutations":deletes}));
    refused(prepare(root, "too-many.json").await, "BATCH_LIMIT");
    let mut raw = br#"{"format_version":"1","mutations":[]}"#.to_vec();
    raw.resize(BODY_LIMIT + 1, b' ');
    fs::write(root.join("named.json"), raw).unwrap();
    refused(prepare(root, "too-large-input.json").await, "CLIENT_INPUT");

    let rows: Vec<_> = (0..ROWS)
        .map(|key| {
            json!({"op":"insert","table_id":id(1),"row":[
                cell("text",key.to_string()),cell("int64","0"),cell("decimal(21,2)",json!(null)),
                cell("timestamp_utc",json!(null)),cell("bool",true),cell("text",""),
            ]})
        })
        .collect();
    let mut typed = json!({"mutations":rows,"schema_versions":{id(1):"2"}});
    let empty_typed_bytes = typed.to_string().len();
    // Each refusing file fits on disk. Only one of them also fits the submit wire.
    for (name, target, should_fit) in [
        ("too-wide.json", BODY_LIMIT - 12, false),
        ("too-wide-to-check.json", BODY_LIMIT - 150, false),
        ("fits.json", BODY_LIMIT - 320, true),
    ] {
        let added = target - empty_typed_bytes;
        let named: Vec<_> = (0..ROWS)
            .map(|index| {
                let fill = "x".repeat(added / ROWS + usize::from(index < added % ROWS));
                typed["mutations"][index]["row"][5]["value"] = json!(&fill);
                json!({"op":"insert","table":TABLE_NAME,"row":{
                    "Stock code":index.to_string(),"Units":"0","Price":null,"Received at":null,
                    "Active":true,"Comment":fill,
                }})
            })
            .collect();
        let source = json!({"format_version":"1","mutations":named}).to_string();
        assert!(source.len() < BODY_LIMIT);
        assert_eq!(typed.to_string().len(), target);
        fs::write(root.join("named.json"), source).unwrap();
        let output = prepare(root, name).await;
        if should_fit {
            assert_eq!(submit_receipt(output)["operation_count"], ROWS.to_string());
            assert_eq!(
                fs::metadata(root.join(name)).unwrap().len(),
                (target + 1) as u64
            );
        } else {
            refused(output, "BODY_LIMIT");
            assert!(!root.join(name).exists());
        }
    }
    assert!(!root.join("too-many.json").exists());
    assert!(!root.join("too-large-input.json").exists());
    assert_eq!(
        get(address, &auth, "status").await["published_commit"],
        before["published_commit"]
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepare_transaction_binds_multiple_tables_for_one_managed_write() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    stock_catalog(address, &auth).await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":id(12),"definition":{"name":"Stock flags","primary_key_column_id":id(13),
                "columns":[
                    {"column_id":id(13),"name":"Case ID","type":"int64","nullable":false},
                    {"column_id":id(14),"name":"Flag","type":"text","nullable":true},
                ]},
        }),
    )
    .await;
    add_comment(address, &auth).await;
    let mut mixed = named_rows();
    mixed["mutations"].as_array_mut().unwrap().extend([
        json!({"op":"insert","table":"Stock flags","row":{"Flag":"needs review","Case ID":LARGE}}),
        json!({"op":"delete","table":"Stock flags","key":"9223372036854775807"}),
    ]);
    input(root, &mixed);
    let prepared = submit_receipt(prepare(root, "batch.json").await);
    let request: Value =
        serde_json::from_slice(&fs::read(root.join("batch.json")).unwrap()).unwrap();
    assert_eq!(request["schema_versions"], json!({id(1):"2",id(12):"1"}));
    assert_eq!(
        request["mutations"][4],
        json!({"op":"delete","table_id":id(12),"key":cell("int64","9223372036854775807")}),
    );
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("client"))
        .unwrap();
    let producer = submit_receipt(
        run_cli(
            root,
            &[
                "register-client",
                "--runtime-dir",
                "runtime",
                "--client-dir",
                "client",
                "--slot",
                "7",
                "--generation",
                "1",
            ],
        )
        .await,
    );
    assert_eq!(producer["key"], json!({"slot":7,"generation":"1"}));
    let checked = submit_receipt(run_client(root, "check-transaction", true).await);
    assert_eq!(checked["request_sha256"], prepared["request_sha256"]);
    let receipt = submit_receipt(run_submit(root, true).await);
    assert_eq!(receipt["request_sha256"], prepared["request_sha256"]);
    assert_eq!(receipt["key"], producer["key"]);
    assert_eq!(receipt["receipt"]["operation_count"], "5");
    assert_eq!(receipt["receipt"]["changed_key_count"], "3");
    let fresh = get(address, &auth, "status").await;
    assert_eq!(fresh["published_commit"], receipt["receipt"]["commit"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepare_transaction_keeps_the_preflight_operation_bound_with_a_larger_writer_limit() {
    let options = StoreOptions {
        limits: rowvane_core::limits::Limits {
            max_batch_ops: 1500,
            ..rowvane_core::limits::Limits::default()
        },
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
    stock_catalog(address, &auth).await;
    let before = get(address, &auth, "status").await;
    assert_eq!(before["limits"]["max_batch_ops"], "1500");
    let mut deletes: Vec<_> = (0..1001)
        .map(|key| json!({"op":"delete","table":TABLE_NAME,"key":key.to_string()}))
        .collect();
    input(root, &json!({"format_version":"1","mutations":deletes}));
    refused(prepare(root, "too-many.json").await, "BATCH_LIMIT");
    assert!(!root.join("too-many.json").exists());
    deletes.pop();
    input(root, &json!({"format_version":"1","mutations":deletes}));
    let prepared = submit_receipt(prepare(root, "batch.json").await);
    assert_eq!(prepared["operation_count"], "1000");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("client"))
        .unwrap();
    submit_receipt(run_client(root, "register-client", false).await);
    let checked = submit_receipt(run_client(root, "check-transaction", true).await);
    assert_eq!(checked["operation_count"], "1000");
    assert_eq!(checked["request_sha256"], prepared["request_sha256"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
