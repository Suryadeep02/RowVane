use super::{
    catalog_dependencies::{CLOCK, OWNER, REPORT, STOCK, register_graph},
    *,
};
use serde_json::json;
use std::path::Path;

const COLUMN: &str = "68a682b5-655f-4c45-bc4e-a82d86101230";
const OPERATION: &str = "68a682b5-655f-4c45-bc4e-a82d86101231";
const PRODUCER: &str = "68a682b5-655f-4c45-bc4e-a82d86101232";
const PRIVATE_ROW: &str = "private loaded inventory note";
const PRIVATE_DEFAULT: &str = "private proposed default";

fn column() -> Value {
    json!({
        "operation_id":OPERATION, "table_id":STOCK, "expected_schema_version":"1",
        "column":{"column_id":COLUMN,"name":"review note","type":"text","nullable":false},
        "default":{"type":"text","value":PRIVATE_DEFAULT},
    })
}

async fn get(address: SocketAddr, auth: &str, route: &str) -> Value {
    let (code, reply) = exchange(
        address,
        &format!("GET /api/v1/{route} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(code, 200, "{reply}");
    reply
}

fn cut(status: &Value) -> Value {
    json!({"instance_id":status["instance_id"],"run_id":status["run_id"],"published_commit":status["published_commit"]})
}

async fn check(address: SocketAddr, auth: &str, expected: &Value, request: &Value) -> (u16, Value) {
    let body = json!({"expected":expected,"request":request}).to_string();
    exchange(address, &format!(
        "POST /api/v1/catalog/migrations/check HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    )).await
}

async fn prepare_loaded_graph(address: SocketAddr, auth: &str) {
    register_graph(address, auth).await;
    catalog_fixture_post(
        address,
        auth,
        "producers",
        json!({"producer_id":PRODUCER,"definition":{"label":"join fixture"}}),
    )
    .await;
    catalog_fixture_post(
        address, auth, "transactions", json!({"producer_id":PRODUCER,"sequence":"1","mutations":[
            {"op":"insert","table_id":CLOCK,"row":[{"type":"int64","value":"5"},{"type":"text","value":"lookup"}]},
        ]}),
    ).await;
    catalog_fixture_post(
        address,
        auth,
        "source-batches",
        json!({
            "source_id":OWNER,"epoch":"1","partition":0,"offset":"1","events":[
                {"revision":"1","change":{"op":"upsert","row":[
                    {"type":"int64","value":"5"},{"type":"text","value":PRIVATE_ROW},
                ]}},
            ],
        }),
    )
    .await;
}

async fn migration(root: &Path, command: &str) -> Value {
    submit_receipt(
        run_cli(
            root,
            &[
                command,
                "--runtime-dir",
                "runtime",
                "--request",
                "migration.json",
            ],
        )
        .await,
    )
}

#[tokio::test]
async fn check_add_column_stages_a_loaded_source_schema_and_keeps_the_join_unchanged() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    prepare_loaded_graph(address, &auth).await;
    fs::write(root.join("migration.json"), column().to_string()).unwrap();
    let before = get(address, &auth, "status").await;
    let source_before = get(address, &auth, &format!("sources/{OWNER}/partitions/0")).await;
    let result_before = get(address, &auth, &format!("views/{REPORT}/snapshot")).await;
    assert_eq!(result_before["rows"].as_array().unwrap().len(), 1);
    let persisted = persisted_bytes(&root.join("data"));
    let preview = migration(root, "check-add-column").await;
    assert_eq!(preview["published_commit"], before["published_commit"]);
    assert_eq!(preview["instance_id"], before["instance_id"]);
    assert_eq!(preview["run_id"], before["run_id"]);
    assert_eq!(preview["state"], "would_commit");
    assert_eq!(preview["table_id"], STOCK);
    assert_eq!(preview["operation_id"], OPERATION);
    assert_eq!(preview["proposed_schema_version"], "2");
    assert_eq!(preview["row_count"], "1");
    assert_eq!(
        preview["views"],
        json!([{"view_id":REPORT,"name":"Inventory report","generation":"1"}])
    );
    assert!(preview["receipt_commit"].is_null());
    assert!(
        !preview.to_string().contains(PRIVATE_ROW)
            && !preview.to_string().contains(PRIVATE_DEFAULT)
    );
    assert_eq!(
        get(address, &auth, "status").await["event_cursor"],
        before["event_cursor"]
    );
    let source_preview = get(address, &auth, &format!("sources/{OWNER}/partitions/0")).await;
    assert_eq!(source_before["high_water"], source_preview["high_water"]);
    assert_eq!(
        source_before["latest_receipt"],
        source_preview["latest_receipt"]
    );
    assert_eq!(persisted_bytes(&root.join("data")), persisted);

    let applied = migration(root, "add-column").await;
    assert_eq!(
        applied["receipt"]["schema_version"],
        preview["proposed_schema_version"]
    );
    assert_eq!(applied["receipt"]["operation_id"], OPERATION);
    let rows = submit_receipt(
        run_cli(
            root,
            &[
                "inspect-table",
                "--runtime-dir",
                "runtime",
                "--table",
                STOCK,
            ],
        )
        .await,
    );
    assert_eq!(rows["schema_version"], "2");
    assert_eq!(
        rows["rows"][0][2],
        json!({"type":"text","value":PRIVATE_DEFAULT})
    );
    let result_after = get(address, &auth, &format!("views/{REPORT}/snapshot")).await;
    assert_eq!(result_after["rows"], result_before["rows"]);
    assert_eq!(result_after["generation"], "1");
    let prior = migration(root, "check-add-column").await;
    assert_eq!(prior["state"], "already_committed");
    assert_eq!(prior["receipt_commit"], applied["receipt"]["commit"]);
    assert_eq!(prior["proposed_schema_version"], "2");
    let replay = migration(root, "add-column").await;
    assert_eq!(replay["receipt"], applied["receipt"]);
    assert_eq!(replay["replayed_receipt"], true);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn check_add_column_rejects_other_cuts_and_uses_the_writer_conflict_rules() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    register_graph(address, &auth).await;
    let original = cut(&get(address, &auth, "status").await);
    let request = column();
    assert_eq!(check(address, "", &original, &request).await.0, 401);

    let mut retired = original.clone();
    retired["run_id"] = json!(OPERATION);
    let (status, error) = check(address, &auth, &retired, &request).await;
    assert_eq!(status, 409);
    assert_eq!(error["error"]["code"], "SCHEMA_MIGRATION_CHECK_CUT_CHANGED");

    let mut invalid = request.clone();
    invalid["default"] = json!({"type":"bool","value":true});
    let (status, error) = check(address, &auth, &original, &invalid).await;
    assert!((400..500).contains(&status));
    assert_eq!(error["error"]["code"], "INVALID_COLUMN_DEFAULT");

    let mut invalid = request.clone();
    invalid["column"]["name"] = json!("id");
    let (status, error) = check(address, &auth, &original, &invalid).await;
    assert!((400..500).contains(&status));
    assert_eq!(error["error"]["code"], "DUPLICATE_COLUMN");

    let initial = catalog_fixture_post(address, &auth, "catalog/migrations", request.clone()).await;
    let (status, error) = check(address, &auth, &original, &request).await;
    assert_eq!(status, 409);
    assert_eq!(error["error"]["code"], "SCHEMA_MIGRATION_CHECK_CUT_CHANGED");

    let current = cut(&get(address, &auth, "status").await);
    let mut conflict = request.clone();
    conflict["default"]["value"] = json!("a different default for the same UUID");
    let (_, error) = check(address, &auth, &current, &conflict).await;
    assert_eq!(error["error"]["code"], "MIGRATION_CONFLICT");

    let mut next = request.clone();
    next["operation_id"] = json!(PRODUCER);
    let (_, error) = check(address, &auth, &current, &next).await;
    assert_eq!(error["error"]["code"], "SCHEMA_VERSION_STALE");
    next["expected_schema_version"] = json!("2");
    let (_, error) = check(address, &auth, &current, &next).await;
    assert_eq!(error["error"]["code"], "CATALOG_CONFLICT");
    next["column"]["column_id"] = json!(OPERATION);
    next["column"]["name"] = json!("second new column");
    catalog_fixture_post(address, &auth, "catalog/migrations", next).await;

    let latest = cut(&get(address, &auth, "status").await);
    let (status, retained) = check(address, &auth, &latest, &request).await;
    assert_eq!(status, 200);
    assert_eq!(retained["published_commit"], latest["published_commit"]);
    assert_eq!(retained["state"], "already_committed");
    assert_eq!(retained["receipt_commit"], initial["commit_id"]);
    assert_eq!(retained["proposed_schema_version"], "2");
    assert!(retained["staged_bytes_estimate"].is_null());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn check_add_column_limits_widening_without_reducing_the_writer_budget() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    register_graph(address, &auth).await;
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({"producer_id":PRODUCER,"definition":{"label":"budget fixture"}}),
    )
    .await;
    for sequence in 1..=2 {
        let start = (sequence - 1) * 1_000;
        let mutations: Vec<_> = (start..start + 1_000).map(|id| json!({
            "op":"insert","table_id":CLOCK,"row":[{"type":"int64","value":id.to_string()},{"type":"text","value":"small"}],
        })).collect();
        catalog_fixture_post(
            address,
            &auth,
            "transactions",
            json!({
                "producer_id":PRODUCER,"sequence":sequence.to_string(),"mutations":mutations,
            }),
        )
        .await;
    }
    let current = cut(&get(address, &auth, "status").await);
    let mut addition = column();
    addition["table_id"] = json!(CLOCK);
    addition["default"]["value"] = json!("x".repeat(12_000));
    let (status, report) = check(address, &auth, &current, &addition).await;
    assert_eq!(status, 413);
    assert_eq!(report["error"]["code"], "SCHEMA_MIGRATION_CHECK_LIMIT");
    assert_eq!(cut(&get(address, &auth, "status").await), current);
    let wrote = catalog_fixture_post(address, &auth, "catalog/migrations", addition.clone()).await;
    let after = cut(&get(address, &auth, "status").await);
    let (status, retained) = check(address, &auth, &after, &addition).await;
    assert_eq!(status, 200);
    assert_eq!(retained["state"], "already_committed");
    assert_eq!(retained["receipt_commit"], wrote["commit_id"]);
    assert_eq!(retained["row_count"], "2000");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn disk_workspace_does_not_advertise_or_stage_column_checks() {
    let options = StoreOptions {
        disk_state: true,
        ..Default::default()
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
    let status = get(address, &auth, "status").await;
    let capabilities = status["capabilities"].as_array().unwrap();
    assert!(!capabilities.contains(&json!("additive_schema_migration")));
    assert!(!capabilities.contains(&json!("schema_migration_check")));
    let (status, report) = check(address, &auth, &cut(&status), &column()).await;
    assert!((400..500).contains(&status));
    assert_eq!(report["error"]["code"], "UNSUPPORTED_STORAGE_FORMAT");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
