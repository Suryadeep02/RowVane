use super::*;
use serde_json::json;
use std::{path::Path, process::Output, time::Duration};

pub(super) const STOCK: &str = "6c574d76-6204-4d38-8a41-265caafd4110";
pub(super) const CLOCK: &str = "6c574d76-6204-4d38-8a41-265caafd4111";
const ALTERNATE: &str = "6c574d76-6204-4d38-8a41-265caafd4112";
pub(super) const REPORT: &str = "6c574d76-6204-4d38-8a41-265caafd4113";
pub(super) const OWNER: &str = "6c574d76-6204-4d38-8a41-265caafd4114";

pub(super) async fn register_graph(address: SocketAddr, auth: &str) -> Value {
    for (id, name) in [
        (STOCK, "Inventory stock"),
        (CLOCK, "store_clock"),
        (ALTERNATE, "warehouse"),
    ] {
        catalog_fixture_post(
            address, auth, "catalog/tables", json!({
                "table_id":id,"definition":{"name":name,
                    "primary_key_column_id":"6c574d76-6204-4d38-8a41-265caafd4116",
                    "columns":[
                        {"column_id":"6c574d76-6204-4d38-8a41-265caafd4116","name":"id","type":"int64","nullable":false},
                        {"column_id":"6c574d76-6204-4d38-8a41-265caafd4117","name":"note","type":"text","nullable":true},
                    ]},
            }),
        ).await;
    }
    catalog_fixture_post(
        address, auth, "sources",
        json!({"source_id":OWNER,"definition":{"table_id":STOCK,"mode":"versioned","partitions":2}}),
    ).await;
    catalog_fixture_post(
        address, auth, "catalog/views",
        json!({"view_id":REPORT,"name":"Inventory report",
            "sql":"SELECT s.id, s.note FROM \"Inventory stock\" s INNER JOIN store_clock c ON s.id = c.id"}),
    ).await
}

async fn describe(root: &Path, command: &str, flag: &str, target: &str) -> Value {
    submit_receipt(run_cli(root, &[command, "--runtime-dir", "runtime", flag, target]).await)
}

fn refused(output: Output, code: &str) {
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && output.stdout.is_empty() && error.contains(code),
        "{error}",
    );
}

async fn inspect(address: SocketAddr, auth: &str, document: &Value) -> (u16, Value) {
    let body = document.to_string();
    exchange(
        address,
        &format!(
            "POST /api/v1/catalog/dependencies HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        ),
    ).await
}

fn expected(commit: &Value) -> Value {
    json!({"instance_id":commit["instance_id"],"run_id":commit["run_id"],"published_commit":commit["published_commit"]})
}

fn target(table: &str) -> Value {
    json!({"kind":"table","selector":{"by":"id","id":table}})
}

#[tokio::test]
async fn catalog_dependencies_tracks_replacement_and_effective_schema_with_one_cut() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let registered = register_graph(address, &auth).await;
    let engine = root.join("data");
    let before = persisted_bytes(&engine);
    let view = json!({"view_id":REPORT,"name":"Inventory report","generation":"1"});
    let stock = json!({"table_id":STOCK,"name":"Inventory stock","schema_version":"1",
        "source":{"source_id":OWNER,"mode":"versioned","partitions":2}});
    let clock = json!({"table_id":CLOCK,"name":"store_clock","schema_version":"1","source":null});
    let report = describe(root, "describe-view", "--view", REPORT).await;
    assert_eq!(report["kind"], "view");
    assert_eq!(report["published_commit"], registered["published_commit"]);
    assert_eq!(report["view"], view);
    assert_eq!(report["tables"], json!([stock, clock]));
    assert!(!report.to_string().contains("SELECT "));

    let first = describe(root, "describe-table", "--table-name", "Inventory stock").await;
    assert_eq!(first["kind"], "table");
    assert_eq!(first["table"], stock);
    assert_eq!(first["views"], json!([view]));
    assert_eq!(first["published_commit"], report["published_commit"]);
    let second = describe(root, "describe-table", "--table", CLOCK).await;
    assert_eq!(second["table"], clock);
    assert_eq!(second["views"], first["views"]);
    let empty = describe(root, "describe-table", "--table", ALTERNATE).await;
    assert_eq!(empty["views"], json!([]));
    assert_eq!(empty["table"]["source"], Value::Null);
    assert_eq!(persisted_bytes(&engine), before);

    let replacement = catalog_fixture_post(
        address,
        &auth,
        "catalog/view-replacements",
        json!({"view_id":REPORT,"operation_id":"6c574d76-6204-4d38-8a41-265caafd4118",
            "expected_commit":registered["published_commit"],"expected_generation":"1",
            "sql":"SELECT c.id FROM store_clock c INNER JOIN warehouse w ON c.id = w.id"}),
    )
    .await;
    assert_eq!(replacement["generation"], "2");
    let old = describe(root, "describe-table", "--table", STOCK).await;
    assert_eq!(old["published_commit"], replacement["published_commit"]);
    assert_eq!(old["table"]["source"], stock["source"]);
    assert_eq!(old["views"], json!([]));
    let moved = describe(root, "describe-table", "--table", ALTERNATE).await;
    assert_eq!(moved["views"][0]["generation"], "2");
    assert_eq!(moved["views"][0]["view_id"], REPORT);

    let migrated = catalog_fixture_post(
        address, &auth, "catalog/migrations", json!({
            "table_id":CLOCK,"operation_id":"6c574d76-6204-4d38-8a41-265caafd4119",
            "expected_schema_version":"1",
            "column":{"column_id":"6c574d76-6204-4d38-8a41-265caafd4120","name":"confirmed","type":"bool","nullable":true},
        }),
    ).await;
    let updated = describe(root, "describe-view", "--view-name", "Inventory report").await;
    assert_eq!(updated["published_commit"], migrated["published_commit"]);
    assert_eq!(updated["view"]["generation"], "2");
    assert_eq!(updated["tables"][0]["table_id"], CLOCK);
    assert_eq!(updated["tables"][0]["schema_version"], "2");
    assert_eq!(updated["tables"][1]["table_id"], ALTERNATE);
    assert_eq!(updated["tables"][1]["schema_version"], "1");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_dependencies_requires_bearer_exact_cut_and_known_target() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let registration = register_graph(address, &auth).await;
    let before = persisted_bytes(&root.join("data"));
    let request = json!({"expected":expected(&registration),"target":target(STOCK)});
    assert_eq!(inspect(address, "", &request).await.0, 401);
    let (code, reply) = inspect(address, &auth, &request).await;
    assert_eq!(code, 200, "{reply}");
    assert_eq!(expected(&reply), request["expected"]);
    assert_eq!(reply["table"]["source"]["source_id"], OWNER);
    for key in ["rows", "sql", "definition", "high_water", "authority_epoch"] {
        assert!(reply.get(key).is_none());
        assert!(!reply.to_string().contains(&format!("\"{key}\"")));
    }
    let mut other_run = request.clone();
    other_run["expected"]["run_id"] = json!("6c574d76-6204-4d38-8a41-265caafd4121");
    let mut older_cut = request.clone();
    older_cut["expected"]["published_commit"] = json!("1");
    for wrong in [other_run, older_cut] {
        let (code, shifted) = inspect(address, &auth, &wrong).await;
        assert_eq!(code, 409, "{shifted}");
        assert_eq!(shifted["error"]["code"], "CATALOG_DEPENDENCIES_CUT_CHANGED");
        assert!(shifted.get("table").is_none());
    }
    let mut missing = request.clone();
    missing["target"] = target("6c574d76-6204-4d38-8a41-265caafd4122");
    let (code, absent) = inspect(address, &auth, &missing).await;
    assert_eq!(code, 404);
    assert_eq!(absent["error"]["code"], "TABLE_NOT_FOUND");
    missing["target"] = json!({"kind":"view","selector":{"by":"name","name":"Missing view"}});
    let (code, absent) = inspect(address, &auth, &missing).await;
    assert_eq!(code, 404);
    assert_eq!(absent["error"]["code"], "VIEW_NOT_FOUND");
    let mut malformed = request;
    malformed["target"]["selector"]["name"] = json!("ambiguous");
    let (code, rejected) = inspect(address, &auth, &malformed).await;
    assert_eq!(code, 400);
    assert_eq!(rejected["error"]["code"], "INVALID_BODY");
    assert_eq!(persisted_bytes(&root.join("data")), before);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_dependencies_discards_a_retired_reply_and_does_not_guess_on_an_older_daemon() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    register_graph(address, &auth).await;
    let path = root.join("runtime/session.json");
    let original = fs::read(&path).unwrap();
    for case in ["legacy", "retired", "missing-owner", "duplicate-report"] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut selected: Value = serde_json::from_slice(&original).unwrap();
        selected["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&path, selected.to_string()).unwrap();
        let live_path = path.clone();
        let live_session = original.clone();
        let relay = tokio::spawn(async move {
            timeout(Duration::from_secs(5), async {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, first, request) = relay_request(stream, address).await;
                assert_eq!(first, "GET /api/v1/status HTTP/1.1\r\n");
                let (code, mut status) = exchange(address, &request).await;
                assert_eq!(code, 200);
                if case == "legacy" {
                    status["capabilities"]
                        .as_array_mut()
                        .unwrap()
                        .retain(|name| name != "catalog_dependencies");
                }
                relay_reply(stream, code, &status.to_string()).await;
                if case != "legacy" {
                    let (stream, _) = listener.accept().await.unwrap();
                    let (stream, first, request) = relay_request(stream, address).await;
                    assert_eq!(first, "POST /api/v1/catalog/dependencies HTTP/1.1\r\n");
                    let (code, mut reply) = exchange(address, &request).await;
                    assert_eq!(code, 200);
                    match case {
                        "retired" => {
                            let replacement = live_path.with_file_name("next");
                            fs::copy(&live_path, &replacement).unwrap();
                            fs::write(&replacement, live_session).unwrap();
                            fs::rename(replacement, &live_path).unwrap();
                        }
                        "missing-owner" => {
                            reply["table"].as_object_mut().unwrap().remove("source");
                        }
                        "duplicate-report" => {
                            let repeated = reply["views"][0].clone();
                            reply["views"].as_array_mut().unwrap().push(repeated);
                        }
                        _ => unreachable!(),
                    }
                    relay_reply(stream, code, &reply.to_string()).await;
                }
            })
            .await
            .unwrap()
        });
        refused(
            run_cli(
                root,
                &[
                    "describe-table",
                    "--runtime-dir",
                    "runtime",
                    "--table",
                    STOCK,
                ],
            )
            .await,
            match case {
                "legacy" => "CATALOG_DEPENDENCIES_UNSUPPORTED",
                "retired" => "CATALOG_DEPENDENCIES_CUT_CHANGED",
                _ => "CLIENT_PROTOCOL",
            },
        );
        relay.await.unwrap();
        fs::write(&path, &original).unwrap();
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_dependencies_native_matches_large_legitimate_api_reports() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let mut current = register_graph(address, &auth).await;
    for index in 0..9 {
        current = catalog_fixture_post(
            address,
            &auth,
            "catalog/views",
            json!({
                "view_id":format!("6c574d76-6204-4d38-8a41-{index:012}"),
                "name":format!("report {index} {}", "x".repeat(16_370)),
                "sql":"SELECT id FROM \"Inventory stock\"",
            }),
        )
        .await;
    }
    let (code, authentic) = inspect(
        address,
        &auth,
        &json!({"expected":expected(&current),"target":target(STOCK)}),
    )
    .await;
    assert_eq!(code, 200);
    assert!(authentic.to_string().len() > 128 * 1024);
    assert!(authentic.to_string().len() < 1_048_576);
    let native = describe(root, "describe-table", "--table", STOCK).await;
    assert_eq!(native["views"], authentic["views"]);
    assert_eq!(native["table"], authentic["table"]);
    assert_eq!(expected(&native), expected(&authentic));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
