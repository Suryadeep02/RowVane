use super::*;
use serde_json::json;
use std::{
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::Path,
    process::Output,
    time::Duration,
};

const TABLE: &str = "6793f2af-c997-49a4-a4bc-000000000001";
const KEY: &str = "6793f2af-c997-49a4-a4bc-000000000002";
const LABEL: &str = "6793f2af-c997-49a4-a4bc-000000000003";

async fn table_rows(
    address: SocketAddr,
    auth: &str,
    table: &str,
    cut: &Value,
    key: usize,
) -> Vec<Value> {
    let expected = json!({"instance_id":cut["instance_id"],"run_id":cut["run_id"],"published_commit":cut["published_commit"]});
    let mut after = Value::Null;
    let mut rows = Vec::new();
    loop {
        let body = json!({"expected":expected,"query":{"kind":"page","after":after}}).to_string();
        let (code, page) = exchange(address, &format!(
            "POST /api/v1/tables/{table}/inspect HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len(),
        )).await;
        assert_eq!(code, 200, "{page}");
        rows.extend(page["rows"].as_array().unwrap().iter().cloned());
        if page["truncated"] == false {
            return rows;
        }
        assert!(rows.len() < 100);
        after = rows.last().unwrap()[key].clone();
    }
}

async fn live_status(address: SocketAddr, auth: &str) -> Value {
    let (code, mut status) = exchange(
        address,
        &format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(code, 200, "{status}");
    status.as_object_mut().unwrap().remove("request_id");
    status
}

async fn export(root: &Path, name: &str, flags: &[&str]) -> Output {
    let mut args = vec![
        "export-table-csv",
        "--runtime-dir",
        "runtime",
        "--table",
        TABLE,
        "--name",
        name,
    ];
    args.extend_from_slice(flags);
    run_cli(root, &args).await
}

fn refused(output: Output, code: &str) {
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && output.stdout.is_empty() && error.contains(code),
        "{error}"
    );
}

fn no_export(root: &Path) {
    let path = root.join("runtime/exports");
    if path.exists() {
        assert_eq!(fs::read_dir(path).unwrap().count(), 0);
    }
}

async fn create_integer_table(address: SocketAddr, auth: &str, count: u64) {
    const PRODUCER: &str = "6793f2af-c997-49a4-a4bc-000000000021";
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
    if count == 0 {
        return;
    }
    catalog_fixture_post(
        address,
        auth,
        "producers",
        json!({"producer_id":PRODUCER,"definition":{"label":"CSV page test"}}),
    )
    .await;
    let mutations: Vec<_> = (1..=count)
        .map(|value| {
            json!({"table_id":TABLE,"op":"insert",
                "row":[{"type":"int64","value":value.to_string()}],
            })
        })
        .collect();
    catalog_fixture_post(
        address,
        auth,
        "transactions",
        json!({
            "producer_id":PRODUCER,"sequence":"1","expected_commit":null,"mutations":mutations,
        }),
    )
    .await;
}

async fn intercept_session(path: &Path) -> (tokio::net::TcpListener, Vec<u8>) {
    let original = fs::read(path).unwrap();
    let mut replacement: Value = serde_json::from_slice(&original).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    replacement["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(path, replacement.to_string()).unwrap();
    (listener, original)
}

fn legacy_status(reply: &mut Value) {
    reply["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|capability| capability != "table_snapshot_stream");
}

fn stream_request(address: SocketAddr, auth: &str, status: &Value) -> String {
    let expected = json!({"instance_id":status["instance_id"],"run_id":status["run_id"],
        "published_commit":status["published_commit"]})
    .to_string();
    format!(
        "POST /api/v1/tables/{TABLE}/export-rows HTTP/1.1\r\nHost: {address}\r\n{auth}Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{expected}",
        expected.len()
    )
}

async fn send_stream(mut socket: TcpStream, chunked: &str) {
    socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").await.unwrap();
    socket.write_all(chunked.as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
}

async fn open_stream(
    address: SocketAddr,
    auth: &str,
    status: &Value,
) -> (
    hyper::Response<hyper::body::Incoming>,
    tokio::task::JoinHandle<()>,
) {
    let expected = json!({"instance_id":status["instance_id"],"run_id":status["run_id"],
        "published_commit":status["published_commit"]});
    open_stream_with_body(address, auth, expected).await
}

async fn open_stream_with_body(
    address: SocketAddr,
    auth: &str,
    payload: Value,
) -> (
    hyper::Response<hyper::body::Incoming>,
    tokio::task::JoinHandle<()>,
) {
    use http_body_util::Full;
    use hyper::{Request, body::Bytes, client::conn::http1};
    use hyper_util::rt::TokioIo;
    let socket = TcpStream::connect(address).await.unwrap();
    let (mut client, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let request = Request::post(format!("/api/v1/tables/{TABLE}/export-rows"))
        .header("Host", address.to_string())
        .header(
            "Authorization",
            auth.strip_prefix("Authorization: ").unwrap().trim_end(),
        )
        .header("Connection", "close")
        .header("Content-Type", "application/json")
        .body(Full::new(Bytes::from(payload.to_string())))
        .unwrap();
    (client.send_request(request).await.unwrap(), task)
}

#[tokio::test]
async fn a_source_bound_stream_accepts_unrelated_commits_and_refuses_a_changed_offset() {
    use http_body_util::BodyExt;
    const SOURCE: &str = "6793f2af-c997-49a4-a4bc-000000000031";
    const OTHER: &str = "6793f2af-c997-49a4-a4bc-000000000032";
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    create_integer_table(address, &auth, 0).await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":SOURCE,"definition":{"table_id":TABLE,"partitions":1,"mode":"versioned"},
        }),
    )
    .await;
    let batch = |offset: &str, key: &str| {
        json!({
            "source_id":SOURCE,"epoch":"1","partition":0,"offset":offset,"events":[
                {"revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":key}]}},
            ],
        })
    };
    let original = catalog_fixture_post(address, &auth, "source-batches", batch("1", "7")).await;
    let minimum = json!({"instance_id":original["instance_id"],"run_id":original["run_id"],
        "published_commit":original["published_commit"]});
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":OTHER,"definition":{"name":"other_items","primary_key_column_id":KEY,"columns":[
            {"column_id":KEY,"name":"id","type":"int64","nullable":false},
        ]},
    })).await;
    let latest = live_status(address, &auth).await;
    let payload = json!({"minimum":minimum,"source":{"source_id":SOURCE,"epoch":"1","offset":"1","schema_version":"1"},
        "max_rows":"1000"});
    let (response, connection) = open_stream_with_body(address, &auth, payload.clone()).await;
    let code = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    connection.await.unwrap();
    assert_eq!(code, 200, "{}", String::from_utf8_lossy(&bytes));
    let records: Vec<Value> = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        records[0]["header"]["cut"]["published_commit"],
        latest["published_commit"]
    );
    assert_eq!(records[1]["values"], json!([{"type":"int64","value":"7"}]));
    assert_eq!(records[2]["kind"], "complete");
    assert_eq!(live_status(address, &auth).await, latest);

    catalog_fixture_post(address, &auth, "source-batches", batch("2", "8")).await;
    let latest = live_status(address, &auth).await;
    let mut range = payload.clone();
    range["source"]["offset"] = json!("2");
    range["max_rows"] = json!("1");
    range["range"] =
        json!({"after":{"type":"int64","value":"7"}, "through":{"type":"int64","value":"8"}});
    let (response, connection) = open_stream_with_body(address, &auth, range.clone()).await;
    let code = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    connection.await.unwrap();
    assert_eq!(code, 200, "{}", String::from_utf8_lossy(&bytes));
    let records: Vec<Value> = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records[0]["header"]["total_rows"], "1");
    assert_eq!(records[1]["values"], json!([{"type":"int64","value":"8"}]));
    assert_eq!(records[2]["total_rows"], "1");
    assert_eq!(
        records[0]["header"]["cut"]["published_commit"],
        latest["published_commit"]
    );

    let mut wrong = range.clone();
    wrong["range"]["after"] = json!({"type":"text","value":"7"});
    let (response, connection) = open_stream_with_body(address, &auth, wrong).await;
    assert_eq!(response.status(), 400);
    response.into_body().collect().await.unwrap();
    connection.await.unwrap();

    let (response, connection) = open_stream_with_body(address, &auth, payload).await;
    assert_eq!(response.status(), 409);
    let error: Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(error["error"]["code"], "TABLE_CUT_CHANGED");
    connection.await.unwrap();
    let _ = stop.send(());
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_range_of_a_large_source_keeps_its_rows_after_a_delete_at_newer_commit() {
    use http_body_util::BodyExt;
    use sha2::{Digest, Sha256};
    const SOURCE: &str = "6793f2af-c997-49a4-a4bc-000000000041";
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    create_integer_table(address, &auth, 0).await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":SOURCE,"definition":{"table_id":TABLE,"partitions":1,"mode":"versioned"},
        }),
    )
    .await;
    for batch in 0..11 {
        let events: Vec<_> = (batch * 1000..(batch + 1) * 1000).map(|value| json!({
            "revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":value.to_string()}]},
        })).collect();
        let offset = (batch + 1).to_string();
        catalog_fixture_post(
            address,
            &auth,
            "source-batches",
            json!({
                "source_id":SOURCE,"epoch":"1","partition":0,"offset":offset,"events":events,
            }),
        )
        .await;
    }
    let before = live_status(address, &auth).await;
    let (whole, connection) = open_stream(address, &auth, &before).await;
    assert_eq!(whole.status(), 413);
    let denied: Value =
        serde_json::from_slice(&whole.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(denied["error"]["code"], "TABLE_EXPORT_LIMIT");
    connection.await.unwrap();

    let mut payload = json!({
        "minimum":{"instance_id":before["instance_id"],"run_id":before["run_id"],"published_commit":before["published_commit"]},
        "source":{"source_id":SOURCE,"epoch":"1","offset":"11","schema_version":"1"},"max_rows":"500",
        "range":{"after":{"type":"int64","value":"10333"},"through":{"type":"int64","value":"10833"}},
    });
    let (pinned, connection) = open_stream_with_body(address, &auth, payload.clone()).await;
    assert_eq!(pinned.status(), 200);
    let deletion = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":SOURCE,"epoch":"1","partition":0,"offset":"12","events":[
                {"revision":"2","change":{"op":"delete","key":{"type":"int64","value":"10600"}}},
            ],
        }),
    )
    .await;
    let bytes = pinned.into_body().collect().await.unwrap().to_bytes();
    connection.await.unwrap();
    let mut lines: Vec<_> = bytes.split_inclusive(|byte| *byte == b'\n').collect();
    let footer: Value = serde_json::from_slice(lines.pop().unwrap()).unwrap();
    let header: Value = serde_json::from_slice(lines[0]).unwrap();
    let mut digest = Sha256::new();
    for line in &lines {
        digest.update(line);
    }
    assert_eq!(
        header["header"]["cut"]["published_commit"],
        before["published_commit"]
    );
    assert_eq!(header["header"]["total_rows"], "500");
    assert_eq!(footer["total_rows"], "500");
    assert_eq!(footer["sha256"], format!("{:x}", digest.finalize()));
    assert_eq!(
        footer["bytes"],
        lines
            .iter()
            .map(|line| line.len())
            .sum::<usize>()
            .to_string()
    );
    let keys = lines[1..]
        .iter()
        .map(|line| {
            let frame: Value = serde_json::from_slice(line).unwrap();
            frame["values"][0]["value"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(keys, (10_334..=10_833).collect::<Vec<_>>());

    payload["source"]["offset"] = json!("12");
    let (current, connection) = open_stream_with_body(address, &auth, payload.clone()).await;
    assert_eq!(current.status(), 200);
    let bytes = current.into_body().collect().await.unwrap().to_bytes();
    connection.await.unwrap();
    let mut frames = bytes
        .split_inclusive(|byte| *byte == b'\n')
        .map(|line| serde_json::from_slice::<Value>(line).unwrap());
    let head = frames.next().unwrap();
    assert_eq!(
        head["header"]["cut"]["published_commit"],
        deletion["published_commit"]
    );
    assert_eq!(head["header"]["total_rows"], "499");
    assert!(!frames.any(|frame| frame["values"][0]["value"] == "10600"));

    payload["max_rows"] = json!("498");
    let (limited, connection) = open_stream_with_body(address, &auth, payload).await;
    assert_eq!(limited.status(), 413);
    let problem: Value =
        serde_json::from_slice(&limited.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(problem["error"]["code"], "TABLE_EXPORT_LIMIT");
    connection.await.unwrap();
    let _ = stop.send(());
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn pinned_transfer_keeps_preceding_rows_and_schema_after_a_same_table_write() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    create_integer_table(address, &auth, 22).await;
    let before = live_status(address, &auth).await;
    assert!(
        before["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("table_snapshot_stream"))
    );
    let session_path = root.join("runtime/session.json");
    let (listener, original) = intercept_session(&session_path).await;
    let relay = async {
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, first, request) = relay_request(stream, address).await;
        assert!(first.starts_with("GET /api/v1/status "));
        let (status, reply) = exchange_text(address, &request).await;
        relay_reply(stream, status, &reply).await;

        let (stream, _) = listener.accept().await.unwrap();
        let (stream, first, request) = relay_request(stream, address).await;
        assert!(first.starts_with(&format!("POST /api/v1/tables/{TABLE}/export-rows ")));
        let opened = catalog_fixture_post(address, &auth, "producers", json!({
            "producer_id":"6793f2af-c997-49a4-a4bc-000000000095","definition":{"label":"After status"},
        })).await;
        let (status, chunked) = exchange_text(address, &request).await;
        assert_eq!(status, 200, "{chunked}");
        let changed = catalog_fixture_post(
            address,
            &auth,
            "catalog/migrations",
            json!({
                "operation_id":"6793f2af-c997-49a4-a4bc-000000000094", "table_id":TABLE,
                "expected_schema_version":"1",
                "column":{"column_id":LABEL,"name":"label","type":"text","nullable":false},
                "default":{"type":"text","value":"new schema"},
            }),
        )
        .await;
        assert_ne!(changed["published_commit"], opened["published_commit"]);
        send_stream(stream, &chunked).await;
        opened["published_commit"].clone()
    };
    let (result, opened) = timeout(Duration::from_secs(8), async {
        tokio::join!(export(root, "pinned", &[]), relay)
    })
    .await
    .unwrap();
    fs::write(&session_path, original).unwrap();
    let receipt = submit_receipt(result);
    assert_ne!(opened, before["published_commit"]);
    assert_eq!(receipt["published_commit"], opened);
    assert_eq!(receipt["schema_version"], "1");
    assert_eq!(receipt["total_rows"], "22");
    let directory = root.join("runtime/exports/pinned");
    let csv = fs::read_to_string(directory.join("rows.csv")).unwrap();
    assert_eq!(
        csv,
        format!(
            "\"id\"\r\n{}",
            (1..=22)
                .map(|value| format!("{value}\r\n"))
                .collect::<String>()
        )
    );
    let descriptor: Value =
        serde_json::from_slice(&fs::read(directory.join("schema.json")).unwrap()).unwrap();
    assert_eq!(
        descriptor["columns"],
        json!([{"name":"id", "type":"int64", "nullable":false}])
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn pinned_transfer_authenticates_open_and_never_publishes_a_bad_or_retired_stream() {
    let roots = Roots::new();
    let root = &roots.0;
    let (mut address, mut auth, mut stop, mut task) = start_client_server(&roots).await;
    create_integer_table(address, &auth, 22).await;
    let before = live_status(address, &auth).await;
    let (code, error) = exchange(address, &stream_request(address, "", &before)).await;
    assert_eq!(code, 401, "{error}");
    let mut wrong_run = before.clone();
    wrong_run["run_id"] = json!("6793f2af-c997-49a4-a4bc-000000000097");
    let (code, error) = exchange(address, &stream_request(address, &auth, &wrong_run)).await;
    assert_eq!(code, 409);
    assert_eq!(error["error"]["code"], "TABLE_CUT_CHANGED");

    let session = root.join("runtime/session.json");
    let (listener, original) = intercept_session(&session).await;
    let truncated = async {
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, _, request) = relay_request(stream, address).await;
        let (code, status) = exchange_text(address, &request).await;
        relay_reply(stream, code, &status).await;
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, _, request) = relay_request(stream, address).await;
        let (code, mut chunked) = exchange_text(address, &request).await;
        assert_eq!(code, 200);
        let index = chunked.find("\"sha256\":\"").unwrap() + "\"sha256\":\"".len();
        let replacement = if &chunked[index..index + 1] == "0" {
            "1"
        } else {
            "0"
        };
        chunked.replace_range(index..index + 1, replacement);
        send_stream(stream, &chunked).await;
    };
    let (result, ()) = timeout(Duration::from_secs(8), async {
        tokio::join!(export(root, "bad-pinned", &[]), truncated)
    })
    .await
    .unwrap();
    fs::write(&session, original).unwrap();
    refused(result, "TABLE_EXPORT_INCOMPLETE");
    no_export(root);

    let (listener, _) = intercept_session(&session).await;
    let retired = async {
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, _, request) = relay_request(stream, address).await;
        let (code, status) = exchange_text(address, &request).await;
        relay_reply(stream, code, &status).await;
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, _, request) = relay_request(stream, address).await;
        let (code, chunked) = exchange_text(address, &request).await;
        assert_eq!(code, 200);
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
        let restarted = start_client_server(&roots).await;
        send_stream(stream, &chunked).await;
        restarted
    };
    let (result, restarted) = timeout(Duration::from_secs(8), async {
        tokio::join!(export(root, "retired-pinned", &[]), retired)
    })
    .await
    .unwrap();
    (address, auth, stop, task) = restarted;
    refused(result, "TABLE_CUT_CHANGED");
    no_export(root);
    let after = live_status(address, &auth).await;
    assert_eq!(before["published_commit"], after["published_commit"]);
    assert_ne!(before["run_id"], after["run_id"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn pinned_budget_refusal_keeps_existing_paged_transfer_available_at_the_same_cut() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    create_integer_table(address, &auth, 22).await;
    let before = live_status(address, &auth).await;
    let session = root.join("runtime/session.json");
    let (listener, original) = intercept_session(&session).await;
    let relay = async {
        for index in 0..4 {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, line, request) = relay_request(stream, address).await;
            if index == 1 {
                assert!(line.starts_with(&format!("POST /api/v1/tables/{TABLE}/export-rows ")));
                relay_reply(stream, 413, &json!({"error":{
                    "code":"TABLE_PIN_LIMIT","message":"the table exceeds its pinned budget","retryable":false,
                }}).to_string()).await;
            } else {
                if index > 1 {
                    assert!(line.starts_with(&format!("POST /api/v1/tables/{TABLE}/inspect ")));
                }
                let (code, reply) = exchange_text(address, &request).await;
                relay_reply(stream, code, &reply).await;
            }
        }
    };
    let (result, ()) = timeout(Duration::from_secs(8), async {
        tokio::join!(export(root, "pin-limit-fallback", &[]), relay)
    })
    .await
    .unwrap();
    fs::write(&session, original).unwrap();
    let report = submit_receipt(result);
    assert_eq!(report["total_rows"], "22");
    assert_eq!(report["published_commit"], before["published_commit"]);
    let outputs = root.join("runtime/exports");
    assert_eq!(fs::read_dir(&outputs).unwrap().count(), 1);
    assert!(outputs.join("pin-limit-fallback/rows.csv").is_file());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn wide_empty_table_exceeds_pinned_budget_at_schema_admission() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    create_integer_table(address, &auth, 0).await;
    for version in 1..=66 {
        catalog_fixture_post(address, &auth, "catalog/migrations", json!({
            "operation_id":format!("675a69df-75ba-4bdb-b762-{version:012x}"),
            "table_id":TABLE,"expected_schema_version":version.to_string(),
            "column":{"column_id":format!("675a69df-75ba-4bdb-b763-{version:012x}"),
              "name":format!("{}-{version}", "x".repeat(16_300)),"type":"int64","nullable":true},
        })).await;
    }
    let status = live_status(address, &auth).await;
    let (code, error) = exchange(address, &stream_request(address, &auth, &status)).await;
    assert_eq!(code, 413, "{error}");
    assert_eq!(error["error"]["code"], "TABLE_PIN_LIMIT");
    no_export(&roots.0);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn paused_table_readers_are_bounded_while_a_writer_changes_the_same_table() {
    use http_body_util::BodyExt;
    const PRODUCER: &str = "6793f2af-c997-49a4-a4bc-000000000096";
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id": TABLE, "definition": { "name":"items", "primary_key_column_id": KEY, "columns":[
            {"column_id":KEY,"name":"id","type":"int64","nullable":false},
            {"column_id":LABEL,"name":"label","type":"text","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({
            "producer_id":PRODUCER,"definition":{"label":"Bounded table stream"},
        }),
    )
    .await;
    let text = "a".repeat(16_000);
    for batch in 0..16 {
        let changes: Vec<_> = (1 + batch * 20..=20 + batch * 20).map(|value| json!({
            "table_id":TABLE,"op":"insert","row":[{"type":"int64","value":value.to_string()},
                {"type":"text","value":text}],
        })).collect();
        catalog_fixture_post(
            address,
            &auth,
            "transactions",
            json!({"producer_id":PRODUCER,
                "sequence":(batch + 1).to_string(),"expected_commit":null,"mutations":changes,
            }),
        )
        .await;
    }
    let before = live_status(address, &auth).await;
    let (first, first_connection) = open_stream(address, &auth, &before).await;
    assert_eq!(first.status(), 200);
    let (second, second_connection) = open_stream(address, &auth, &before).await;
    assert_eq!(second.status(), 200);
    let (code, error) = exchange(address, &stream_request(address, &auth, &before)).await;
    assert_eq!(code, 503, "{error}");

    let updated = timeout(
        Duration::from_secs(3),
        catalog_fixture_post(
            address,
            &auth,
            "transactions",
            json!({
                "producer_id":PRODUCER,"sequence":"17","expected_commit":null,"mutations":[{
                    "table_id":TABLE,"op":"upsert","row":[{"type":"int64","value":"1"},
                        {"type":"text","value":"later payload"}],
                }],
            }),
        ),
    )
    .await
    .unwrap();
    assert_ne!(updated["published_commit"], before["published_commit"]);
    drop(second);
    second_connection.abort();
    let content = first.into_body().collect().await.unwrap().to_bytes();
    first_connection.await.unwrap();
    let stream = std::str::from_utf8(&content).unwrap();
    let header: Value = serde_json::from_str(stream.lines().next().unwrap()).unwrap();
    let last: Value = serde_json::from_str(stream.lines().last().unwrap()).unwrap();
    assert_eq!(
        header["header"]["cut"]["published_commit"],
        before["published_commit"]
    );
    assert_eq!(last["kind"], "complete");
    assert_eq!(last["total_rows"], "320");
    assert!(!stream.contains("later payload"));
    let lines = stream.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 322);
    assert_eq!(
        serde_json::from_str::<Value>(lines[1]).unwrap()["values"][1]["value"],
        text
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn empty_table_exports_an_importable_private_csv_and_schema_at_one_cut() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let created = catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":TABLE,"definition":{"name":"Inventory items","primary_key_column_id":KEY,"columns":[
            {"column_id":LABEL,"name":"Label","type":"text","nullable":true},
            {"column_id":KEY,"name":"Item key","type":"text","nullable":false},
        ]},
    })).await;
    let instance = created["instance_id"].as_str().unwrap();
    let args = [
        "export-table-csv",
        "--runtime-dir",
        "runtime",
        "--table",
        TABLE,
        "--name",
        "empty-export",
        "--expect-instance",
        instance,
    ];
    let exported = submit_receipt(run_cli(root, &args).await);
    assert_eq!(exported["instance_id"], created["instance_id"]);
    assert_eq!(exported["run_id"], created["run_id"]);
    assert_eq!(exported["published_commit"], created["published_commit"]);
    assert_eq!(exported["table_id"], TABLE);
    assert_eq!(exported["schema_version"], "1");
    assert_eq!(exported["total_rows"], "0");

    let directory = root.join("runtime/exports/empty-export");
    let rows = directory.join("rows.csv");
    let schema = directory.join("schema.json");
    let contents = fs::read(&rows).unwrap();
    assert_eq!(contents, b"\"Label\",\"Item key\"\r\n");
    let schema_text = fs::read(&schema).unwrap();
    let definition: Value = serde_json::from_slice(&schema_text).unwrap();
    assert_eq!(definition["name"], "Inventory items");
    assert_eq!(definition["primary_key"], "Item key");
    assert_eq!(
        definition["columns"],
        json!([
            {"name":"Label","type":"text","nullable":true},{"name":"Item key","type":"text","nullable":false},
        ])
    );
    assert_eq!(
        directory.metadata().unwrap().permissions().mode() & 0o777,
        0o700
    );
    for file in [&rows, &schema] {
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    let collision = run_cli(root, &args).await;
    assert!(!collision.status.success() && collision.stdout.is_empty());
    assert_eq!(fs::read(&rows).unwrap(), contents);
    assert_eq!(fs::read(&schema).unwrap(), schema_text);

    let plan = submit_receipt(
        run_cli(
            root,
            &[
                "prepare-csv-snapshot",
                "--schema",
                schema.to_str().unwrap(),
                "--input",
                rows.to_str().unwrap(),
            ],
        )
        .await,
    );
    assert_eq!(plan["total_rows"], "0");
    assert_eq!(plan["file_sha256"], exported["file_sha256"]);
    let current = live_status(address, &auth).await;
    assert_eq!(current["published_commit"], created["published_commit"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn migrated_table_round_trips_exact_types_and_keys_across_workspaces() {
    const PRICE: &str = "6793f2af-c997-49a4-a4bc-000000000004";
    const TIME: &str = "6793f2af-c997-49a4-a4bc-000000000005";
    const PRODUCER: &str = "6793f2af-c997-49a4-a4bc-000000000006";
    const CHANGE: &str = "6793f2af-c997-49a4-a4bc-000000000007";
    const ACTIVE: &str = "6793f2af-c997-49a4-a4bc-000000000008";
    let source = Roots::new();
    let root = &source.0;
    let (address, auth, stop, task) = start_client_server(&source).await;
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":TABLE,"definition":{"name":"Stock in transit","primary_key_column_id":KEY,"columns":[
            {"column_id":LABEL,"name":"Line \"note\"","type":"text","nullable":true},
            {"column_id":KEY,"name":"Item key","type":"text","nullable":false},
            {"column_id":PRICE,"name":"Exact cost","type":"decimal(25,4)","nullable":true},
            {"column_id":TIME,"name":"Seen at","type":"timestamp_utc","nullable":true},
        ]},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({"producer_id":PRODUCER,"definition":{"label":"CSV table fixture"}}),
    )
    .await;
    let special_keys = [
        "",
        "a\nvalue",
        "embedded,\"quoted\"\r\nkey",
        "null",
        "éclair",
    ];
    let changes: Vec<_> = (0..26)
        .map(|index| {
            let ordinary = format!("sku-{index:03}");
            let key = special_keys.get(index).copied().unwrap_or(&ordinary);
            let note = [
                None,
                Some("null"),
                Some("private-table-sentinel\r\nline"),
                Some(""),
            ][index % 4];
            let price = [
                None,
                Some("-9007199254740993.0001"),
                Some("9007199254740994.0100"),
            ][index % 3];
            let seen = [Some("-1"), None, Some("9007199254741012")][index % 3];
            json!({"table_id":TABLE,"op":"insert","row":[
                {"type":"text","value":note}, {"type":"text","value":key},
                {"type":"decimal(25,4)","value":price}, {"type":"timestamp_utc","value":seen},
            ]})
        })
        .collect();
    catalog_fixture_post(
        address,
        &auth,
        "transactions",
        json!({
            "producer_id":PRODUCER,"sequence":"1","expected_commit":null,"mutations":changes,
        }),
    )
    .await;
    let migrated = catalog_fixture_post(
        address,
        &auth,
        "catalog/migrations",
        json!({
            "operation_id":CHANGE,"table_id":TABLE,"expected_schema_version":"1",
            "column":{"column_id":ACTIVE,"name":"In stock","type":"bool","nullable":false},
            "default":{"type":"bool","value":true},
        }),
    )
    .await;
    let initial = live_status(address, &auth).await;
    assert_eq!(initial["published_commit"], migrated["published_commit"]);
    let expected = table_rows(address, &auth, TABLE, &initial, 1).await;
    assert_eq!(expected.len(), 26);
    assert_eq!(expected[0][1]["value"], "");
    assert!(expected.iter().all(|row| row[4]["value"] == true));

    let config = json!({"path_base":"config_directory","data_dir":"data","runtime_dir":"runtime","bind":address.to_string()});
    let mut config_file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(root.join("workspace.json"))
        .unwrap();
    config_file
        .write_all(config.to_string().as_bytes())
        .unwrap();
    drop(config_file);
    let stdout = run_cli(
        root,
        &[
            "export-table-csv",
            "--service-config",
            "workspace.json",
            "--table",
            TABLE,
            "--name",
            "transfer",
            "--min-commit",
            initial["published_commit"].as_str().unwrap(),
        ],
    )
    .await;
    assert!(!String::from_utf8_lossy(&stdout.stdout).contains("private-table-sentinel"));
    let exported = submit_receipt(stdout);
    assert_eq!(exported["published_commit"], initial["published_commit"]);
    assert_eq!(exported["total_rows"], "26");
    assert_eq!(exported["schema_version"], "2");
    assert_eq!(live_status(address, &auth).await, initial);
    let transfer = root.join("runtime/exports/transfer");
    let original_csv = transfer.join("rows.csv");
    let original_schema = transfer.join("schema.json");
    let csv = fs::read(&original_csv).unwrap();
    assert_eq!(exported["bytes"], csv.len().to_string());
    assert!(String::from_utf8_lossy(&csv).contains("\"embedded,\"\"quoted\"\"\r\nkey\""));
    assert!(String::from_utf8_lossy(&csv).contains("-9007199254740993.0001"));

    let recipient = Roots::with_instance(
        Id::new("6793f2af-c997-49a4-a4bc-000000000099").unwrap(),
        StoreOptions::default(),
    );
    let target = &recipient.0;
    fs::copy(&original_csv, target.join("rows.csv")).unwrap();
    fs::copy(&original_schema, target.join("schema.json")).unwrap();
    let manifest = submit_receipt(
        run_cli(
            target,
            &[
                "prepare-csv-snapshot",
                "--schema",
                "schema.json",
                "--input",
                "rows.csv",
                "--batch-rows",
                "7",
                "--output",
                "plan.json",
            ],
        )
        .await,
    );
    assert_eq!(manifest["file_sha256"], exported["file_sha256"]);
    let destination_table = manifest["table_id"].as_str().unwrap();
    assert_ne!(destination_table, TABLE);
    let (destination_address, destination_auth, destination_stop, destination_task) =
        start_client_server(&recipient).await;
    submit_receipt(
        run_cli(
            target,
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
    for action in ["check-import", "ingest-live-file"] {
        submit_receipt(
            run_cli(
                target,
                &[
                    action,
                    "--runtime-dir",
                    "runtime",
                    "--plan",
                    "plan.json",
                    "--input",
                    "rows.csv",
                ],
            )
            .await,
        );
    }
    let destination_cut = live_status(destination_address, &destination_auth).await;
    assert_ne!(destination_cut["instance_id"], exported["instance_id"]);
    assert_eq!(
        table_rows(
            destination_address,
            &destination_auth,
            destination_table,
            &destination_cut,
            1
        )
        .await,
        expected
    );
    assert_eq!(live_status(address, &auth).await, initial);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    destination_stop.send(()).unwrap();
    destination_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn table_export_refuses_excessive_counts_changed_page_metadata_and_a_real_new_cut() {
    #[derive(Clone, Copy)]
    enum Fault {
        ExcessiveCount,
        WrongSchema,
        EarlyEnd,
        Moved,
    }
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    create_integer_table(address, &auth, 22).await;
    let session = root.join("runtime/session.json");
    for (fault, error) in [
        (Fault::ExcessiveCount, "TABLE_EXPORT_LIMIT"),
        (Fault::WrongSchema, "TABLE_INSPECTION_MISMATCH"),
        (Fault::EarlyEnd, "TABLE_INSPECTION_MISMATCH"),
        (Fault::Moved, "TABLE_CUT_CHANGED"),
    ] {
        let (listener, original) = intercept_session(&session).await;
        let relay = async {
            let calls = if matches!(fault, Fault::ExcessiveCount) {
                2
            } else {
                3
            };
            for index in 0..calls {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, first, request) = relay_request(stream, address).await;
                assert!(first.starts_with(if index == 0 {
                    "GET /api/v1/status "
                } else {
                    "POST /api/v1/tables/"
                }));
                if matches!(fault, Fault::Moved) && index == 2 {
                    catalog_fixture_post(address, &auth, "producers", json!({
                        "producer_id":"6793f2af-c997-49a4-a4bc-000000000022","definition":{"label":"Moved cut"},
                    })).await;
                }
                let (code, mut reply) = exchange(address, &request).await;
                if index == 0 {
                    legacy_status(&mut reply);
                }
                match (fault, index) {
                    (Fault::ExcessiveCount, 1) => reply["total_rows"] = json!("10001"),
                    (Fault::WrongSchema, 2) => reply["schema_version"] = json!("2"),
                    (Fault::EarlyEnd, 2) => {
                        reply["rows"].as_array_mut().unwrap().pop();
                    }
                    (Fault::Moved, 2) => assert_eq!(code, 409),
                    _ => {}
                }
                relay_reply(stream, code, &reply.to_string()).await;
            }
        };
        let (result, ()) = timeout(Duration::from_secs(8), async {
            tokio::join!(export(root, "refused-export", &[]), relay)
        })
        .await
        .unwrap();
        fs::write(&session, original).unwrap();
        refused(result, error);
        no_export(root);
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn table_export_preserves_a_destination_created_during_paging() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    create_integer_table(address, &auth, 22).await;
    let cut = live_status(address, &auth).await;
    let session = root.join("runtime/session.json");
    let (listener, original) = intercept_session(&session).await;
    let exports = root.join("runtime/exports");
    let destination = exports.join("transfer");
    let marker = destination.join("already-here");
    let relay = async {
        for index in 0..3 {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, _, request) = relay_request(stream, address).await;
            let (code, mut reply) = exchange(address, &request).await;
            if index == 0 {
                legacy_status(&mut reply);
            }
            assert_eq!(code, 200);
            if index == 2 {
                assert_eq!(fs::read_dir(&exports).unwrap().count(), 1);
                fs::create_dir(&destination).unwrap();
                fs::write(&marker, b"the other job's report").unwrap();
            }
            relay_reply(stream, code, &reply.to_string()).await;
        }
    };
    let (result, ()) = timeout(Duration::from_secs(8), async {
        tokio::join!(export(root, "transfer", &[]), relay)
    })
    .await
    .unwrap();
    fs::write(&session, original).unwrap();
    refused(result, "EXPORT_DESTINATION");
    assert_eq!(fs::read_dir(&exports).unwrap().count(), 1);
    assert_eq!(fs::read_dir(&destination).unwrap().count(), 1);
    assert_eq!(fs::read(marker).unwrap(), b"the other job's report");
    assert_eq!(live_status(address, &auth).await, cut);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn table_export_discards_a_complete_second_page_from_a_retired_run() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    create_integer_table(address, &auth, 22).await;
    let before = live_status(address, &auth).await;
    let (listener, _) = intercept_session(&root.join("runtime/session.json")).await;
    let relay = async {
        for index in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, _, request) = relay_request(stream, address).await;
            let (code, mut reply) = exchange(address, &request).await;
            if index == 0 {
                legacy_status(&mut reply);
            }
            relay_reply(stream, code, &reply.to_string()).await;
        }
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, route, request) = relay_request(stream, address).await;
        assert!(route.starts_with("POST /api/v1/tables/"));
        let (code, reply) = exchange(address, &request).await;
        assert_eq!(code, 200);
        assert_eq!(reply["rows"].as_array().unwrap().len(), 2);
        assert_eq!(reply["truncated"], false);
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
        let (address, auth, stop, task) = start_client_server(&roots).await;
        let after = live_status(address, &auth).await;
        assert_eq!(after["published_commit"], before["published_commit"]);
        assert_ne!(after["run_id"], before["run_id"]);
        relay_reply(stream, code, &reply.to_string()).await;
        (stop, task)
    };
    let (result, (stop, task)) = timeout(Duration::from_secs(8), async {
        tokio::join!(export(root, "retired-export", &[]), relay)
    })
    .await
    .unwrap();
    refused(result, "TABLE_CUT_CHANGED");
    no_export(root);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn table_export_requires_encrypted_plaintext_consent_and_refuses_disk_backed_rows() {
    use rowvane_core::privacy::WorkspaceKey;
    use std::sync::Arc;

    for options in [
        StoreOptions {
            workspace_key: Some(Arc::new(WorkspaceKey::generate().unwrap())),
            ..StoreOptions::default()
        },
        StoreOptions {
            disk_state: true,
            ..StoreOptions::default()
        },
    ] {
        let disk = options.disk_state;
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
        create_integer_table(address, &auth, 1).await;
        if disk {
            let status = live_status(address, &auth).await;
            assert!(
                !status["capabilities"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("table_snapshot_stream"))
            );
            refused(
                export(root, "disk", &["--confirm-plaintext", "yes"]).await,
                "TABLE_EXPORT_UNSUPPORTED_STORAGE",
            );
            no_export(root);
        } else {
            refused(
                export(root, "secret", &[]).await,
                "PLAINTEXT_EXPORT_CONFIRMATION",
            );
            no_export(root);
            let status = live_status(address, &auth).await;
            let (code, error) = exchange(address, &stream_request(address, &auth, &status)).await;
            assert_eq!(code, 400);
            assert_eq!(error["error"]["code"], "PLAINTEXT_EXPORT_CONFIRMATION");
            let report =
                submit_receipt(export(root, "consented", &["--confirm-plaintext", "yes"]).await);
            assert_eq!(report["total_rows"], "1");
            assert_eq!(
                fs::read(root.join("runtime/exports/consented/rows.csv")).unwrap(),
                b"\"id\"\r\n1\r\n",
            );
        }
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }
}
