use super::*;
use serde_json::json;
use std::{
    io::{BufRead, BufReader, Read},
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    time::Duration,
};

const TABLE: &str = "3ae15fd3-514b-4fd0-9e14-ea01defcace0";
const WRITER: &str = "3ae15fd3-514b-4fd0-9e14-ea01defcace1";

async fn status(address: SocketAddr, auth: &str) -> Value {
    let (code, reply) = exchange(
        address,
        &format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(code, 200, "{reply}");
    assert!(
        reply["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("workspace_capacity")),
        "capacity capability is absent"
    );
    reply
}

fn counter(value: &Value) -> u64 {
    value.as_str().unwrap().parse().unwrap()
}

fn observed_wal(root: &Path, report: &Value) -> u64 {
    let generation = counter(&report["checkpoint"]["generation"]);
    root.join(format!("data/wal/wal-{generation:020}.log"))
        .metadata()
        .unwrap()
        .len()
}

fn check_usage(root: &Path, report: &Value) -> (u64, u64) {
    let state = counter(&report["usage"]["estimated_state_bytes"]);
    let wal = counter(&report["usage"]["active_wal_bytes"]);
    assert!(state > 0 && state <= counter(&report["limits"]["max_state_bytes"]));
    assert_eq!(wal, observed_wal(root, report));
    assert!(wal > 0 && wal <= counter(&report["limits"]["max_wal_bytes"]));
    (state, wal)
}

fn batch(sequence: &str, commit: &Value, amount: Value) -> Value {
    json!({
        "producer_id":WRITER,"sequence":sequence,"expected_commit":commit,
        "mutations":[{"op":"upsert","table_id":TABLE,"row":[{"type":"int64","value":"7"},amount]}],
    })
}

async fn register_fixture(address: SocketAddr, auth: &str) -> Value {
    catalog_fixture_post(address, auth, "catalog/tables", json!({
        "table_id":TABLE,"definition":{"name":"capacity_rows",
            "primary_key_column_id":"3ae15fd3-514b-4fd0-9e14-ea01defcace2",
            "columns":[
                {"column_id":"3ae15fd3-514b-4fd0-9e14-ea01defcace2","name":"id","type":"int64","nullable":false},
                {"column_id":"3ae15fd3-514b-4fd0-9e14-ea01defcace3","name":"note","type":"text","nullable":false},
            ]},
    })).await;
    catalog_fixture_post(
        address,
        auth,
        "producers",
        json!({"producer_id":WRITER,"definition":{"label":"capacity fixture"}}),
    )
    .await
}

async fn workspace_with_wal_ceiling(root: &Path, options: StoreOptions) -> Server {
    Server::bind_options(
        "127.0.0.1:0".parse().unwrap(),
        &root.join("data"),
        &root.join("runtime"),
        None,
        None,
        options,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn workspace_capacity_reports_the_active_header_when_no_wal_space_is_configured() {
    let options = StoreOptions {
        max_wal_bytes: 0,
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let root = &roots.0;
    let server = workspace_with_wal_ceiling(root, options).await;
    let (address, auth, stop, task) = start_submit_server(server, root).await;
    let observed = status(address, &auth).await;
    let header = observed_wal(root, &observed);
    assert!(header > 0);
    assert_eq!(observed["limits"]["max_wal_bytes"], "0");
    assert_eq!(observed["usage"]["active_wal_bytes"], header.to_string());
    let native = submit_receipt(run_cli(root, &["status", "--runtime-dir", "runtime"]).await);
    assert_eq!(native["usage"], observed["usage"]);
    assert_eq!(native["readable"], true);
    assert_eq!(native["limits"]["max_wal_bytes"], "0");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn workspace_capacity_keeps_its_cut_when_a_real_wal_budget_refuses_a_write() {
    let options = StoreOptions {
        max_wal_bytes: 8_192,
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let root = &roots.0;
    let server = workspace_with_wal_ceiling(root, options).await;
    let (address, auth, stop, task) = start_submit_server(server, root).await;
    let registered = register_fixture(address, &auth).await;
    let before = status(address, &auth).await;
    assert_eq!(before["published_commit"], registered["published_commit"]);
    let usage = check_usage(root, &before);
    let oversized = batch(
        "1",
        &before["published_commit"],
        json!({
            "type":"text","value":"x".repeat(16_384),
        }),
    )
    .to_string();
    let (code, refusal) = exchange(address, &format!(
        "POST /api/v1/transactions HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{oversized}",
        oversized.len()
    )).await;
    assert_ne!(code, 200, "{refusal}");
    assert_eq!(refusal["error"]["code"], "DISK_BUDGET_EXCEEDED");
    let after = status(address, &auth).await;
    assert_eq!(after["published_commit"], before["published_commit"]);
    assert_eq!(after["checkpoint"], before["checkpoint"]);
    assert_eq!(check_usage(root, &after), usage);
    assert_eq!(after["lifecycle"], "ready");
    let accepted = catalog_fixture_post(
        address,
        &auth,
        "transactions",
        batch(
            "1",
            &before["published_commit"],
            json!({"type":"text","value":"fits"}),
        ),
    )
    .await;
    let written = status(address, &auth).await;
    assert_eq!(written["published_commit"], accepted["published_commit"]);
    assert!(check_usage(root, &written).1 > usage.1);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn workspace_capacity_reflects_each_visible_cut_checkpoint_and_restart() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let empty = status(address, &auth).await;
    let (initial_state, header) = check_usage(root, &empty);
    assert_eq!(empty["published_commit"], "0");
    let registered = register_fixture(address, &auth).await;
    let first = catalog_fixture_post(
        address,
        &auth,
        "transactions",
        batch(
            "1",
            &registered["published_commit"],
            json!({"type":"text","value":"initial fixture"}),
        ),
    )
    .await;
    let started = status(address, &auth).await;
    let (small_state, first_wal) = check_usage(root, &started);
    assert!(small_state > initial_state && first_wal > header);
    let correction = catalog_fixture_post(
        address,
        &auth,
        "transactions",
        batch(
            "2",
            &first["published_commit"],
            json!({"type":"text","value":"corrected fixture".repeat(256)}),
        ),
    )
    .await;
    let live = status(address, &auth).await;
    assert_eq!(live["published_commit"], correction["published_commit"]);
    let (large_state, large_wal) = check_usage(root, &live);
    assert!(large_state > small_state && large_wal > first_wal);
    assert!(!live.to_string().contains("corrected fixture"));
    let native = submit_receipt(run_cli(root, &["status", "--runtime-dir", "runtime"]).await);
    assert_eq!(native["usage"], live["usage"]);
    assert_eq!(native["checkpoint"], live["checkpoint"]);

    let invalid = batch(
        "3",
        &live["published_commit"],
        json!({"type":"int64","value":"12"}),
    )
    .to_string();
    let (code, refusal) = exchange(address, &format!(
        "POST /api/v1/transactions HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{invalid}",
        invalid.len()
    )).await;
    assert_ne!(code, 200, "{refusal}");
    assert_eq!(refusal["error"]["code"], "TYPE_MISMATCH");
    let after_refusal = status(address, &auth).await;
    assert_eq!(after_refusal["usage"], live["usage"]);
    assert_eq!(after_refusal["published_commit"], live["published_commit"]);

    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let replayed = status(address, &auth).await;
    assert_eq!(replayed["published_commit"], live["published_commit"]);
    assert_eq!(replayed["checkpoint"], live["checkpoint"]);
    assert_eq!(check_usage(root, &replayed).1, large_wal);
    assert_ne!(replayed["run_id"], live["run_id"]);
    let checkpoint =
        submit_receipt(run_cli(root, &["checkpoint", "--runtime-dir", "runtime"]).await);
    assert_eq!(checkpoint["cut"], live["published_commit"]);
    let rotated = status(address, &auth).await;
    assert_eq!(rotated["published_commit"], live["published_commit"]);
    assert_ne!(
        rotated["checkpoint"]["generation"],
        live["checkpoint"]["generation"]
    );
    assert_eq!(
        rotated["checkpoint"]["generation"],
        checkpoint["generation"]
    );
    let (state_after_checkpoint, wal_after_checkpoint) = check_usage(root, &rotated);
    assert_eq!(
        state_after_checkpoint,
        counter(&replayed["usage"]["estimated_state_bytes"])
    );
    assert!(wal_after_checkpoint < large_wal);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

struct WatchProcess(Child);

impl Drop for WatchProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl WatchProcess {
    fn spawn(root: &Path, arguments: &[&str]) -> Self {
        Self(
            Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
                .current_dir(root)
                .args(["watch-workspace", "--runtime-dir", "runtime"])
                .args(arguments)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    }

    fn take_lines(&mut self) -> tokio::sync::mpsc::UnboundedReceiver<Value> {
        let stdout = self.0.stdout.take().unwrap();
        let (send, lines) = tokio::sync::mpsc::unbounded_channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let frame = serde_json::from_str::<Value>(&line.unwrap()).unwrap();
                if send.send(frame).is_err() {
                    break;
                }
            }
        });
        lines
    }

    async fn exit(&mut self) -> (ExitStatus, String) {
        let status = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(status) = self.0.try_wait().unwrap() {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let mut error = String::new();
        self.0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut error)
            .unwrap();
        (status, error)
    }
}

async fn frame(
    watch: &mut WatchProcess,
    lines: &mut tokio::sync::mpsc::UnboundedReceiver<Value>,
) -> Value {
    if let Some(line) = timeout(Duration::from_secs(5), lines.recv()).await.unwrap() {
        return line;
    }
    let (status, stderr) = watch.exit().await;
    panic!("workspace watcher exited before the requested frame: {status} {stderr}");
}

#[tokio::test]
async fn watch_workspace_emits_a_write_and_a_same_commit_checkpoint_but_no_duplicates() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let registered = register_fixture(address, &auth).await;
    let first_cut = registered["published_commit"].as_str().unwrap();
    let mut watch = WatchProcess::spawn(
        root,
        &[
            "--count",
            "3",
            "--interval-ms",
            "100",
            "--wait-readable",
            "5",
            "--expect-instance",
            registered["instance_id"].as_str().unwrap(),
            "--min-commit",
            first_cut,
        ],
    );
    let mut lines = watch.take_lines();
    let first = frame(&mut watch, &mut lines).await;
    assert_eq!(first["published_commit"], first_cut);
    let (_, initial_bytes) = check_usage(root, &first);
    assert!(
        timeout(Duration::from_millis(275), lines.recv())
            .await
            .is_err()
    );
    let receipt = catalog_fixture_post(
        address,
        &auth,
        "transactions",
        batch(
            "1",
            &first["published_commit"],
            json!({"type":"text","value":"checked watch value"}),
        ),
    )
    .await;
    let after = frame(&mut watch, &mut lines).await;
    assert_eq!(after["published_commit"], receipt["published_commit"]);
    assert_eq!(after["run_id"], first["run_id"]);
    assert_eq!(after["checkpoint"], first["checkpoint"]);
    let (_, advanced_bytes) = check_usage(root, &after);
    assert!(advanced_bytes > initial_bytes);
    submit_receipt(run_cli(root, &["checkpoint", "--runtime-dir", "runtime"]).await);
    let checkpointed = frame(&mut watch, &mut lines).await;
    assert_eq!(checkpointed["published_commit"], after["published_commit"]);
    assert_eq!(checkpointed["checkpoint"]["cut"], after["published_commit"]);
    assert_ne!(
        checkpointed["checkpoint"]["generation"],
        after["checkpoint"]["generation"]
    );
    assert!(check_usage(root, &checkpointed).1 < advanced_bytes);
    let (status, error) = watch.exit().await;
    assert!(status.success(), "{error}");
    assert!(lines.recv().await.is_none());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_workspace_stops_when_the_consumer_closes_its_pipe_while_idle() {
    let roots = Roots::new();
    let (_, _, stop, task) = start_client_server(&roots).await;
    let mut watch = WatchProcess::spawn(
        &roots.0,
        &["--interval-ms", "60000", "--wait-readable", "5"],
    );
    let mut first = BufReader::new(watch.0.stdout.take().unwrap());
    let line = tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        first.read_line(&mut line).unwrap();
        line
    });
    let line = timeout(Duration::from_secs(5), line)
        .await
        .unwrap()
        .unwrap();
    if line.is_empty() {
        let (_, error) = watch.exit().await;
        panic!("watcher exited before initial status: {error}");
    }
    let first: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(first["published_commit"], "0");
    let (status, error) = watch.exit().await;
    assert!(status.success(), "{error}");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_workspace_waits_for_a_cut_reconnects_on_restart_and_rejects_another_instance() {
    let roots = Roots::new();
    let root = &roots.0;
    let mut watch = WatchProcess::spawn(
        root,
        &[
            "--wait-readable",
            "5",
            "--min-commit",
            "2",
            "--interval-ms",
            "100",
        ],
    );
    let mut lines = watch.take_lines();
    assert!(
        timeout(Duration::from_millis(150), lines.recv())
            .await
            .is_err()
    );
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let registration = register_fixture(address, &auth).await;
    let first = frame(&mut watch, &mut lines).await;
    assert_eq!(first["published_commit"], registration["published_commit"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert!(
        timeout(Duration::from_millis(250), lines.recv())
            .await
            .is_err()
    );

    let (_, _, stop, task) = start_client_server(&roots).await;
    let regained = frame(&mut watch, &mut lines).await;
    assert_eq!(regained["instance_id"], first["instance_id"]);
    assert_eq!(regained["published_commit"], first["published_commit"]);
    assert_eq!(regained["checkpoint"], first["checkpoint"]);
    assert_eq!(
        regained["usage"]["active_wal_bytes"],
        first["usage"]["active_wal_bytes"]
    );
    assert_ne!(regained["run_id"], first["run_id"]);
    let original_path = root.join("runtime/session.json");
    let original = fs::read(&original_path).unwrap();
    let unrelated = Roots::with_instance(
        Id::new("aaa15fd3-514b-4fd0-9e14-ea01defcace0").unwrap(),
        StoreOptions::default(),
    );
    let (_, _, unrelated_stop, unrelated_task) = start_client_server(&unrelated).await;
    let next = root.join("runtime/next");
    fs::copy(unrelated.0.join("runtime/session.json"), &next).unwrap();
    fs::rename(next, &original_path).unwrap();
    let (status, error) = watch.exit().await;
    assert!(
        !status.success() && error.contains("WORKSPACE_INSTANCE_MISMATCH"),
        "{error}"
    );
    assert!(lines.recv().await.is_none());
    fs::write(&original_path, original).unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    unrelated_stop.send(()).unwrap();
    unrelated_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_workspace_drops_retired_replies_and_refuses_a_current_wal_regression() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    register_fixture(address, &auth).await;
    let original_status = status(address, &auth).await;
    let path = root.join("runtime/session.json");
    let original_session = fs::read(&path).unwrap();
    let original: Value = serde_json::from_slice(&original_session).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut retired = original.clone();
    retired["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&path, retired.to_string()).unwrap();
    let next_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut replacement = original.clone();
    replacement["address"] = json!(next_listener.local_addr().unwrap().to_string());
    let (parked, hold) = oneshot::channel();
    let (released, rotate) = oneshot::channel();
    let mut bogus = original_status.clone();
    bogus["published_commit"] = json!("9999");
    let relay = tokio::spawn(async move {
        timeout(Duration::from_secs(5), async {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, request, _) = relay_request(stream, address).await;
            assert_eq!(request, "GET /api/v1/status HTTP/1.1\r\n");
            relay_reply(stream, 200, &original_status.to_string()).await;
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, request, _) = relay_request(stream, address).await;
            assert_eq!(request, "GET /api/v1/status HTTP/1.1\r\n");
            parked.send(()).unwrap();
            rotate.await.unwrap();
            relay_reply(stream, 200, &bogus.to_string()).await;
        })
        .await
        .unwrap();
    });
    let mut watch = WatchProcess::spawn(root, &["--interval-ms", "100"]);
    let mut lines = watch.take_lines();
    let first = frame(&mut watch, &mut lines).await;
    timeout(Duration::from_secs(5), hold)
        .await
        .unwrap()
        .unwrap();
    let mut regressed = first.clone();
    regressed["usage"]["active_wal_bytes"] =
        json!((counter(&first["usage"]["active_wal_bytes"]) - 1).to_string());
    let next = path.with_file_name("next");
    fs::copy(&path, &next).unwrap();
    fs::write(&next, replacement.to_string()).unwrap();
    fs::rename(next, &path).unwrap();
    released.send(()).unwrap();
    let new_relay = tokio::spawn(async move {
        timeout(Duration::from_secs(5), async {
            let (stream, _) = next_listener.accept().await.unwrap();
            let (stream, request, _) = relay_request(stream, address).await;
            assert_eq!(request, "GET /api/v1/status HTTP/1.1\r\n");
            relay_reply(stream, 200, &regressed.to_string()).await;
        })
        .await
        .unwrap();
    });
    let (status, error) = watch.exit().await;
    assert!(
        !status.success() && error.contains("WORKSPACE_CHANGED"),
        "{error}"
    );
    assert!(
        lines.recv().await.is_none(),
        "the watcher printed a retired or regressed status"
    );
    relay.await.unwrap();
    new_relay.await.unwrap();
    fs::write(path, original_session).unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
