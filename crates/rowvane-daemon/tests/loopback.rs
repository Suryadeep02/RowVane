#![cfg(unix)]

#[path = "../../rowvane-core/tests/oracle_support/mod.rs"]
mod oracle_support;

#[path = "loopback/backup_inventory.rs"]
mod backup_inventory;
#[path = "loopback/catalog_dependencies.rs"]
mod catalog_dependencies;
#[path = "loopback/check_add_column.rs"]
mod check_add_column;
#[path = "loopback/checkpoint_profile.rs"]
mod checkpoint_profile;
#[path = "loopback/gateway_receipt.rs"]
mod gateway_receipt;
#[path = "loopback/init_workspace.rs"]
mod init_workspace;
#[path = "loopback/keyed_result_comparison.rs"]
mod keyed_result_comparison;
#[path = "loopback/live_doctor.rs"]
mod live_doctor;
#[path = "loopback/live_read_wait.rs"]
mod live_read_wait;
#[path = "loopback/managed_client.rs"]
mod managed_client;
#[path = "loopback/prepare_csv_snapshot.rs"]
mod prepare_csv_snapshot;
#[path = "loopback/prepare_transaction.rs"]
mod prepare_transaction;
#[path = "loopback/prepare_view.rs"]
mod prepare_view;
#[path = "loopback/query_preview.rs"]
mod query_preview;
#[path = "loopback/report_pair.rs"]
mod report_pair;
#[path = "loopback/result_snapshot_csv.rs"]
mod result_snapshot_csv;
#[path = "loopback/rolling_clock_check.rs"]
mod rolling_clock_check;
#[path = "loopback/source_batch_check.rs"]
mod source_batch_check;
#[path = "loopback/source_batch_submission.rs"]
mod source_batch_submission;
#[path = "loopback/source_control_check.rs"]
mod source_control_check;
#[path = "loopback/source_enrollment.rs"]
mod source_enrollment;
#[path = "loopback/source_handoff.rs"]
mod source_handoff;
#[path = "loopback/source_key.rs"]
mod source_key;
#[path = "loopback/table_inspection.rs"]
mod table_inspection;
#[path = "loopback/table_transfer.rs"]
mod table_transfer;
#[path = "loopback/transaction_check.rs"]
mod transaction_check;
#[path = "loopback/workspace_capacity.rs"]
mod workspace_capacity;
#[path = "loopback/workspace_recovery.rs"]
mod workspace_recovery;
#[path = "loopback/write_export.rs"]
mod write_export;
#[path = "loopback/writer_pressure.rs"]
mod writer_pressure;

use rowvane_core::{
    durable::Id,
    storage::{EngineStore, StoreOptions},
};
use rowvane_daemon::Server;
use serde_json::Value;
use std::{fs, net::SocketAddr, os::unix::fs::DirBuilderExt, path::PathBuf};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
    time::timeout,
};

struct Roots(PathBuf);
impl Roots {
    fn new() -> Self {
        Self::with_options(StoreOptions::default())
    }

    fn with_options(options: StoreOptions) -> Self {
        Self::with_instance(
            Id::new("24460d1e-a893-4c7d-ad9d-f8ef93bf9a74").unwrap(),
            options,
        )
    }

    fn with_instance(instance: Id, options: StoreOptions) -> Self {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).unwrap();
        let root =
            std::env::temp_dir().join(format!("rowvane-api-{:032x}", u128::from_be_bytes(nonce)));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        fs::DirBuilder::new()
            .mode(0o700)
            .create(root.join("runtime"))
            .unwrap();
        drop(EngineStore::initialize(root.join("data"), instance, options).unwrap());
        Self(root)
    }
}
impl Drop for Roots {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn exchange(address: SocketAddr, request: &str) -> (u16, Value) {
    let (status, body) = exchange_text(address, request).await;
    (status, serde_json::from_str(&body).unwrap())
}

async fn exchange_text(address: SocketAddr, request: &str) -> (u16, String) {
    let mut response = Vec::new();
    timeout(std::time::Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        stream.read_to_end(&mut response).await.unwrap();
    })
    .await
    .unwrap();
    let response = std::str::from_utf8(&response).unwrap();
    let (header, body) = response.split_once("\r\n\r\n").unwrap();
    let status = header.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, body.to_owned())
}

fn persisted_bytes(path: &std::path::Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut files = std::collections::BTreeMap::new();
    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        let file_type = entry.file_type().unwrap();
        if file_type.is_dir() {
            files.extend(persisted_bytes(&entry.path()));
        } else if file_type.is_file() {
            files.insert(entry.path(), fs::read(entry.path()).unwrap());
        }
    }
    files
}

async fn wait_open(address: SocketAddr, auth: &str) {
    timeout(std::time::Duration::from_secs(5), async {
        let get = format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
        loop {
            match exchange(address, &get).await.0 {
                200 => break,
                503 => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
                status => panic!("unexpected startup status {status}"),
            }
        }
    })
    .await
    .unwrap();
}

async fn run_submit(root: &std::path::Path, request: bool) -> std::process::Output {
    run_client(root, "submit", request).await
}

async fn run_catalog_apply(root: &std::path::Path) -> std::process::Output {
    run_catalog_command(root, "apply-catalog").await
}

async fn run_catalog_command(root: &std::path::Path, command: &str) -> std::process::Output {
    run_cli(
        root,
        &[
            command,
            "--runtime-dir",
            "runtime",
            "--manifest",
            "catalog.json",
        ],
    )
    .await
}

async fn run_catalog_export(
    root: &std::path::Path,
    output: &str,
    consent: bool,
) -> std::process::Output {
    let (root, output) = (root.to_owned(), output.to_owned());
    tokio::task::spawn_blocking(move || {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"));
        command.current_dir(root).args([
            "export-catalog",
            "--runtime-dir",
            "runtime",
            "--output",
            &output,
        ]);
        if consent {
            command.args(["--confirm-plaintext", "yes"]);
        }
        command.output().unwrap()
    })
    .await
    .unwrap()
}

async fn compare_catalogs(
    root: &std::path::Path,
    before: &str,
    after: &str,
) -> std::process::Output {
    run_cli(
        root,
        &["compare-catalog", "--before", before, "--after", after],
    )
    .await
}

async fn catalog_fixture_post(address: SocketAddr, auth: &str, route: &str, value: Value) -> Value {
    let body = value.to_string();
    let request = format!(
        "POST /api/v1/{route} HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let (code, reply) = exchange(address, &request).await;
    assert_eq!(code, 200, "{reply}");
    reply
}

async fn run_cli(root: &std::path::Path, args: &[&str]) -> std::process::Output {
    let root = root.to_owned();
    let args = args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>();
    tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
            .current_dir(root)
            .args(args)
            .output()
            .unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn live_status_reads_one_authenticated_cut_across_restart() {
    use serde_json::json;

    let roots = Roots::new();
    let data = roots.0.join("data");
    let runtime = roots.0.join("runtime");
    let session_path = runtime.join("session.json");
    let live = [
        "status",
        "--runtime-dir",
        "runtime",
        "--require-ready",
        "yes",
    ];
    let stopped = ["status", "--data-dir", "data"];
    let server = Server::bind("127.0.0.1:0".parse().unwrap(), &data, &runtime)
        .await
        .unwrap();
    let (address, auth, stop, task) = start_submit_server(server, &roots.0).await;
    let original_session: Value =
        serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed = original_session.clone();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    let session_bytes = relayed.to_string();
    fs::write(&session_path, &session_bytes).unwrap();
    let authorized = auth.clone();
    let relay = tokio::spawn(async move {
        for scenario in ["ready", "building", "building", "wrong run"] {
            let (socket, _) = listener.accept().await.unwrap();
            let (socket, method, request) = relay_request(socket, address).await;
            assert_eq!(method, "GET /api/v1/status HTTP/1.1\r\n");
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains(&authorized.to_ascii_lowercase())
            );
            let (code, mut response) = exchange(address, &request).await;
            assert_eq!(code, 200);
            if scenario == "building" {
                response["view_build"] = json!({
                    "operation_id":"6e38fc04-a890-4c01-9b03-1a4e88f9e9b9",
                    "view_id":"cb6ebd6a-a374-484d-8468-296ae83c2608","phase":"building",
                });
            }
            if scenario == "wrong run" {
                response["run_id"] = json!("569e8a5b-0820-4ec4-a32b-da5b731bc7ea");
            }
            relay_reply(socket, code, &response.to_string()).await;
        }
    });
    let before_files = fs::read_dir(&runtime).unwrap().count();
    let initial = submit_receipt(run_cli(&roots.0, &live).await);
    let busy = submit_receipt(run_cli(&roots.0, &["status", "--runtime-dir", "runtime"]).await);
    assert_eq!(busy["ready"], false);
    assert_eq!(busy["view_build"]["phase"], "building");
    let busy_gate = run_cli(&roots.0, &live).await;
    assert!(!busy_gate.status.success() && busy_gate.stdout.is_empty());
    assert!(String::from_utf8_lossy(&busy_gate.stderr).contains("WORKSPACE_NOT_READY"));
    let wrong_run = run_cli(&roots.0, &live).await;
    assert!(!wrong_run.status.success() && wrong_run.stdout.is_empty());
    assert!(String::from_utf8_lossy(&wrong_run.stderr).contains("CLIENT_PROTOCOL"));
    relay.await.unwrap();
    assert_eq!(initial["run_id"], original_session["run_id"]);
    assert_eq!(initial["lifecycle"], "ready");
    assert_eq!(initial["ready"], true);
    assert_eq!(initial["published_commit"], "0");
    assert_eq!(fs::read_to_string(&session_path).unwrap(), session_bytes);
    assert_eq!(fs::read_dir(&runtime).unwrap().count(), before_files);
    assert!(
        !initial
            .to_string()
            .contains(original_session["bearer_token"].as_str().unwrap())
    );
    fs::write(&session_path, original_session.to_string()).unwrap();
    assert!(!run_cli(&roots.0, &stopped).await.status.success());

    catalog_fixture_post(address, &auth, "producers", json!({
        "producer_id":"2fcd3883-9998-4377-a3e3-0ea3b79b0baf","definition":{"label":"status fixture"},
    })).await;
    catalog_fixture_post(address, &auth, "admin/checkpoints", json!({})).await;
    let current = submit_receipt(run_cli(&roots.0, &live).await);
    assert_eq!(current["published_commit"], "1");
    assert_eq!(current["checkpoint"]["cut"], "1");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let cold = submit_receipt(run_cli(&roots.0, &stopped).await);
    assert_eq!(cold["published_commit"], "1");
    assert_eq!(cold["lifecycle"], "closed");
    assert!(cold.get("run_id").is_none());

    let server = Server::bind("127.0.0.1:0".parse().unwrap(), &data, &runtime)
        .await
        .unwrap();
    let (address, _, stop, task) = start_submit_server(server, &roots.0).await;
    let current_session = fs::read(&session_path).unwrap();
    let resumed = submit_receipt(run_cli(&roots.0, &live).await);
    assert_ne!(resumed["run_id"], initial["run_id"]);
    assert_eq!(resumed["instance_id"], initial["instance_id"]);
    assert_eq!(resumed["published_commit"], current["published_commit"]);
    let mut stale = original_session;
    stale["address"] = json!(address.to_string());
    fs::write(&session_path, stale.to_string()).unwrap();
    let denied = run_cli(&roots.0, &live).await;
    assert!(!denied.status.success() && denied.stdout.is_empty());
    assert!(String::from_utf8_lossy(&denied.stderr).contains("UNAUTHORIZED"));
    fs::write(&session_path, current_session).unwrap();
    for args in [
        ["status", "--runtime-dir", "runtime", "--data-dir", "data"],
        ["status", "--data-dir", "data", "--require-ready", "yes"],
        [
            "status",
            "--runtime-dir",
            "runtime",
            "--require-ready",
            "no",
        ],
    ] {
        let rejected = run_cli(&roots.0, &args).await;
        assert!(!rejected.status.success() && rejected.stdout.is_empty());
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_status_waits_for_a_session_and_write_readiness() {
    use serde_json::json;
    use std::time::Duration;

    let roots = Roots::new();
    let waiter_runtime = roots.0.join("waiter");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&waiter_runtime)
        .unwrap();
    let root = roots.0.clone();
    let waiter = tokio::spawn(async move {
        run_cli(
            &root,
            &["status", "--runtime-dir", "waiter", "--wait-ready", "5"],
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !waiter.is_finished(),
        "the waiter exited before the private session appeared"
    );

    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
    )
    .await
    .unwrap();
    let (address, auth, stop, task) = start_submit_server(server, &roots.0).await;
    let session_path = roots.0.join("runtime/session.json");
    let original: Value = serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
    let publish_waiter_session = |session: &Value| {
        let staged = waiter_runtime.join("staged");
        fs::copy(&session_path, &staged).unwrap();
        fs::write(&staged, session.to_string()).unwrap();
        fs::rename(staged, waiter_runtime.join("session.json")).unwrap();
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed = original.clone();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    publish_waiter_session(&relayed);
    let authorized = auth.clone();
    let relay = tokio::spawn(async move {
        for step in ["starting", "building", "ready"] {
            let (socket, _) = listener.accept().await.unwrap();
            let (socket, method, request) = relay_request(socket, address).await;
            assert_eq!(method, "GET /api/v1/status HTTP/1.1\r\n");
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains(&authorized.to_ascii_lowercase())
            );
            let (code, mut reply) = exchange(address, &request).await;
            assert_eq!(code, 200);
            if step == "starting" {
                relay_reply(socket, 503, r#"{"error":{"code":"NOT_READY"}}"#).await;
                continue;
            }
            if step == "building" {
                reply["view_build"] = json!({
                    "operation_id":"6e38fc04-a890-4c01-9b03-1a4e88f9e9b9","phase":"building",
                });
            }
            relay_reply(socket, code, &reply.to_string()).await;
        }
    });
    let output = timeout(Duration::from_secs(6), waiter)
        .await
        .unwrap()
        .unwrap();
    let ready = submit_receipt(output);
    assert_eq!(ready["run_id"], original["run_id"]);
    assert_eq!(ready["published_commit"], "0");
    assert_eq!(ready["ready"], true);
    assert!(
        !ready
            .to_string()
            .contains(original["bearer_token"].as_str().unwrap())
    );
    assert_eq!(fs::read_dir(&waiter_runtime).unwrap().count(), 1);
    relay.await.unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    publish_waiter_session(&relayed);
    let (request_seen, before_restart) = oneshot::channel();
    let (published, after_restart) = oneshot::channel();
    let relay = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (socket, method, request) = relay_request(socket, address).await;
        assert_eq!(method, "GET /api/v1/status HTTP/1.1\r\n");
        assert!(
            request
                .to_ascii_lowercase()
                .contains(&auth.to_ascii_lowercase())
        );
        let (code, mut reply) = exchange(address, &request).await;
        assert_eq!(code, 200);
        reply["view_build"] = json!({
            "operation_id":"6e38fc04-a890-4c01-9b03-1a4e88f9e9b9","phase":"building",
        });
        relay_reply(socket, code, &reply.to_string()).await;
        let (socket, _) = listener.accept().await.unwrap();
        let (socket, method, request) = relay_request(socket, address).await;
        assert_eq!(method, "GET /api/v1/status HTTP/1.1\r\n");
        assert!(
            request
                .to_ascii_lowercase()
                .contains(&auth.to_ascii_lowercase())
        );
        let (code, mut delayed) = exchange(address, &request).await;
        assert_eq!(code, 200);
        delayed["lifecycle"] = json!("reconciliation_required");
        request_seen.send(()).unwrap();
        after_restart.await.unwrap();
        relay_reply(socket, code, &delayed.to_string()).await;
    });
    let root = roots.0.clone();
    let waiter = tokio::spawn(async move {
        run_cli(
            &root,
            &["status", "--runtime-dir", "waiter", "--wait-ready", "5"],
        )
        .await
    });
    timeout(Duration::from_secs(5), before_restart)
        .await
        .unwrap()
        .unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
    )
    .await
    .unwrap();
    let (_, _, stop, task) = start_submit_server(server, &roots.0).await;
    let restarted: Value = serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
    publish_waiter_session(&restarted);
    published.send(()).unwrap();
    let output = timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap();
    let resumed = submit_receipt(output);
    assert_ne!(resumed["run_id"], ready["run_id"]);
    assert_eq!(resumed["run_id"], restarted["run_id"]);
    assert_eq!(resumed["instance_id"], ready["instance_id"]);
    assert_eq!(resumed["published_commit"], ready["published_commit"]);
    assert_eq!(resumed["ready"], true);
    relay.await.unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_status_wait_does_not_return_a_reply_for_a_replaced_session() {
    use serde_json::json;
    use std::{os::unix::fs::symlink, time::Duration};

    let roots = Roots::new();
    let runtime = roots.0.join("runtime");
    let session = runtime.join("session.json");
    let alias = roots.0.join("alias");
    let replacement = roots.0.join("replacement/runtime");
    fs::create_dir_all(&replacement).unwrap();
    symlink(".", &alias).unwrap();
    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &runtime,
    )
    .await
    .unwrap();
    let (address, auth, stop, task) = start_submit_server(server, &roots.0).await;
    let original = fs::read(&session).unwrap();
    for (scenario, expected) in [("token", "UNAUTHORIZED"), ("ancestor", "WORKSPACE_CHANGED")] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut relayed: Value = serde_json::from_slice(&original).unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&session, relayed.to_string()).unwrap();
        let path = session.clone();
        let alias = alias.clone();
        let authorized = auth.clone();
        let mut stale: Value = serde_json::from_slice(&original).unwrap();
        let relay = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (socket, method, request) = relay_request(socket, address).await;
            assert_eq!(method, "GET /api/v1/status HTTP/1.1\r\n");
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains(&authorized.to_ascii_lowercase())
            );
            let (code, reply) = exchange(address, &request).await;
            assert_eq!(code, 200);
            if scenario == "token" {
                let staged = path.with_extension("staged");
                stale["bearer_token"] = json!("1".repeat(64));
                fs::copy(&path, &staged).unwrap();
                fs::write(&staged, stale.to_string()).unwrap();
                fs::rename(staged, path).unwrap();
            } else {
                let staged = alias.with_extension("staged");
                symlink("replacement", &staged).unwrap();
                fs::rename(staged, alias).unwrap();
            }
            relay_reply(socket, code, &reply.to_string()).await;
        });
        let output = timeout(
            Duration::from_secs(5),
            run_cli(
                &roots.0,
                &[
                    "status",
                    "--runtime-dir",
                    "alias/runtime",
                    "--wait-ready",
                    "3",
                ],
            ),
        )
        .await
        .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && output.stdout.is_empty() && stderr.contains(expected),
            "{scenario}: {stderr}"
        );
        relay.await.unwrap();
    }
    fs::write(&session, original).unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_status_wait_is_bounded_and_refuses_unsafe_or_terminal_status() {
    use serde_json::json;
    use std::{os::unix::fs::PermissionsExt, time::Duration};

    let roots = Roots::new();
    let runtime = roots.0.join("runtime");
    let path = runtime.join("session.json");
    let wait = ["status", "--runtime-dir", "runtime", "--wait-ready", "1"];
    let refusal = |output: std::process::Output, code: &str| {
        assert!(!output.status.success() && output.stdout.is_empty());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(code), "{stderr}");
    };
    for (args, message) in [
        (
            vec!["status", "--data-dir", "data", "--wait-ready", "1"],
            "needs --runtime-dir",
        ),
        (
            vec!["status", "--runtime-dir", "runtime", "--wait-ready", "0"],
            "positive",
        ),
        (
            vec![
                "status",
                "--runtime-dir",
                "runtime",
                "--wait-ready",
                "1",
                "--require-ready",
                "yes",
            ],
            "choose",
        ),
    ] {
        refusal(run_cli(&roots.0, &args).await, message);
    }
    refusal(run_cli(&roots.0, &wait).await, "WORKSPACE_READY_TIMEOUT");
    fs::set_permissions(&runtime, fs::Permissions::from_mode(0o755)).unwrap();
    refusal(run_cli(&roots.0, &wait).await, "CLIENT_STORAGE");
    fs::set_permissions(&runtime, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(&path, b"bad json").unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    refusal(run_cli(&roots.0, &wait).await, "CLIENT_SESSION");
    fs::remove_file(&path).unwrap();
    std::os::unix::fs::symlink("absent", &path).unwrap();
    refusal(run_cli(&roots.0, &wait).await, "CLIENT_SESSION");
    fs::remove_file(&path).unwrap();

    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &runtime,
    )
    .await
    .unwrap();
    let (address, auth, stop, task) = start_submit_server(server, &roots.0).await;
    let bytes = fs::read(&path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut session: Value = serde_json::from_slice(&bytes).unwrap();
    session["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&path, session.to_string()).unwrap();
    let relay = tokio::spawn(async move {
        for step in [
            "held",
            "guarded",
            "faulted",
            "unauthorized",
            "wrong run",
            "building",
            "regressed",
        ] {
            let (socket, _) = listener.accept().await.unwrap();
            let (mut socket, method, request) = relay_request(socket, address).await;
            assert_eq!(method, "GET /api/v1/status HTTP/1.1\r\n");
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains(&auth.to_ascii_lowercase())
            );
            if step == "held" {
                let ended = timeout(Duration::from_secs(3), socket.read_u8())
                    .await
                    .unwrap();
                assert_eq!(ended.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
                continue;
            }
            let (code, mut reply) = exchange(address, &request).await;
            assert_eq!(code, 200);
            match step {
                "guarded" => reply["lifecycle"] = json!("reconciliation_required"),
                "faulted" => reply["lifecycle"] = json!("faulted"),
                "unauthorized" => {
                    relay_reply(socket, 401, r#"{"error":{"code":"UNAUTHORIZED"}}"#).await;
                    continue;
                }
                "wrong run" => reply["run_id"] = json!("569e8a5b-0820-4ec4-a32b-da5b731bc7ea"),
                "building" => {
                    reply["published_commit"] = json!("1");
                    reply["view_build"] = json!({
                        "operation_id":"6e38fc04-a890-4c01-9b03-1a4e88f9e9b9","phase":"building",
                    });
                }
                _ => {}
            }
            relay_reply(socket, code, &reply.to_string()).await;
        }
    });
    for expected in [
        "WORKSPACE_READY_TIMEOUT",
        "WORKSPACE_NOT_READY",
        "WORKSPACE_NOT_READY",
        "UNAUTHORIZED",
        "CLIENT_PROTOCOL",
        "WORKSPACE_CHANGED",
    ] {
        let output = timeout(Duration::from_secs(4), run_cli(&roots.0, &wait))
            .await
            .unwrap();
        refusal(output, expected);
    }
    relay.await.unwrap();
    fs::write(path, bytes).unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_checkpoint_confirms_a_cut_and_recovers_after_losing_the_reply() {
    use serde_json::json;

    let roots = Roots::new();
    let data = roots.0.join("data");
    let runtime = roots.0.join("runtime");
    let session_path = runtime.join("session.json");
    let checkpoint = ["checkpoint", "--runtime-dir", "runtime"];
    let status = ["status", "--runtime-dir", "runtime"];
    let server = Server::bind("127.0.0.1:0".parse().unwrap(), &data, &runtime)
        .await
        .unwrap();
    let (address, auth, stop, task) = start_submit_server(server, &roots.0).await;
    let register = |producer| {
        catalog_fixture_post(
            address,
            &auth,
            "producers",
            json!({
                "producer_id":producer,"definition":{"label":"checkpoint fixture"},
            }),
        )
    };
    register("2fcd3883-9998-4377-a3e3-0ea3b79b0baf").await;
    let first = submit_receipt(run_cli(&roots.0, &checkpoint).await);
    assert_eq!(first["outcome"], "completed");
    assert_eq!(first["cut"], "1");
    assert_eq!(first["already_current"], false);
    let observed = submit_receipt(run_cli(&roots.0, &status).await);
    assert_eq!(observed["published_commit"], first["cut"]);
    assert_eq!(observed["checkpoint"]["generation"], first["generation"]);
    let repeated = submit_receipt(run_cli(&roots.0, &checkpoint).await);
    assert_eq!(repeated["already_current"], true);
    assert_eq!(repeated["generation"], first["generation"]);

    register("5a2ae506-8355-488d-940a-45bbf381702a").await;
    let session = fs::read(&session_path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let relay = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (socket, request, forwarded) = relay_request(socket, address).await;
        assert_eq!(request, "GET /api/v1/status HTTP/1.1\r\n");
        let (code, response) = exchange_text(address, &forwarded).await;
        relay_reply(socket, code, &response).await;
        let (socket, _) = listener.accept().await.unwrap();
        let (socket, request, forwarded) = relay_request(socket, address).await;
        assert_eq!(request, "POST /api/v1/admin/checkpoints HTTP/1.1\r\n");
        let (code, receipt) = exchange(address, &forwarded).await;
        assert_eq!(code, 200);
        drop(socket);
        assert!(
            timeout(std::time::Duration::from_millis(250), listener.accept())
                .await
                .is_err()
        );
        receipt
    });
    let lost = run_cli(&roots.0, &checkpoint).await;
    assert!(!lost.status.success() && lost.stdout.is_empty());
    assert!(String::from_utf8_lossy(&lost.stderr).contains("CHECKPOINT_OUTCOME_UNKNOWN"));
    let recovered = relay.await.unwrap();
    assert_eq!(recovered["cut"], "2");
    assert_eq!(recovered["already_current"], false);
    fs::write(&session_path, &session).unwrap();
    let observed = submit_receipt(run_cli(&roots.0, &status).await);
    assert_eq!(observed["checkpoint"]["cut"], recovered["cut"]);
    assert_eq!(
        observed["checkpoint"]["generation"],
        recovered["generation"]
    );

    let mut zero_bytes = recovered.clone();
    zero_bytes["already_current"] = json!(true);
    zero_bytes["bytes"] = json!("0");
    let mut unexpected_generation = recovered.clone();
    let generation = recovered["generation"]
        .as_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    unexpected_generation["generation"] = json!((generation + 1).to_string());
    for (code, response, expected) in [
        (
            503,
            json!({"error":{"code":"OUTCOME_UNKNOWN"}}),
            "recover the engine before checking checkpoint publication",
        ),
        (
            409,
            json!({"error":{"code":"CHECKPOINT_RESOURCE_LIMIT"}}),
            "CHECKPOINT_RESOURCE_LIMIT",
        ),
        (200, zero_bytes, "CHECKPOINT_OUTCOME_UNKNOWN"),
        (200, unexpected_generation, "CHECKPOINT_OUTCOME_UNKNOWN"),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&session_path, relayed.to_string()).unwrap();
        let relay = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (socket, request, forwarded) = relay_request(socket, address).await;
            assert_eq!(request, "GET /api/v1/status HTTP/1.1\r\n");
            let (status, body) = exchange_text(address, &forwarded).await;
            relay_reply(socket, status, &body).await;
            let (socket, _) = listener.accept().await.unwrap();
            let (socket, request, _) = relay_request(socket, address).await;
            assert_eq!(request, "POST /api/v1/admin/checkpoints HTTP/1.1\r\n");
            relay_reply(socket, code, &response.to_string()).await;
        });
        let refused = run_cli(&roots.0, &checkpoint).await;
        assert!(!refused.status.success() && refused.stdout.is_empty());
        let error = String::from_utf8_lossy(&refused.stderr);
        assert!(error.contains(expected), "{error}");
        relay.await.unwrap();
    }
    fs::write(&session_path, session).unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let cold = submit_receipt(run_cli(&roots.0, &["checkpoint", "--data-dir", "data"]).await);
    assert_eq!(cold["already_current"], true);
    assert_eq!(cold["generation"], recovered["generation"]);
    assert!(cold.get("run_id").is_none());

    let server = Server::bind("127.0.0.1:0".parse().unwrap(), &data, &runtime)
        .await
        .unwrap();
    let (_, _, stop, task) = start_submit_server(server, &roots.0).await;
    let restarted = submit_receipt(run_cli(&roots.0, &status).await);
    assert_ne!(restarted["run_id"], observed["run_id"]);
    assert_eq!(restarted["checkpoint"], observed["checkpoint"]);
    assert_eq!(restarted["published_commit"], recovered["cut"]);
    let mixed = run_cli(
        &roots.0,
        &[
            "checkpoint",
            "--runtime-dir",
            "runtime",
            "--data-dir",
            "data",
        ],
    )
    .await;
    assert!(!mixed.status.success() && mixed.stdout.is_empty());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

async fn run_live_export(
    root: &std::path::Path,
    view: &str,
    name: &str,
    confirm: bool,
) -> std::process::Output {
    let (root, view, name) = (root.to_owned(), view.to_owned(), name.to_owned());
    tokio::task::spawn_blocking(move || {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"));
        command.current_dir(root).args([
            "export-live-results",
            "--runtime-dir",
            "runtime",
            "--view",
            &view,
            "--name",
            &name,
        ]);
        if confirm {
            command.args(["--confirm-plaintext", "yes"]);
        }
        command.output().unwrap()
    })
    .await
    .unwrap()
}

async fn run_import_inspection(root: &std::path::Path, source: &str) -> std::process::Output {
    let root = root.to_owned();
    let source = source.to_owned();
    tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
            .current_dir(root)
            .args([
                "inspect-import",
                "--runtime-dir",
                "runtime",
                "--source",
                &source,
                "--partition",
                "0",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap()
}

async fn relay_authenticated_reads(
    listener: tokio::net::TcpListener,
    address: SocketAddr,
    auth: String,
    paths: Vec<(&'static str, String)>,
) {
    for (method, path) in paths {
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, first, forwarded) = relay_request(stream, address).await;
        assert_eq!(first, format!("{method} {path} HTTP/1.1\r\n"));
        let authorization = forwarded.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("authorization")
                .then_some(value.trim())
        });
        assert_eq!(
            authorization,
            auth.trim_end().strip_prefix("Authorization: ")
        );
        let (code, body) = exchange_text(address, &forwarded).await;
        relay_reply(stream, code, &body).await;
    }
}

async fn run_client(
    root: &std::path::Path,
    command_name: &'static str,
    request: bool,
) -> std::process::Output {
    let root = root.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"));
        command.current_dir(root).args([
            command_name,
            "--runtime-dir",
            "runtime",
            "--client-dir",
            "client",
        ]);
        if request {
            command.args(["--request", "batch.json"]);
        }
        command.output().unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn native_submit_bootstraps_before_the_guarded_cut_and_recovers_from_a_rejection() {
    use serde_json::json;
    let roots = Roots::new();
    prepare_batch(&roots);
    let (_, _, stop, task) = start_client_server(&roots).await;
    let batch = roots.0.join("batch.json");
    fs::write(&batch, br#"{"expected_commit":"0","mutations":[]}"#).unwrap();
    let unregistered = run_submit(&roots.0, true).await;
    assert!(!unregistered.status.success());
    assert!(String::from_utf8_lossy(&unregistered.stderr).contains("CLIENT_NOT_REGISTERED"));
    let registered = submit_receipt(run_client(&roots.0, "register-client", false).await);
    assert_eq!(registered["published_commit"], "1");
    let stale = run_submit(&roots.0, true).await;
    assert!(!stale.status.success());
    assert!(String::from_utf8_lossy(&stale.stderr).contains("CONFLICT"));
    fs::write(
        &batch,
        json!({"expected_commit":registered["published_commit"],"mutations":[]}).to_string(),
    )
    .unwrap();
    let confirmed = submit_receipt(run_submit(&roots.0, true).await);
    assert_eq!(confirmed["producer_id"], registered["producer_id"]);
    assert_eq!(confirmed["sequence"], "1");
    assert_eq!(confirmed["receipt"]["commit"], "2");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_submit_removes_its_unpublished_staging_entry() {
    use std::{fs::OpenOptions, io::Write, os::unix::fs::OpenOptionsExt};
    let roots = Roots::new();
    prepare_batch(&roots);
    let (_, _, stop, task) = start_client_server(&roots).await;
    let retained = submit_receipt(run_submit(&roots.0, true).await);
    let interrupted = roots.0.join("client/client-state.tmp");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&interrupted)
        .unwrap();
    file.write_all(b"synthetic payload from an unpublished intermediate state")
        .unwrap();
    file.sync_all().unwrap();
    drop(file);
    assert_eq!(submit_receipt(run_submit(&roots.0, false).await), retained);
    assert!(!interrupted.exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

async fn start_client_server(
    roots: &Roots,
) -> (
    SocketAddr,
    String,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
    )
    .await
    .unwrap();
    start_submit_server(server, &roots.0).await
}

async fn start_submit_server(
    server: Server,
    root: &std::path::Path,
) -> (
    SocketAddr,
    String,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let address = server.local_addr();
    let session: Value =
        serde_json::from_slice(&fs::read(root.join("runtime/session.json")).unwrap()).unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
    let (stop, shutdown) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = shutdown.await;
    }));
    wait_open(address, &auth).await;
    (address, auth, stop, task)
}

#[tokio::test]
async fn native_submit_uses_the_released_workspace_authority() {
    use serde_json::json;
    let roots = Roots::new();
    prepare_batch(&roots);
    fs::DirBuilder::new()
        .mode(0o700)
        .create(roots.0.join("gateway"))
        .unwrap();
    let server = Server::bind_gateway(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
        &roots.0.join("gateway"),
    )
    .await
    .unwrap();
    let (_, _, stop, task) = start_submit_server(server, &roots.0).await;
    let prior = submit_receipt(run_submit(&roots.0, true).await);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let stopped = |args: &[&str]| {
        submit_receipt(
            std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
                .current_dir(&roots.0)
                .args(args)
                .output()
                .unwrap(),
        )
    };
    stopped(&[
        "backup-workspace",
        "--data-dir",
        "data",
        "--gateway-dir",
        "gateway",
        "--package",
        "backup",
    ]);
    stopped(&[
        "restore-workspace",
        "--package",
        "backup",
        "--workspace-dir",
        "restored",
    ]);
    let report = stopped(&["inspect-workspace-recovery", "--workspace-dir", "restored"]);
    fs::write(
        roots.0.join("decisions.json"),
        json!({
            "operation_id":"d21544b9-32e1-4422-aa01-000000000009",
            "report_sha256":report["report_sha256"],
            "decisions":[],
        })
        .to_string(),
    )
    .unwrap();
    let decision = stopped(&[
        "record-workspace-decisions",
        "--workspace-dir",
        "restored",
        "--decisions",
        "decisions.json",
    ]);
    let release = stopped(&[
        "release-workspace",
        "--workspace-dir",
        "restored",
        "--receipt-sha256",
        decision["receipt_sha256"].as_str().unwrap(),
    ]);
    assert!(release["authority_epoch"].is_string());

    let server = Server::bind_gateway(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("restored/engine"),
        &roots.0.join("runtime"),
        &roots.0.join("restored/gateway"),
    )
    .await
    .unwrap();
    let (_, _, stop, task) = start_submit_server(server, &roots.0).await;
    let stale = run_submit(&roots.0, false).await;
    assert!(!stale.status.success());
    assert!(String::from_utf8_lossy(&stale.stderr).contains("CLIENT_RECONCILE"));
    fs::rename(roots.0.join("client"), roots.0.join("prior-client")).unwrap();
    fs::DirBuilder::new()
        .mode(0o700)
        .create(roots.0.join("client"))
        .unwrap();
    let fresh = submit_receipt(run_submit(&roots.0, true).await);
    assert_eq!(fresh["instance_id"], prior["instance_id"]);
    assert_ne!(fresh["producer_id"], prior["producer_id"]);
    assert_eq!(fresh["sequence"], "1");
    let checkpoint =
        submit_receipt(run_cli(&roots.0, &["checkpoint", "--runtime-dir", "runtime"]).await);
    assert_eq!(checkpoint["instance_id"], fresh["instance_id"]);
    assert_eq!(checkpoint["cut"], fresh["receipt"]["commit"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

fn submit_receipt(output: std::process::Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn prepare_batch(roots: &Roots) {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(roots.0.join("client"))
        .unwrap();
    fs::write(roots.0.join("batch.json"), br#"{"mutations":[]}"#).unwrap();
}

#[tokio::test]
async fn native_submit_reuses_its_producer_after_daemon_restart() {
    let roots = Roots::new();
    prepare_batch(&roots);
    let (_, _, stop, task) = start_client_server(&roots).await;
    let first = submit_receipt(run_submit(&roots.0, true).await);
    assert_eq!(first["sequence"], "1");
    assert_eq!(first["receipt"]["commit"], "2");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    assert_eq!(submit_receipt(run_submit(&roots.0, false).await), first);
    let second = submit_receipt(run_submit(&roots.0, true).await);
    assert_eq!(second["producer_id"], first["producer_id"]);
    assert_eq!(second["sequence"], "2");
    assert_eq!(second["receipt"]["commit"], "3");
    let status = format!(
        "GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}Connection: close\r\n\r\n"
    );
    let (code, status) = exchange(address, &status).await;
    assert_eq!(code, 200);
    assert_eq!(status["usage"]["registered_producers"], 1);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_submit_preserves_identity_when_producer_slots_are_full() {
    use rowvane_core::{
        durable::{MAX_PRODUCERS, RegistrationDefinition},
        storage::CommitOutcome,
    };
    let roots = Roots::new();
    prepare_batch(&roots);
    let mut engine = EngineStore::open(roots.0.join("data"), StoreOptions::default()).unwrap();
    for index in 0..MAX_PRODUCERS {
        let producer = Id::new(&format!("2fcd3883-9998-4377-a3e3-0ea3{index:08x}")).unwrap();
        assert!(matches!(
            engine.register_producer(
                producer,
                RegistrationDefinition {
                    label: "full fixture".into()
                }
            ),
            CommitOutcome::Committed(_)
        ));
    }
    drop(engine);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let client_file = roots.0.join("client/client-state.json");
    let listed = submit_receipt(
        run_cli(
            &roots.0,
            &["list-producer-slots", "--runtime-dir", "runtime"],
        )
        .await,
    );
    assert_eq!(listed["unallocated_capacity"], 0);
    let refused = run_cli(
        &roots.0,
        &[
            "register-client",
            "--runtime-dir",
            "runtime",
            "--client-dir",
            "client",
            "--slot",
            "1",
            "--generation",
            "1",
        ],
    )
    .await;
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("PRODUCER_LIMIT"));
    assert!(!client_file.exists());
    let first = run_submit(&roots.0, true).await;
    assert!(!first.status.success());
    assert!(String::from_utf8_lossy(&first.stderr).contains("PRODUCER_LIMIT"));
    let retained = fs::read(&client_file).unwrap();
    let repeat = run_submit(&roots.0, true).await;
    assert!(!repeat.status.success());
    assert!(String::from_utf8_lossy(&repeat.stderr).contains("PRODUCER_LIMIT"));
    assert_eq!(fs::read(&client_file).unwrap(), retained);
    let status = format!(
        "GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}Connection: close\r\n\r\n"
    );
    let (code, status) = exchange(address, &status).await;
    assert_eq!(code, 200);
    assert_eq!(status["usage"]["registered_producers"], MAX_PRODUCERS);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_submit_refuses_another_engine_without_replacing_client_state() {
    let roots = Roots::new();
    prepare_batch(&roots);
    let (_, _, stop, task) = start_client_server(&roots).await;
    submit_receipt(run_submit(&roots.0, true).await);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let client_file = roots.0.join("client/client-state.json");
    let prior = fs::read(&client_file).unwrap();
    fs::rename(roots.0.join("data"), roots.0.join("old-engine")).unwrap();
    drop(
        EngineStore::initialize(
            roots.0.join("data"),
            Id::new("31c632c8-5e92-4d78-a5e6-4629ac093e83").unwrap(),
            StoreOptions::default(),
        )
        .unwrap(),
    );
    let (_, _, stop, task) = start_client_server(&roots).await;
    let attempt = run_submit(&roots.0, true).await;
    assert!(!attempt.status.success());
    assert!(String::from_utf8_lossy(&attempt.stderr).contains("CLIENT_RECONCILE"));
    assert_eq!(fs::read(&client_file).unwrap(), prior);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_submit_refuses_a_regressed_cut_for_the_same_instance() {
    let roots = Roots::new();
    prepare_batch(&roots);
    let (_, _, stop, task) = start_client_server(&roots).await;
    let receipt = submit_receipt(run_submit(&roots.0, true).await);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let client_file = roots.0.join("client/client-state.json");
    let prior = fs::read(&client_file).unwrap();
    fs::rename(roots.0.join("data"), roots.0.join("later-engine")).unwrap();
    // A controlled old cut with the same identity leaves the client-side regression check
    // responsible for refusal. Normal paired restores also have a server-side write guard.
    drop(
        EngineStore::initialize(
            roots.0.join("data"),
            Id::new(receipt["instance_id"].as_str().unwrap()).unwrap(),
            StoreOptions::default(),
        )
        .unwrap(),
    );
    let (_, _, stop, task) = start_client_server(&roots).await;
    let attempt = run_submit(&roots.0, false).await;
    assert!(!attempt.status.success());
    assert!(String::from_utf8_lossy(&attempt.stderr).contains("CLIENT_RECONCILE"));
    assert_eq!(fs::read(&client_file).unwrap(), prior);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_submit_rejects_nonprivate_files_and_concurrent_use() {
    use std::{fs::OpenOptions, os::unix::fs::PermissionsExt};
    let roots = Roots::new();
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let session = roots.0.join("runtime/session.json");
    fs::set_permissions(&session, fs::Permissions::from_mode(0o644)).unwrap();
    let exposed = run_submit(&roots.0, true).await;
    assert!(!exposed.status.success());
    assert!(String::from_utf8_lossy(&exposed.stderr).contains("CLIENT_SESSION"));
    fs::set_permissions(&session, fs::Permissions::from_mode(0o600)).unwrap();

    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .open(roots.0.join("client/client.lock"))
        .unwrap();
    lock.try_lock().unwrap();
    let busy = run_submit(&roots.0, true).await;
    assert!(!busy.status.success());
    assert!(String::from_utf8_lossy(&busy.stderr).contains("CLIENT_IN_USE"));
    drop(lock);

    let protected = roots.0.join("client/client-state.json");
    let sentinel = roots.0.join("unrelated");
    fs::write(&sentinel, b"fixture sentinel").unwrap();
    std::os::unix::fs::symlink(&sentinel, &protected).unwrap();
    let linked = run_submit(&roots.0, true).await;
    assert!(!linked.status.success());
    assert!(String::from_utf8_lossy(&linked.stderr).contains("CLIENT_STORAGE"));
    assert_eq!(fs::read(&sentinel).unwrap(), b"fixture sentinel");
    assert!(fs::symlink_metadata(&protected).unwrap().is_symlink());
    let request = format!(
        "GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}Connection: close\r\n\r\n"
    );
    let (code, status) = exchange(address, &request).await;
    assert_eq!(code, 200);
    assert_eq!(status["usage"]["registered_producers"], 0);
    fs::remove_file(&protected).unwrap();
    submit_receipt(run_submit(&roots.0, true).await);
    assert_eq!(
        fs::metadata(&protected).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let session: Value = serde_json::from_slice(&fs::read(&session).unwrap()).unwrap();
    assert!(
        !fs::read_to_string(&protected)
            .unwrap()
            .contains(session["bearer_token"].as_str().unwrap())
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

// Forward the actual authenticated requests to the daemon. Drop exactly the first submit
// before admission or after reading its genuine committed response, depending on the test cut.
async fn drop_first_submit(listener: tokio::net::TcpListener, target: SocketAddr, admitted: bool) {
    if let Some(receipt) =
        drop_first_reply(listener, target, "POST /api/v1/transactions ", admitted).await
    {
        assert_eq!(receipt["receipt"]["changed_key_count"], "1");
    }
}

async fn relay_request(stream: TcpStream, target: SocketAddr) -> (TcpStream, String, String) {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let mut request = BufReader::new(stream);
    let mut first = String::new();
    request.read_line(&mut first).await.unwrap();
    let mut forwarded = first.clone();
    let mut body_size = 0;
    loop {
        let mut line = String::new();
        assert!(request.read_line(&mut line).await.unwrap() > 0);
        if line == "\r\n" {
            forwarded.push_str(&line);
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        if name.eq_ignore_ascii_case("host") {
            forwarded.push_str(&format!("Host: {target}\r\n"));
        } else {
            if name.eq_ignore_ascii_case("content-length") {
                body_size = value.trim().parse::<usize>().unwrap();
            }
            forwarded.push_str(&line);
        }
    }
    let mut body = vec![0; body_size];
    request.read_exact(&mut body).await.unwrap();
    forwarded.push_str(std::str::from_utf8(&body).unwrap());
    (request.into_inner(), first, forwarded)
}

async fn relay_reply(mut stream: TcpStream, code: u16, response: &str) {
    let reply = format!(
        "HTTP/1.1 {code} Relay\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{response}",
        response.len()
    );
    stream.write_all(reply.as_bytes()).await.unwrap();
}

async fn drop_first_reply(
    listener: tokio::net::TcpListener,
    target: SocketAddr,
    match_request: &str,
    admitted: bool,
) -> Option<Value> {
    timeout(std::time::Duration::from_secs(10), async {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, first, forwarded) = relay_request(stream, target).await;
            let should_drop = first.starts_with(match_request);
            if should_drop && !admitted {
                return None;
            }
            let (code, response) = exchange_text(target, &forwarded).await;
            if should_drop {
                let receipt: Value = serde_json::from_str(&response).unwrap();
                assert_eq!(code, 200);
                assert_eq!(receipt["outcome"], "committed");
                return Some(receipt);
            }
            relay_reply(stream, code, &response).await;
        }
    })
    .await
    .unwrap()
}

async fn relay_manifest_reads(
    listener: tokio::net::TcpListener,
    target: SocketAddr,
    cuts: usize,
    include_sources: bool,
    enrollment_after_cut: Option<usize>,
    changes: Vec<String>,
) {
    let mut paths = vec!["GET /api/v1/status "];
    for cut in 1..=cuts {
        paths.push("GET /api/v1/catalog ");
        if include_sources {
            paths.push("GET /api/v1/sources ");
        }
        if enrollment_after_cut == Some(cut) {
            paths.push("POST /api/v1/sources/check-registration ");
        }
    }
    let mut changes = changes.into_iter();
    timeout(std::time::Duration::from_secs(10), async {
        for expected in paths {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, first, forwarded) = relay_request(stream, target).await;
            assert!(
                first.starts_with(expected),
                "unexpected manifest request: {first}"
            );
            let (code, response) = exchange_text(target, &forwarded).await;
            assert_eq!(code, 200, "{response}");
            if expected == "GET /api/v1/catalog "
                && let Some(change) = changes.next()
            {
                let (code, reply) = exchange(target, &change).await;
                assert_eq!(code, 200, "{reply}");
            }
            relay_reply(stream, code, &response).await;
        }
    })
    .await
    .unwrap();
    assert!(changes.next().is_none());
}

#[tokio::test]
async fn native_submit_keeps_a_rejected_retry_pending_until_the_run_changes() {
    use serde_json::json;
    let roots = Roots::new();
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let registration = submit_receipt(run_client(&roots.0, "register-client", false).await);
    let batch = roots.0.join("batch.json");
    fs::write(
        &batch,
        json!({"expected_commit":registration["published_commit"],"mutations":[]}).to_string(),
    )
    .unwrap();
    let runtime = roots.0.join("runtime/session.json");
    let session = fs::read(&runtime).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed_session: Value = serde_json::from_slice(&session).unwrap();
    relayed_session["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&runtime, relayed_session.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_submit(listener, address, false));
    assert!(!run_submit(&roots.0, true).await.status.success());
    relay.await.unwrap();
    fs::write(&runtime, session).unwrap();
    let other = json!({"producer_id":"d21544b9-32e1-4422-aa01-000000000042","definition":{"label":"another writer"}}).to_string();
    let request = format!(
        "POST /api/v1/producers HTTP/1.1\r\nHost: {address}\r\n{auth}Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{other}",
        other.len()
    );
    assert_eq!(exchange(address, &request).await.0, 200);
    let before = fs::read(roots.0.join("client/client-state.json")).unwrap();
    let rejected = run_submit(&roots.0, false).await;
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("CONFLICT"));
    assert_eq!(
        fs::read(roots.0.join("client/client-state.json")).unwrap(),
        before
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (_, _, stop, task) = start_client_server(&roots).await;
    let rejected = run_submit(&roots.0, false).await;
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("CONFLICT"));
    fs::write(&batch, br#"{"expected_commit":"2","mutations":[]}"#).unwrap();
    let corrected = submit_receipt(run_submit(&roots.0, true).await);
    assert_eq!(corrected["receipt"]["commit"], "3");
    assert_eq!(corrected["sequence"], "1");
    assert_eq!(corrected["producer_id"], registration["producer_id"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_submit_resumes_the_exact_payload_on_either_side_of_admission() {
    use serde_json::json;
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let table = "d21544b9-32e1-4422-aa01-000000000001";
    let column = "d21544b9-32e1-4422-aa01-000000000002";
    let mutation = json!({"op":"insert","table_id":table,"row":[{"type":"int64","value":"17"}]});
    for (admitted, conflicting) in [(false, false), (true, false), (false, true)] {
        let roots = Roots::new();
        prepare_batch(&roots);
        let batch_path = roots.0.join("batch.json");
        fs::write(&batch_path, json!({"mutations":[mutation]}).to_string()).unwrap();
        let (address, auth, stop, task) = start_client_server(&roots).await;
        let schema =
            json!({"table_id":table,"definition":{"name":"facts","primary_key_column_id":column,
            "columns":[{"column_id":column,"name":"id","type":"int64","nullable":false}]}})
            .to_string();
        let schema_request = format!(
            "POST /api/v1/catalog/tables HTTP/1.1\r\nHost: {address}\r\n{auth}Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{schema}",
            schema.len()
        );
        assert_eq!(exchange(address, &schema_request).await.0, 200);

        let runtime = roots.0.join("runtime/session.json");
        let session = fs::read(&runtime).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut relayed_session: Value = serde_json::from_slice(&session).unwrap();
        relayed_session["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&runtime, relayed_session.to_string()).unwrap();
        let drop_reply = tokio::spawn(drop_first_submit(listener, address, admitted));
        let lost = run_submit(&roots.0, true).await;
        assert!(!lost.status.success());
        assert!(lost.stdout.is_empty());
        drop_reply.await.unwrap();
        fs::write(&runtime, session).unwrap();

        let client_file = roots.0.join("client/client-state.json");
        let retained_bytes = fs::read(&client_file).unwrap();
        let retained: Value = serde_json::from_slice(&retained_bytes).unwrap();
        assert_eq!(retained["pending"]["sequence"], "1");
        assert_eq!(retained["pending"]["request"]["operations"][0], mutation);
        let producer = retained["producer_id"].as_str().unwrap();
        let producer_request = format!(
            "GET /api/v1/producers/{producer}/status HTTP/1.1\r\nHost: {address}\r\n{auth}Connection: close\r\n\r\n"
        );
        let (_, before) = exchange(address, &producer_request).await;
        assert_eq!(
            before["high_water_sequence"],
            if admitted { "1" } else { "0" }
        );
        let stage = roots.0.join("client/client-state.tmp");
        fs::OpenOptions::new()
            .mode(0o600)
            .create_new(true)
            .write(true)
            .open(&stage)
            .unwrap()
            .write_all(b"owned unpublished stage")
            .unwrap();
        let inspected = submit_receipt(run_client(&roots.0, "inspect-client", false).await);
        assert_eq!(
            inspected["state"],
            if admitted {
                "pending_committed"
            } else {
                "pending_unconfirmed"
            }
        );
        assert_eq!(inspected["producer_id"], producer);
        assert_eq!(inspected["pending"]["sequence"], "1");
        assert_eq!(
            inspected["pending"]["request_sha256"],
            retained["pending"]["sha256"]
        );
        assert!(!inspected.to_string().contains("operations"));
        assert_eq!(fs::read(&client_file).unwrap(), retained_bytes);
        assert_eq!(fs::read(&stage).unwrap(), b"owned unpublished stage");
        let (_, after_inspection) = exchange(address, &producer_request).await;
        assert_eq!(
            after_inspection["high_water_sequence"],
            before["high_water_sequence"]
        );
        assert_eq!(
            after_inspection["published_commit"],
            before["published_commit"]
        );
        fs::write(&batch_path, br#"{"mutations":[]}"#).unwrap();
        let replacement = run_submit(&roots.0, true).await;
        assert!(!replacement.status.success());
        assert!(String::from_utf8_lossy(&replacement.stderr).contains("PENDING_REQUEST"));
        assert_eq!(fs::read(&client_file).unwrap(), retained_bytes);
        assert!(!stage.exists());

        if !admitted && !conflicting {
            let mut incomplete = retained.clone();
            incomplete.as_object_mut().unwrap().remove("pending");
            fs::write(&client_file, incomplete.to_string()).unwrap();
            let lost_field = run_submit(&roots.0, true).await;
            assert!(!lost_field.status.success());
            assert!(String::from_utf8_lossy(&lost_field.stderr).contains("CLIENT_RECONCILE"));
            fs::write(&client_file, &retained_bytes).unwrap();
        }

        if conflicting {
            let other = json!({"producer_id":producer,"sequence":"1","mutations":[]}).to_string();
            let request = format!(
                "POST /api/v1/transactions HTTP/1.1\r\nHost: {address}\r\n{auth}Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{other}",
                other.len()
            );
            assert_eq!(exchange(address, &request).await.0, 200);
            let inspection = run_client(&roots.0, "inspect-client", false).await;
            assert!(!inspection.status.success());
            assert!(String::from_utf8_lossy(&inspection.stderr).contains("CLIENT_RECONCILE"));
            let conflict = run_submit(&roots.0, false).await;
            assert!(!conflict.status.success());
            assert!(String::from_utf8_lossy(&conflict.stderr).contains("CLIENT_RECONCILE"));
            assert_eq!(fs::read(&client_file).unwrap(), retained_bytes);
            stop.send(()).unwrap();
            task.await.unwrap().unwrap();
            continue;
        }

        let receipt = submit_receipt(run_submit(&roots.0, false).await);
        assert_eq!(receipt["producer_id"], producer);
        assert_eq!(receipt["sequence"], "1");
        assert_eq!(receipt["receipt"]["commit"], "3");
        assert_eq!(receipt["receipt"]["changed_key_count"], "1");
        assert_eq!(receipt["request_sha256"], retained["pending"]["sha256"]);
        if admitted {
            assert_eq!(receipt["receipt"], before["latest_receipt"]);
        }
        let (_, after) = exchange(address, &producer_request).await;
        assert_eq!(after["published_commit"], "3");
        assert_eq!(after["high_water_sequence"], "1");
        assert_eq!(submit_receipt(run_submit(&roots.0, false).await), receipt);
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn relationship_completeness_reads_one_authenticated_cut_and_counts_each_fact_once() {
    use serde_json::json;

    let roots = Roots::new();
    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let session: Value =
        serde_json::from_slice(&fs::read(roots.0.join("runtime/session.json")).unwrap()).unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
    let (stop, shutdown) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = shutdown.await;
    }));
    wait_open(address, &auth).await;
    let post = |route: &str, body: Value| {
        let body = body.to_string();
        format!(
            "POST /api/v1/{route} HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    let uuid = |value| format!("d21544b9-32e1-4422-aa01-{value:012x}");
    let fact = uuid(1);
    let dimension = uuid(2);
    let fact_key = uuid(3);
    let dimension_key = uuid(4);
    let label = uuid(5);
    for (table_id, name, option) in [
        (&fact, "facts", &fact_key),
        (&dimension, "dimensions", &dimension_key),
    ] {
        let primary = if name == "facts" { uuid(6) } else { uuid(7) };
        let mut columns = vec![
            json!({"column_id":primary,"name":"id","type":"int64","nullable":false}),
            json!({"column_id":option,"name":"lookup","type":"int64","nullable":true}),
        ];
        if name == "dimensions" {
            columns.push(json!({"column_id":label,"name":"label","type":"text","nullable":false}));
        }
        let (status, reply) = exchange(address, &post("catalog/tables", json!({
            "table_id":table_id, "definition":{"name":name,"primary_key_column_id":primary,"columns":columns}
        }))).await;
        assert_eq!(status, 200, "{reply}");
    }
    let producer = uuid(8);
    assert_eq!(
        exchange(
            address,
            &post(
                "producers",
                json!({
                    "producer_id":producer, "definition":{"label":"Owned completeness fixture"},
                })
            )
        )
        .await
        .0,
        200
    );
    fn int(value: Option<&str>) -> Value {
        json!({"type":"int64","value":value})
    }
    let row = |table: &str, id: &str, key: Option<&str>| {
        let mut values = vec![int(Some(id)), int(key)];
        if table == dimension {
            values.push(json!({"type":"text","value":"label"}));
        }
        json!({"op":"insert","table_id":table,"row":values})
    };
    let initial = json!({
        "producer_id":producer,"sequence":"1","expected_commit":"3",
        "mutations":[
            row(&fact, "1", Some("7")), row(&fact, "2", Some("7")), row(&fact, "3", None),
            row(&fact, "4", Some("9")), row(&dimension, "1", Some("7")), row(&dimension, "2", Some("7")),
            row(&dimension, "3", None), row(&dimension, "5", Some("7")),
        ]
    });
    assert_eq!(
        exchange(address, &post("transactions", initial)).await.0,
        200
    );
    let check = json!({
        "fact":{"table_id":fact,"column_id":fact_key},
        "dimension":{"table_id":dimension,"column_id":dimension_key}
    });
    let request = post("relationships/check", check.clone());
    assert_eq!(exchange(address, &request.replace(&auth, "")).await.0, 401);
    let (status, reply) = exchange(address, &request).await;
    assert_eq!(status, 200, "{reply}");
    assert_eq!(reply["published_commit"], "4");
    assert_eq!(reply["total_facts"], "4");
    assert_eq!(reply["matched_facts"], "2");
    assert_eq!(reply["unmatched_facts"], "2");
    assert_eq!(reply["key_type"], "int64");
    assert_eq!(reply["missing_keys"], json!([int(None), int(Some("9"))]));
    assert!(reply.get("multiply_matched_facts").is_none());
    let fanout = post("relationships/check?fanout=yes", check.clone());
    assert_eq!(exchange(address, &fanout.replace(&auth, "")).await.0, 401);
    let (status, result) = exchange(address, &fanout).await;
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["published_commit"], "4");
    assert_eq!(result["total_facts"], "4");
    assert_eq!(result["total_dimensions"], "4");
    assert_eq!(result["matched_facts"], "2");
    assert_eq!(result["unmatched_facts"], "2");
    assert_eq!(result["multiply_matched_facts"], "2");
    assert_eq!(result["inner_rows"], "6");
    assert_eq!(result["left_rows"], "8");
    assert_eq!(result["excess_copies"], "4");
    assert!(result.get("missing_keys").is_none());
    let mut bad = check.clone();
    bad["dimension"]["column_id"] = json!(label);
    let (status, reply) = exchange(
        address,
        &post("relationships/check?fanout=yes", bad.clone()),
    )
    .await;
    assert_eq!(status, 400, "{reply}");
    assert_eq!(reply["error"]["code"], "TYPE_MISMATCH");
    let (status, reply) = exchange(address, &post("relationships/check", bad)).await;
    assert_eq!(status, 400, "{reply}");
    assert_eq!(reply["error"]["code"], "TYPE_MISMATCH");
    assert_eq!(
        exchange(
            address,
            &post(
                "transactions",
                json!({
                    "producer_id":producer,"sequence":"2","expected_commit":"4",
                    "mutations":[row(&dimension, "4", Some("9"))]
                })
            )
        )
        .await
        .0,
        200
    );
    let (status, reply) = exchange(address, &request).await;
    assert_eq!(status, 200, "{reply}");
    assert_eq!(reply["published_commit"], "5");
    assert_eq!(reply["matched_facts"], "3");
    assert_eq!(reply["missing_keys"], json!([int(None)]));
    let (status, result) = exchange(address, &fanout).await;
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["published_commit"], "5");
    assert_eq!(result["matched_facts"], "3");
    assert_eq!(result["unmatched_facts"], "1");
    assert_eq!(result["multiply_matched_facts"], "2");
    assert_eq!(result["inner_rows"], "7");
    assert_eq!(result["left_rows"], "8");
    assert_eq!(result["excess_copies"], "4");
    let extra = uuid(9);
    let (status, migration) = exchange(
        address,
        &post(
            "catalog/migrations",
            json!({
                "table_id":fact,"operation_id":uuid(10),"expected_schema_version":"1",
                "column":{"column_id":extra,"name":"extra_lookup","type":"int64","nullable":false},
                "default":int(Some("7")),
            }),
        ),
    )
    .await;
    assert_eq!(status, 200, "{migration}");
    let mut migrated_check = check;
    migrated_check["fact"]["column_id"] = json!(extra);
    let (status, result) = exchange(address, &post("relationships/check", migrated_check)).await;
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["published_commit"], "6");
    assert_eq!(result["matched_facts"], "4");
    assert_eq!(result["missing_keys"], json!([]));
    let (status, deleted) = exchange(
        address,
        &post(
            "transactions",
            json!({
                "producer_id":producer,"sequence":"3","expected_commit":"6",
                "mutations":[{"op":"delete","table_id":dimension,"key":int(Some("5"))}]
            }),
        ),
    )
    .await;
    assert_eq!(status, 200, "{deleted}");
    let (status, result) = exchange(address, &fanout).await;
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["published_commit"], "7");
    assert_eq!(result["inner_rows"], "5");
    assert_eq!(result["left_rows"], "6");
    assert_eq!(result["excess_copies"], "2");
    for (sequence, table) in [("4", &fact), ("5", &dimension)] {
        let mutations = (10..1010)
            .map(|number| {
                let mut mutation = row(table, &number.to_string(), Some("7"));
                if table == &fact {
                    mutation["row"].as_array_mut().unwrap().push(int(Some("7")));
                }
                mutation
            })
            .collect::<Vec<_>>();
        let versions = if table == &fact {
            json!({(fact.clone()):"2"})
        } else {
            json!({})
        };
        let (status, inserted) = exchange(address, &post("transactions", json!({
            "producer_id":producer, "sequence":sequence, "expected_commit":null, "schema_versions":versions, "mutations":mutations,
        }))).await;
        assert_eq!(status, 200, "{inserted}");
    }
    let (status, result) = exchange(address, &fanout).await;
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["total_facts"], "1004");
    assert_eq!(result["total_dimensions"], "1004");
    assert_eq!(result["multiply_matched_facts"], "1002");
    assert_eq!(result["inner_rows"], "1004005");
    assert_eq!(result["left_rows"], "1004006");
    assert_eq!(result["excess_copies"], "1003002");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_endpoints_authenticate_and_recover_lost_replies() {
    use rowvane_core::{DataType, Identifier, Value as Scalar, durable::StoredColumn};
    use serde_json::json;

    let roots = Roots::new();
    let data = roots.0.join("data");
    let runtime = roots.0.join("runtime");
    let table = Id::new("24f4224c-f7c0-40a0-9ee1-d3a2727eb9c8").unwrap();
    let key = Id::new("232fc3ef-38f1-4d0f-a8f7-b28b6e9d903c").unwrap();
    let source = Id::new("a1311e6d-b700-4a35-9cf3-343931a28953").unwrap();
    let status_route = format!("sources/{}/partitions/0", source.as_str());
    let mut store = EngineStore::open(&data, StoreOptions::default()).unwrap();
    let created = store.create_table(
        table.clone(),
        rowvane_core::durable::TableDefinition {
            name: Identifier::new("facts", false).unwrap(),
            primary_key_column_id: key.clone(),
            columns: vec![StoredColumn {
                column_id: key,
                name: Identifier::new("id", false).unwrap(),
                data_type: DataType::Int64,
                nullable: false,
            }],
        },
    );
    assert!(matches!(
        created,
        rowvane_core::storage::CommitOutcome::Committed(_)
    ));
    drop(store);
    let mut first_receipt = Value::Null;
    let mut control_receipt = Value::Null;
    let mut rolling_receipt = Value::Null;
    let mut migration_receipt = Value::Null;
    for restart in [false, true] {
        let server = Server::bind("127.0.0.1:0".parse().unwrap(), &data, &runtime)
            .await
            .unwrap();
        let address = server.local_addr();
        let session: Value =
            serde_json::from_slice(&fs::read(runtime.join("session.json")).unwrap()).unwrap();
        let auth = format!(
            "Authorization: Bearer {}\r\n",
            session["bearer_token"].as_str().unwrap()
        );
        let (stop, shutdown) = oneshot::channel();
        let task = tokio::spawn(server.run(async move {
            let _ = shutdown.await;
        }));
        wait_open(address, &auth).await;
        let request = |method: &str, route: &str, authenticated: bool, body: Option<Value>| {
            let headers = if authenticated { auth.as_str() } else { "" };
            let mut raw =
                format!("{method} /api/v1/{route} HTTP/1.1\r\nHost: {address}\r\n{headers}");
            if let Some(body) = body {
                let body = body.to_string();
                raw.push_str(&format!(
                    "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                ));
            } else {
                raw.push_str("\r\n");
            }
            async move { exchange(address, &raw).await }
        };
        let register = json!({"source_id":source,"definition":{"table_id":table,"partitions":1,"mode":"versioned"}});
        let batch = json!({"source_id":source,"epoch":"1","partition":0,"offset":"1","events":[{"revision":"3","change":{"op":"upsert","row":[Scalar::Int64(Some(1))]}}]});
        assert_eq!(
            request("POST", "sources", false, Some(register.clone()))
                .await
                .0,
            401
        );
        assert_eq!(
            request("POST", "source-batches", false, Some(batch.clone()))
                .await
                .0,
            401
        );
        assert_eq!(request("GET", &status_route, false, None).await.0, 401);
        let (code, registration) = request("POST", "sources", true, Some(register)).await;
        assert_eq!(code, 200, "{registration}");
        assert_eq!(registration["replayed_receipt"], restart);
        let (code, reply) = request("POST", "source-batches", true, Some(batch.clone())).await;
        assert_eq!(code, 200, "{reply}");
        assert_eq!(reply["replayed_receipt"], restart);
        if restart {
            assert_eq!(reply["receipt"], first_receipt);
        } else {
            assert_eq!(reply["receipt"]["outcomes"], json!(["applied"]));
            first_receipt = reply["receipt"].clone();
        }
        let (code, status) = request("GET", &status_route, true, None).await;
        assert_eq!(code, 200, "{status}");
        assert_eq!(status["high_water"], "1");
        assert_eq!(status["latest_receipt"], first_receipt);
        let control = json!({"source_id":source,"epoch":"1","partition":0,"sequence":"1",
            "expected_offset":"1","action":{"op":"advance_watermark",
                "watermark":{"type":"timestamp_utc","value":"-1"}}});
        assert_eq!(
            request("POST", "source-controls", false, Some(control.clone()))
                .await
                .0,
            401
        );
        let (code, control_reply) =
            request("POST", "source-controls", true, Some(control.clone())).await;
        assert_eq!(code, 200, "{control_reply}");
        assert_eq!(control_reply["replayed_receipt"], restart);
        if restart {
            assert_eq!(control_reply["receipt"], control_receipt);
        } else {
            control_receipt = control_reply["receipt"].clone();
        }
        let (code, clock) = request("GET", &status_route, true, None).await;
        assert_eq!(code, 200, "{clock}");
        assert_eq!(clock["control_sequence"], "1");
        assert_eq!(clock["latest_control_receipt"], control_receipt);
        assert_eq!(
            clock["clock"]["watermark"],
            json!({"type":"timestamp_utc","value":"-1"})
        );
        assert_eq!(clock["clock"]["complete"], false);
        let mut regression = control;
        regression["sequence"] = json!("2");
        regression["action"]["watermark"]["value"] = json!("-2");
        let (code, failure) = request("POST", "source-controls", true, Some(regression)).await;
        assert_eq!(code, 409, "{failure}");
        assert_eq!(failure["error"]["code"], "WATERMARK_REGRESSION");
        let mut evaluation = json!({"source_id":source,"epoch":"1","sequence":"1",
            "time":{"type":"timestamp_utc","value":"5"}});
        assert_eq!(
            request("POST", "source-clocks", false, Some(evaluation.clone()))
                .await
                .0,
            401
        );
        let (code, evaluated) =
            request("POST", "source-clocks", true, Some(evaluation.clone())).await;
        assert_eq!(code, 200, "{evaluated}");
        assert_eq!(evaluated["replayed_receipt"], restart);
        if restart {
            assert_eq!(evaluated["receipt"], rolling_receipt);
        } else {
            rolling_receipt = evaluated["receipt"].clone();
        }
        let (_, status) = request("GET", &status_route, true, None).await;
        assert_eq!(status["rolling_clock"]["sequence"], "1");
        assert_eq!(status["rolling_clock"]["latest_receipt"], rolling_receipt);
        assert_eq!(status["rolling_clock"]["time"], evaluation["time"]);
        assert_eq!(status["clock"]["watermark"]["value"], "-1");
        evaluation["time"]["value"] = json!("6");
        let (code, conflict) = request("POST", "source-clocks", true, Some(evaluation)).await;
        assert_eq!(code, 409, "{conflict}");
        assert_eq!(conflict["error"]["code"], "ROLLING_CLOCK_CONFLICT");
        let mut changed = batch;
        changed["events"][0]["revision"] = json!("4");
        let (code, conflict) = request("POST", "source-batches", true, Some(changed)).await;
        assert_eq!(code, 409, "{conflict}");
        assert_eq!(conflict["error"]["code"], "SOURCE_OFFSET_CONFLICT");
        let append = json!({"operation_id":"77660000-0000-4000-8000-000000000009",
            "table_id":table,"expected_schema_version":"1",
            "column":{"column_id":"77660000-0000-4000-8000-00000000000a","name":"paid","type":"bool","nullable":false},
            "default":{"type":"bool","value":false}});
        assert_eq!(
            request("POST", "catalog/migrations", false, Some(append.clone()))
                .await
                .0,
            401
        );
        let (code, migrated) = request("POST", "catalog/migrations", true, Some(append)).await;
        assert_eq!(code, 200, "{migrated}");
        assert_eq!(migrated["replayed_receipt"], restart);
        if restart {
            assert_eq!(migrated["receipt"], migration_receipt);
        } else {
            migration_receipt = migrated["receipt"].clone();
        }
        let (code, catalog) = request("GET", "catalog", true, None).await;
        assert_eq!(code, 200, "{catalog}");
        assert_eq!(catalog["tables"][0]["schema_version"], "2");
        assert_eq!(
            catalog["tables"][0]["definition"]["columns"][1]["name"],
            "paid"
        );
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn source_inventory_tracks_one_published_cut_and_survives_restart() {
    use rowvane_core::{
        DataType, Identifier, Value as Scalar,
        durable::{SourceDefinition, SourceMode, SourceRetention, StoredColumn, TableDefinition},
        storage::CommitOutcome,
    };
    use serde_json::json;

    let options = StoreOptions {
        limits: rowvane_core::limits::Limits {
            max_tables: 32,
            ..rowvane_core::limits::Limits::default()
        },
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let data = roots.0.join("data");
    let runtime = roots.0.join("runtime");
    let start = || async {
        let server = Server::bind_options(
            "127.0.0.1:0".parse().unwrap(),
            &data,
            &runtime,
            None,
            None,
            options.clone(),
        )
        .await
        .unwrap();
        start_submit_server(server, &roots.0).await
    };
    let (address, auth, stop, task) = start().await;
    let request = format!("GET /api/v1/sources HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (code, empty) = exchange(address, &request).await;
    assert_eq!(code, 200, "{empty}");
    assert_eq!(empty["published_commit"], "0");
    assert_eq!(empty["sources"], json!([]));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let id =
        |group, index| Id::new(&format!("311c000{group}-0000-4000-8000-{index:012x}")).unwrap();
    let mut store = EngineStore::open(&data, options.clone()).unwrap();
    for index in (0..32).rev() {
        let table_id = id(1, index);
        let column_id = id(2, index);
        assert!(matches!(
            store.create_table(
                table_id.clone(),
                TableDefinition {
                    name: Identifier::new(&format!("source_table_{index}"), false).unwrap(),
                    primary_key_column_id: column_id.clone(),
                    columns: vec![StoredColumn {
                        column_id,
                        name: Identifier::new("id", false).unwrap(),
                        data_type: DataType::Int64,
                        nullable: false,
                    }],
                },
            ),
            CommitOutcome::Committed(_)
        ));
        let (mode, retention) = if index == 1 {
            (SourceMode::Versioned, SourceRetention::WindowOnly)
        } else {
            (SourceMode::ArrivalOrder, SourceRetention::KeepRows)
        };
        assert!(matches!(
            store.register_source(
                id(3, index),
                SourceDefinition {
                    table_id,
                    partitions: 32,
                    mode,
                    retention,
                },
            ),
            CommitOutcome::Committed(_)
        ));
    }
    drop(store);

    let (address, auth, stop, task) = start().await;
    let get = |path, authorization| {
        format!("GET /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{authorization}\r\n")
    };
    let inventory = get("sources", auth.as_str());
    assert_eq!(exchange(address, &get("sources", "")).await.0, 401);
    assert_eq!(
        exchange(address, &get("sources?partition=0", auth.as_str()))
            .await
            .0,
        404
    );
    let body = format!(
        "GET /api/v1/sources HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Length: 2\r\n\r\n{{}}"
    );
    assert_eq!(exchange(address, &body).await.0, 400);

    let source = id(3, 0);
    let post = |path, body: Value| {
        let body = body.to_string();
        format!(
            "POST /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    let migration = post(
        "catalog/migrations",
        json!({
            "operation_id":id(4, 0), "table_id":id(1, 0), "expected_schema_version":"1",
            "column":{"column_id":id(2, 32),"name":"paid","type":"bool","nullable":false},
            "default":{"type":"bool","value":false}
        }),
    );
    let (code, migrated) = exchange(address, &migration).await;
    assert_eq!(code, 200, "{migrated}");
    for (sequence, action) in [
        (
            "1",
            json!({"op":"advance_watermark","watermark":Scalar::TimestampUtc(Some(10))}),
        ),
        ("2", json!({"op":"end_partition"})),
    ] {
        let control = post(
            "source-controls",
            json!({
                "source_id":source,"epoch":"1","partition":31,"sequence":sequence,
                "expected_offset":"0","action":action
            }),
        );
        let (code, reply) = exchange(address, &control).await;
        assert_eq!(code, 200, "{reply}");
    }
    let (code, initial) = exchange(address, &inventory).await;
    assert_eq!(code, 200, "{initial}");
    let cut = |reply: &Value| {
        reply["published_commit"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };
    for offset in 1..=6 {
        let batch = post(
            "source-batches",
            json!({
                "source_id":source,"epoch":"1","partition":0,"offset":offset.to_string(),
                "schema_version":"2","events":[{"revision":null,"change":{
                    "op":"upsert","row":[Scalar::Int64(Some(offset)),Scalar::Bool(Some(false))]
                }}]
            }),
        );
        let ((code, observed), (write_status, applied)) =
            tokio::join!(exchange(address, &inventory), exchange(address, &batch));
        assert_eq!(code, 200, "{observed}");
        assert_eq!(write_status, 200, "{applied}");
        let observed_offset = cut(&observed) - cut(&initial);
        assert!([offset as u64 - 1, offset as u64].contains(&observed_offset));
        assert_eq!(
            observed["sources"][0]["partitions"][0]["high_water"],
            observed_offset.to_string()
        );
    }
    let (code, payload) = exchange_text(address, &inventory).await;
    assert_eq!(code, 200);
    assert!(payload.len() < 128 * 1024);
    let result: Value = serde_json::from_str(&payload).unwrap();
    let sources = result["sources"].as_array().unwrap();
    assert_eq!(sources.len(), 32);
    for (index, entry) in sources.iter().enumerate() {
        assert_eq!(entry["source_id"], json!(id(3, index)));
        assert_eq!(entry["table_id"], json!(id(1, index)));
        assert_eq!(entry["epoch"], "1");
        assert_eq!(entry["partitions"].as_array().unwrap().len(), 32);
    }
    assert_eq!(sources[0]["mode"], "arrival_order");
    assert_eq!(sources[0]["retention"], "keep_rows");
    assert_eq!(sources[0]["schema_version"], "2");
    assert_eq!(sources[1]["mode"], "versioned");
    assert_eq!(sources[1]["retention"], "window_only");
    assert_eq!(sources[1]["schema_version"], "1");
    assert_eq!(
        sources[0]["partitions"][0],
        json!({
            "partition":0,"high_water":"6","partition_ended":false,"control_sequence":"0"
        })
    );
    assert_eq!(
        sources[0]["partitions"][31],
        json!({
            "partition":31,"high_water":"0","partition_ended":true,"control_sequence":"2"
        })
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (_, _, stop, task) = start().await;
    let command = tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
            .args(["list-sources", "--runtime-dir"])
            .arg(runtime)
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    let listed = submit_receipt(command);
    assert_eq!(listed["sources"], result["sources"]);
    assert_eq!(listed["instance_id"], result["instance_id"]);
    assert_eq!(listed["published_commit"], result["published_commit"]);
    assert_ne!(listed["run_id"], result["run_id"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn authenticated_slot_lifecycle_reuses_engine_and_gateway_capacity() {
    use serde_json::json;
    let roots = Roots::new();
    let gateway = roots.0.join("gateway");
    fs::DirBuilder::new().mode(0o700).create(&gateway).unwrap();
    let server = Server::bind_gateway(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
        &gateway,
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let session: Value =
        serde_json::from_slice(&fs::read(roots.0.join("runtime/session.json")).unwrap()).unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
    let (stop, shutdown) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = shutdown.await;
    }));
    wait_open(address, &auth).await;
    for path in ["producer-slots", "client-slots"] {
        let raw = format!("GET /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n\r\n");
        assert_eq!(exchange(address, &raw).await.0, 401);
    }
    let request = |method: &str, path: &str, body: Option<Value>| {
        let mut raw = format!("{method} /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}");
        if let Some(body) = body {
            let text = body.to_string();
            raw.push_str(&format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{text}",
                text.len()
            ));
        } else {
            raw.push_str("\r\n");
        }
        async move { exchange(address, &raw).await }
    };
    let uuid = |value| format!("11111111-1111-4111-8111-{value:012x}");
    let (code, view) = request("GET", "producer-slots", None).await;
    assert_eq!(code, 200, "{view}");
    assert_eq!(view["producers"][0]["gateway_managed"], true);
    let producer_id = uuid(7);
    let lifecycle = |generation, operation, expected_commit, action| {
        Some(
            json!({"key":{"slot":1,"generation":generation},"operation_id":uuid(operation),"expected_commit":expected_commit,"action":action}),
        )
    };
    let (code, active) = request("POST", "producer-slots", lifecycle("1", 8, view["published_commit"].clone(), json!({"operation":"activate","producer_id":producer_id,"definition":{"label":"first writer"}}))).await;
    assert_eq!(code, 200, "{active}");
    assert_eq!(active["receipt"]["key"]["generation"], "1");
    let (code, retired) = request(
        "POST",
        "producer-slots",
        lifecycle(
            "1",
            9,
            active["published_commit"].clone(),
            json!({"operation":"retire","last_sequence":"0","last_request_sha256":null}),
        ),
    )
    .await;
    assert_eq!(code, 200, "{retired}");
    let (code, reused) = request("POST", "producer-slots", lifecycle("2", 10, retired["published_commit"].clone(), json!({"operation":"activate","producer_id":producer_id,"definition":{"label":"second writer"}}))).await;
    assert_eq!(code, 200, "{reused}");
    let managed_batch = |generation| {
        Some(
            json!({"key":{"slot":1,"generation":generation},"sequence":"1","expected_commit":reused["published_commit"],"mutations":[]}),
        )
    };
    let (code, stale) = request("POST", "producer-slots/transactions", managed_batch("1")).await;
    assert_eq!(code, 409);
    assert_eq!(stale["error"]["code"], "PRODUCER_GENERATION_STALE");
    let (code, written) = request("POST", "producer-slots/transactions", managed_batch("2")).await;
    assert_eq!(code, 200, "{written}");
    let (code, observed) = request("GET", "producer-slots/1/2/status", None).await;
    assert_eq!(code, 200);
    assert_eq!(observed["latest_receipt"], written["receipt"]);

    let (code, client) = request(
        "POST",
        "clients",
        Some(json!({"operation_id":uuid(11),"label":"browser"})),
    )
    .await;
    assert_eq!(code, 200, "{client}");
    let retire = Some(
        json!({"generation":"1","operation_id":uuid(12),"last_sequence":"0","last_request_sha256":null}),
    );
    let (code, result) = request("POST", "clients/1/retire", retire.clone()).await;
    assert_eq!(code, 200, "{result}");
    assert_eq!(result["state"], "retired");
    let (_, replayed) = request("POST", "clients/1/retire", retire).await;
    assert_eq!(replayed["operation_id"], result["operation_id"]);
    let (code, slots) = request("GET", "client-slots", None).await;
    assert_eq!(code, 200, "{slots}");
    assert_eq!(slots["slots"][0]["active"], false);
    let (code, current) = request(
        "POST",
        "clients/1/activate",
        Some(json!({"generation":"2","operation_id":uuid(13),"label":"new browser"})),
    )
    .await;
    assert_eq!(code, 200, "{current}");
    assert_eq!(current["generation"], "2");
    assert_eq!(current["published_commit"], written["published_commit"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn configured_gateway_delivers_once_and_refuses_direct_access_to_its_producer() {
    use rowvane_core::{
        Value as Cell,
        database::Mutation,
        durable::{Request, request_sha256},
    };
    use serde_json::json;
    let roots = Roots::new();
    let gateway = roots.0.join("gateway");
    fs::DirBuilder::new().mode(0o700).create(&gateway).unwrap();
    let server = Server::bind_gateway(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
        &gateway,
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let session: Value =
        serde_json::from_slice(&fs::read(roots.0.join("runtime/session.json")).unwrap()).unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
    let (stop, shutdown) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = shutdown.await;
    }));
    wait_open(address, &auth).await;
    let request = |method: &str, path: &str, payload: Option<Value>| {
        let headers = format!("{method} /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}");
        let message = match payload {
            Some(payload) => {
                let text = payload.to_string();
                format!(
                    "{headers}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{text}",
                    text.len()
                )
            }
            None => format!("{headers}\r\n"),
        };
        async move { exchange(address, &message).await }
    };
    let unauthenticated = format!("GET /api/v1/clients HTTP/1.1\r\nHost: {address}\r\n\r\n");
    assert_eq!(exchange(address, &unauthenticated).await.0, 401);
    let (_, status) = request("GET", "status", None).await;
    assert!(
        status["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("delivery_gateway"))
    );
    let producer = status["delivery_gateway"]["producer_id"].as_str().unwrap();
    let (status, rejected) = request(
        "POST",
        "transactions",
        Some(json!({"producer_id":producer,
        "sequence":"1","expected_commit":null,"mutations":[]})),
    )
    .await;
    assert_eq!(status, 409);
    assert_eq!(rejected["error"]["code"], "GATEWAY_PRODUCER_RESERVED");

    let table = "0a2758bc-650e-4a0c-a7df-224c02089201";
    let key = "0a2758bc-650e-4a0c-a7df-224c02089202";
    let view = "0a2758bc-650e-4a0c-a7df-224c02089203";
    for (path, body) in [
        (
            "catalog/tables",
            json!({"table_id":table,"definition":{"name":"items","primary_key_column_id":key,
            "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false}]}}),
        ),
        (
            "catalog/views",
            json!({"view_id":view,"name":"items_count","sql":"SELECT COUNT(*) AS n FROM items"}),
        ),
    ] {
        assert_eq!(request("POST", path, Some(body)).await.0, 200);
    }
    let registration =
        json!({"operation_id":"0a2758bc-650e-4a0c-a7df-224c02089204","label":"Browser fixture"});
    let (status, client) = request("POST", "clients", Some(registration.clone())).await;
    assert_eq!(status, 200, "{client}");
    let (slot, generation) = (
        client["slot"].as_str().unwrap(),
        client["generation"].as_str().unwrap(),
    );
    let client_path = format!("clients/{slot}");
    let (_, again) = request("POST", "clients", Some(registration)).await;
    assert_eq!(again["slot"], slot);
    let mutation = Mutation::Insert {
        table_id: table.into(),
        row: vec![Cell::Int64(Some(42))],
    };
    let typed = Request {
        schema_versions: Default::default(),
        expected_commit: None,
        operations: vec![mutation.clone()],
    };
    let submission = json!({"generation":generation,"sequence":"1","submission_id":"0a2758bc-650e-4a0c-a7df-224c02089205",
        "sha256":request_sha256(&typed).unwrap(),"expected_commit":null,"mutations":[mutation]});
    let (status, accepted) = request(
        "POST",
        &format!("{client_path}/submissions"),
        Some(submission.clone()),
    )
    .await;
    assert_eq!(status, 200, "{accepted}");
    assert_eq!(accepted["state"], "accepted");
    let final_state = timeout(std::time::Duration::from_secs(5), async {
        loop {
            let (status, current) = request("GET", &client_path, None).await;
            assert_eq!(status, 200, "{current}");
            if current["latest"]["state"] == "engine_committed" {
                break current;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(final_state["latest"]["engine_sequence"], "1");
    assert_eq!(final_state["latest"]["receipt"]["commit"], "4");
    let (_, retry) = request(
        "POST",
        &format!("{client_path}/submissions"),
        Some(submission.clone()),
    )
    .await;
    assert_eq!(retry["state"], "engine_committed");
    let identity = json!({"generation":generation,"sequence":"1","submission_id":submission["submission_id"],"sha256":submission["sha256"]});
    let (_, ack) = request(
        "POST",
        &format!("{client_path}/acknowledgements"),
        Some(identity),
    )
    .await;
    assert_eq!(ack["state"], "acknowledged");
    let mut delayed = submission;
    delayed["sequence"] = json!("2");
    delayed["submission_id"] = json!("0a2758bc-650e-4a0c-a7df-224c02089206");
    let (_, fenced) = request("POST", &format!("{client_path}/resolve-or-fence"), Some(json!({
        "generation":generation,"sequence":"2","submission_id":delayed["submission_id"],"sha256":delayed["sha256"]
    }))).await;
    assert_eq!(fenced["state"], "not_accepted_fenced");
    let (_, replay) = request("POST", &format!("{client_path}/submissions"), Some(delayed)).await;
    assert_eq!(replay["state"], "not_accepted_fenced");
    let sentinel = "fixture_body_must_not_be_in_diagnostics";
    let invalid = Mutation::Insert {
        table_id: table.into(),
        row: vec![Cell::Text(Some(sentinel.into()))],
    };
    let invalid_request = Request {
        schema_versions: Default::default(),
        expected_commit: None,
        operations: vec![invalid.clone()],
    };
    let (status, admitted) = request("POST", &format!("{client_path}/submissions"), Some(json!({
        "generation":generation,"sequence":"3","submission_id":"0a2758bc-650e-4a0c-a7df-224c02089207",
        "sha256":request_sha256(&invalid_request).unwrap(),"expected_commit":null,"mutations":[invalid]
    }))).await;
    assert_eq!(status, 200);
    assert_eq!(admitted["state"], "accepted");
    let (_, receipt) = request("GET", &client_path, None).await;
    assert_eq!(receipt["latest"]["state"], "engine_rejected");
    for document in [
        receipt,
        request("GET", "clients", None).await.1,
        request("POST", "diagnostics/export", Some(json!({})))
            .await
            .1,
    ] {
        let diagnostic = document.to_string();
        assert!(!diagnostic.contains(sentinel));
        assert!(!diagnostic.contains(session["bearer_token"].as_str().unwrap()));
    }
    let (_, snapshot) = request("GET", &format!("views/{view}/snapshot"), None).await;
    assert_eq!(snapshot["published_commit"], "4");
    assert_eq!(snapshot["rows"][0]["values"][0]["value"], "1");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let session: Value =
        serde_json::from_slice(&fs::read(roots.0.join("runtime/session.json")).unwrap()).unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
    let (stop, shutdown) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = shutdown.await;
    }));
    wait_open(address, &auth).await;
    let content =
        json!({"producer_id":producer,"sequence":"2","expected_commit":null,"mutations":[]})
            .to_string();
    let direct = format!(
        "POST /api/v1/transactions HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{content}",
        content.len()
    );
    let (status, rejected) = exchange(address, &direct).await;
    assert_eq!(status, 409);
    assert_eq!(rejected["error"]["code"], "GATEWAY_PRODUCER_RESERVED");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_paged_lease_keeps_its_cut_and_generation_across_durable_replacement() {
    paged_lease_export(false).await;
}

#[tokio::test]
async fn an_encrypted_paged_lease_requires_explicit_consent_for_authenticated_plaintext_export() {
    paged_lease_export(true).await;
}

async fn paged_lease_export(encrypted: bool) {
    use serde_json::json;
    let options = StoreOptions {
        workspace_key: encrypted
            .then(|| std::sync::Arc::new(rowvane_core::privacy::WorkspaceKey::generate().unwrap())),
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let server = Server::bind_options(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
        None,
        None,
        options.clone(),
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let session: Value =
        serde_json::from_slice(&fs::read(roots.0.join("runtime/session.json")).unwrap()).unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(server.run(async move {
        let _ = shutdown.await;
    }));
    wait_open(address, &auth).await;
    let request = |method: &str, path: &str, content: Option<Value>, authenticated: bool| {
        let auth = if authenticated { auth.as_str() } else { "" };
        let request = format!("{method} /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}");
        let request = if let Some(content) = content {
            let content = content.to_string();
            format!(
                "{request}Content-Length: {}\r\nContent-Type: application/json\r\n\r\n{content}",
                content.len()
            )
        } else {
            format!("{request}\r\n")
        };
        async move { exchange(address, &request).await }
    };
    let table = "0a2758bc-650e-4a0c-a7df-224c02089101";
    let pk = "0a2758bc-650e-4a0c-a7df-224c02089102";
    let amount = "0a2758bc-650e-4a0c-a7df-224c02089103";
    let view = "0a2758bc-650e-4a0c-a7df-224c02089104";
    let producer = "0a2758bc-650e-4a0c-a7df-224c02089105";
    let rows = [None, Some("1"), Some("1"), Some("5"), Some("10")];
    let inserts = rows
        .iter()
        .enumerate()
        .map(|(index, value)| {
            json!({
                "op":"insert", "table_id":table,
                "row":[{"type":"int64","value":index.to_string()},{"type":"int64","value":value}],
            })
        })
        .collect::<Vec<_>>();
    for (path, body) in [
        (
            "catalog/tables",
            json!({"table_id":table,"definition":{"name":"items","primary_key_column_id":pk,"columns":[
                {"column_id":pk,"name":"id","type":"int64","nullable":false},
                {"column_id":amount,"name":"amount","type":"int64","nullable":true}
            ]}}),
        ),
        (
            "catalog/views",
            json!({"view_id":view,"name":"amounts","sql":"SELECT amount FROM items"}),
        ),
        (
            "producers",
            json!({"producer_id":producer,"definition":{"label":"lease test"}}),
        ),
        (
            "transactions",
            json!({"producer_id":producer,"sequence":"1","expected_commit":"3","mutations":inserts}),
        ),
    ] {
        let (status, body) = request("POST", path, Some(body), true).await;
        assert_eq!(status, 200, "{body}");
    }
    let session_file = roots.0.join("runtime/session.json");
    let original_session = fs::read(&session_file).unwrap();
    let data_path = roots.0.join("runtime/exports/report.ndjson");
    let manifest_path = roots.0.join("runtime/exports/report.ndjson.manifest.json");
    if encrypted {
        let refused = run_live_export(&roots.0, view, "report.ndjson", false).await;
        assert!(!refused.status.success());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("PLAINTEXT_EXPORT_CONFIRMATION"));
        assert!(!data_path.exists());
        assert!(!manifest_path.exists());
    }
    let published = run_live_export(&roots.0, view, "report.ndjson", encrypted).await;
    assert!(
        published.status.success(),
        "{}",
        String::from_utf8_lossy(&published.stderr)
    );
    let file = fs::read(&data_path).unwrap();
    let manifest: Value = serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    let header: Value =
        serde_json::from_slice(file.split(|byte| *byte == b'\n').next().unwrap()).unwrap();
    assert_eq!(manifest["published_commit"], "4");
    assert_eq!(manifest["run_id"], session["run_id"]);
    assert_eq!(manifest["total_rows"], "4");
    assert_eq!(manifest["total_multiplicity"], "5");
    assert_eq!(manifest["bytes"], file.len().to_string());
    assert_eq!(manifest["sha256"], format!("{:x}", Sha256::digest(&file)));
    assert_eq!(header["columns"][0]["name"], "amount");
    assert_eq!(
        serde_json::from_slice::<Value>(&published.stdout).unwrap(),
        manifest
    );
    let duplicate = run_live_export(&roots.0, view, "report.ndjson", encrypted).await;
    assert!(!duplicate.status.success());
    assert_eq!(fs::read(&data_path).unwrap(), file);
    for name in ["../escaped.ndjson", "nested/report.ndjson"] {
        let unsafe_name = run_live_export(&roots.0, view, name, encrypted).await;
        assert!(!unsafe_name.status.success());
        assert!(String::from_utf8_lossy(&unsafe_name.stderr).contains("EXPORT_DESTINATION"));
    }
    assert!(!roots.0.join("runtime/escaped.ndjson").exists());
    let exports = roots.0.join("runtime/exports");
    let original_exports = roots.0.join("runtime/original-exports");
    fs::rename(&exports, &original_exports).unwrap();
    std::os::unix::fs::symlink(roots.0.join("data"), &exports).unwrap();
    let unsafe_directory = run_live_export(&roots.0, view, "escaped.ndjson", encrypted).await;
    assert!(!unsafe_directory.status.success());
    assert!(!roots.0.join("data/escaped.ndjson").exists());
    fs::remove_file(&exports).unwrap();
    fs::rename(&original_exports, &exports).unwrap();
    assert_eq!(fs::read(&session_file).unwrap(), original_session);
    use std::os::unix::fs::PermissionsExt;
    for file in [data_path, manifest_path, session_file] {
        assert_eq!(
            fs::metadata(file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let path = format!("views/{view}/snapshot-handles");
    let open = json!({"page_size":"2"});
    assert_eq!(
        request("POST", &path, Some(open.clone()), false).await.0,
        401
    );
    let (status, first) = request("POST", &path, Some(open.clone()), true).await;
    assert_eq!(status, 200, "{first}");
    assert_eq!(first["published_commit"], "4");
    assert_eq!(first["total_rows"], "4");
    assert_eq!(first["total_multiplicity"], "5");
    assert_eq!(first["rows"][0]["values"][0]["value"], Value::Null);
    assert_eq!(first["rows"][1]["multiplicity"], "2");
    let lease = format!("snapshot-handles/{}", first["handle"].as_str().unwrap());
    let next = format!("{lease}/pages/{}", first["next_cursor"].as_str().unwrap());
    assert_eq!(request("GET", &next, None, false).await.0, 401);
    let lookup = format!("{lease}/lookup");
    let key = |value| json!({"key":{"type":"int64","value":value}});
    assert_eq!(request("POST", &lookup, Some(key("1")), false).await.0, 401);
    let (status, matches) = request("POST", &lookup, Some(key("1")), true).await;
    assert_eq!(status, 200, "{matches}");
    assert_eq!(
        matches["rows"],
        json!([{"values":[{"type":"int64","value":"1"}],"multiplicity":"2"}])
    );
    assert_eq!(matches["truncated"], false);
    let (status, missing) = request("POST", &lookup, Some(key("2")), true).await;
    assert_eq!(status, 200, "{missing}");
    assert_eq!(missing["rows"], json!([]));
    for malformed in [
        json!([{"type":"int64","value":"1"}]),
        json!({"key":["int64","1"]}),
        json!({"key":{"type":"int64","value":"1"},"extra":true}),
        json!({"key":{"type":"int64","value":"1","extra":true}}),
    ] {
        let (status, error) = request("POST", &lookup, Some(malformed), true).await;
        assert_eq!(status, 400, "{error}");
        assert_eq!(error["error"]["code"], "INVALID_BODY");
    }
    for invalid in [
        json!({"key":{"type":"int64","value":null}}),
        json!({"key":{"type":"text","value":"1"}}),
    ] {
        let (status, error) = request("POST", &lookup, Some(invalid), true).await;
        assert_eq!(status, 400, "{error}");
        assert_eq!(error["error"]["code"], "SNAPSHOT_LOOKUP_KEY");
    }
    for _ in 0..3 {
        assert_eq!(
            request("POST", &path, Some(open.clone()), true).await.0,
            200
        );
    }
    let (status, limited) = request("POST", &path, Some(open.clone()), true).await;
    assert_eq!(status, 503);
    assert_eq!(limited["error"]["code"], "SNAPSHOT_LEASE_LIMIT");
    let (status, migration) = request(
        "POST",
        "catalog/migrations",
        Some(json!({"table_id":table,"operation_id":"0a2758bc-650e-4a0c-a7df-224c02089107",
            "expected_schema_version":"1","column":{"column_id":"0a2758bc-650e-4a0c-a7df-224c02089108",
              "name":"paid","type":"bool","nullable":true}})),
        true,
    ).await;
    assert_eq!(status, 200, "{migration}");
    assert_eq!(migration["commit_id"], "5");
    let mut update = json!({"producer_id":producer,"sequence":"2","expected_commit":"5",
        "mutations":[{"op":"upsert","table_id":table,"row":[{"type":"int64","value":"0"},
            {"type":"int64","value":null},{"type":"bool","value":true}]}]});
    let (status, stale) = request("POST", "transactions", Some(update.clone()), true).await;
    assert_eq!(status, 409, "{stale}");
    assert_eq!(stale["error"]["code"], "SCHEMA_VERSION_STALE");
    update["schema_versions"] = json!({ (table):"2" });
    let (status, committed) = request("POST", "transactions", Some(update), true).await;
    assert_eq!(status, 200, "{committed}");
    assert_eq!(committed["commit_id"], "6");
    let (status, receipt) = request(
        "POST",
        "catalog/view-replacements",
        Some(json!({
            "view_id":view,"operation_id":"0a2758bc-650e-4a0c-a7df-224c02089106",
            "expected_generation":"1","expected_commit":"6","sql":"SELECT COUNT(*) AS n FROM items",
        })),
        true,
    )
    .await;
    assert_eq!(status, 200, "{receipt}");
    let (status, old_matches) = request("POST", &lookup, Some(key("1")), true).await;
    assert_eq!(status, 200, "{old_matches}");
    assert_eq!(old_matches, matches);
    let (status, page) = request("GET", &next, None, true).await;
    assert_eq!(status, 200, "{page}");
    assert_eq!(page["published_commit"], "4");
    assert_eq!(page["generation"], "1");
    assert_eq!(page["total_multiplicity"], "5");
    assert_eq!(page["columns"][0]["name"], "amount");
    assert_eq!(
        page["rows"],
        json!([
            {"values":[{"type":"int64","value":"5"}],"multiplicity":"1"},
            {"values":[{"type":"int64","value":"10"}],"multiplicity":"1"},
        ])
    );
    let (_, repeated) = request("GET", &next, None, true).await;
    assert_eq!(repeated, page);
    let (status, current) = request("GET", &format!("views/{view}/summary/0"), None, true).await;
    assert_eq!(status, 200, "{current}");
    assert_eq!(current["published_commit"], receipt["commit_id"]);
    assert_eq!(current["generation"], "2");
    assert_eq!(current["total_rows"], "1");
    assert_eq!(current["total_multiplicity"], "1");
    assert_eq!(
        request("GET", &format!("{lease}/export"), None, false)
            .await
            .0,
        401
    );
    let consent = if encrypted {
        let (status, error) = request("GET", &format!("{lease}/export"), None, true).await;
        assert_ne!(status, 200);
        assert_eq!(error["error"]["code"], "PLAINTEXT_EXPORT_CONFIRMATION");
        "X-RowVane-Plaintext-Export: yes\r\n"
    } else {
        ""
    };
    let export_request =
        format!("GET /api/v1/{lease}/export HTTP/1.0\r\nHost: {address}\r\n{auth}{consent}\r\n");
    let (status, export) = exchange_text(address, &export_request).await;
    assert_eq!(status, 200, "{export}");
    let records = export
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 6);
    assert_eq!(records[0]["kind"], "header");
    assert_eq!(records[0]["published_commit"], "4");
    assert_eq!(records[0]["generation"], "1");
    assert_eq!(records[0]["columns"], first["columns"]);
    assert_eq!(
        records[0]["total_multiplicity"],
        first["total_multiplicity"]
    );
    assert_eq!(records[1]["values"][0]["value"], Value::Null);
    assert_eq!(records[2]["multiplicity"], "2");
    assert_eq!(records[4]["values"][0]["value"], "10");
    assert_eq!(records[5]["kind"], "complete");
    assert_eq!(
        records[5]["total_multiplicity"],
        first["total_multiplicity"]
    );
    let data = export.split_inclusive('\n').take(5).collect::<String>();
    use sha2::{Digest, Sha256};
    assert_eq!(
        records[5]["sha256"],
        format!("{:x}", Sha256::digest(data.as_bytes()))
    );
    assert_eq!(records[5]["bytes"], data.len().to_string());
    assert_eq!(
        request("GET", &format!("{lease}/export?path=result"), None, true)
            .await
            .0,
        404
    );
    assert_eq!(request("DELETE", &lease, None, false).await.0, 401);
    assert_eq!(request("DELETE", &lease, None, true).await.0, 200);
    let (status, expired) = request("GET", &next, None, true).await;
    assert_eq!(status, 410);
    assert_eq!(expired["error"]["code"], "SNAPSHOT_EXPIRED");
    assert_eq!(request("POST", &lookup, Some(key("1")), true).await.0, 410);
    assert_eq!(exchange(address, &export_request).await.0, 410);
    let (_, current) = request("POST", &path, Some(open), true).await;
    assert_eq!(current["published_commit"], "7");
    assert_eq!(current["generation"], "2");
    assert_eq!(current["columns"][0]["name"], "n");
    assert_eq!(current["rows"][0]["values"][0]["value"], "5");
    let old_handle = current["handle"].as_str().unwrap();
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    let stale = run_live_export(&roots.0, view, "stale.ndjson", encrypted).await;
    assert!(!stale.status.success());
    assert!(!exports.join("stale.ndjson").exists());
    assert!(!exports.join("stale.ndjson.manifest.json").exists());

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
    let address = server.local_addr();
    let session: Value =
        serde_json::from_slice(&fs::read(roots.0.join("runtime/session.json")).unwrap()).unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(server.run(async move {
        let _ = shutdown.await;
    }));
    wait_open(address, &auth).await;
    assert_ne!(session["run_id"], current["run_id"]);
    let next_export = run_live_export(&roots.0, view, "new-run.ndjson", encrypted).await;
    assert!(
        next_export.status.success(),
        "{}",
        String::from_utf8_lossy(&next_export.stderr)
    );
    let next_completion: Value = serde_json::from_slice(&next_export.stdout).unwrap();
    assert_eq!(next_completion["run_id"], session["run_id"]);
    assert_eq!(next_completion["published_commit"], "7");
    assert_eq!(next_completion["generation"], "2");
    assert_eq!(fs::read(exports.join("report.ndjson")).unwrap(), file);
    let request = format!(
        "DELETE /api/v1/snapshot-handles/{old_handle} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"
    );
    let (status, expired) = exchange(address, &request).await;
    assert_eq!(status, 410);
    assert_eq!(expired["error"]["code"], "SNAPSHOT_EXPIRED");
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_export_releases_its_lease_when_the_stream_has_no_completion() {
    use http_body_util::{BodyExt, Full};
    use hyper::{Request, Response, body::Incoming, server::conn::http1, service::service_fn};
    use hyper_util::rt::TokioIo;
    use serde_json::json;
    use std::{convert::Infallible, io::Write, os::unix::fs::OpenOptionsExt};

    let roots = Roots::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let instance = "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74";
    let run = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4e1";
    let view = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4e2";
    let handle = "2d933afa-55d6-4ed0-a1ee-d5d3364dd4e3";
    let token = "ab".repeat(32);
    let mut credential = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(roots.0.join("runtime/session.json"))
        .unwrap();
    write!(
        credential,
        "{}",
        json!({"api_major":1,"address":address,"run_id":run,"bearer_token":token})
    )
    .unwrap();
    drop(credential);
    let cut = json!({
        "instance_id":instance,"run_id":run,"view_id":view,"published_commit":"4","generation":"1",
        "columns":[{"name":"v","data_type":"int64","nullable":false}],"total_rows":"0","total_multiplicity":"0",
    });
    let mut page = cut.clone();
    page["handle"] = json!(handle);
    page["offset"] = json!("0");
    page["rows"] = json!([]);
    let mut header = cut;
    header["kind"] = json!("header");
    header["format"] = json!("rowvane-results-v1");
    let replies = [
        ("GET", "/api/v1/status".into(), "application/json", json!({
            "api_major":1,"instance_id":instance,"run_id":run,"published_commit":"4",
            "capabilities":["snapshot_export","snapshot_paging"],"limits":{"snapshot_export_bytes":"4096"},
        }).to_string()),
        ("POST", format!("/api/v1/views/{view}/snapshot-handles"), "application/json", page.to_string()),
        ("GET", format!("/api/v1/snapshot-handles/{handle}/export"), "application/x-ndjson", format!("{header}\n")),
        ("DELETE", format!("/api/v1/snapshot-handles/{handle}"), "application/json", json!({"run_id":run,"released":true}).to_string()),
    ];
    let fake = tokio::spawn(async move {
        for (method, path, content_type, reply) in replies {
            let (socket, _) = listener.accept().await.unwrap();
            let authorization = format!("Bearer {token}");
            http1::Builder::new()
                .keep_alive(false)
                .serve_connection(
                    TokioIo::new(socket),
                    service_fn(move |request: Request<Incoming>| {
                        assert_eq!(request.method().as_str(), method);
                        assert_eq!(request.uri().path(), path);
                        assert!(
                            request
                                .headers()
                                .get("authorization")
                                .is_some_and(|header| header.as_bytes() == authorization.as_bytes())
                        );
                        let reply = reply.clone();
                        async move {
                            request.into_body().collect().await.unwrap();
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .header("content-type", content_type)
                                    .body(Full::new(hyper::body::Bytes::from(reply)))
                                    .unwrap(),
                            )
                        }
                    }),
                )
                .await
                .unwrap();
        }
    });
    let rejected = run_live_export(&roots.0, view, "unfinished.ndjson", false).await;
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("EXPORT_INCOMPLETE"));
    timeout(std::time::Duration::from_secs(5), fake)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        fs::read_dir(roots.0.join("runtime/exports"))
            .unwrap()
            .count(),
        0
    );
}

#[tokio::test]
async fn native_live_export_reads_a_large_cut_while_writes_continue() {
    use rowvane_core::{
        Identifier, Value as Cell,
        database::Mutation,
        durable::{RegistrationDefinition, Request},
        storage::CommitOutcome,
    };
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let roots = Roots::new();
    let mut store = EngineStore::open(roots.0.join("data"), StoreOptions::default()).unwrap();
    let table = Id::new("b549dd7f-1abb-4afd-87ba-6fa6d1a9fc90").unwrap();
    let key = Id::new("6ed74b65-c495-401e-aa0d-cedd65b103b6").unwrap();
    let view = Id::new("2d6f549d-f544-43bb-85a3-0cafbf928bb8").unwrap();
    let producer = Id::new("3cb75afa-9b8f-44be-9b80-4a4384978a5a").unwrap();
    let definition = serde_json::from_value(json!({
        "name":"items","primary_key_column_id":key,
        "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false}],
    }))
    .unwrap();
    assert!(matches!(
        store.create_table(table.clone(), definition),
        CommitOutcome::Committed(_)
    ));
    assert!(matches!(
        store.register_view(
            view.clone(),
            Identifier::new("all_items", false).unwrap(),
            "SELECT id FROM items".into()
        ),
        CommitOutcome::Committed(_)
    ));
    assert!(matches!(
        store.register_producer(
            producer.clone(),
            RegistrationDefinition {
                label: "fixture".into()
            }
        ),
        CommitOutcome::Committed(_)
    ));
    for (index, start) in (0..10_001).step_by(1000).enumerate() {
        let operations = (start..10_001.min(start + 1000))
            .map(|id| Mutation::Insert {
                table_id: table.as_str().into(),
                row: vec![Cell::Int64(Some(id))],
            })
            .collect();
        assert!(matches!(
            store.submit(
                &producer,
                index as u64 + 1,
                Request {
                    schema_versions: Default::default(),
                    expected_commit: None,
                    operations,
                }
            ),
            CommitOutcome::Committed(_)
        ));
    }
    let prior = store.published_commit().to_string();
    drop(store);

    let (address, auth, stop, task) = start_client_server(&roots).await;
    let legacy = format!(
        "GET /api/v1/views/{}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n",
        view.as_str()
    );
    let (status, refusal) = exchange(address, &legacy).await;
    assert_eq!(status, 413);
    assert_eq!(refusal["error"]["code"], "SNAPSHOT_LIMIT");
    let mutation = json!({"producer_id":producer,"sequence":"12","expected_commit":prior,
        "mutations":[{"op":"insert","table_id":table,"row":[{"type":"int64","value":"10001"}]}]})
    .to_string();
    let write = format!(
        "POST /api/v1/transactions HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{mutation}",
        mutation.len()
    );
    let (export, (status, receipt)) = tokio::join!(
        run_live_export(&roots.0, view.as_str(), "large.ndjson", false),
        exchange(address, &write),
    );
    assert_eq!(status, 200, "{receipt}");
    assert!(
        export.status.success(),
        "{}",
        String::from_utf8_lossy(&export.stderr)
    );
    let completion: Value = serde_json::from_slice(&export.stdout).unwrap();
    let rows = if completion["published_commit"] == prior {
        10_001
    } else {
        assert_eq!(completion["published_commit"], receipt["commit_id"]);
        10_002
    };
    let bytes = fs::read(roots.0.join("runtime/exports/large.ndjson")).unwrap();
    assert_eq!(
        completion["sha256"],
        format!("{:x}", Sha256::digest(&bytes))
    );
    assert_eq!(completion["total_rows"], rows.to_string());
    let result = std::str::from_utf8(&bytes).unwrap().lines().skip(1);
    assert_eq!(result.clone().count(), rows);
    for (index, line) in result.enumerate() {
        let row: Value = serde_json::from_str(line).unwrap();
        assert_eq!(row["values"][0]["value"], index.to_string());
        assert_eq!(row["multiplicity"], "1");
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_view_cli_follows_loaded_results_through_restart() {
    use serde_json::json;
    use std::{
        io::{BufRead, BufReader},
        process::{Child, Command, Stdio},
        time::Duration,
    };

    struct WatchChild(Child);
    impl Drop for WatchChild {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    async fn next_frame(lines: &mut tokio::sync::mpsc::UnboundedReceiver<String>) -> Value {
        let line = timeout(Duration::from_secs(5), lines.recv())
            .await
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }

    let roots = Roots::new();
    let id = |number| format!("95d48045-a32f-472e-8ec7-{number:012x}");
    let (table, key, text, view, producer) = (id(1), id(2), id(3), id(4), id(5));
    let (address, auth, stop, task) = start_client_server(&roots).await;
    fs::write(
        roots.0.join("catalog.json"),
        json!({
            "format_version":"1",
            "tables":[{"table_id":table,"definition":{"name":"items","primary_key_column_id":key,
                "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false},
                    {"column_id":text,"name":"kind","type":"text","nullable":true}]}}],
            "views":[{"view_id":view,"name":"kinds","sql":"SELECT kind FROM items"}],
        })
        .to_string(),
    )
    .unwrap();
    assert_eq!(
        submit_receipt(run_catalog_apply(&roots.0).await)["published_commit"],
        "2"
    );
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({
            "producer_id":producer,"definition":{"label":"watch fixture"},
        }),
    )
    .await;
    let row = |id: &str, kind: Value| {
        json!({"table_id":table,"op":"insert","row":[
            {"type":"int64","value":id}, {"type":"text","value":kind},
        ]})
    };
    catalog_fixture_post(
        address,
        &auth,
        "transactions",
        json!({
            "producer_id":producer,"sequence":"1","expected_commit":null,
            "mutations":[row("1",Value::Null), row("2",Value::Null), row("3",json!("other"))],
        }),
    )
    .await;

    for _ in 0..4 {
        catalog_fixture_post(
            address,
            &auth,
            &format!("views/{view}/snapshot-handles"),
            json!({"page_size":"1"}),
        )
        .await;
    }
    let args = [
        "watch-view",
        "--runtime-dir",
        "runtime",
        "--view",
        &view,
        "--count",
        "1",
    ];
    let metadata = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(metadata["view_id"], view);
    assert_eq!(metadata["published_commit"], "4");
    assert_eq!(metadata["generation"], "1");
    assert_eq!(metadata["total_rows"], "2");
    assert_eq!(metadata["total_multiplicity"], "3");
    assert_eq!(metadata["rows"], json!([]));
    assert_eq!(metadata["columns"], json!([]));
    assert!(metadata.get("resume_token").is_none());
    let included = args
        .into_iter()
        .chain(["--include-resume-token", "yes"])
        .collect::<Vec<_>>();
    let token_frame = submit_receipt(run_cli(&roots.0, &included).await);
    assert_eq!(
        token_frame["resume_token"],
        json!({
            "format":"rowvane-view-resume-v1", "instance_id":metadata["instance_id"],
            "write_lineage":{"kind":"original"}, "view_id":view,
            "generation":"1", "published_commit":"4"
        })
    );
    let path = roots.0.join("resume.json");
    fs::write(&path, token_frame["resume_token"].to_string()).unwrap();
    let resume_args = [
        "watch-view",
        "--runtime-dir",
        "runtime",
        "--view",
        view.as_str(),
        "--resume-token",
        "resume.json",
        "--count",
        "1",
    ];
    let conflict = resume_args
        .into_iter()
        .chain(["--after-commit", "4"])
        .collect::<Vec<_>>();
    let refused = run_cli(&roots.0, &conflict).await;
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("--after-commit"));
    // An accepted malformed token would emit the current cut immediately.
    let malformed_lineage = |lineage: Value| {
        let mut token = token_frame["resume_token"].clone();
        token["published_commit"] = json!("3");
        token["write_lineage"] = lineage;
        token.to_string()
    };
    for malformed in [
        malformed_lineage(json!({"kind":"original","authority_epoch":view})),
        malformed_lineage(json!(["original"])),
        malformed_lineage(Value::Null),
        format!(
            "{{\"format\":\"wrong\",{}",
            &token_frame["resume_token"].to_string()[1..]
        ),
        format!("{}{}", token_frame["resume_token"], " ".repeat(4096)),
    ] {
        fs::write(&path, malformed).unwrap();
        let refused = run_cli(&roots.0, &resume_args).await;
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("WATCH_RESUME_TOKEN"));
    }
    for commit in ["4", "3"] {
        let mut wrong = token_frame["resume_token"].clone();
        wrong["published_commit"] = json!(commit);
        wrong["write_lineage"] = json!({"kind":"guarded","backup_index_sha256":"a".repeat(64)});
        fs::write(&path, wrong.to_string()).unwrap();
        for wait in [false, true] {
            let mut command = resume_args.to_vec();
            if wait {
                command.extend(["--wait-readable", "2"]);
            }
            let refused = run_cli(&roots.0, &command).await;
            assert!(!refused.status.success());
            assert!(refused.stdout.is_empty());
            assert!(String::from_utf8_lossy(&refused.stderr).contains("WATCH_LINEAGE_CHANGED"));
        }
    }
    fs::write(&path, token_frame["resume_token"].to_string()).unwrap();
    let with_preview = args
        .into_iter()
        .chain(["--preview", "1"])
        .collect::<Vec<_>>();
    let frame = submit_receipt(run_cli(&roots.0, &with_preview).await);
    assert_eq!(frame["published_commit"], metadata["published_commit"]);
    assert_eq!(frame["run_id"], metadata["run_id"]);
    assert_eq!(
        frame["columns"],
        json!([{"name":"kind","data_type":"text","nullable":true}])
    );
    assert_eq!(
        frame["rows"],
        json!([{"values":[{"type":"text","value":null}],"multiplicity":"2"}])
    );

    let spawn_watch = |count: &str, generation: Option<&str>, after: Option<&str>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"));
        command.current_dir(&roots.0).args([
            "watch-view",
            "--runtime-dir",
            "runtime",
            "--view-name",
            "kinds",
            "--preview",
            "2",
            "--count",
            count,
        ]);
        if let Some(generation) = generation {
            command.args(["--expect-generation", generation]);
        }
        if let Some(after) = after {
            command.args(["--after-commit", after]);
        }
        let mut child = WatchChild(
            command
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let stdout = child.0.stdout.take().unwrap();
        let (send, lines) = tokio::sync::mpsc::unbounded_channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if send.send(line.unwrap()).is_err() {
                    break;
                }
            }
        });
        (child, lines)
    };
    let session_path = roots.0.join("runtime/session.json");
    let live_session = fs::read(&session_path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&live_session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let gap = tokio::spawn(async move {
        for (expected, refusal) in [
            ("GET /api/v1/status ", None),
            ("GET /api/v1/catalog ", Some((503, "QUEUE_FULL", false))),
            ("GET /api/v1/status ", None),
            ("GET /api/v1/catalog ", None),
            ("GET /api/v1/views/", None),
            (
                "GET /api/v1/events?",
                Some((409, "RESNAPSHOT_REQUIRED", false)),
            ),
            ("GET /api/v1/status ", None),
            ("GET /api/v1/views/", None),
            (
                "GET /api/v1/events?",
                Some((409, "RESNAPSHOT_REQUIRED", true)),
            ),
        ] {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, first, forwarded) = relay_request(stream, address).await;
            assert!(first.starts_with(expected), "{first}");
            if let Some((code, error, restore_session)) = refusal {
                if restore_session {
                    fs::write(&session_path, &live_session).unwrap();
                }
                let body = json!({"error":{"code":error}}).to_string();
                relay_reply(stream, code, &body).await;
            } else {
                let (code, body) = exchange_text(address, &forwarded).await;
                assert_eq!(code, 200);
                relay_reply(stream, code, &body).await;
            }
        }
    });
    let (mut watcher, mut lines) = spawn_watch("4", None, None);
    let original = next_frame(&mut lines).await;
    assert_eq!(original["published_commit"], "4");
    timeout(Duration::from_secs(5), gap).await.unwrap().unwrap();
    assert!(
        timeout(Duration::from_millis(450), lines.recv())
            .await
            .is_err()
    );
    let (mut fixed_watcher, mut fixed_lines) = spawn_watch("4", Some("1"), None);
    let fixed = next_frame(&mut fixed_lines).await;
    assert_eq!(fixed, original);
    let mut change = row("1", json!("changed"));
    change["op"] = json!("upsert");
    catalog_fixture_post(
        address,
        &auth,
        "transactions",
        json!({
            "producer_id":producer,"sequence":"2","expected_commit":null,"mutations":[change],
        }),
    )
    .await;
    let corrected = next_frame(&mut lines).await;
    assert_eq!(corrected["published_commit"], "5");
    assert_eq!(corrected["total_rows"], "3");
    assert_eq!(corrected["rows"][0]["multiplicity"], "1");
    assert_eq!(corrected["rows"][1]["values"][0]["value"], "changed");
    assert_eq!(next_frame(&mut fixed_lines).await, corrected);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    assert!(
        timeout(Duration::from_millis(500), fixed_lines.recv())
            .await
            .is_err()
    );
    catalog_fixture_post(
        address,
        &auth,
        "catalog/view-replacements",
        json!({
            "operation_id":id(6),"view_id":view,"expected_generation":"1","expected_commit":null,
            "sql":"SELECT COUNT(*) AS n FROM items",
        }),
    )
    .await;
    let replacement = next_frame(&mut lines).await;
    assert_eq!(replacement["published_commit"], "6");
    assert_eq!(replacement["generation"], "2");
    assert_eq!(
        replacement["rows"][0]["values"][0],
        json!({"type":"int128","value":"3"})
    );
    assert!(
        timeout(Duration::from_secs(5), fixed_lines.recv())
            .await
            .unwrap()
            .is_none()
    );
    assert!(!fixed_watcher.0.wait().unwrap().success());
    let mut fixed_error = String::new();
    std::io::Read::read_to_string(
        &mut fixed_watcher.0.stderr.take().unwrap(),
        &mut fixed_error,
    )
    .unwrap();
    assert!(
        fixed_error.contains("VIEW_GENERATION_CHANGED"),
        "{fixed_error}"
    );
    let stale = run_cli(
        &roots.0,
        &[
            "watch-view",
            "--runtime-dir",
            "runtime",
            "--view",
            view.as_str(),
            "--expect-generation",
            "1",
            "--count",
            "1",
        ],
    )
    .await;
    assert!(!stale.status.success());
    assert!(stale.stdout.is_empty());
    assert!(String::from_utf8_lossy(&stale.stderr).contains("VIEW_GENERATION_CHANGED"));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    assert!(
        timeout(Duration::from_millis(700), lines.recv())
            .await
            .is_err()
    );
    let (mut resumed_watcher, mut resumed_lines) = spawn_watch("1", Some("2"), Some("6"));
    assert!(
        timeout(Duration::from_millis(350), resumed_lines.recv())
            .await
            .is_err()
    );
    catalog_fixture_post(
        address,
        &auth,
        "transactions",
        json!({
            "producer_id":producer,"sequence":"3","expected_commit":null,
            "mutations":[{"table_id":table,"op":"delete","key":{"type":"int64","value":"1"}}],
        }),
    )
    .await;
    let resumed = next_frame(&mut lines).await;
    assert_eq!(resumed["published_commit"], "7");
    assert_ne!(resumed["run_id"], original["run_id"]);
    assert_eq!(resumed["instance_id"], original["instance_id"]);
    assert_eq!(resumed["rows"][0]["values"][0]["value"], "2");
    assert_eq!(next_frame(&mut resumed_lines).await, resumed);
    assert!(resumed_watcher.0.wait().unwrap().success());
    let mut token = token_frame["resume_token"].clone();
    token["published_commit"] = json!("6");
    token["generation"] = json!("2");
    fs::write(&path, token.to_string()).unwrap();
    let token_resume = submit_receipt(run_cli(&roots.0, &resume_args).await);
    assert_eq!(token_resume["run_id"], resumed["run_id"]);
    assert_ne!(token_resume["run_id"], metadata["run_id"]);
    token["published_commit"] = json!("7");
    assert_eq!(token_resume["resume_token"], token);
    let ahead = run_cli(
        &roots.0,
        &[
            "watch-view",
            "--runtime-dir",
            "runtime",
            "--view",
            view.as_str(),
            "--after-commit",
            "18446744073709551615",
            "--count",
            "1",
        ],
    )
    .await;
    assert!(!ahead.status.success());
    assert!(ahead.stdout.is_empty());
    assert!(String::from_utf8_lossy(&ahead.stderr).contains("WATCH_CHECKPOINT_AHEAD"));
    let wrong_workspace = run_cli(
        &roots.0,
        &[
            "watch-view",
            "--runtime-dir",
            "runtime",
            "--view",
            view.as_str(),
            "--expect-instance",
            id(999).as_str(),
            "--expect-generation",
            "2",
            "--after-commit",
            "6",
            "--count",
            "1",
        ],
    )
    .await;
    assert!(!wrong_workspace.status.success());
    assert!(wrong_workspace.stdout.is_empty());
    assert!(String::from_utf8_lossy(&wrong_workspace.stderr).contains("WATCH_INSTANCE_CHANGED"));
    let zero = run_cli(
        &roots.0,
        &[
            "watch-view",
            "--runtime-dir",
            "runtime",
            "--view",
            view.as_str(),
            "--after-commit",
            "0",
            "--expect-instance",
            resumed["instance_id"].as_str().unwrap(),
            "--expect-generation",
            "2",
            "--count",
            "1",
            "--preview",
            "2",
        ],
    )
    .await;
    assert_eq!(submit_receipt(zero), resumed);
    assert!(
        timeout(Duration::from_secs(5), lines.recv())
            .await
            .unwrap()
            .is_none()
    );
    assert!(watcher.0.wait().unwrap().success());

    let (mut replaced_watcher, mut lines) = spawn_watch("2", None, None);
    assert_eq!(next_frame(&mut lines).await["published_commit"], "7");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let unrelated = Roots::with_instance(Id::new(&id(8)).unwrap(), StoreOptions::default());
    let second = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        &unrelated.0.join("data"),
        &roots.0.join("runtime"),
    )
    .await
    .unwrap();
    let (_, _, stop, task) = start_submit_server(second, &roots.0).await;
    assert!(
        timeout(Duration::from_secs(5), lines.recv())
            .await
            .unwrap()
            .is_none()
    );
    assert!(!replaced_watcher.0.wait().unwrap().success());
    let mut error = String::new();
    std::io::Read::read_to_string(&mut replaced_watcher.0.stderr.take().unwrap(), &mut error)
        .unwrap();
    assert!(error.contains("WATCH_INSTANCE_CHANGED"), "{error}");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_view_cli_refuses_changed_lineage_before_skipping_or_reading_another_frame() {
    use serde_json::json;
    use std::time::Duration;
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let id = |number| format!("95d48045-a32f-472e-8ec7-{number:012x}");
    let (table, key, view) = (id(1), id(2), id(3));
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({"table_id":table,
        "definition":{"name":"items","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"id","type":"int64","nullable":false}]}}),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({"view_id":view,"name":"items_view","sql":"SELECT id FROM items"}),
    )
    .await;
    let session_path = roots.0.join("runtime/session.json");
    let live_session = fs::read(&session_path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&live_session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let proxy = tokio::spawn(async move {
        for (expected, change_lineage) in [
            ("GET /api/v1/status ", false),
            ("GET /api/v1/views/", false),
            ("GET /api/v1/events?", false),
            ("GET /api/v1/status ", true),
        ] {
            let (stream, _) = timeout(Duration::from_secs(5), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let (stream, first, forwarded) = relay_request(stream, address).await;
            assert!(first.starts_with(expected), "{first}");
            if expected.contains("events?") {
                relay_reply(stream, 409, r#"{"error":{"code":"RESNAPSHOT_REQUIRED"}}"#).await;
            } else {
                let (code, body) = exchange_text(address, &forwarded).await;
                assert_eq!(code, 200);
                let mut document: Value = serde_json::from_str(&body).unwrap();
                if change_lineage {
                    document["write_lineage"] =
                        json!({"kind":"guarded","backup_index_sha256":"a".repeat(64)});
                }
                relay_reply(stream, 200, &document.to_string()).await;
            }
        }
        // The old watcher issues another summary read despite a changed lineage. Answer it
        // with a non-retryable refusal so the failing test can exit without hanging.
        if let Ok(Ok((stream, _))) = timeout(Duration::from_secs(2), listener.accept()).await {
            let (stream, _, _) = relay_request(stream, address).await;
            relay_reply(stream, 400, r#"{"error":{"code":"UNEXPECTED_READ"}}"#).await;
        }
    });
    let output = run_cli(
        &roots.0,
        &[
            "watch-view",
            "--runtime-dir",
            "runtime",
            "--view",
            &view,
            "--count",
            "2",
        ],
    )
    .await;
    proxy.await.unwrap();
    assert!(!output.status.success());
    assert_eq!(String::from_utf8_lossy(&output.stdout).lines().count(), 1);
    assert!(String::from_utf8_lossy(&output.stderr).contains("WATCH_LINEAGE_CHANGED"));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn watch_view_cli_requires_plaintext_consent_only_for_encrypted_previews() {
    use serde_json::json;
    use std::{
        process::{Command, Stdio},
        sync::Arc,
        time::Duration,
    };

    let options = StoreOptions {
        workspace_key: Some(Arc::new(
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
    let id = |number| format!("b72f25aa-ed29-478f-b975-{number:012x}");
    let (table, key, view, producer) = (id(1), id(2), id(3), id(4));
    fs::write(
        roots.0.join("catalog.json"),
        json!({
            "format_version":"1",
            "tables":[{"table_id":table,"definition":{"name":"items","primary_key_column_id":key,
                "columns":[{"column_id":key,"name":"id","type":"text","nullable":false}]}}],
            "views":[{"view_id":view,"name":"items_view","sql":"SELECT id FROM items"}],
        })
        .to_string(),
    )
    .unwrap();
    submit_receipt(run_catalog_apply(&roots.0).await);
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({
            "producer_id":producer,"definition":{"label":"watch fixture"},
        }),
    )
    .await;
    catalog_fixture_post(address, &auth, "transactions", json!({
        "producer_id":producer,"sequence":"1","expected_commit":null,
        "mutations":[{"table_id":table,"op":"insert","row":[{"type":"text","value":"fixture-private-id"}]}],
    })).await;

    let args = [
        "watch-view",
        "--runtime-dir",
        "runtime",
        "--view-name",
        "items_view",
        "--count",
        "1",
    ];
    let default = run_cli(&roots.0, &args).await;
    assert!(!String::from_utf8_lossy(&default.stdout).contains("fixture-private-id"));
    assert_eq!(submit_receipt(default)["total_rows"], "1");
    let token = args
        .into_iter()
        .chain(["--include-resume-token", "yes"])
        .collect::<Vec<_>>();
    let metadata = submit_receipt(run_cli(&roots.0, &token).await);
    assert_eq!(metadata["rows"], json!([]));
    assert_eq!(
        metadata["resume_token"]["write_lineage"],
        json!({"kind":"original"})
    );
    let token_preview = token
        .into_iter()
        .chain(["--preview", "1"])
        .collect::<Vec<_>>();
    let refused = run_cli(&roots.0, &token_preview).await;
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("PLAINTEXT_EXPORT_CONFIRMATION"));
    let mut preview = args
        .into_iter()
        .chain(["--preview", "1"])
        .collect::<Vec<_>>();
    let refused = run_cli(&roots.0, &preview).await;
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("PLAINTEXT_EXPORT_CONFIRMATION"));
    preview.extend(["--confirm-plaintext", "yes"]);
    let consented = submit_receipt(run_cli(&roots.0, &preview).await);
    assert_eq!(
        consented["rows"][0]["values"][0]["value"],
        "fixture-private-id"
    );

    let mut child = Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
        .current_dir(&roots.0)
        .args(&args[..5])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let join = tokio::task::spawn_blocking(move || {
        let mut first = String::new();
        std::io::BufRead::read_line(
            &mut std::io::BufReader::new(child.stdout.take().unwrap()),
            &mut first,
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&first).unwrap()["published_commit"],
            "4"
        );
        let until = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                return status;
            }
            if std::time::Instant::now() >= until {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("watcher did not stop when its output pipe closed");
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    });
    assert!(join.await.unwrap().success());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_clock_details_follow_effective_partitions_and_rolling_time() {
    use serde_json::json;

    let roots = Roots::new();
    let table = "df35a614-bc9d-442c-90b7-000000000001";
    let key = "df35a614-bc9d-442c-90b7-000000000002";
    let source = "df35a614-bc9d-442c-90b7-000000000003";
    let time = |value: &str| json!({"type":"timestamp_utc","value":value});
    fs::write(roots.0.join("catalog.json"), json!({
        "format_version":"2",
        "tables":[{"table_id":table,"definition":{"name":"samples","primary_key_column_id":key,
            "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false}]}}],
        "sources":[{"source_id":source,"definition":{"table_id":table,"partitions":2,"mode":"versioned"}}],
        "views":[],
    }).to_string()).unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    assert_eq!(
        submit_receipt(run_catalog_apply(&roots.0).await)["published_commit"],
        "2"
    );
    let request = |path: &str, auth: &str| {
        format!("GET /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n")
    };
    let endpoint = format!("sources/{source}/clocks");
    let read = async || {
        let (status, value) = exchange(address, &request(&endpoint, &auth)).await;
        assert_eq!(status, 200, "{value}");
        assert_eq!(value["source_id"], source);
        assert_eq!(value["table_id"], table);
        assert_eq!(value["epoch"], "1");
        value
    };
    let advance = |partition, sequence: &str, watermark: Value| {
        let action = if watermark.is_null() {
            json!({"op":"end_partition"})
        } else {
            json!({"op":"advance_watermark","watermark":watermark})
        };
        catalog_fixture_post(
            address,
            &auth,
            "source-controls",
            json!({
                "source_id":source,"epoch":"1","partition":partition,"sequence":sequence,
                "expected_offset":"0","action":action,
            }),
        )
    };
    let pending = read().await;
    assert_eq!(
        pending["partitions"],
        json!([
            {"partition":0,"ended":false,"watermark":null},
            {"partition":1,"ended":false,"watermark":null},
        ])
    );
    assert_eq!(pending["rolling_clock"], Value::Null);
    assert_eq!(pending["published_commit"], "2");
    assert_eq!(exchange(address, &request(&endpoint, "")).await.0, 401);
    let status = exchange(address, &request("status", &auth)).await.1;
    assert!(
        status["capabilities"]
            .as_array()
            .unwrap()
            .contains(&json!("source_clock_details"))
    );

    advance(0, "1", time("30")).await;
    let waiting = read().await;
    assert_eq!(waiting["clock"], json!({"watermark":null,"complete":false}));
    assert_eq!(waiting["partitions"][0]["watermark"], time("30"));
    advance(1, "1", time("10")).await;
    assert_eq!(
        read().await["clock"],
        json!({"watermark":time("10"),"complete":false})
    );
    advance(1, "2", Value::Null).await;
    let progressed = read().await;
    assert_eq!(
        progressed["clock"],
        json!({"watermark":time("30"),"complete":false})
    );
    assert_eq!(
        progressed["partitions"][1],
        json!({"partition":1,"ended":true,"watermark":time("10")})
    );
    advance(0, "2", Value::Null).await;
    catalog_fixture_post(
        address,
        &auth,
        "source-clocks",
        json!({
            "source_id":source,"epoch":"1","sequence":"1","time":time("31"),
        }),
    )
    .await;
    let complete = read().await;
    assert_eq!(complete["published_commit"], "7");
    assert_eq!(
        complete["clock"],
        json!({"watermark":time("30"),"complete":true})
    );
    assert_eq!(
        complete["rolling_clock"],
        json!({"time":time("31"),"sequence":"1"})
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_preflight_checks_names_and_sql_without_writing() {
    use serde_json::json;

    let roots = Roots::new();
    let id = |number| format!("0f1433ac-177f-4529-953f-{number:012x}");
    let (table, source, view) = (id(1), id(2), id(3));
    let definition = |table_id: &str, name, key| {
        json!({
            "table_id":table_id,"definition":{"name":name,"primary_key_column_id":key,
            "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false}]},
        })
    };
    let mut manifest = json!({
        "format_version":"2",
        "tables":[definition(&table,"measurements",id(4))],
        "sources":[{"source_id":source,"definition":{"table_id":table,"partitions":1,"mode":"versioned"}}],
        "views":[{"view_id":view,"name":"measurements_view","sql":"SELECT missing FROM measurements"}],
    });
    let path = roots.0.join("catalog.json");
    let check = || run_catalog_command(&roots.0, "check-catalog");
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let status = format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    fs::write(&path, manifest.to_string()).unwrap();
    let rejected = run_catalog_apply(&roots.0).await;
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("UNKNOWN_COLUMN"));
    assert_eq!(exchange(address, &status).await.1["published_commit"], "0");
    let rejected = check().await;
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("UNKNOWN_COLUMN"));

    manifest["views"][0]["sql"] = json!("SELECT id FROM measurements");
    fs::write(&path, manifest.to_string()).unwrap();
    let session_path = roots.0.join("runtime/session.json");
    let original_session = fs::read(&session_path).unwrap();
    let checked_at_relay = async |include_sources| {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut relayed: Value = serde_json::from_slice(&original_session).unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&session_path, relayed.to_string()).unwrap();
        let relay = tokio::spawn(relay_manifest_reads(
            listener,
            address,
            1,
            include_sources,
            include_sources.then_some(1),
            Vec::new(),
        ));
        let checked = submit_receipt(check().await);
        relay.await.unwrap();
        fs::write(&session_path, &original_session).unwrap();
        checked
    };
    let checked = checked_at_relay(true).await;
    assert_eq!(checked["would_apply"], 3);
    assert_eq!(checked["unchanged"], 0);
    assert_eq!(checked["published_commit"], "0");
    assert_eq!(checked["write_ready"], true);
    let applied = submit_receipt(run_catalog_apply(&roots.0).await);
    assert_eq!(applied["applied"], checked["would_apply"]);
    assert_eq!(applied["published_commit"], "3");
    assert_eq!(submit_receipt(check().await)["unchanged"], 3);

    catalog_fixture_post(
        address,
        &auth,
        "catalog/migrations",
        json!({
            "operation_id":id(5),"table_id":table,"expected_schema_version":"1",
            "column":{"column_id":id(6),"name":"quality","type":"bool","nullable":false},
            "default":{"type":"bool","value":false},
        }),
    )
    .await;
    let later = json!({
        "format_version":"1","tables":[],
        "views":[{"view_id":id(7),"name":"quality_view","sql":"SELECT quality FROM measurements"}],
    });
    fs::write(&path, later.to_string()).unwrap();
    let checked = checked_at_relay(false).await;
    assert_eq!(checked["published_commit"], "4");
    assert_eq!(checked["would_apply"], 1);
    assert_eq!(
        submit_receipt(run_catalog_apply(&roots.0).await)["applied"],
        1
    );
    assert_eq!(exchange(address, &status).await.1["published_commit"], "5");

    fs::write(
        &path,
        json!({
            "format_version":"1","tables":[definition(&id(8),"quality_view",id(9))],"views":[],
        })
        .to_string(),
    )
    .unwrap();
    for output in [check().await, run_catalog_apply(&roots.0).await] {
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("CATALOG_CONFLICT"));
    }
    assert_eq!(exchange(address, &status).await.1["published_commit"], "5");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_preflight_rejects_incompatible_source_ownership() {
    use serde_json::json;

    let roots = Roots::new();
    let id = |number| format!("3ab30726-773e-4a06-80ad-{number:012x}");
    let table = id(1);
    let key = id(2);
    let mut manifest = json!({
        "format_version":"2",
        "tables":[{"table_id":table,"definition":{"name":"events","primary_key_column_id":key,
            "columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":id(3),"name":"seen_at","type":"timestamp_utc","nullable":false}
            ]},
        }],
        "sources":[{"source_id":id(4),"definition":{"table_id":table,"partitions":1,
            "mode":"versioned","retention":"window_only"}}],
        "views":[{"view_id":id(5),"name":"event_log","sql":"SELECT id FROM events"}],
    });
    let path = roots.0.join("catalog.json");
    let window_source = manifest["sources"][0].clone();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let status = format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    for code in ["WINDOW_ONLY_SOURCE", "WINDOW_SOURCE_REQUIRED"] {
        fs::write(&path, manifest.to_string()).unwrap();
        for command in ["apply-catalog", "check-catalog"] {
            let refused = run_catalog_command(&roots.0, command).await;
            assert!(!refused.status.success());
            assert!(String::from_utf8_lossy(&refused.stderr).contains(code));
            assert_eq!(exchange(address, &status).await.1["published_commit"], "0");
        }
        manifest["format_version"] = json!("1");
        manifest.as_object_mut().unwrap().remove("sources");
        manifest["views"][0]["sql"] =
            json!("SELECT id FROM events WHERE ROLLING_LAST(seen_at, 10, 5)");
    }

    manifest["views"][0]["sql"] = json!("SELECT id FROM events");
    fs::write(&path, manifest.to_string()).unwrap();
    assert_eq!(
        submit_receipt(run_catalog_apply(&roots.0).await)["published_commit"],
        "2",
    );
    manifest["format_version"] = json!("2");
    manifest["sources"] = json!([window_source]);
    manifest["tables"][0]["table_id"] = json!(id(6));
    manifest["tables"][0]["definition"]["name"] = json!("unrelated");
    manifest["views"] = json!([]);
    fs::write(&path, manifest.to_string()).unwrap();
    for command in ["check-catalog", "apply-catalog"] {
        let refused = run_catalog_command(&roots.0, command).await;
        assert!(!refused.status.success());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("WINDOW_ONLY_SOURCE"));
        assert_eq!(exchange(address, &status).await.1["published_commit"], "2");
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_clock_cli_replays_a_rolling_correction_after_restart() {
    use serde_json::json;

    let roots = Roots::new();
    let id = |number| format!("1c610c20-decc-4e6f-b9f4-{number:012x}");
    let (table, window_table, source, window_source, view) = (id(1), id(2), id(3), id(4), id(5));
    let name = "--Rolling Report";
    let time = |value: &str| json!({"type":"timestamp_utc","value":value});
    let clock = |source: &str, sequence: &str, instant: &str| {
        json!({
            "source_id":source,"epoch":"1","sequence":sequence,"time":time(instant),
        })
    };
    let table_input = |table_id: &str, name: &str, key: String, timestamp: String| {
        json!({
            "table_id":table_id,"definition":{"name":name,"primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":timestamp,"name":"seen_at","type":"timestamp_utc","nullable":false}
            ]},
        })
    };
    fs::write(roots.0.join("catalog.json"), json!({
        "format_version":"2","tables":[
            table_input(&table,"observations",id(6),id(7)),table_input(&window_table,"archived",id(8),id(9)),
        ],
        "sources":[
            {"source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1}},
            {"source_id":window_source,"definition":{"table_id":window_table,
                "mode":"versioned","retention":"window_only","partitions":1}},
        ],
        "views":[],
    }).to_string()).unwrap();
    let path = roots.0.join("clock.json");
    let apply = || {
        run_cli(
            &roots.0,
            &[
                "source-clock",
                "--runtime-dir",
                "runtime",
                "--request",
                "clock.json",
            ],
        )
    };
    let status = || async {
        submit_receipt(
            run_cli(
                &roots.0,
                &[
                    "source-status",
                    "--runtime-dir",
                    "runtime",
                    "--source",
                    &source,
                    "--partition",
                    "0",
                ],
            )
            .await,
        )
    };
    let (address, auth, stop, task) = start_client_server(&roots).await;
    assert_eq!(
        submit_receipt(run_catalog_apply(&roots.0).await)["published_commit"],
        "4"
    );
    assert!(status().await.get("rolling_clock").is_none());
    fs::write(&path, clock(&source, "1", "100").to_string()).unwrap();
    let seeded = submit_receipt(apply().await);
    assert_eq!(seeded["commit_id"], "5");
    assert!(seeded.get("partition").is_none());
    assert_eq!(status().await["rolling_clock"]["time"], time("100"));
    fs::write(
        roots.0.join("catalog.json"),
        json!({
            "format_version":"1","tables":[],"views":[{
                "view_id":view,"name":name,
                "sql":"SELECT id FROM observations WHERE ROLLING_LAST(seen_at, 10, 5)",
            }],
        })
        .to_string(),
    )
    .unwrap();
    let checked = submit_receipt(run_catalog_command(&roots.0, "check-catalog").await);
    assert_eq!(checked["would_apply"], 1);
    assert_eq!(checked["published_commit"], "5");
    assert_eq!(
        submit_receipt(run_catalog_apply(&roots.0).await)["published_commit"],
        "6"
    );
    catalog_fixture_post(address,&auth,"source-batches",json!({
        "source_id":source,"epoch":"1","partition":0,"offset":"1","events":[
            {"revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":"1"},time("91")]}},
            {"revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":"2"},time("104")]}},
        ],
    })).await;
    let request = |address, auth: &str| {
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n")
    };
    let rows = |value| json!([{"values":[{"type":"int64","value":value}],"multiplicity":"1"}]);
    let (_, initial) = exchange(address, &request(address, &auth)).await;
    assert_eq!(initial["published_commit"], "7");
    assert_eq!(initial["rows"], rows("1"));
    let discovery =
        submit_receipt(run_cli(&roots.0, &["list-views", "--runtime-dir", "runtime"]).await);
    assert_eq!(
        discovery,
        json!({
            "instance_id": initial["instance_id"], "run_id": initial["run_id"], "published_commit": "7",
            "views": [{"view_id": view, "name": name, "generation": "1"}],
        })
    );
    let root = &roots.0;
    let watch = |flag, target| async move {
        submit_receipt(
            run_cli(
                root,
                &[
                    "watch-view",
                    "--runtime-dir",
                    "runtime",
                    flag,
                    target,
                    "--count",
                    "1",
                    "--preview",
                    "1",
                ],
            )
            .await,
        )
    };
    assert_eq!(
        watch("--view-name", name).await,
        watch("--view", &view).await
    );

    let named_export = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "export-live-results",
                "--runtime-dir",
                "runtime",
                "--view-name",
                name,
                "--name",
                "named.ndjson",
            ],
        )
        .await,
    );
    let id_export = submit_receipt(run_live_export(&roots.0, &view, "by-id.ndjson", false).await);
    let exports = roots.0.join("runtime/exports");
    assert_eq!(named_export, id_export);
    assert_eq!(
        fs::read(exports.join("named.ndjson")).unwrap(),
        fs::read(exports.join("by-id.ndjson")).unwrap()
    );
    let not_found = run_cli(
        &roots.0,
        &[
            "export-live-results",
            "--runtime-dir",
            "runtime",
            "--view-name",
            "rolling report",
            "--name",
            "missing.ndjson",
        ],
    )
    .await;
    assert!(!not_found.status.success());
    assert!(String::from_utf8_lossy(&not_found.stderr).contains("VIEW_NAME_NOT_FOUND"));
    assert_eq!(fs::read_dir(exports).unwrap().count(), 4);
    let both = run_cli(
        &roots.0,
        &[
            "watch-view",
            "--runtime-dir",
            "runtime",
            "--view",
            &view,
            "--view-name",
            name,
            "--count",
            "1",
        ],
    )
    .await;
    assert!(!both.status.success());
    assert!(
        String::from_utf8_lossy(&both.stderr)
            .contains("choose exactly one of --view or --view-name")
    );

    let advanced = clock(&source, "2", "104").to_string();
    fs::write(&path, &advanced).unwrap();
    let session = roots.0.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&fs::read(&session).unwrap()).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(session, relayed.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/source-clocks ",
        true,
    ));
    let lost = apply().await;
    assert!(!lost.status.success());
    assert!(String::from_utf8_lossy(&lost.stderr).contains("SOURCE_CLOCK_OUTCOME_UNKNOWN"));
    assert_eq!(relay.await.unwrap().unwrap()["commit_id"], "8");
    let (_, corrected) = exchange(address, &request(address, &auth)).await;
    assert_eq!(corrected["published_commit"], "8");
    assert_eq!(corrected["rows"], rows("2"));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (_, _, stop, task) = start_client_server(&roots).await;
    assert_eq!(fs::read_to_string(&path).unwrap(), advanced);
    let replay = submit_receipt(apply().await);
    assert_eq!(replay["published_commit"], "8");
    assert_eq!(replay["receipt"]["commit"], "8");
    assert_eq!(replay["replayed_receipt"], true);
    assert_eq!(watch("--view-name", name).await["rows"], rows("2"));
    let position = status().await;
    assert_eq!(position["control_sequence"], "0");
    assert_eq!(position["rolling_clock"]["sequence"], "2");
    assert_eq!(position["rolling_clock"]["time"], time("104"));
    assert_eq!(position["rolling_clock"]["latest_receipt"]["commit"], "8");
    for (rejected, code) in [
        (clock(&source, "2", "105"), "ROLLING_CLOCK_CONFLICT"),
        (clock(&source, "3", "103"), "ROLLING_CLOCK_REGRESSION"),
        (clock(&window_source, "1", "100"), "WINDOW_ONLY_SOURCE"),
    ] {
        fs::write(&path, rejected.to_string()).unwrap();
        let output = apply().await;
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains(code));
    }
    assert_eq!(status().await["published_commit"], "8");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_control_cli_recovers_a_lost_reply_and_closes_two_partition_windows() {
    use serde_json::json;

    let roots = Roots::new();
    let table = "e8c9742a-f0cc-4064-a70f-1ca7b69bb551";
    let key = "e8c9742a-f0cc-4064-a70f-1ca7b69bb552";
    let timestamp = "e8c9742a-f0cc-4064-a70f-1ca7b69bb553";
    let source = "e8c9742a-f0cc-4064-a70f-1ca7b69bb554";
    let view = "e8c9742a-f0cc-4064-a70f-1ca7b69bb555";
    let time = |value: &str| json!({"type":"timestamp_utc","value":value});
    let watermark = |value: &str| json!({"op":"advance_watermark","watermark":time(value)});
    let control = |partition, sequence: &str, offset: &str, action| {
        json!({
            "source_id":source,"epoch":"1","partition":partition,"sequence":sequence,
            "expected_offset":offset,"action":action,
        })
    };
    let request_path = roots.0.join("control.json");
    let run_control = || {
        run_cli(
            &roots.0,
            &[
                "source-control",
                "--runtime-dir",
                "runtime",
                "--request",
                "control.json",
            ],
        )
    };
    let clock_zero = || async {
        run_cli(
            &roots.0,
            &[
                "source-status",
                "--runtime-dir",
                "runtime",
                "--source",
                source,
                "--partition",
                "0",
            ],
        )
        .await
    };
    let root = &roots.0;
    let prepare = |partition, option, value| async move {
        run_cli(
            root,
            &[
                "prepare-source-control",
                "--runtime-dir",
                "runtime",
                "--source",
                source,
                "--partition",
                partition,
                option,
                value,
            ],
        )
        .await
    };
    fs::write(roots.0.join("catalog.json"), json!({
        "format_version":"2",
        "tables":[{"table_id":table,"definition":{"name":"samples","primary_key_column_id":key,
            "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":timestamp,"name":"seen_at","type":"timestamp_utc","nullable":false}]}}],
        "sources":[{"source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":2}}],
        "views":[{"view_id":view,"name":"points",
            "sql":"SELECT TUMBLE_START(seen_at, 10, 0, 0, 20) AS bucket, COUNT(*) AS points FROM samples GROUP BY TUMBLE_START(seen_at, 10, 0, 0, 20)"}],
    }).to_string()).unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    assert_eq!(
        submit_receipt(run_catalog_apply(&roots.0).await)["published_commit"],
        "3"
    );
    let first = submit_receipt(clock_zero().await);
    assert_eq!(first["source_id"], source);
    assert_eq!(first["high_water"], "0");
    assert_eq!(first["control_sequence"], "0");
    assert_eq!(first["clock"]["watermark"], Value::Null);
    let stale = submit_receipt(prepare("1", "--watermark", "5").await);
    assert_eq!(stale, control(1, "1", "0", watermark("5")));
    for (partition, row) in [(0, "1"), (1, "2")] {
        catalog_fixture_post(address, &auth, "source-batches", json!({
            "source_id":source,"epoch":"1","partition":partition,"offset":"1","events":[{
                "revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":row},time("1")]},
            }],
        })).await;
    }
    fs::write(&request_path, stale.to_string()).unwrap();
    let raced = run_control().await;
    assert!(!raced.status.success() && raced.stdout.is_empty());
    assert!(String::from_utf8_lossy(&raced.stderr).contains("SOURCE_OFFSET_CONFLICT"));
    assert_eq!(submit_receipt(clock_zero().await)["published_commit"], "5");

    let session = roots.0.join("runtime/session.json");
    let live_session = fs::read(&session).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&live_session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session, relayed.to_string()).unwrap();
    let authorization = auth.to_ascii_lowercase();
    let partition_route = format!("GET /api/v1/sources/{source}/partitions/0 HTTP/1.1\r\n");
    let read_only = tokio::spawn(async move {
        for exhausted in [false, true] {
            for expected in ["GET /api/v1/status HTTP/1.1\r\n", &partition_route] {
                let (socket, _) = listener.accept().await.unwrap();
                let (socket, line, forwarded) = relay_request(socket, address).await;
                assert_eq!(line, expected);
                assert!(
                    forwarded
                        .to_ascii_lowercase()
                        .contains(authorization.trim())
                );
                let (code, mut reply) = exchange(address, &forwarded).await;
                assert_eq!(code, 200);
                if exhausted && line == partition_route {
                    let maximum = u64::MAX.to_string();
                    reply["published_commit"] = json!(maximum);
                    reply["control_sequence"] = json!(maximum);
                    reply["latest_control_sha256"] = json!("a".repeat(64));
                    reply["latest_control_receipt"] = json!({"commit":maximum});
                    reply["partition_watermark"] = time("-1");
                }
                relay_reply(socket, code, &reply.to_string()).await;
            }
        }
    });
    let prepared = prepare("0", "--watermark", "1970-01-01T05:30:00.000030+05:30").await;
    let first_control = String::from_utf8(prepared.stdout.clone()).unwrap();
    assert_eq!(
        submit_receipt(prepared),
        control(0, "1", "1", watermark("30"))
    );
    let overflow = prepare("0", "--watermark", "30").await;
    assert!(!overflow.status.success() && overflow.stdout.is_empty());
    assert!(String::from_utf8_lossy(&overflow.stderr).contains("SOURCE_CONTROL_LIMIT"));
    read_only.await.unwrap();
    fs::write(&session, live_session).unwrap();
    assert_eq!(submit_receipt(clock_zero().await)["published_commit"], "5");
    fs::write(&request_path, &first_control).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session, relayed.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/source-controls ",
        true,
    ));
    let lost = run_control().await;
    assert!(!lost.status.success());
    assert!(String::from_utf8_lossy(&lost.stderr).contains("SOURCE_CONTROL_OUTCOME_UNKNOWN"));
    assert_eq!(relay.await.unwrap().unwrap()["commit_id"], "6");
    assert_eq!(fs::read_to_string(&request_path).unwrap(), first_control);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    let recovered = submit_receipt(run_control().await);
    assert_eq!(recovered["source_id"], source);
    assert_eq!(recovered["partition"], 0);
    assert_eq!(recovered["sequence"], "1");
    assert_eq!(recovered["published_commit"], "6");
    assert_eq!(recovered["receipt"]["commit"], "6");
    assert_eq!(recovered["replayed_receipt"], true);
    let report = submit_receipt(clock_zero().await);
    assert_eq!(report["partition_watermark"], time("30"));
    assert_eq!(report["clock"]["watermark"], Value::Null);
    assert_eq!(report["latest_control_receipt"]["commit"], "6");
    let second_request = prepare("1", "--watermark", "5").await;
    let second_bytes = second_request.stdout.clone();
    let second = submit_receipt(second_request);
    assert_eq!(second, control(1, "1", "1", watermark("5")));
    fs::write(&request_path, second_bytes).unwrap();
    assert_eq!(submit_receipt(run_control().await)["commit_id"], "7");
    let report = submit_receipt(clock_zero().await);
    assert_eq!(report["clock"]["watermark"], time("5"));
    let query =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    assert_eq!(
        exchange(address, &query).await.1["rows"][0]["values"][1]["value"],
        "2"
    );
    fs::write(
        &request_path,
        control(1, "2", "1", watermark("4")).to_string(),
    )
    .unwrap();
    let backward = run_control().await;
    assert!(!backward.status.success());
    assert!(String::from_utf8_lossy(&backward.stderr).contains("WATERMARK_REGRESSION"));
    let premature = prepare("1", "--watermark", "4").await;
    assert!(!premature.status.success() && premature.stdout.is_empty());
    assert!(String::from_utf8_lossy(&premature.stderr).contains("WATERMARK_REGRESSION"));
    let missing_offset = prepare("1", "--watermark", "1970-01-01T00:00:00").await;
    assert!(!missing_offset.status.success() && missing_offset.stdout.is_empty());
    assert!(String::from_utf8_lossy(&missing_offset.stderr).contains("explicit offset"));

    let end = prepare("1", "--end-partition", "yes").await;
    let end_bytes = end.stdout.clone();
    assert_eq!(
        submit_receipt(end),
        control(1, "2", "1", json!({"op":"end_partition"}))
    );
    fs::write(&request_path, end_bytes).unwrap();
    assert_eq!(submit_receipt(run_control().await)["commit_id"], "8");
    assert_eq!(
        submit_receipt(clock_zero().await)["clock"]["watermark"],
        time("30")
    );
    assert_eq!(exchange(address, &query).await.1["rows"], json!([]));
    let ended = prepare("1", "--watermark", "31").await;
    assert!(!ended.status.success() && ended.stdout.is_empty());
    assert!(String::from_utf8_lossy(&ended.stderr).contains("SOURCE_PARTITION_ENDED"));
    for (request, code) in [
        (second, "SOURCE_CONTROL_EXPIRED"),
        (
            control(1, "3", "1", watermark("31")),
            "SOURCE_PARTITION_ENDED",
        ),
    ] {
        fs::write(&request_path, request.to_string()).unwrap();
        let refused = run_control().await;
        assert!(!refused.status.success());
        assert!(String::from_utf8_lossy(&refused.stderr).contains(code));
    }
    fs::write(
        &request_path,
        control(0, "2", "1", json!({"op":"end_partition"})).to_string(),
    )
    .unwrap();
    assert_eq!(submit_receipt(run_control().await)["commit_id"], "9");
    let report = submit_receipt(clock_zero().await);
    assert_eq!(report["partition_ended"], true);
    assert_eq!(
        report["clock"],
        json!({"watermark":time("30"),"complete":true})
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    fs::DirBuilder::new()
        .mode(0o700)
        .create(roots.0.join("gateway"))
        .unwrap();
    let gateway = Server::bind_gateway(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
        &roots.0.join("gateway"),
    )
    .await
    .unwrap();
    let (_, _, stop, task) = start_submit_server(gateway, &roots.0).await;
    let gateway_status = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "status",
                "--runtime-dir",
                "runtime",
                "--require-ready",
                "yes",
            ],
        )
        .await,
    );
    assert_eq!(gateway_status["ready"], true);
    assert_eq!(gateway_status["delivery_gateway"]["health"], "ready");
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
    let guarded = Server::bind_gateway(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("restored/engine"),
        &roots.0.join("runtime"),
        &roots.0.join("restored/gateway"),
    )
    .await
    .unwrap();
    let (_, _, stop, task) = start_submit_server(guarded, &roots.0).await;
    let guarded_status =
        submit_receipt(run_cli(&roots.0, &["status", "--runtime-dir", "runtime"]).await);
    assert_eq!(guarded_status["lifecycle"], "reconciliation_required");
    assert_eq!(guarded_status["ready"], false);
    assert_eq!(
        guarded_status["delivery_gateway"]["health"],
        "reconciliation_required"
    );
    let readiness = run_cli(
        &roots.0,
        &[
            "status",
            "--runtime-dir",
            "runtime",
            "--require-ready",
            "yes",
        ],
    )
    .await;
    assert!(!readiness.status.success() && readiness.stdout.is_empty());
    assert!(String::from_utf8_lossy(&readiness.stderr).contains("WORKSPACE_NOT_READY"));
    let checkpoint = run_cli(&roots.0, &["checkpoint", "--runtime-dir", "runtime"]).await;
    assert!(!checkpoint.status.success() && checkpoint.stdout.is_empty());
    assert!(String::from_utf8_lossy(&checkpoint.stderr).contains("CHECKPOINT_UNAVAILABLE"));
    let guarded_prepare = prepare("0", "--watermark", "31").await;
    assert!(!guarded_prepare.status.success() && guarded_prepare.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&guarded_prepare.stderr).contains("SOURCE_CONTROL_UNAVAILABLE")
    );
    fs::write(
        roots.0.join("guarded-batch.json"),
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"1","events":[{
                "revision":"1","change":{"op":"delete","key":{"type":"int64","value":"4"}},
            }],
        })
        .to_string(),
    )
    .unwrap();
    let guarded_batch = run_cli(
        &roots.0,
        &[
            "check-source-batch",
            "--runtime-dir",
            "runtime",
            "--request",
            "guarded-batch.json",
        ],
    )
    .await;
    assert!(!guarded_batch.status.success() && guarded_batch.stdout.is_empty());
    let guarded_error = String::from_utf8_lossy(&guarded_batch.stderr);
    assert!(
        guarded_error.contains("RESTORE_RECONCILIATION_REQUIRED"),
        "{guarded_error}"
    );
    let before = submit_receipt(clock_zero().await);
    assert_eq!(before["clock"]["complete"], true);
    let inspect_schema = || async {
        run_cli(
            &roots.0,
            &["table-schema", "--runtime-dir", "runtime", "--table", table],
        )
        .await
    };
    let schema = submit_receipt(inspect_schema().await);
    assert_eq!(schema["schema_version"], "1");
    assert_eq!(schema["published_commit"], before["published_commit"]);
    fs::write(roots.0.join("migration.json"), json!({
        "operation_id":"e8c9742a-f0cc-4064-a70f-1ca7b69bb557","table_id":table,"expected_schema_version":"1",
        "column":{"column_id":"e8c9742a-f0cc-4064-a70f-1ca7b69bb558","name":"verified","type":"bool","nullable":true},
    }).to_string()).unwrap();
    let migrate = || {
        run_cli(
            &roots.0,
            &[
                "add-column",
                "--runtime-dir",
                "runtime",
                "--request",
                "migration.json",
            ],
        )
    };
    let refused = migrate().await;
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("SCHEMA_MIGRATION_UNAVAILABLE"));
    fs::write(
        roots.0.join("catalog.json"),
        r#"{"format_version":"1","tables":[],"views":[]}"#,
    )
    .unwrap();
    let checked = submit_receipt(run_catalog_command(&roots.0, "check-catalog").await);
    assert_eq!(checked["write_ready"], false);
    assert_eq!(checked["published_commit"], before["published_commit"]);
    let refused = run_catalog_apply(&roots.0).await;
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("CATALOG_UNAVAILABLE"));
    let refused = run_control().await;
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("SOURCE_CONTROL_UNAVAILABLE"));
    assert_eq!(
        submit_receipt(clock_zero().await)["published_commit"],
        before["published_commit"]
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let report = submit_receipt(
        run_cli(
            &roots.0,
            &["inspect-workspace-recovery", "--workspace-dir", "restored"],
        )
        .await,
    );
    fs::write(
        roots.0.join("decisions.json"),
        json!({
            "operation_id":"e8c9742a-f0cc-4064-a70f-1ca7b69bb556",
            "report_sha256":report["report_sha256"],"decisions":[],
        })
        .to_string(),
    )
    .unwrap();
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
    submit_receipt(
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
    let released = Server::bind_gateway(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("restored/engine"),
        &roots.0.join("runtime"),
        &roots.0.join("restored/gateway"),
    )
    .await
    .unwrap();
    let (_, _, stop, task) = start_submit_server(released, &roots.0).await;
    let replay = submit_receipt(run_control().await);
    assert_eq!(replay["replayed_receipt"], true);
    assert_eq!(replay["receipt"]["commit"], "9");
    let appended = submit_receipt(migrate().await);
    assert_eq!(appended["receipt"]["schema_version"], "2");
    assert_eq!(appended["replayed_receipt"], false);
    assert_eq!(
        submit_receipt(inspect_schema().await)["schema_version"],
        "2"
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn source_control_cli_status_accepts_a_large_committed_data_receipt() {
    use serde_json::json;

    let options = StoreOptions {
        limits: rowvane_core::limits::Limits {
            max_batch_ops: 13_000,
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
    let table = "e8c9742a-f0cc-4064-a70f-1ca7b69bb551";
    let key = "e8c9742a-f0cc-4064-a70f-1ca7b69bb552";
    let source = "e8c9742a-f0cc-4064-a70f-1ca7b69bb553";
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"keys","primary_key_column_id":key,
                "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false}]},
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
    let event = json!({"revision":"1","change":{"op":"delete","key":{"type":"int64","value":"1"}}});
    catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"1","events":vec![event;12_300],
        }),
    )
    .await;
    let request = format!(
        "GET /api/v1/sources/{source}/partitions/0 HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"
    );
    let (code, reply) = exchange_text(address, &request).await;
    assert_eq!(code, 200);
    assert!(reply.len() > 128 * 1024);
    let status = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "source-status",
                "--runtime-dir",
                "runtime",
                "--source",
                source,
                "--partition",
                "0",
            ],
        )
        .await,
    );
    assert_eq!(status["high_water"], "1");
    assert_eq!(status["control_sequence"], "0");
    assert!(status.get("latest_receipt").is_none());
    let clocks =
        format!("GET /api/v1/sources/{source}/clocks HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (code, reply) = exchange_text(address, &clocks).await;
    assert_eq!(code, 200);
    assert!(reply.len() < 8 * 1024);
    let clocks: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(clocks["source_id"], source);
    assert_eq!(clocks["published_commit"], "3");
    assert!(clocks.get("latest_receipt").is_none());
    assert!(clocks.get("latest_request_sha256").is_none());
    assert_eq!(
        clocks["partitions"],
        json!([{"partition":0,"ended":false,"watermark":null}])
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_compare_uses_stable_ids_and_refuses_invalid_manifests() {
    use serde_json::json;

    let roots = Roots::new();
    let id = |number| format!("bb802a0e-c82e-4a4c-bf9e-{number:012x}");
    let key = id(10);
    let col = |number, name, data_type, nullable| json!({"column_id":id(number),"name":name,"type":data_type,"nullable":nullable});
    let before = json!({
        "format_version":"1",
        "tables":[{"table_id":id(1),"definition":{"name":"orders","primary_key_column_id":key,
            "columns":[col(10,"id","int64",false),col(11,"quality","bool",true),
                col(12,"code","text",false),col(13,"legacy","text",true)]}}],
        "views":[{"view_id":id(4),"name":"archive","sql":"SELECT code FROM orders WHERE code = 'fixture-private-key'"}],
    });
    let save = |name: &str, value: &Value| {
        fs::write(roots.0.join(name), value.to_string()).unwrap();
    };
    let compare = || compare_catalogs(&roots.0, "before.json", "after.json");
    save("before.json", &before);
    let empty = json!({"added":[],"removed":[],"changed":[]});
    let mut after = before;
    after["format_version"] = json!("2");
    after["sources"] = json!([]);
    save("after.json", &after);
    assert_eq!(
        submit_receipt(compare().await),
        json!({"tables":empty,"sources":empty,"views":empty})
    );

    let mut baseline = after.clone();
    baseline["sources"] = json!([{"source_id":id(3),"definition":{
        "table_id":id(1),"mode":"arrival_order","partitions":1,
    }}]);
    save("before.json", &baseline);
    after["sources"] = json!([{"source_id":id(3),"definition":{
        "table_id":id(2),"mode":"versioned","partitions":2,"retention":"window_only",
    }},{"source_id":id(8),"definition":{
        "table_id":id(9),"mode":"versioned","partitions":1,
    }}]);
    after["tables"][0]["definition"] = json!({"name":"orders_next","primary_key_column_id":id(12),
        "columns":[col(12,"code","text",false),col(10,"id","int64",false),
            col(11,"quality_count","int64",false),col(14,"current","text",true)]});
    let new_table = |number, name| {
        json!({"table_id":id(number),"definition":{
            "name":name,"primary_key_column_id":key,"columns":[col(10,"id","int64",false)],
        }})
    };
    after["tables"]
        .as_array_mut()
        .unwrap()
        .extend([new_table(9, "staging"), new_table(2, "events")]);
    after["views"] = json!([]);
    save("after.json", &after);

    let compared = compare().await;
    assert!(!String::from_utf8_lossy(&compared.stdout).contains("fixture-private-key"));
    assert_eq!(
        submit_receipt(compared),
        json!({
            "tables":{"added":[id(2),id(9)],"removed":[],"changed":[{
                "id":id(1),"fields":["name","primary_key_column_id","column_order","columns"],
                "columns":{"added":[id(14)],"removed":[id(13)],"changed":[{
                    "id":id(11),"fields":["name","type","nullable"],
                }]},
            }]},
            "sources":{"added":[id(8)],"removed":[],"changed":[{
                "id":id(3),"fields":["table_id","partitions","mode","retention"],
            }]},
            "views":{"added":[],"removed":[id(4)],"changed":[]},
        })
    );
    let reverse = submit_receipt(compare_catalogs(&roots.0, "after.json", "before.json").await);
    assert_eq!(reverse["tables"]["removed"], json!([id(2), id(9)]));
    assert_eq!(reverse["sources"]["removed"], json!([id(8)]));
    assert_eq!(reverse["views"]["added"], json!([id(4)]));
    after["tables"].as_array_mut().unwrap().reverse();
    after["sources"].as_array_mut().unwrap().reverse();
    save("reordered.json", &after);
    assert_eq!(
        submit_receipt(compare_catalogs(&roots.0, "after.json", "reordered.json").await),
        json!({"tables":empty,"sources":empty,"views":empty}),
    );

    let duplicate = after["tables"][0].clone();
    after["tables"].as_array_mut().unwrap().push(duplicate);
    save("duplicate.json", &after);
    fs::write(
        roots.0.join("malformed.json"),
        br#"{"format_version":"1","tables":[],"tables":[],"views":[]}"#,
    )
    .unwrap();
    fs::write(roots.0.join("oversize.json"), vec![b' '; 1_048_577]).unwrap();
    for invalid in ["duplicate.json", "malformed.json", "oversize.json"] {
        let refused = compare_catalogs(&roots.0, "before.json", invalid).await;
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("CATALOG_MANIFEST"));
    }
}

#[tokio::test]
async fn catalog_export_produces_an_owner_only_manifest() {
    use serde_json::json;
    use std::os::unix::fs::PermissionsExt;

    let roots = Roots::new();
    let (_, _, stop, task) = start_client_server(&roots).await;
    let report = submit_receipt(run_catalog_export(&roots.0, "catalog.json", false).await);
    assert_eq!(report["published_commit"], "0");
    let path = roots.0.join("catalog.json");
    let original = fs::read(&path).unwrap();
    let saved: Value = serde_json::from_slice(&original).unwrap();
    assert_eq!(
        saved,
        json!({"format_version":"2","tables":[],"sources":[],"views":[]})
    );
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let occupied = run_catalog_export(&roots.0, "catalog.json", false).await;
    assert!(!occupied.status.success());
    assert_eq!(fs::read(&path).unwrap(), original);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_export_requires_plaintext_consent_for_encrypted_sql() {
    use serde_json::json;
    use std::{os::unix::fs::PermissionsExt, sync::Arc};

    let options = StoreOptions {
        workspace_key: Some(Arc::new(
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
    let key = "59a9b02d-b929-412b-98fc-94e6f07dab12";
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":"59a9b02d-b929-412b-98fc-94e6f07dab11",
            "definition":{"name":"secrets","primary_key_column_id":key,
                "columns":[{"column_id":key,"name":"id","type":"text","nullable":false}]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":"59a9b02d-b929-412b-98fc-94e6f07dab13","name":"selected_secret",
            "sql":"SELECT id FROM secrets WHERE id = 'fixture-sensitive-literal'",
        }),
    )
    .await;
    let path = roots.0.join("catalog.json");
    let denied = run_catalog_export(&roots.0, "catalog.json", false).await;
    assert!(!denied.status.success());
    assert!(String::from_utf8_lossy(&denied.stderr).contains("PLAINTEXT_EXPORT_CONFIRMATION"));
    assert!(!path.exists());
    assert!(fs::read_dir(&roots.0).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".rowvane-export-")
    }));
    let report = submit_receipt(run_catalog_export(&roots.0, "catalog.json", true).await);
    assert_eq!(report["views"], 1);
    assert!(
        fs::read_to_string(&path)
            .unwrap()
            .contains("fixture-sensitive-literal")
    );
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_export_round_trips_current_definitions_and_resets_progress() {
    use serde_json::json;

    let roots = Roots::new();
    let id = |number| format!("89ce84fb-ef35-4788-9d0d-{number:012x}");
    let (plain, window) = (id(1), id(2));
    let (plain_view, window_view, source) = (id(3), id(4), id(5));
    let table = |table_id: &str, key: String, time: String, name: &str| {
        json!({
            "table_id":table_id,
            "definition":{
                "name":name,"primary_key_column_id":key,
                "columns":[
                    {"column_id":key,"name":"id","type":"int64","nullable":false},
                    {"column_id":time,"name":"seen_at","type":"timestamp_utc","nullable":false},
                ],
            },
        })
    };
    let window_sql = "SELECT TUMBLE_START(seen_at, 10, 0, 0, 20) AS bucket, COUNT(*) AS points FROM events GROUP BY TUMBLE_START(seen_at, 10, 0, 0, 20)";
    let replaced_sql = "SELECT id, units FROM \"Sales \"\"daily\"\"\"";
    fs::write(roots.0.join("catalog.json"), json!({
        "format_version":"2",
        "tables":[table(&plain,id(6),id(7),"Sales \"daily\""),table(&window,id(8),id(9),"events")],
        "sources":[{"source_id":source,"definition":{"table_id":window,
            "mode":"versioned","retention":"window_only","partitions":1}}],
        "views":[
            {"view_id":plain_view,"name":"sales","sql":"SELECT id FROM \"Sales \"\"daily\"\"\""},
            {"view_id":window_view,"name":"event_counts","sql":window_sql}
        ]
    }).to_string()).unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    assert_eq!(
        submit_receipt(run_catalog_apply(&roots.0).await)["applied"],
        5
    );
    submit_receipt(run_catalog_export(&roots.0, "before.json", false).await);
    catalog_fixture_post(
        address,
        &auth,
        "catalog/migrations",
        json!({
            "operation_id":id(10),"table_id":plain,"expected_schema_version":"1",
            "column":{"column_id":id(11),"name":"units","type":"int64","nullable":false},
            "default":{"type":"int64","value":"0"},
        }),
    )
    .await;
    let replaced = catalog_fixture_post(address, &auth, "catalog/view-replacements", json!({
        "operation_id":id(12),"view_id":plain_view,"expected_generation":"1","expected_commit":null,"sql":replaced_sql,
    })).await;
    assert_eq!(replaced["generation"], "2");
    let batch = json!({
        "source_id":source,"epoch":"1","partition":0,"offset":"1",
        "events":[{"revision":"1","change":{"op":"upsert","row":[
            {"type":"int64","value":"1"},{"type":"timestamp_utc","value":"1"}
        ]}}],
    });
    catalog_fixture_post(address, &auth, "source-batches", batch.clone()).await;
    let report = submit_receipt(run_catalog_export(&roots.0, "portable.json", false).await);
    assert_eq!(report["tables"], 2);
    assert_eq!(report["sources"], 1);
    assert_eq!(report["views"], 2);
    assert_eq!(report["published_commit"], "8");
    let difference = compare_catalogs(&roots.0, "before.json", "portable.json").await;
    assert!(!String::from_utf8_lossy(&difference.stdout).contains("SELECT"));
    assert_eq!(
        submit_receipt(difference),
        json!({
            "tables": {"added":[],"removed":[],"changed":[{
                "id":plain,"fields":["columns"],"columns":{"added":[id(11)],"removed":[],"changed":[]},
            }]},
            "sources":{"added":[],"removed":[],"changed":[]},
            "views":{"added":[],"removed":[],"changed":[{"id":plain_view,"fields":["sql"]}]},
        })
    );
    let exported = fs::read(roots.0.join("portable.json")).unwrap();
    let manifest: Value = serde_json::from_slice(&exported).unwrap();
    assert_eq!(manifest["format_version"], "2");
    assert_eq!(manifest.as_object().unwrap().len(), 4);
    assert_eq!(
        manifest["tables"][0]["definition"]["columns"][2]["column_id"],
        id(11)
    );
    assert_eq!(
        manifest["views"][0],
        json!({"name":"sales","view_id":plain_view,"sql":replaced_sql})
    );
    assert_eq!(
        manifest["sources"][0],
        json!({"source_id":source,"definition":{
            "table_id":window,"mode":"versioned","retention":"window_only","partitions":1,
        }})
    );

    let other = Roots::with_instance(Id::new(&id(13)).unwrap(), StoreOptions::default());
    fs::write(other.0.join("catalog.json"), exported).unwrap();
    let (fresh, fresh_auth, fresh_stop, fresh_task) = start_client_server(&other).await;
    let deployment = submit_receipt(run_catalog_apply(&other.0).await);
    assert_ne!(deployment["instance_id"], report["instance_id"]);
    assert_eq!(deployment["applied"], 5);
    let get =
        |route: &str| format!("GET /api/v1/{route} HTTP/1.1\r\nHost: {fresh}\r\n{fresh_auth}\r\n");
    let (_, fresh_plain) = exchange(fresh, &get(&format!("views/{plain_view}/snapshot"))).await;
    assert_eq!(fresh_plain["generation"], "1");
    assert_eq!(fresh_plain["columns"][1]["name"], "units");
    assert_eq!(fresh_plain["rows"], json!([]));
    let snapshot = get(&format!("views/{window_view}/snapshot"));
    let (_, fresh_window) = exchange(fresh, &snapshot).await;
    assert_eq!(fresh_window["rows"], json!([]));
    let position = get(&format!("sources/{source}/partitions/0"));
    let (_, fresh_source) = exchange(fresh, &position).await;
    assert_eq!(fresh_source["high_water"], "0");
    assert_eq!(fresh_source["control_sequence"], "0");
    assert_eq!(fresh_source["partition_watermark"], Value::Null);

    catalog_fixture_post(fresh, &fresh_auth, "source-batches", batch).await;
    let (_, loaded) = exchange(fresh, &snapshot).await;
    assert_eq!(loaded["rows"][0]["values"][1]["value"], "1");
    catalog_fixture_post(
        fresh,
        &fresh_auth,
        "source-controls",
        json!({
            "source_id":source,"epoch":"1","partition":0,"sequence":"1","expected_offset":"1",
            "action":{"op":"advance_watermark","watermark":{"type":"timestamp_utc","value":"30"}},
        }),
    )
    .await;
    assert_eq!(exchange(fresh, &snapshot).await.1["rows"], json!([]));
    fresh_stop.send(()).unwrap();
    fresh_task.await.unwrap().unwrap();

    let rolling_source = id(14);
    catalog_fixture_post(address, &auth, "sources", json!({
        "source_id":rolling_source,"definition":{"table_id":plain,"mode":"arrival_order","partitions":1},
    })).await;
    catalog_fixture_post(address, &auth, "source-clocks", json!({
        "source_id":rolling_source,"epoch":"1","sequence":"1","time":{"type":"timestamp_utc","value":"100"},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":id(15),"name":"rolling_sales",
            "sql":"SELECT id FROM \"Sales \"\"daily\"\"\" WHERE ROLLING_LAST(seen_at, 10, 0)",
        }),
    )
    .await;
    let rejected = run_catalog_export(&roots.0, "rolling.json", false).await;
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("CATALOG_NOT_PORTABLE"));
    assert!(!roots.0.join("rolling.json").exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_export_refuses_definitions_above_the_manifest_limit() {
    use serde_json::json;

    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let prefix = "a".repeat(16_000);
    let column_id = |index| format!("59a9b02d-b929-412b-98fc-{index:012x}");
    let columns = (0..40)
        .map(|index| {
            json!({
                "column_id":column_id(index), "name":format!("{prefix}{index}"),
                "type":"int64", "nullable":false,
            })
        })
        .collect::<Vec<_>>();
    for table in 1..=2 {
        catalog_fixture_post(
            address,
            &auth,
            "catalog/tables",
            json!({
                "table_id":format!("89ce84fb-ef35-4788-9d0d-{table:012x}"),
            "definition":{"name":format!("wide_{table}"),"primary_key_column_id":column_id(0),"columns":columns},
            }),
        )
        .await;
    }
    let export = run_catalog_export(&roots.0, "oversize.json", false).await;
    assert!(!export.status.success());
    assert!(String::from_utf8_lossy(&export.stderr).contains("CATALOG_MANIFEST"));
    assert!(!roots.0.join("oversize.json").exists());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_source_manifest_recovers_registration_and_deploys_a_window() {
    use serde_json::json;

    let roots = Roots::new();
    let table = "59a9b02d-b929-412b-98fc-94e6f07dab11";
    let column = "59a9b02d-b929-412b-98fc-94e6f07dab12";
    let timestamp = "59a9b02d-b929-412b-98fc-94e6f07dab13";
    let source = "59a9b02d-b929-412b-98fc-94e6f07dab14";
    let view = "59a9b02d-b929-412b-98fc-94e6f07dab15";
    let absent = "59a9b02d-b929-412b-98fc-94e6f07dab16";
    let manifest = json!({
        "format_version": "2",
        "tables": [{
            "table_id": table,
            "definition": {
                "name": "samples", "primary_key_column_id": column,
                "columns": [
                    {"column_id":column,"name":"id","type":"int64","nullable":false},
                    {"column_id":timestamp,"name":"seen_at","type":"timestamp_utc","nullable":false},
                ],
            },
        }],
        "sources": [{
            "source_id":source,
            "definition":{"table_id":table,"partitions":1,"mode":"versioned","retention":"window_only"},
        }],
        "views": [{
            "view_id":view,"name":"window_counts",
            "sql":"SELECT TUMBLE_START(seen_at, 10, 0, 0, 20) AS bucket, COUNT(*) AS points FROM samples GROUP BY TUMBLE_START(seen_at, 10, 0, 0, 20)",
        }],
    });
    let path = roots.0.join("catalog.json");
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let duplicate = manifest["sources"][0].clone();
    for (key, input) in [
        ("format_version", json!("1")),
        ("sources", json!([duplicate, duplicate])),
        (
            "sources",
            json!([{"source_id":source,
            "definition":{"table_id":table,"partitions":33,"mode":"versioned"}}]),
        ),
        (
            "sources",
            json!([{"source_id":source,
            "definition":{"table_id":absent,"partitions":1,"mode":"versioned"}}]),
        ),
    ] {
        let mut invalid = manifest.clone();
        invalid[key] = input;
        fs::write(&path, invalid.to_string()).unwrap();
        let output = run_catalog_apply(&roots.0).await;
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("CATALOG_MANIFEST"));
    }
    let before = format!("GET /api/v1/status HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    assert_eq!(exchange(address, &before).await.1["published_commit"], "0");

    fs::write(&path, manifest.to_string()).unwrap();
    let session_path = roots.0.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/sources ",
        true,
    ));
    let lost = run_catalog_apply(&roots.0).await;
    let stderr = String::from_utf8_lossy(&lost.stderr);
    assert!(
        !lost.status.success() && stderr.contains("CATALOG_OUTCOME_UNKNOWN"),
        "{stderr}"
    );
    let receipt = relay.await.unwrap().unwrap();
    assert_eq!(receipt["source_id"], source);
    assert_eq!(receipt["commit_id"], "2");
    assert_eq!(exchange(address, &before).await.1["published_commit"], "2");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    let initial = submit_receipt(run_catalog_apply(&roots.0).await);
    assert_eq!(initial["applied"], 1);
    assert_eq!(initial["unchanged"], 2);
    assert_eq!(initial["published_commit"], "3");

    let post = |route, value: Value| {
        let body = value.to_string();
        format!(
            "POST /api/v1/{route} HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    let snapshot =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let batch = post(
        "source-batches",
        json!({
            "source_id":source,"epoch":"1","partition":0,"offset":"1",
            "events":[{"revision":"1","change":{"op":"upsert","row":[
                {"type":"int64","value":"1"},{"type":"timestamp_utc","value":"1"}
            ]}}],
        }),
    );
    let (code, batch) = exchange(address, &batch).await;
    assert_eq!(code, 200, "{batch}");
    let (code, window) = exchange(address, &snapshot).await;
    assert_eq!(code, 200, "{window}");
    assert_eq!(window["published_commit"], "4");
    assert_eq!(
        window["rows"][0]["values"][0],
        json!({"type":"timestamp_utc","value":"0"})
    );
    assert_eq!(window["rows"][0]["values"][1]["value"], "1");
    assert_eq!(window["rows"][0]["multiplicity"], "1");

    let watermark = post(
        "source-controls",
        json!({
            "source_id":source,"epoch":"1","partition":0,"sequence":"1","expected_offset":"1",
            "action":{"op":"advance_watermark","watermark":{"type":"timestamp_utc","value":"30"}},
        }),
    );
    let (code, watermark) = exchange(address, &watermark).await;
    assert_eq!(code, 200, "{watermark}");
    let (_, window) = exchange(address, &snapshot).await;
    assert_eq!(window["published_commit"], "5");
    assert_eq!(window["rows"], json!([]));
    let repeated = submit_receipt(run_catalog_apply(&roots.0).await);
    assert_eq!(repeated["applied"], 0);
    assert_eq!(repeated["unchanged"], 3);
    assert_eq!(repeated["published_commit"], "5");

    let mut changed = manifest.clone();
    changed["sources"][0]["definition"]["partitions"] = json!(2);
    changed["views"].as_array_mut().unwrap().push(json!({
        "view_id":absent,"name":"unexpected_view","sql":"SELECT id FROM samples",
    }));
    fs::write(&path, changed.to_string()).unwrap();
    let output = run_catalog_apply(&roots.0).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("CATALOG_CONFLICT"));
    assert_eq!(
        exchange(address, &snapshot).await.1["published_commit"],
        "5"
    );

    let original_session = fs::read(&session_path).unwrap();
    for (pairs, advances) in [(3, 2..3), (4, 3..7)] {
        let mut requested = manifest.clone();
        if pairs == 4 {
            let mut added = manifest["views"][0].clone();
            added["view_id"] = json!(absent);
            added["name"] = json!("second_window");
            requested["views"].as_array_mut().unwrap().push(added);
        }
        fs::write(&path, requested.to_string()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut relayed: Value = serde_json::from_slice(&original_session).unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&session_path, relayed.to_string()).unwrap();
        let changes = advances.map(|sequence| {
            post("source-controls", json!({
                "source_id":source,"epoch":"1","partition":0,"sequence":sequence.to_string(),"expected_offset":"1",
                "action":{"op":"advance_watermark","watermark":{"type":"timestamp_utc","value":(29 + sequence).to_string()}},
            }))
        }).collect();
        let relay = tokio::spawn(relay_manifest_reads(
            listener,
            address,
            pairs,
            true,
            (pairs == 3).then_some(2),
            changes,
        ));
        let output = run_catalog_apply(&roots.0).await;
        relay.await.unwrap();
        if pairs == 3 {
            let verified = submit_receipt(output);
            assert_eq!(verified["applied"], 0);
            assert_eq!(verified["unchanged"], 3);
            assert_eq!(verified["published_commit"], "6");
        } else {
            assert!(!output.status.success());
            assert!(String::from_utf8_lossy(&output.stderr).contains("CATALOG_CUT_CHANGED"));
        }
    }
    fs::write(session_path, original_session).unwrap();
    assert_eq!(
        exchange(address, &snapshot).await.1["published_commit"],
        "10"
    );
    let missing =
        format!("GET /api/v1/views/{absent}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    assert_eq!(exchange(address, &missing).await.0, 404);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn catalog_manifest_creates_a_joined_report_and_reruns_without_new_commits() {
    use serde_json::json;

    let roots = Roots::new();
    prepare_batch(&roots);
    let left = "5d190a21-5997-4a63-bec1-17d30ff96f01";
    let left_key = "5d190a21-5997-4a63-bec1-17d30ff96f02";
    let right = "5d190a21-5997-4a63-bec1-17d30ff96f03";
    let right_key = "5d190a21-5997-4a63-bec1-17d30ff96f04";
    let view = "5d190a21-5997-4a63-bec1-17d30ff96f05";
    let definition = |table, key, name| {
        json!({
            "table_id":table,"definition":{"name":name,"primary_key_column_id":key,
            "columns":[{"column_id":key,"name":"id","type":"int64","nullable":false}]}
        })
    };
    let mut orders = definition(left, left_key, "orders");
    orders["definition"]["columns"].as_array_mut().unwrap().push(json!({
        "column_id":"5d190a21-5997-4a63-bec1-17d30ff96f06","name":"amount","type":"int64","nullable":false
    }));
    fs::write(
        roots.0.join("catalog.json"),
        json!({
            "format_version":"1",
            "tables":[orders, definition(right,right_key,"customers")],
            "views":[{"view_id":view,"name":"order_customers",
                "sql":"SELECT orders.amount FROM orders JOIN customers ON orders.id = customers.id"}],
        })
        .to_string(),
    )
    .unwrap();
    let (address, _, stop, task) = start_client_server(&roots).await;
    let apply = || run_catalog_apply(&roots.0);
    let session_path = roots.0.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/catalog/tables ",
        true,
    ));
    let lost = apply().await;
    assert!(!lost.status.success());
    assert!(String::from_utf8_lossy(&lost.stderr).contains("CATALOG_OUTCOME_UNKNOWN"));
    let first_receipt = relay.await.unwrap().unwrap();
    assert_eq!(first_receipt["table_id"], left);
    assert_eq!(first_receipt["commit_id"], "1");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    let initial = apply().await;
    assert!(
        initial.status.success(),
        "{}",
        String::from_utf8_lossy(&initial.stderr)
    );
    let initial: Value = serde_json::from_slice(&initial.stdout).unwrap();
    assert_eq!(initial["applied"], 2);
    assert_eq!(initial["unchanged"], 1);
    assert_eq!(initial["published_commit"], "3");
    let repeated = apply().await;
    assert!(
        repeated.status.success(),
        "{}",
        String::from_utf8_lossy(&repeated.stderr)
    );
    let repeated: Value = serde_json::from_slice(&repeated.stdout).unwrap();
    assert_eq!(repeated["applied"], 0);
    assert_eq!(repeated["unchanged"], 3);
    assert_eq!(repeated["published_commit"], "3");
    let query =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (status, snapshot) = exchange(address, &query).await;
    assert_eq!(status, 200, "{snapshot}");
    assert_eq!(snapshot["rows"], json!([]));

    let cell = |value| json!({"type":"int64","value":value});
    for (amount, insert_customer) in [("30", true), ("45", false)] {
        let mut mutations =
            vec![json!({"op":"upsert","table_id":left,"row":[cell("10"),cell(amount)]})];
        if insert_customer {
            for (id, amount) in [("11", "30"), ("12", "70")] {
                mutations
                    .push(json!({"op":"insert","table_id":left,"row":[cell(id),cell(amount)]}));
            }
            for id in ["10", "11", "12"] {
                mutations.push(json!({"op":"insert","table_id":right,"row":[cell(id)]}));
            }
        } else {
            mutations.push(json!({"op":"delete","table_id":left,"key":cell("12")}));
        }
        fs::write(
            roots.0.join("batch.json"),
            json!({"mutations":mutations}).to_string(),
        )
        .unwrap();
        submit_receipt(run_submit(&roots.0, true).await);
        if insert_customer {
            let before = run_live_export(&roots.0, view, "before.ndjson", false).await;
            assert!(
                before.status.success(),
                "{}",
                String::from_utf8_lossy(&before.stderr)
            );
        }
    }
    let export = run_live_export(&roots.0, view, "joined.ndjson", false).await;
    assert!(
        export.status.success(),
        "{}",
        String::from_utf8_lossy(&export.stderr)
    );
    let manifest: Value = serde_json::from_slice(&export.stdout).unwrap();
    assert_eq!(manifest["published_commit"], "6");
    let rows = fs::read_to_string(roots.0.join("runtime/exports/joined.ndjson")).unwrap();
    let row: Value = serde_json::from_str(rows.lines().nth(2).unwrap()).unwrap();
    assert_eq!(row["values"], json!([cell("45")]));
    let conversion_root = roots.0.clone();
    let digest = manifest["sha256"].as_str().unwrap().to_owned();
    let verification = tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
            .current_dir(conversion_root)
            .args([
                "verify-results",
                "--input",
                "runtime/exports/joined.ndjson",
                "--sha256",
                &digest,
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        verification.status.success(),
        "{}",
        String::from_utf8_lossy(&verification.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&verification.stdout).unwrap(),
        manifest
    );
    let conversion_root = roots.0.clone();
    let csv = tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
            .current_dir(conversion_root)
            .args([
                "convert-results",
                "--input",
                "runtime/exports/joined.ndjson",
                "--output",
                "joined.csv",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        csv.status.success(),
        "{}",
        String::from_utf8_lossy(&csv.stderr)
    );
    assert_eq!(
        fs::read_to_string(roots.0.join("joined.csv")).unwrap(),
        "amount,rowvane_multiplicity\r\n30,1\r\n45,1\r\n"
    );

    let compare_root = roots.0.clone();
    let comparison = tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
            .current_dir(compare_root)
            .args([
                "compare-results",
                "--before",
                "runtime/exports/before.ndjson",
                "--after",
                "runtime/exports/joined.ndjson",
                "--output",
                "changes.ndjson",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        comparison.status.success(),
        "{}",
        String::from_utf8_lossy(&comparison.stderr)
    );
    let counters: Value = serde_json::from_slice(&comparison.stdout).unwrap();
    assert_eq!(counters["added_rows"], "1");
    assert_eq!(counters["removed_rows"], "1");
    assert_eq!(counters["changed_multiplicities"], "1");
    let rows = fs::read_to_string(roots.0.join("changes.ndjson")).unwrap();
    let changes: Vec<Value> = rows
        .lines()
        .skip(1)
        .map(|row| serde_json::from_str(row).unwrap())
        .collect();
    assert_eq!(
        changes,
        json!([
            {"kind":"change","values":[cell("30")],"before":"2","after":"1"},
            {"kind":"change","values":[cell("45")],"before":"0","after":"1"},
            {"kind":"change","values":[cell("70")],"before":"1","after":"0"},
        ])
        .as_array()
        .unwrap()
        .to_vec()
    );
    let csv_arguments = [
        "compare-results",
        "--before",
        "runtime/exports/before.ndjson",
        "--after",
        "runtime/exports/joined.ndjson",
        "--format",
        "csv",
        "--output",
        "changes.csv",
    ];
    let csv = submit_receipt(run_cli(&roots.0, &csv_arguments).await);
    for field in [
        "before_commit",
        "after_commit",
        "added_rows",
        "removed_rows",
        "changed_multiplicities",
    ] {
        assert_eq!(csv[field], counters[field]);
    }
    assert_eq!(
        csv["before_multiplicity_column"],
        "rowvane_before_multiplicity"
    );
    assert_eq!(
        csv["after_multiplicity_column"],
        "rowvane_after_multiplicity"
    );
    let output = roots.0.join("changes.csv");
    let expected = "amount,rowvane_before_multiplicity,rowvane_after_multiplicity\r\n30,2,1\r\n45,0,1\r\n70,1,0\r\n";
    assert_eq!(fs::read_to_string(&output).unwrap(), expected);
    let occupied = run_cli(&roots.0, &csv_arguments).await;
    assert!(!occupied.status.success() && occupied.stdout.is_empty());
    assert!(String::from_utf8_lossy(&occupied.stderr).contains("EXPORT_DESTINATION"));
    assert_eq!(fs::read_to_string(&output).unwrap(), expected);

    let replacement = json!({
        "view_id":view,"operation_id":"5d190a21-5997-4a63-bec1-17d30ff96f07",
        "expected_generation":"1","expected_commit":"6","sql":"SELECT COUNT(*) AS n FROM orders",
    })
    .to_string();
    let request = format!(
        "POST /api/v1/catalog/view-replacements HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{replacement}",
        replacement.len(),
    );
    let (status, body) = exchange(address, &request).await;
    assert_eq!(status, 200, "{body}");
    let conflict = apply().await;
    assert!(!conflict.status.success());
    assert!(String::from_utf8_lossy(&conflict.stderr).contains("CATALOG_CONFLICT"));
    let (status, snapshot) = exchange(address, &query).await;
    assert_eq!(status, 200, "{snapshot}");
    assert_eq!(snapshot["generation"], "2");
    assert_eq!(snapshot["published_commit"], "7");

    let migration = json!({
        "table_id":right,"operation_id":"5d190a21-5997-4a63-bec1-17d30ff96f08","expected_schema_version":"1",
        "column":{"column_id":"5d190a21-5997-4a63-bec1-17d30ff96f09","name":"active","type":"bool","nullable":true},
    }).to_string();
    let request = format!(
        "POST /api/v1/catalog/migrations HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{migration}",
        migration.len(),
    );
    let (status, body) = exchange(address, &request).await;
    assert_eq!(status, 200, "{body}");
    let conflict = apply().await;
    assert!(!conflict.status.success());
    let message = String::from_utf8_lossy(&conflict.stderr);
    assert!(message.contains("CATALOG_CONFLICT") && message.contains(right));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_table_migration_recovers_an_exact_receipt_and_keeps_the_old_pin() {
    use serde_json::json;

    let roots = Roots::new();
    let id = |number| format!("f611a2fd-6f05-4179-9491-{number:012x}");
    let (table, key, source, old_view, new_view, migration, column) =
        (id(1), id(2), id(3), id(4), id(5), id(6), id(7));
    let cell = |value| json!({"type":"int64","value":value});
    let seed_column = json!({"column_id":key,"name":"id","type":"int64","nullable":false});
    let added_column = json!({"column_id":column,"name":"units","type":"int64","nullable":false});
    let definition = json!({"name":"items","primary_key_column_id":key,"columns":[seed_column]});
    fs::write(roots.0.join("catalog.json"), json!({
        "format_version":"2","tables":[{"table_id":table,"definition":definition}],
        "sources":[{"source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1}}],
        "views":[{"view_id":old_view,"name":"item_ids","sql":"SELECT id FROM items"}],
    }).to_string()).unwrap();
    let request = json!({"operation_id":migration,"table_id":table,"expected_schema_version":"1",
        "column":added_column,"default":cell("42")});
    let request_text = request.to_string();
    let request_path = roots.0.join("migration.json");
    fs::write(&request_path, &request_text).unwrap();
    let inspect = || async {
        run_cli(
            &roots.0,
            &[
                "table-schema",
                "--runtime-dir",
                "runtime",
                "--table",
                &table,
            ],
        )
        .await
    };
    let migrate = || {
        run_cli(
            &roots.0,
            &[
                "add-column",
                "--runtime-dir",
                "runtime",
                "--request",
                "migration.json",
            ],
        )
    };
    let batch = json!({"source_id":source,"epoch":"1","partition":0,"offset":"1","events":[
        {"revision":"1","change":{"op":"upsert","row":[cell("11")]}},
        {"revision":"1","change":{"op":"upsert","row":[cell("12")]}},
    ]});
    let (address, auth, stop, task) = start_client_server(&roots).await;
    submit_receipt(run_catalog_apply(&roots.0).await);
    let seeded = catalog_fixture_post(address, &auth, "source-batches", batch.clone()).await;
    let before = submit_receipt(inspect().await);
    assert_eq!(
        before,
        json!({
            "instance_id":seeded["instance_id"],"run_id":seeded["run_id"],"published_commit":"4",
            "table_id":table,"schema_version":"1","definition":definition,
        })
    );
    let old_pin = catalog_fixture_post(
        address,
        &auth,
        &format!("views/{old_view}/snapshot-handles"),
        json!({"page_size":"1"}),
    )
    .await;
    let session_path = roots.0.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(session_path, relayed.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/catalog/migrations ",
        true,
    ));
    let lost = migrate().await;
    assert!(!lost.status.success());
    assert!(String::from_utf8_lossy(&lost.stderr).contains("SCHEMA_MIGRATION_OUTCOME_UNKNOWN"));
    let original = relay.await.unwrap().unwrap();
    assert_eq!(original["receipt"]["commit"], "5");
    assert_eq!(original["replayed_receipt"], false);
    assert_eq!(fs::read_to_string(&request_path).unwrap(), request_text);
    let (code, pinned) = exchange(
        address,
        &format!(
            "GET /api/v1/snapshot-handles/{}/pages/{} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n",
            old_pin["handle"].as_str().unwrap(),
            old_pin["next_cursor"].as_str().unwrap(),
        ),
    )
    .await;
    assert_eq!(code, 200, "{pinned}");
    assert_eq!(pinned["published_commit"], "4");
    assert_eq!(pinned["rows"][0]["values"], json!([cell("12")]));
    let built = catalog_fixture_post(address, &auth, "catalog/view-builds", json!({
        "operation_id":id(8),"view_id":new_view,"name":"item_units","sql":"SELECT id, units FROM items",
        "expected_commit":"5",
    })).await;
    assert_eq!(built["published_commit"], "6");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    let session_path = roots.0.join("runtime/session.json");
    let live_session = fs::read(&session_path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&live_session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let delayed = tokio::spawn(async move {
        for expected in ["GET /api/v1/status ", "POST /api/v1/catalog/migrations "] {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, first, forwarded) = relay_request(stream, address).await;
            assert!(first.starts_with(expected), "{first}");
            let (code, reply) = exchange_text(address, &forwarded).await;
            if expected.starts_with("POST") {
                tokio::time::sleep(std::time::Duration::from_millis(10_250)).await;
                fs::write(&session_path, &live_session).unwrap();
            }
            relay_reply(stream, code, &reply).await;
        }
    });
    let recovered = submit_receipt(migrate().await);
    delayed.await.unwrap();
    assert_eq!(recovered["receipt"], original["receipt"]);
    assert_eq!(recovered["replayed_receipt"], true);
    assert_eq!(recovered["published_commit"], "6");
    let after = submit_receipt(inspect().await);
    assert_eq!(after["table_id"], table);
    assert_eq!(after["schema_version"], "2");
    assert_eq!(after["definition"]["primary_key_column_id"], key);
    assert_eq!(
        after["definition"]["columns"],
        json!([seed_column, added_column])
    );
    assert_eq!(after["published_commit"], "6");
    let report =
        format!("GET /api/v1/views/{new_view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    assert_eq!(
        exchange(address, &report).await.1["rows"][0]["values"],
        json!([cell("11"), cell("42")])
    );

    for (mut rejected, code) in [
        (request.clone(), "MIGRATION_CONFLICT"),
        (request, "SCHEMA_VERSION_STALE"),
    ] {
        rejected["default"] = cell("43");
        if code == "SCHEMA_VERSION_STALE" {
            rejected["operation_id"] = json!(id(9));
        }
        fs::write(&request_path, rejected.to_string()).unwrap();
        let refused = migrate().await;
        assert!(!refused.status.success());
        assert!(String::from_utf8_lossy(&refused.stderr).contains(code));
    }
    assert_eq!(submit_receipt(inspect().await)["published_commit"], "6");
    let replayed = catalog_fixture_post(address, &auth, "source-batches", batch).await;
    assert_eq!(replayed["receipt"], seeded["receipt"]);
    assert_eq!(replayed["replayed_receipt"], true);
    let mut next = json!({"source_id":source,"epoch":"1","partition":0,"offset":"2","events":[
        {"revision":"2","change":{"op":"upsert","row":[cell("11"),cell("24")]}},
    ]});
    let body = next.to_string();
    let (code, refused) = exchange(address, &format!(
        "POST /api/v1/source-batches HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    )).await;
    assert_ne!(code, 200);
    assert_eq!(refused["error"]["code"], "SCHEMA_VERSION_STALE");
    next["schema_version"] = json!("2");
    assert_eq!(
        catalog_fixture_post(address, &auth, "source-batches", next).await["commit_id"],
        "7"
    );
    assert_eq!(
        exchange(address, &report).await.1["rows"][0]["values"],
        json!([cell("11"), cell("24")])
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn validate_query_previews_loaded_tables_at_a_checked_cut() {
    use serde_json::json;

    let roots = Roots::new();
    let id = |number| format!("53f5e366-867c-423c-beed-{number:012x}");
    let (table, key, time, flag, source, view) = (id(1), id(2), id(3), id(4), id(5), id(6));
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"Signal \"Log\"","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"id","type":"int64","nullable":false},
            {"column_id":time,"name":"Observed at","type":"timestamp_utc","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/migrations",
        json!({
            "operation_id":id(7),"table_id":table,"expected_schema_version":"1",
            "column":{"column_id":flag,"name":"Active?","type":"bool","nullable":true},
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
    let loaded = catalog_fixture_post(address, &auth, "source-batches", json!({
        "source_id":source,"epoch":"1","partition":0,"offset":"1","schema_version":"2",
        "events":[{"revision":"1","change":{"op":"upsert","row":[
            {"type":"int64","value":"1"},{"type":"timestamp_utc","value":"1000000"},{"type":"bool","value":true},
        ]}}],
    })).await;
    let root = &roots.0;
    let path = root.join("report.sql");
    let validate = || async {
        run_cli(
            root,
            &[
                "validate-query",
                "--runtime-dir",
                "runtime",
                "--input",
                "report.sql",
            ],
        )
        .await
    };
    fs::write(&path, r#"SELECT "Active?" FROM "Signal ""Log""""#).unwrap();
    let projection = submit_receipt(validate().await);
    assert_eq!(projection["published_commit"], loaded["published_commit"]);
    assert_eq!(
        projection["output_schema"],
        json!([
            {"name":"Active?","data_type":"bool","nullable":true},
        ])
    );
    assert_eq!(
        projection["build_preview"]["inputs"],
        json!([{"table_id":table,"rows":"1"}])
    );
    assert_eq!(
        projection["build_preview"]["candidate_rows_upper_bound"],
        "1"
    );

    let sql = concat!(
        r#"SELECT TUMBLE_START("Observed at", 60000000, 0, 0, 120000000) AS bucket, "#,
        r#"COUNT(*) AS points FROM "Signal ""Log""" "#,
        r#"GROUP BY TUMBLE_START("Observed at", 60000000, 0, 0, 120000000)"#,
    );
    fs::write(&path, sql).unwrap();
    let window = submit_receipt(validate().await);
    assert_eq!(window["instance_id"], loaded["instance_id"]);
    assert_eq!(window["run_id"], loaded["run_id"]);
    assert_eq!(window["published_commit"], loaded["published_commit"]);
    assert_eq!(
        window["output_schema"],
        json!([
            {"name":"bucket","data_type":"timestamp_utc","nullable":false},
            {"name":"points","data_type":"int128","nullable":false},
        ])
    );
    assert_eq!(window["build_preview"], projection["build_preview"]);

    let refused = |output: std::process::Output, code: &str| {
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && output.stdout.is_empty(),
            "{error}"
        );
        assert!(error.contains(code), "{error}");
    };
    let mut padded = sql.as_bytes().to_vec();
    padded.resize(32 * 1024, b' ');
    fs::write(&path, &padded).unwrap();
    assert_eq!(submit_receipt(validate().await), window);
    padded.push(b' ');
    fs::write(&path, padded).unwrap();
    refused(validate().await, "QUERY_INPUT");
    fs::write(&path, [0xff]).unwrap();
    refused(validate().await, "QUERY_INPUT");
    fs::write(&path, r#"SELECT absent FROM "Signal ""Log""""#).unwrap();
    refused(validate().await, "UNKNOWN_COLUMN");
    fs::write(&path, sql).unwrap();

    let session_path = root.join("runtime/session.json");
    let original = fs::read(&session_path).unwrap();
    let mut session: Value = serde_json::from_slice(&original).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    session["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, session.to_string()).unwrap();
    let auth_header = auth.to_ascii_lowercase();
    let relay = tokio::spawn(async move {
        for changed in [
            None,
            Some("run_id"),
            Some("instance_id"),
            Some("published_commit"),
            Some("inputs"),
            Some("candidate_rows_upper_bound"),
            Some("join"),
        ] {
            for request in [
                "GET /api/v1/status HTTP/1.1\r\n",
                "POST /api/v1/queries/validate HTTP/1.1\r\n",
            ] {
                let (socket, _) = listener.accept().await.unwrap();
                let (socket, line, forwarded) = relay_request(socket, address).await;
                assert_eq!(line, request);
                let (headers, body) = forwarded.split_once("\r\n\r\n").unwrap();
                assert!(headers.to_ascii_lowercase().contains(auth_header.trim()));
                assert!(
                    !headers
                        .to_ascii_lowercase()
                        .contains("x-rowvane-write-epoch")
                );
                let (code, mut reply) = exchange(address, &forwarded).await;
                assert_eq!(code, 200);
                if line.starts_with("POST") {
                    assert_eq!(
                        serde_json::from_str::<Value>(body).unwrap(),
                        json!({"sql":sql})
                    );
                    match changed {
                        Some("published_commit") => reply["published_commit"] = json!("0"),
                        Some("inputs") => {
                            reply["build_preview"]["inputs"][0]["table_id"] = json!(id(9))
                        }
                        Some("candidate_rows_upper_bound") => {
                            reply["build_preview"]["candidate_rows_upper_bound"] = json!("0")
                        }
                        Some("join") => {
                            reply["plan"]["join"] = json!({"kind":"left","left":0,"right":3})
                        }
                        Some(field) => reply[field] = json!(id(9)),
                        None => {}
                    }
                }
                relay_reply(socket, code, &reply.to_string()).await;
            }
        }
    });
    assert_eq!(submit_receipt(validate().await), window);
    refused(validate().await, "CLIENT_PROTOCOL");
    for _ in 0..5 {
        refused(validate().await, "QUERY_VALIDATION_MISMATCH");
    }
    relay.await.unwrap();
    fs::write(&session_path, original).unwrap();
    let inventory =
        submit_receipt(run_cli(root, &["list-views", "--runtime-dir", "runtime"]).await);
    assert_eq!(inventory["published_commit"], window["published_commit"]);
    assert_eq!(inventory["views"], json!([]));

    fs::write(
        root.join("build.json"),
        json!({
            "operation_id":id(8),"view_id":view,"name":"Daily report","sql":sql,
            "expected_commit":window["published_commit"],
        })
        .to_string(),
    )
    .unwrap();
    let build = submit_receipt(
        run_cli(
            root,
            &[
                "build-view",
                "--runtime-dir",
                "runtime",
                "--request",
                "build.json",
            ],
        )
        .await,
    );
    assert_eq!(build["commit_id"], "5");

    let wide_table = id(100);
    let mut wide_columns =
        vec![json!({"column_id":id(101),"name":"id","type":"int64","nullable":false})];
    wide_columns.extend((102..126).map(|number| {
        json!({
            "column_id":id(number),"name":format!("column_{number}_{}", "x".repeat(6500)),
            "type":"text","nullable":true,
        })
    }));
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":wide_table,"definition":{"name":"wide","primary_key_column_id":id(101),"columns":wide_columns},
    })).await;
    let query =
        r#"SELECT COUNT(*) AS points FROM "Signal ""Log""" s LEFT JOIN wide w ON s.id = w.id"#;
    let raw = catalog_fixture_post(address, &auth, "queries/validate", json!({"sql":query})).await;
    assert!(raw.to_string().len() > 128 * 1024);
    fs::write(&path, query).unwrap();
    let wide = submit_receipt(validate().await);
    assert_eq!(
        wide["build_preview"]["inputs"],
        json!([
            {"table_id":table,"rows":"1"},{"table_id":wide_table,"rows":"0"},
        ])
    );
    assert_eq!(wide["build_preview"]["candidate_rows_upper_bound"], "1");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_view_lifecycle_replays_a_replacement_and_keeps_its_old_generation() {
    use serde_json::json;
    use std::os::unix::fs::PermissionsExt;

    let roots = Roots::new();
    let id = |number| format!("0e5c4ec9-b70e-43b4-aa4f-{number:012x}");
    let (table, key, amount, producer) = (id(1), id(2), id(3), id(5));
    let cell = |value| json!({"type":"int64","value":value});
    fs::write(
        roots.0.join("catalog.json"),
        json!({
            "format_version":"1","tables":[{"table_id":table,"definition":{
                "name":"items","primary_key_column_id":key,"columns":[
                    {"column_id":key,"name":"id","type":"int64","nullable":false},
                    {"column_id":amount,"name":"amount","type":"int64","nullable":false},
                ],
            }}],"views":[],
        })
        .to_string(),
    )
    .unwrap();
    let replace_file = roots.0.join("replace.json");
    let view_name = "--Daily total é";
    let root = &roots.0;
    let prepare = |selector| async move {
        run_cli(
            root,
            &[
                "prepare-view",
                "--runtime-dir",
                "runtime",
                "--input",
                "view.sql",
                selector,
                view_name,
            ],
        )
        .await
    };
    let build = || {
        run_cli(
            &roots.0,
            &[
                "build-view",
                "--runtime-dir",
                "runtime",
                "--request",
                "build.json",
            ],
        )
    };
    let replace = || {
        run_cli(
            &roots.0,
            &[
                "replace-view",
                "--runtime-dir",
                "runtime",
                "--request",
                "replace.json",
            ],
        )
    };
    let (address, auth, stop, task) = start_client_server(&roots).await;
    submit_receipt(run_catalog_apply(&roots.0).await);
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({"producer_id":producer,"definition":{"label":"loaded view fixture"}}),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "transactions",
        json!({
            "producer_id":producer,"sequence":"1","expected_commit":"2","mutations":[
                {"table_id":table,"op":"insert","row":[cell("1"),cell("5")]},
                {"table_id":table,"op":"insert","row":[cell("2"),cell("7")]},
            ],
        }),
    )
    .await;
    let build_sql = "SELECT id, amount FROM items\r\n";
    fs::write(roots.0.join("view.sql"), build_sql).unwrap();
    let build_file = roots.0.join("build.json");
    let prepare_build = [
        "prepare-view",
        "--runtime-dir",
        "runtime",
        "--input",
        "view.sql",
        "--new-name",
        view_name,
        "--output",
        "build.json",
    ];
    let saved = submit_receipt(run_cli(&roots.0, &prepare_build).await);
    let prepared_bytes = fs::read(&build_file).unwrap();
    let prepared: Value = serde_json::from_slice(&prepared_bytes).unwrap();
    let view = prepared["view_id"].as_str().unwrap();
    assert_eq!(prepared["name"], view_name);
    assert_eq!(prepared["sql"], build_sql);
    assert_eq!(prepared["expected_commit"], "3");
    assert!(prepared.get("expected_generation").is_none());
    assert_eq!(saved["operation_id"], prepared["operation_id"]);
    assert_eq!(saved["view_id"], prepared["view_id"]);
    assert_eq!(saved["expected_commit"], "3");
    assert!(saved.get("sql").is_none());
    assert_eq!(
        fs::metadata(&build_file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let occupied = run_cli(&roots.0, &prepare_build).await;
    assert!(!occupied.status.success());
    assert!(occupied.stdout.is_empty());
    assert!(String::from_utf8_lossy(&occupied.stderr).contains("VIEW_FILE_DESTINATION"));
    assert_eq!(fs::read(&build_file).unwrap(), prepared_bytes);
    let first_generation = submit_receipt(build().await);
    assert_eq!(first_generation["view_id"], view);
    assert_eq!(first_generation["operation_id"], prepared["operation_id"]);
    assert_eq!(first_generation["generation"], "1");
    assert_eq!(first_generation["commit_id"], "4");
    assert_eq!(first_generation["replayed_receipt"], false);
    let pin = catalog_fixture_post(
        address,
        &auth,
        &format!("views/{view}/snapshot-handles"),
        json!({"page_size":"1"}),
    )
    .await;
    assert_eq!(pin["rows"][0]["values"], json!([cell("1"), cell("5")]));
    let replace_sql = "SELECT SUM(amount) AS total FROM items\r\n";
    fs::write(roots.0.join("view.sql"), replace_sql).unwrap();
    let replacement = submit_receipt(prepare("--view-name").await);
    assert_eq!(replacement["view_id"], view);
    assert_ne!(replacement["operation_id"], prepared["operation_id"]);
    assert_eq!(replacement["expected_generation"], "1");
    assert_eq!(replacement["expected_commit"], "4");
    assert_eq!(replacement["sql"], replace_sql);
    assert!(replacement.get("name").is_none());
    let replacement_text = replacement.to_string();
    fs::write(&replace_file, &replacement_text).unwrap();
    let session_path = roots.0.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(session_path, relayed.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/catalog/view-replacements ",
        true,
    ));
    let lost = replace().await;
    assert!(!lost.status.success());
    assert!(String::from_utf8_lossy(&lost.stderr).contains("VIEW_CHANGE_OUTCOME_UNKNOWN"));
    let committed = relay.await.unwrap().unwrap();
    assert_eq!(committed["commit_id"], "5");
    assert_eq!(committed["generation"], "2");
    assert_eq!(committed["replayed_receipt"], false);
    assert_eq!(fs::read_to_string(&replace_file).unwrap(), replacement_text);
    let (code, old) = exchange(
        address,
        &format!(
            "GET /api/v1/snapshot-handles/{}/pages/{} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n",
            pin["handle"].as_str().unwrap(),
            pin["next_cursor"].as_str().unwrap(),
        ),
    )
    .await;
    assert_eq!(code, 200, "{old}");
    assert_eq!(old["published_commit"], "4");
    assert_eq!(old["generation"], "1");
    assert_eq!(old["rows"][0]["values"], json!([cell("2"), cell("7")]));
    catalog_fixture_post(
        address,
        &auth,
        "transactions",
        json!({
            "producer_id":producer,"sequence":"2","expected_commit":"5","mutations":[
                {"table_id":table,"op":"upsert","row":[cell("1"),cell("8")]},
            ],
        }),
    )
    .await;
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    let recovered = submit_receipt(replace().await);
    let rebuilt = submit_receipt(build().await);
    for (replayed, original) in [(&recovered, &committed), (&rebuilt, &first_generation)] {
        assert_eq!(replayed["replayed_receipt"], true);
        assert_eq!(replayed["published_commit"], "6");
        for field in ["commit_id", "view_id", "operation_id", "generation"] {
            assert_eq!(replayed[field], original[field]);
        }
    }
    for (mut request, code) in [
        (replacement.clone(), "IDEMPOTENCY_CONFLICT"),
        (replacement, "VIEW_GENERATION_STALE"),
    ] {
        request["sql"] = json!("SELECT COUNT(*) AS total FROM items");
        if code == "VIEW_GENERATION_STALE" {
            request["operation_id"] = json!(id(8));
            request["expected_commit"] = json!("6");
        }
        fs::write(&replace_file, request.to_string()).unwrap();
        let refused = replace().await;
        assert!(!refused.status.success());
        assert!(String::from_utf8_lossy(&refused.stderr).contains(code));
    }
    let report =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (_, new) = exchange(address, &report).await;
    assert_eq!(new["generation"], "2");
    assert_eq!(new["published_commit"], "6");
    assert_eq!(
        new["rows"][0]["values"],
        json!([{"type":"int128","value":"15"}])
    );

    let export = [
        "export-view-sql",
        "--runtime-dir",
        "runtime",
        "--view-name",
        view_name,
        "--output",
        "saved.sql",
    ];
    let exported = submit_receipt(run_cli(&roots.0, &export).await);
    assert_eq!(exported["view_id"], view);
    assert_eq!(exported["name"], view_name);
    assert_eq!(exported["generation"], "2");
    assert_eq!(exported["published_commit"], "6");
    assert!(exported.get("sql").is_none());
    let saved_sql = roots.0.join("saved.sql");
    assert_eq!(fs::read(&saved_sql).unwrap(), replace_sql.as_bytes());
    assert_eq!(
        fs::metadata(&saved_sql).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let no_overwrite = run_cli(&roots.0, &export).await;
    assert!(!no_overwrite.status.success());
    assert!(no_overwrite.stdout.is_empty());
    assert_eq!(fs::read(&saved_sql).unwrap(), replace_sql.as_bytes());

    let updated_sql = replace_sql.replace("AS total", "AS \"total é\"");
    fs::write(&saved_sql, &updated_sql).unwrap();
    let next = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-view",
                "--runtime-dir",
                "runtime",
                "--input",
                "saved.sql",
                "--view",
                view,
                "--output",
                "next.json",
            ],
        )
        .await,
    );
    assert_eq!(next["expected_generation"], "2");
    assert_eq!(next["expected_commit"], "6");
    let next_write = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "replace-view",
                "--runtime-dir",
                "runtime",
                "--request",
                "next.json",
            ],
        )
        .await,
    );
    assert_eq!(next_write["generation"], "3");
    let (_, newest) = exchange(address, &report).await;
    assert_eq!(newest["columns"][0]["name"], "total é");
    assert_eq!(
        newest["rows"][0]["values"],
        json!([{"type":"int128","value":"15"}])
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepare_import_reads_effective_schema_and_produces_a_replayable_manifest() {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let roots = Roots::new();
    let id = |number| format!("b68b3257-9843-4285-bf75-{number:012x}");
    let (table, key, label, units, source) = (id(1), id(2), id(3), id(4), id(5));
    let columns = json!([
        {"column_id":key,"name":"id","type":"int64","nullable":false},
        {"column_id":label,"name":"label","type":"text","nullable":false},
    ]);
    let appended = json!({"column_id":units,"name":"units","type":"int64","nullable":true});
    fs::write(
        roots.0.join("catalog.json"),
        json!({
            "format_version":"1","tables":[{"table_id":table,"definition":{
                "name":"items","primary_key_column_id":key,"columns":columns,
            }}],"views":[],
        })
        .to_string(),
    )
    .unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    submit_receipt(run_catalog_apply(&roots.0).await);
    let migrated = catalog_fixture_post(
        address,
        &auth,
        "catalog/migrations",
        json!({
            "operation_id":id(6),"table_id":table,"expected_schema_version":"1","column":appended,
        }),
    )
    .await;
    assert_eq!(migrated["commit_id"], "2");

    let input = roots.0.join("input.csv");
    let data = "op,revision,id,label,units\nupsert,1,1,seed,4\nupsert,2,1,corrected,null\n";
    fs::write(&input, data).unwrap();
    let (root, table_id, source_id) = (&roots.0, table.as_str(), source.as_str());
    let prepare = |encoding, mode, path| async move {
        run_cli(
            root,
            &[
                "prepare-import",
                "--runtime-dir",
                "runtime",
                "--table",
                table_id,
                "--source",
                source_id,
                "--format",
                encoding,
                "--mode",
                mode,
                "--input",
                path,
            ],
        )
        .await
    };
    let first = prepare("csv", "versioned", "input.csv").await;
    let prepared = first.stdout.clone();
    let manifest = submit_receipt(first);
    assert_eq!(manifest["format_version"], "1");
    assert_eq!(manifest["schema_version"], "2");
    assert_eq!(manifest["table_id"], table);
    assert_eq!(manifest["source_id"], source);
    assert_eq!(
        manifest["file_sha256"],
        format!("{:x}", Sha256::digest(data))
    );
    assert_eq!(
        manifest["columns"],
        json!([columns[0], columns[1], appended])
    );
    fs::write(roots.0.join("prepared.json"), &prepared).unwrap();
    let check = || {
        run_cli(
            root,
            &[
                "check-import",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "prepared.json",
                "--input",
                "input.csv",
            ],
        )
    };
    let check_session = roots.0.join("runtime/session.json");
    let saved_session = fs::read(&check_session).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&saved_session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&check_session, relayed.to_string()).unwrap();
    let reads = tokio::spawn(relay_authenticated_reads(
        listener,
        address,
        auth.clone(),
        vec![
            ("GET", "/api/v1/status".into()),
            ("GET", "/api/v1/catalog".into()),
            ("GET", "/api/v1/sources".into()),
            ("POST", "/api/v1/sources/check-registration".into()),
        ],
    ));
    let checked = submit_receipt(check().await);
    reads.await.unwrap();
    assert_eq!(
        fs::read_to_string(&check_session).unwrap(),
        relayed.to_string()
    );
    fs::write(&check_session, saved_session).unwrap();
    assert_eq!(checked["state"], "not_registered");
    assert_eq!(checked["published_commit"], "2");
    assert_eq!(checked["planned_offset"], "2");
    assert_eq!(checked["remaining_transactions"], 2);
    assert_eq!(checked["remaining_records"], 2);
    assert!(!roots.0.join("runtime/imports").exists());
    let inventory = format!("GET /api/v1/sources HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (_, untouched) = exchange(address, &inventory).await;
    assert_eq!(untouched["published_commit"], "2");
    assert_eq!(untouched["sources"], json!([]));
    fs::write(
        roots.0.join("arrival.ndjson"),
        "{\"revision\":null,\"change\":{\"op\":\"delete\",\"key\":{\"type\":\"int64\",\"value\":\"1\"}}}\n",
    )
    .unwrap();
    let arrival = submit_receipt(prepare("ndjson", "arrival_order", "arrival.ndjson").await);
    assert_eq!(arrival["format"], "ndjson");
    assert_eq!(arrival["mode"], "arrival_order");
    let header = "op,revision,id,label,units\n";
    for (mode, row, reason) in [
        (
            "versioned",
            "upsert,1,1,seed,private-cell",
            r#"column "units" expects int64"#,
        ),
        (
            "versioned",
            "upsert,private-cell,1,seed,4",
            "revision must be a canonical unsigned integer",
        ),
        (
            "arrival_order",
            "upsert,private-cell,1,seed,4",
            "revision must be empty in arrival-order mode",
        ),
        (
            "versioned",
            "private-cell,1,1,seed,4",
            "operation must be upsert or delete",
        ),
        (
            "versioned",
            "delete,1,1,private-cell,",
            r#"delete requires empty non-key column "label""#,
        ),
        (
            "versioned",
            "delete,1,null,,",
            r#"column "id" does not allow NULL"#,
        ),
        (
            "versioned",
            "upsert,1,1,private-cell",
            "CSV row has too few fields",
        ),
        (
            "versioned",
            "upsert,1,1,private-cell,4,extra",
            "CSV row has too many fields",
        ),
    ] {
        fs::write(roots.0.join("bad.csv"), format!("{header}{row}\n")).unwrap();
        let refused = prepare("csv", mode, "bad.csv").await;
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(!refused.status.success() && refused.stdout.is_empty());
        assert!(
            stderr.contains(&format!("IMPORT_RECORD: line 2, byte {}", header.len())),
            "{stderr}"
        );
        assert!(
            stderr.contains(reason) && !stderr.contains("private-cell"),
            "{stderr}"
        );
    }
    fs::write(
        roots.0.join("bad.ndjson"),
        b"{\"invalid\":\"private-cell\"}\n",
    )
    .unwrap();
    let refused = prepare("ndjson", "versioned", "bad.ndjson").await;
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(
        stderr.contains("invalid operation, revision or typed row")
            && !stderr.contains("private-cell")
    );
    let after_refusals = exchange(address, &inventory).await.1;
    for field in ["instance_id", "run_id", "published_commit", "sources"] {
        assert_eq!(after_refusals[field], untouched[field]);
    }
    assert!(!roots.0.join("runtime/imports").exists());
    let session_path = roots.0.join("runtime/session.json");
    let live_session = fs::read(&session_path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&live_session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let limited = tokio::spawn(async move {
        for expected in [
            "GET /api/v1/status ",
            "GET /api/v1/catalog ",
            "GET /api/v1/sources ",
            "POST /api/v1/sources/check-registration ",
            "GET /api/v1/status ",
            "GET /api/v1/catalog ",
            "GET /api/v1/sources ",
            "POST /api/v1/sources/check-registration ",
        ] {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, first, forwarded) = relay_request(stream, address).await;
            assert!(first.starts_with(expected), "{first}");
            let (code, mut reply) = exchange(address, &forwarded).await;
            if expected.contains("/status") {
                reply["limits"]["request_bytes"] = json!(64);
            }
            relay_reply(stream, code, &reply.to_string()).await;
        }
        fs::write(session_path, live_session).unwrap();
    });
    let oversized = prepare("csv", "versioned", "input.csv").await;
    let oversized_check = check().await;
    limited.await.unwrap();
    for refused in [oversized, oversized_check] {
        assert!(!refused.status.success() && refused.stdout.is_empty());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("IMPORT_LIMIT"));
    }
    fs::write(roots.0.join("prepared.json"), prepared).unwrap();
    let ingest = || {
        run_cli(
            &roots.0,
            &[
                "ingest-live-file",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "prepared.json",
                "--input",
                "input.csv",
            ],
        )
    };
    fs::write(&input, data.replace("seed", "changed")).unwrap();
    let changed_check = check().await;
    assert!(!changed_check.status.success() && changed_check.stdout.is_empty());
    assert!(String::from_utf8_lossy(&changed_check.stderr).contains("IMPORT_NEEDS_RECONCILIATION"));
    let changed = ingest().await;
    assert!(!changed.status.success());
    assert!(String::from_utf8_lossy(&changed.stderr).contains("IMPORT_NEEDS_RECONCILIATION"));
    let (_, after) = exchange(address, &inventory).await;
    for field in ["instance_id", "run_id", "published_commit", "sources"] {
        assert_eq!(after[field], untouched[field]);
    }
    assert!(!roots.0.join("runtime/imports").exists());
    fs::write(&input, data).unwrap();

    let view = id(7);
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"loaded","sql":"SELECT id, label, units FROM items",
        }),
    )
    .await;
    let loaded = submit_receipt(ingest().await);
    assert_eq!(loaded["high_water"], "2");
    let completed = submit_receipt(check().await);
    assert_eq!(completed["state"], "complete");
    assert_eq!(completed["planned_offset"], "2");
    assert_eq!(completed["remaining_transactions"], 0);
    assert_eq!(completed["published_commit"], loaded["published_commit"]);
    let repeated = submit_receipt(ingest().await);
    assert_eq!(repeated["high_water"], "2");
    assert_eq!(repeated["published_commit"], loaded["published_commit"]);
    let mut conflict = manifest;
    conflict["source_id"] = json!(id(12));
    fs::write(roots.0.join("prepared.json"), conflict.to_string()).unwrap();
    let rejected = check().await;
    assert!(!rejected.status.success() && rejected.stdout.is_empty());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("CATALOG_CONFLICT"));
    assert!(
        !roots
            .0
            .join(format!("runtime/imports/{}-0", id(12)))
            .exists()
    );
    let report =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    assert_eq!(
        exchange(address, &report).await.1["rows"],
        json!([
            {"values":[{"type":"int64","value":"1"},{"type":"text","value":"corrected"},
                {"type":"int64","value":null}],"multiplicity":"1"},
        ])
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_table_discovery_prepares_import_by_exact_migrated_name() {
    use serde_json::json;

    let roots = Roots::new();
    let id = |number| format!("601ab1fd-55bc-44e2-b86e-{number:012x}");
    let (table, key, label, active, source, other, other_key, view) =
        (id(1), id(2), id(3), id(4), id(5), id(6), id(7), id(8));
    let name = "--Stock Items";
    fs::write(roots.0.join("catalog.json"), json!({
        "format_version":"1","tables":[
            {"table_id":table,"definition":{"name":name,"primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":label,"name":"label","type":"text","nullable":false},
            ]}},
            {"table_id":other,"definition":{"name":"--stock items","primary_key_column_id":other_key,
                "columns":[{"column_id":other_key,"name":"id","type":"int64","nullable":false}]}},
        ],"views":[{"view_id":view,"name":"stock", "sql":"SELECT id, label FROM \"--Stock Items\""}],
    }).to_string()).unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    submit_receipt(run_catalog_apply(&roots.0).await);
    let changed = catalog_fixture_post(
        address,
        &auth,
        "catalog/migrations",
        json!({
            "operation_id":id(9),"table_id":table,"expected_schema_version":"1",
            "column":{"column_id":active,"name":"active","type":"bool","nullable":true},
        }),
    )
    .await;
    let inventory =
        submit_receipt(run_cli(&roots.0, &["list-tables", "--runtime-dir", "runtime"]).await);
    assert_eq!(inventory["published_commit"], changed["published_commit"]);
    assert_eq!(
        inventory["tables"],
        json!([
            {"table_id":table,"name":name,"schema_version":"2"},
            {"table_id":other,"name":"--stock items","schema_version":"1"},
        ])
    );

    let root = &roots.0;
    let schema = |flag, table| async move {
        run_cli(
            root,
            &["table-schema", "--runtime-dir", "runtime", flag, table],
        )
        .await
    };
    let by_name = submit_receipt(schema("--table-name", name).await);
    assert_eq!(by_name, submit_receipt(schema("--table", &table).await));
    assert_eq!(by_name["definition"]["columns"][2]["column_id"], active);
    assert_eq!(
        submit_receipt(schema("--table-name", "--stock items").await)["table_id"],
        other
    );
    let missing = schema("--table-name", "--STOCK ITEMS").await;
    assert!(!missing.status.success() && missing.stdout.is_empty());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("TABLE_NAME_NOT_FOUND"));
    let empty = schema("--table-name", "").await;
    assert!(!empty.status.success() && empty.stdout.is_empty());
    let mixed = run_cli(
        &roots.0,
        &[
            "table-schema",
            "--runtime-dir",
            "runtime",
            "--table",
            &table,
            "--table-name",
            name,
        ],
    )
    .await;
    assert!(!mixed.status.success() && mixed.stdout.is_empty());

    fs::write(
        roots.0.join("input.csv"),
        "id,label,active\n1,initial stock,true\n",
    )
    .unwrap();
    let source_id = source.as_str();
    let prepare = |flag, table| async move {
        run_cli(
            root,
            &[
                "prepare-import",
                "--runtime-dir",
                "runtime",
                flag,
                table,
                "--source",
                source_id,
                "--format",
                "csv_snapshot",
                "--mode",
                "versioned",
                "--input",
                "input.csv",
            ],
        )
        .await
    };
    let named = prepare("--table-name", name).await;
    let manifest_bytes = named.stdout.clone();
    let manifest = submit_receipt(named);
    assert_eq!(manifest, submit_receipt(prepare("--table", &table).await));
    assert_eq!(manifest["table_id"], table);
    assert_eq!(manifest["schema_version"], "2");
    let session_path = roots.0.join("runtime/session.json");
    let session = fs::read(&session_path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let relay = tokio::spawn(async move {
        for problem in [
            "duplicate name",
            "duplicate name",
            "duplicate override",
            "orphan override",
            "renamed override",
        ] {
            for path in ["/api/v1/status", "/api/v1/catalog"] {
                let (socket, _) = listener.accept().await.unwrap();
                let (socket, request, forwarded) = relay_request(socket, address).await;
                assert_eq!(request, format!("GET {path} HTTP/1.1\r\n"));
                let (code, mut reply) = exchange(address, &forwarded).await;
                if path == "/api/v1/catalog" {
                    match problem {
                        "duplicate name" => {
                            let entries = reply["operations"].as_array_mut().unwrap();
                            let neighbor = entries
                                .iter_mut()
                                .find(|entry| entry["catalog_id"] == other)
                                .unwrap();
                            neighbor["definition"]["name"] = json!(name);
                        }
                        "duplicate override" => {
                            let entries = reply["tables"].as_array_mut().unwrap();
                            let mut duplicate = entries[0].clone();
                            duplicate["schema_version"] = json!("3");
                            entries.push(duplicate);
                        }
                        "orphan override" => reply["tables"][0]["table_id"] = json!(id(10)),
                        "renamed override" => {
                            reply["tables"][0]["definition"]["name"] = json!("Rewritten name")
                        }
                        _ => unreachable!(),
                    }
                }
                relay_reply(socket, code, &reply.to_string()).await;
            }
        }
    });
    for result in [
        schema("--table-name", name).await,
        run_cli(&roots.0, &["list-tables", "--runtime-dir", "runtime"]).await,
        prepare("--table-name", name).await,
        run_cli(&roots.0, &["list-tables", "--runtime-dir", "runtime"]).await,
        schema("--table-name", name).await,
    ] {
        assert!(!result.status.success() && result.stdout.is_empty());
        assert!(String::from_utf8_lossy(&result.stderr).contains("CATALOG_PROTOCOL"));
    }
    relay.await.unwrap();
    fs::write(&session_path, session).unwrap();
    let status = submit_receipt(run_cli(&roots.0, &["status", "--runtime-dir", "runtime"]).await);
    assert_eq!(status["published_commit"], inventory["published_commit"]);
    assert!(!roots.0.join("runtime/imports").exists());

    fs::write(roots.0.join("prepared.json"), manifest_bytes).unwrap();
    let loaded = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "ingest-live-file",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "prepared.json",
                "--input",
                "input.csv",
            ],
        )
        .await,
    );
    assert_eq!(loaded["high_water"], "1");
    let (code, snapshot) = exchange(
        address,
        &format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n",),
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(snapshot["rows"][0]["values"][1]["value"], "initial stock");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn spreadsheet_csv_snapshot_resumes_after_a_multiline_batch() {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let roots = Roots::new();
    let id = |number| format!("ea42387c-a42c-43fe-b3a7-{number:012x}");
    let (table, key, note, source, view, price) = (id(1), id(2), id(3), id(4), id(5), id(6));
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"addresses","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"id","type":"int64","nullable":false},
            {"column_id":note,"name":"notes","type":"text","nullable":true},
            {"column_id":price,"name":"price","type":"decimal(9,2)","nullable":true},
        ]},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"Address notes","sql":"SELECT id, notes FROM addresses",
        }),
    )
    .await;
    let root = &roots.0;
    let csv = root.join("addresses.csv");
    let two = concat!(
        "\u{feff}\"id\",notes,price\r\n",
        "1,\"North, \"\"office\"\"\r\nFloor 5\nSuite A\",2.00\r\n",
        "2,\"\",null\r\n",
    );
    let data = two.to_owned() + "3,null,-1.00";
    fs::write(&csv, &data).unwrap();
    let source_id = source.as_str();
    let prepare = || async {
        run_cli(
            root,
            &[
                "prepare-import",
                "--runtime-dir",
                "runtime",
                "--table-name",
                "addresses",
                "--source",
                source_id,
                "--format",
                "csv_snapshot",
                "--mode",
                "versioned",
                "--input",
                "addresses.csv",
                "--batch-rows",
                "2",
            ],
        )
        .await
    };
    let ingest = || async {
        run_cli(
            root,
            &[
                "ingest-live-file",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "addresses.json",
                "--input",
                "addresses.csv",
            ],
        )
        .await
    };
    let prepared = prepare().await;
    let bytes = prepared.stdout.clone();
    let manifest = submit_receipt(prepared);
    assert_eq!(manifest["format_version"], "1");
    assert_eq!(
        manifest["file_sha256"],
        format!("{:x}", Sha256::digest(&data))
    );
    assert_eq!(manifest["transaction_rows"], json!([2, 1]));
    for (bad, error) in [
        (two.to_owned() + "3,\"unfinished\r\n", "line 6"),
        (two.to_owned() + "3,outside\rquote", "line 6"),
        (
            two.to_owned() + "3,null,private-cell",
            r#"column "price" expects decimal(9,2)"#,
        ),
        (
            two.to_owned() + "null,private-cell,2.00",
            r#"column "id" does not allow NULL"#,
        ),
        (
            two.to_owned() + "3,\"" + &"x".repeat(1024 * 1024) + "\"\r\n",
            "byte limit",
        ),
    ] {
        fs::write(&csv, bad).unwrap();
        let result = prepare().await;
        let stderr = String::from_utf8_lossy(&result.stderr);
        assert!(!result.status.success() && result.stdout.is_empty());
        assert!(stderr.contains(error), "{stderr}");
        assert!(
            stderr.contains(&format!("line 6, byte {}", two.len())),
            "{stderr}"
        );
        assert!(!stderr.contains("private-cell"), "{stderr}");
    }
    assert!(!root.join("runtime/imports").exists());
    let read_sources = format!("GET /api/v1/sources HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let initial = exchange(address, &read_sources).await.1;
    assert_eq!(initial["published_commit"], "2");
    assert_eq!(initial["sources"], json!([]));
    let progress = root.join(format!("runtime/imports/{source}-0/progress.json"));
    let malformed = two.to_owned() + "3,null,private-cell";
    fs::write(&csv, &malformed).unwrap();
    let mut manual = manifest;
    manual["file_sha256"] = json!(format!("{:x}", Sha256::digest(&malformed)));
    fs::write(root.join("addresses.json"), manual.to_string()).unwrap();
    let refused = ingest().await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains(&format!("line 6, byte {}", two.len())),
        "{stderr}"
    );
    assert!(
        stderr.contains(r#"column "price" expects decimal(9,2)"#)
            && !stderr.contains("private-cell")
    );
    assert!(!progress.exists());
    let after_refusal = exchange(address, &read_sources).await.1;
    assert_eq!(
        after_refusal["published_commit"],
        initial["published_commit"]
    );
    assert_eq!(after_refusal["sources"], initial["sources"]);
    fs::write(&csv, &data).unwrap();
    fs::write(root.join("addresses.json"), bytes).unwrap();

    let session_path = root.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut session: Value = serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
    session["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(session_path, session.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/source-batches ",
        true,
    ));
    let lost = ingest().await;
    assert!(!lost.status.success() && lost.stdout.is_empty());
    assert!(String::from_utf8_lossy(&lost.stderr).contains("OUTCOME_UNKNOWN"));
    let committed = relay.await.unwrap().unwrap();
    assert_eq!(committed["receipt"]["offset"], "1");
    assert_eq!(
        committed["receipt"]["outcomes"].as_array().unwrap().len(),
        2
    );
    let saved: Value = serde_json::from_slice(&fs::read(progress).unwrap()).unwrap();
    assert_eq!(saved["pending"]["next_byte"], two.len());
    assert_eq!(saved["pending"]["next_line"], 6);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    let recovered = submit_receipt(ingest().await);
    assert_eq!(recovered["high_water"], "2");
    assert_eq!(recovered["published_commit"], "5");
    assert_eq!(submit_receipt(ingest().await), recovered);
    let request =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let rows = exchange(address, &request).await.1["rows"]
        .as_array()
        .unwrap()
        .clone();
    let notes: Vec<_> = rows
        .iter()
        .map(|row| row["values"][1]["value"].clone())
        .collect();
    assert_eq!(
        notes,
        vec![
            json!("North, \"office\"\r\nFloor 5\nSuite A"),
            json!(""),
            Value::Null
        ]
    );
    assert!(rows.iter().all(|row| row["multiplicity"] == "1"));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn spreadsheet_snapshot_starts_a_replayable_live_file_series() {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let roots = Roots::new();
    let id = |number| format!("30e6fcf1-67df-4356-8b90-{number:012x}");
    let (table, key, label, source, view) = (id(1), id(2), id(3), id(4), id(5));
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"places","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":label,"name":"label","type":"text","nullable":true},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"Place report","sql":"SELECT id, label FROM places",
        }),
    )
    .await;
    let root = &roots.0;
    let source_id = source.as_str();
    let prepare = |format, file, boundary: &[&'static str]| {
        let mut args = vec![
            "prepare-import",
            "--runtime-dir",
            "runtime",
            "--table-name",
            "places",
            "--source",
            source_id,
            "--format",
            format,
            "--mode",
            "versioned",
            "--input",
            file,
            "--batch-rows",
            "2",
        ];
        args.extend_from_slice(boundary);
        async move { run_cli(root, &args).await }
    };
    let run = |action, manifest, input| async move {
        run_cli(
            root,
            &[
                action,
                "--runtime-dir",
                "runtime",
                "--manifest",
                manifest,
                "--input",
                input,
            ],
        )
        .await
    };
    let first_boundary = ["--segment", "1", "--previous-offset", "0"];
    let snapshot = concat!(
        "\u{feff}id,label\r\n",
        "1,\"North\r\nHeadquarters\"\r\n",
        "2,South\r\n",
        "3,null\r\n"
    );
    fs::write(root.join("snapshot.csv"), snapshot).unwrap();
    let prepared = prepare("csv_snapshot", "snapshot.csv", &first_boundary).await;
    let first_bytes = prepared.stdout.clone();
    let first = submit_receipt(prepared);
    assert_eq!(first["format_version"], "2");
    assert_eq!(first["format"], "csv_snapshot");
    assert_eq!(first["segment"], "1");
    assert_eq!(first["previous_offset"], "0");
    assert_eq!(first["transaction_rows"], json!([2, 1]));
    fs::write(root.join("first.json"), &first_bytes).unwrap();
    let preflight = submit_receipt(run("check-import", "first.json", "snapshot.csv").await);
    assert_eq!(preflight["state"], "not_registered");
    assert_eq!(preflight["remaining_records"], 3);
    assert_eq!(preflight["remaining_transactions"], 2);
    assert_eq!(preflight["planned_offset"], "2");
    assert!(preflight.get("key_capacity").is_none());
    let check_capacity = |manifest, input| async move {
        run_cli(
            root,
            &[
                "check-import",
                "--runtime-dir",
                "runtime",
                "--manifest",
                manifest,
                "--input",
                input,
                "--include-key-capacity",
                "yes",
            ],
        )
        .await
    };
    let projected = submit_receipt(check_capacity("first.json", "snapshot.csv").await);
    assert_eq!(
        projected["key_capacity"],
        json!({
            "retained_keys":"0", "key_limit":"100000", "remaining_keys":"100000",
            "remaining_distinct_keys":"3", "unseen_keys":"3", "projected_retained_keys":"3",
            "first_exceeding_offset":null,
        })
    );
    let session_file = root.join("runtime/session.json");
    let original_session = fs::read(&session_file).unwrap();
    for scenario in [
        "old",
        "moved",
        "status_missing",
        "status_null",
        "status_extra",
        "status_guarded",
        "status_authority",
        "inventory_missing",
        "inventory_extra",
        "inventory_mismatch",
        "final_missing",
        "final_mismatch",
        "runtime_alias",
        "legacy",
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut relayed: Value = serde_json::from_slice(&original_session).unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&session_file, relayed.to_string()).unwrap();
        let alias = root.join("selected-runtime-parent");
        let other = root.join("different-runtime-parent");
        if scenario == "runtime_alias" {
            fs::create_dir_all(other.join("runtime")).unwrap();
            std::os::unix::fs::symlink(root, &alias).unwrap();
        }
        let relay = tokio::spawn(async move {
            let mut status_reads = 0;
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let (socket, method, request) = relay_request(socket, address).await;
                let (code, mut reply) = exchange(address, &request).await;
                if method == "GET /api/v1/status HTTP/1.1\r\n" {
                    status_reads += 1;
                    match (scenario, status_reads) {
                        ("old", 1) => reply["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .retain(|capability| capability != "source_key_capacity_projection"),
                        ("moved", 2) => reply["published_commit"] = json!("3"),
                        ("status_missing", 1) | ("legacy", _) | ("final_missing", 2) => {
                            reply.as_object_mut().unwrap().remove("write_lineage");
                        }
                        ("status_null", 1) => reply["write_lineage"] = Value::Null,
                        ("status_extra", 1) => {
                            reply["write_lineage"] = json!({"kind":"original","unexpected":true})
                        }
                        ("status_guarded", 1) => {
                            reply["write_lineage"] =
                                json!({"kind":"guarded","backup_index_sha256":"a".repeat(64)})
                        }
                        ("status_authority", 1) => {
                            reply["authority_epoch"] = json!("89f93988-8e04-4dcb-aa90-000000000099")
                        }
                        ("final_mismatch", 2) => {
                            reply["write_lineage"] = json!({"kind":"released","authority_epoch":"89f93988-8e04-4dcb-aa90-000000000099"})
                        }
                        ("runtime_alias", 2) => {
                            fs::remove_file(&alias).unwrap();
                            std::os::unix::fs::symlink(&other, &alias).unwrap();
                        }
                        _ => {}
                    }
                } else if method == "GET /api/v1/sources HTTP/1.1\r\n" {
                    match scenario {
                        "inventory_missing" | "legacy" => {
                            reply.as_object_mut().unwrap().remove("lineage");
                        }
                        "inventory_extra" => {
                            reply["lineage"] = json!({"kind":"original","unexpected":true})
                        }
                        "inventory_mismatch" => {
                            reply["lineage"] = json!({"kind":"released","authority_epoch":"89f93988-8e04-4dcb-aa90-000000000099"})
                        }
                        _ => {}
                    }
                }
                relay_reply(socket, code, &reply.to_string()).await;
            }
        });
        let checked = if scenario == "runtime_alias" {
            run_cli(
                root,
                &[
                    "check-import",
                    "--runtime-dir",
                    "selected-runtime-parent/runtime",
                    "--manifest",
                    "first.json",
                    "--input",
                    "snapshot.csv",
                    "--include-key-capacity",
                    "yes",
                ],
            )
            .await
        } else if scenario == "legacy" {
            run("check-import", "first.json", "snapshot.csv").await
        } else {
            check_capacity("first.json", "snapshot.csv").await
        };
        relay.abort();
        let _ = relay.await;
        fs::write(&session_file, &original_session).unwrap();
        if scenario == "legacy" {
            assert!(submit_receipt(checked).get("key_capacity").is_none());
        } else {
            let expected = if scenario == "runtime_alias" {
                "WORKSPACE_CHANGED"
            } else if scenario == "old" || scenario.starts_with("status_") {
                "IMPORT_KEY_CAPACITY_UNAVAILABLE"
            } else {
                "IMPORT_CUT_CHANGED"
            };
            assert!(
                !checked.status.success() && checked.stdout.is_empty(),
                "{scenario}"
            );
            assert!(
                String::from_utf8_lossy(&checked.stderr).contains(expected),
                "{scenario}: {}",
                String::from_utf8_lossy(&checked.stderr)
            );
        }
    }

    let duplicates = snapshot.to_owned() + "1,duplicate\r\n";
    fs::write(root.join("duplicate.csv"), &duplicates).unwrap();
    let rejected = prepare("csv_snapshot", "duplicate.csv", &first_boundary).await;
    assert!(!rejected.status.success() && rejected.stdout.is_empty());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("duplicate snapshot key"));
    let mut duplicate_manifest = first.clone();
    duplicate_manifest["file_sha256"] = json!(format!("{:x}", Sha256::digest(&duplicates)));
    duplicate_manifest["transaction_rows"] = json!([2, 2]);
    fs::write(root.join("duplicate.json"), duplicate_manifest.to_string()).unwrap();
    let rejected = run("ingest-live-file", "duplicate.json", "duplicate.csv").await;
    assert!(!rejected.status.success() && rejected.stdout.is_empty());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("duplicate snapshot key"));
    let inventory = format!("GET /api/v1/sources HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let observed = exchange(address, &inventory).await.1;
    assert_eq!(observed["published_commit"], "2");
    assert_eq!(observed["sources"], json!([]));
    let progress = root.join(format!("runtime/imports/{source}-0/series-progress.json"));
    assert!(!progress.exists());

    let session = root.join("runtime/session.json");
    let real_session = fs::read(&session).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&real_session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session, relayed.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/source-batches ",
        true,
    ));
    let lost = run("ingest-live-file", "first.json", "snapshot.csv").await;
    assert!(!lost.status.success() && lost.stdout.is_empty());
    assert!(String::from_utf8_lossy(&lost.stderr).contains("OUTCOME_UNKNOWN"));
    let committed = relay.await.unwrap().unwrap();
    assert_eq!(committed["receipt"]["offset"], "1");
    fs::write(&session, real_session).unwrap();
    let saved = fs::read(&progress).unwrap();
    let preflight = submit_receipt(run("check-import", "first.json", "snapshot.csv").await);
    assert_eq!(preflight["state"], "committed_pending");
    assert_eq!(preflight["remaining_transactions"], 1);
    assert_eq!(preflight["remaining_records"], 1);
    assert_eq!(preflight["planned_offset"], "2");
    let projected = submit_receipt(check_capacity("first.json", "snapshot.csv").await);
    assert_eq!(projected["key_capacity"]["retained_keys"], "2");
    assert_eq!(projected["key_capacity"]["remaining_distinct_keys"], "1");
    assert_eq!(projected["key_capacity"]["unseen_keys"], "1");
    assert_eq!(projected["key_capacity"]["projected_retained_keys"], "3");
    assert_eq!(fs::read(&progress).unwrap(), saved);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start_client_server(&roots).await;
    let initial = submit_receipt(run("ingest-live-file", "first.json", "snapshot.csv").await);
    assert_eq!(initial["high_water"], "2");
    assert_eq!(initial["published_commit"], "5");
    assert_eq!(
        submit_receipt(run("ingest-live-file", "first.json", "snapshot.csv").await),
        initial
    );
    let concluded = submit_receipt(run("check-import", "first.json", "snapshot.csv").await);
    assert_eq!(concluded["state"], "complete");
    assert_eq!(concluded["remaining_transactions"], 0);
    let projected = submit_receipt(check_capacity("first.json", "snapshot.csv").await);
    assert_eq!(projected["key_capacity"]["retained_keys"], "3");
    assert_eq!(projected["key_capacity"]["remaining_distinct_keys"], "0");
    assert_eq!(projected["key_capacity"]["unseen_keys"], "0");
    let saved = fs::read(&progress).unwrap();
    for flags in [
        &["--segment", "2", "--previous-offset", "2"][..],
        &["--next-segment", "yes"][..],
    ] {
        let rejected = prepare("csv_snapshot", "snapshot.csv", flags).await;
        assert!(!rejected.status.success() && rejected.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&rejected.stderr)
                .contains("CSV snapshots can only start a file series")
        );
    }
    let mut another_snapshot = first;
    another_snapshot["segment"] = json!("2");
    another_snapshot["previous_offset"] = json!("2");
    fs::write(
        root.join("late-snapshot.json"),
        another_snapshot.to_string(),
    )
    .unwrap();
    for action in ["check-import", "ingest-live-file"] {
        let rejected = run(action, "late-snapshot.json", "snapshot.csv").await;
        assert!(!rejected.status.success() && rejected.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&rejected.stderr)
                .contains("CSV snapshots can only start a file series")
        );
    }
    assert_eq!(fs::read(&progress).unwrap(), saved);
    fs::write(
        root.join("changes.csv"),
        "op,revision,id,label\nupsert,2,1,Central\ndelete,2,2,\n",
    )
    .unwrap();
    let correction = prepare("csv", "changes.csv", &["--next-segment", "yes"]).await;
    let correction_bytes = correction.stdout.clone();
    let next = submit_receipt(correction);
    assert_eq!(next["segment"], "2");
    assert_eq!(next["previous_offset"], "2");
    assert_eq!(next["transaction_rows"], json!([2]));
    fs::write(root.join("second.json"), correction_bytes).unwrap();
    let checked = submit_receipt(run("check-import", "second.json", "changes.csv").await);
    assert_eq!(checked["state"], "synchronized");
    assert_eq!(checked["confirmed_offset"], "2");
    assert_eq!(checked["planned_offset"], "3");
    assert_eq!(checked["remaining_records"], 2);
    let projected = submit_receipt(check_capacity("second.json", "changes.csv").await);
    assert_eq!(projected["key_capacity"]["remaining_distinct_keys"], "2");
    assert_eq!(projected["key_capacity"]["unseen_keys"], "0");
    assert_eq!(projected["key_capacity"]["projected_retained_keys"], "3");
    let changed = "op,revision,id,label\nupsert,2,1,Changed\ndelete,2,2,\n";
    fs::write(root.join("wrong.csv"), changed).unwrap();
    let rejected = check_capacity("second.json", "wrong.csv").await;
    assert!(!rejected.status.success() && rejected.stdout.is_empty());
    assert_eq!(fs::read(&progress).unwrap(), saved);
    let applied = submit_receipt(run("ingest-live-file", "second.json", "changes.csv").await);
    assert_eq!(applied["high_water"], "3");
    assert_eq!(applied["published_commit"], "6");
    assert_eq!(
        submit_receipt(run("ingest-live-file", "second.json", "changes.csv").await),
        applied
    );
    let mut many = String::from("op,revision,id,label\nupsert,3,1,Repeat known\ndelete,3,2,\n");
    for id in (9007199254740993u64..9007199254741293).rev() {
        many.push_str(&format!("delete,1,{id},\n"));
    }
    many.push_str("upsert,2,9007199254740993,Repeated new\n");
    fs::write(root.join("many.csv"), many).unwrap();
    let next = prepare("csv", "many.csv", &["--next-segment", "yes"]).await;
    assert!(
        next.status.success(),
        "{}",
        String::from_utf8_lossy(&next.stderr)
    );
    fs::write(root.join("many.json"), next.stdout).unwrap();
    let progress_before = fs::read(&progress).unwrap();
    let projected = submit_receipt(check_capacity("many.json", "many.csv").await);
    assert_eq!(projected["key_capacity"]["retained_keys"], "3");
    assert_eq!(projected["key_capacity"]["remaining_distinct_keys"], "302");
    assert_eq!(projected["key_capacity"]["unseen_keys"], "300");
    assert_eq!(projected["key_capacity"]["projected_retained_keys"], "303");
    assert_eq!(
        projected["key_capacity"]["first_exceeding_offset"],
        Value::Null
    );
    assert!(!projected.to_string().contains("9007199254740993"));
    assert_eq!(fs::read(&progress).unwrap(), progress_before);
    let original_session = fs::read(&session_file).unwrap();
    for near_limit in [true, false] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut relayed: Value = serde_json::from_slice(&original_session).unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&session_file, relayed.to_string()).unwrap();
        let relay = tokio::spawn(async move {
            let mut chunks = 0;
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let (socket, method, request) = relay_request(socket, address).await;
                let (code, mut reply) = exchange(address, &request).await;
                if method.contains("/keys/capacity ") {
                    chunks += 1;
                    if near_limit {
                        reply["retained_keys"] = json!("99997");
                        reply["remaining_keys"] = json!("3");
                    } else {
                        reply["retained_keys"] = json!("2");
                        reply["remaining_keys"] = json!("99998");
                        if chunks == 2 {
                            reply["unseen"][0] = json!(false);
                        }
                    }
                }
                relay_reply(socket, code, &reply.to_string()).await;
            }
        });
        let checked = check_capacity("many.json", "many.csv").await;
        relay.abort();
        let _ = relay.await;
        fs::write(&session_file, &original_session).unwrap();
        assert_eq!(fs::read(&progress).unwrap(), progress_before);
        if near_limit {
            let projection = submit_receipt(checked);
            assert_eq!(
                projection["key_capacity"]["projected_retained_keys"],
                "100297"
            );
            assert_eq!(projection["key_capacity"]["first_exceeding_offset"], "6");
        } else {
            assert!(!checked.status.success() && checked.stdout.is_empty());
            assert!(
                String::from_utf8_lossy(&checked.stderr).contains("IMPORT_SOURCE_INCONSISTENT")
            );
        }
    }
    let report =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    assert_eq!(
        exchange(address, &report).await.1["rows"],
        json!([
            {"values":[{"type":"int64","value":"1"},{"type":"text","value":"Central"}],"multiplicity":"1"},
            {"values":[{"type":"int64","value":"3"},{"type":"text","value":null}],"multiplicity":"1"},
        ])
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn ordinary_csv_snapshot_import_recovers_a_lost_first_batch() {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let roots = Roots::new();
    let id = |number| format!("30b2ef2c-bf72-4556-b389-{number:012x}");
    let (table, key, units, note, active, source, view) =
        (id(1), id(2), id(3), id(4), id(5), id(6), id(7));
    fs::write(
        roots.0.join("catalog.json"),
        json!({
            "format_version":"1","tables":[{"table_id":table,"definition":{
                "name":"inventory","primary_key_column_id":key,"columns":[
                    {"column_id":key,"name":"id","type":"int64","nullable":false},
                    {"column_id":units,"name":"units","type":"int64","nullable":false},
                    {"column_id":note,"name":"note","type":"text","nullable":true},
                ],
            }}],"views":[],
        })
        .to_string(),
    )
    .unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    submit_receipt(run_catalog_apply(&roots.0).await);
    catalog_fixture_post(
        address,
        &auth,
        "catalog/migrations",
        json!({
            "operation_id":id(8),"table_id":table,"expected_schema_version":"1",
            "column":{"column_id":active,"name":"active","type":"bool","nullable":false},
            "default":{"type":"bool","value":true},
        }),
    )
    .await;
    catalog_fixture_post(address, &auth, "catalog/views", json!({
        "view_id":view,"name":"Stock snapshot","sql":"SELECT id, units, note, active FROM inventory",
    })).await;

    let input = roots.0.join("snapshot.csv");
    let manifest_path = roots.0.join("snapshot.json");
    let data =
        "id,units,note,active\n1,4,\"retail, north\",true\n2,0,\"null\",false\n3,7,null,true\n";
    fs::write(&input, data).unwrap();
    let (root, table_id, source_id) = (&roots.0, table.as_str(), source.as_str());
    let prepare = |mode| async move {
        run_cli(
            root,
            &[
                "prepare-import",
                "--runtime-dir",
                "runtime",
                "--table",
                table_id,
                "--source",
                source_id,
                "--format",
                "csv_snapshot",
                "--mode",
                mode,
                "--input",
                "snapshot.csv",
            ],
        )
        .await
    };
    let ingest = || {
        run_cli(
            &roots.0,
            &[
                "ingest-live-file",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "snapshot.json",
                "--input",
                "snapshot.csv",
            ],
        )
    };
    let prepared = prepare("versioned").await;
    let exact_bytes = prepared.stdout.clone();
    let manifest = submit_receipt(prepared);
    assert_eq!(manifest["format"], "csv_snapshot");
    assert_eq!(manifest["schema_version"], "2");
    assert_eq!(
        manifest["file_sha256"],
        format!("{:x}", Sha256::digest(data))
    );
    assert!(!roots.0.join("runtime/imports").exists());
    let inventory = format!("GET /api/v1/sources HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (_, untouched) = exchange(address, &inventory).await;
    assert_eq!(untouched["published_commit"], "3");
    assert_eq!(untouched["sources"], json!([]));
    for (invalid, reason) in [
        (
            "units,id,note,active\n1,4,none,true\n",
            "CSV header differs",
        ),
        (
            "id,units,note,active\n1,4,none,maybe\n",
            r#"column "active" expects bool"#,
        ),
        (
            "id,units,note,active\n1,4,old,true\n1,9,new,false\n",
            "duplicate snapshot key",
        ),
    ] {
        fs::write(&input, invalid).unwrap();
        let bad = prepare("versioned").await;
        assert!(!bad.status.success());
        assert!(bad.stdout.is_empty());
        assert!(String::from_utf8_lossy(&bad.stderr).contains(reason));
        let mut manual = manifest.clone();
        manual["file_sha256"] = json!(format!("{:x}", Sha256::digest(invalid)));
        fs::write(&manifest_path, manual.to_string()).unwrap();
        let refused = ingest().await;
        assert!(!refused.status.success());
        assert!(String::from_utf8_lossy(&refused.stderr).contains(reason));
    }
    fs::write(&manifest_path, &exact_bytes).unwrap();
    let changed = ingest().await;
    assert!(!changed.status.success());
    assert!(String::from_utf8_lossy(&changed.stderr).contains("IMPORT_NEEDS_RECONCILIATION"));
    fs::write(&input, data).unwrap();
    let wrong_mode = prepare("arrival_order").await;
    assert!(!wrong_mode.status.success());
    assert!(String::from_utf8_lossy(&wrong_mode.stderr).contains("IMPORT_MANIFEST"));
    let mut series = manifest.clone();
    series["format_version"] = json!("2");
    series["segment"] = json!("1");
    series["previous_offset"] = json!("1");
    fs::write(&manifest_path, series.to_string()).unwrap();
    let wrong_series = ingest().await;
    assert!(!wrong_series.status.success());
    assert!(String::from_utf8_lossy(&wrong_series.stderr).contains("IMPORT_MANIFEST"));
    fs::write(&manifest_path, exact_bytes).unwrap();
    let stopped = run_cli(
        root,
        &[
            "ingest-file",
            "--data-dir",
            "data",
            "--progress-dir",
            "not-opened",
            "--manifest",
            "snapshot.json",
            "--input",
            "snapshot.csv",
        ],
    )
    .await;
    assert!(!stopped.status.success());
    assert!(
        String::from_utf8_lossy(&stopped.stderr).contains("CSV snapshots require ingest-live-file")
    );
    assert!(!roots.0.join("not-opened").exists());
    let (_, unchanged) = exchange(address, &inventory).await;
    assert_eq!(unchanged["published_commit"], "3");
    assert_eq!(unchanged["sources"], json!([]));

    let session_path = roots.0.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(session_path, relayed.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/source-batches ",
        true,
    ));
    let lost = ingest().await;
    assert!(!lost.status.success());
    let error = String::from_utf8_lossy(&lost.stderr);
    assert!(error.contains("OUTCOME_UNKNOWN"), "{error}");
    let committed = relay.await.unwrap().unwrap();
    assert_eq!(committed["receipt"]["offset"], "1");
    assert_eq!(committed["commit_id"], "5");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (_, _, stop, task) = start_client_server(&roots).await;
    let recovered = submit_receipt(ingest().await);
    assert_eq!(recovered["high_water"], "3");
    assert_eq!(recovered["published_commit"], "7");
    assert_eq!(submit_receipt(ingest().await)["published_commit"], "7");
    let watched = submit_receipt(
        run_cli(
            root,
            &[
                "watch-view",
                "--runtime-dir",
                "runtime",
                "--view-name",
                "Stock snapshot",
                "--preview",
                "3",
                "--count",
                "1",
            ],
        )
        .await,
    );
    let result: Vec<_> = watched["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| json!(&row["values"].as_array().unwrap()[2..]))
        .collect();
    assert_eq!(
        result,
        vec![
            json!([{"type":"text","value":"retail, north"},{"type":"bool","value":true}]),
            json!([{"type":"text","value":"null"},{"type":"bool","value":false}]),
            json!([{"type":"text","value":null},{"type":"bool","value":true}]),
        ]
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepare_import_groups_bounded_rows_and_recovers_exactly() {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let options = StoreOptions {
        limits: rowvane_core::limits::Limits {
            max_batch_ops: 2,
            ..Default::default()
        },
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let start = || async {
        let server = Server::bind_options(
            "127.0.0.1:0".parse().unwrap(),
            &roots.0.join("data"),
            &roots.0.join("runtime"),
            None,
            None,
            options.clone(),
        )
        .await
        .unwrap();
        start_submit_server(server, &roots.0).await
    };
    let id = |number| format!("2093d8e7-b312-4555-9177-{number:012x}");
    let (table, key, note, view, source) = (id(1), id(2), id(3), id(4), id(6));
    let (address, auth, stop, task) = start().await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"items","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":note,"name":"note","type":"text","nullable":false},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"Grouped import","sql":"SELECT id, note FROM items",
        }),
    )
    .await;
    let long = "x".repeat(120);
    let data = format!("id,note\n1,a\n2,b\n3,{long}\n4,d\n5,e\n");
    fs::write(roots.0.join("snapshot.csv"), &data).unwrap();
    let (root, table_id, source_id) = (&roots.0, table.as_str(), source.as_str());
    let prepare = |rows| async move {
        run_cli(
            root,
            &[
                "prepare-import",
                "--runtime-dir",
                "runtime",
                "--table",
                table_id,
                "--source",
                source_id,
                "--format",
                "csv_snapshot",
                "--mode",
                "versioned",
                "--input",
                "snapshot.csv",
                "--batch-rows",
                rows,
            ],
        )
        .await
    };
    let prepared = prepare("10").await;
    let manifest = submit_receipt(prepared);
    assert_eq!(manifest["transaction_rows"], json!([2, 2, 1]));
    assert_eq!(
        manifest["file_sha256"],
        format!("{:x}", Sha256::digest(data.as_bytes()))
    );
    assert!(submit_receipt(prepare("1").await)["transaction_rows"].is_null());
    for invalid in ["0", "1001"] {
        let refused = prepare(invalid).await;
        assert!(!refused.status.success());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("batch-rows"));
    }

    let session_path = roots.0.join("runtime/session.json");
    let session_file = &session_path;
    let relay_with_limit = |bytes: usize| {
        let live_session = fs::read(session_file).unwrap();
        let restore_path = session_file.clone();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        let mut relayed: Value = serde_json::from_slice(&live_session).unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(session_file, relayed.to_string()).unwrap();
        tokio::spawn(async move {
            for expected in [
                "GET /api/v1/status ",
                "GET /api/v1/catalog ",
                "GET /api/v1/sources ",
                "POST /api/v1/sources/check-registration ",
            ] {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, first, forwarded) = relay_request(stream, address).await;
                assert!(first.starts_with(expected), "{first}");
                let (code, mut reply) = exchange(address, &forwarded).await;
                if expected.contains("/status") {
                    assert_eq!(reply["limits"]["max_batch_ops"], "2");
                    reply["limits"]["request_bytes"] = json!(bytes);
                }
                relay_reply(stream, code, &reply.to_string()).await;
            }
            fs::write(restore_path, live_session).unwrap();
        })
    };
    let constrained = relay_with_limit(340);
    let prepared = prepare("10").await;
    constrained.await.unwrap();
    let exact = prepared.stdout.clone();
    assert_eq!(
        submit_receipt(prepared)["transaction_rows"],
        json!([2, 1, 2])
    );
    let tiny = relay_with_limit(100);
    let oversized = prepare("10").await;
    tiny.await.unwrap();
    assert!(!oversized.status.success());
    assert!(oversized.stdout.is_empty());
    assert!(String::from_utf8_lossy(&oversized.stderr).contains("IMPORT_LIMIT"));
    let arrival = |key| {
        json!({"revision":null,"change":{"op":"upsert","row":[
            {"type":"int64","value":format!("{key}")},{"type":"text","value":"é\""},
        ]}})
    };
    let ndjson = (10..30)
        .map(|key| arrival(key).to_string() + "\n")
        .collect::<String>();
    fs::write(roots.0.join("arrival.ndjson"), ndjson).unwrap();
    let exact_capacity = json!({"source_id":source,"epoch":"1","partition":0,"offset":"9",
        "events":[arrival(10),arrival(11)],
    })
    .to_string()
    .len();
    let digit_boundary = relay_with_limit(exact_capacity);
    let arrival_manifest = submit_receipt(
        run_cli(
            root,
            &[
                "prepare-import",
                "--runtime-dir",
                "runtime",
                "--table",
                table_id,
                "--source",
                source_id,
                "--format",
                "ndjson",
                "--mode",
                "arrival_order",
                "--input",
                "arrival.ndjson",
                "--batch-rows",
                "2",
            ],
        )
        .await,
    );
    digit_boundary.await.unwrap();
    assert_eq!(
        arrival_manifest["transaction_rows"],
        json!([2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1])
    );
    assert!(!roots.0.join("runtime/imports").exists());
    fs::write(roots.0.join("snapshot.json"), exact).unwrap();
    let ingest = || {
        run_cli(
            root,
            &[
                "ingest-live-file",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "snapshot.json",
                "--input",
                "snapshot.csv",
            ],
        )
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(session_path, relayed.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/source-batches ",
        true,
    ));
    let lost = ingest().await;
    assert!(!lost.status.success());
    assert!(String::from_utf8_lossy(&lost.stderr).contains("OUTCOME_UNKNOWN"));
    let durable = relay.await.unwrap().unwrap();
    assert_eq!(durable["commit_id"], "4");
    assert_eq!(
        durable["receipt"]["outcomes"],
        json!(["applied", "applied"])
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = start().await;
    let result = submit_receipt(ingest().await);
    assert_eq!(result["high_water"], "3");
    assert_eq!(result["published_commit"], "6");
    assert_eq!(submit_receipt(ingest().await)["published_commit"], "6");
    let report =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (_, loaded) = exchange(address, &report).await;
    let rows: Vec<_> = loaded["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["values"][1]["value"].as_str().unwrap())
        .collect();
    assert_eq!(rows, ["a", "b", &long, "d", "e"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn prepared_import_groups_respect_the_engine_mutation_byte_limit() {
    use serde_json::json;

    let roots = Roots::new();
    let id = |number| format!("72df71b8-e2e8-4f9a-a07e-{number:012x}");
    let (table, key, note, source, view) = (id(1), id(2), id(3), id(4), id(5));
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"wide_items","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"id","type":"int64","nullable":false},
            {"column_id":note,"name":"note","type":"text","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view,"name":"Number of items","sql":"SELECT COUNT(*) AS n FROM wide_items",
        }),
    )
    .await;
    let wide = "x".repeat(16_270);
    let mut data = String::from("id,note\n");
    for key in 1..=64 {
        data.push_str(&format!("{key},{wide}\n"));
    }
    fs::write(roots.0.join("wide.csv"), data).unwrap();
    let prepared = run_cli(
        &roots.0,
        &[
            "prepare-import",
            "--runtime-dir",
            "runtime",
            "--table",
            &table,
            "--source",
            &source,
            "--format",
            "csv_snapshot",
            "--mode",
            "versioned",
            "--input",
            "wide.csv",
            "--batch-rows",
            "64",
        ],
    )
    .await;
    let manifest = submit_receipt(prepared);
    fs::write(roots.0.join("prepared.json"), manifest.to_string()).unwrap();
    let imported = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "ingest-live-file",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "prepared.json",
                "--input",
                "wide.csv",
            ],
        )
        .await,
    );
    assert_eq!(manifest["transaction_rows"], json!([63, 1]));
    assert_eq!(imported["high_water"], "2");
    let report =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    assert_eq!(
        exchange(address, &report).await.1["rows"][0]["values"][0]["value"],
        "64"
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_file_import_recovers_a_lost_receipt_in_both_live_and_stopped_modes() {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    const TABLE: &str = "3b66b75b-2a7e-47a8-8b28-60db82974001";
    const KEY: &str = "3b66b75b-2a7e-47a8-8b28-60db82974002";
    const VALUE: &str = "3b66b75b-2a7e-47a8-8b28-60db82974003";
    const VIEW: &str = "3b66b75b-2a7e-47a8-8b28-60db82974004";
    const SOURCE: &str = "3b66b75b-2a7e-47a8-8b28-60db82974005";
    const PROGRESS: &str = "runtime/imports/3b66b75b-2a7e-47a8-8b28-60db82974005-0";
    let columns = json!([
        {"column_id":KEY,"name":"id","type":"int64","nullable":false},
        {"column_id":VALUE,"name":"quantity","type":"int64","nullable":true}
    ]);

    let ndjson = concat!(
        "{\"revision\":\"1\",\"change\":{\"op\":\"upsert\",\"row\":[{\"type\":\"int64\",\"value\":\"11\"},{\"type\":\"int64\",\"value\":null}]}}\n",
        "{\"revision\":\"2\",\"change\":{\"op\":\"upsert\",\"row\":[{\"type\":\"int64\",\"value\":\"11\"},{\"type\":\"int64\",\"value\":\"25\"}]}}\n",
    );
    for (format, input, resume_stopped, admitted) in [
        (
            "csv",
            "op,revision,id,quantity\nupsert,1,11,null\nupsert,2,11,25\n",
            true,
            true,
        ),
        ("ndjson", ndjson, false, true),
        ("ndjson", ndjson, false, false),
    ] {
        let roots = Roots::new();
        fs::write(roots.0.join("input"), input).unwrap();
        let manifest = json!({
            "format_version":"1","source_id":SOURCE,"table_id":TABLE,"epoch":"1","partitions":1,"partition":0,
            "mode":"versioned","format":format,"file_sha256":format!("{:x}",Sha256::digest(input)),
            "primary_key_column_id":KEY,"columns":columns,"transaction_rows":[1,1],
        });
        fs::write(roots.0.join("source.json"), manifest.to_string()).unwrap();
        let checked_import = || {
            run_cli(
                &roots.0,
                &[
                    "check-import",
                    "--runtime-dir",
                    "runtime",
                    "--manifest",
                    "source.json",
                    "--input",
                    "input",
                ],
            )
        };
        let ingest = |stopped| {
            let root = roots.0.clone();
            tokio::task::spawn_blocking(move || {
                let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"));
                command.current_dir(root);
                if stopped {
                    command.args([
                        "ingest-file",
                        "--data-dir",
                        "data",
                        "--progress-dir",
                        PROGRESS,
                    ]);
                } else {
                    command.args(["ingest-live-file", "--runtime-dir", "runtime"]);
                }
                command
                    .args(["--manifest", "source.json", "--input", "input"])
                    .output()
                    .unwrap()
            })
        };
        let (address, auth, stop, server) = start_client_server(&roots).await;
        let absent = run_import_inspection(&roots.0, SOURCE).await;
        assert!(!absent.status.success());
        assert!(String::from_utf8_lossy(&absent.stderr).contains("IMPORT_PROGRESS_MISSING"));
        assert!(!roots.0.join("runtime/imports").exists());
        for (route, body) in [
            (
                "/catalog/tables",
                json!({"table_id":TABLE,"definition":{
                    "name":"inventory","primary_key_column_id":KEY,"columns":columns,
                }}),
            ),
            (
                "/catalog/views",
                json!({"view_id":VIEW,"name":"stock","sql":"SELECT id, quantity FROM inventory"}),
            ),
        ] {
            let body = body.to_string();
            let request = format!(
                "POST /api/v1{route} HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            assert_eq!(exchange(address, &request).await.0, 200);
        }
        let pinned = format!(
            "POST /api/v1/views/{VIEW}/snapshot-handles HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: 17\r\n\r\n{{\"page_size\":\"1\"}}"
        );
        let (code, lease) = exchange(address, &pinned).await;
        assert_eq!(code, 200, "{lease}");
        assert_eq!(lease["published_commit"], "2");
        let path = roots.0.join("runtime/session.json");
        let original_session = fs::read(&path).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut relayed: Value = serde_json::from_slice(&original_session).unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&path, relayed.to_string()).unwrap();
        let relay = tokio::spawn(drop_first_reply(
            listener,
            address,
            "POST /api/v1/source-batches ",
            admitted,
        ));
        let lost = ingest(false).await.unwrap();
        assert!(
            !lost.status.success(),
            "{}",
            String::from_utf8_lossy(&lost.stderr)
        );
        assert!(String::from_utf8_lossy(&lost.stderr).contains("OUTCOME_UNKNOWN"));
        let receipt = relay.await.unwrap();
        assert_eq!(receipt.is_some(), admitted);
        if let Some(receipt) = receipt {
            assert_eq!(receipt["receipt"]["offset"], "1");
            assert_eq!(receipt["commit_id"], "4");
        }
        let progress_path = roots.0.join(PROGRESS).join("progress.json");
        let saved_bytes = fs::read(&progress_path).unwrap();
        let saved: Value = serde_json::from_slice(&saved_bytes).unwrap();
        assert_eq!(saved["pending"]["offset"], "1");
        assert!(saved["confirmed"].is_null());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&path, relayed.to_string()).unwrap();
        let get_only = tokio::spawn(relay_authenticated_reads(
            listener,
            address,
            auth.clone(),
            vec![
                ("GET", "/api/v1/status".into()),
                ("GET", format!("/api/v1/sources/{SOURCE}/partitions/0")),
            ],
        ));
        let observed = run_import_inspection(&roots.0, SOURCE).await;
        assert!(
            observed.status.success(),
            "{}",
            String::from_utf8_lossy(&observed.stderr)
        );
        get_only.await.unwrap();
        let observed: Value = serde_json::from_slice(&observed.stdout).unwrap();
        assert_eq!(
            observed["state"],
            if admitted {
                "committed_pending"
            } else {
                "pending"
            }
        );
        assert_eq!(observed["confirmed_offset"], "0");
        assert_eq!(observed["pending_offset"], "1");
        assert_eq!(observed["source_offset"], if admitted { "1" } else { "0" });
        assert_eq!(fs::read(&progress_path).unwrap(), saved_bytes);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&path, relayed.to_string()).unwrap();
        let reads = tokio::spawn(relay_authenticated_reads(
            listener,
            address,
            auth.clone(),
            vec![
                ("GET", "/api/v1/status".into()),
                ("GET", "/api/v1/catalog".into()),
                ("GET", "/api/v1/sources".into()),
                ("POST", "/api/v1/sources/check-registration".into()),
                ("GET", format!("/api/v1/sources/{SOURCE}/partitions/0")),
            ],
        ));
        let check = submit_receipt(checked_import().await);
        reads.await.unwrap();
        for field in [
            "state",
            "confirmed_offset",
            "pending_offset",
            "source_offset",
            "published_commit",
        ] {
            assert_eq!(check[field], observed[field]);
        }
        assert_eq!(
            check["remaining_transactions"],
            if admitted { 1 } else { 2 }
        );
        assert_eq!(check["remaining_records"], if admitted { 1 } else { 2 });
        assert_eq!(check["planned_offset"], "2");
        assert_eq!(fs::read(&progress_path).unwrap(), saved_bytes);
        for anomaly in ["partition cut", "inventory offset"]
            .into_iter()
            .filter(|_| admitted)
        {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            relayed["address"] = json!(listener.local_addr().unwrap().to_string());
            fs::write(&path, relayed.to_string()).unwrap();
            let moved = tokio::spawn(async move {
                let partition_route = format!("GET /api/v1/sources/{SOURCE}/partitions/0 ");
                for expected in [
                    "GET /api/v1/status ",
                    "GET /api/v1/catalog ",
                    "GET /api/v1/sources ",
                    "POST /api/v1/sources/check-registration ",
                    &partition_route,
                ] {
                    let (socket, _) = listener.accept().await.unwrap();
                    let (socket, line, request) = relay_request(socket, address).await;
                    assert!(line.starts_with(expected));
                    let (code, mut reply) = exchange(address, &request).await;
                    assert_eq!(code, 200);
                    if anomaly == "inventory offset" && expected == "GET /api/v1/sources " {
                        reply["sources"][0]["partitions"][0]["high_water"] = json!("0");
                    }
                    if anomaly == "partition cut" && expected == partition_route {
                        let latest = reply["published_commit"]
                            .as_str()
                            .unwrap()
                            .parse::<u64>()
                            .unwrap();
                        reply["published_commit"] = json!((latest + 1).to_string());
                    }
                    relay_reply(socket, code, &reply.to_string()).await;
                }
            });
            let retry = checked_import().await;
            assert!(!retry.status.success() && retry.stdout.is_empty());
            let stderr = String::from_utf8_lossy(&retry.stderr);
            assert!(
                stderr.contains(if anomaly == "partition cut" {
                    "IMPORT_CUT_CHANGED"
                } else {
                    "IMPORT_SOURCE_INCONSISTENT"
                }),
                "{stderr}"
            );
            moved.await.unwrap();
            assert_eq!(fs::read(&progress_path).unwrap(), saved_bytes);
        }
        fs::write(&path, original_session).unwrap();
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(roots.0.join(PROGRESS).join("progress.lock"))
            .unwrap();
        lock.try_lock().unwrap();
        let busy = run_import_inspection(&roots.0, SOURCE).await;
        assert!(!busy.status.success());
        assert!(String::from_utf8_lossy(&busy.stderr).contains("IMPORT_IN_USE"));
        let busy = checked_import().await;
        assert!(!busy.status.success() && busy.stdout.is_empty());
        assert!(String::from_utf8_lossy(&busy.stderr).contains("IMPORT_IN_USE"));
        drop(lock);
        let lock_path = roots.0.join(PROGRESS).join("progress.lock");
        let saved_lock = lock_path.with_extension("saved");
        fs::rename(&lock_path, &saved_lock).unwrap();
        let orphan = checked_import().await;
        assert!(!orphan.status.success() && orphan.stdout.is_empty());
        assert!(String::from_utf8_lossy(&orphan.stderr).contains("IMPORT_NEEDS_RECONCILIATION"));
        assert!(!lock_path.exists());
        assert_eq!(fs::read(&progress_path).unwrap(), saved_bytes);
        fs::rename(&saved_lock, &lock_path).unwrap();
        for field in ["instance_id", "write_epoch"] {
            let mut mismatched = saved.clone();
            mismatched["binding"][field] = json!("3b66b75b-2a7e-47a8-8b28-60db829740ff");
            let mismatched = mismatched.to_string();
            fs::write(&progress_path, &mismatched).unwrap();
            let refused = run_import_inspection(&roots.0, SOURCE).await;
            assert!(!refused.status.success());
            assert!(
                String::from_utf8_lossy(&refused.stderr).contains("IMPORT_NEEDS_RECONCILIATION")
            );
            assert_eq!(fs::read_to_string(&progress_path).unwrap(), mismatched);
            let refused = checked_import().await;
            assert!(!refused.status.success() && refused.stdout.is_empty());
            assert!(
                String::from_utf8_lossy(&refused.stderr).contains("IMPORT_NEEDS_RECONCILIATION")
            );
            assert_eq!(fs::read_to_string(&progress_path).unwrap(), mismatched);
        }
        fs::write(&progress_path, saved_bytes).unwrap();
        let handle = lease["handle"].as_str().unwrap();
        let original_cut = format!(
            "GET /api/v1/snapshot-handles/{handle}/export HTTP/1.0\r\nHost: {address}\r\n{auth}\r\n"
        );
        let (code, body) = exchange_text(address, &original_cut).await;
        assert_eq!(code, 200);
        let header: Value = serde_json::from_str(body.lines().next().unwrap()).unwrap();
        assert_eq!(
            (
                header["published_commit"].as_str(),
                header["total_rows"].as_str()
            ),
            (Some("2"), Some("0"))
        );
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        if resume_stopped {
            let finished = ingest(true).await.unwrap();
            assert!(
                finished.status.success(),
                "{}",
                String::from_utf8_lossy(&finished.stderr)
            );
        }

        let (address, auth, stop, server) = start_client_server(&roots).await;
        let applied = ingest(false).await.unwrap();
        assert!(
            applied.status.success(),
            "{}",
            String::from_utf8_lossy(&applied.stderr)
        );
        let position: Value = serde_json::from_slice(&applied.stdout).unwrap();
        assert_eq!(position["high_water"], "2");
        assert_eq!(position["published_commit"], "5");
        let synchronized = run_import_inspection(&roots.0, SOURCE).await;
        assert!(
            synchronized.status.success(),
            "{}",
            String::from_utf8_lossy(&synchronized.stderr)
        );
        let observed: Value = serde_json::from_slice(&synchronized.stdout).unwrap();
        assert_eq!(observed["state"], "synchronized");
        assert_eq!(observed["confirmed_offset"], "2");
        assert!(observed["pending_offset"].is_null());
        let replay = ingest(false).await.unwrap();
        assert!(
            replay.status.success(),
            "{}",
            String::from_utf8_lossy(&replay.stderr)
        );
        assert_eq!(replay.stdout, applied.stdout);
        let request =
            format!("GET /api/v1/views/{VIEW}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
        let (code, corrected) = exchange(address, &request).await;
        assert_eq!(code, 200);
        assert_eq!(corrected["rows"][0]["values"][1]["value"], "25");
        let progress_file = roots.0.join(PROGRESS).join("progress.json");
        let original_progress = fs::read(&progress_file).unwrap();
        let next = run_cli(
            &roots.0,
            &[
                "prepare-import",
                "--runtime-dir",
                "runtime",
                "--table",
                TABLE,
                "--source",
                SOURCE,
                "--format",
                format,
                "--mode",
                "versioned",
                "--input",
                "input",
                "--next-segment",
                "yes",
            ],
        )
        .await;
        assert!(!next.status.success() && next.stdout.is_empty());
        assert!(String::from_utf8_lossy(&next.stderr).contains("IMPORT_SERIES_REQUIRED"));
        assert_eq!(fs::read(&progress_file).unwrap(), original_progress);
        fs::write(roots.0.join("input"), input.replace("25", "26")).unwrap();
        let changed = ingest(false).await.unwrap();
        assert!(!changed.status.success());
        assert!(String::from_utf8_lossy(&changed.stderr).contains("IMPORT_NEEDS_RECONCILIATION"));
        assert_eq!(fs::read(&progress_file).unwrap(), original_progress);
        fs::write(roots.0.join("input"), input).unwrap();
        let mut changed_manifest = manifest.clone();
        changed_manifest["transaction_rows"] = json!([2]);
        fs::write(roots.0.join("source.json"), changed_manifest.to_string()).unwrap();
        let rebound = ingest(false).await.unwrap();
        assert!(!rebound.status.success());
        assert!(String::from_utf8_lossy(&rebound.stderr).contains("IMPORT_NEEDS_RECONCILIATION"));
        assert_eq!(fs::read(&progress_file).unwrap(), original_progress);
        fs::write(roots.0.join("source.json"), manifest.to_string()).unwrap();

        let migration = json!({
            "table_id":TABLE,"operation_id":"3b66b75b-2a7e-47a8-8b28-60db82974006","expected_schema_version":"1",
            "column":{"column_id":"3b66b75b-2a7e-47a8-8b28-60db82974007","name":"active","type":"bool","nullable":true},
        }).to_string();
        let request = format!(
            "POST /api/v1/catalog/migrations HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{migration}",
            migration.len()
        );
        let (code, body) = exchange(address, &request).await;
        assert_eq!(code, 200, "{body}");
        let stale = ingest(false).await.unwrap();
        assert!(!stale.status.success());
        assert!(String::from_utf8_lossy(&stale.stderr).contains("SCHEMA_VERSION_STALE"));
        let stale_check = checked_import().await;
        assert!(!stale_check.status.success() && stale_check.stdout.is_empty());
        assert!(String::from_utf8_lossy(&stale_check.stderr).contains("SCHEMA_VERSION_STALE"));
        assert_eq!(fs::read(progress_file).unwrap(), original_progress);
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn prepare_import_sizes_absolute_file_series_offsets_and_recovers() {
    use serde_json::json;

    let roots = Roots::new();
    let id = |number| format!("2fa2a0b6-94e3-47e4-a542-{number:012x}");
    let (table, key, qty, source) = (id(1), id(2), id(3), id(4));
    let (address, auth, stop, task) = start_client_server(&roots).await;
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"inventory","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"id","type":"int64","nullable":false},
            {"column_id":qty,"name":"quantity","type":"int64","nullable":false},
        ]},
    })).await;

    let event = |key: u64| {
        json!({"revision":"1","change":{"op":"upsert","row":[
            {"type":"int64","value":key.to_string()},{"type":"int64","value":"5"},
        ]}})
    };
    for (file, keys) in [
        ("first.ndjson", 10..18),
        ("second.ndjson", 20..24),
        ("empty.ndjson", 0..0),
    ] {
        let bytes = keys
            .map(|key| event(key).to_string() + "\n")
            .collect::<String>();
        fs::write(roots.0.join(file), bytes).unwrap();
    }
    let root = &roots.0;
    let source_id = source.as_str();
    let prepare = |file, rows, segment, previous| async move {
        let mut args = vec![
            "prepare-import",
            "--runtime-dir",
            "runtime",
            "--table-name",
            "inventory",
            "--source",
            source_id,
            "--format",
            "ndjson",
            "--mode",
            "versioned",
            "--input",
            file,
            "--batch-rows",
            rows,
        ];
        if segment == Some("next") {
            args.extend(["--next-segment", "yes"]);
        } else if let Some(segment) = segment {
            args.extend(["--segment", segment]);
        }
        if let Some(previous) = previous {
            args.extend(["--previous-offset", previous]);
        }
        run_cli(root, &args).await
    };
    let ingest = |file| async move {
        run_cli(
            root,
            &[
                "ingest-live-file",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "series.json",
                "--input",
                file,
            ],
        )
        .await
    };
    let write_manifest =
        |manifest: &Value| fs::write(roots.0.join("series.json"), manifest.to_string()).unwrap();
    let refused = |output: std::process::Output, code: &str| {
        assert!(!output.status.success() && output.stdout.is_empty());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(code), "{error}");
    };
    let first = submit_receipt(prepare("first.ndjson", "1", Some("1"), Some("0")).await);
    assert_eq!(first["format_version"], "2");
    assert_eq!(first["segment"], "1");
    assert_eq!(first["previous_offset"], "0");
    assert_eq!(first["table_id"], table);
    let v1 = prepare("first.ndjson", "1", None, None).await;
    let mut original = first.clone();
    let fields = original.as_object_mut().unwrap();
    fields.remove("segment");
    fields.remove("previous_offset");
    fields.insert("format_version".to_owned(), json!("1"));
    assert_eq!(v1.stdout, format!("{original}\n").into_bytes());
    refused(
        prepare("first.ndjson", "1", Some("next"), None).await,
        "IMPORT_PROGRESS_MISSING",
    );
    refused(
        prepare("first.ndjson", "1", Some("next"), Some("0")).await,
        "cannot be combined",
    );
    assert!(!roots.0.join("runtime/imports").exists());
    write_manifest(&first);
    assert_eq!(
        submit_receipt(ingest("first.ndjson").await)["high_water"],
        "8"
    );

    let explicit = prepare("second.ndjson", "2", Some("2"), Some("8")).await;
    let next = prepare("second.ndjson", "2", Some("next"), None).await;
    assert!(
        next.status.success(),
        "{}",
        String::from_utf8_lossy(&next.stderr)
    );
    assert_eq!(next.stdout, explicit.stdout);

    let session_path = roots.0.join("runtime/session.json");
    let live_session = fs::read(&session_path).unwrap();
    let progress_path = roots
        .0
        .join(format!("runtime/imports/{source}-0/series-progress.json"));
    let completed_progress = fs::read(&progress_path).unwrap();
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(progress_path.with_file_name("progress.lock"))
        .unwrap();
    lock.try_lock().unwrap();
    refused(
        prepare("second.ndjson", "2", Some("next"), None).await,
        "IMPORT_IN_USE",
    );
    drop(lock);
    for field in ["instance_id", "write_epoch", "manifest_sha256"] {
        let mut changed: Value = serde_json::from_slice(&completed_progress).unwrap();
        changed["cursor"]["binding"][field] = json!(if field == "manifest_sha256" {
            "f".repeat(64)
        } else {
            id(100)
        });
        let bytes = serde_json::to_vec(&changed).unwrap();
        fs::write(&progress_path, &bytes).unwrap();
        refused(
            prepare("second.ndjson", "2", Some("next"), None).await,
            "IMPORT_NEEDS_RECONCILIATION",
        );
        assert_eq!(fs::read(&progress_path).unwrap(), bytes);
    }
    fs::write(&progress_path, &completed_progress).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&live_session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let capacity = json!({"source_id":source,"epoch":"1","partition":0,"offset":"9",
        "events":[event(20),event(21)]})
    .to_string()
    .len();
    let source_path = format!("/api/v1/sources/{source}/partitions/0");
    let relay = tokio::spawn(async move {
        for path in ["/api/v1/status", "/api/v1/catalog", &source_path] {
            let (socket, _) = listener.accept().await.unwrap();
            let (socket, request, forwarded) = relay_request(socket, address).await;
            assert_eq!(request, format!("GET {path} HTTP/1.1\r\n"));
            let (code, mut reply) = exchange(address, &forwarded).await;
            if path == "/api/v1/status" {
                reply["limits"]["request_bytes"] = json!(capacity);
            }
            relay_reply(socket, code, &reply.to_string()).await;
        }
    });
    let second = submit_receipt(prepare("second.ndjson", "2", Some("next"), None).await);
    relay.await.unwrap();
    fs::write(&session_path, &live_session).unwrap();
    assert_eq!(fs::read(&progress_path).unwrap(), completed_progress);
    assert_eq!(second["segment"], "2");
    assert_eq!(second["previous_offset"], "8");
    assert_eq!(second["transaction_rows"], json!([2, 1, 1]));
    let wrong = submit_receipt(prepare("second.ndjson", "2", Some("2"), Some("7")).await);
    write_manifest(&wrong);
    refused(ingest("second.ndjson").await, "IMPORT_NEEDS_RECONCILIATION");

    write_manifest(&second);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let lost = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/source-batches ",
        true,
    ));
    let interrupted = ingest("second.ndjson").await;
    assert!(!interrupted.status.success());
    assert_eq!(lost.await.unwrap().unwrap()["receipt"]["offset"], "9");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    refused(
        prepare("empty.ndjson", "2", Some("next"), None).await,
        "IMPORT_SERIES_NOT_READY",
    );
    let second_receipt = submit_receipt(ingest("second.ndjson").await);
    assert_eq!(second_receipt["high_water"], "11");
    assert_eq!(
        submit_receipt(ingest("second.ndjson").await),
        second_receipt
    );

    let empty = submit_receipt(prepare("empty.ndjson", "2", Some("next"), None).await);
    assert_eq!(empty["segment"], "3");
    assert_eq!(empty["previous_offset"], "11");
    write_manifest(&empty);
    let finished = submit_receipt(ingest("empty.ndjson").await);
    assert_eq!(finished["high_water"], "11");
    assert_eq!(
        finished["published_commit"],
        second_receipt["published_commit"]
    );
    let next = submit_receipt(prepare("empty.ndjson", "2", Some("next"), None).await);
    assert_eq!(next["segment"], "4");
    assert_eq!(next["previous_offset"], "11");
    let last_offset = (u64::MAX - 1).to_string();
    let maximum =
        submit_receipt(prepare("second.ndjson", "4", Some("4"), Some(&last_offset)).await);
    assert_eq!(maximum["transaction_rows"], json!([4]));
    for invalid in [
        prepare("second.ndjson", "1", Some("4"), Some(&last_offset)).await,
        prepare("second.ndjson", "1", Some("4"), None).await,
        prepare("second.ndjson", "1", Some("1"), Some("8")).await,
    ] {
        assert!(!invalid.status.success() && invalid.stdout.is_empty());
    }
    let appended = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({"source_id":source,"epoch":"1","partition":0,"offset":"12",
            "events":[event(24)]}),
    )
    .await;
    assert_eq!(appended["receipt"]["offset"], "12");
    refused(
        prepare("empty.ndjson", "2", Some("next"), None).await,
        "IMPORT_NEEDS_RECONCILIATION",
    );
    catalog_fixture_post(
        address,
        &auth,
        "source-controls",
        json!({"source_id":source,"epoch":"1","partition":0,"sequence":"1",
            "expected_offset":"12","action":{"op":"end_partition"}}),
    )
    .await;
    refused(
        prepare("empty.ndjson", "2", Some("next"), None).await,
        "IMPORT_PARTITION_ENDED",
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_file_series_resumes_a_committed_second_segment_and_bounds_its_history() {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    const TABLE: &str = "8c2c31c0-6dd4-43fb-bf5e-2b203fb09001";
    const KEY: &str = "8c2c31c0-6dd4-43fb-bf5e-2b203fb09002";
    const VALUE: &str = "8c2c31c0-6dd4-43fb-bf5e-2b203fb09003";
    const VIEW: &str = "8c2c31c0-6dd4-43fb-bf5e-2b203fb09004";
    const SOURCE: &str = "8c2c31c0-6dd4-43fb-bf5e-2b203fb09005";
    let columns = json!([
        {"column_id":KEY,"name":"id","type":"int64","nullable":false},
        {"column_id":VALUE,"name":"quantity","type":"int64","nullable":false}
    ]);
    let roots = Roots::new();
    let install = |number, previous, input: &str| {
        fs::write(roots.0.join("segment.csv"), input).unwrap();
        fs::write(roots.0.join("series.json"), json!({
            "format_version":"2","segment":number,"previous_offset":previous,
            "source_id":SOURCE,"table_id":TABLE,"epoch":"1","partitions":1,"partition":0,
            "mode":"versioned","format":"csv","file_sha256":format!("{:x}", Sha256::digest(input)),
            "primary_key_column_id":KEY,"columns":columns,
        }).to_string()).unwrap();
    };
    let ingest = || {
        let root = roots.0.clone();
        tokio::task::spawn_blocking(move || {
            std::process::Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
                .current_dir(root)
                .args([
                    "ingest-live-file",
                    "--runtime-dir",
                    "runtime",
                    "--manifest",
                    "series.json",
                    "--input",
                    "segment.csv",
                ])
                .output()
                .unwrap()
        })
    };
    let succeeded = |output: std::process::Output| {
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    let refused = |output: std::process::Output| {
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("IMPORT_NEEDS_RECONCILIATION"));
    };
    let (address, auth, stop, server) = start_client_server(&roots).await;
    for (route, body) in [
        (
            "/catalog/tables",
            json!({"table_id":TABLE,"definition":{
                "name":"inventory","primary_key_column_id":KEY,"columns":columns,
            }}),
        ),
        (
            "/catalog/views",
            json!({"view_id":VIEW,"name":"stock","sql":"SELECT id, quantity FROM inventory"}),
        ),
    ] {
        let body = body.to_string();
        let request = format!(
            "POST /api/v1{route} HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let (code, reply) = exchange(address, &request).await;
        assert_eq!(code, 200, "{reply}");
    }
    let one = "op,revision,id,quantity\nupsert,1,11,10\n";
    let two = "op,revision,id,quantity\nupsert,2,11,25\nupsert,1,22,5\n";
    let three = "op,revision,id,quantity\ndelete,3,11,\n";
    install("1", "0", one);
    let manifest_path = roots.0.join("series.json");
    let mut multiple: Value = serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    multiple["partitions"] = json!(2);
    fs::write(&manifest_path, multiple.to_string()).unwrap();
    let unsupported = ingest().await.unwrap();
    assert!(
        !unsupported.status.success(),
        "reserved a multi-partition series"
    );
    assert!(String::from_utf8_lossy(&unsupported.stderr).contains("IMPORT_MANIFEST"));
    assert!(!roots.0.join("runtime/imports").exists());
    install("1", "0", one);
    assert_eq!(succeeded(ingest().await.unwrap())["high_water"], "1");
    install("3", "1", three);
    refused(ingest().await.unwrap());
    install("2", "0", two);
    refused(ingest().await.unwrap());
    install("2", "1", two);
    let path = roots.0.join("runtime/session.json");
    let session = fs::read(&path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&path, relayed.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/source-batches ",
        true,
    ));
    let lost = ingest().await.unwrap();
    assert!(!lost.status.success());
    assert!(String::from_utf8_lossy(&lost.stderr).contains("OUTCOME_UNKNOWN"));
    assert_eq!(relay.await.unwrap().unwrap()["receipt"]["offset"], "2");
    fs::write(&path, session).unwrap();
    let progress_path = roots
        .0
        .join(format!("runtime/imports/{SOURCE}-0/series-progress.json"));
    let at_loss = fs::read(&progress_path).unwrap();
    let after_loss = run_import_inspection(&roots.0, SOURCE).await;
    assert!(
        after_loss.status.success(),
        "{}",
        String::from_utf8_lossy(&after_loss.stderr)
    );
    let report: Value = serde_json::from_slice(&after_loss.stdout).unwrap();
    assert_eq!(report["state"], "committed_pending");
    assert_eq!(report["series"]["active_segment"], "2");
    assert_eq!(report["series"]["previous_offset"], "1");
    assert!(report["series"]["next_segment"].is_null());
    assert_eq!(fs::read(&progress_path).unwrap(), at_loss);
    let mut wrong_position: Value = serde_json::from_slice(&at_loss).unwrap();
    wrong_position["cursor"]["pending"]["request_sha256"] = json!("0".repeat(64));
    fs::write(&progress_path, wrong_position.to_string()).unwrap();
    let mismatch = run_import_inspection(&roots.0, SOURCE).await;
    assert!(!mismatch.status.success());
    assert!(String::from_utf8_lossy(&mismatch.stderr).contains("IMPORT_NEEDS_RECONCILIATION"));
    fs::write(&progress_path, at_loss).unwrap();
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();

    let (address, auth, stop, server) = start_client_server(&roots).await;
    install("2", "1", &two.replace("25", "26"));
    refused(ingest().await.unwrap());
    install("2", "1", two);
    let resumed = succeeded(ingest().await.unwrap());
    assert_eq!(resumed["high_water"], "3");
    assert_eq!(resumed["published_commit"], "6");
    install("3", "3", three);
    let applied = succeeded(ingest().await.unwrap());
    assert_eq!(applied["high_water"], "4");
    assert_eq!(applied["published_commit"], "7");
    assert_eq!(succeeded(ingest().await.unwrap()), applied);
    install("4", "4", "op,revision,id,quantity\n");
    let empty = succeeded(ingest().await.unwrap());
    assert_eq!(empty["segment"], "4");
    assert_eq!(empty["high_water"], "4");
    assert_eq!(empty["published_commit"], "7");
    assert_eq!(succeeded(ingest().await.unwrap()), empty);
    install("3", "3", three);
    refused(ingest().await.unwrap());

    let mut legacy: Value = serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    legacy["format_version"] = json!("1");
    legacy.as_object_mut().unwrap().remove("segment");
    legacy.as_object_mut().unwrap().remove("previous_offset");
    fs::write(&manifest_path, legacy.to_string()).unwrap();
    refused(ingest().await.unwrap());

    let idle_state = fs::read(&progress_path).unwrap();
    let progress: Value = serde_json::from_slice(&idle_state).unwrap();
    assert_eq!(progress["completed"]["segment"]["number"], "4");
    assert!(progress["active"].is_null());
    assert!(!progress_path.with_file_name("progress.json").exists());
    let idle = run_import_inspection(&roots.0, SOURCE).await;
    assert!(
        idle.status.success(),
        "{}",
        String::from_utf8_lossy(&idle.stderr)
    );
    let report: Value = serde_json::from_slice(&idle.stdout).unwrap();
    assert_eq!(report["state"], "synchronized");
    assert_eq!(report["series"]["completed_segment"], "4");
    assert_eq!(report["series"]["next_segment"], "5");
    assert_eq!(report["series"]["previous_offset"], "4");
    assert_eq!(fs::read(&progress_path).unwrap(), idle_state);
    let request =
        format!("GET /api/v1/views/{VIEW}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (status, result) = exchange(address, &request).await;
    assert_eq!(status, 200);
    assert_eq!(result["rows"].as_array().unwrap().len(), 1);
    assert_eq!(result["rows"][0]["values"][0]["value"], "22");
    assert_eq!(result["published_commit"], "7");
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn native_loopback_authenticates_before_routing_and_reports_current_run() {
    let roots = Roots::new();
    let bind = "127.0.0.1:0".parse().unwrap();
    let (mut old_bearer, mut old_run) = (String::new(), String::new());
    for _ in 0..2 {
        let server = Server::bind(bind, &roots.0.join("data"), &roots.0.join("runtime"))
            .await
            .unwrap();
        let address = server.local_addr();
        let session: Value =
            serde_json::from_slice(&fs::read(roots.0.join("runtime/session.json")).unwrap())
                .unwrap();
        let bearer = session["bearer_token"].as_str().unwrap();
        let run_id = session["run_id"].as_str().unwrap();
        assert_ne!(bearer, old_bearer);
        assert_ne!(run_id, old_run);
        let (stop, shutdown) = oneshot::channel();
        let server = tokio::spawn(server.run(async move {
            let _ = shutdown.await;
        }));
        let get = |path, extra| format!("GET {path} HTTP/1.1\r\nHost: {address}\r\n{extra}\r\n");
        let (status, health) = exchange(address, &get("/api/v1/health", "")).await;
        assert_eq!(status, 200);
        assert_eq!(health["alive"], true);
        assert!(health.get("instance_id").is_none());
        for path in [
            "/api/v1/ready",
            "/api/v1/status",
            "/api/v1/catalog",
            "/api/v1/views/33333333-3333-4333-8333-333333333333/snapshot",
            "/api/v1/views/33333333-3333-4333-8333-333333333333/plan",
            "/api/v1/producers/44444444-4444-4444-8444-444444444444/status",
            "/api/v1/events",
        ] {
            assert_eq!(exchange(address, &get(path, "")).await.0, 401, "{path}");
        }
        let diagnostics = format!(
            "POST /api/v1/diagnostics/export HTTP/1.1\r\nHost: {address}\r\nContent-Length: 0\r\n\r\n"
        );
        assert_eq!(exchange(address, &diagnostics).await.0, 401);
        let stale = format!("Authorization: Bearer {old_bearer}\r\n");
        if !old_bearer.is_empty() {
            assert_eq!(
                exchange(address, &get("/api/v1/status", &stale)).await.0,
                401
            );
        }
        let auth = format!("Authorization: Bearer {bearer}\r\n");
        wait_open(address, &auth).await;
        let (status, observed) = exchange(address, &get("/api/v1/status", &auth)).await;
        assert_eq!(status, 200);
        assert_eq!(observed["run_id"], run_id);
        assert_eq!(observed["published_commit"], "0");
        assert_eq!(
            observed["instance_id"],
            "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74"
        );
        assert_eq!(observed["api_major"], 1);
        let wrong_version = format!("{auth}X-RowVane-API-Major: 2\r\n");
        let (status, error) = exchange(address, &get("/api/v1/status", &wrong_version)).await;
        assert_eq!(status, 409);
        assert_eq!(error["error"]["code"], "INCOMPATIBLE_API");
        assert!(observed["request_id"].is_string());
        let wrong_origin = format!("{auth}Origin: http://127.0.0.1:1\r\n");
        assert_eq!(
            exchange(address, &get("/api/v1/status", &wrong_origin))
                .await
                .0,
            403
        );
        let request = format!(
            "GET /api/v1/status HTTP/1.1\r\nHost: localhost:{}\r\n{auth}\r\n",
            address.port()
        );
        assert_eq!(exchange(address, &request).await.0, 403);
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        old_bearer = bearer.into();
        old_run = run_id.into();
    }
}

#[tokio::test]
async fn invalid_bind_is_refused_before_filesystem_access() {
    let path = std::path::Path::new("/there-is-no-rowvane-data");
    for address in ["0.0.0.0:0", "[::]:0", "192.0.2.1:0", "[2001:db8::1]:0"] {
        let error = Server::bind(address.parse().unwrap(), path, path)
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{address}");
    }
}

#[tokio::test]
async fn durable_api_rejects_invalid_inputs_and_retains_one_receipt() {
    let roots = Roots::new();
    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let session: Value =
        serde_json::from_slice(&fs::read(roots.0.join("runtime/session.json")).unwrap()).unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(server.run(async move {
        let _ = shutdown.await;
    }));
    wait_open(address, &auth).await;
    let post = |path, body: &str, credential| {
        format!(
            "POST /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{credential}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    let get = |path| format!("GET /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let producer = "260e7ee4-bd42-4a8f-bd95-60690adda150";
    let registration =
        serde_json::json!({"producer_id":producer,"definition":{"label":"fixture"}}).to_string();
    assert_eq!(
        exchange(address, &post("producers", &registration, ""))
            .await
            .0,
        401
    );
    let (status, receipt) = exchange(address, &post("producers", &registration, &auth)).await;
    assert_eq!(status, 200);
    assert_eq!(receipt["commit_id"], "1");
    let producer_path = format!("producers/{producer}/status");
    let (status, body) = exchange(address, &get(&producer_path)).await;
    assert_eq!(status, 200);
    assert_eq!(body["high_water_sequence"], "0");
    assert_eq!(body["latest_receipt"], Value::Null);
    let body = format!(
        r#"{{"producer_id":"{producer}","sequence":"1","expected_commit":"1","mutations":[]}}"#
    );
    let fingerprint = "transactions/fingerprint";
    assert_eq!(
        exchange(address, &post(fingerprint, &body, "")).await.0,
        401
    );
    let (status, prepared) = exchange(address, &post(fingerprint, &body, &auth)).await;
    assert_eq!(status, 200, "{prepared}");
    assert_eq!(prepared["producer_id"], producer);
    assert_eq!(prepared["sequence"], "1");
    assert_eq!(prepared["published_commit"], "1");
    assert_eq!(prepared["request_sha256"].as_str().unwrap().len(), 64);
    let (_, unchanged) = exchange(address, &get(&producer_path)).await;
    assert_eq!(unchanged["published_commit"], "1");
    assert_eq!(unchanged["high_water_sequence"], "0");
    for invalid in [
        body.replace(r#""sequence":"1""#, r#""sequence":1"#),
        body.replace(r#""sequence":"1""#, r#""sequence":"1","sequence":"2""#),
    ] {
        assert_eq!(
            exchange(address, &post(fingerprint, &invalid, &auth))
                .await
                .0,
            400
        );
        assert_eq!(
            exchange(address, &post("transactions", &invalid, &auth))
                .await
                .0,
            400
        );
    }
    let too_large = format!(
        "POST /api/v1/transactions HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: 1048577\r\n\r\n"
    );
    assert_eq!(exchange(address, &too_large).await.0, 413);
    let chunked = format!(
        "POST /api/v1/diagnostics/export HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n{{\r\n1\r\n}}\r\n0\r\n\r\n"
    );
    let (status, diag) = exchange(address, &chunked).await;
    assert_eq!(status, 200);
    assert_eq!(diag["published_commit"], "1");
    let (status, first) = exchange(address, &post("transactions", &body, &auth)).await;
    assert_eq!(status, 200);
    assert_eq!(first["commit_id"], "2");
    assert_eq!(first["sequence"], "1");
    assert_eq!(first["replayed_receipt"], false);
    let (status, retry) = exchange(address, &post("transactions", &body, &auth)).await;
    assert_eq!(status, 200);
    assert_eq!(retry["commit_id"], "2");
    assert_eq!(retry["replayed_receipt"], true);
    let (status, current) = exchange(address, &get(&producer_path)).await;
    assert_eq!(status, 200);
    assert_eq!(current["published_commit"], "2");
    assert_eq!(current["high_water_sequence"], "1");
    assert_eq!(current["latest_receipt"]["commit"], "2");
    assert_eq!(current["latest_request_sha256"], prepared["request_sha256"]);

    let table = "baec8b1d-4fd5-450f-a8ee-b89d0c4306d1";
    let view = "baec8b1d-4fd5-450f-a8ee-b89d0c4306d2";
    let pk = "baec8b1d-4fd5-450f-a8ee-b89d0c4306d3";
    let payload = "baec8b1d-4fd5-450f-a8ee-b89d0c4306d4";
    let sentinel = "SYNTHETIC_DELETED_PAYLOAD_A10";
    use serde_json::json;
    for (path, request, commit) in [
        (
            "catalog/tables",
            json!({
                "table_id": table,
                "definition": { "name": "examples", "primary_key_column_id": pk, "columns": [
                    { "column_id": pk, "name": "id", "type": "int64", "nullable": false },
                    { "column_id": payload, "name": "payload", "type": "text", "nullable": false },
                ] },
            }),
            "3",
        ),
        (
            "catalog/views",
            json!({ "view_id": view, "name": "visible", "sql": "SELECT payload FROM examples" }),
            "4",
        ),
        (
            "transactions",
            json!({
                "producer_id": producer, "sequence": "2", "expected_commit": "4", "mutations": [{
                    "op": "insert", "table_id": table,
                    "row": [{ "type": "int64", "value": "1" }, { "type": "text", "value": sentinel }],
                }],
            }),
            "5",
        ),
    ] {
        let (status, result) = exchange(address, &post(path, &request.to_string(), &auth)).await;
        assert_eq!(status, 200);
        assert_eq!(result["published_commit"], commit);
    }
    let snapshot_path = format!("views/{view}/snapshot");
    let (status, before_delete) = exchange(address, &get(&snapshot_path)).await;
    assert_eq!(status, 200);
    assert_eq!(
        before_delete["rows"],
        json!([{
            "values": [{ "type": "text", "value": sentinel }], "multiplicity": "1",
        }])
    );
    let deletion = json!({
        "producer_id": producer, "sequence": "3", "expected_commit": "5",
        "mutations": [{ "op": "delete", "table_id": table, "key": { "type": "int64", "value": "1" } }],
    });
    let (status, deleted) =
        exchange(address, &post("transactions", &deletion.to_string(), &auth)).await;
    assert_eq!(status, 200);
    assert_eq!(deleted["published_commit"], "6");
    let (_, after_delete) = exchange(address, &get(&snapshot_path)).await;
    assert_eq!(after_delete["rows"], json!([]));
    let (status, redacted) = exchange(address, &post("diagnostics/export", "{}", &auth)).await;
    assert_eq!(status, 200);
    assert_eq!(redacted["published_commit"], "6");
    assert!(!redacted.to_string().contains(sentinel));
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    let store = EngineStore::open(roots.0.join("data"), StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), 6);
    assert_eq!(
        store
            .producer_status(&Id::new(producer).unwrap())
            .unwrap()
            .high_water_sequence,
        3
    );
}

#[tokio::test]
async fn snapshot_cursor_replays_only_new_durable_changes_and_preserves_wide_values() {
    let roots = Roots::new();
    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let session: Value =
        serde_json::from_slice(&fs::read(roots.0.join("runtime/session.json")).unwrap()).unwrap();
    let auth = format!(
        "Authorization: Bearer {}\r\n",
        session["bearer_token"].as_str().unwrap()
    );
    let (stop, shutdown) = oneshot::channel();
    let server = tokio::spawn(server.run(async move {
        let _ = shutdown.await;
    }));
    wait_open(address, &auth).await;
    let get = |path: &str| format!("GET /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let post = |path, body: Value| {
        let body = body.to_string();
        format!(
            "POST /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    let table = "b549dd7f-1abb-4afd-87ba-6fa6d1a9fc90";
    let pk = "6ed74b65-c495-401e-aa0d-cedd65b103b6";
    let view = "2d6f549d-f544-43bb-85a3-0cafbf928bb8";
    let producer = "260e7ee4-bd42-4a8f-bd95-60690adda150";
    use serde_json::json;
    for (path, body) in [
        (
            "catalog/tables",
            json!({"table_id":table,"definition":{"name":"items","primary_key_column_id":pk,"columns":[{"column_id":pk,"name":"id","type":"int64","nullable":false}]}}),
        ),
        (
            "catalog/views",
            json!({"view_id":view,"name":"totals","sql":"SELECT SUM(id) AS total FROM items"}),
        ),
        (
            "producers",
            json!({"producer_id":producer,"definition":{"label":"owned client"}}),
        ),
    ] {
        let (status, response) = exchange(address, &post(path, body)).await;
        assert_eq!(status, 200, "{response}");
    }
    let (status, first) = exchange(address, &get(&format!("views/{view}/snapshot"))).await;
    assert_eq!(status, 200);
    assert_eq!(first["published_commit"], "3");
    assert_eq!(first["event_cursor"]["sequence"], "3");
    let body = json!({"producer_id":producer,"sequence":"1","expected_commit":"3","mutations":[{"op":"insert","table_id":table,"row":[{"type":"int64","value":"9007199254740999"}]}]});
    let mut accepted_request = None;
    for _ in 0..2 {
        let (status, reply) = exchange(address, &post("transactions", body.clone())).await;
        assert_eq!(status, 200, "{reply}");
        assert_eq!(reply["commit_id"], "4");
        if reply["replayed_receipt"] == false {
            accepted_request = reply["request_id"].as_str().map(str::to_owned);
        }
    }
    let (status, second) = exchange(address, &get(&format!("views/{view}/snapshot"))).await;
    assert_eq!(status, 200);
    assert_eq!(second["published_commit"], "4");
    assert_eq!(second["event_cursor"]["sequence"], "4");
    assert_eq!(
        second["rows"],
        json!([{"values":[{"type":"int128","value":"9007199254740999"}],"multiplicity":"1"}])
    );
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    oracle.set_timeout(std::time::Duration::from_secs(5));
    let independent=oracle.exchange(&json!({
        "tables":[{"id":table,"name":"items","schema":{"columns":[{"name":"id","data_type":"int64","nullable":false}],"primary_key":0},
        "rows":[[{"type":"int64","value":"9007199254740999"}]]}],
        "queries":[{"id":"result","sql":"SELECT SUM(id) AS total FROM items","types":["int128"]}],
    })).unwrap();
    assert_eq!(independent["outcome"], "ok", "{independent}");
    assert_eq!(second["rows"], independent["results"][0]["rows"]);
    let run = first["event_cursor"]["run_id"].as_str().unwrap();
    let stale = "30be0679-429d-4008-871f-a04271274c28";
    assert_eq!(
        exchange(address, &get(&format!("events?run_id={stale}&after=3")))
            .await
            .1["error"]["code"],
        "RESNAPSHOT_REQUIRED"
    );
    let stream_event = |after| async move {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream
            .write_all(get(&format!("events?run_id={run}&after={after}")).as_bytes())
            .await
            .unwrap();
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("HTTP/1.1 200 "));
        while line != "\r\n" {
            line.clear();
            assert!(stream.read_line(&mut line).await.unwrap() > 0);
        }
        line.clear();
        stream.read_line(&mut line).await.unwrap();
        assert!(usize::from_str_radix(line.trim(), 16).unwrap() > 0);
        line.clear();
        stream.read_line(&mut line).await.unwrap();
        serde_json::from_str::<Value>(&line).unwrap()
    };
    let doc = timeout(std::time::Duration::from_secs(5), stream_event(3))
        .await
        .unwrap();
    assert_eq!(doc["event_sequence"], "4");
    let trace = &doc["trace"];
    assert_eq!(trace["schema_version"], "1");
    assert_eq!(trace["build_version"], env!("CARGO_PKG_VERSION"));
    let build_sha = trace["build_sha256"]
        .as_str()
        .expect("running test host executable digest");
    assert_eq!(build_sha.len(), 64);
    assert!(
        build_sha
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    );
    use sha2::{Digest, Sha256};
    let host = fs::read(std::env::current_exe().unwrap()).unwrap();
    assert_eq!(build_sha, format!("{:x}", Sha256::digest(host)));
    assert_eq!(trace["request_id"], accepted_request.unwrap());
    assert_eq!(trace["operation_count"], "1");
    assert_eq!(trace["changed_key_count"], "1");
    assert!(
        trace["work_units"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 0
    );
    let synchronized: u64 = trace["synchronized_elapsed_us"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let published: u64 = trace["published_elapsed_us"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(synchronized <= published);
    assert_eq!(doc["commit_id"], "4");
    assert_eq!(doc["run_id"], run);

    let loaded = "2d6f549d-f544-43bb-85a3-0cafbf928bb9";
    let (status, preview) = exchange(
        address,
        &post("queries/validate", json!({"sql":"SELECT id FROM items"})),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(preview["published_commit"], "4");
    assert_eq!(
        preview["build_preview"]["inputs"],
        json!([{"table_id":table,"rows":"1"}])
    );
    assert_eq!(preview["build_preview"]["candidate_rows_upper_bound"], "1");
    assert!(
        preview["build_preview"]["max_work"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 0
    );
    let build = json!({
        "view_id": loaded, "operation_id": "2d6f549d-f544-43bb-85a3-0cafbf928bc0",
        "name": "loaded", "sql": "SELECT id FROM items", "expected_commit": "4",
    });
    let unauthenticated = post("catalog/view-builds", build.clone()).replace(&auth, "");
    assert_eq!(exchange(address, &unauthenticated).await.0, 401);
    let mut missing_cut = build.clone();
    missing_cut
        .as_object_mut()
        .unwrap()
        .remove("expected_commit");
    assert_eq!(
        exchange(address, &post("catalog/view-builds", missing_cut))
            .await
            .0,
        400
    );
    let (status, created) = exchange(address, &post("catalog/view-builds", build.clone())).await;
    assert_eq!(status, 200, "{created}");
    assert_eq!(created["commit_id"], "5");
    assert_eq!(created["generation"], "1");
    let loaded_path = format!("views/{loaded}/snapshot");
    let (_, projected) = exchange(address, &get(&loaded_path)).await;
    assert_eq!(
        projected["rows"],
        json!([{"values":[{"type":"int64","value":"9007199254740999"}],"multiplicity":"1"}])
    );

    let replacement = json!({
        "view_id": loaded, "operation_id": "2d6f549d-f544-43bb-85a3-0cafbf928bc1",
        "expected_generation": "1", "sql": "SELECT COUNT(*) AS n FROM items",
        "expected_commit": "5",
    });
    let (status, replaced) = exchange(
        address,
        &post("catalog/view-replacements", replacement.clone()),
    )
    .await;
    assert_eq!(status, 200, "{replaced}");
    assert_eq!(replaced["commit_id"], "6");
    assert_eq!(replaced["generation"], "2");
    assert_eq!(replaced["operation_id"], replacement["operation_id"]);
    for (path, body, commit) in [
        ("catalog/view-builds", build, "5"),
        ("catalog/view-replacements", replacement.clone(), "6"),
    ] {
        let (status, replayed) = exchange(address, &post(path, body)).await;
        assert_eq!(status, 200);
        assert_eq!(replayed["commit_id"], commit);
        assert_eq!(replayed["published_commit"], "6");
        assert_eq!(replayed["replayed_receipt"], true);
    }
    let mut changed = replacement.clone();
    changed["sql"] = json!("SELECT id FROM items");
    let (status, conflict) = exchange(address, &post("catalog/view-replacements", changed)).await;
    assert_eq!(status, 409);
    assert_eq!(conflict["error"]["code"], "IDEMPOTENCY_CONFLICT");
    let mut stale = replacement;
    stale["expected_commit"] = Value::Null;
    stale["operation_id"] = json!("2d6f549d-f544-43bb-85a3-0cafbf928bc2");
    let (status, rejected) = exchange(address, &post("catalog/view-replacements", stale)).await;
    assert_eq!(status, 409);
    assert_eq!(rejected["error"]["code"], "VIEW_GENERATION_STALE");
    let (_, final_snapshot) = exchange(address, &get(&loaded_path)).await;
    assert_eq!(final_snapshot["published_commit"], "6");
    assert_eq!(final_snapshot["generation"], "2");
    assert_eq!(final_snapshot["columns"][0]["name"], "n");
    assert_eq!(
        final_snapshot["rows"],
        json!([{"values":[{"type":"int128","value":"1"}],"multiplicity":"1"}])
    );
    assert_eq!(final_snapshot["event_cursor"]["sequence"], "6");
    let (_, plan) = exchange(address, &get(&format!("views/{loaded}/plan"))).await;
    assert_eq!(plan["generation"], "2");
    let (_, catalog) = exchange(address, &get("catalog")).await;
    assert!(catalog["views"].as_array().unwrap().contains(&json!({
        "view_id": loaded, "name": "loaded", "sql": "SELECT COUNT(*) AS n FROM items", "generation": "2",
        "bound_table_ids": [table],
    })));
    let changed = timeout(std::time::Duration::from_secs(5), stream_event(5))
        .await
        .unwrap();
    assert_eq!(changed["event_sequence"], "6");
    assert_eq!(changed["kind"], "generation_changed");
    assert_eq!(changed["code"], "GENERATION_CHANGED");
    assert_eq!(changed["view_id"], loaded);
    assert_eq!(changed["view_generation"], "2");
    let labels = "2d6f549d-f544-43bb-85a3-0cafbf928bc3";
    let label_key = "2d6f549d-f544-43bb-85a3-0cafbf928bc4";
    let (status, reply) = exchange(
        address,
        &post(
            "catalog/tables",
            json!({
                "table_id": labels,
                "definition":{
                    "name":"labels",
                    "primary_key_column_id":label_key,
                    "columns":[{"column_id":label_key,"name":"id","type":"int64","nullable":false}]
                }
            }),
        ),
    )
    .await;
    assert_eq!(status, 200, "{reply}");
    for (keyword, upper_bound) in [("INNER JOIN", "0"), ("LEFT JOIN", "1")] {
        let sql = format!("SELECT i.id FROM items i {keyword} labels l ON i.id=l.id");
        let (status, preview) =
            exchange(address, &post("queries/validate", json!({"sql":sql}))).await;
        assert_eq!(status, 200, "{preview}");
        assert_eq!(
            preview["build_preview"]["candidate_rows_upper_bound"],
            upper_bound
        );
        assert_eq!(
            preview["build_preview"]["inputs"],
            json!([
                {"table_id":table,"rows":"1"}, {"table_id":labels,"rows":"0"},
            ])
        );
    }
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}
