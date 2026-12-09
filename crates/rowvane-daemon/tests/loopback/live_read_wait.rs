use super::*;
use serde_json::json;
use std::{path::Path, process::Output, time::Duration};

const INSTANCE: &str = "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74";
const PRODUCER: &str = "3ea31a83-fd76-4a67-b1c2-1b3a871813a1";
const WATCH_TABLE: &str = "3ea31a83-fd76-4a67-b1c2-1b3a871813a7";
const WATCH_KEY: &str = "3ea31a83-fd76-4a67-b1c2-1b3a871813a8";
const WATCH_VIEW: &str = "3ea31a83-fd76-4a67-b1c2-1b3a871813a9";

fn private_runtime(root: &Path, name: &str) -> PathBuf {
    let path = root.join(name);
    fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
    path
}

fn publish_session(source: &Path, target: &Path, document: &Value) {
    let next = target.join("next");
    fs::copy(source, &next).unwrap();
    fs::write(&next, document.to_string()).unwrap();
    fs::rename(next, target.join("session.json")).unwrap();
}

fn redirected_session(path: &Path, listener: &tokio::net::TcpListener) -> Value {
    let mut selected: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    selected["address"] = json!(listener.local_addr().unwrap().to_string());
    selected
}

fn refused(output: Output, code: &str) {
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && output.stdout.is_empty() && error.contains(code),
        "{error}"
    );
}

async fn receive_status(
    listener: &tokio::net::TcpListener,
    address: SocketAddr,
) -> (TcpStream, Value) {
    let (stream, _) = listener.accept().await.unwrap();
    let (stream, request, forwarded) = relay_request(stream, address).await;
    assert_eq!(request, "GET /api/v1/status HTTP/1.1\r\n");
    let (code, reply) = exchange(address, &forwarded).await;
    assert_eq!(code, 200);
    (stream, reply)
}

async fn publish_change(address: SocketAddr, auth: &str) -> Value {
    catalog_fixture_post(
        address,
        auth,
        "producers",
        json!({
            "producer_id":PRODUCER,"definition":{"label":"read cut fixture"},
        }),
    )
    .await
}

async fn create_watch_table(address: SocketAddr, auth: &str) {
    catalog_fixture_post(address, auth, "catalog/tables", json!({
        "table_id":WATCH_TABLE,"definition":{"name":"items","primary_key_column_id":WATCH_KEY,"columns":[
            {"column_id":WATCH_KEY,"name":"id","type":"int64","nullable":false}
        ]},
    })).await;
}

async fn create_watch_view(address: SocketAddr, auth: &str) -> Value {
    catalog_fixture_post(
        address,
        auth,
        "catalog/views",
        json!({
            "view_id":WATCH_VIEW,"name":"Received items","sql":"SELECT id FROM items",
        }),
    )
    .await
}

fn building(reply: &mut Value) {
    reply["view_build"] = json!({
        "operation_id":"3ea31a83-fd76-4a67-b1c2-1b3a871813a2",
        "view_id":"3ea31a83-fd76-4a67-b1c2-1b3a871813a3",
        "phase":"building",
    });
}

#[tokio::test]
async fn live_read_wait_rejects_ambiguous_or_invalid_startup_options() {
    let roots = Roots::new();
    let original_entries = fs::read_dir(&roots.0).unwrap().count();
    for (args, message) in [
        (
            &[
                "status",
                "--runtime-dir",
                "unused",
                "--wait-ready",
                "2",
                "--wait-readable",
                "2",
            ][..],
            "choose --wait-ready",
        ),
        (
            &[
                "status",
                "--runtime-dir",
                "unused",
                "--wait-readable",
                "2",
                "--require-ready",
                "yes",
            ][..],
            "choose --require-ready",
        ),
        (
            &["status", "--data-dir", "unused", "--min-commit", "0"][..],
            "--runtime-dir",
        ),
        (
            &["status", "--data-dir", "unused", "--wait-readable", "2"][..],
            "--runtime-dir",
        ),
        (
            &["status", "--runtime-dir", "unused", "--min-commit", "00"][..],
            "--min-commit",
        ),
        (
            &[
                "status",
                "--runtime-dir",
                "unused",
                "--min-commit",
                "18446744073709551616",
            ][..],
            "--min-commit",
        ),
        (
            &["status", "--runtime-dir", "unused", "--wait-readable", "0"][..],
            "--wait-readable",
        ),
    ] {
        refused(run_cli(&roots.0, args).await, message);
    }
    assert_eq!(fs::read_dir(&roots.0).unwrap().count(), original_entries);
}

#[tokio::test]
async fn live_read_wait_uses_one_published_cut_after_the_session_appears_and_the_minimum_is_reached()
 {
    let roots = Roots::new();
    let root = &roots.0;
    let runtime = private_runtime(root, "reader");
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let status_path = root.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let selected = redirected_session(&status_path, &listener);
    let waiter_root = root.clone();
    let waiter = tokio::spawn(async move {
        run_cli(
            &waiter_root,
            &[
                "status",
                "--runtime-dir",
                "reader",
                "--wait-readable",
                "5",
                "--expect-instance",
                INSTANCE,
                "--min-commit",
                "1",
            ],
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(125)).await;
    assert!(!waiter.is_finished());
    assert_eq!(fs::read_dir(&runtime).unwrap().count(), 0);
    publish_session(&status_path, &runtime, &selected);
    let (observed_earlier, earlier) = oneshot::channel();
    let (published, proceed) = oneshot::channel();
    let relay = tokio::spawn(async move {
        timeout(Duration::from_secs(5), async {
            let (stream, _) = receive_status(&listener, address).await;
            relay_reply(stream, 503, r#"{"error":{"code":"NOT_READY"}}"#).await;
            let (stream, reply) = receive_status(&listener, address).await;
            assert_eq!(reply["published_commit"], "0");
            relay_reply(stream, 200, &reply.to_string()).await;
            observed_earlier.send(()).unwrap();
            proceed.await.unwrap();
            let (stream, mut reply) = receive_status(&listener, address).await;
            assert_eq!(reply["published_commit"], "1");
            building(&mut reply);
            relay_reply(stream, 200, &reply.to_string()).await;
        })
        .await
        .unwrap();
    });
    timeout(Duration::from_secs(5), earlier)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !waiter.is_finished(),
        "the earlier cut was below the minimum"
    );
    let published_change = publish_change(address, &auth).await;
    published.send(()).unwrap();
    let result = submit_receipt(
        timeout(Duration::from_secs(5), waiter)
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        result["published_commit"],
        published_change["published_commit"]
    );
    assert_eq!(result["instance_id"], INSTANCE);
    assert_eq!(result["run_id"], selected["run_id"]);
    assert_eq!(result["readable"], true);
    assert_eq!(result["ready"], false);
    assert_eq!(result["view_build"]["phase"], "building");
    assert_eq!(fs::read_dir(&runtime).unwrap().count(), 1);
    relay.await.unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_read_wait_ignores_a_late_candidate_from_a_retired_session() {
    wait_across_session_replacement(200).await;
}

#[tokio::test]
async fn live_read_wait_ignores_a_late_terminal_error_from_a_retired_session() {
    wait_across_session_replacement(429).await;
}

async fn wait_across_session_replacement(retired_status: u16) {
    let roots = Roots::new();
    let root = &roots.0;
    let runtime = private_runtime(root, "reader");
    let (address, _, stop, task) = start_client_server(&roots).await;
    let status_path = root.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let selected = redirected_session(&status_path, &listener);
    publish_session(&status_path, &runtime, &selected);
    let (parked, observed_parked) = oneshot::channel();
    let (restarted, after_restart) = oneshot::channel();
    let relay = tokio::spawn(async move {
        timeout(Duration::from_secs(5), async {
            let (stream, early) = receive_status(&listener, address).await;
            relay_reply(stream, 200, &early.to_string()).await;
            let (stream, mut held) = receive_status(&listener, address).await;
            held["published_commit"] = json!("999");
            parked.send(()).unwrap();
            after_restart.await.unwrap();
            let response = if retired_status == 200 {
                held.to_string()
            } else {
                json!({"error":{"code":"OVERLOADED","message":"retired-session fixture"}})
                    .to_string()
            };
            relay_reply(stream, retired_status, &response).await;
        })
        .await
        .unwrap();
    });
    let waiter_root = root.clone();
    let waiter = tokio::spawn(async move {
        run_cli(
            &waiter_root,
            &[
                "status",
                "--runtime-dir",
                "reader",
                "--wait-readable",
                "5",
                "--expect-instance",
                INSTANCE,
                "--min-commit",
                "1",
            ],
        )
        .await
    });
    timeout(Duration::from_secs(5), observed_parked)
        .await
        .unwrap()
        .unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let actual = publish_change(address, &auth).await;
    let current: Value = serde_json::from_slice(&fs::read(&status_path).unwrap()).unwrap();
    assert_ne!(current["run_id"], selected["run_id"]);
    publish_session(&status_path, &runtime, &current);
    restarted.send(()).unwrap();
    let result = submit_receipt(
        timeout(Duration::from_secs(5), waiter)
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(result["run_id"], current["run_id"]);
    assert_eq!(result["published_commit"], actual["published_commit"]);
    relay.await.unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_read_wait_rejects_a_regression_on_the_current_session() {
    let roots = Roots::new();
    let root = &roots.0;
    let runtime = private_runtime(root, "reader");
    let (address, _, stop, task) = start_client_server(&roots).await;
    let status_path = root.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    publish_session(
        &status_path,
        &runtime,
        &redirected_session(&status_path, &listener),
    );
    let relay = tokio::spawn(async move {
        for cut in ["5", "4"] {
            let (stream, mut reply) = receive_status(&listener, address).await;
            reply["published_commit"] = json!(cut);
            relay_reply(stream, 200, &reply.to_string()).await;
        }
    });
    refused(
        run_cli(
            root,
            &[
                "status",
                "--runtime-dir",
                "reader",
                "--wait-readable",
                "3",
                "--min-commit",
                "6",
            ],
        )
        .await,
        "WORKSPACE_CHANGED",
    );
    relay.await.unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_read_wait_has_an_overall_deadline_and_explicit_fence_errors() {
    let roots = Roots::new();
    let root = &roots.0;
    let runtime = private_runtime(root, "reader");
    let (address, _, stop, task) = start_client_server(&roots).await;
    refused(
        run_cli(
            root,
            &[
                "status",
                "--runtime-dir",
                "runtime",
                "--expect-instance",
                "3ea31a83-fd76-4a67-b1c2-1b3a871813a6",
            ],
        )
        .await,
        "WORKSPACE_INSTANCE_MISMATCH",
    );
    refused(
        run_cli(
            root,
            &["status", "--runtime-dir", "runtime", "--min-commit", "1"],
        )
        .await,
        "WORKSPACE_COMMIT_BEFORE_MINIMUM",
    );
    refused(
        run_cli(
            root,
            &[
                "status",
                "--runtime-dir",
                "runtime",
                "--wait-readable",
                "2",
                "--expect-instance",
                "3ea31a83-fd76-4a67-b1c2-1b3a871813a6",
            ],
        )
        .await,
        "WORKSPACE_INSTANCE_MISMATCH",
    );
    let status_path = root.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    publish_session(
        &status_path,
        &runtime,
        &redirected_session(&status_path, &listener),
    );
    let held = tokio::spawn(async move {
        let (stream, _) = receive_status(&listener, address).await;
        let mut stream = stream;
        let mut byte = [0];
        assert_eq!(
            timeout(Duration::from_secs(4), stream.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    });
    let output = timeout(
        Duration::from_secs(4),
        run_cli(
            root,
            &["status", "--runtime-dir", "reader", "--wait-readable", "1"],
        ),
    )
    .await
    .unwrap();
    refused(output, "WORKSPACE_READABLE_TIMEOUT");
    held.await.unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_read_wait_prints_the_first_watched_view_only_after_its_creation_cut() {
    let roots = Roots::new();
    let root = &roots.0;
    let runtime = private_runtime(root, "reader");
    let root_for_watch = root.clone();
    let watch = tokio::spawn(async move {
        run_cli(
            &root_for_watch,
            &[
                "watch-view",
                "--runtime-dir",
                "reader",
                "--view-name",
                "Received items",
                "--wait-readable",
                "5",
                "--expect-instance",
                INSTANCE,
                "--min-commit",
                "2",
                "--expect-generation",
                "1",
                "--count",
                "1",
            ],
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(125)).await;
    assert!(
        !watch.is_finished(),
        "the watcher exited before a session was present"
    );
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let status_path = root.join("runtime/session.json");
    let current: Value = serde_json::from_slice(&fs::read(&status_path).unwrap()).unwrap();
    publish_session(&status_path, &runtime, &current);
    create_watch_table(address, &auth).await;
    assert!(
        !watch.is_finished(),
        "the watcher reached a cut without its saved view"
    );
    let created = create_watch_view(address, &auth).await;
    let result = submit_receipt(
        timeout(Duration::from_secs(5), watch)
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(result["published_commit"], created["published_commit"]);
    assert_eq!(result["instance_id"], INSTANCE);
    assert_eq!(result["view_id"], WATCH_VIEW);
    assert_eq!(result["generation"], "1");
    assert_eq!(result["total_rows"], "0");
    assert_eq!(fs::read_dir(&runtime).unwrap().count(), 1);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_read_wait_does_not_emit_a_watched_frame_from_a_retired_session() {
    let roots = Roots::new();
    let root = &roots.0;
    let runtime = private_runtime(root, "reader");
    let (address, auth, stop, task) = start_client_server(&roots).await;
    create_watch_table(address, &auth).await;
    create_watch_view(address, &auth).await;
    let status_path = root.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    publish_session(
        &status_path,
        &runtime,
        &redirected_session(&status_path, &listener),
    );
    let relay = tokio::spawn(async move {
        timeout(Duration::from_secs(5), async {
            let (stream, status) = receive_status(&listener, address).await;
            relay_reply(stream, 200, &status.to_string()).await;
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, request, forwarded) = relay_request(stream, address).await;
                let (code, response) = exchange_text(address, &forwarded).await;
                assert_eq!(code, 200);
                let summary = request.contains("/summary/");
                if summary {
                    let original = fs::read(&status_path).unwrap();
                    let current: Value = serde_json::from_slice(&original).unwrap();
                    publish_session(&status_path, &runtime, &current);
                }
                relay_reply(stream, code, &response).await;
                if summary {
                    break;
                }
            }
        })
        .await
        .unwrap();
    });
    refused(
        timeout(
            Duration::from_secs(5),
            run_cli(
                root,
                &[
                    "watch-view",
                    "--runtime-dir",
                    "reader",
                    "--view",
                    WATCH_VIEW,
                    "--wait-readable",
                    "3",
                    "--expect-instance",
                    INSTANCE,
                    "--count",
                    "1",
                ],
            ),
        )
        .await
        .unwrap(),
        "WORKSPACE_CHANGED",
    );
    relay.await.unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_read_wait_keeps_reading_available_when_the_writer_is_faulted() {
    let roots = Roots::new();
    let root = &roots.0;
    let runtime = private_runtime(root, "reader");
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let actual = publish_change(address, &auth).await;
    let status_path = root.join("runtime/session.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    publish_session(
        &status_path,
        &runtime,
        &redirected_session(&status_path, &listener),
    );
    let relay = tokio::spawn(async move {
        for _ in 0..2 {
            let (stream, mut status) = receive_status(&listener, address).await;
            status["lifecycle"] = json!("faulted");
            relay_reply(stream, 200, &status.to_string()).await;
        }
    });
    let report = submit_receipt(
        run_cli(
            root,
            &[
                "status",
                "--runtime-dir",
                "reader",
                "--wait-readable",
                "3",
                "--min-commit",
                "1",
            ],
        )
        .await,
    );
    assert_eq!(report["lifecycle"], "faulted");
    assert_eq!(report["readable"], true);
    assert_eq!(report["ready"], false);
    assert_eq!(report["published_commit"], actual["published_commit"]);
    refused(
        run_cli(
            root,
            &["status", "--runtime-dir", "reader", "--wait-ready", "3"],
        )
        .await,
        "WORKSPACE_NOT_READY",
    );
    relay.await.unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
