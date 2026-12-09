use super::*;
use std::{collections::BTreeMap, path::Path};

const ROUTE: &str = "/api/v1/diagnostics/live";

async fn doctor(root: &Path) -> std::process::Output {
    run_cli(root, &["doctor", "--runtime-dir", "runtime"]).await
}

fn wal_bytes(data: &Path) -> BTreeMap<std::ffi::OsString, Vec<u8>> {
    fs::read_dir(data.join("wal"))
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.file_name(), fs::read(entry.path()).unwrap())
        })
        .collect()
}

#[tokio::test]
async fn live_doctor_reports_authenticated_workspace_readiness_and_disk_without_writes() {
    let roots = Roots::new();
    let root = &roots.0;
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    submit_receipt(run_client(root, "register-client", false).await);
    let written = submit_receipt(run_submit(root, true).await);
    let before = wal_bytes(&root.join("data"));
    assert!(!before.is_empty());
    let (code, _) = exchange(
        address,
        &format!("GET {ROUTE} HTTP/1.1\r\nHost: {address}\r\n\r\n"),
    )
    .await;
    assert_eq!(code, 401);
    let (code, api) = exchange(
        address,
        &format!("GET {ROUTE} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n"),
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(
        api["workspace"]["published_commit"],
        written["receipt"]["commit"]
    );

    let result = doctor(root).await;
    let text = String::from_utf8(result.stdout.clone()).unwrap();
    let session: Value =
        serde_json::from_slice(&fs::read(root.join("runtime/session.json")).unwrap()).unwrap();
    assert!(!text.contains(root.to_str().unwrap()));
    assert!(!text.contains(session["bearer_token"].as_str().unwrap()));
    let diagnosis = submit_receipt(result);
    assert_eq!(diagnosis["api_major"], 1);
    assert_eq!(diagnosis["run_id"], session["run_id"]);
    assert_eq!(diagnosis["lifecycle"], "ready");
    assert_eq!(diagnosis["readable"], true);
    assert_eq!(diagnosis["write_ready"], true);
    assert_eq!(
        diagnosis["workspace"]["instance_id"],
        written["instance_id"]
    );
    assert_eq!(
        diagnosis["workspace"]["published_commit"],
        written["receipt"]["commit"]
    );
    assert_eq!(diagnosis["gateway"]["configured"], false);
    assert!(diagnosis["checks"]["platform"]["code"].is_string());
    assert!(
        diagnosis["checks"]["disk"]["available_bytes"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 0
    );
    assert!(
        diagnosis["checks"]["disk"]["reserve_bytes"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            >= 134_217_728
    );
    for field in ["bind", "key", "locks"] {
        assert!(diagnosis["checks"].get(field).is_none());
    }
    assert_eq!(wal_bytes(&root.join("data")), before);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_doctor_refuses_a_response_held_across_session_change() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, _, stop, task) = start_client_server(&roots).await;
    let replacement = Roots::new();
    let (_, _, stop_replacement, replacement_task) = start_client_server(&replacement).await;
    let replacement_session = fs::read(replacement.0.join("runtime/session.json")).unwrap();
    let path = root.join("runtime/session.json");
    let original = fs::read(&path).unwrap();
    let mut redirected: Value = serde_json::from_slice(&original).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    redirected["address"] = serde_json::json!(listener.local_addr().unwrap().to_string());
    fs::write(&path, redirected.to_string()).unwrap();
    let reply = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, first, request) = relay_request(stream, address).await;
        assert_eq!(first, format!("GET {ROUTE} HTTP/1.1\r\n"));
        let (code, response) = exchange_text(address, &request).await;
        assert_eq!(code, 200);
        fs::write(&path, replacement_session).unwrap();
        relay_reply(stream, code, &response).await;
    });
    let refused = doctor(root).await;
    reply.await.unwrap();
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("WORKSPACE_CHANGED"));
    fs::write(root.join("runtime/session.json"), original).unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    stop_replacement.send(()).unwrap();
    replacement_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_doctor_observes_a_guarded_restore_without_probing_its_writer_locks() {
    let roots = Roots::new();
    let root = &roots.0;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("gateway"))
        .unwrap();
    let serve = async |data: &str, gateway: &str| {
        let server = Server::bind_gateway(
            "127.0.0.1:0".parse().unwrap(),
            &root.join(data),
            &root.join("runtime"),
            &root.join(gateway),
        )
        .await
        .unwrap();
        start_submit_server(server, root).await
    };
    let (_, _, stop, task) = serve("data", "gateway").await;
    let original = submit_receipt(doctor(root).await);
    assert_eq!(original["gateway"]["health"], "ready");
    assert_eq!(original["write_ready"], true);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    submit_receipt(
        run_cli(
            root,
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
            root,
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
    let (_, _, stop, task) = serve("restored/engine", "restored/gateway").await;
    let before = wal_bytes(&root.join("restored/engine"));
    let guarded = submit_receipt(doctor(root).await);
    assert_eq!(guarded["lifecycle"], "reconciliation_required");
    assert_eq!(guarded["readable"], true);
    assert_eq!(guarded["write_ready"], false);
    assert_eq!(guarded["gateway"]["configured"], true);
    assert_eq!(guarded["gateway"]["health"], "reconciliation_required");
    assert_eq!(guarded["workspace"], original["workspace"]);
    assert_ne!(guarded["run_id"], original["run_id"]);
    assert_eq!(wal_bytes(&root.join("restored/engine")), before);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_doctor_does_not_measure_a_substituted_engine_directory() {
    let roots = Roots::new();
    let root = &roots.0;
    let (_, _, stop, task) = start_client_server(&roots).await;
    let before = submit_receipt(doctor(root).await);
    fs::rename(root.join("data"), root.join("original-data")).unwrap();
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("data"))
        .unwrap();
    let after = submit_receipt(doctor(root).await);
    assert_eq!(after["workspace"], before["workspace"]);
    assert_eq!(after["checks"]["disk"]["code"], "DISK_UNAVAILABLE");
    assert!(after["checks"]["disk"].get("available_bytes").is_none());
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    {
        assert_eq!(
            after["checks"]["platform"]["details"]["reason"],
            "directory_unavailable"
        );
        assert_eq!(after["checks"]["platform"]["details"]["role"], "engine");
    }
    fs::remove_dir(root.join("data")).unwrap();
    fs::rename(root.join("original-data"), root.join("data")).unwrap();
    assert_ne!(
        submit_receipt(doctor(root).await)["checks"]["disk"]["code"],
        "DISK_UNAVAILABLE"
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
