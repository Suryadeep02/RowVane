#![cfg(unix)]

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
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).unwrap();
        let root =
            std::env::temp_dir().join(format!("rowvane-api-{:032x}", u128::from_be_bytes(nonce)));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        fs::DirBuilder::new()
            .mode(0o700)
            .create(root.join("runtime"))
            .unwrap();
        drop(
            EngineStore::initialize(
                root.join("data"),
                Id::new("24460d1e-a893-4c7d-ad9d-f8ef93bf9a74").unwrap(),
                StoreOptions::default(),
            )
            .unwrap(),
        );
        Self(root)
    }
}
impl Drop for Roots {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn exchange(address: SocketAddr, request: &str) -> (u16, Value) {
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
    (status, serde_json::from_str(body).unwrap())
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
        assert_eq!(exchange(address, &get("/api/v1/status", "")).await.0, 401);
        assert_eq!(exchange(address, &get("/api/v1/events", "")).await.0, 401);
        let stale = format!("Authorization: Bearer {old_bearer}\r\n");
        if !old_bearer.is_empty() {
            assert_eq!(
                exchange(address, &get("/api/v1/status", &stale)).await.0,
                401
            );
        }
        let auth = format!("Authorization: Bearer {bearer}\r\n");
        let (status, observed) = exchange(address, &get("/api/v1/status", &auth)).await;
        assert_eq!(status, 200);
        assert_eq!(observed["run_id"], run_id);
        assert_eq!(observed["published_commit"], "0");
        assert_eq!(
            observed["instance_id"],
            "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74"
        );
        assert_eq!(observed["api_major"], 1);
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
    let error = Server::bind("0.0.0.0:0".parse().unwrap(), path, path)
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
}
