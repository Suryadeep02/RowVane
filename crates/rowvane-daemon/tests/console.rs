#![cfg(unix)]

use rowvane_core::{
    durable::Id,
    storage::{EngineStore, StoreOptions},
};
use serde_json::Value;
use std::{
    fs,
    io::{BufRead, BufReader},
    os::unix::fs::{DirBuilderExt, symlink},
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).unwrap();
        let root = std::env::temp_dir().join(format!(
            "rowvane-console-{:032x}",
            u128::from_be_bytes(nonce)
        ));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        let fixture = Self(root);
        for name in ["runtime", "dist"] {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(fixture.0.join(name))
                .unwrap();
        }
        for (name, bytes) in [
            ("index.html", "<title>Owned console fixture</title>"),
            ("rowvane.js", "export {};"),
            ("rowvane.css", "main {}"),
            ("source.ts", "fixture-only"),
        ] {
            fs::write(fixture.0.join("dist").join(name), bytes).unwrap();
        }
        drop(
            EngineStore::initialize(
                fixture.0.join("data"),
                Id::new("24460d1e-a893-4c7d-ad9d-f8ef93bf9a74").unwrap(),
                StoreOptions::default(),
            )
            .unwrap(),
        );
        fixture
    }

    fn server(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"));
        command.current_dir(&self.0).args([
            "serve",
            "--bind",
            "127.0.0.1:0",
            "--data-dir",
            "data",
            "--runtime-dir",
            "runtime",
            "--console-dir",
            "dist",
        ]);
        command
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct OwnedChild(Child);

impl Drop for OwnedChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn built_console_serves_only_the_fixed_same_origin_assets() {
    let root = Fixture::new();
    let mut child = OwnedChild(root.server().stdout(Stdio::piped()).spawn().unwrap());
    let stdout = child.0.stdout.take().unwrap();
    let (reader, line) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = reader.send(BufReader::new(stdout).lines().next().transpose());
    });
    let startup = line
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap()
        .expect("daemon should publish its listener address with console configured");
    let startup: Value = serde_json::from_str(&startup).unwrap();
    let address = startup["listening"].as_str().unwrap();

    let exchange = |method: &str, path: &str, host: &str, additional: &str| {
        let request = format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\n{additional}\r\n");
        async move {
            tokio::time::timeout(Duration::from_secs(5), async {
                let mut conn = tokio::net::TcpStream::connect(address).await.unwrap();
                conn.write_all(request.as_bytes()).await.unwrap();
                let mut response = String::new();
                conn.read_to_string(&mut response).await.unwrap();
                response
            })
            .await
            .unwrap()
        }
    };
    for (path, kind, expected) in [
        (
            "/",
            "text/html; charset=utf-8",
            "<title>Owned console fixture</title>",
        ),
        (
            "/rowvane.js",
            "text/javascript; charset=utf-8",
            "export {};",
        ),
        ("/rowvane.css", "text/css; charset=utf-8", "main {}"),
    ] {
        let response = exchange("GET", path, address, "").await;
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("HTTP/1.1 200 "));
        assert!(headers.contains(&format!("content-type: {kind}")));
        assert!(headers.contains("x-content-type-options: nosniff"));
        assert_eq!(body, expected);
        if path == "/" {
            assert!(headers.contains("content-security-policy: default-src 'none'"));
            assert!(headers.contains("frame-ancestors 'none'"));
        }
    }
    for path in [
        "/source.ts",
        "/runtime/session.json",
        "/rowvane.js?other",
        "/api/v1/catalog",
    ] {
        assert!(
            exchange("GET", path, address, "")
                .await
                .starts_with("HTTP/1.1 401 ")
        );
    }
    assert!(
        exchange("POST", "/", address, "")
            .await
            .starts_with("HTTP/1.1 401 ")
    );
    assert!(
        exchange("GET", "/", "127.0.0.1:1", "")
            .await
            .starts_with("HTTP/1.1 403 ")
    );
    assert!(
        exchange("GET", "/", address, "Origin: http://127.0.0.1:1\r\n")
            .await
            .starts_with("HTTP/1.1 403 ")
    );
    assert!(
        exchange("GET", "/", address, "Content-Length: 1\r\n")
            .await
            .starts_with("HTTP/1.1 400 ")
    );

    fs::write(root.0.join("dist/index.html"), "changed after startup").unwrap();
    let cached = exchange("GET", "/", address, "").await;
    assert!(cached.ends_with("<title>Owned console fixture</title>"));
}

#[test]
fn linked_or_oversized_console_assets_are_refused_before_session_publication() {
    let root = Fixture::new();
    let js = root.0.join("dist/rowvane.js");
    let outside = root.0.join("outside.js");
    fs::write(&outside, "outside fixture").unwrap();
    fs::remove_file(&js).unwrap();
    symlink(&outside, &js).unwrap();
    for expected in ["regular", "bound"] {
        let output = root.server().output().unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{stderr}");
        assert!(!root.0.join("runtime/session.json").exists());
        if expected == "regular" {
            fs::remove_file(&js).unwrap();
            fs::write(&js, vec![0; 4 * 1024 * 1024 + 1]).unwrap();
        }
    }
}
