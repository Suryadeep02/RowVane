use super::*;
use serde_json::json;

const ROUTE: &str = "/api/v1/admin/checkpoints";
const READ: &[&str] = &["checkpoint-profile", "--runtime-dir", "runtime"];
const WRITE: &[&str] = &["checkpoint", "--runtime-dir", "runtime", "--profile", "yes"];

#[tokio::test]
async fn checkpoint_profile_is_authenticated_exact_and_fresh_after_restart() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let (code, _) = exchange(
        address,
        &format!("GET {ROUTE} HTTP/1.1\r\nHost: {address}\r\n\r\n"),
    )
    .await;
    assert_eq!(code, 401);
    let first = submit_receipt(run_cli(root, READ).await);
    assert!(first.get("profile").unwrap().is_null());
    catalog_fixture_post(address, &auth, "producers", json!({
        "producer_id":"707e60d5-1aa4-4a6d-b07a-d5024af5ee09", "definition":{"label":"profile fixture"},
    })).await;
    let receipt = submit_receipt(run_cli(root, WRITE).await);
    let profile = receipt["profile"].as_object().unwrap();
    assert_eq!(receipt["cut"], "1");
    assert_eq!(profile["cut"], receipt["cut"]);
    assert_eq!(profile["generation"], receipt["generation"]);
    assert_eq!(profile["trigger"], "manual");
    assert_eq!(profile["already_current"], false);
    assert_eq!(profile["phases"]["candidate"]["verification"], "digest");
    let lookup = submit_receipt(run_cli(root, READ).await);
    assert_eq!(lookup["profile"], receipt["profile"]);
    let no_op = submit_receipt(run_cli(root, WRITE).await);
    assert_eq!(no_op["profile"]["already_current"], true);
    assert!(no_op["profile"]["phases"]["candidate"].is_null());
    assert_eq!(no_op["generation"], receipt["generation"]);
    let legacy = catalog_fixture_post(address, &auth, "admin/checkpoints", json!({})).await;
    assert!(legacy.get("profile").is_none());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (_, _, stop, task) = start_client_server(&roots).await;
    let restarted = submit_receipt(run_cli(root, READ).await);
    assert_eq!(restarted["instance_id"], receipt["instance_id"]);
    assert_ne!(restarted["run_id"], receipt["run_id"]);
    assert_eq!(restarted["published_commit"], receipt["published_commit"]);
    assert!(restarted.get("profile").unwrap().is_null());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn read_profile_observes_an_automatic_checkpoint_at_its_earlier_cut() {
    let options = StoreOptions {
        checkpoint_commits: 1,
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
    for producer in [
        "707e60d5-1aa4-4a6d-b07a-d5024af5ee08",
        "707e60d5-1aa4-4a6d-b07a-d5024af5ee09",
    ] {
        catalog_fixture_post(
            address,
            &auth,
            "producers",
            json!({"producer_id":producer,"definition":{"label":"automatic profile fixture"}}),
        )
        .await;
    }
    let observed = submit_receipt(run_cli(root, READ).await);
    assert_eq!(observed["published_commit"], "2");
    assert_eq!(observed["profile"]["cut"], "1");
    assert_eq!(observed["profile"]["trigger"], "automatic");
    assert_eq!(observed["profile"]["already_current"], false);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn read_profile_accepts_the_last_success_when_current_authority_is_ahead() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let earlier = submit_receipt(run_cli(root, WRITE).await);
    catalog_fixture_post(address, &auth, "producers", json!({
        "producer_id":"707e60d5-1aa4-4a6d-b07a-d5024af5ee09", "definition":{"label":"retirement fixture"},
    })).await;
    let current = submit_receipt(run_cli(root, WRITE).await);
    assert_ne!(earlier["generation"], current["generation"]);

    // Reproduce the read contract of a fault after authority switches and before retirement ends.
    let session_path = root.join("runtime/session.json");
    let original = fs::read(&session_path).unwrap();
    let mut relayed: Value = serde_json::from_slice(&original).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap())
        .await
        .unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let saved = earlier["profile"].clone();
    let relay = tokio::spawn(async move {
        for expected in ["/api/v1/status", ROUTE] {
            let (socket, _) = listener.accept().await.unwrap();
            let (socket, request, forwarded) = relay_request(socket, address).await;
            assert_eq!(request, format!("GET {expected} HTTP/1.1\r\n"));
            let (code, mut response) = exchange(address, &forwarded).await;
            if expected == ROUTE {
                response["profile"] = saved.clone();
            } else {
                response["lifecycle"] = json!("faulted");
            }
            relay_reply(socket, code, &response.to_string()).await;
        }
    });
    let read = submit_receipt(run_cli(root, READ).await);
    assert_eq!(read["profile"], earlier["profile"]);
    assert_eq!(read["checkpoint"]["generation"], current["generation"]);
    assert_eq!(read["published_commit"], current["cut"]);
    relay.await.unwrap();
    fs::write(session_path, original).unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
