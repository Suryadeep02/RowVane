use super::{
    catalog_dependencies::{CLOCK, register_graph},
    *,
};
use serde_json::json;
use std::{path::Path, time::Duration};

async fn request(
    address: SocketAddr,
    auth: &str,
    path: &str,
    input: Option<&Value>,
) -> (u16, Value) {
    let request = if let Some(input) = input {
        let body = input.to_string();
        format!(
            "POST /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    } else {
        format!("GET /api/v1/{path} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n")
    };
    exchange(address, &request).await
}

async fn check(root: &Path) -> std::process::Output {
    run_cli(
        root,
        &[
            "check-gateway-receipt",
            "--runtime-dir",
            "runtime",
            "--receipt",
            "gateway-receipt.json",
        ],
    )
    .await
}

async fn wait_delivery(address: SocketAddr, auth: &str, identity: &Value) -> Value {
    timeout(Duration::from_secs(8), async {
        loop {
            let (status, current) =
                request(address, auth, "clients/1/lookup", Some(identity)).await;
            assert_eq!(status, 200);
            match current["state"].as_str().unwrap() {
                "accepted" | "assigned" => tokio::time::sleep(Duration::from_millis(10)).await,
                "engine_committed" => return current,
                state => panic!("unexpected delivery state {state}"),
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn gateway_receipt_checks_the_retained_commit_without_acknowledging_and_survives_restart() {
    let roots = Roots::new();
    let root = &roots.0;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("gateway"))
        .unwrap();
    let start = || async {
        let server = Server::bind_gateway(
            "127.0.0.1:0".parse().unwrap(),
            &root.join("data"),
            &root.join("runtime"),
            &root.join("gateway"),
        )
        .await
        .unwrap();
        start_submit_server(server, root).await
    };
    let (address, auth, stop, task) = start().await;
    register_graph(address, &auth).await;
    let (_, registered) = request(
        address,
        &auth,
        "clients",
        Some(&json!({
            "operation_id":"44e4914a-2457-4f33-b296-4ec5fbd5dc03","label":"gateway receipt fixture",
        })),
    )
    .await;
    assert_eq!(registered["slot"], "1");
    let batch = json!({"mutations":[{"op":"insert","table_id":CLOCK,"row":[
        {"type":"int64","value":"9007199254740993"},{"type":"text","value":"private delivery row"},
    ]}]});
    fs::write(root.join("batch.json"), batch.to_string()).unwrap();
    let fingerprint =
        submit_receipt(run_cli(root, &["fingerprint-request", "--request", "batch.json"]).await);
    let identity = json!({"generation":"1","sequence":"1", "submission_id":"44e4914a-2457-4f33-b296-4ec5fbd5dc04",
        "sha256":fingerprint["request_sha256"]});
    let mut submission = identity.clone();
    submission["mutations"] = batch["mutations"].clone();
    let (_, admitted) = request(address, &auth, "clients/1/submissions", Some(&submission)).await;
    assert_eq!(admitted["state"], "accepted");
    let delivery = wait_delivery(address, &auth, &identity).await;
    let (_, status) = request(address, &auth, "status", None).await;
    let stable = &delivery["receipt"];
    let original = json!({
        "format_version":"1","instance_id":delivery["instance_id"],"authority_epoch":status["authority_epoch"],
        "gateway_producer_id":status["delivery_gateway"]["producer_id"],
        "slot":"1","generation":"1","sequence":"1","submission_id":identity["submission_id"],"sha256":identity["sha256"],
        "engine_sequence":delivery["engine_sequence"],"receipt":{"commit":stable["commit"],
            "operation_count":stable["operation_count"],"changed_key_count":stable["changed_key_count"]},
    });
    let file = root.join("gateway-receipt.json");
    fs::write(&file, original.to_string()).unwrap();
    let reported = submit_receipt(check(root).await);
    assert_eq!(reported["delivery"], original);
    assert_eq!(reported["delivery_state"], "engine_committed");
    assert_ne!(reported["run_id"], Value::Null);
    assert!(!reported.to_string().contains("private delivery row"));
    assert_eq!(
        request(address, &auth, "clients/1/lookup", Some(&identity))
            .await
            .1["state"],
        "engine_committed"
    );

    let (_, status_after_check) = request(address, &auth, "status", None).await;
    assert_eq!(
        status_after_check["published_commit"],
        status["published_commit"]
    );
    assert_eq!(status_after_check["event_cursor"], status["event_cursor"]);

    for field in [
        "receipt",
        "authority_epoch",
        "gateway_producer_id",
        "future_commit",
        "engine_sequence",
    ] {
        let mut edited = original.clone();
        match field {
            "receipt" => edited["receipt"]["changed_key_count"] = json!("0"),
            "authority_epoch" | "gateway_producer_id" => {
                edited[field] = json!("44e4914a-2457-4f33-b296-4ec5fbd5dc05");
            }
            "future_commit" => edited["receipt"]["commit"] = json!("18446744073709551615"),
            "engine_sequence" => edited[field] = json!("18446744073709551615"),
            _ => unreachable!(),
        }
        fs::write(&file, edited.to_string()).unwrap();
        let invalid = check(root).await;
        assert!(
            !invalid.status.success() && invalid.stdout.is_empty(),
            "{field}"
        );
        assert!(
            String::from_utf8_lossy(&invalid.stderr).contains("GATEWAY_RECEIPT_MISMATCH"),
            "{field}"
        );
    }
    let duplicate = original.to_string().replacen("{", "{\"slot\":\"1\",", 1);
    fs::write(&file, duplicate).unwrap();
    let invalid = check(root).await;
    assert!(!invalid.status.success() && invalid.stdout.is_empty());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("GATEWAY_RECEIPT_INPUT"));
    let mut no_authority = original.clone();
    no_authority
        .as_object_mut()
        .unwrap()
        .remove("authority_epoch");
    fs::write(&file, no_authority.to_string()).unwrap();
    let invalid = check(root).await;
    assert!(!invalid.status.success() && invalid.stdout.is_empty());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("GATEWAY_RECEIPT_INPUT"));
    fs::write(&file, original.to_string()).unwrap();

    let (_, acknowledged) = request(
        address,
        &auth,
        "clients/1/acknowledgements",
        Some(&identity),
    )
    .await;
    assert_eq!(acknowledged["state"], "acknowledged");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (address, auth, stop, task) = start().await;
    let reopened = submit_receipt(check(root).await);
    assert_eq!(reopened["delivery"], original);
    assert_eq!(reopened["delivery_state"], "acknowledged");
    assert_ne!(reopened["run_id"], reported["run_id"]);

    let (_, retired) = request(
        address,
        &auth,
        "clients/1/retire",
        Some(&json!({
            "generation":"1","operation_id":"44e4914a-2457-4f33-b296-4ec5fbd5dc06",
            "last_sequence":"1","last_request_sha256":identity["sha256"],
        })),
    )
    .await;
    assert_eq!(retired["state"], "retired");
    let obsolete = check(root).await;
    assert!(!obsolete.status.success() && obsolete.stdout.is_empty());
    assert!(String::from_utf8_lossy(&obsolete.stderr).contains("GATEWAY_RECEIPT_MISMATCH"));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
