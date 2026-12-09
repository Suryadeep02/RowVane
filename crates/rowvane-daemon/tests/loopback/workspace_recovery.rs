use super::*;
use serde_json::json;
use std::{path::Path, process::Output, time::Duration};

fn id(n: u32) -> String {
    format!("d1e01ece-5820-4f87-a703-995d{n:08x}")
}

fn refusal(result: Output, code: &str) {
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(!result.status.success(), "{error}");
    assert!(result.stdout.is_empty());
    assert!(error.contains(code), "{error}");
}

fn write_json(path: &Path, name: &str, value: &Value) {
    fs::write(path.join(name), serde_json::to_vec_pretty(value).unwrap()).unwrap();
}

fn post(address: SocketAddr, auth: &str, route: &str, payload: &Value) -> String {
    let body = payload.to_string();
    format!(
        "POST /api/v1/{route} HTTP/1.1\r\nHost: {address}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

async fn serve(
    root: &Path,
    data: &str,
    gateway: &str,
) -> (
    SocketAddr,
    String,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let server = Server::bind_gateway(
        "127.0.0.1:0".parse().unwrap(),
        &root.join(data),
        &root.join("runtime"),
        &root.join(gateway),
    )
    .await
    .unwrap();
    start_submit_server(server, root).await
}

async fn stopped(root: &Path, args: &[&str]) -> Value {
    submit_receipt(run_cli(root, args).await)
}

async fn backup(root: &Path, name: &str) -> Value {
    stopped(
        root,
        &[
            "backup-workspace",
            "--data-dir",
            "data",
            "--gateway-dir",
            "gateway",
            "--package",
            name,
        ],
    )
    .await
}

async fn decisions(root: &Path, command: &str, compare: bool) -> Output {
    let mut args = vec![command, "--workspace-dir", "restored"];
    match command {
        "prepare-workspace-decisions" => args.extend(["--output", "decisions.json"]),
        "check-workspace-decisions" | "record-workspace-decisions" => {
            args.extend(["--decisions", "decisions.json"])
        }
        _ => {}
    }
    if compare {
        args.extend(["--comparison-package", "later"]);
    }
    run_cli(root, &args).await
}

async fn reviewed(root: &Path) -> Output {
    run_cli(
        root,
        &["list-workspace-reapplications", "--runtime-dir", "runtime"],
    )
    .await
}

async fn inspect_review(root: &Path, review: &str) -> Output {
    run_cli(
        root,
        &[
            "inspect-workspace-reapplication",
            "--runtime-dir",
            "runtime",
            "--review",
            review,
        ],
    )
    .await
}

fn guarded_state(workspace: &Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    let mut files = persisted_bytes(workspace);
    let gateway = workspace.join("gateway");
    // Opening the guarded read-only SQLite connection can create its lock and
    // shared reader bookkeeping. It must leave zero frames in the gateway WAL.
    for name in [
        "gateway.lock",
        "restored.sqlite3-shm",
        "restored.sqlite3-wal",
    ] {
        let bytes = files.remove(&gateway.join(name));
        if name != "restored.sqlite3-shm" {
            assert!(bytes.is_none_or(|bytes| bytes.is_empty()), "wrote {name}");
        }
    }
    files
}

async fn client_state(address: SocketAddr, auth: &str, slot: &str, expected: &str) -> Value {
    let request = format!("GET /api/v1/clients/{slot} HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    timeout(Duration::from_secs(4), async {
        loop {
            let (code, client) = exchange(address, &request).await;
            assert_eq!(code, 200, "{client}");
            let actual = &client["latest"]["state"];
            if actual == expected {
                break client;
            }
            assert!(
                actual.is_null() || matches!(actual.as_str(), Some("accepted" | "assigned")),
                "{client}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn paired_recovery_checks_reviewed_decisions_and_reapplies_the_exact_request_after_a_lost_reply()
 {
    let roots = Roots::new();
    let root = &roots.0;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("gateway"))
        .unwrap();
    let (address, auth, stop, task) = serve(root, "data", "gateway").await;
    refusal(reviewed(root).await, "WORKSPACE_REAPPLICATION_UNAVAILABLE");
    let table = id(1);
    let key = id(2);
    let column = id(3);
    let view = id(4);
    let before = catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table, "definition":{"name":"items","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":column,"name":"label","type":"text","nullable":false},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({
            "view_id":view, "name":"Items", "sql":"SELECT id, label FROM items",
        }),
    )
    .await;
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let restored_cut = backup(root, "earlier").await["engine"]["commit"].clone();

    let (address, auth, stop, task) = serve(root, "data", "gateway").await;
    let register = |operation, label| json!({"operation_id":id(operation), "label":label});
    let old =
        catalog_fixture_post(address, &auth, "clients", register(5, "Original browser")).await;
    let old_slot = old["slot"].as_str().unwrap();
    let batch = |label: &str| {
        json!({"mutations":[{"op":"insert","table_id":table,"row":[
            {"type":"int64","value":"1"}, {"type":"text","value":label},
        ]}]})
    };
    let original = batch("original private body");
    let fingerprint = |name| async move {
        stopped(root, &["fingerprint-request", "--request", name]).await["request_sha256"].clone()
    };
    write_json(root, "original.json", &original);
    let original_digest = fingerprint("original.json").await;
    let original_id = id(6);
    let (code, admitted) = exchange(
        address,
        &post(
            address,
            &auth,
            &format!("clients/{old_slot}/submissions"),
            &json!({
                "generation":old["generation"], "sequence":"1", "submission_id":original_id,
                "sha256":original_digest, "mutations":original["mutations"],
            }),
        ),
    )
    .await;
    assert_eq!(code, 200, "{admitted}");
    let original_final = client_state(address, &auth, old_slot, "engine_committed").await;
    assert_eq!(original_final["latest"]["submission_id"], original_id);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let later = backup(root, "later").await;
    assert_ne!(later["engine"]["commit"], restored_cut);
    stopped(
        root,
        &[
            "restore-workspace",
            "--package",
            "earlier",
            "--workspace-dir",
            "restored",
        ],
    )
    .await;
    let workspace = root.join("restored");
    let before_review = guarded_state(&workspace);
    std::os::unix::fs::symlink("later", root.join("comparison-alias")).unwrap();
    for output in [
        "later/decisions.json",
        "comparison-alias/engine/decisions.json",
    ] {
        refusal(
            run_cli(
                root,
                &[
                    "prepare-workspace-decisions",
                    "--workspace-dir",
                    "restored",
                    "--comparison-package",
                    "later",
                    "--output",
                    output,
                ],
            )
            .await,
            "RECONCILIATION_DRAFT_OUTPUT",
        );
        assert!(!root.join(output).exists());
    }
    assert_eq!(
        stopped(root, &["verify-workspace-backup", "--package", "later"]).await,
        later
    );
    let observation = submit_receipt(decisions(root, "inspect-workspace-recovery", true).await);
    let draft = submit_receipt(decisions(root, "prepare-workspace-decisions", true).await);
    let evidence = &observation["submission_evidence"][0];
    assert_eq!(evidence["requires_decision"], true);
    assert_eq!(draft["report_sha256"], observation["report_sha256"]);
    assert_eq!(
        draft["decisions"],
        json!([{
            "slot":evidence["slot"], "generation":evidence["generation"], "sequence":evidence["sequence"],
            "submission_id":original_id, "request_sha256":original_digest, "action":null,
        }])
    );
    assert!(Id::new(draft["operation_id"].as_str().unwrap()).is_ok());
    for output in [observation, draft.clone()] {
        assert!(!output.to_string().contains("original private body"));
    }
    for command in ["check-workspace-decisions", "record-workspace-decisions"] {
        refusal(
            decisions(root, command, true).await,
            "RECONCILIATION_DECISIONS",
        );
    }

    let replacement = batch("reviewed replacement");
    write_json(root, "replacement.json", &replacement);
    let replacement_digest = fingerprint("replacement.json").await;
    let mut confirmation = draft;
    confirmation["decisions"][0]["action"] = json!("reapply");
    write_json(root, "decisions.json", &confirmation);
    refusal(
        decisions(root, "check-workspace-decisions", true).await,
        "RECONCILIATION_DECISIONS",
    );
    confirmation["decisions"][0]["new_request_sha256"] = replacement_digest.clone();
    let mut wrong_identity = confirmation.clone();
    wrong_identity["decisions"][0]["sequence"] = json!("2");
    let mut duplicate = confirmation.clone();
    duplicate["decisions"] = json!([confirmation["decisions"][0], confirmation["decisions"][0]]);
    let mut missing = confirmation.clone();
    missing["decisions"] = json!([]);
    let mut bad_hash = confirmation.clone();
    bad_hash["decisions"][0]["new_request_sha256"] = json!("0".repeat(63));
    for wrong in [wrong_identity, duplicate, missing, bad_hash] {
        write_json(root, "decisions.json", &wrong);
        refusal(
            decisions(root, "check-workspace-decisions", true).await,
            "RECONCILIATION_DECISIONS",
        );
    }
    fs::write(root.join("decisions.json"), vec![b' '; 65_537]).unwrap();
    refusal(
        decisions(root, "check-workspace-decisions", true).await,
        "RECONCILIATION_DECISIONS",
    );
    write_json(root, "decisions.json", &confirmation);
    refusal(
        decisions(root, "check-workspace-decisions", false).await,
        "RECONCILIATION_REPORT_CHANGED",
    );
    let checked = submit_receipt(decisions(root, "check-workspace-decisions", true).await);
    assert_eq!(
        checked,
        json!({
            "status":"valid", "report_sha256":confirmation["report_sha256"],
            "operation_id":confirmation["operation_id"], "decision_count":1,
        })
    );
    let after_review = guarded_state(&workspace);
    assert_eq!(
        after_review.keys().collect::<Vec<_>>(),
        before_review.keys().collect::<Vec<_>>()
    );
    for (file, expected) in before_review {
        assert!(
            after_review[&file] == expected,
            "changed {}",
            file.display()
        );
    }

    let receipt = submit_receipt(decisions(root, "record-workspace-decisions", true).await);
    assert_eq!(receipt["decisions"], confirmation["decisions"]);
    let checked_again = submit_receipt(decisions(root, "check-workspace-decisions", true).await);
    assert_eq!(checked_again["receipt_sha256"], receipt["receipt_sha256"]);
    assert_eq!(checked_again["status"], "already_recorded");
    let mut conflict = confirmation.clone();
    conflict["operation_id"] = json!(id(7));
    write_json(root, "decisions.json", &conflict);
    refusal(
        decisions(root, "check-workspace-decisions", true).await,
        "RECONCILIATION_DECISION_CONFLICT",
    );
    let release = stopped(
        root,
        &[
            "release-workspace",
            "--workspace-dir",
            "restored",
            "--receipt-sha256",
            receipt["receipt_sha256"].as_str().unwrap(),
        ],
    )
    .await;
    let authority = release["authority_epoch"].as_str().unwrap();

    let (address, auth, stop, task) = serve(root, "restored/engine", "restored/gateway").await;
    let unauthenticated =
        format!("GET /api/v1/workspace/reapplications HTTP/1.1\r\nHost: {address}\r\n\r\n");
    assert_eq!(exchange(address, &unauthenticated).await.0, 401);
    let auth = format!("{auth}X-RowVane-Write-Epoch: {authority}\r\n");
    let available = submit_receipt(reviewed(root).await);
    assert_eq!(available["authority_epoch"], authority);
    assert_eq!(available["instance_id"], before["instance_id"]);
    assert_eq!(available["published_commit"], restored_cut);
    assert_eq!(
        available["reapplications"],
        json!([{
            "review":1, "submitted":false, "submission_id":original_id, "new_request_sha256":replacement_digest,
        }])
    );
    let inspect_path =
        format!("GET /api/v1/workspace/reapplications/1 HTTP/1.1\r\nHost: {address}\r\n\r\n");
    assert_eq!(exchange(address, &inspect_path).await.0, 401);
    let inspection = submit_receipt(inspect_review(root, "1").await);
    assert_eq!(inspection["authority_epoch"], authority);
    assert_eq!(inspection["instance_id"], available["instance_id"]);
    assert_eq!(inspection["run_id"], available["run_id"]);
    assert_eq!(inspection["submission_id"], original_id);
    assert_eq!(inspection["state"], "not_submitted");
    assert!(inspection["replacement"].is_null() && inspection["delivery"].is_null());
    for invalid in ["0", "01", "33", "invalid"] {
        refusal(
            inspect_review(root, invalid).await,
            "REAPPLICATION_REVIEW_NUMBER",
        );
    }
    refusal(inspect_review(root, "2").await, "REAPPLICATION_NOT_FOUND");
    let new =
        catalog_fixture_post(address, &auth, "clients", register(8, "Recovered browser")).await;
    let slot = new["slot"].as_str().unwrap();
    let path = format!("clients/{slot}/reapply");
    let reapply = json!({"review":1,"submission":{
        "generation":new["generation"], "sequence":"1", "submission_id":id(9),
        "sha256":replacement_digest, "mutations":replacement["mutations"],
    }});
    let mut edited = reapply.clone();
    edited["submission"]["mutations"] = original["mutations"].clone();
    let (_, refused) = exchange(address, &post(address, &auth, &path, &edited)).await;
    assert_eq!(refused["error"]["code"], "CLIENT_DIGEST_MISMATCH");
    edited["submission"]["sha256"] = original_digest;
    let (_, refused) = exchange(address, &post(address, &auth, &path, &edited)).await;
    assert_eq!(refused["error"]["code"], "REAPPLICATION_MISMATCH");
    assert_eq!(
        submit_receipt(reviewed(root).await)["reapplications"],
        available["reapplications"]
    );

    let relay = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_address = relay.local_addr().unwrap();
    let mut sent = TcpStream::connect(relay_address).await.unwrap();
    sent.write_all(post(relay_address, &auth, &path, &reapply).as_bytes())
        .await
        .unwrap();
    let (received, _) = relay.accept().await.unwrap();
    let (received, _, request) = relay_request(received, address).await;
    let (code, accepted) = exchange(address, &request).await;
    assert_eq!(code, 200, "{accepted}");
    assert_eq!(accepted["state"], "accepted");
    drop(received);
    let mut response = Vec::new();
    sent.read_to_end(&mut response).await.unwrap();
    assert!(response.is_empty());

    let committed = client_state(address, &auth, slot, "engine_committed").await;
    let accepted_cut = committed["latest"]["receipt"]["commit"].clone();
    let indexed = submit_receipt(reviewed(root).await);
    assert_eq!(indexed["reapplications"][0]["submitted"], true);
    assert_eq!(indexed["published_commit"], accepted_cut);
    let outcome = submit_receipt(inspect_review(root, "1").await);
    assert_eq!(outcome["state"], "delivery_retained");
    assert_eq!(outcome["delivery"], committed["latest"]);
    assert_eq!(
        outcome["replacement"],
        json!({
            "slot":slot,"generation":new["generation"],"sequence":"1",
            "submission_id":reapply["submission"]["submission_id"],"sha256":replacement_digest,
        })
    );
    assert!(!outcome.to_string().contains("reviewed replacement"));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (address, auth, stop, task) = serve(root, "restored/engine", "restored/gateway").await;
    let auth = format!("{auth}X-RowVane-Write-Epoch: {authority}\r\n");
    let (code, retry) = exchange(address, &post(address, &auth, &path, &reapply)).await;
    assert_eq!(code, 200, "{retry}");
    assert_eq!(retry["receipt"], committed["latest"]["receipt"]);
    let restarted = submit_receipt(reviewed(root).await);
    assert_ne!(restarted["run_id"], indexed["run_id"]);
    assert_eq!(restarted["published_commit"], accepted_cut);
    assert_eq!(restarted["reapplications"], indexed["reapplications"]);
    let recovered = submit_receipt(inspect_review(root, "1").await);
    assert_eq!(recovered["delivery"], outcome["delivery"]);
    assert_eq!(recovered["replacement"], outcome["replacement"]);
    assert_eq!(recovered["run_id"], restarted["run_id"]);
    let snapshot =
        format!("GET /api/v1/views/{view}/snapshot HTTP/1.1\r\nHost: {address}\r\n{auth}\r\n");
    let (code, snapshot) = exchange(address, &snapshot).await;
    assert_eq!(code, 200, "{snapshot}");
    assert_eq!(snapshot["rows"].as_array().unwrap().len(), 1);
    assert!(
        snapshot["rows"][0]
            .to_string()
            .contains("reviewed replacement")
    );
    let mut identity = recovered["replacement"].clone();
    identity.as_object_mut().unwrap().remove("slot");
    let acknowledge = catalog_fixture_post(
        address,
        &auth,
        &format!("clients/{slot}/acknowledgements"),
        identity,
    )
    .await;
    assert_eq!(acknowledge["state"], "acknowledged");
    let acknowledged = submit_receipt(inspect_review(root, "1").await);
    assert_eq!(acknowledged["delivery"]["state"], "acknowledged");
    assert_eq!(
        acknowledged["delivery"]["receipt"],
        committed["latest"]["receipt"]
    );
    write_json(root, "next.json", &json!({"mutations":[]}));
    let later_digest = fingerprint("next.json").await;
    catalog_fixture_post(address, &auth, &format!("clients/{slot}/submissions"), json!({
        "generation":new["generation"],"sequence":"2","submission_id":id(10),"sha256":later_digest,"mutations":[],
    })).await;
    let superseded = submit_receipt(inspect_review(root, "1").await);
    assert_eq!(superseded["state"], "superseded");
    assert_eq!(superseded["replacement"], outcome["replacement"]);
    assert!(superseded["delivery"].is_null());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
