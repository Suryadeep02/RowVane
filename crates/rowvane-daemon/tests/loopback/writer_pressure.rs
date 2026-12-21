use super::*;
use serde_json::json;

const READ: &[&str] = &["writer-pressure", "--runtime-dir", "runtime"];
const READ_SOURCES: &[&str] = &[
    "writer-pressure",
    "--runtime-dir",
    "runtime",
    "--sources",
    "yes",
];
const TABLE: &str = "b90aaf96-7cab-421a-ba06-bc224891e7ac";
const PRODUCER: &str = "b90aaf96-7cab-421a-ba06-bc224891e7ad";
const KEY: &str = "b90aaf96-7cab-421a-ba06-bc224891e7ae";

fn monitor_frames(output: &std::process::Output) -> Vec<Value> {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[tokio::test]
async fn writer_pressure_monitor_samples_idle_cuts_and_bounds_options() {
    let roots = Roots::new();
    let (_, _, stop, task) = start_client_server(&roots).await;
    let one_shot = submit_receipt(run_cli(&roots.0, READ).await);
    for options in [
        vec!["--interval-ms", "100"],
        vec!["--count", "3"],
        vec!["--interval-ms", "99", "--count", "2"],
        vec!["--interval-ms", "60001", "--count", "2"],
        vec!["--interval-ms", "0100", "--count", "2"],
        vec!["--interval-ms", "100", "--count", "0"],
        vec!["--interval-ms", "100", "--count", "3601"],
        vec!["--interval-ms", "100", "--count", "02"],
    ] {
        let mut args = READ.to_vec();
        args.extend(options);
        let refused = run_cli(&roots.0, &args).await;
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
    }
    let mut args = READ.to_vec();
    args.extend(["--interval-ms", "100", "--count", "3"]);
    let output = run_cli(&roots.0, &args).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let frames = monitor_frames(&output);
    assert_eq!(frames.len(), 3);
    assert_eq!(frames[0], json!({"kind":"baseline","observation":one_shot}));
    for frame in &frames[1..] {
        assert_eq!(frame["kind"], "interval");
        assert_eq!(frame["run_id"], one_shot["run_id"]);
        assert_eq!(frame["from_commit"], one_shot["published_commit"]);
        assert_eq!(frame["to_commit"], one_shot["published_commit"]);
        assert!(
            frame["elapsed_millis"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
                >= 100
        );
        let direct = &frame["direct_queue"];
        for field in [
            "admitted",
            "refused_full",
            "started",
            "waiting_before",
            "waiting_after",
        ] {
            assert_eq!(direct[field], "0");
        }
        assert_eq!(direct["p95_bucket"], Value::Null);
        assert!(frame.get("source_queue").is_none());
        assert!(
            frame["wal_data_syncs_by_width"]
                .as_array()
                .unwrap()
                .iter()
                .all(|item| item == "0")
        );
    }
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn writer_pressure_monitor_rejects_impossible_intervals_and_refusal() {
    let roots = Roots::new();
    let (address, _, stop, task) = start_client_server(&roots).await;
    let mut before = submit_receipt(run_cli(&roots.0, READ).await);
    before["direct_queue"]["admitted"] = json!("9007199254740993");
    before["direct_queue"]["peak_waiting"] = json!("1");
    before["direct_queue"]["waits"][0]["count"] = json!("9007199254740993");
    before["direct_queue"]["max_wait_micros"] = json!("40");
    let session_path = roots.0.join("runtime/session.json");
    let original_session = fs::read(&session_path).unwrap();
    let mut args = READ.to_vec();
    args.extend(["--interval-ms", "100", "--count", "2"]);
    for scenario in [
        "regression",
        "peak",
        "maximum",
        "instance",
        "refusal",
        "old daemon",
        "valid",
        "flow",
        "commit",
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut relayed: Value = serde_json::from_slice(&original_session).unwrap();
        relayed["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&session_path, relayed.to_string()).unwrap();
        let mut initial = before.clone();
        if scenario == "flow" {
            initial["direct_queue"]["admitted"] = json!("9007199254740995");
            initial["direct_queue"]["waiting"] = json!("2");
            initial["direct_queue"]["peak_waiting"] = json!("2");
            initial["direct_queue"]["refused_full"] = json!("9007199254740993");
            initial["wal_data_syncs_by_width"][0] = json!("9007199254740992");
        }
        if scenario == "commit" {
            initial["published_commit"] = json!("1");
        }
        let expected = initial.clone();
        let relay = tokio::spawn(async move {
            for sample in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, first, _) = relay_request(stream, address).await;
                assert_eq!(first, "GET /api/v1/admin/writer-pressure HTTP/1.1\r\n");
                if scenario == "old daemon" {
                    relay_reply(stream, 404, "{}").await;
                    break;
                }
                let mut response = initial.clone();
                if sample == 1 {
                    match scenario {
                        "regression" => {
                            response["direct_queue"]["admitted"] = json!("9007199254740992");
                            response["direct_queue"]["waits"][0]["count"] =
                                json!("9007199254740992");
                        }
                        "peak" => response["direct_queue"]["peak_waiting"] = json!("2"),
                        "maximum" => response["direct_queue"]["max_wait_micros"] = json!("60"),
                        "instance" => {
                            response["instance_id"] = json!("1b0fd589-ff60-4f22-946b-553c34af4d92")
                        }
                        "refusal" => {
                            relay_reply(stream, 404, "{}").await;
                            break;
                        }
                        "valid" => {
                            response["direct_queue"]["admitted"] = json!("9007199254740994");
                            response["direct_queue"]["waits"][1]["count"] = json!("1");
                            response["direct_queue"]["max_wait_micros"] = json!("200");
                        }
                        "flow" => {
                            response["direct_queue"]["admitted"] = json!("9007199254740996");
                            response["direct_queue"]["waiting"] = json!("1");
                            response["direct_queue"]["peak_waiting"] = json!("3");
                            response["direct_queue"]["refused_full"] = json!("9007199254741002");
                            response["direct_queue"]["waits"][11]["count"] = json!("2");
                            response["direct_queue"]["max_wait_micros"] = json!("2000001");
                            response["wal_data_syncs_by_width"][0] = json!("9007199254740993");
                        }
                        "commit" => response["published_commit"] = json!("0"),
                        _ => unreachable!(),
                    }
                }
                relay_reply(stream, 200, &response.to_string()).await;
            }
        });
        let output = run_cli(&roots.0, &args).await;
        let frames = monitor_frames(&output);
        assert_eq!(
            output.status.success(),
            matches!(scenario, "valid" | "flow"),
            "{scenario}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        timeout(std::time::Duration::from_secs(5), relay)
            .await
            .unwrap()
            .unwrap();
        if scenario == "old daemon" {
            assert!(frames.is_empty());
            continue;
        }
        assert_eq!(frames[0], json!({"kind":"baseline","observation":expected}));
        if scenario == "valid" {
            assert_eq!(frames.len(), 2);
            assert_eq!(frames[1]["direct_queue"]["admitted"], "1");
            assert_eq!(frames[1]["direct_queue"]["started"], "1");
            assert_eq!(
                frames[1]["direct_queue"]["p95_bucket"],
                json!({"upper_micros":250,"count":"1"})
            );
        } else if scenario == "flow" {
            assert_eq!(frames.len(), 2);
            let direct = &frames[1]["direct_queue"];
            for (field, expected) in [
                ("admitted", "1"),
                ("started", "2"),
                ("waiting_before", "2"),
                ("waiting_after", "1"),
                ("refused_full", "9"),
            ] {
                assert_eq!(direct[field], expected);
            }
            assert_eq!(
                direct["p95_bucket"],
                json!({"upper_micros":null,"count":"2"})
            );
            assert_eq!(frames[1]["wal_data_syncs_by_width"][0], "1");
        } else {
            assert_eq!(frames.len(), 1, "{scenario}");
        }
    }
    fs::write(session_path, original_session).unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn writer_pressure_monitor_resets_on_restart_and_stops_at_closed_output() {
    use std::{
        io::{BufRead, BufReader},
        process::{Child, Command, Stdio},
        time::Duration,
    };

    struct MonitorChild(Child);
    impl Drop for MonitorChild {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let roots = Roots::new();
    let (_, _, stop, task) = start_client_server(&roots).await;
    let start = |interval: &str| {
        MonitorChild(
            Command::new(env!("CARGO_BIN_EXE_rowvane-daemon"))
                .current_dir(&roots.0)
                .args(READ_SOURCES)
                .args(["--interval-ms", interval, "--count", "2"])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    };
    let mut child = start("2000");
    let stdout = child.0.stdout.take().unwrap();
    let (send, mut lines) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if send.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    let baseline: Value = serde_json::from_str(
        &timeout(Duration::from_secs(5), lines.recv())
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(baseline["kind"], "baseline");
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (_, _, stop, task) = start_client_server(&roots).await;
    let reset: Value = serde_json::from_str(
        &timeout(Duration::from_secs(5), lines.recv())
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reset["kind"], "reset");
    assert_eq!(reset["previous_run_id"], baseline["observation"]["run_id"]);
    assert_eq!(
        reset["observation"]["instance_id"],
        baseline["observation"]["instance_id"]
    );
    assert_ne!(
        reset["observation"]["run_id"],
        baseline["observation"]["run_id"]
    );
    assert_eq!(
        reset["observation"]["published_commit"],
        baseline["observation"]["published_commit"]
    );
    assert!(
        timeout(Duration::from_secs(5), lines.recv())
            .await
            .unwrap()
            .is_none()
    );
    assert!(child.0.wait().unwrap().success());

    let mut child = start("60000");
    let mut stdout = BufReader::new(child.0.stdout.take().unwrap());
    tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        stdout.read_line(&mut line).unwrap();
        let first: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(first["kind"], "baseline");
        // Dropping the reader must stop the monitor without waiting another minute.
    })
    .await
    .unwrap();
    let exited = timeout(Duration::from_secs(5), async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(exited.success());
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn writer_pressure_separates_attempts_from_durable_frames_and_resets() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let opening = submit_receipt(run_cli(root, READ).await);
    assert_eq!(opening["direct_queue"]["admitted"], "0");
    assert_eq!(opening["wal_data_syncs_by_width"][0], "0");
    let (code, _) = exchange(
        address,
        &format!("GET /api/v1/admin/writer-pressure HTTP/1.1\r\nHost: {address}\r\n\r\n"),
    )
    .await;
    assert_eq!(code, 401);
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":TABLE,"definition":{"name":"pressure_rows","primary_key_column_id":KEY,"columns":[
            {"column_id":KEY,"name":"id","type":"int64","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({
            "producer_id":PRODUCER,"definition":{"label":"pressure fixture"},
        }),
    )
    .await;
    let input = json!({"producer_id":PRODUCER,"sequence":"1","expected_commit":"2","mutations":[
        {"op":"upsert","table_id":TABLE,"row":[{"type":"int64","value":"100"}]},
    ]});
    let accepted = catalog_fixture_post(address, &auth, "transactions", input.clone()).await;
    let replay = catalog_fixture_post(address, &auth, "transactions", input).await;
    assert_eq!(accepted["receipt"], replay["receipt"]);
    assert_eq!(replay["replayed_receipt"], true);
    catalog_fixture_post(address, &auth, "admin/checkpoints", json!({})).await;

    let observed = submit_receipt(run_cli(root, READ).await);
    assert_eq!(observed["direct_queue"]["admitted"], "2");
    assert_eq!(observed["direct_queue"]["refused_full"], "0");
    assert_eq!(observed["direct_queue"]["waiting"], "0");
    let waits = observed["direct_queue"]["waits"].as_array().unwrap();
    let count: u64 = waits
        .iter()
        .map(|bucket| bucket["count"].as_str().unwrap().parse::<u64>().unwrap())
        .sum();
    assert_eq!(count, 2);
    assert_eq!(observed["wal_data_syncs_by_width"][0], "1");
    assert!(
        observed["wal_data_syncs_by_width"]
            .as_array()
            .unwrap()
            .iter()
            .skip(1)
            .all(|count| count == "0")
    );
    assert_eq!(observed["published_commit"], accepted["published_commit"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();

    let (_, _, stop, task) = start_client_server(&roots).await;
    let restarted = submit_receipt(run_cli(root, READ).await);
    assert_ne!(restarted["run_id"], observed["run_id"]);
    assert_eq!(restarted["published_commit"], observed["published_commit"]);
    assert_eq!(restarted["direct_queue"], opening["direct_queue"]);
    assert_eq!(
        restarted["wal_data_syncs_by_width"],
        opening["wal_data_syncs_by_width"]
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn ordered_source_pressure_counts_retries_and_ignores_preflight() {
    let roots = Roots::new();
    let root = &roots.0;
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let opening = submit_receipt(run_cli(root, READ_SOURCES).await);
    assert_eq!(opening["source_queue"]["attempted"], "0");
    assert_eq!(opening["source_queue"]["began"], "0");
    assert!(
        submit_receipt(run_cli(root, READ).await)
            .get("source_queue")
            .is_none()
    );
    let (code, _) = exchange(
        address,
        &format!(
            "GET /api/v1/admin/writer-pressure?sources=yes HTTP/1.1\r\nHost: {address}\r\n\r\n"
        ),
    )
    .await;
    assert_eq!(code, 401);
    let id = |number| format!("6c722741-ad5d-4b12-86ae-{number:012x}");
    let (table, key, source) = (id(1), id(2), id(3));
    catalog_fixture_post(address, &auth, "catalog/tables", json!({
        "table_id":table,"definition":{"name":"source_pressure_rows","primary_key_column_id":key,"columns":[
            {"column_id":key,"name":"id","type":"int64","nullable":false},
        ]},
    })).await;
    catalog_fixture_post(
        address,
        &auth,
        "sources",
        json!({
            "source_id":source,"definition":{"table_id":table,"mode":"versioned","partitions":1},
        }),
    )
    .await;
    let batch = json!({"source_id":source,"epoch":"1","partition":0,"offset":"1","events":[
        {"revision":"1","change":{"op":"upsert","row":[{"type":"int64","value":"5"}]}},
    ]});
    let before = submit_receipt(run_cli(root, READ_SOURCES).await);
    let expected = json!({"instance_id":before["instance_id"],"run_id":before["run_id"],"published_commit":before["published_commit"]});
    catalog_fixture_post(
        address,
        &auth,
        "source-batches/check",
        json!({"expected":expected,"request":batch}),
    )
    .await;
    let checked = submit_receipt(run_cli(root, READ_SOURCES).await);
    assert_eq!(checked["source_queue"], opening["source_queue"]);
    let accepted = catalog_fixture_post(address, &auth, "source-batches", batch.clone()).await;
    let first = submit_receipt(run_cli(root, READ_SOURCES).await);
    assert_eq!(first["source_queue"]["attempted"], "1");
    // Take the baseline through an authenticated relay, then replay before allowing
    // the next pressure observation. This makes the same-cut interval deterministic.
    let session_path = roots.0.join("runtime/session.json");
    let original_session = fs::read(&session_path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&original_session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let original_auth = auth.clone();
    let relay = tokio::spawn(async move {
        let mut replayed = None;
        for sample in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, first, forwarded) = relay_request(stream, address).await;
            assert_eq!(
                first,
                "GET /api/v1/admin/writer-pressure?sources=yes HTTP/1.1\r\n"
            );
            if sample == 1 {
                replayed = Some(
                    catalog_fixture_post(address, &original_auth, "source-batches", batch.clone())
                        .await,
                );
            }
            let (code, body) = exchange_text(address, &forwarded).await;
            relay_reply(stream, code, &body).await;
        }
        replayed.unwrap()
    });
    let mut args = READ_SOURCES.to_vec();
    args.extend(["--interval-ms", "100", "--count", "2"]);
    let output = run_cli(root, &args).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let replay = relay.await.unwrap();
    fs::write(session_path, original_session).unwrap();
    let frames = monitor_frames(&output);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0], json!({"kind":"baseline","observation":first}));
    assert_eq!(frames[1]["from_commit"], frames[1]["to_commit"]);
    assert_eq!(frames[1]["source_queue"]["attempted"], "1");
    assert_eq!(frames[1]["source_queue"]["started"], "1");
    assert_eq!(frames[1]["source_queue"]["admitted"], "1");
    assert_ne!(frames[1]["source_queue"]["p95_bucket"], Value::Null);
    assert_eq!(frames[1]["direct_queue"]["admitted"], "0");
    assert!(
        frames[1]["wal_data_syncs_by_width"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item == "0")
    );
    assert_eq!(replay["replayed_receipt"], true);
    assert_eq!(accepted["published_commit"], replay["published_commit"]);
    let observed = submit_receipt(run_cli(root, READ_SOURCES).await);
    assert_eq!(observed["source_queue"]["attempted"], "2");
    assert_eq!(observed["source_queue"]["admitted"], "2");
    assert_eq!(observed["source_queue"]["began"], "2");
    assert_eq!(observed["source_queue"]["waiting"], "0");
    assert_eq!(observed["source_queue"]["refused_full"], "0");
    assert_eq!(observed["published_commit"], first["published_commit"]);
    assert_eq!(observed["direct_queue"], opening["direct_queue"]);
    assert_eq!(
        observed["wal_data_syncs_by_width"],
        opening["wal_data_syncs_by_width"]
    );
    let registered = catalog_fixture_post(
        address,
        &auth,
        "producers",
        json!({
            "producer_id":id(4),"definition":{"label":"direct pressure fixture"},
        }),
    )
    .await;
    let direct = catalog_fixture_post(address, &auth, "transactions", json!({
        "producer_id":id(4),"sequence":"1","expected_commit":registered["published_commit"],"mutations":[],
    })).await;
    let slot = catalog_fixture_post(address, &auth, "producer-slots", json!({
        "key":{"slot":1,"generation":"1"},"operation_id":id(5),"expected_commit":direct["published_commit"],
        "action":{"operation":"activate","producer_id":id(6),"definition":{"label":"slot pressure fixture"}},
    })).await;
    let managed = catalog_fixture_post(address, &auth, "producer-slots/transactions", json!({
        "key":{"slot":1,"generation":"1"},"sequence":"1","expected_commit":slot["published_commit"],"mutations":[],
    })).await;
    let mixed = submit_receipt(run_cli(root, READ_SOURCES).await);
    assert_eq!(mixed["source_queue"], observed["source_queue"]);
    assert_eq!(mixed["direct_queue"]["admitted"], "2");
    assert_eq!(mixed["wal_data_syncs_by_width"][0], "2");
    assert_eq!(mixed["published_commit"], managed["published_commit"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (_, _, stop, task) = start_client_server(&roots).await;
    let restarted = submit_receipt(run_cli(root, READ_SOURCES).await);
    assert_eq!(restarted["source_queue"], opening["source_queue"]);
    assert_eq!(restarted["published_commit"], mixed["published_commit"]);
    assert_ne!(restarted["run_id"], observed["run_id"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
