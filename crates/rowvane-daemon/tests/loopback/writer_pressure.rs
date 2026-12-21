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
    let replay = catalog_fixture_post(address, &auth, "source-batches", batch).await;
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
