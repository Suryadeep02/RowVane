use super::*;
use serde_json::json;

const READ: &[&str] = &["writer-pressure", "--runtime-dir", "runtime"];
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
