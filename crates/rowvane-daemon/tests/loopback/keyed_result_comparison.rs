use super::*;
use serde_json::json;

#[tokio::test]
async fn keyed_comparison_reports_one_update_and_preserves_exact_typed_values() {
    let roots = Roots::new();
    prepare_batch(&roots);
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let table = "35016202-4526-4f67-beb5-ac545fd20ac0";
    let view = "35016202-4526-4f67-beb5-ac545fd20ac1";
    let key = "35016202-4526-4f67-beb5-ac545fd20ac2";
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,
            "definition":{"name":"inventory","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"sku","type":"int64","nullable":false},
                {"column_id":"35016202-4526-4f67-beb5-ac545fd20ac3","name":"note","type":"text","nullable":true},
            ]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({"view_id":view,"name":"stock_report","sql":r#"SELECT sku AS "--SKU é", note FROM inventory"#}),
    )
    .await;

    let integer = |value| json!({"type":"int64","value":value});
    let text = |value: Option<&str>| json!({"type":"text","value":value});
    let row = |sku, note| vec![integer(sku), text(note)];
    let upsert = |sku, note| json!({"op":"upsert","table_id":table,"row":row(sku, note)});
    let edits = [
        vec![
            upsert("1", Some("removed")),
            upsert("2", Some("same")),
            upsert("9007199254740993", None),
        ],
        vec![
            json!({"op":"delete","table_id":table,"key":integer("1")}),
            upsert("3", Some("")),
            upsert("9007199254740993", Some("\\N,\"apple\"\r\nbox")),
        ],
    ];
    let mut exports = Vec::new();
    for (mutations, name) in edits.into_iter().zip(["old.ndjson", "new.ndjson"]) {
        fs::write(
            roots.0.join("batch.json"),
            json!({"mutations":mutations}).to_string(),
        )
        .unwrap();
        submit_receipt(run_submit(&roots.0, true).await);
        exports.push(submit_receipt(
            run_live_export(&roots.0, view, name, false).await,
        ));
    }

    let arguments = [
        "compare-results",
        "--before",
        "runtime/exports/old.ndjson",
        "--after",
        "runtime/exports/new.ndjson",
        "--primary-key",
        "--SKU é",
    ];
    let mut ndjson = arguments.to_vec();
    ndjson.extend(["--output", "changes.ndjson"]);
    let result = submit_receipt(run_cli(&roots.0, &ndjson).await);
    assert_eq!(result["before_commit"], exports[0]["published_commit"]);
    assert_eq!(result["after_commit"], exports[1]["published_commit"]);
    assert_eq!(result["primary_key"], "--SKU é");
    assert_eq!(result["added_rows"], "1");
    assert_eq!(result["removed_rows"], "1");
    assert_eq!(result["updated_rows"], "1");
    assert!(result.get("changed_multiplicities").is_none());
    let changes = fs::read_to_string(roots.0.join("changes.ndjson")).unwrap();
    let mut records = changes
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap());
    let header = records.next().unwrap();
    assert_eq!(header["format"], "rowvane-keyed-result-diff-v1");
    assert_eq!(header["primary_key"], "--SKU é");
    assert_eq!(header["before_commit"], result["before_commit"]);
    assert_eq!(header["after_commit"], result["after_commit"]);
    assert_eq!(
        records.collect::<Vec<_>>(),
        vec![
            json!({"kind":"change","op":"removed","key":integer("1"),"before":row("1", Some("removed")),"after":null}),
            json!({"kind":"change","op":"added","key":integer("3"),"before":null,"after":row("3", Some(""))}),
            json!({"kind":"change","op":"updated","key":integer("9007199254740993"),"before":row("9007199254740993", None),
            "after":row("9007199254740993", Some("\\N,\"apple\"\r\nbox"))}),
        ]
    );

    let mut csv = arguments.to_vec();
    csv.extend(["--format", "csv", "--output", "changes.csv"]);
    assert_eq!(submit_receipt(run_cli(&roots.0, &csv).await), result);
    let expected = concat!(
        "change,key.--SKU é,before.note,after.note\r\n",
        "removed,1,removed,\r\n",
        "added,3,,\r\n",
        "updated,9007199254740993,\\N,\"\\\\N,\"\"apple\"\"\r\nbox\"\r\n",
    );
    assert_eq!(
        fs::read_to_string(roots.0.join("changes.csv")).unwrap(),
        expected
    );
    assert!(!run_cli(&roots.0, &csv).await.status.success());
    assert_eq!(
        fs::read_to_string(roots.0.join("changes.csv")).unwrap(),
        expected
    );

    csv[6] = "note";
    csv[10] = "wrong.csv";
    let wrong_key = run_cli(&roots.0, &csv).await;
    assert!(String::from_utf8_lossy(&wrong_key.stderr).contains("COMPARE_KEY_SCHEMA"));
    assert!(!roots.0.join("wrong.csv").exists());

    for (change, line) in [
        ("removed", "removed,1,removed,\r\n"),
        ("added", "added,3,,\r\n"),
        (
            "updated",
            "updated,9007199254740993,\\N,\"\\\\N,\"\"apple\"\"\r\nbox\"\r\n",
        ),
    ] {
        let name = format!("{change}.csv");
        let mut filtered = arguments.to_vec();
        filtered.extend(["--format", "csv", "--change", change, "--output", &name]);
        let summary = submit_receipt(run_cli(&roots.0, &filtered).await);
        assert_eq!(summary["change"], change);
        assert_eq!(summary["selected_rows"], "1");
        for field in ["added_rows", "removed_rows", "updated_rows"] {
            assert_eq!(summary[field], result[field]);
        }
        assert_eq!(
            fs::read_to_string(roots.0.join(&name)).unwrap(),
            format!("change,key.--SKU é,before.note,after.note\r\n{line}")
        );
    }
    let mut filtered = arguments.to_vec();
    filtered.extend(["--change", "updated", "--output", "updates.ndjson"]);
    submit_receipt(run_cli(&roots.0, &filtered).await);
    let updates = fs::read_to_string(roots.0.join("updates.ndjson")).unwrap();
    let records: Vec<Value> = updates
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["change"], "updated");
    assert_eq!(records[1]["op"], "updated");
    filtered[8] = "combined";
    filtered[10] = "bad-change.ndjson";
    assert!(!run_cli(&roots.0, &filtered).await.status.success());
    assert!(!roots.0.join("bad-change.ndjson").exists());
    let bag = [
        "compare-results",
        "--before",
        "runtime/exports/old.ndjson",
        "--after",
        "runtime/exports/new.ndjson",
        "--change",
        "updated",
        "--output",
        "bag-filter.ndjson",
    ];
    assert!(!run_cli(&roots.0, &bag).await.status.success());
    assert!(!roots.0.join("bag-filter.ndjson").exists());

    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
