use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::os::unix::fs::PermissionsExt;

#[tokio::test]
async fn csv_schema_diagnostics_locate_invalid_cells_and_bind_exact_files() {
    let roots = Roots::new();
    let schema = r#"{"name":"Stock","primary_key":"id","columns":[{"name":"id","type":"int64","nullable":false},{"name":"qty","type":"int64","nullable":false},{"name":"price","type":"decimal(4,2)","nullable":true},{"name":"note","type":"text","nullable":true},{"name":"flag","type":"bool","nullable":false}]}"#;
    let long = format!("5,9,10.00,{},true\r\n", "x".repeat(16_385));
    let records = [
        "\u{feff}id,qty,price,note,flag\r\n",
        "001,7,1.00,\"private marker\r\nsecond line\",true\r\n",
        "2,null,1.234,\"null\",TRUE\r\n",
        "3,\"null\",null,null,false\r\n",
        "4,8,9.99,good,false\r\n",
        &long,
    ];
    let csv = records.concat();
    let csv_path = roots.0.join("sheet.csv");
    let schema_path = roots.0.join("schema.json");
    fs::write(&csv_path, &csv).unwrap();
    fs::write(&schema_path, schema).unwrap();
    let args = [
        "diagnose-csv-snapshot",
        "--schema",
        "schema.json",
        "--input",
        "sheet.csv",
    ];
    let report = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(report["kind"], "rowvane-csv-snapshot-diagnostics-v1");
    assert_eq!(
        report["file_sha256"],
        format!("{:x}", Sha256::digest(csv.as_bytes()))
    );
    assert_eq!(
        report["schema_sha256"],
        format!("{:x}", Sha256::digest(schema.as_bytes()))
    );
    assert_eq!(report["file_bytes"], csv.len().to_string());
    assert_eq!(report["schema_bytes"], schema.len().to_string());
    assert_eq!(report["total_rows"], "5");
    assert_eq!(report["invalid_rows"], "4");
    assert_eq!(report["invalid_cells"], "6");
    assert_eq!(report["table_name"], "Stock");
    assert_eq!(report["primary_key"], "id");
    let counts = report["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|column| column["invalid_cells"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(counts, ["1", "2", "1", "1", "1"]);
    let issue = |index: usize, line: usize, column: &str, kind: &str| {
        json!({
            "line":line.to_string(),
            "byte_offset":records[..index].iter().map(|row| row.len()).sum::<usize>().to_string(),
            "column":column,"kind":kind,
        })
    };
    assert_eq!(
        report["issues"],
        json!([
            issue(1, 2, "id", "invalid_type"),
            issue(2, 4, "qty", "null_not_allowed"),
            issue(2, 4, "price", "invalid_type"),
            issue(2, 4, "flag", "invalid_type"),
            issue(3, 5, "qty", "invalid_type"),
            issue(5, 7, "note", "value_limit"),
        ])
    );
    assert_eq!(report["issues_truncated"], false);
    assert!(!report.to_string().contains("private marker"));
    assert!(!report.to_string().contains("second line"));
    assert_eq!(fs::read(&csv_path).unwrap(), csv.as_bytes());
    assert_eq!(fs::read(&schema_path).unwrap(), schema.as_bytes());
    assert!(!roots.0.join("runtime/session.json").exists());
    let changed = csv.replacen("001,", "101,", 1);
    fs::write(&csv_path, &changed).unwrap();
    let next = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(next["file_bytes"], report["file_bytes"]);
    assert_ne!(next["file_sha256"], report["file_sha256"]);
    assert_eq!(next["invalid_cells"], "5");
}

#[tokio::test]
async fn csv_schema_diagnostics_count_all_cells_after_the_location_limit() {
    let roots = Roots::new();
    fs::write(roots.0.join("schema.json"), r#"{"name":"Stock","primary_key":"id","columns":[{"name":"id","type":"int64","nullable":false},{"name":"qty","type":"int64","nullable":false}]}"#).unwrap();
    let path = roots.0.join("sheet.csv");
    fs::write(&path, format!("id,qty\n{}", "bad,null\n".repeat(25))).unwrap();
    let args = [
        "diagnose-csv-snapshot",
        "--schema",
        "schema.json",
        "--input",
        "sheet.csv",
    ];
    let report = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(report["invalid_rows"], "25");
    assert_eq!(report["invalid_cells"], "50");
    assert_eq!(report["columns"][0]["invalid_cells"], "25");
    assert_eq!(report["columns"][1]["invalid_cells"], "25");
    assert_eq!(report["issues_truncated"], true);
    let issues = report["issues"].as_array().unwrap();
    assert_eq!(issues.len(), 20);
    assert_eq!(
        issues[19],
        json!({"line":"11","byte_offset":"88","column":"qty","kind":"null_not_allowed"})
    );

    fs::write(&path, "id,qty\n1,8\n").unwrap();
    let report = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(report["invalid_cells"], "0");
    assert_eq!(report["invalid_rows"], "0");
    assert_eq!(report["issues"], json!([]));
    assert_eq!(report["issues_truncated"], false);
    for malformed in [
        "id,wrong\n1,2\n",
        "id,qty\n1,2,3\n",
        "id,qty\n1,\"unterminated",
    ] {
        fs::write(&path, malformed).unwrap();
        let result = run_cli(&roots.0, &args).await;
        assert!(!result.status.success() && result.stdout.is_empty());
        assert!(String::from_utf8_lossy(&result.stderr).contains("IMPORT_RECORD"));
    }
}

#[tokio::test]
async fn csv_schema_diagnostics_refuse_inputs_beyond_existing_bounds() {
    let roots = Roots::new();
    fs::write(
        roots.0.join("schema.json"),
        r#"{"name":"Stock","primary_key":"id","columns":[{"name":"id","type":"int64","nullable":false}]}"#,
    )
    .unwrap();
    let path = roots.0.join("sheet.csv");
    let args = [
        "diagnose-csv-snapshot",
        "--schema",
        "schema.json",
        "--input",
        "sheet.csv",
    ];
    fs::write(&path, format!("id\n{}", "0\n".repeat(100_001))).unwrap();
    let refused = run_cli(&roots.0, &args).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("snapshot exceeds the source key limit")
    );
    fs::File::create(&path)
        .unwrap()
        .set_len(16 * 1024 * 1024 + 1)
        .unwrap();
    let refused = run_cli(&roots.0, &args).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("IMPORT_LIMIT"));
    fs::write(&path, "id\n0\n").unwrap();
    fs::File::create(roots.0.join("schema.json"))
        .unwrap()
        .set_len(64 * 1024 + 1)
        .unwrap();
    let refused = run_cli(&roots.0, &args).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("IMPORT_LIMIT"));
}

#[tokio::test]
async fn csv_profile_infers_exact_types_and_reports_key_problems_without_cells() {
    let roots = Roots::new();
    let csv = concat!(
        "\u{feff}SKU,Units,Price,Active,Checked at,Notes,Mixed\r\n",
        "001,7,9.50,true,2026-12-12T18:00:00Z,\"private cell marker\r\nsecond line\",1.0\r\n",
        "001,null,10.00,false,2026-12-12T18:00:00+05:30,null,2.00\r\n",
        "\"\",8,-12.50,true,2026-12-13T00:00:00Z,\"null\",3.0\r\n",
        "null,9,1.50,false,null,,4.00\r\n",
    );
    fs::write(roots.0.join("sheet.csv"), csv).unwrap();
    let args = [
        "profile-csv-snapshot",
        "--input",
        "sheet.csv",
        "--table-name",
        "Warehouse",
        "--primary-key",
        "SKU",
    ];
    let output = run_cli(&roots.0, &args).await;
    let document = submit_receipt(output);
    assert_eq!(document["kind"], "rowvane-csv-snapshot-profile-v1");
    assert_eq!(document["total_rows"], "4");
    assert_eq!(
        document["primary_key"],
        json!({"column":"SKU","null_rows":"1","empty_rows":"1","duplicate_rows":"1"})
    );
    let columns = document["columns"].as_array().unwrap();
    assert_eq!(
        columns
            .iter()
            .map(|column| column["suggested_type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "text",
            "int64",
            "decimal(4,2)",
            "bool",
            "timestamp_utc",
            "text",
            "text"
        ]
    );
    assert_eq!(columns[1]["null_rows"], "1");
    assert_eq!(columns[5]["null_rows"], "1");
    assert_eq!(columns[5]["empty_rows"], "1");
    assert!(!document.to_string().contains("private cell marker"));
    assert!(!document.to_string().contains("001"));
    assert!(!roots.0.join("runtime/session.json").exists());
    assert!(!roots.0.join("schema.json").exists());
}

#[tokio::test]
async fn csv_profile_key_issues_locate_physical_records_without_exposing_keys() {
    let roots = Roots::new();
    let records = [
        "\u{feff}sku,note\r\n",
        "private-key,\"private note\r\nsecond line\"\r\n",
        "null,missing\r\n",
        "\"\",empty\r\n",
        "private-key,repeated\r\n",
        "\"null\",literal\r\n",
        "\"null\",repeated literal\r\n",
        ",repeated empty\r\n",
        "0019,padded\r\n",
        "19,different\r\n",
    ];
    fs::write(roots.0.join("sheet.csv"), records.concat()).unwrap();
    let args = [
        "profile-csv-snapshot",
        "--input",
        "sheet.csv",
        "--table-name",
        "Stock",
        "--primary-key",
        "sku",
    ];
    let legacy = submit_receipt(run_cli(&roots.0, &args).await);
    let mut report = submit_receipt(
        run_cli(
            &roots.0,
            &[args.as_slice(), &["--key-issues", "yes"]].concat(),
        )
        .await,
    );
    let position = |record: usize, line: usize| {
        json!({
            "line": line.to_string(),
            "byte_offset": records[..record].iter().map(|text| text.len()).sum::<usize>().to_string(),
        })
    };
    let issue = |record, line, kind: &str, first: Option<Value>| {
        let mut value = position(record, line);
        value["kind"] = json!(kind);
        if let Some(first) = first {
            value["first_occurrence"] = first;
        }
        value
    };
    assert_eq!(report["kind"], "rowvane-csv-snapshot-profile-v2");
    assert_eq!(report["key_issues_truncated"], false);
    assert_eq!(
        report["key_issues"],
        json!([
            issue(2, 4, "null", None),
            issue(3, 5, "empty", None),
            issue(4, 6, "duplicate", Some(position(1, 2))),
            issue(6, 8, "duplicate", Some(position(5, 7))),
            issue(7, 9, "empty_duplicate", Some(position(3, 5))),
        ])
    );
    assert_eq!(
        report["primary_key"],
        json!({
            "column":"sku","null_rows":"1","empty_rows":"2","duplicate_rows":"3"
        })
    );
    assert!(!report.to_string().contains("private-key"));
    assert!(!report.to_string().contains("private note"));
    report["kind"] = json!("rowvane-csv-snapshot-profile-v1");
    report.as_object_mut().unwrap().remove("key_issues");
    report
        .as_object_mut()
        .unwrap()
        .remove("key_issues_truncated");
    assert_eq!(legacy, report);
    let invalid = run_cli(
        &roots.0,
        &[args.as_slice(), &["--key-issues", "no"]].concat(),
    )
    .await;
    assert!(!invalid.status.success() && invalid.stdout.is_empty());
    assert!(!roots.0.join("runtime/session.json").exists());
}

#[tokio::test]
async fn csv_profile_key_issues_truncate_locations_and_keep_exact_counts() {
    let roots = Roots::new();
    fs::write(
        roots.0.join("sheet.csv"),
        format!("id\n{}", "x\n".repeat(26)),
    )
    .unwrap();
    let args = [
        "profile-csv-snapshot",
        "--input",
        "sheet.csv",
        "--table-name",
        "Stock",
        "--primary-key",
        "id",
        "--key-issues",
        "yes",
    ];
    let report = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(report["primary_key"]["duplicate_rows"], "25");
    assert_eq!(report["key_issues_truncated"], true);
    let issues = report["key_issues"].as_array().unwrap();
    assert_eq!(issues.len(), 20);
    for (index, issue) in issues.iter().enumerate() {
        assert_eq!(
            *issue,
            json!({
                "kind":"duplicate","line":(index + 3).to_string(),"byte_offset":(index * 2 + 5).to_string(),
                "first_occurrence":{"line":"2","byte_offset":"3"},
            })
        );
    }
    fs::write(roots.0.join("sheet.csv"), "id\n1\n2\n").unwrap();
    let report = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(report["key_issues_truncated"], false);
    assert_eq!(report["key_issues"], json!([]));
}

#[tokio::test]
async fn a_profiled_schema_prepares_the_original_clean_csv_and_does_not_clobber() {
    let roots = Roots::new();
    let csv = "Order,Price,Flag,At\n1,14.00,true,2026-12-12T18:00:00Z\n2,-2.50,false,null\n";
    fs::write(roots.0.join("sheet.csv"), csv).unwrap();
    let args = [
        "profile-csv-snapshot",
        "--input",
        "sheet.csv",
        "--table-name",
        "Orders",
        "--primary-key",
        "Order",
        "--schema-output",
        "schema.json",
    ];
    let document = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(document["primary_key"]["duplicate_rows"], "0");
    assert_eq!(document["columns"][0]["suggested_type"], "int64");
    let path = roots.0.join("schema.json");
    let original = fs::read(&path).unwrap();
    let schema: Value = serde_json::from_slice(&original).unwrap();
    assert_eq!(schema["columns"][3]["nullable"], true);
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let retained = run_cli(&roots.0, &args).await;
    assert!(!retained.status.success() && retained.stdout.is_empty());
    assert_eq!(fs::read(&path).unwrap(), original);
    let plan = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-csv-snapshot",
                "--schema",
                "schema.json",
                "--input",
                "sheet.csv",
            ],
        )
        .await,
    );
    assert_eq!(plan["total_rows"], "2");
    assert!(!roots.0.join("runtime/session.json").exists());
}

#[tokio::test]
async fn csv_profile_refuses_bad_records_and_the_row_limit_before_publishing_schema() {
    let roots = Roots::new();
    let args = [
        "profile-csv-snapshot",
        "--input",
        "sheet.csv",
        "--table-name",
        "Orders",
        "--primary-key",
        "id",
        "--schema-output",
        "schema.json",
    ];
    let path = roots.0.join("sheet.csv");
    fs::write(&path, "id,note\n1,\"private unfinished marker\n").unwrap();
    let malformed = run_cli(&roots.0, &args).await;
    assert!(!malformed.status.success() && malformed.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&malformed.stderr);
    assert!(stderr.contains("line 2, byte 8"));
    assert!(!stderr.contains("private unfinished marker"));
    assert!(!roots.0.join("schema.json").exists());
    fs::write(&path, format!("id\n{}", "1\n".repeat(100_001))).unwrap();
    let too_many = run_cli(&roots.0, &args).await;
    assert!(!too_many.status.success() && too_many.stdout.is_empty());
    assert!(String::from_utf8_lossy(&too_many.stderr).contains("SNAPSHOT_PROFILE_LIMIT"));
    assert!(!roots.0.join("schema.json").exists());
    fs::File::create(&path)
        .unwrap()
        .set_len(16 * 1024 * 1024 + 1)
        .unwrap();
    let too_large = run_cli(&roots.0, &args).await;
    assert!(!too_large.status.success() && too_large.stdout.is_empty());
    assert!(String::from_utf8_lossy(&too_large.stderr).contains("IMPORT_LIMIT"));
    assert!(!roots.0.join("schema.json").exists());
}

#[tokio::test]
async fn csv_profile_preserves_values_beyond_the_base_decimal_precision() {
    let roots = Roots::new();
    let csv = format!(
        "id,AtLimit,AboveLimit,WideNumber\n1,{}.99,{}.99,{}\n",
        "9".repeat(26),
        "9".repeat(27),
        "9".repeat(38)
    );
    fs::write(roots.0.join("wide.csv"), csv).unwrap();
    let report = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "profile-csv-snapshot",
                "--input",
                "wide.csv",
                "--table-name",
                "Orders",
                "--primary-key",
                "id",
                "--schema-output",
                "wide.schema.json",
            ],
        )
        .await,
    );
    assert_eq!(report["columns"][1]["suggested_type"], "decimal(28,2)");
    assert_eq!(report["columns"][2]["suggested_type"], "text");
    assert_eq!(report["columns"][3]["suggested_type"], "text");
    let plan = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-csv-snapshot",
                "--schema",
                "wide.schema.json",
                "--input",
                "wide.csv",
            ],
        )
        .await,
    );
    assert_eq!(plan["total_rows"], "1");
}

#[tokio::test]
async fn csv_import_review_checks_the_original_file_and_reports_only_plan_metadata() {
    let roots = Roots::new();
    let csv =
        "sku,note\r\n001,\"private first line\r\nsecond line\"\r\n002,\"null\"\r\n003,null\r\n";
    let csv_path = roots.0.join("stock.csv");
    fs::write(&csv_path, csv).unwrap();
    submit_receipt(
        run_cli(
            &roots.0,
            &[
                "profile-csv-snapshot",
                "--input",
                "stock.csv",
                "--table-name",
                "Stock from sheet",
                "--primary-key",
                "sku",
                "--schema-output",
                "stock.schema.json",
            ],
        )
        .await,
    );
    let prepared = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-csv-snapshot",
                "--schema",
                "stock.schema.json",
                "--input",
                "stock.csv",
                "--batch-rows",
                "2",
                "--output",
                "stock.plan.json",
            ],
        )
        .await,
    );
    let review_args = [
        "review-csv-snapshot",
        "--plan",
        "stock.plan.json",
        "--input",
        "stock.csv",
    ];
    let review = submit_receipt(run_cli(&roots.0, &review_args).await);
    assert_eq!(
        review,
        json!({
            "kind": "rowvane-csv-snapshot-review-v1",
            "file_sha256": format!("{:x}", Sha256::digest(csv)),
            "file_bytes": csv.len().to_string(),
            "table_name": "Stock from sheet",
            "table_id": prepared["table_id"],
            "source_id": prepared["source_id"],
            "total_rows": "3",
            "transactions": "2",
            "largest_transaction_rows": "2",
            "primary_key": "sku",
            "columns": [
                {"name": "sku", "type": "text", "nullable": false},
                {"name": "note", "type": "text", "nullable": true},
            ],
        })
    );
    assert!(!roots.0.join("runtime/session.json").exists());
    assert!(!roots.0.join("runtime/imports").exists());

    fs::write(&csv_path, csv.replace("001", "009")).unwrap();
    let altered = run_cli(&roots.0, &review_args).await;
    assert!(!altered.status.success() && altered.stdout.is_empty());
    assert!(String::from_utf8_lossy(&altered.stderr).contains("IMPORT_NEEDS_RECONCILIATION"));

    fs::write(&csv_path, csv).unwrap();
    let plan_path = roots.0.join("stock.plan.json");
    let mut plan: Value = serde_json::from_slice(&fs::read(&plan_path).unwrap()).unwrap();
    plan["total_rows"] = json!("4");
    plan["import_manifest"]
        .as_object_mut()
        .unwrap()
        .remove("transaction_rows");
    fs::write(&plan_path, plan.to_string()).unwrap();
    let forged = run_cli(&roots.0, &review_args).await;
    assert!(!forged.status.success() && forged.stdout.is_empty());
    assert!(String::from_utf8_lossy(&forged.stderr).contains("SNAPSHOT_PLAN_INPUT"));
}

#[tokio::test]
async fn csv_resume_check_matches_a_lost_batch_receipt_after_restart() {
    let roots = Roots::new();
    let input = "sku\n001\n002\n003\n";
    fs::write(roots.0.join("resume.csv"), input).unwrap();
    fs::write(roots.0.join("resume.schema.json"), json!({
        "name":"resume stock","primary_key":"sku","columns":[{"name":"sku","type":"text","nullable":false}],
    }).to_string()).unwrap();
    let prepared = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-csv-snapshot",
                "--schema",
                "resume.schema.json",
                "--input",
                "resume.csv",
                "--batch-rows",
                "2",
                "--output",
                "resume.plan.json",
            ],
        )
        .await,
    );
    let plan = fs::read(roots.0.join("resume.plan.json")).unwrap();
    let mut command = [
        "ingest-live-file",
        "--runtime-dir",
        "runtime",
        "--plan",
        "resume.plan.json",
        "--input",
        "resume.csv",
    ];
    let (address, _, stop, daemon) = start_client_server(&roots).await;
    submit_receipt(
        run_cli(
            &roots.0,
            &[
                "apply-catalog",
                "--runtime-dir",
                "runtime",
                "--plan",
                "resume.plan.json",
            ],
        )
        .await,
    );
    let session_path = roots.0.join("runtime/session.json");
    let session = fs::read(&session_path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relayed: Value = serde_json::from_slice(&session).unwrap();
    relayed["address"] = json!(listener.local_addr().unwrap().to_string());
    fs::write(&session_path, relayed.to_string()).unwrap();
    let relay = tokio::spawn(drop_first_reply(
        listener,
        address,
        "POST /api/v1/source-batches ",
        true,
    ));
    let interrupted = run_cli(&roots.0, &command).await;
    assert!(!interrupted.status.success() && interrupted.stdout.is_empty());
    assert!(String::from_utf8_lossy(&interrupted.stderr).contains("OUTCOME_UNKNOWN"));
    let receipt = relay.await.unwrap().unwrap()["receipt"].clone();
    let progress = roots.0.join(format!(
        "runtime/imports/{}-0/progress.json",
        prepared["source_id"].as_str().unwrap()
    ));
    let before = fs::read(&progress).unwrap();
    stop.send(()).unwrap();
    daemon.await.unwrap().unwrap();

    let (address, auth, stop, daemon) = start_client_server(&roots).await;
    command[0] = "check-csv-import";
    let checked = submit_receipt(run_cli(&roots.0, &command).await);
    assert_eq!(checked["kind"], "rowvane-csv-import-check-v1");
    assert_eq!(
        checked["file_sha256"],
        format!("{:x}", Sha256::digest(input))
    );
    assert_eq!(
        checked["plan_sha256"],
        format!("{:x}", Sha256::digest(&plan))
    );
    assert_eq!(checked["table_id"], prepared["table_id"]);
    assert_eq!(checked["progress"]["source_id"], prepared["source_id"]);
    assert_eq!(checked["progress"]["state"], "committed_pending");
    assert_eq!(checked["progress"]["confirmed_offset"], "0");
    assert_eq!(checked["progress"]["source_offset"], "1");
    assert_eq!(checked["progress"]["remaining_records"], 1);
    assert_eq!(
        checked["retained_receipt"],
        json!({"offset":receipt["offset"],"commit":receipt["commit"]})
    );
    assert!(!checked.to_string().contains("\"001\""));
    assert_eq!(fs::read(&progress).unwrap(), before);
    let mut modified: Value = serde_json::from_slice(&plan).unwrap();
    modified["import_manifest"]["transaction_rows"] = json!([1, 2]);
    fs::write(roots.0.join("regrouped.plan.json"), modified.to_string()).unwrap();
    let mut regrouped = command;
    regrouped[4] = "regrouped.plan.json";
    let refused = run_cli(&roots.0, &regrouped).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains(
        "IMPORT_NEEDS_RECONCILIATION: saved progress belongs to a different import plan"
    ));
    fs::write(roots.0.join("altered.csv"), "sku\n009\n002\n003\n").unwrap();
    let mut changed_csv = command;
    changed_csv[6] = "altered.csv";
    let refused = run_cli(&roots.0, &changed_csv).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&refused.stderr)
            .contains("IMPORT_NEEDS_RECONCILIATION: input file fingerprint differs")
    );
    assert_eq!(fs::read(&progress).unwrap(), before);
    let mut different_authority: Value = serde_json::from_slice(&before).unwrap();
    different_authority["binding"]["write_epoch"] = json!("ed775925-d930-48e9-bdfd-49409784dc51");
    fs::write(&progress, different_authority.to_string()).unwrap();
    let refused = run_cli(&roots.0, &command).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    let message = String::from_utf8_lossy(&refused.stderr);
    assert!(message.contains("IMPORT_NEEDS_RECONCILIATION: saved progress belongs to a different workspace or write authority"));
    assert!(!message.contains("ed775925") && !message.contains("resume.csv"));
    assert_eq!(
        fs::read_to_string(&progress).unwrap(),
        different_authority.to_string()
    );
    fs::write(&progress, before).unwrap();
    command[0] = "check-import";
    assert_eq!(
        checked["progress"],
        submit_receipt(run_cli(&roots.0, &command).await)
    );
    command[0] = "ingest-live-file";
    assert_eq!(
        submit_receipt(run_cli(&roots.0, &command).await)["high_water"],
        "2"
    );
    command[0] = "check-csv-import";
    let done = submit_receipt(run_cli(&roots.0, &command).await);
    assert_eq!(done["progress"]["state"], "complete");
    assert_eq!(done["progress"]["confirmed_offset"], "2");
    assert_eq!(done["progress"]["remaining_records"], 0);
    assert_eq!(done["retained_receipt"]["offset"], "2");
    let completed = fs::read(&progress).unwrap();
    let newer = catalog_fixture_post(
        address,
        &auth,
        "source-batches",
        json!({
            "source_id":prepared["source_id"],"epoch":"1","partition":0,"offset":"3","events":[
                {"revision":"1","change":{"op":"upsert","row":[{"type":"text","value":"004"}]}},
            ],
        }),
    )
    .await;
    let refused = run_cli(&roots.0, &command).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    let message = String::from_utf8_lossy(&refused.stderr);
    assert!(message.contains(
        "IMPORT_NEEDS_RECONCILIATION: source has advanced beyond the saved recoverable offset"
    ));
    assert!(message.contains("Compare the current source position"));
    assert!(!message.contains("004") && !message.contains("resume.plan.json"));
    assert_eq!(fs::read(&progress).unwrap(), completed);
    let status = submit_receipt(run_cli(&roots.0, &["status", "--runtime-dir", "runtime"]).await);
    assert_eq!(status["published_commit"], newer["published_commit"]);
    stop.send(()).unwrap();
    daemon.await.unwrap().unwrap();
}

#[tokio::test]
async fn offline_csv_plan_loads_original_sheet_into_a_fresh_workspace() {
    let roots = Roots::new();
    let schema = json!({
        "name":"Stock from sheet","primary_key":"SKU","columns":[
            {"name":"Stock note","type":"text","nullable":true},
            {"name":"SKU","type":"int64","nullable":false},
            {"name":"Amount","type":"decimal(28,4)","nullable":false},
            {"name":"Checked at","type":"timestamp_utc","nullable":false},
        ],
    });
    let csv = concat!(
        "\u{feff}\"Stock note\",\"SKU\",\"Amount\",\"Checked at\"\r\n",
        "\"étage\r\nbox\",2,9007199254740993.0001,9007199254740993\r\n",
        "null,1,-20.0000,-9007199254740993\r\n",
        "\"null\",3,0.0000,0\r\n",
    );
    fs::write(roots.0.join("sheet.schema.json"), schema.to_string()).unwrap();
    fs::write(roots.0.join("sheet.csv"), csv).unwrap();
    let prepare = [
        "prepare-csv-snapshot",
        "--schema",
        "sheet.schema.json",
        "--input",
        "sheet.csv",
        "--batch-rows",
        "2",
        "--output",
        "plan.json",
    ];
    let receipt = submit_receipt(run_cli(&roots.0, &prepare).await);
    let plan_path = roots.0.join("plan.json");
    let original_plan = fs::read(&plan_path).unwrap();
    let plan: Value = serde_json::from_slice(&original_plan).unwrap();
    assert!(!roots.0.join("runtime/session.json").exists());
    let table = receipt["table_id"].as_str().unwrap();
    let source = receipt["source_id"].as_str().unwrap();
    let digest = format!("{:x}", Sha256::digest(csv.as_bytes()));
    assert_eq!(receipt["total_rows"], "3");
    assert_eq!(receipt["file_sha256"], digest);
    assert!(receipt.get("catalog_manifest").is_none());
    assert_eq!(plan["catalog_manifest"]["tables"][0]["table_id"], table);
    assert_eq!(plan["import_manifest"]["source_id"], source);
    assert_eq!(plan["import_manifest"]["table_id"], table);
    assert_eq!(plan["import_manifest"]["file_sha256"], digest);
    assert_eq!(plan["import_manifest"]["transaction_rows"], json!([2, 1]));
    assert_eq!(
        plan["catalog_manifest"]["tables"][0]["definition"]["name"],
        "Stock from sheet"
    );
    assert_eq!(
        fs::metadata(&plan_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let occupied = run_cli(&roots.0, &prepare).await;
    assert!(!occupied.status.success());
    assert!(occupied.stdout.is_empty());
    assert_eq!(fs::read(&plan_path).unwrap(), original_plan);

    fs::write(
        roots.0.join("catalog.json"),
        plan["catalog_manifest"].to_string(),
    )
    .unwrap();
    fs::write(
        roots.0.join("import.json"),
        plan["import_manifest"].to_string(),
    )
    .unwrap();
    let (_, _, stop, task) = start_client_server(&roots).await;
    let catalog_args = [
        "apply-catalog",
        "--runtime-dir",
        "runtime",
        "--plan",
        "plan.json",
    ];
    let catalog_preview = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "check-catalog",
                "--runtime-dir",
                "runtime",
                "--plan",
                "plan.json",
            ],
        )
        .await,
    );
    assert_eq!(catalog_preview["published_commit"], "0");
    let mut mixed = plan.clone();
    mixed["import_manifest"]["columns"][0]["column_id"] =
        json!("73b2546c-7144-4ed0-925f-de367e1d7a10");
    fs::write(roots.0.join("mixed.json"), mixed.to_string()).unwrap();
    let invalid_plan = run_cli(
        &roots.0,
        &[
            "apply-catalog",
            "--runtime-dir",
            "runtime",
            "--plan",
            "mixed.json",
        ],
    )
    .await;
    assert!(!invalid_plan.status.success());
    assert!(invalid_plan.stdout.is_empty());
    assert!(String::from_utf8_lossy(&invalid_plan.stderr).contains("SNAPSHOT_PLAN_INPUT"));
    let mut ambiguous = catalog_args.to_vec();
    ambiguous.extend(["--manifest", "catalog.json"]);
    let refused = run_cli(&roots.0, &ambiguous).await;
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("exactly one"));
    let setup = submit_receipt(run_cli(&roots.0, &catalog_args).await);
    assert_eq!(setup["published_commit"], "1");
    let mut renamed = plan.clone();
    renamed["catalog_manifest"]["tables"][0]["definition"]["name"] = json!("Another table");
    fs::write(roots.0.join("renamed.json"), renamed.to_string()).unwrap();
    for command in ["check-import", "ingest-live-file"] {
        let refused = run_cli(
            &roots.0,
            &[
                command,
                "--runtime-dir",
                "runtime",
                "--plan",
                "renamed.json",
                "--input",
                "sheet.csv",
            ],
        )
        .await;
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("snapshot table name"));
    }
    let online = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-import",
                "--runtime-dir",
                "runtime",
                "--table",
                table,
                "--source",
                source,
                "--format",
                "csv_snapshot",
                "--mode",
                "versioned",
                "--input",
                "sheet.csv",
                "--batch-rows",
                "2",
            ],
        )
        .await,
    );
    assert_eq!(online, plan["import_manifest"]);
    let check = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "check-import",
                "--runtime-dir",
                "runtime",
                "--plan",
                "plan.json",
                "--input",
                "sheet.csv",
            ],
        )
        .await,
    );
    assert_eq!(check["remaining_records"], 3);
    fs::write(roots.0.join("altered.csv"), csv.replace("étage", "second")).unwrap();
    let wrong_file = run_cli(
        &roots.0,
        &[
            "ingest-live-file",
            "--runtime-dir",
            "runtime",
            "--plan",
            "plan.json",
            "--input",
            "altered.csv",
        ],
    )
    .await;
    assert!(!wrong_file.status.success());
    assert!(wrong_file.stdout.is_empty());
    let empty = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "inspect-table",
                "--runtime-dir",
                "runtime",
                "--table",
                table,
            ],
        )
        .await,
    );
    assert_eq!(empty["total_rows"], "0");
    assert_eq!(empty["published_commit"], setup["published_commit"]);

    let ingest = || {
        run_cli(
            &roots.0,
            &[
                "ingest-live-file",
                "--runtime-dir",
                "runtime",
                "--plan",
                "plan.json",
                "--input",
                "sheet.csv",
            ],
        )
    };
    let load = submit_receipt(ingest().await);
    assert_eq!(load["high_water"], "2");
    let inspect = || async {
        submit_receipt(
            run_cli(
                &roots.0,
                &[
                    "inspect-table",
                    "--runtime-dir",
                    "runtime",
                    "--table",
                    table,
                ],
            )
            .await,
        )
    };
    let copied = inspect().await;
    let cell = |kind, value| json!({"type":kind,"value":value});
    assert_eq!(
        copied["rows"],
        json!([
            [
                json!({"type":"text","value":null}),
                cell("int64", "1"),
                cell("decimal(28,4)", "-20.0000"),
                cell("timestamp_utc", "-9007199254740993")
            ],
            [
                cell("text", "étage\r\nbox"),
                cell("int64", "2"),
                cell("decimal(28,4)", "9007199254740993.0001"),
                cell("timestamp_utc", "9007199254740993")
            ],
            [
                cell("text", "null"),
                cell("int64", "3"),
                cell("decimal(28,4)", "0.0000"),
                cell("timestamp_utc", "0")
            ],
        ])
    );
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    let (_, _, stop, task) = start_client_server(&roots).await;
    let replay = submit_receipt(ingest().await);
    assert_eq!(replay["high_water"], load["high_water"]);
    let original = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "ingest-live-file",
                "--runtime-dir",
                "runtime",
                "--manifest",
                "import.json",
                "--input",
                "sheet.csv",
            ],
        )
        .await,
    );
    assert_eq!(original["high_water"], load["high_water"]);
    let recovered = inspect().await;
    assert_eq!(recovered["rows"], copied["rows"]);
    assert_eq!(recovered["published_commit"], copied["published_commit"]);
    assert_ne!(recovered["run_id"], copied["run_id"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn preparation_rejects_raw_row_errors_before_emitting_or_creating_a_plan() {
    let roots = Roots::new();
    let schema = json!({
        "name":"items","primary_key":"id","columns":[
            {"name":"id","type":"int64","nullable":false},
            {"name":"label","type":"text","nullable":true},
        ],
    });
    let csv_path = roots.0.join("sheet.csv");
    let schema_path = roots.0.join("sheet.schema.json");
    fs::write(&schema_path, schema.to_string()).unwrap();
    let flags = [
        "prepare-csv-snapshot",
        "--schema",
        "sheet.schema.json",
        "--input",
        "sheet.csv",
        "--output",
        "failed-plan.json",
    ];
    for (csv, problem) in [
        (
            "id,label\n1,first\n\"1\",second\n",
            "duplicate snapshot key",
        ),
        ("label,id\nfirst,1\n", "header"),
        ("id,label\nnull,empty key\n", "does not allow NULL"),
        ("id,label\n1,\"open quote\n", "CSV"),
    ] {
        fs::write(&csv_path, csv).unwrap();
        let refused = run_cli(&roots.0, &flags).await;
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(
            stderr
                .to_ascii_lowercase()
                .contains(&problem.to_ascii_lowercase()),
            "{stderr}"
        );
        assert!(!roots.0.join("failed-plan.json").exists());
    }
    fs::write(&csv_path, b"id,label\n1,\xff\n").unwrap();
    let invalid_encoding = run_cli(&roots.0, &flags).await;
    assert!(invalid_encoding.stdout.is_empty());
    assert!(!invalid_encoding.status.success());

    fs::write(&csv_path, b"id,label\n").unwrap();
    let header_only = submit_receipt(run_cli(&roots.0, &flags[..5]).await);
    assert_eq!(header_only["total_rows"], "0");
    assert_eq!(
        header_only["import_manifest"]["transaction_rows"],
        Value::Null
    );

    for invalid_schema in [
        json!({"name":"items","primary_key":"missing","columns":schema["columns"]}),
        json!({"name":"items","primary_key":"id","columns":[{"name":"id","type":"text","nullable":true}]}),
        json!({"name":"items","primary_key":"id","columns":[{"name":"id","type":"int128","nullable":false}]}),
    ] {
        fs::write(&schema_path, invalid_schema.to_string()).unwrap();
        let refused = run_cli(&roots.0, &flags).await;
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
        assert!(!roots.0.join("failed-plan.json").exists());
    }
    fs::write(&schema_path, schema.to_string()).unwrap();
    fs::File::create(&csv_path)
        .unwrap()
        .set_len(16 * 1024 * 1024 + 1)
        .unwrap();
    let too_large = run_cli(&roots.0, &flags).await;
    assert!(String::from_utf8_lossy(&too_large.stderr).contains("IMPORT_LIMIT"));
    assert!(!roots.0.join("failed-plan.json").exists());
    assert!(!roots.0.join("runtime/session.json").exists());
}

#[tokio::test]
async fn an_individual_snapshot_row_must_fit_the_encoded_request_even_when_its_csv_bytes_fit() {
    let roots = Roots::new();
    let extra_columns: Vec<_> = (0..12).map(|column| format!("note_{column}")).collect();
    let columns: Vec<_> = std::iter::once(json!({"name":"id","type":"int64","nullable":false}))
        .chain(
            extra_columns
                .iter()
                .map(|name| json!({"name":name,"type":"text","nullable":false})),
        )
        .collect();
    fs::write(
        roots.0.join("schema.json"),
        json!({
            "name":"items","primary_key":"id","columns":columns,
        })
        .to_string(),
    )
    .unwrap();
    let text = "\u{1}".repeat(16 * 1024);
    let mut csv = format!("id,{}\n1", extra_columns.join(","));
    for _ in extra_columns {
        csv.push_str(",\"");
        csv.push_str(&text);
        csv.push('"');
    }
    csv.push('\n');
    assert!(csv.len() < 1024 * 1024);
    fs::write(roots.0.join("oversize.csv"), &csv).unwrap();
    let refused = run_cli(
        &roots.0,
        &[
            "prepare-csv-snapshot",
            "--schema",
            "schema.json",
            "--input",
            "oversize.csv",
            "--batch-rows",
            "1",
        ],
    )
    .await;
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("encoded transaction"));
}

#[tokio::test]
async fn draft_schema_reads_exact_header_and_leaves_types_explicitly_editable() {
    let roots = Roots::new();
    let path = roots.0.join("sheet.csv");
    let header = "\u{feff}\"Label, \"\"note\"\"\",\"--SKU é\"\r\n";
    let mut sheet = header.as_bytes().to_vec();
    sheet.extend_from_slice(b"bad,\xff\r\n");
    fs::write(&path, sheet).unwrap();
    let options = [
        "draft-csv-schema",
        "--input",
        "sheet.csv",
        "--table-name",
        "--Stock from sheet",
        "--primary-key",
        "--SKU é",
    ];
    let schema = submit_receipt(run_cli(&roots.0, &options).await);
    assert_eq!(
        schema,
        json!({
            "name":"--Stock from sheet","primary_key":"--SKU é","columns":[
                {"name":"Label, \"note\"","type":"text","nullable":true},
                {"name":"--SKU é","type":"text","nullable":false},
            ],
        })
    );
    let mut save = options.to_vec();
    save.extend(["--output", "schema.json"]);
    submit_receipt(run_cli(&roots.0, &save).await);
    let schema_path = roots.0.join("schema.json");
    let bytes = fs::read(&schema_path).unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), schema);
    assert_eq!(
        fs::metadata(&schema_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert!(!run_cli(&roots.0, &save).await.status.success());
    assert_eq!(fs::read(&schema_path).unwrap(), bytes);

    let prepare = [
        "prepare-csv-snapshot",
        "--schema",
        "schema.json",
        "--input",
        "sheet.csv",
    ];
    let bad_row = run_cli(&roots.0, &prepare).await;
    assert!(!bad_row.status.success());
    assert!(bad_row.stdout.is_empty());
    fs::write(&path, format!("{header}\"text value\",\"first-key\"\r\n")).unwrap();
    let planned = submit_receipt(run_cli(&roots.0, &prepare).await);
    assert_eq!(planned["total_rows"], "1");
    assert_eq!(planned["import_manifest"]["transaction_rows"], Value::Null);

    for invalid_header in [
        "\"--SKU é\",--SKU é\r\n".as_bytes().to_vec(),
        "other,label\r\n".as_bytes().to_vec(),
        b"\"unfinished".to_vec(),
        b"\xff,other\r\n".to_vec(),
        [b"\"".as_slice(), &vec![b'a'; 64 * 1024], b"\"\n"].concat(),
    ] {
        fs::write(&path, invalid_header).unwrap();
        let rejected = run_cli(&roots.0, &options).await;
        assert!(!rejected.status.success());
        assert!(rejected.stdout.is_empty());
    }
    fs::write(&path, "\u{feff}\"Exact\r\ndescription\",--SKU é").unwrap();
    let header_only = submit_receipt(run_cli(&roots.0, &options).await);
    assert_eq!(header_only["columns"][0]["name"], "Exact\r\ndescription");
    fs::write(&path, header).unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(16 * 1024 * 1024 + 1)
        .unwrap();
    assert_eq!(submit_receipt(run_cli(&roots.0, &options).await), schema);
}

#[tokio::test]
async fn an_empty_snapshot_registers_once_and_checks_the_ungrouped_count_before_writes() {
    let roots = Roots::new();
    fs::write(roots.0.join("empty.csv"), b"id").unwrap();
    submit_receipt(
        run_cli(
            &roots.0,
            &[
                "draft-csv-schema",
                "--table-name",
                "empty",
                "--primary-key",
                "id",
                "--input",
                "empty.csv",
                "--output",
                "schema.json",
            ],
        )
        .await,
    );
    let mut plan = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "prepare-csv-snapshot",
                "--schema",
                "schema.json",
                "--input",
                "empty.csv",
            ],
        )
        .await,
    );
    assert_eq!(plan["total_rows"], "0");
    assert_eq!(plan["import_manifest"]["transaction_rows"], Value::Null);
    fs::write(roots.0.join("plan.json"), plan.to_string()).unwrap();
    let (_, _, stop, task) = start_client_server(&roots).await;
    let apply = submit_receipt(
        run_cli(
            &roots.0,
            &[
                "apply-catalog",
                "--runtime-dir",
                "runtime",
                "--plan",
                "plan.json",
            ],
        )
        .await,
    );
    let root = &roots.0;
    let import = |command: &'static str, path: &'static str| async move {
        run_cli(
            root,
            &[
                command,
                "--runtime-dir",
                "runtime",
                "--plan",
                path,
                "--input",
                "empty.csv",
            ],
        )
        .await
    };
    plan["total_rows"] = json!("1");
    fs::write(roots.0.join("wrong-count.json"), plan.to_string()).unwrap();
    for command in ["check-import", "ingest-live-file"] {
        let refused = import(command, "wrong-count.json").await;
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
        assert!(String::from_utf8_lossy(&refused.stderr).contains("snapshot row count"));
    }
    let check = submit_receipt(import("check-import", "plan.json").await);
    assert_eq!(check["state"], "not_registered");
    assert_eq!(check["remaining_records"], 0);
    assert_eq!(check["published_commit"], apply["published_commit"]);
    let loaded = submit_receipt(import("ingest-live-file", "plan.json").await);
    assert_eq!(loaded["high_water"], "0");
    let replay = submit_receipt(import("ingest-live-file", "plan.json").await);
    assert_eq!(replay, loaded);
    let complete = submit_receipt(import("check-import", "plan.json").await);
    assert_eq!(complete["state"], "complete");
    assert_eq!(complete["published_commit"], loaded["published_commit"]);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn compare_csv_snapshots_counts_typed_keys_and_binds_exact_bytes() {
    let roots = Roots::new();
    let schema = r#"{"name":"Stock","primary_key":"id","columns":[{"name":"id","type":"int64","nullable":false},{"name":"qty","type":"int64","nullable":false},{"name":"note","type":"text","nullable":true},{"name":"at","type":"timestamp_utc","nullable":false}]}"#;
    let before = [
        "\u{feff}id,qty,note,at\r\n",
        "9007199254740993,7,\"private multiline\r\nmarker\",2026-12-12T18:00:00Z\r\n",
        "-9223372036854775808,1,private absent,2026-12-12T18:00:00Z\r\n",
        "9223372036854775807,5,null,2026-12-12T18:00:00Z\r\n",
    ];
    let after = [
        "id,qty,note,at\r\n",
        "9223372036854775807,6,\"null\",2026-12-12T19:00:00+01:00\r\n",
        "9007199254740992,2,private added,2026-12-12T18:00:00Z\r\n",
        "9007199254740993,7,\"private multiline\r\nmarker\",2026-12-12T19:00:00+01:00\r\n",
    ];
    fs::write(roots.0.join("schema.json"), schema).unwrap();
    fs::write(roots.0.join("before.csv"), before.concat()).unwrap();
    fs::write(roots.0.join("after.csv"), after.concat()).unwrap();
    let args = [
        "compare-csv-snapshots",
        "--schema",
        "schema.json",
        "--before",
        "before.csv",
        "--after",
        "after.csv",
    ];
    let report = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(report["kind"], "rowvane-csv-snapshot-comparison-v1");
    assert_eq!(
        report["schema_sha256"],
        format!("{:x}", Sha256::digest(schema.as_bytes()))
    );
    assert_eq!(report["schema_bytes"], schema.len().to_string());
    assert_eq!(report["table_name"], "Stock");
    assert_eq!(report["primary_key"], "id");
    assert_eq!(
        report["before_sha256"],
        format!("{:x}", Sha256::digest(before.concat().as_bytes()))
    );
    assert_eq!(
        report["after_sha256"],
        format!("{:x}", Sha256::digest(after.concat().as_bytes()))
    );
    assert_eq!(report["before_bytes"], before.concat().len().to_string());
    assert_eq!(report["after_bytes"], after.concat().len().to_string());
    for (field, expected) in [
        ("before_rows", "3"),
        ("after_rows", "3"),
        ("added_rows", "1"),
        ("changed_rows", "1"),
        ("absent_rows", "1"),
        ("unchanged_rows", "1"),
    ] {
        assert_eq!(report[field], expected, "{field}");
    }
    assert_eq!(
        report["columns"],
        json!([
            {"name":"id","type":"int64","nullable":false,"changed_rows":"0"},
            {"name":"qty","type":"int64","nullable":false,"changed_rows":"1"},
            {"name":"note","type":"text","nullable":true,"changed_rows":"1"},
            {"name":"at","type":"timestamp_utc","nullable":false,"changed_rows":"0"},
        ])
    );
    let position = |records: &[&str], index: usize| {
        json!({
            "line":(1 + records[..index].iter().map(|r| r.bytes().filter(|b| *b == b'\n').count()).sum::<usize>()).to_string(),
            "byte_offset":records[..index].iter().map(|r| r.len()).sum::<usize>().to_string(),
        })
    };
    assert_eq!(
        report["changes"],
        json!([
            {"kind":"absent","before":position(&before, 2),"after":null},
            {"kind":"added","before":null,"after":position(&after, 2)},
            {"kind":"changed","before":position(&before, 3),"after":position(&after, 1)},
        ])
    );
    assert_eq!(report["changes_truncated"], false);
    let encoded = report.to_string();
    for private in [
        "private multiline",
        "private absent",
        "private added",
        "9007199254740993",
        "9223372036854775807",
    ] {
        assert!(!encoded.contains(private), "comparison leaked a cell");
    }
    assert_eq!(
        fs::read(roots.0.join("before.csv")).unwrap(),
        before.concat().as_bytes()
    );
    assert_eq!(
        fs::read(roots.0.join("after.csv")).unwrap(),
        after.concat().as_bytes()
    );
    assert_eq!(
        fs::read(roots.0.join("schema.json")).unwrap(),
        schema.as_bytes()
    );
    assert_eq!(fs::read_dir(roots.0.join("runtime")).unwrap().count(), 0);

    // The new bytes retain the same size but now match the earlier quantity.
    fs::write(
        roots.0.join("after.csv"),
        after.concat().replacen("5807,6,", "5807,5,", 1),
    )
    .unwrap();
    fs::write(roots.0.join("schema.json"), format!("{schema} ")).unwrap();
    let next = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(next["after_bytes"], report["after_bytes"]);
    assert_ne!(next["after_sha256"], report["after_sha256"]);
    assert_ne!(next["schema_sha256"], report["schema_sha256"]);
    assert_eq!(next["columns"][1]["changed_rows"], "0");
    assert_eq!(next["columns"][2]["changed_rows"], "1");
}

#[tokio::test]
async fn compare_csv_snapshots_rejects_bad_keys_partial_records_and_invalid_types_on_either_side() {
    let roots = Roots::new();
    fs::write(roots.0.join("schema.json"), r#"{"name":"Stock","primary_key":"code","columns":[{"name":"code","type":"text","nullable":false},{"name":"qty","type":"int64","nullable":false}]}"#).unwrap();
    let args = [
        "compare-csv-snapshots",
        "--schema",
        "schema.json",
        "--before",
        "before.csv",
        "--after",
        "after.csv",
    ];
    let good = "code,qty\n\"null\",8\n001,9\n";
    for bad in [
        "",
        "code,wrong\n001,9\n",
        "code,qty\nnull,1\n",
        "code,qty\n001,9\n\"001\",10\n",
        "code,qty\n001,PRIVATE_CELL\n",
        "code,qty\n001,",
        "code,qty\n001,\"unterminated",
        "code,qty\n001,9,PRIVATE_CELL\n",
    ] {
        for invalid_side in ["before.csv", "after.csv"] {
            fs::write(roots.0.join("before.csv"), good).unwrap();
            fs::write(roots.0.join("after.csv"), good).unwrap();
            fs::write(roots.0.join(invalid_side), bad).unwrap();
            let refused = run_cli(&roots.0, &args).await;
            assert!(
                !refused.status.success() && refused.stdout.is_empty(),
                "{invalid_side} unexpectedly accepted"
            );
            let error = String::from_utf8_lossy(&refused.stderr);
            assert!(!error.contains("PRIVATE_CELL"));
        }
    }

    // A quoted literal "null" is a valid text key and header-only is a valid
    // explicitly chosen empty snapshot. Neither can imply a live deletion.
    fs::write(roots.0.join("before.csv"), good).unwrap();
    fs::write(roots.0.join("after.csv"), "code,qty\n").unwrap();
    let report = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(report["after_rows"], "0");
    assert_eq!(report["absent_rows"], "2");
    assert_eq!(report["added_rows"], "0");
    fs::write(roots.0.join("before.csv"), "code,qty\n").unwrap();
    let report = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(report["before_rows"], "0");
    assert_eq!(report["after_rows"], "0");
    assert_eq!(report["changes"], json!([]));
}

#[tokio::test]
async fn reviewed_csv_snapshots_require_exact_schema_objects() {
    let roots = Roots::new();
    fs::write(roots.0.join("before.csv"), "id\n1\n").unwrap();
    fs::write(roots.0.join("after.csv"), "id\n2\n").unwrap();
    let comparison = [
        "compare-csv-snapshots",
        "--schema",
        "schema.json",
        "--before",
        "before.csv",
        "--after",
        "after.csv",
    ];
    let diagnostics = [
        "diagnose-csv-snapshot",
        "--schema",
        "schema.json",
        "--input",
        "before.csv",
    ];
    for schema in [
        r#"["Stock","id",[{"name":"id","type":"int64","nullable":false}]]"#,
        r#"{"name":"Stock","primary_key":"id","columns":[["id","int64",false]]}"#,
        r#"{"name":"Stock","primary_key":"id","columns":[{"name":"id","name":"id","type":"int64","nullable":false}]}"#,
        r#"{"name":"Stock","primary_key":"id","columns":[{"name":"id","type":"int64","nullable":false,"extra":true}]}"#,
    ] {
        fs::write(roots.0.join("schema.json"), schema).unwrap();
        for command in [comparison.as_slice(), diagnostics.as_slice()] {
            let refused = run_cli(&roots.0, command).await;
            assert!(
                !refused.status.success() && refused.stdout.is_empty(),
                "accepted malformed schema in {}",
                command[0]
            );
            assert!(String::from_utf8_lossy(&refused.stderr).contains("SNAPSHOT_SCHEMA"));
        }
    }
    // Object property order, JSON whitespace and escaped strings do not change
    // the typed schema, but the comparison binds the exact bytes supplied.
    let valid = r#" { "columns" : [ { "nullable" : false, "type" : "int64", "name" : "\u0069d" } ],
         "primary_key" : "id", "name" : "Stock" } "#;
    fs::write(roots.0.join("schema.json"), valid).unwrap();
    let report = submit_receipt(run_cli(&roots.0, &comparison).await);
    assert_eq!(
        report["schema_sha256"],
        format!("{:x}", Sha256::digest(valid.as_bytes()))
    );
    assert_eq!(report["added_rows"], "1");
    assert_eq!(report["absent_rows"], "1");
    let report = submit_receipt(run_cli(&roots.0, &diagnostics).await);
    assert_eq!(report["invalid_cells"], "0");
}

#[tokio::test]
async fn compare_csv_snapshots_bounds_samples_and_refuses_excess_rows_files_and_index_scratch() {
    let roots = Roots::new();
    fs::write(roots.0.join("schema.json"), r#"{"name":"Stock","primary_key":"code","columns":[{"name":"code","type":"text","nullable":false}]}"#).unwrap();
    let args = [
        "compare-csv-snapshots",
        "--schema",
        "schema.json",
        "--before",
        "before.csv",
        "--after",
        "after.csv",
    ];
    fs::write(roots.0.join("before.csv"), "code\n").unwrap();
    let added = format!(
        "code\n{}",
        (0..23).map(|i| format!("{i:03}\n")).collect::<String>()
    );
    fs::write(roots.0.join("after.csv"), added).unwrap();
    let report = submit_receipt(run_cli(&roots.0, &args).await);
    assert_eq!(report["added_rows"], "23");
    assert_eq!(report["changes_truncated"], true);
    assert_eq!(report["changes"].as_array().unwrap().len(), 20);
    assert_eq!(
        report["changes"][19],
        json!({
            "kind":"added","before":null,"after":{"line":"21","byte_offset":"81"},
        })
    );
    fs::write(
        roots.0.join("after.csv"),
        format!(
            "code\n{}",
            (0..100_001).map(|i| format!("{i}\n")).collect::<String>()
        ),
    )
    .unwrap();
    let refused = run_cli(&roots.0, &args).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("source key limit"));

    fs::File::create(roots.0.join("after.csv"))
        .unwrap()
        .set_len(16 * 1024 * 1024 + 1)
        .unwrap();
    let refused = run_cli(&roots.0, &args).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("IMPORT_LIMIT"));

    // Both snapshots independently fit 16 MiB and 100k keys, but retaining
    // their long typed keys and record indexes would exceed 32 MiB scratch.
    let long = format!(
        "code\n{}",
        (0..95_000)
            .map(|i| format!("{i:05}{}\n", "x".repeat(162)))
            .collect::<String>()
    );
    assert!(long.len() < 16 * 1024 * 1024);
    fs::write(roots.0.join("before.csv"), &long).unwrap();
    fs::write(roots.0.join("after.csv"), &long).unwrap();
    let refused = run_cli(&roots.0, &args).await;
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("SNAPSHOT_COMPARE_LIMIT"));
}
