use super::*;
use serde_json::json;
use tokio::net::TcpListener;

async fn relay_at_moving_cuts(
    listener: TcpListener,
    address: SocketAddr,
    auth: &str,
    producer_base: u64,
    advances: &[bool],
) {
    let (stream, _) = listener.accept().await.unwrap();
    let (stream, first, forwarded) = relay_request(stream, address).await;
    assert!(first.starts_with("GET /api/v1/status "));
    let (code, reply) = exchange_text(address, &forwarded).await;
    relay_reply(stream, code, &reply).await;
    for (index, advance) in advances.iter().enumerate() {
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, first, forwarded) = relay_request(stream, address).await;
        assert!(first.starts_with("POST /api/v1/queries/validate "));
        let (code, validation) = exchange_text(address, &forwarded).await;
        assert_eq!(code, 200, "{validation}");
        if *advance {
            let producer = format!(
                "04ca7a82-65c3-480b-a65a-{:012x}",
                producer_base + index as u64
            );
            catalog_fixture_post(
                address,
                auth,
                "producers",
                json!({"producer_id":producer,"definition":{"label":"Concurrent catalog commit"}}),
            )
            .await;
        }
        relay_reply(stream, code, &validation).await;
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, first, forwarded) = relay_request(stream, address).await;
        assert!(first.starts_with("GET /api/v1/catalog "));
        let (code, catalog) = exchange_text(address, &forwarded).await;
        relay_reply(stream, code, &catalog).await;
    }
}

#[tokio::test]
async fn prepares_only_one_checked_cut_and_never_emits_a_request_after_refusal() {
    let roots = Roots::new();
    let (address, auth, stop, task) = start_client_server(&roots).await;
    let table = "1060cee2-24b0-470a-901e-6eb59f739e97";
    let column = "1060cee2-24b0-470a-901e-6eb59f739e98";
    let view = "1060cee2-24b0-470a-901e-6eb59f739e99";
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"items","primary_key_column_id":column,
            "columns":[{"column_id":column,"name":"id","type":"int64","nullable":false}]},
        }),
    )
    .await;
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({"view_id":view,"name":"Stock","sql":"SELECT id FROM items"}),
    )
    .await;
    let file = roots.0.join("draft.sql");
    fs::write(&file, "SELECT COUNT(*) AS total FROM items").unwrap();
    let root = &roots.0;
    let prepare = |flag, selector| async move {
        run_cli(
            root,
            &[
                "prepare-view",
                "--runtime-dir",
                "runtime",
                "--input",
                "draft.sql",
                flag,
                selector,
            ],
        )
        .await
    };
    let session_path = roots.0.join("runtime/session.json");
    let session = fs::read(&session_path).unwrap();
    let wire_session: Value = serde_json::from_slice(&session).unwrap();
    let redirect = |listener: &TcpListener| {
        let mut relay = wire_session.clone();
        relay["address"] = json!(listener.local_addr().unwrap().to_string());
        fs::write(&session_path, relay.to_string()).unwrap();
    };

    let prepared = submit_receipt(prepare("--view", view).await);
    assert_eq!(prepared["view_id"], view);
    assert_eq!(prepared["expected_commit"], "2");
    assert_eq!(prepared["expected_generation"], "1");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    redirect(&listener);
    let accept = relay_at_moving_cuts(listener, address, &auth, 10, &[true, false]);
    let ((), retried) = timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(accept, prepare("--view-name", "Stock"))
    })
    .await
    .unwrap();
    let retried = submit_receipt(retried);
    assert_eq!(retried["view_id"], view);
    assert_eq!(retried["expected_commit"], "3");
    assert_eq!(retried["expected_generation"], "1");
    assert_ne!(retried["operation_id"], prepared["operation_id"]);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    redirect(&listener);
    let moving = relay_at_moving_cuts(listener, address, &auth, 20, &[true, true, true]);
    let ((), refused) = timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(moving, prepare("--view-name", "Stock"))
    })
    .await
    .unwrap();
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("QUERY_CUT_CHANGED"));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    redirect(&listener);
    let disconnect = async {
        for prefix in [
            "GET /api/v1/status ",
            "POST /api/v1/queries/validate ",
            "GET /api/v1/catalog ",
        ] {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, first, forwarded) = relay_request(stream, address).await;
            assert!(first.starts_with(prefix));
            let (code, reply) = exchange_text(address, &forwarded).await;
            if prefix.starts_with("GET /api/v1/catalog") {
                fs::write(&session_path, &session).unwrap();
            }
            relay_reply(stream, code, &reply).await;
        }
    };
    let ((), outdated) = timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(disconnect, prepare("--view-name", "Stock"))
    })
    .await
    .unwrap();
    assert!(outdated.stdout.is_empty());
    assert!(!outdated.status.success());
    assert!(String::from_utf8_lossy(&outdated.stderr).contains("QUERY_CUT_CHANGED"));

    fs::write(roots.0.join("old-request.json"), prepared.to_string()).unwrap();
    let stale = run_cli(
        &roots.0,
        &[
            "replace-view",
            "--runtime-dir",
            "runtime",
            "--request",
            "old-request.json",
        ],
    )
    .await;
    assert!(!stale.status.success());
    assert!(stale.stdout.is_empty());
    assert!(String::from_utf8_lossy(&stale.stderr).contains("CONFLICT"));

    for (selector, target, code) in [
        ("--new-name", "Stock", "CATALOG_CONFLICT"),
        ("--view-name", "stock", "VIEW_NAME_NOT_FOUND"),
        ("--view", table, "UNKNOWN_VIEW"),
    ] {
        let refused = prepare(selector, target).await;
        assert!(refused.stdout.is_empty());
        assert!(!refused.status.success());
        assert!(String::from_utf8_lossy(&refused.stderr).contains(code));
    }
    for (sql, code) in [
        ("SELECT missing FROM items".as_bytes(), "UNKNOWN_COLUMN"),
        (&[0xff, 0xfe], "QUERY_INPUT"),
    ] {
        fs::write(&file, sql).unwrap();
        let refused = prepare("--new-name", "Future Stock").await;
        assert!(refused.stdout.is_empty());
        assert!(!refused.status.success());
        assert!(String::from_utf8_lossy(&refused.stderr).contains(code));
    }
    let inventory =
        submit_receipt(run_cli(&roots.0, &["list-views", "--runtime-dir", "runtime"]).await);
    assert_eq!(inventory["published_commit"], "6");
    assert_eq!(
        inventory["views"],
        json!([{"view_id":view,"name":"Stock","generation":"1"}])
    );

    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn saved_sql_export_requires_consent_and_retains_exact_encrypted_definition_bytes() {
    use std::{os::unix::fs::PermissionsExt, sync::Arc};

    let options = StoreOptions {
        workspace_key: Some(Arc::new(
            rowvane_core::privacy::WorkspaceKey::generate().unwrap(),
        )),
        ..StoreOptions::default()
    };
    let roots = Roots::with_options(options.clone());
    let daemon = Server::bind_options(
        "127.0.0.1:0".parse().unwrap(),
        &roots.0.join("data"),
        &roots.0.join("runtime"),
        None,
        None,
        options,
    )
    .await
    .unwrap();
    let (address, auth, stop, task) = start_submit_server(daemon, &roots.0).await;
    let table = "1060cee2-24b0-470a-901e-6eb59f739e10";
    let key = "1060cee2-24b0-470a-901e-6eb59f739e11";
    let note = "1060cee2-24b0-470a-901e-6eb59f739e12";
    let view = "1060cee2-24b0-470a-901e-6eb59f739e13";
    catalog_fixture_post(
        address,
        &auth,
        "catalog/tables",
        json!({
            "table_id":table,"definition":{"name":"items","primary_key_column_id":key,"columns":[
                {"column_id":key,"name":"id","type":"int64","nullable":false},
                {"column_id":note,"name":"note","type":"text","nullable":false},
            ]},
        }),
    )
    .await;
    let sql = "SELECT id FROM items WHERE note = 'étage\r\nbox'\r\n";
    catalog_fixture_post(
        address,
        &auth,
        "catalog/views",
        json!({"view_id":view,"name":"Protected report","sql":sql}),
    )
    .await;

    let args = [
        "export-view-sql",
        "--runtime-dir",
        "runtime",
        "--view",
        view,
        "--output",
        "report.sql",
    ];
    let refused = run_cli(&roots.0, &args).await;
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("PLAINTEXT_EXPORT_CONFIRMATION"));
    let path = roots.0.join("report.sql");
    assert!(!path.exists());
    let inventory =
        submit_receipt(run_cli(&roots.0, &["list-views", "--runtime-dir", "runtime"]).await);
    assert_eq!(
        inventory["views"],
        json!([{"view_id":view,"name":"Protected report","generation":"1"}])
    );

    let mut confirmed = args.to_vec();
    confirmed.extend(["--confirm-plaintext", "yes"]);
    let exported = submit_receipt(run_cli(&roots.0, &confirmed).await);
    assert_eq!(exported["view_id"], view);
    assert_eq!(exported["published_commit"], inventory["published_commit"]);
    assert_eq!(exported["generation"], "1");
    assert_eq!(exported["bytes"], sql.len().to_string());
    assert!(exported.get("sql").is_none());
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(fs::read(&path).unwrap(), sql.as_bytes());

    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
