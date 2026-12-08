use super::*;
use std::{
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::PathBuf,
};

struct Root(PathBuf);

impl Root {
    fn new() -> Self {
        let path = std::env::temp_dir().join(crate::session::random_id().unwrap());
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn engine() -> Id {
    Id::new("24460d1e-a893-4c7d-ad9d-f8ef93bf9a74").unwrap()
}

#[test]
fn gateway_admission_encrypts_a_submission_before_sqlite_can_persist_it() {
    use rowvane_core::{Value, database::Mutation};
    let root = Root::new();
    let folder = GatewayDirectory::open(&root.0).unwrap();
    let key = Arc::new(WorkspaceKey::generate().unwrap());
    let mut ledger = Ledger::open_encrypted(&folder, &engine(), None, None, key.clone()).unwrap();
    let label = "sqlite privacy fixture label";
    let client = ledger.register(&id(1), label).unwrap();
    let marker = "sqlite privacy fixture body";
    let request = Request {
        expected_commit: None,
        schema_versions: Default::default(),
        operations: vec![Mutation::Insert {
            table_id: id(2).as_str().into(),
            row: vec![Value::Int64(Some(2)), Value::Text(Some(marker.into()))],
        }],
    };
    let pending = submission(client.key, 1, 3, &request);
    ledger.admit(&pending, &request).unwrap();
    for file in fs::read_dir(&root.0).unwrap() {
        let path = file.unwrap().path();
        let bytes = fs::read(&path).unwrap();
        assert!(
            !bytes
                .windows(label.len())
                .any(|part| part == label.as_bytes()),
            "{path:?}"
        );
        assert!(
            !bytes
                .windows(marker.len())
                .any(|part| part == marker.as_bytes()),
            "{path:?}"
        );
    }
    drop(ledger);
    assert_eq!(
        Ledger::open(&root.0, &engine()).err().unwrap().code,
        "KEY_REQUIRED"
    );
    let wrong = Arc::new(WorkspaceKey::generate().unwrap());
    assert_eq!(
        Ledger::open_encrypted(&folder, &engine(), None, None, wrong)
            .err()
            .unwrap()
            .code,
        "KEY_AUTHENTICATION",
    );
    let mut ledger = Ledger::open_encrypted(&folder, &engine(), None, None, key).unwrap();
    assert_eq!(
        ledger.inspect_client(client.key.slot).unwrap().0.label,
        label
    );
    assert_eq!(ledger.assign(&pending).unwrap().request, request);
}

#[test]
fn owner_only_wal_full_ledger_binds_an_engine_and_reopens_with_the_same_producer() {
    let root = Root::new();
    let instance = engine();
    let ledger = Ledger::open(&root.0, &instance).unwrap();
    let producer = ledger.producer().unwrap();
    assert_eq!(
        ledger
            .connection
            .pragma_query_value(None, "journal_mode", |row| row.get::<_, String>(0))
            .unwrap(),
        "wal"
    );
    assert_eq!(
        ledger
            .connection
            .pragma_query_value(None, "synchronous", |row| row.get::<_, u32>(0))
            .unwrap(),
        2
    );
    assert!(rusqlite::version_number() >= 3_051_003);
    assert_eq!(
        fs::symlink_metadata(root.0.join(LEDGER_FILE))
            .unwrap()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        Ledger::open(&root.0, &instance).err().unwrap().code,
        "GATEWAY_IN_USE"
    );
    drop(ledger);
    let reopened = Ledger::open(&root.0, &instance).unwrap();
    assert_eq!(reopened.producer().unwrap(), producer);
    drop(reopened);
    let another = Id::new("24460d1e-a893-4c7d-ad9d-f8ef93bf9a75").unwrap();
    assert_eq!(
        Ledger::open(&root.0, &another).err().unwrap().code,
        "GATEWAY_INSTANCE_MISMATCH"
    );
}

#[test]
fn refuses_unsafe_local_storage_and_foreign_sqlite_without_replacing_it() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let root = Root::new();
    let database = root.0.join(LEDGER_FILE);
    let target = root.0.join("existing");
    fs::write(&target, b"keep these bytes").unwrap();
    symlink(&target, &database).unwrap();
    assert_eq!(
        Ledger::open(&root.0, &engine()).err().unwrap().code,
        "GATEWAY_STORAGE"
    );
    assert_eq!(fs::read(&target).unwrap(), b"keep these bytes");
    fs::remove_file(&database).unwrap();
    let other = Connection::open(&database).unwrap();
    other
        .execute("CREATE TABLE information(value TEXT)", [])
        .unwrap();
    drop(other);
    fs::set_permissions(&database, fs::Permissions::from_mode(0o600)).unwrap();
    let original = fs::read(&database).unwrap();
    assert_eq!(
        Ledger::open(&root.0, &engine()).err().unwrap().code,
        "GATEWAY_FORMAT"
    );
    assert_eq!(fs::read(&database).unwrap(), original);
}

fn id(value: u64) -> Id {
    Id::new(&format!("24460d1e-a893-4c7d-ad9d-{value:012x}")).unwrap()
}

fn body(commit: u64) -> Request {
    Request {
        schema_versions: Default::default(),
        expected_commit: Some(rowvane_core::durable::DecimalU64::new(commit)),
        operations: vec![],
    }
}

fn submission(client: ClientKey, sequence: u64, uuid: u64, request: &Request) -> Submission {
    Submission {
        client,
        sequence,
        id: id(uuid),
        sha256: rowvane_core::durable::request_sha256(request).unwrap(),
    }
}

#[test]
fn retirement_waits_for_acknowledgment_and_reuse_fences_delayed_client_messages() {
    let root = Root::new();
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    let client = ledger.register(&id(1), "Browser").unwrap();
    let pending = submission(client.key, 1, 3, &body(4));
    let operation = id(2);
    let retire =
        |ledger: &mut Ledger| ledger.retire(client.key, &operation, 1, Some(&pending.sha256));
    ledger.admit(&pending, &body(4)).unwrap();
    assert_eq!(
        retire(&mut ledger).unwrap_err().code,
        "CLIENT_SUBMISSION_PENDING"
    );
    let assigned = ledger.assign(&pending).unwrap();
    assert_eq!(
        retire(&mut ledger).unwrap_err().code,
        "CLIENT_SUBMISSION_PENDING"
    );
    ledger
        .record_terminal(
            &assigned,
            Receipt::Rejected {
                code: "CONFLICT".into(),
            },
        )
        .unwrap();
    assert_eq!(
        retire(&mut ledger).unwrap_err().code,
        "CLIENT_SUBMISSION_PENDING"
    );
    ledger.acknowledge(&pending).unwrap();
    let retired = retire(&mut ledger).unwrap();
    assert_eq!(ledger.inventory().unwrap().len(), 0);
    assert_eq!(
        ledger.admit(&pending, &body(4)).unwrap_err().code,
        "CLIENT_SLOT_VACANT"
    );
    drop(ledger);

    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    assert_eq!(retire(&mut ledger).unwrap(), retired);
    let key = ClientKey {
        generation: 2,
        ..client.key
    };
    let new = ledger.reuse(key, &id(4), "New browser").unwrap();
    assert_eq!(new.key, key);
    assert_eq!(new.high_water, 0);
    assert_eq!(ledger.reuse(key, &id(4), "New browser").unwrap(), new);
    assert_eq!(
        ledger.register(&id(1), "Browser").unwrap_err().code,
        "CLIENT_GENERATION_STALE"
    );
    for stale in [
        ledger.lookup(&pending),
        ledger.admit(&pending, &body(4)).map(Some),
        ledger.resolve_or_fence(&pending).map(Some),
    ] {
        assert_eq!(stale.unwrap_err().code, "CLIENT_GENERATION_STALE");
    }
    assert_eq!(
        retire(&mut ledger).unwrap_err().code,
        "CLIENT_GENERATION_STALE"
    );
    assert_eq!(ledger.inventory().unwrap().len(), 1);
    let fresh = submission(key, 1, 5, &body(4));
    assert_eq!(
        ledger.admit(&fresh, &body(4)).unwrap().state,
        DeliveryState::Accepted
    );
}

#[test]
fn version_one_migration_preserves_an_accepted_submission_and_its_original_registration() {
    let root = Root::new();
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    let original = ledger.producer().unwrap();
    let client = ledger.register(&id(1), "Browser").unwrap();
    let pending = submission(client.key, 1, 2, &body(4));
    let accepted = ledger.admit(&pending, &body(4)).unwrap();
    ledger
        .connection
        .execute_batch(
            "DROP INDEX one_legacy_registration;
         ALTER TABLE clients DROP COLUMN retirement_id;
         ALTER TABLE clients DROP COLUMN legacy_registration_id;
         PRAGMA user_version = 1;",
        )
        .unwrap();
    drop(ledger);
    assert_eq!(
        Ledger::open(&root.0, &id(3)).err().unwrap().code,
        "GATEWAY_INSTANCE_MISMATCH"
    );
    let unopened = Connection::open(root.0.join(LEDGER_FILE)).unwrap();
    assert_eq!(
        unopened
            .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
            .unwrap(),
        1
    );
    drop(unopened);

    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    assert_eq!(ledger.producer().unwrap(), original);
    assert_eq!(
        ledger
            .connection
            .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
            .unwrap(),
        FORMAT
    );
    assert_eq!(ledger.register(&id(1), "Browser").unwrap().key, client.key);
    assert_eq!(ledger.lookup(&pending).unwrap(), Some(accepted));
    assert_eq!(ledger.assign(&pending).unwrap().request, body(4));
}

#[test]
fn a_retirement_wins_before_late_admission_and_generation_never_wraps() {
    let root = Root::new();
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    let first = ledger.register(&id(1), "Browser").unwrap();
    let pending = submission(first.key, 1, 2, &body(4));
    ledger.retire(first.key, &id(3), 0, None).unwrap();
    assert_eq!(
        ledger.admit(&pending, &body(4)).unwrap_err().code,
        "CLIENT_SLOT_VACANT"
    );
    let second = ClientKey {
        generation: 2,
        ..first.key
    };
    ledger.reuse(second, &id(4), "New browser").unwrap();
    ledger.retire(second, &id(5), 0, None).unwrap();
    ledger
        .connection
        .execute(
            "UPDATE clients SET generation = ?1 WHERE slot = ?2",
            params![u64::MAX.to_be_bytes(), second.slot],
        )
        .unwrap();
    drop(ledger);
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    let exhausted = ClientKey {
        generation: u64::MAX,
        ..second
    };
    assert_eq!(
        ledger
            .reuse(exhausted, &id(6), "Other browser")
            .unwrap_err()
            .code,
        "COUNTER_OVERFLOW"
    );
    assert_eq!(ledger.inventory().unwrap().len(), 0);
}

#[test]
fn opening_rejects_a_reused_registration_that_aliases_another_legacy_operation() {
    let root = Root::new();
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    let a = ledger.register(&id(1), "A").unwrap();
    let b = ledger.register(&id(2), "B").unwrap();
    for (original, retired, reopened) in [(a, id(3), id(4)), (b, id(5), id(6))] {
        ledger.retire(original.key, &retired, 0, None).unwrap();
        ledger
            .reuse(
                ClientKey {
                    generation: 2,
                    ..original.key
                },
                &reopened,
                &original.label,
            )
            .unwrap();
    }
    ledger
        .connection
        .execute(
            "UPDATE clients SET registration_id = ?1 WHERE slot = 1",
            [id(2).as_str()],
        )
        .unwrap();
    drop(ledger);
    assert_eq!(
        Ledger::open(&root.0, &engine()).err().unwrap().code,
        "GATEWAY_FORMAT"
    );
}

#[test]
fn opening_refuses_more_than_one_assigned_gateway_request() {
    let root = Root::new();
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    let first = ledger.register(&id(1), "A").unwrap();
    let second = ledger.register(&id(2), "B").unwrap();
    let a = submission(first.key, 1, 3, &body(4));
    let b = submission(second.key, 1, 4, &body(4));
    ledger.admit(&a, &body(4)).unwrap();
    ledger.admit(&b, &body(4)).unwrap();
    ledger.assign(&a).unwrap();
    ledger
        .connection
        .execute("DROP INDEX one_engine_assignment", [])
        .unwrap();
    ledger
        .connection
        .execute(
            "UPDATE submissions SET state = 'assigned', engine_sequence = ?1 WHERE slot = ?2",
            params![1u64.to_be_bytes(), b.client.slot],
        )
        .unwrap();
    drop(ledger);
    assert_eq!(
        Ledger::open(&root.0, &engine()).err().unwrap().code,
        "GATEWAY_FORMAT"
    );
}

#[test]
fn durable_admission_and_fence_resolve_in_both_orders() {
    let root = Root::new();
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    let first = ledger.register(&id(1), "Console").unwrap();
    assert_eq!(ledger.register(&id(1), "Console").unwrap(), first);
    assert_eq!(
        ledger.register(&id(1), "Different").unwrap_err().code,
        "GATEWAY_IDEMPOTENCY_CONFLICT"
    );
    let second = ledger.register(&id(2), "Second console").unwrap();
    let request = body(4);
    let pending = submission(first.key, 1, 3, &request);
    let fenced = submission(second.key, 1, 4, &request);
    assert_eq!(ledger.lookup(&pending).unwrap(), None);
    assert_eq!(
        ledger.admit(&pending, &request).unwrap().state,
        DeliveryState::Accepted
    );
    assert_eq!(
        ledger.resolve_or_fence(&pending).unwrap().state,
        DeliveryState::Accepted
    );
    assert_eq!(
        ledger.resolve_or_fence(&fenced).unwrap().state,
        DeliveryState::Fenced
    );
    drop(ledger);

    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    assert_eq!(
        ledger.admit(&pending, &request).unwrap().state,
        DeliveryState::Accepted
    );
    assert_eq!(
        ledger.admit(&fenced, &request).unwrap().state,
        DeliveryState::Fenced
    );
    assert_eq!(
        ledger.lookup(&fenced).unwrap().unwrap().state,
        DeliveryState::Fenced
    );
    let changed = submission(first.key, 1, 3, &body(5));
    assert_eq!(
        ledger.admit(&changed, &body(5)).unwrap_err().code,
        "GATEWAY_IDEMPOTENCY_CONFLICT"
    );
    let occupied = submission(first.key, 2, 5, &request);
    assert_eq!(
        ledger.admit(&occupied, &request).unwrap_err().code,
        "CLIENT_SUBMISSION_PENDING"
    );
    let next = submission(second.key, 2, 6, &request);
    assert_eq!(
        ledger.admit(&next, &request).unwrap().state,
        DeliveryState::Accepted
    );
    assert_eq!(
        ledger.lookup(&fenced).unwrap_err().code,
        "CLIENT_SEQUENCE_STALE"
    );
    let stale = submission(
        ClientKey {
            generation: 2,
            ..first.key
        },
        1,
        7,
        &request,
    );
    assert_eq!(
        ledger.lookup(&stale).unwrap_err().code,
        "CLIENT_GENERATION_STALE"
    );
}

#[test]
fn an_assigned_request_reopens_exactly_and_the_next_assignment_waits_for_the_receipt() {
    use rowvane_core::durable::DecimalU64;
    let root = Root::new();
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    let a = ledger.register(&id(10), "A").unwrap();
    let b = ledger.register(&id(11), "B").unwrap();
    let first = submission(a.key, 1, 12, &body(4));
    let second = submission(b.key, 1, 13, &body(5));
    ledger.admit(&first, &body(4)).unwrap();
    ledger.admit(&second, &body(5)).unwrap();
    let assigned = ledger.assign(&first).unwrap();
    assert_eq!(assigned.producer, ledger.producer().unwrap());
    assert_eq!(assigned.sequence, 1);
    assert_eq!(assigned.request, body(4));
    assert_eq!(
        ledger.assign(&second).unwrap_err().code,
        "GATEWAY_ASSIGNMENT_PENDING"
    );
    assert_eq!(
        ledger.acknowledge(&first).unwrap_err().code,
        "CLIENT_SUBMISSION_PENDING"
    );
    drop(ledger);

    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    assert_eq!(ledger.assign(&first).unwrap(), assigned);
    let receipt = Receipt::Committed(StableReceipt {
        commit: DecimalU64::new(17),
        operation_count: DecimalU64::new(0),
        changed_key_count: DecimalU64::new(0),
    });
    assert_eq!(
        ledger
            .record_terminal(&assigned, receipt.clone())
            .unwrap()
            .receipt,
        Some(receipt.clone())
    );
    drop(ledger);

    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    assert_eq!(
        ledger.lookup(&first).unwrap().unwrap().receipt,
        Some(receipt.clone())
    );
    let next = ledger.assign(&second).unwrap();
    assert_eq!(next.sequence, 2);
    assert_eq!(next.request, body(5));
    let acknowledged = ledger.acknowledge(&first).unwrap();
    assert_eq!(acknowledged.state, DeliveryState::Acknowledged);
    assert_eq!(acknowledged.receipt, Some(receipt));
    assert!(
        ledger
            .connection
            .query_row(
                "SELECT body IS NULL FROM submissions WHERE slot = ?1",
                [a.key.slot],
                |row| row.get::<_, bool>(0)
            )
            .unwrap()
    );

    ledger
        .record_terminal(
            &next,
            Receipt::Rejected {
                code: "STALE_COMMIT".into(),
            },
        )
        .unwrap();
    let after = submission(a.key, 2, 14, &body(17));
    ledger.admit(&after, &body(17)).unwrap();
    assert_eq!(ledger.assign(&after).unwrap().sequence, 2);
    assert_eq!(
        ledger.acknowledge(&first).unwrap_err().code,
        "CLIENT_SEQUENCE_STALE"
    );
}

#[test]
fn admission_leaves_sequences_free_when_capacity_is_full() {
    use rowvane_core::{Value, database::Mutation};
    let root = Root::new();
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    let payload = |columns| Request {
        schema_versions: Default::default(),
        expected_commit: None,
        operations: vec![Mutation::Insert {
            table_id: id(89).as_str().to_owned(),
            row: vec![Value::Text(Some("x".repeat(16_384))); columns],
        }],
    };
    let normal = payload(56);
    let capacity = MAX_PENDING_BYTES as usize / request_bytes(&normal).unwrap().len();
    assert!(capacity < MAX_CLIENTS as usize);
    for index in 0..capacity {
        let client = ledger.register(&id(100 + index as u64), "writer").unwrap();
        let key = submission(client.key, 1, 200 + index as u64, &normal);
        ledger.admit(&key, &normal).unwrap();
    }
    let client = ledger.register(&id(300), "waiting").unwrap();
    let request = payload(65);
    let oversized = submission(client.key, 1, 301, &request);
    assert_eq!(
        ledger.admit(&oversized, &request).unwrap_err().code,
        "GATEWAY_BODY_LIMIT"
    );
    let pending = submission(client.key, 1, 302, &normal);
    assert_eq!(
        ledger.admit(&pending, &normal).unwrap_err().code,
        "GATEWAY_QUEUE_FULL"
    );
    assert!(ledger.lookup(&pending).unwrap().is_none());
    assert_eq!(
        ledger.resolve_or_fence(&pending).unwrap().state,
        DeliveryState::Fenced
    );
    for count in capacity + 1..MAX_CLIENTS as usize {
        ledger.register(&id(400 + count as u64), "client").unwrap();
    }
    assert_eq!(
        ledger.register(&id(600), "overflow").unwrap_err().code,
        "CLIENT_LIMIT"
    );
}

#[test]
fn exhausted_engine_sequence_never_wraps_or_discards_accepted_work() {
    let root = Root::new();
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    ledger
        .connection
        .execute(
            "UPDATE ledger SET producer_high_water = ?1, producer_sha256 = ?2, producer_receipt = ?3",
            params![u64::MAX.to_be_bytes(), "a".repeat(64), r#"{"outcome":"committed","commit":"1","operation_count":"0","changed_key_count":"0"}"#],
        )
        .unwrap();
    let client = ledger.register(&id(81), "writer").unwrap();
    let request = body(3);
    let first = submission(client.key, 1, 82, &request);
    ledger.admit(&first, &request).unwrap();
    assert_eq!(
        ledger.assign(&first).unwrap_err().code,
        "GATEWAY_PRODUCER_EXHAUSTED"
    );
    assert_eq!(
        ledger.lookup(&first).unwrap().unwrap().state,
        DeliveryState::Accepted
    );
}

#[test]
fn reopen_refuses_corrupted_accepted_bodies_and_unreadable_receipts() {
    let root = Root::new();
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    let client = ledger.register(&id(1000), "writer").unwrap();
    let request = body(3);
    let key = submission(client.key, 1, 1001, &request);
    ledger.admit(&key, &request).unwrap();
    ledger
        .connection
        .execute(
            "UPDATE submissions SET body = ?1 WHERE slot = ?2",
            params![request_bytes(&body(4)).unwrap(), client.key.slot],
        )
        .unwrap();
    drop(ledger);
    assert_eq!(
        Ledger::open(&root.0, &engine()).err().unwrap().code,
        "GATEWAY_FORMAT"
    );

    let clean = Root::new();
    let mut ledger = Ledger::open(&clean.0, &engine()).unwrap();
    let client = ledger.register(&id(1000), "writer").unwrap();
    let key = submission(client.key, 1, 1001, &request);
    ledger.admit(&key, &request).unwrap();
    let assigned = ledger.assign(&key).unwrap();
    ledger
        .record_terminal(
            &assigned,
            Receipt::Rejected {
                code: "CONFLICT".to_owned(),
            },
        )
        .unwrap();
    ledger
        .connection
        .execute(
            "UPDATE submissions SET receipt = 'invalid' WHERE slot = ?1",
            [client.key.slot],
        )
        .unwrap();
    drop(ledger);
    assert_eq!(
        Ledger::open(&clean.0, &engine()).err().unwrap().code,
        "GATEWAY_FORMAT"
    );
}

#[test]
fn reopen_refuses_a_valid_json_receipt_that_contradicts_the_retained_engine_receipt() {
    use rowvane_core::durable::DecimalU64;
    let root = Root::new();
    let mut ledger = Ledger::open(&root.0, &engine()).unwrap();
    let client = ledger.register(&id(1000), "writer").unwrap();
    let request = body(3);
    let key = submission(client.key, 1, 1001, &request);
    ledger.admit(&key, &request).unwrap();
    let assigned = ledger.assign(&key).unwrap();
    ledger
        .record_terminal(
            &assigned,
            Receipt::Committed(StableReceipt {
                commit: DecimalU64::new(4),
                operation_count: DecimalU64::new(1),
                changed_key_count: DecimalU64::new(1),
            }),
        )
        .unwrap();
    ledger
        .connection
        .execute(
            "UPDATE submissions SET receipt=json_set(receipt, '$.commit', '999') WHERE slot=?1",
            [client.key.slot],
        )
        .unwrap();
    drop(ledger);
    assert_eq!(
        Ledger::open(&root.0, &engine()).err().unwrap().code,
        "GATEWAY_FORMAT"
    );
}
