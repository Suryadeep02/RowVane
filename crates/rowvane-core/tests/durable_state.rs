use rowvane_core::{DataType, Identifier, Value, database::Mutation, durable::*, limits::Limits};
fn id(value: &str) -> Id {
    Id::new(value).unwrap()
}
fn name(value: &str) -> Identifier {
    Identifier::new(value, false).unwrap()
}
const TABLE: &str = "11111111-1111-4111-8111-111111111111";
const PRODUCER: &str = "22222222-2222-4222-8222-222222222222";
const VIEW: &str = "33333333-3333-4333-8333-333333333333";
const LOADED_VIEW: &str = "63400000-0000-4000-8000-000000000001";
const BUILD_OP: &str = "63400000-0000-4000-8000-000000000002";
const REPLACE_OP: &str = "63400000-0000-4000-8000-000000000003";
fn table() -> TableDefinition {
    TableDefinition {
        name: name("facts"),
        primary_key_column_id: id("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
        columns: vec![
            StoredColumn {
                column_id: id("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
                name: name("id"),
                data_type: DataType::Int64,
                nullable: false,
            },
            StoredColumn {
                column_id: id("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"),
                name: name("amount"),
                data_type: DataType::Int64,
                nullable: true,
            },
        ],
    }
}
fn request(key: i64, amount: Option<i64>, expected: Option<u64>) -> Request {
    Request {
        schema_versions: Default::default(),
        expected_commit: expected.map(DecimalU64::new),
        operations: vec![Mutation::Upsert {
            table_id: TABLE.into(),
            row: vec![Value::Int64(Some(key)), Value::Int64(amount)],
        }],
    }
}
fn commit(
    state: &mut DurableState,
    preparation: DurablePreparation,
) -> (DurableReceipt, Option<Transition>) {
    match preparation {
        DurablePreparation::Existing(receipt) => (receipt, None),
        DurablePreparation::Pending(candidate) => {
            let record = candidate.transition().clone();
            (state.publish(*candidate).unwrap(), Some(record))
        }
    }
}
fn ready(limits: Limits) -> (DurableState, Vec<Transition>) {
    let mut state = DurableState::new(limits);
    let mut history = Vec::new();
    let p = state.prepare_table(id(TABLE), table()).unwrap();
    history.push(commit(&mut state, p).1.unwrap());
    let p = state
        .prepare_view(
            id(VIEW),
            name("totals"),
            "SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts".into(),
        )
        .unwrap();
    history.push(commit(&mut state, p).1.unwrap());
    let p = state
        .prepare_producer(
            id(PRODUCER),
            RegistrationDefinition {
                label: "writer".into(),
            },
        )
        .unwrap();
    history.push(commit(&mut state, p).1.unwrap());
    (state, history)
}
fn accepted(
    state: &mut DurableState,
    sequence: u64,
    request: Request,
) -> (DurableReceipt, Transition) {
    let prepared = state
        .prepare_submit(&id(PRODUCER), sequence, request)
        .unwrap();
    let (receipt, record) = commit(state, prepared);
    (receipt, record.unwrap())
}

#[test]
fn managed_batch_replay_requires_the_current_slot_generation() {
    let (mut state, _) = ready(Limits::default());
    let producer = id(PRODUCER);
    let key = ProducerSlotKey {
        slot: 1,
        generation: DecimalU64::new(1),
    };
    let operations = [
        (
            key,
            ProducerSlotAction::Adopt {
                producer_id: producer.clone(),
            },
        ),
        (
            key,
            ProducerSlotAction::Retire {
                last_sequence: DecimalU64::new(0),
                last_request_sha256: None,
            },
        ),
        (
            ProducerSlotKey {
                generation: DecimalU64::new(2),
                ..key
            },
            ProducerSlotAction::Activate {
                producer_id: producer.clone(),
                definition: RegistrationDefinition {
                    label: "slot writer".into(),
                },
            },
        ),
    ];
    let mut current = key;
    for (key, action) in operations {
        current = key;
        let prepared = state
            .prepare_producer_slot(ProducerSlotRequest {
                key,
                operation_id: id(&format!("11111111-1111-4111-8111-{:012x}", state.commit())),
                expected_commit: DecimalU64::new(state.commit()),
                action,
            })
            .unwrap();
        commit(&mut state, prepared);
    }
    let input = request(1, Some(43), Some(6));
    let prepared = state
        .prepare_submit_in_slot(current, 1, input.clone())
        .unwrap();
    let DurablePreparation::Pending(prepared) = prepared else {
        panic!("fresh managed batch")
    };
    let Transition::DataBatch(batch) = prepared.transition() else {
        panic!("managed data record")
    };
    let before = state.snapshot_state().unwrap();
    for wrong_key in [
        Some(key),
        Some(ProducerSlotKey { slot: 2, ..current }),
        None,
    ] {
        let mut wrong = batch.clone();
        wrong.slot = wrong_key;
        if wrong_key.is_none() {
            wrong.payload_version = "1".into();
            wrong.semantic_version = "1".into();
        }
        assert_eq!(
            state
                .apply_replay(&Transition::DataBatch(wrong), 7)
                .unwrap_err()
                .code,
            "REPLAY_MISMATCH"
        );
        assert_eq!(state.snapshot_state().unwrap(), before);
    }
    state.apply_replay(prepared.transition(), 7).unwrap();
    assert_eq!(
        state
            .producer_status_in_slot(current)
            .unwrap()
            .latest_receipt
            .as_ref(),
        Some(&batch.receipt)
    );
}

#[test]
fn lifecycle_retries_resolve_exact_retained_bodies_before_stale_guards() {
    let (mut state, mut history) = ready(Limits::default());
    history.push(accepted(&mut state, 1, request(1, Some(13), Some(3))).1);
    let build = BuildViewRequest {
        operation_id: id(BUILD_OP),
        view_id: id(LOADED_VIEW),
        name: name("loaded"),
        sql: "SELECT amount FROM facts".into(),
        expected_commit: Some(DecimalU64::new(4)),
    };
    let prepared = state
        .prepare_view_lifecycle(ViewLifecycleRequest::Build(build.clone()))
        .unwrap();
    assert_eq!(state.commit(), 4);
    assert_eq!(
        state.database().snapshot(LOADED_VIEW).unwrap_err().code,
        "UNKNOWN_VIEW"
    );
    let (build_receipt, transition) = commit(&mut state, prepared);
    history.push(transition.unwrap());
    let old = state.database().snapshot(LOADED_VIEW).unwrap();
    assert_eq!(old.generation, 1);
    assert_eq!(
        old.result.rows().keys().next().unwrap(),
        &vec![Value::Int64(Some(13))]
    );
    let replace = ReplaceViewRequest {
        operation_id: id(REPLACE_OP),
        view_id: id(LOADED_VIEW),
        expected_generation: DecimalU64::new(1),
        sql: "SELECT SUM(amount) AS total FROM facts".into(),
        expected_commit: Some(DecimalU64::new(5)),
    };
    let prepared = state
        .prepare_view_lifecycle(ViewLifecycleRequest::Replace(replace.clone()))
        .unwrap();
    assert_eq!(state.database().snapshot(LOADED_VIEW).unwrap(), old);
    let (replace_receipt, transition) = commit(&mut state, prepared);
    history.push(transition.unwrap());
    let DurableReceipt::ViewLifecycle(receipt) = &replace_receipt else {
        panic!("view lifecycle receipt");
    };
    assert_eq!(receipt.commit.get(), 6);
    assert_eq!(receipt.generation.get(), 2);
    assert_eq!(receipt.operation_id, replace.operation_id);
    assert_eq!(receipt.view_id, replace.view_id);

    history.push(accepted(&mut state, 2, request(1, None, Some(6))).1);
    let mut rebuilt = DurableState::new(Limits::default());
    for record in &history {
        rebuilt.apply_replay(record, record.commit()).unwrap();
    }
    let mut changed = replace.clone();
    changed.sql = "SELECT COUNT(*) AS total FROM facts".into();
    let mut stale = replace.clone();
    stale.operation_id = id("63400000-0000-4000-8000-000000000004");
    stale.expected_commit = None;

    for actual in [&state, &rebuilt] {
        let current = actual.database().snapshot(LOADED_VIEW).unwrap();
        assert_eq!(current.generation, 2);
        assert_eq!(
            current.result.rows().keys().next().unwrap(),
            &vec![Value::Int128(None)]
        );
        for (request, receipt) in [
            (ViewLifecycleRequest::Build(build.clone()), &build_receipt),
            (
                ViewLifecycleRequest::Replace(replace.clone()),
                &replace_receipt,
            ),
        ] {
            let DurablePreparation::Existing(actual) =
                actual.prepare_view_lifecycle(request).unwrap()
            else {
                panic!("retained operation staged twice");
            };
            assert_eq!(&actual, receipt);
        }
        for (request, code) in [
            (
                ViewLifecycleRequest::Replace(changed.clone()),
                "IDEMPOTENCY_CONFLICT",
            ),
            (
                ViewLifecycleRequest::Replace(stale.clone()),
                "VIEW_GENERATION_STALE",
            ),
        ] {
            assert_eq!(
                actual.prepare_view_lifecycle(request).unwrap_err().code,
                code
            );
        }
        assert_eq!(actual.commit(), 7);
        assert_eq!(actual.database().snapshot(LOADED_VIEW).unwrap(), current);
        assert_eq!(
            actual
                .prepare_view(id(LOADED_VIEW), name("loaded"), build.sql.clone())
                .unwrap_err()
                .code,
            "CATALOG_CONFLICT"
        );
    }
    assert_eq!(
        state.snapshot_state().unwrap(),
        rebuilt.snapshot_state().unwrap()
    );
}

#[test]
fn replay_rebinds_the_lifecycle_plan_and_preserves_the_stage_a_retry() {
    let original_sql = "SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts";
    let (mut state, history) = ready(Limits::default());
    let prepare = state
        .prepare_view_lifecycle(ViewLifecycleRequest::Replace(ReplaceViewRequest {
            view_id: id(VIEW),
            operation_id: id(REPLACE_OP),
            expected_generation: DecimalU64::new(1),
            expected_commit: None,
            sql: "SELECT id FROM facts".into(),
        }))
        .unwrap();
    let (_, record) = commit(&mut state, prepare);
    let record = record.unwrap();
    let mut forged = record.clone();
    let Transition::ViewLifecycle(payload) = &mut forged else {
        panic!("version two catalog record");
    };
    payload.definition.output_schema[0].name = name("wrong");
    encode_transition(&forged).unwrap();
    let mut rebuilt = DurableState::new(Limits::default());
    for record in &history {
        rebuilt.apply_replay(record, record.commit()).unwrap();
    }
    let before = rebuilt.database().snapshot(VIEW).unwrap();
    assert_eq!(
        rebuilt.apply_replay(&forged, 4).unwrap_err().code,
        "REPLAY_MISMATCH"
    );
    assert_eq!(rebuilt.database().snapshot(VIEW).unwrap(), before);
    rebuilt.apply_replay(&record, 4).unwrap();
    assert_eq!(rebuilt.database().snapshot(VIEW).unwrap().generation, 2);
    let DurablePreparation::Existing(receipt) = rebuilt
        .prepare_view(id(VIEW), name("totals"), original_sql.into())
        .unwrap()
    else {
        panic!("original Stage A registration staged twice");
    };
    assert_eq!(receipt.commit(), 2);
}

#[test]
fn business_order_is_independent_of_a_producer_sequence_and_an_optimistic_commit_guard() {
    let (mut state, _) = ready(Limits::default());
    accepted(&mut state, 1, request(1, Some(100), Some(3)));
    let (correction, _) = accepted(&mut state, 2, request(1, Some(200), Some(4)));
    let corrected = state.database().snapshot(VIEW).unwrap();
    assert_eq!(correction.commit(), 5);
    assert_eq!(
        corrected.result.rows().keys().next().unwrap()[1],
        Value::Int128(Some(200))
    );
    let refused = state
        .prepare_submit(&id(PRODUCER), 3, request(1, Some(100), Some(4)))
        .unwrap_err();
    assert_eq!(refused.code, "CONFLICT");
    assert_eq!(state.database().snapshot(VIEW).unwrap(), corrected);
    assert_eq!(
        state
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        2
    );

    let stale_business_value = request(1, Some(100), None);
    let (receipt, _) = accepted(&mut state, 3, stale_business_value.clone());
    let stale = state.database().snapshot(VIEW).unwrap();
    assert_eq!(
        stale.result.rows().keys().next().unwrap()[1],
        Value::Int128(Some(100))
    );
    let retry = state
        .prepare_submit(&id(PRODUCER), 3, stale_business_value.clone())
        .unwrap();
    assert_eq!(commit(&mut state, retry), (receipt, None));
    assert_eq!(state.database().snapshot(VIEW).unwrap(), stale);

    let another = id("44444444-4444-4444-8444-444444444444");
    let registered = state
        .prepare_producer(
            another.clone(),
            RegistrationDefinition {
                label: "second source writer".into(),
            },
        )
        .unwrap();
    let (registration, _) = commit(&mut state, registered);
    let independent = state
        .prepare_submit(&another, 1, stale_business_value)
        .unwrap();
    let (first, transition) = commit(&mut state, independent);
    assert_eq!(first.commit(), registration.commit() + 1);
    assert!(transition.is_some());
    assert_eq!(
        state.producer_status(&another).unwrap().high_water_sequence,
        1
    );
    assert_eq!(
        state
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        3
    );
    assert_eq!(
        state.database().snapshot(VIEW).unwrap().result,
        stale.result
    );
}

#[test]
fn producer_registration_retains_original_receipt_and_never_resets_high_water() {
    let (mut state, _) = ready(Limits::default());
    let status = state.producer_status(&id(PRODUCER)).unwrap();
    assert_eq!(status.high_water_sequence, 0);
    assert_eq!(status.registration_commit, 3);
    assert!(status.latest_request_sha256.is_none());
    assert!(status.latest_receipt.is_none());
    let (receipt, _) = accepted(&mut state, 1, request(1, Some(10), Some(3)));
    assert_eq!(receipt.commit(), 4);
    let p = state
        .prepare_producer(
            id(PRODUCER),
            RegistrationDefinition {
                label: "writer".into(),
            },
        )
        .unwrap();
    assert!(matches!(p,DurablePreparation::Existing(ref r) if r.commit()==3));
    assert_eq!(commit(&mut state, p).0.commit(), 3);
    assert_eq!(state.commit(), 4);
    assert_eq!(
        state
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        1
    );
    assert_eq!(
        state
            .prepare_producer(
                id(PRODUCER),
                RegistrationDefinition {
                    label: "different".into()
                }
            )
            .unwrap_err()
            .code,
        "PRODUCER_CONFLICT"
    );
}

#[test]
fn latest_exact_retry_precedes_expected_commit_even_after_unrelated_commits() {
    let (mut state, _) = ready(Limits::default());
    let original = request(1, Some(10), Some(3));
    let (receipt, _) = accepted(&mut state, 1, original.clone());
    let p = state
        .prepare_producer(
            id("44444444-4444-4444-8444-444444444444"),
            RegistrationDefinition {
                label: "another writer".into(),
            },
        )
        .unwrap();
    commit(&mut state, p);
    let p = state.prepare_submit(&id(PRODUCER), 1, original).unwrap();
    assert!(matches!(p, DurablePreparation::Existing(_)));
    assert_eq!(commit(&mut state, p).0, receipt);
    assert_eq!(state.commit(), 5);
    assert_eq!(
        state
            .prepare_submit(&id(PRODUCER), 1, request(1, Some(11), Some(3)))
            .unwrap_err()
            .code,
        "IDEMPOTENCY_CONFLICT"
    );
    assert_eq!(
        state
            .prepare_submit(&id(PRODUCER), 3, request(2, None, None))
            .unwrap_err()
            .code,
        "SEQUENCE_GAP"
    );
    accepted(&mut state, 2, request(1, Some(20), None));
    assert_eq!(
        state
            .prepare_submit(&id(PRODUCER), 1, request(1, Some(10), Some(3)))
            .unwrap_err()
            .code,
        "SEQUENCE_EXPIRED"
    );
    assert_eq!(
        state
            .prepare_submit(&id(PRODUCER), 0, request(1, None, None))
            .unwrap_err()
            .code,
        "INVALID_SEQUENCE"
    );
}

#[test]
fn rejected_or_unpublished_preparations_never_advance_data_or_retry_state() {
    let (mut state, _) = ready(Limits::default());
    let before = state.database().base_snapshot().unwrap();
    let candidate = state
        .prepare_submit(&id(PRODUCER), 1, request(1, Some(10), None))
        .unwrap();
    assert_eq!(state.commit(), 3);
    assert_eq!(state.database().base_snapshot().unwrap(), before);
    assert_eq!(
        state
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        0
    );
    drop(candidate);
    let mut bad = request(1, Some(10), None);
    bad.operations.push(Mutation::Insert {
        table_id: TABLE.into(),
        row: vec![Value::Int64(Some(2)), Value::Text(Some("bad".into()))],
    });
    assert_eq!(
        state
            .prepare_submit(&id(PRODUCER), 1, bad)
            .unwrap_err()
            .code,
        "TYPE_MISMATCH"
    );
    assert_eq!(
        state
            .prepare_submit(&id(PRODUCER), 1, request(1, None, Some(0)))
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    assert_eq!(state.commit(), 3);
    assert_eq!(state.database().base_snapshot().unwrap(), before);
    assert_eq!(
        state
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        0
    );
    assert_eq!(
        state
            .prepare_submit(
                &id("44444444-4444-4444-8444-444444444444"),
                1,
                request(1, None, None)
            )
            .unwrap_err()
            .code,
        "UNKNOWN_PRODUCER"
    );
    accepted(&mut state, 1, request(1, Some(10), None));
    let (receipt, record) = accepted(&mut state, 2, request(1, Some(10), None));
    assert_eq!(receipt.commit(), 5);
    let Transition::DataBatch(payload) = record else {
        panic!("batch")
    };
    assert_eq!(payload.receipt.changed_key_count.get(), 0);
    assert_eq!(
        state
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        2
    );
}

#[test]
fn catalog_retries_preserve_creation_receipts_and_stable_column_identity() {
    let (mut state, _) = ready(Limits::default());
    accepted(&mut state, 1, request(1, Some(10), None));
    let p = state.prepare_table(id(TABLE), table()).unwrap();
    assert!(matches!(p,DurablePreparation::Existing(ref r) if r.commit()==1));
    let p = state
        .prepare_view(
            id(VIEW),
            name("totals"),
            "SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts".into(),
        )
        .unwrap();
    assert!(matches!(p,DurablePreparation::Existing(ref r) if r.commit()==2));
    let mut altered = table();
    altered.columns[1].column_id = id("cccccccc-cccc-4ccc-8ccc-cccccccccccc");
    assert_eq!(
        state.prepare_table(id(TABLE), altered).unwrap_err().code,
        "CATALOG_CONFLICT"
    );
    assert_eq!(
        state
            .prepare_view(
                id(VIEW),
                name("totals"),
                "SELECT COUNT(*) AS n FROM facts".into()
            )
            .unwrap_err()
            .code,
        "CATALOG_CONFLICT"
    );
    assert_eq!(state.commit(), 4);
}

#[test]
fn producer_capacity_refuses_without_expiring_existing_identities() {
    let mut state = DurableState::new(Limits::default());
    for sequence in 1..=64 {
        let key = id(&format!("00000000-0000-4000-8000-{sequence:012x}"));
        let p = state
            .prepare_producer(
                key,
                RegistrationDefinition {
                    label: "writer".into(),
                },
            )
            .unwrap();
        commit(&mut state, p);
    }
    assert_eq!(state.commit(), 64);
    assert_eq!(
        state
            .prepare_producer(
                id(PRODUCER),
                RegistrationDefinition {
                    label: "overflow".into()
                }
            )
            .unwrap_err()
            .code,
        "PRODUCER_LIMIT"
    );
    let p = state
        .prepare_producer(
            id("00000000-0000-4000-8000-000000000001"),
            RegistrationDefinition {
                label: "writer".into(),
            },
        )
        .unwrap();
    assert_eq!(commit(&mut state, p).0.commit(), 1);
    assert_eq!(state.commit(), 64);
}

#[test]
fn retained_canonical_retry_bodies_are_part_of_state_and_staging_admission() {
    for limits in [
        Limits {
            max_state_bytes: 32_768,
            ..Limits::default()
        },
        Limits {
            max_staged_bytes: 16_384,
            ..Limits::default()
        },
    ] {
        let (mut state, _) = ready(limits);
        let mut input = request(1, Some(10), None);
        input.operations = vec![input.operations[0].clone(); 500];
        assert_eq!(
            state
                .prepare_submit(&id(PRODUCER), 1, input)
                .err()
                .map(|e| e.code)
                .as_deref(),
            Some("MEMORY_LIMIT")
        );
        assert_eq!(state.commit(), 3);
        assert!(state.database().table_rows(TABLE).unwrap().is_empty());
        assert_eq!(
            state
                .producer_status(&id(PRODUCER))
                .unwrap()
                .high_water_sequence,
            0
        );
        accepted(&mut state, 1, request(1, Some(10), None));
        assert_eq!(state.commit(), 4);
    }
}

#[test]
fn text_primary_keys_and_ordered_normalization_replay_without_losing_exact_identity() {
    let mut state = DurableState::new(Limits::default());
    let mut definition = table();
    definition.columns[0].data_type = DataType::Text;
    let p = state.prepare_table(id(TABLE), definition).unwrap();
    let mut history = vec![commit(&mut state, p).1.unwrap()];
    let p = state
        .prepare_producer(
            id(PRODUCER),
            RegistrationDefinition {
                label: "writer".into(),
            },
        )
        .unwrap();
    history.push(commit(&mut state, p).1.unwrap());
    let row = |key: &str| vec![Value::Text(Some(key.into())), Value::Int64(Some(10))];
    let input = Request {
        schema_versions: Default::default(),
        expected_commit: Some(DecimalU64::new(2)),
        operations: vec![
            Mutation::Insert {
                table_id: TABLE.into(),
                row: row("é"),
            },
            Mutation::Upsert {
                table_id: TABLE.into(),
                row: row("e\u{301}"),
            },
            Mutation::Delete {
                table_id: TABLE.into(),
                key: Value::Text(Some("é".into())),
            },
            Mutation::Delete {
                table_id: TABLE.into(),
                key: Value::Text(Some("absent".into())),
            },
        ],
    };
    let (_, record) = accepted(&mut state, 1, input.clone());
    let Transition::DataBatch(payload) = &record else {
        panic!("batch")
    };
    assert_eq!(payload.changes.len(), 1);
    assert_eq!(payload.changes[0].key, Value::Text(Some("e\u{301}".into())));
    history.push(record);
    let mut recovered = DurableState::new(Limits::default());
    for t in history {
        recovered.apply_replay(&t, t.commit()).unwrap();
    }
    assert_eq!(
        recovered.database().base_snapshot().unwrap(),
        state.database().base_snapshot().unwrap()
    );
    assert!(matches!(
        recovered.prepare_submit(&id(PRODUCER), 1, input).unwrap(),
        DurablePreparation::Existing(_)
    ));
}

#[test]
fn stale_and_cross_instance_candidates_cannot_publish_retry_or_relational_state() {
    let (mut state, _) = ready(Limits::default());
    let (mut other, _) = ready(Limits::default());
    let DurablePreparation::Pending(stale) = state
        .prepare_submit(&id(PRODUCER), 1, request(1, Some(10), None))
        .unwrap()
    else {
        panic!("pending")
    };
    assert_eq!(other.publish(*stale).unwrap_err().code, "CONFLICT");
    assert_eq!(other.commit(), 3);
    let DurablePreparation::Pending(stale) = state
        .prepare_submit(&id(PRODUCER), 1, request(1, Some(10), None))
        .unwrap()
    else {
        panic!("pending")
    };
    accepted(&mut state, 1, request(2, Some(20), None));
    assert_eq!(state.publish(*stale).unwrap_err().code, "CONFLICT");
    assert_eq!(state.database().table_rows(TABLE).unwrap().len(), 1);
    assert_eq!(
        state
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence,
        1
    );
}

#[test]
fn replay_reconstructs_exact_data_views_catalog_and_latest_retry_receipt() {
    let (mut state, mut history) = ready(Limits::default());
    history.push(accepted(&mut state, 1, request(1, Some(i64::MIN), Some(3))).1);
    history.push(accepted(&mut state, 2, request(2, None, None)).1);
    history.push(accepted(&mut state, 3, request(1, Some(10), None)).1);
    let mut recovered = DurableState::new(Limits::default());
    for transition in &history {
        recovered
            .apply_replay(transition, transition.commit())
            .unwrap();
    }
    assert_eq!(recovered.commit(), state.commit());
    assert_eq!(
        recovered.database().base_snapshot().unwrap(),
        state.database().base_snapshot().unwrap()
    );
    assert_eq!(
        recovered.database().snapshot(VIEW).unwrap(),
        state.database().snapshot(VIEW).unwrap()
    );
    assert_eq!(
        recovered.producer_status(&id(PRODUCER)).unwrap(),
        state.producer_status(&id(PRODUCER)).unwrap()
    );
    assert!(matches!(
        recovered
            .prepare_submit(&id(PRODUCER), 3, request(1, Some(10), None))
            .unwrap(),
        DurablePreparation::Existing(_)
    ));
}

#[test]
fn replay_ignores_new_admission_quotas_but_refuses_insufficient_memory_explicitly() {
    let (mut state, mut history) = ready(Limits::default());
    history.push(accepted(&mut state, 1, request(1, Some(10), Some(3))).1);
    let tight = Limits {
        max_batch_ops: 0,
        max_rows_per_table: 0,
        max_total_rows: 0,
        max_tables: 0,
        max_views: 0,
        max_join_bucket: 0,
        max_work: 0,
        max_delta_rows: 0,
        max_groups: 0,
        ..Limits::default()
    };
    let mut recovered = DurableState::new(tight);
    for transition in &history {
        recovered
            .apply_replay(transition, transition.commit())
            .unwrap();
    }
    assert_eq!(
        recovered.database().snapshot(VIEW).unwrap(),
        state.database().snapshot(VIEW).unwrap()
    );
    assert!(
        recovered
            .prepare_submit(&id(PRODUCER), 2, request(2, Some(5), None))
            .is_err()
    );
    assert!(matches!(
        recovered
            .prepare_submit(&id(PRODUCER), 1, request(1, Some(10), Some(3)))
            .unwrap(),
        DurablePreparation::Existing(_)
    ));
    let mut impossible = DurableState::new(Limits {
        max_state_bytes: 1,
        ..Limits::default()
    });
    assert_eq!(
        impossible.apply_replay(&history[0], 1).unwrap_err().code,
        "RECOVERY_RESOURCE_INCOMPATIBLE"
    );
    assert_eq!(impossible.commit(), 0);
}

#[test]
fn replay_refuses_mismatched_before_images_receipts_bound_metadata_and_commit_order_atomically() {
    let (mut state, mut history) = ready(Limits::default());
    history.push(accepted(&mut state, 1, request(1, Some(10), None)).1);
    let update = accepted(&mut state, 2, request(1, Some(20), None)).1;
    let mut recovered = DurableState::new(Limits::default());
    for t in &history {
        recovered.apply_replay(t, t.commit()).unwrap();
    }
    let before = recovered.database().base_snapshot().unwrap();
    let mut bad = update.clone();
    let Transition::DataBatch(payload) = &mut bad else {
        panic!("batch")
    };
    payload.changes[0].before.as_mut().unwrap()[1] = Value::Int64(Some(11));
    assert_eq!(
        recovered.apply_replay(&bad, 5).unwrap_err().code,
        "REPLAY_MISMATCH"
    );
    assert_eq!(recovered.commit(), 4);
    assert_eq!(recovered.database().base_snapshot().unwrap(), before);
    assert_eq!(
        recovered.apply_replay(&update, 6).unwrap_err().code,
        "REPLAY_ORDER"
    );
    let mut bad = update.clone();
    let Transition::DataBatch(payload) = &mut bad else {
        panic!("batch")
    };
    payload.receipt.changed_key_count = DecimalU64::new(0);
    assert!(recovered.apply_replay(&bad, 5).is_err());
    assert_eq!(recovered.commit(), 4);
    let mut bad = history[1].clone();
    let Transition::Catalog(payload) = &mut bad else {
        panic!("catalog")
    };
    let CatalogDefinition::View(view) = &mut payload.definition else {
        panic!("view")
    };
    view.output_schema[0].nullable = true;
    let mut empty = DurableState::new(Limits::default());
    empty.apply_replay(&history[0], 1).unwrap();
    assert_eq!(
        empty.apply_replay(&bad, 2).unwrap_err().code,
        "REPLAY_MISMATCH"
    );
    assert_eq!(empty.commit(), 1);
    recovered.apply_replay(&update, 5).unwrap();
    assert_eq!(recovered.commit(), 5);
}
