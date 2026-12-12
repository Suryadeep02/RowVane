#[allow(dead_code)]
mod oracle_support;
use rowvane_core::{
    DataType, Identifier, Row, Value,
    checkpoint::{CheckpointBudget, read_checkpoint, write_checkpoint},
    database::Mutation,
    durable::*,
    limits::Limits,
};
use std::{
    collections::BTreeMap,
    io::{self, IoSlice, Write},
};
fn id(n: u32) -> Id {
    Id::new(&format!("{n:08x}-0000-4000-8000-000000000000")).unwrap()
}
fn name(text: &str) -> Identifier {
    Identifier::new(text, false).unwrap()
}
fn done(state: &mut DurableState, prepared: DurablePreparation) -> DurableReceipt {
    match prepared {
        DurablePreparation::Existing(receipt) => receipt,
        DurablePreparation::Pending(candidate) => state.publish(*candidate).unwrap(),
    }
}
fn row(key: i64, dimension: i64, amount: Option<i64>) -> Row {
    vec![
        Value::Int64(Some(key)),
        Value::Int64(Some(dimension)),
        Value::Int64(amount),
    ]
}
fn insert(table: u32, row: Row) -> Mutation {
    Mutation::Insert {
        table_id: id(table).as_str().into(),
        row,
    }
}
fn upsert(table: u32, row: Row) -> Mutation {
    Mutation::Upsert {
        table_id: id(table).as_str().into(),
        row,
    }
}
fn delete(table: u32, key: i64) -> Mutation {
    Mutation::Delete {
        table_id: id(table).as_str().into(),
        key: Value::Int64(Some(key)),
    }
}
fn submit(
    state: &mut DurableState,
    producer: u32,
    sequence: u64,
    request: Request,
) -> DurableReceipt {
    let prepared = state
        .prepare_submit(&id(producer), sequence, request)
        .unwrap();
    done(state, prepared)
}
fn request(operations: Vec<Mutation>) -> Request {
    Request {
        schema_versions: Default::default(),
        expected_commit: None,
        operations,
    }
}
fn latest_a() -> Request {
    Request {
        schema_versions: Default::default(),
        expected_commit: Some(DecimalU64::new(10)),
        operations: vec![
            upsert(1, row(1, 10, Some(9))),
            upsert(1, row(1, 10, Some(5))),
        ],
    }
}

#[derive(Default)]
struct VectoredCheckpoint {
    bytes: Vec<u8>,
    simple_writes: usize,
    record_writes: usize,
    max_write: Option<usize>,
    interrupt_next: bool,
    stop_after: Option<usize>,
}

impl Write for VectoredCheckpoint {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.simple_writes += 1;
        self.bytes.write(bytes)
    }

    fn write_vectored(&mut self, slices: &[IoSlice<'_>]) -> io::Result<usize> {
        self.record_writes += 1;
        if std::mem::take(&mut self.interrupt_next) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        if self
            .stop_after
            .is_some_and(|limit| self.record_writes > limit)
        {
            return Ok(0);
        }
        let mut remaining = self.max_write.unwrap_or(usize::MAX);
        let mut written = 0;
        for bytes in slices {
            let length = bytes.len().min(remaining);
            self.bytes.extend_from_slice(&bytes[..length]);
            written += length;
            remaining -= length;
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn checkpoint_coalesces_each_record_with_identical_bytes_and_summary() {
    let state = populated();
    let instance = id(42);
    let mut expected = Vec::new();
    let summary = write_checkpoint(
        &mut expected,
        &instance,
        &state,
        CheckpointBudget::default(),
    )
    .unwrap();
    let mut output = VectoredCheckpoint::default();
    let observed =
        write_checkpoint(&mut output, &instance, &state, CheckpointBudget::default()).unwrap();
    assert_eq!(observed, summary);
    assert_eq!(output.bytes, expected);
    assert_eq!(output.simple_writes, 1);
    assert_eq!(output.record_writes as u64, summary.records);

    let mut short = VectoredCheckpoint {
        max_write: Some(37),
        interrupt_next: true,
        ..Default::default()
    };
    let observed =
        write_checkpoint(&mut short, &instance, &state, CheckpointBudget::default()).unwrap();
    assert_eq!(observed, summary);
    assert_eq!(short.bytes, expected);
    assert!(short.record_writes > output.record_writes);

    let mut stops = VectoredCheckpoint {
        max_write: Some(37),
        stop_after: Some(1),
        ..Default::default()
    };
    assert!(write_checkpoint(&mut stops, &instance, &state, CheckpointBudget::default()).is_err());
    assert!(expected.starts_with(&stops.bytes));
    assert!(stops.bytes.len() < expected.len());
    assert_eq!(stops.record_writes, 2);
}

#[test]
fn checkpoint_repacking_respects_the_published_state_budget() {
    fn load(limits: Limits) -> (DurableState, u64) {
        let mut state = DurableState::new(limits);
        let table = state
            .prepare_table(
                id(1),
                TableDefinition {
                    name: name("facts"),
                    primary_key_column_id: id(2),
                    columns: vec![StoredColumn {
                        column_id: id(2),
                        name: name("id"),
                        data_type: DataType::Text,
                        nullable: false,
                    }],
                },
            )
            .unwrap();
        done(&mut state, table);
        let producer = state
            .prepare_producer(
                id(3),
                RegistrationDefinition {
                    label: "writer".into(),
                },
            )
            .unwrap();
        done(&mut state, producer);
        let mut bytes = 0;
        // Live insertion fills two pages. Sorted checkpoint rows fill three.
        for (sequence, n) in (0..=128).step_by(2).chain((1..=63).step_by(2)).enumerate() {
            let suffix = if n == 32 || n == 64 {
                "x".repeat(256)
            } else {
                String::new()
            };
            let key = Value::Text(Some(format!("{n:03}{suffix}")));
            let prepared = state
                .prepare_submit(
                    &id(3),
                    (sequence + 1) as u64,
                    request(vec![insert(1, vec![key])]),
                )
                .unwrap();
            let DurablePreparation::Pending(candidate) = prepared else {
                panic!("each new sequence prepares a candidate");
            };
            bytes = bytes.max(candidate.state_bytes_estimate());
            state.publish(*candidate).unwrap();
        }
        (state, bytes)
    }

    let (_, max_state_bytes) = load(Limits::default());
    let limits = Limits {
        max_state_bytes,
        ..Limits::default()
    };
    let (state, _) = load(limits.clone());
    let mut bytes = Vec::new();
    write_checkpoint(&mut bytes, &id(4), &state, CheckpointBudget::default()).unwrap();
    let (recovered, _) = read_checkpoint(
        &mut bytes.as_slice(),
        &id(4),
        state.commit(),
        limits.clone(),
    )
    .unwrap();
    assert_eq!(
        recovered.database().base_snapshot().unwrap(),
        state.database().base_snapshot().unwrap()
    );
    let recovered = DurableState::from_snapshot(state.snapshot_state().unwrap(), limits).unwrap();
    assert_eq!(
        recovered.database().base_snapshot().unwrap(),
        state.database().base_snapshot().unwrap()
    );
}

fn populated() -> DurableState {
    let mut state = DurableState::new(Limits::default());
    for (table, table_name, columns) in [
        (
            1,
            "facts",
            vec![
                ("id", DataType::Int64, false),
                ("dim", DataType::Int64, false),
                ("amount", DataType::Int64, true),
            ],
        ),
        (
            2,
            "dims",
            vec![
                ("id", DataType::Int64, false),
                ("label", DataType::Text, false),
            ],
        ),
    ] {
        let columns = columns
            .into_iter()
            .enumerate()
            .map(|(index, (column_name, data_type, nullable))| StoredColumn {
                column_id: id(100 + table * 10 + index as u32),
                name: name(column_name),
                data_type,
                nullable,
            })
            .collect::<Vec<_>>();
        let definition = TableDefinition {
            name: name(table_name),
            primary_key_column_id: columns[0].column_id.clone(),
            columns,
        };
        let prepared = state.prepare_table(id(table), definition).unwrap();
        done(&mut state, prepared);
        if table == 1 {
            let prepared = state
                .prepare_producer(
                    id(6),
                    RegistrationDefinition {
                        label: "writer-6".into(),
                    },
                )
                .unwrap();
            done(&mut state, prepared);
        }
    }
    for (view, view_name, sql) in [
        (
            3,
            "joined",
            "SELECT label, SUM(amount) AS total, COUNT(*) AS n FROM facts JOIN dims ON facts.dim = dims.id GROUP BY dims.id, dims.label",
        ),
        (4, "projected", "SELECT id, amount FROM facts"),
        (
            5,
            "totals",
            "SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts",
        ),
    ] {
        let prepared = state
            .prepare_view(id(view), name(view_name), sql.into())
            .unwrap();
        done(&mut state, prepared);
    }
    {
        let producer = 7;
        let prepared = state
            .prepare_producer(
                id(producer),
                RegistrationDefinition {
                    label: format!("writer-{producer}"),
                },
            )
            .unwrap();
        done(&mut state, prepared);
    }
    assert_eq!(
        submit(
            &mut state,
            6,
            1,
            request(vec![
                insert(
                    2,
                    vec![Value::Int64(Some(10)), Value::Text(Some("é".into()))]
                ),
                insert(
                    2,
                    vec![Value::Int64(Some(20)), Value::Text(Some("é".into()))]
                ),
                insert(1, row(1, 10, Some(5))),
                insert(1, row(2, 20, Some(5))),
                insert(1, row(3, 10, None))
            ])
        )
        .commit(),
        8
    );
    assert_eq!(
        submit(&mut state, 6, 2, request(vec![delete(1, 3)])).commit(),
        9
    );
    state
}
fn final_state() -> DurableState {
    let mut state = populated();
    assert_eq!(
        submit(&mut state, 7, 1, request(vec![delete(1, 999)])).commit(),
        10
    );
    assert_eq!(submit(&mut state, 6, 3, latest_a()).commit(), 11);
    assert_eq!(
        submit(
            &mut state,
            7,
            2,
            request(vec![
                upsert(1, row(1, 10, Some(7))),
                delete(1, 2),
                insert(1, row(4, 20, Some(5)))
            ])
        )
        .commit(),
        12
    );
    state
}
fn verify(state: &DurableState, client: &mut oracle_support::OracleClient) {
    let response=client.exchange(&serde_json::json!({"tables":state.database().base_snapshot().unwrap(),"queries":[{"id":id(3),"sql":"SELECT label, SUM(amount) AS total, COUNT(*) AS n FROM facts JOIN dims ON facts.dim = dims.id GROUP BY dims.id, dims.label","types":["text","int128","int128"]},{"id":id(4),"sql":"SELECT id, amount FROM facts","types":["int64","int64"]},{"id":id(5),"sql":"SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts","types":["int128","int128"]}]})).unwrap();
    assert_eq!(response["outcome"], "ok");
    assert_eq!(response["version"], "2.0.0");
    for result in response["results"].as_array().unwrap() {
        let expected = result["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|wire| {
                (
                    serde_json::from_value::<Row>(wire["values"].clone()).unwrap(),
                    wire["multiplicity"]
                        .as_str()
                        .unwrap()
                        .parse::<i128>()
                        .unwrap(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            state
                .database()
                .snapshot(result["id"].as_str().unwrap())
                .unwrap()
                .result
                .rows(),
            &expected
        );
    }
}

#[test]
fn generation_checkpoint_retains_two_receipts_and_rebuilds_the_latest_bound_plan() {
    let mut state = final_state();
    let view = id(8);
    let build = ViewLifecycleRequest::Build(BuildViewRequest {
        operation_id: id(301),
        view_id: view.clone(),
        name: name("loaded"),
        sql: "SELECT amount FROM facts".into(),
        expected_commit: Some(DecimalU64::new(12)),
    });
    let old_replace = ViewLifecycleRequest::Replace(ReplaceViewRequest {
        operation_id: id(302),
        view_id: view.clone(),
        expected_generation: DecimalU64::new(1),
        sql: "SELECT COUNT(*) AS n FROM facts".into(),
        expected_commit: Some(DecimalU64::new(13)),
    });
    let latest = ViewLifecycleRequest::Replace(ReplaceViewRequest {
        operation_id: id(303),
        view_id: view.clone(),
        expected_generation: DecimalU64::new(2),
        sql: "SELECT label, SUM(amount) AS total FROM facts JOIN dims ON facts.dim = dims.id GROUP BY dims.id, label".into(),
        expected_commit: Some(DecimalU64::new(15)),
    });
    let prepared = state.prepare_view_lifecycle(build.clone()).unwrap();
    let build_receipt = done(&mut state, prepared);
    let prepared = state.prepare_view_lifecycle(old_replace.clone()).unwrap();
    assert_eq!(done(&mut state, prepared).commit(), 14);
    assert_eq!(
        submit(&mut state, 6, 4, request(vec![upsert(1, row(1, 10, None))])).commit(),
        15
    );
    let prepared = state.prepare_view_lifecycle(latest.clone()).unwrap();
    let latest_receipt = done(&mut state, prepared);
    assert_eq!(latest_receipt.commit(), 16);
    let prepared = state
        .prepare_view_lifecycle(ViewLifecycleRequest::Replace(ReplaceViewRequest {
            operation_id: id(304),
            view_id: id(4),
            expected_generation: DecimalU64::new(1),
            sql: "SELECT amount FROM facts".into(),
            expected_commit: None,
        }))
        .unwrap();
    assert_eq!(done(&mut state, prepared).commit(), 17);

    let expected = state.database().snapshot(view.as_str()).unwrap();
    assert_eq!(expected.generation, 3);
    assert_eq!(
        expected.result.rows(),
        &BTreeMap::from([
            (vec![Value::Text(Some("é".into())), Value::Int128(None)], 1),
            (
                vec![Value::Text(Some("é".into())), Value::Int128(Some(5))],
                1
            ),
        ])
    );
    let snapshot = state.snapshot_state().unwrap();
    assert!(!snapshot.catalog.iter().any(|record| record.commit() == 14));
    let mut rebuilt = DurableState::from_snapshot(snapshot.clone(), Limits::default()).unwrap();
    assert_eq!(
        rebuilt.database().snapshot(view.as_str()).unwrap(),
        expected
    );
    assert_eq!(rebuilt.snapshot_state().unwrap(), snapshot);
    for (retry, receipt) in [(build, build_receipt), (latest, latest_receipt)] {
        let DurablePreparation::Existing(retry_receipt) =
            rebuilt.prepare_view_lifecycle(retry).unwrap()
        else {
            panic!("retained operation would be published twice");
        };
        assert_eq!(retry_receipt, receipt);
    }
    assert_eq!(
        rebuilt
            .prepare_view_lifecycle(old_replace)
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    let DurablePreparation::Existing(original) = rebuilt
        .prepare_view(
            id(4),
            name("projected"),
            "SELECT id, amount FROM facts".into(),
        )
        .unwrap()
    else {
        panic!("original Stage A registration would be recreated");
    };
    assert_eq!(original.commit(), 5);

    let mut forged = snapshot;
    let record = forged
        .catalog
        .iter_mut()
        .find(|record| record.commit() == 16)
        .unwrap();
    let Transition::ViewLifecycle(payload) = record else {
        panic!("replacement record");
    };
    let ViewLifecycleRequest::Replace(body) = &mut payload.request else {
        panic!("replacement body");
    };
    body.expected_generation = DecimalU64::new(3);
    payload.receipt.generation = DecimalU64::new(4);
    payload.request_sha256 = payload.request.fingerprint().unwrap();
    let producer = forged
        .producers
        .iter_mut()
        .find(|producer| producer.producer_id == id(6))
        .unwrap();
    producer.high_water_sequence = DecimalU64::new(3);
    // Keep the total history length valid by moving a submission to the view.
    // Of cuts 14 and 15 between creation and replacement, cut 15 belongs to
    // producer 6. Only one earlier replacement can have occupied this range.
    assert_eq!(
        DurableState::from_snapshot(forged, Limits::default())
            .unwrap_err()
            .code,
        "CORRUPT_CHECKPOINT"
    );

    let instance = id(500);
    let mut wire = Vec::new();
    let written =
        write_checkpoint(&mut wire, &instance, &state, CheckpointBudget::default()).unwrap();
    assert_eq!(&wire[8..10], &2u16.to_le_bytes());
    assert_eq!(&wire[40..44], &2u32.to_le_bytes());
    let (mut streamed, read) =
        read_checkpoint(&mut wire.as_slice(), &instance, 17, Limits::default()).unwrap();
    assert_eq!(written, read);
    assert_eq!(
        streamed.database().snapshot(view.as_str()).unwrap(),
        expected
    );
    for engine in [&mut rebuilt, &mut streamed, &mut state] {
        submit(engine, 7, 3, request(vec![delete(2, 20)]));
        let result = engine.database().snapshot(view.as_str()).unwrap();
        assert_eq!(result.generation, 3);
        assert_eq!(
            result.result.rows(),
            &BTreeMap::from([(vec![Value::Text(Some("é".into())), Value::Int128(None)], 1,)])
        );
    }
}

#[test]
fn checkpoint_preserves_sparse_original_receipts_and_latest_retry() {
    let mut client = oracle_support::OracleClient::new().unwrap();
    let state = populated();
    let joined = state.database().snapshot(id(3).as_str()).unwrap();
    assert_eq!(
        joined.result.rows(),
        &BTreeMap::from([(
            vec![
                Value::Text(Some("é".into())),
                Value::Int128(Some(5)),
                Value::Int128(Some(1))
            ],
            2
        )])
    );
    let rebuilt =
        DurableState::from_snapshot(state.snapshot_state().unwrap(), Limits::default()).unwrap();
    assert_eq!(rebuilt.commit(), 9);
    assert_eq!(
        rebuilt.database().base_snapshot().unwrap(),
        state.database().base_snapshot().unwrap()
    );
    assert_eq!(rebuilt.database().snapshot(id(3).as_str()).unwrap(), joined);
    verify(&rebuilt, &mut client);
    let state = final_state();
    let snapshot = state.snapshot_state().unwrap();
    assert_eq!(snapshot.commit.get(), 12);
    let mut rebuilt = DurableState::from_snapshot(snapshot, Limits::default()).unwrap();
    assert_eq!(
        rebuilt
            .database()
            .table_rows(id(1).as_str())
            .unwrap()
            .values()
            .cloned()
            .collect::<Vec<_>>(),
        vec![row(1, 10, Some(7)), row(4, 20, Some(5))]
    );
    assert_eq!(
        rebuilt.database().base_snapshot().unwrap(),
        state.database().base_snapshot().unwrap()
    );
    for view in [3, 4, 5] {
        assert_eq!(
            rebuilt.database().snapshot(id(view).as_str()).unwrap(),
            state.database().snapshot(id(view).as_str()).unwrap()
        );
    }
    for producer in [6, 7] {
        assert_eq!(
            rebuilt.producer_status(&id(producer)).unwrap(),
            state.producer_status(&id(producer)).unwrap()
        );
    }
    let prepared = rebuilt.prepare_submit(&id(6), 3, latest_a()).unwrap();
    assert_eq!(done(&mut rebuilt, prepared).commit(), 11);
    assert_eq!(rebuilt.commit(), 12);
    verify(&rebuilt, &mut client);
    let prepared = rebuilt
        .prepare_producer(
            id(6),
            RegistrationDefinition {
                label: "writer-6".into(),
            },
        )
        .unwrap();
    assert_eq!(done(&mut rebuilt, prepared).commit(), 2);
    let view=rebuilt.prepare_view(id(3),name("joined"),"SELECT label, SUM(amount) AS total, COUNT(*) AS n FROM facts JOIN dims ON facts.dim = dims.id GROUP BY dims.id, dims.label".into()).unwrap();
    assert_eq!(done(&mut rebuilt, view).commit(), 4);
}

#[test]
fn checkpoint_reconstruction_ignores_new_admission_but_preserves_memory_budgets() {
    let original = final_state();
    let snapshot = original.snapshot_state().unwrap();
    let limits = Limits {
        max_batch_ops: 0,
        max_rows_per_table: 0,
        max_total_rows: 0,
        max_tables: 0,
        max_views: 0,
        max_work: 0,
        max_groups: 0,
        max_join_bucket: 0,
        max_delta_rows: 0,
        ..Limits::default()
    };
    let rebuilt = DurableState::from_snapshot(snapshot.clone(), limits).unwrap();
    assert_eq!(
        rebuilt.database().base_snapshot().unwrap(),
        original.database().base_snapshot().unwrap()
    );
    assert_eq!(rebuilt.commit(), 12);
    for limits in [
        Limits {
            max_state_bytes: 1,
            ..Limits::default()
        },
        Limits {
            max_staged_bytes: 1,
            ..Limits::default()
        },
    ] {
        assert_eq!(
            DurableState::from_snapshot(snapshot.clone(), limits)
                .unwrap_err()
                .code,
            "RECOVERY_RESOURCE_INCOMPATIBLE"
        );
    }
    assert_eq!(original.commit(), 12);
}

#[test]
fn checkpoint_rebuilt_indexes_accept_retractions_nulls_and_last_member_removal() {
    let original = populated();
    let mut rebuilt =
        DurableState::from_snapshot(original.snapshot_state().unwrap(), Limits::default()).unwrap();
    let mut client = oracle_support::OracleClient::new().unwrap();
    assert_eq!(
        submit(&mut rebuilt, 6, 3, request(vec![delete(1, 1)])).commit(),
        10
    );
    assert_eq!(
        rebuilt
            .database()
            .snapshot(id(3).as_str())
            .unwrap()
            .result
            .rows(),
        &BTreeMap::from([(
            vec![
                Value::Text(Some("é".into())),
                Value::Int128(Some(5)),
                Value::Int128(Some(1))
            ],
            1
        )])
    );
    verify(&rebuilt, &mut client);
    submit(
        &mut rebuilt,
        6,
        4,
        request(vec![upsert(1, row(2, 20, None))]),
    );
    assert_eq!(
        rebuilt
            .database()
            .snapshot(id(3).as_str())
            .unwrap()
            .result
            .rows(),
        &BTreeMap::from([(
            vec![
                Value::Text(Some("é".into())),
                Value::Int128(None),
                Value::Int128(Some(1))
            ],
            1
        )])
    );
    verify(&rebuilt, &mut client);
    submit(&mut rebuilt, 6, 5, request(vec![delete(1, 2)]));
    assert!(
        rebuilt
            .database()
            .snapshot(id(3).as_str())
            .unwrap()
            .result
            .rows()
            .is_empty()
    );
    assert_eq!(
        rebuilt
            .database()
            .snapshot(id(5).as_str())
            .unwrap()
            .result
            .rows(),
        &BTreeMap::from([(vec![Value::Int128(Some(0)), Value::Int128(None)], 1)])
    );
    verify(&rebuilt, &mut client);
    assert_eq!(original.commit(), 9);
    assert_eq!(
        original
            .database()
            .table_rows(id(1).as_str())
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn owned_snapshot_input_reservations_include_vector_backing_capacity() {
    let state = populated();
    let mut snapshot = state.snapshot_state().unwrap();
    snapshot.tables[0].rows.reserve_exact(200_000);
    assert_eq!(
        DurableState::from_snapshot(
            snapshot,
            Limits {
                max_staged_bytes: 65536,
                ..Limits::default()
            }
        )
        .unwrap_err()
        .code,
        "RECOVERY_RESOURCE_INCOMPATIBLE"
    );
    assert_eq!(state.commit(), 9);
}

#[test]
fn producer_snapshot_requires_explicit_nullable_latest_fields() {
    let snapshot = populated().snapshot_state().unwrap();
    let producer = &snapshot.producers[1];
    let value = serde_json::to_value(producer).unwrap();
    assert_eq!(
        serde_json::from_value::<ProducerSnapshot>(value.clone()).unwrap(),
        *producer
    );
    for field in [
        "latest_request_json",
        "latest_request_sha256",
        "latest_receipt",
    ] {
        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<ProducerSnapshot>(missing).is_err(),
            "missing {field} accepted as null"
        );
    }
}

#[test]
fn checkpoint_latest_request_must_match_immutable_schema_and_original_expected_cut() {
    let state = final_state();
    for variant in 0..3 {
        let mut snapshot = state.snapshot_state().unwrap();
        let producer = &mut snapshot.producers[0];
        let mut body: Request =
            serde_json::from_str(producer.latest_request_json.as_ref().unwrap()).unwrap();
        match variant {
            0 => {
                let Mutation::Upsert { row, .. } = &mut body.operations[0] else {
                    panic!()
                };
                row[2] = Value::Text(Some("invalid".into()));
            }
            1 => {
                let Mutation::Upsert { table_id, .. } = &mut body.operations[0] else {
                    panic!()
                };
                *table_id = id(999).as_str().into();
            }
            _ => body.expected_commit = Some(DecimalU64::new(1)),
        }
        producer.latest_request_json =
            Some(String::from_utf8(request_bytes(&body).unwrap()).unwrap());
        producer.latest_request_sha256 = Some(request_sha256(&body).unwrap());
        assert!(
            matches!(DurableState::from_snapshot(snapshot,Limits::default()),Err(error) if error.code=="CORRUPT_CHECKPOINT"),
            "inconsistent canonical latest request accepted: {variant}"
        );
    }
}

#[test]
fn checkpoint_rejects_inconsistent_catalog_rows_receipts_and_producer_state() {
    let original = final_state();
    let snapshot = original.snapshot_state().unwrap();
    let mut bad = Vec::new();
    let mut value = snapshot.clone();
    value.catalog.push(value.catalog[0].clone());
    bad.push(value);
    let mut value = snapshot.clone();
    value.tables.pop();
    bad.push(value);
    let mut value = snapshot.clone();
    value.tables.push(SnapshotTable {
        table_id: id(999),
        rows: Vec::new(),
    });
    bad.push(value);
    let mut value = snapshot.clone();
    let duplicate = value.tables[0].rows[0].clone();
    value.tables[0].rows.push(duplicate);
    bad.push(value);
    let mut value = snapshot.clone();
    value.tables[0].rows[0][0] = Value::Int64(None);
    bad.push(value);
    let mut value = snapshot.clone();
    value.tables[0].rows[0][2] = Value::Text(Some("wrong".into()));
    bad.push(value);
    let mut value = snapshot.clone();
    value.producers[0].latest_request_json = None;
    bad.push(value);
    let mut value = snapshot.clone();
    value.producers[0].high_water_sequence = DecimalU64::new(0);
    bad.push(value);
    let mut value = snapshot.clone();
    value.producers[0].latest_request_sha256 = Some("0".repeat(64));
    bad.push(value);
    let mut value = snapshot.clone();
    value.producers[0].latest_receipt.as_mut().unwrap().commit = DecimalU64::new(13);
    bad.push(value);
    let mut value = snapshot.clone();
    value.commit = DecimalU64::new(13);
    bad.push(value);
    let mut value = snapshot.clone();
    if let Transition::Catalog(record) = &mut value.catalog[2] {
        let CatalogDefinition::View(view) = &mut record.definition else {
            panic!()
        };
        view.bound_table_ids.reverse();
    }
    bad.push(value);
    let mut value = snapshot.clone();
    value.commit = DecimalU64::new(7);
    for producer in &mut value.producers {
        producer.high_water_sequence = DecimalU64::new(0);
        producer.latest_request_json = None;
        producer.latest_request_sha256 = None;
        producer.latest_receipt = None;
    }
    bad.push(value);
    for (variant, value) in bad.into_iter().enumerate() {
        assert!(
            matches!(DurableState::from_snapshot(value,Limits::default()),Err(error) if error.code=="CORRUPT_CHECKPOINT"),
            "inconsistent checkpoint accepted: {variant}"
        );
    }
    assert_eq!(original.commit(), 12);
    let mut future = snapshot;
    if let Transition::Catalog(record) = &mut future.catalog[0] {
        record.semantic_version = "2".into();
    }
    assert_eq!(
        DurableState::from_snapshot(future, Limits::default())
            .unwrap_err()
            .code,
        "UNSUPPORTED_SEMANTICS"
    );
}

#[test]
fn checkpoint_terminal_cut_remains_readable_and_exact_retryable_without_wrap() {
    let mut state = DurableState::new(Limits::default());
    let prepared = state
        .prepare_table(
            id(1),
            TableDefinition {
                name: name("keys"),
                primary_key_column_id: id(101),
                columns: vec![StoredColumn {
                    column_id: id(101),
                    name: name("id"),
                    data_type: DataType::Int64,
                    nullable: false,
                }],
            },
        )
        .unwrap();
    done(&mut state, prepared);
    let prepared = state
        .prepare_producer(
            id(2),
            RegistrationDefinition {
                label: "terminal".into(),
            },
        )
        .unwrap();
    done(&mut state, prepared);
    let body = request(vec![upsert(1, vec![Value::Int64(Some(1))])]);
    submit(&mut state, 2, 1, body.clone());
    let mut snapshot = state.snapshot_state().unwrap();
    snapshot.commit = DecimalU64::new(u64::MAX);
    snapshot.producers[0].high_water_sequence = DecimalU64::new(u64::MAX - 2);
    snapshot.producers[0]
        .latest_receipt
        .as_mut()
        .unwrap()
        .commit = DecimalU64::new(u64::MAX);
    let mut state = DurableState::from_snapshot(snapshot, Limits::default()).unwrap();
    assert_eq!(state.commit(), u64::MAX);
    assert_eq!(
        state
            .database()
            .table_rows(id(1).as_str())
            .unwrap()
            .values()
            .cloned()
            .collect::<Vec<_>>(),
        vec![vec![Value::Int64(Some(1))]]
    );
    let prepared = state
        .prepare_submit(&id(2), u64::MAX - 2, body.clone())
        .unwrap();
    assert_eq!(done(&mut state, prepared).commit(), u64::MAX);
    assert_eq!(
        state
            .prepare_submit(&id(2), u64::MAX - 1, body)
            .unwrap_err()
            .code,
        "COUNTER_OVERFLOW"
    );
}

#[test]
fn checkpoint_text_keys_do_not_normalize_distinct_unicode_spellings() {
    let mut state = DurableState::new(Limits::default());
    let prepared = state
        .prepare_table(
            id(1),
            TableDefinition {
                name: name("keys"),
                primary_key_column_id: id(101),
                columns: vec![StoredColumn {
                    column_id: id(101),
                    name: name("id"),
                    data_type: DataType::Text,
                    nullable: false,
                }],
            },
        )
        .unwrap();
    done(&mut state, prepared);
    let prepared = state
        .prepare_producer(
            id(2),
            RegistrationDefinition {
                label: "unicode".into(),
            },
        )
        .unwrap();
    done(&mut state, prepared);
    submit(
        &mut state,
        2,
        1,
        request(vec![
            insert(1, vec![Value::Text(Some("é".into()))]),
            insert(1, vec![Value::Text(Some("e\u{301}".into()))]),
        ]),
    );
    let rebuilt =
        DurableState::from_snapshot(state.snapshot_state().unwrap(), Limits::default()).unwrap();
    assert_eq!(
        rebuilt
            .database()
            .table_rows(id(1).as_str())
            .unwrap()
            .values()
            .cloned()
            .collect::<Vec<_>>(),
        vec![
            vec![Value::Text(Some("e\u{301}".into()))],
            vec![Value::Text(Some("é".into()))]
        ]
    );
}
