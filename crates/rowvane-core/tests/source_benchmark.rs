#![cfg(unix)]

mod crash_support;
#[allow(dead_code)]
mod oracle_support;

use crash_support::{INSTANCE, TABLE, Temp, VIEW, definition, id, row, success};
use rowvane_core::{
    Identifier, Value,
    durable::{
        DecimalU64, DurableReceipt, Id, SourceBatch, SourceChange, SourceDefinition, SourceEvent,
        SourceMode, SourceOutcome,
    },
    storage::{EngineStore, StoreOptions},
};
use serde::Serialize;
use serde_json::json;
use std::{collections::BTreeMap, time::Instant};

const SOURCE: &str = "58000000-0000-4000-8000-000000000004";
const TRIALS: usize = 21;
const WARMUP: usize = 3;

#[derive(Serialize)]
struct Sample {
    submit_ns: u64,
    work_units: u64,
    staged_bytes_estimate: u64,
}

#[test]
fn source_correction_profiles_check_result_and_commit_metrics() {
    for tombstones in [0, 18] {
        let samples = measure_case(20, tombstones, 1, 2);
        assert_eq!(samples.len(), 2);
        assert!(samples.iter().all(|sample| {
            sample.submit_ns > 0 && sample.work_units > 0 && sample.staged_bytes_estimate > 0
        }));
    }
}

#[test]
#[ignore = "manual release-mode measurement"]
fn measure_source_correction_release() {
    if cfg!(debug_assertions) {
        panic!("build and run this measurement with cargo test --release");
    }
    for revisions in [1_000, 10_000, 99_000] {
        for tombstones in [0, revisions * 9 / 10] {
            let samples = measure_case(revisions, tombstones, WARMUP, TRIALS);
            println!(
                "{}",
                json!({
                    "retained_revisions": revisions,
                    "tombstones": tombstones,
                    "live_rows": revisions - tombstones,
                    "warmup": WARMUP,
                    "samples": samples,
                })
            );
        }
    }
}

fn measure_case(revisions: usize, tombstones: usize, warmup: usize, trials: usize) -> Vec<Sample> {
    let temp = Temp::new();
    let options = StoreOptions {
        checkpoint_commits: 0,
        checkpoint_wal_bytes: 0,
        ..StoreOptions::default()
    };
    let seed_batch_size = options.limits.max_batch_ops;
    let mut store =
        EngineStore::initialize(temp.0.join("source-cost"), id(INSTANCE), options).unwrap();
    success(store.create_table(id(TABLE), definition()));
    success(store.register_view(
        id(VIEW),
        Identifier::new("totals", false).unwrap(),
        "SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts".into(),
    ));
    let source = id(SOURCE);
    success(store.register_source(
        source.clone(),
        SourceDefinition {
            table_id: id(TABLE),
            partitions: 1,
            mode: SourceMode::Versioned,
            retention: Default::default(),
        },
    ));

    let live_rows = (revisions - tombstones) as i64;
    let mut offset = 0;
    let initial_rows = (0..revisions as i64).map(|key| SourceChange::Upsert {
        row: row(key, Some(10)),
    });
    let deletions = (live_rows..revisions as i64).map(|key| SourceChange::Delete {
        key: Value::Int64(Some(key)),
    });
    for (revision, changes) in [
        (1, initial_rows.collect::<Vec<_>>()),
        (2, deletions.collect()),
    ] {
        let mut changes = changes.into_iter().peekable();
        while changes.peek().is_some() {
            offset += 1;
            let batch = request(
                &source,
                offset,
                revision,
                changes.by_ref().take(seed_batch_size),
            );
            let event_count = batch.events.len();
            let DurableReceipt::Source(receipt) = success(store.submit_source(batch)) else {
                panic!("expected a source receipt");
            };
            assert_eq!(receipt.changed_key_count.get() as usize, event_count);
        }
    }
    {
        let snapshot = store.pin_read_state().snapshot_state().unwrap();
        assert_eq!(snapshot.sources[0].revisions.len(), revisions);
        assert_eq!(snapshot.tables[0].rows.len(), live_rows as usize);
    }
    assert_totals(&store, live_rows, 10);

    store.set_commit_summaries(true);
    let mut samples = Vec::with_capacity(trials);
    for trial in 0..(warmup + trials) {
        offset += 1;
        let amount = 11 + (trial % 2) as i64;
        let batch = request(
            &source,
            offset,
            3 + trial as u64,
            [SourceChange::Upsert {
                row: row(0, Some(amount)),
            }],
        );
        let start = Instant::now();
        let outcome = store.submit_source(batch);
        let submit_ns = start.elapsed().as_nanos().try_into().unwrap();
        let DurableReceipt::Source(receipt) = success(outcome) else {
            panic!("expected a source receipt");
        };
        let summary = store.take_commit_summary().unwrap();
        assert_eq!(receipt.commit.get(), store.published_commit());
        assert_eq!(receipt.commit.get(), summary.commit);
        assert_eq!(receipt.offset.get(), offset);
        assert_eq!(receipt.changed_key_count.get(), 1);
        assert_eq!(receipt.outcomes, [SourceOutcome::Applied]);
        assert_totals(&store, live_rows, amount);
        if trial >= warmup {
            samples.push(Sample {
                submit_ns,
                work_units: summary.work_units,
                staged_bytes_estimate: summary.staged_bytes_estimate,
            });
        }
    }
    samples
}

fn request(
    source_id: &Id,
    offset: u64,
    revision: u64,
    changes: impl IntoIterator<Item = SourceChange>,
) -> SourceBatch {
    SourceBatch {
        source_id: source_id.clone(),
        partition: 0,
        epoch: DecimalU64::new(1),
        offset: DecimalU64::new(offset),
        schema_version: None,
        events: changes
            .into_iter()
            .map(|change| SourceEvent {
                revision: Some(DecimalU64::new(revision)),
                change,
            })
            .collect(),
    }
}

fn assert_totals(store: &EngineStore, live_rows: i64, corrected_amount: i64) {
    let expected = BTreeMap::from([(
        vec![
            Value::Int128(Some(i128::from(live_rows))),
            Value::Int128(Some(i128::from((live_rows - 1) * 10 + corrected_amount))),
        ],
        1,
    )]);
    assert_eq!(
        store.database().snapshot_ref(VIEW).unwrap().result.rows(),
        &expected
    );
}
