use crate::{
    TRIALS, WARMUP,
    crash_support::{Temp, success},
    database_support::{CUSTOMERS, ORDERS, REVENUE, VIEW, id},
    foundation_benchmark_model::{Model, PROFILES, Profile},
    ns, verify_oracle,
};
use rowvane_core::{
    database::Batch,
    durable::{DecimalU64, Id, RegistrationDefinition, Request},
    storage::{CheckpointOutcome, EngineStore, StorageFile, StoreOptions},
};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::Path,
    time::{Duration, Instant},
};

const INSTANCE: &str = "58000000-0000-4000-8000-000000000001";
const SUMMARY_INSTANCE: &str = "58000000-0000-4000-8000-000000000002";
const PRODUCER: &str = "58000000-0000-4000-8000-000000000003";
const REPETITIONS: usize = 3;
const TRAILING_COMMITS: usize = 8;

fn durable_id(value: &str) -> Id {
    Id::new(value).unwrap()
}

fn setup(root: &Path, instance: &str, model: &Model, options: &StoreOptions) -> (EngineStore, u64) {
    let mut store = EngineStore::initialize(root, durable_id(instance), options.clone()).unwrap();
    let fixture: Json = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/revenue.json"
    )))
    .unwrap();
    for table in fixture["tables"].as_array().unwrap() {
        let table_id = table["table_id"].as_str().unwrap();
        assert!(matches!(table_id, ORDERS | CUSTOMERS));
        success(store.create_table(
            durable_id(table_id),
            serde_json::from_value(table["definition"].clone()).unwrap(),
        ));
    }
    success(store.register_view(durable_id(VIEW), id("revenue"), REVENUE.into()));
    success(store.register_producer(
        durable_id(PRODUCER),
        RegistrationDefinition {
            label: "Synthetic release measurement".into(),
        },
    ));
    let operations: Vec<_> = model.input_rows().collect();
    let mut sequence = 0;
    for chunk in operations.chunks(options.limits.max_batch_ops) {
        sequence += 1;
        let request = Request {
            schema_versions: Default::default(),
            expected_commit: Some(DecimalU64::new(store.published_commit())),
            operations: chunk.to_vec(),
        };
        success(store.submit(&durable_id(PRODUCER), sequence, request));
    }
    (store, sequence)
}

fn submit(store: &mut EngineStore, producer: &Id, sequence: u64, change: &Batch) -> u64 {
    let request = Request {
        schema_versions: Default::default(),
        expected_commit: Some(DecimalU64::new(store.published_commit())),
        operations: change.operations.clone(),
    };
    let start = Instant::now();
    let receipt = success(store.submit(producer, sequence, request));
    let elapsed = ns(start);
    assert_eq!(receipt.commit(), store.published_commit());
    elapsed
}

fn assert_model(store: &EngineStore, model: &Model) {
    assert_eq!(
        store.database().snapshot_ref(VIEW).unwrap().result.rows(),
        &model.recompute()
    );
}

fn wal_size(root: &Path, store: &EngineStore) -> u64 {
    let generation = store.checkpoint_generation().wal.generation.get();
    fs::metadata(root.join(StorageFile::Wal(generation).relative()))
        .unwrap()
        .len()
}

fn run_case(profile: Profile, oracle: &mut crate::oracle_support::OracleClient) -> Json {
    let temp = Temp::new();
    let root = temp.0.join("plain");
    let summarized_root = temp.0.join("summarized");
    let options = StoreOptions {
        checkpoint_commits: 0,
        checkpoint_wal_bytes: 0,
        ..StoreOptions::default()
    };
    let producer = durable_id(PRODUCER);
    let mut model = Model::new(profile);
    let (mut plain, mut sequence) = setup(&root, INSTANCE, &model, &options);
    let (mut summarized, summarized_sequence) =
        setup(&summarized_root, SUMMARY_INSTANCE, &model, &options);
    assert_eq!(sequence, summarized_sequence);
    summarized.set_commit_summaries(true);
    let start_wal = wal_size(&root, &plain);
    let mut samples = Vec::with_capacity(TRIALS);
    for step in 0..(WARMUP + TRIALS) {
        sequence += 1;
        let change = model.change(profile, step);
        let (plain_ns, summary_ns) = if step.is_multiple_of(2) {
            (
                submit(&mut plain, &producer, sequence, &change),
                submit(&mut summarized, &producer, sequence, &change),
            )
        } else {
            let summary_ns = submit(&mut summarized, &producer, sequence, &change);
            (submit(&mut plain, &producer, sequence, &change), summary_ns)
        };
        assert!(plain.take_commit_summary().is_none());
        let summary = summarized.take_commit_summary().unwrap();
        assert_eq!(summary.commit, plain.published_commit());
        assert_eq!(summary.operation_count, Some(1));
        assert_eq!(summary.changed_key_count, Some(1));
        assert!(summary.published_elapsed_us >= summary.synchronized_elapsed_us);
        model.apply(&change);
        assert_model(&plain, &model);
        assert_model(&summarized, &model);
        if step >= WARMUP {
            samples.push(json!({
                "step": step,
                "durable_submit_ns": plain_ns,
                "durable_submit_with_summary_ns": summary_ns,
                "summary_to_synchronized_us": summary.synchronized_elapsed_us,
                "summary_to_published_us": summary.published_elapsed_us,
                "charged_state_bytes_estimate": plain.published_state_bytes_estimate(),
                "staged_bytes_estimate": summary.staged_bytes_estimate,
                "work_units": summary.work_units,
            }));
        }
    }
    drop(summarized);
    let cutoff = plain.published_commit();
    let full_wal = wal_size(&root, &plain);
    assert!(full_wal > start_wal);
    drop(plain);

    let started = Instant::now();
    let mut recovered = EngineStore::open(&root, options.clone()).unwrap();
    let replay_without_checkpoint_ns = ns(started);
    let replay_without_checkpoint_frames = recovered.recovery_report().replayed_frames;
    assert_eq!(replay_without_checkpoint_frames, cutoff);
    assert_model(&recovered, &model);

    let started = Instant::now();
    let checkpoint = match recovered.checkpoint() {
        CheckpointOutcome::Completed(report) => report,
        other => panic!("checkpoint did not complete: {other:?}"),
    };
    let checkpoint_wall_ns = ns(started);
    assert_eq!(checkpoint.cut, cutoff);
    assert!(!checkpoint.already_current);
    let checkpoint_pause_ns = u64::try_from(checkpoint.pause_nanos).unwrap();
    assert!(checkpoint_pause_ns <= checkpoint_wall_ns);
    let checkpoint_wal = wal_size(&root, &recovered);
    for step in 0..TRAILING_COMMITS {
        sequence += 1;
        let change = model.change(profile, WARMUP + TRIALS + step);
        submit(&mut recovered, &producer, sequence, &change);
        model.apply(&change);
    }
    let tail_wal = wal_size(&root, &recovered);
    assert!(tail_wal > checkpoint_wal);
    drop(recovered);

    let started = Instant::now();
    let recovered = EngineStore::open(&root, options).unwrap();
    let replay_checkpoint_tail_ns = ns(started);
    let recovery = recovered.recovery_report();
    assert_eq!(recovery.last_commit, cutoff + TRAILING_COMMITS as u64);
    assert_eq!(recovery.replayed_frames, TRAILING_COMMITS as u64);
    assert_eq!(recovery.repaired_tail_bytes, 0);
    assert_eq!(
        recovered
            .producer_status(&producer)
            .unwrap()
            .high_water_sequence,
        sequence
    );
    assert_model(&recovered, &model);
    let recovered_oracle_check_ns = verify_oracle(recovered.database(), &model, oracle);
    json!({
        "samples": samples,
        "after_seed_wal_bytes": start_wal,
        "before_checkpoint_wal_bytes": full_wal,
        "checkpoint_cut": checkpoint.cut,
        "checkpoint_wall_ns": checkpoint_wall_ns,
        "checkpoint_pause_ns": checkpoint_pause_ns,
        "checkpoint_bytes": checkpoint.bytes,
        "rewritten_wal_header_bytes": checkpoint_wal,
        "with_tail_wal_bytes": tail_wal,
        "replay_without_checkpoint_ns": replay_without_checkpoint_ns,
        "replay_without_checkpoint_frames": replay_without_checkpoint_frames,
        "replay_checkpoint_tail_ns": replay_checkpoint_tail_ns,
        "replay_checkpoint_tail_frames": recovery.replayed_frames,
        "recovered_commit": recovery.last_commit,
        "repaired_tail_bytes": recovery.repaired_tail_bytes,
        "recovered_oracle_check_ns": recovered_oracle_check_ns,
    })
}

#[test]
#[ignore = "manual native release-mode measurement"]
fn measure_foundation_durable_release() {
    if cfg!(debug_assertions) {
        panic!("build and run this measurement with cargo test --release");
    }
    let profile = PROFILES[1];
    let mut oracle = crate::oracle_support::OracleClient::new().unwrap();
    oracle.set_timeout(Duration::from_secs(45));
    let digest = Sha256::digest(fs::read(std::env::current_exe().unwrap()).unwrap());
    let repetitions: Vec<_> = (0..REPETITIONS)
        .map(|_| run_case(profile, &mut oracle))
        .collect();
    println!(
        "ROWVANE_BENCH_DURABLE {}",
        json!({
            "schema": 1,
            "release_executable_sha256": format!("{digest:x}"),
            "seed": crate::SEED.to_string(),
            "profile": profile,
            "warmup": WARMUP,
            "trials_per_repetition": TRIALS,
            "manual_checkpoint": true,
            "trailing_commits": TRAILING_COMMITS,
            "repetitions": repetitions,
        })
    );
}
