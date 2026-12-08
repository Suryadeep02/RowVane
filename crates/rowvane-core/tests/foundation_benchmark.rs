#[cfg(unix)]
mod crash_support;
mod database_support;
#[cfg(unix)]
mod foundation_benchmark_durable;
mod foundation_benchmark_model;
mod oracle_support;

use database_support::*;
use foundation_benchmark_model::*;
use rowvane_core::{
    Row, Value,
    database::{Batch, Database, Mutation},
    limits::Limits,
};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    hint::black_box,
    time::{Duration, Instant},
};

const WARMUP: usize = 3;
const TRIALS: usize = 21;

#[test]
fn independent_rollup_preserves_typed_nulls_counts_and_inner_join() {
    let profile = Profile {
        name: "focused",
        facts: 4,
        customers: 2,
        groups: 2,
        hot_percent: 0,
        null_percent: 0,
        action: Action::Update(1),
    };
    let mut model = Model::new(profile);
    model.apply(&batch(vec![
        upsert(ORDERS, order(1, 1, None)),
        upsert(ORDERS, order(2, 1, None)),
        upsert(ORDERS, order(3, 2, Some(-7))),
        upsert(ORDERS, order(4, 999, Some(100))),
    ]));
    let bag = model.recompute();
    assert_eq!(bag.len(), 2);
    let rows: Vec<_> = bag.into_keys().collect();
    assert_eq!(
        rows[0],
        vec![t("group-1"), Value::Int128(None), wide(2), wide(0)]
    );
    assert_eq!(rows[1], vec![t("group-2"), wide(-7), wide(1), wide(1)]);
}

#[test]
fn each_workload_schedule_matches_the_incremental_bag_after_every_change() {
    for profile in PROFILES {
        let profile = Profile {
            facts: 120,
            customers: profile.customers.min(20),
            ..profile
        };
        let (mut db, mut model) = initialized(profile, Limits::default()).unwrap();
        for index in 0..6 {
            let change = model.change(profile, index);
            assert!(!change.operations.is_empty(), "{}", profile.name);
            let receipt = db.apply_batch(&change).unwrap();
            assert!(
                receipt.changed_key_count > 0,
                "{} step {index}",
                profile.name
            );
            model.apply(&change);
            assert_eq!(
                db.snapshot_ref(VIEW).unwrap().result.rows(),
                &model.recompute(),
                "{} step {index}",
                profile.name
            );
        }
    }
}

fn ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().try_into().unwrap()
}

fn verify_oracle(db: &Database, model: &Model, oracle: &mut oracle_support::OracleClient) -> u64 {
    let mut inputs: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for mutation in model.input_rows() {
        let Mutation::Insert { table_id, row } = mutation else {
            unreachable!("synthetic base rows are insertions");
        };
        inputs.entry(table_id).or_default().push(row);
    }
    let base = db.base_snapshot().unwrap();
    assert_eq!(base.len(), 2);
    for table in &base {
        assert_eq!(inputs.remove(&table.id).unwrap_or_default(), table.rows);
    }
    assert!(inputs.is_empty());
    let request = json!({
        "tables": base,
        "queries": [{ "id": VIEW, "sql": REVENUE, "types": ["text", "int128", "int128", "int128"] }],
    });
    let started = Instant::now();
    let reply = oracle.exchange(&request).unwrap();
    let check_ns = ns(started);
    assert_eq!(reply["outcome"], "ok", "{reply}");
    assert_eq!(reply["version"], "2.0.0");
    let actual: BTreeMap<Row, i128> = reply["results"][0]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                serde_json::from_value(entry["values"].clone()).unwrap(),
                entry["multiplicity"].as_str().unwrap().parse().unwrap(),
            )
        })
        .collect();
    assert_eq!(actual, model.recompute());
    check_ns
}

fn observe_preparation(db: &Database, change: &Batch, step: usize) -> Json {
    let prepare = || {
        let started = Instant::now();
        let candidate = db.prepare(change).unwrap();
        let elapsed = ns(started);
        (elapsed, *black_box(candidate).receipt())
    };
    let recorded = || {
        let started = Instant::now();
        let (candidate, trace) = db.prepare_recorded(change).unwrap();
        let elapsed = ns(started);
        (elapsed, *black_box(candidate).receipt(), black_box(trace))
    };
    let ((plain_ns, plain), (recorded_ns, observed, trace)) = if step.is_multiple_of(2) {
        (prepare(), recorded())
    } else {
        let detailed = recorded();
        (prepare(), detailed)
    };
    assert_eq!(plain, observed);
    json!({
        "plain_prepare_ns": plain_ns,
        "recorded_prepare_ns": recorded_ns,
        "record_count": trace.records.len(),
        "omitted_records": trace.omitted_records.get(),
    })
}

fn run_profile(profile: Profile, oracle: &mut oracle_support::OracleClient) -> Json {
    let (mut db, mut model) = initialized(profile, Limits::default())
        .unwrap_or_else(|error| panic!("{} setup failed: {error}", profile.name));
    let oracle_enabled = profile.facts <= 10_000;
    let (initial_hot_rows, initial_null_amounts) = model.distribution();
    let mut oracle_cut_ns = Vec::new();
    if oracle_enabled {
        oracle_cut_ns.push(verify_oracle(&db, &model, oracle));
    }
    let mut samples = Vec::with_capacity(TRIALS);
    for step in 0..(WARMUP + TRIALS) {
        let change = model.change(profile, step);
        let started = Instant::now();
        let candidate = db.prepare(&change).unwrap();
        let prepare_ns = ns(started);
        let started = Instant::now();
        let receipt = db.publish(candidate).unwrap();
        let publish_ns = ns(started);

        let started = Instant::now();
        model.apply(&change);
        let reference_apply_ns = ns(started);
        let started = Instant::now();
        let expected = black_box(model.recompute());
        let reference_recompute_ns = ns(started);
        let observed = db.snapshot_ref(VIEW).unwrap();
        assert_eq!(
            observed.result.rows(),
            &expected,
            "{} step {step}",
            profile.name
        );
        if step >= WARMUP {
            samples.push(json!({
                "step": step,
                "prepare_ns": prepare_ns,
                "publish_ns": publish_ns,
                "reference_apply_ns": reference_apply_ns,
                "reference_recompute_ns": reference_recompute_ns,
                "operations": receipt.operation_count,
                "changed_keys": receipt.changed_key_count,
                "work_units": receipt.work_units,
                "staged_bytes_estimate": receipt.staged_bytes_estimate,
                "staged_base_rows_copied": receipt.staged_base_rows_copied,
                "staged_result_rows_copied": receipt.staged_result_rows_copied,
                "result_groups": observed.result.rows().len(),
            }));
        }
    }
    if oracle_enabled {
        oracle_cut_ns.push(verify_oracle(&db, &model, oracle));
    }
    let detail_samples = if matches!(profile.name, "selective_10000" | "dimension_fan_out") {
        // Repeat the same nonempty correction against the unchanged cut in both paths.
        let change = model.change(profile, 0);
        (0..(WARMUP + TRIALS))
            .map(|step| observe_preparation(&db, &change, step))
            .skip(WARMUP)
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    json!({
        "status": "measured",
        "profile": profile,
        "initial_rows_for_customer_1": initial_hot_rows,
        "initial_null_amounts": initial_null_amounts,
        "full_oracle_check_ns": oracle_cut_ns,
        "samples": samples,
        "recorded_trace_samples": detail_samples,
    })
}

fn run_bucket_refusal() -> Json {
    let profile = Profile {
        name: "join_bucket_limit",
        facts: 26_000,
        hot_percent: 100,
        action: Action::MoveDimension,
        ..PROFILES[1]
    };
    let limits = Limits::default();
    let max_join_bucket = limits.max_join_bucket;
    let error = match initialized(profile, limits) {
        Err(error) => error,
        Ok(_) => panic!("expected the default join bucket to refuse the workload"),
    };
    assert_eq!(error.code, "JOIN_BUCKET_LIMIT");
    json!({
        "status": "refused",
        "profile": profile,
        "phase": "seed",
        "code": error.code,
        "max_join_bucket": max_join_bucket,
    })
}

#[test]
#[ignore = "manual release-mode measurement"]
fn measure_foundation_release() {
    if cfg!(debug_assertions) {
        panic!("build and run this measurement with cargo test --release");
    }
    let selection = std::env::var("ROWVANE_BENCH_PROFILE").ok();
    let digest = Sha256::digest(fs::read(std::env::current_exe().unwrap()).unwrap());
    let mut oracle = oracle_support::OracleClient::new().unwrap();
    oracle.set_timeout(Duration::from_secs(45));
    let mut profiles = Vec::new();
    for profile in PROFILES {
        if selection.as_deref().is_none_or(|name| name == profile.name) {
            profiles.push(run_profile(profile, &mut oracle));
        }
    }
    if selection
        .as_deref()
        .is_none_or(|name| name == "join_bucket_limit")
    {
        profiles.push(run_bucket_refusal());
    }
    assert!(!profiles.is_empty(), "unknown synthetic benchmark profile");
    println!(
        "ROWVANE_BENCH {}",
        json!({
            "schema": 1,
            "release_executable_sha256": format!("{digest:x}"),
            "seed": SEED.to_string(),
            "warmup": WARMUP,
            "trials_per_profile": TRIALS,
            "profiles": profiles,
        })
    );
}
