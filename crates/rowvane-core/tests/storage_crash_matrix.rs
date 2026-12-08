mod crash_support;
#[allow(dead_code)] // This profile uses exchange, not the timeout protocol tests.
mod oracle_support;
mod storage_support;
use crash_support::*;
use rowvane_core::{journal::JournalIo, storage::*};
use std::{
    io::{Seek, SeekFrom, Write},
    panic::{AssertUnwindSafe, catch_unwind},
};
use storage_support::ModelFs;
fn ready(disk: &ModelFs) -> EngineStore<ModelFs> {
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    populate(&mut store);
    store
}
const WAL: &str = "wal/wal-00000000000000000001.log";

fn catalog_step(store: &mut EngineStore<ModelFs>, step: u64) -> CommitOutcome {
    use rowvane_core::{Identifier, durable::RegistrationDefinition};
    match step {
        1 => store.create_table(id(TABLE), definition()),
        2 => store.register_view(
            id(VIEW),
            Identifier::new("totals", false).unwrap(),
            "SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts".into(),
        ),
        3 => store.register_producer(
            id(PRODUCER),
            RegistrationDefinition {
                label: "crash-writer".into(),
            },
        ),
        _ => unreachable!(),
    }
}
fn catalog_prefix(disk: &ModelFs, end: u64) -> EngineStore<ModelFs> {
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    for step in 1..=end {
        assert_eq!(success(catalog_step(&mut store, step)).commit(), step);
    }
    store
}

#[test]
fn view_lifecycle_io_failures_recover_a_whole_generation_and_the_exact_receipt() {
    let mut boundaries = 0;
    for (generation, request) in [(1, lifecycle_build()), (2, lifecycle_replace())] {
        let reference = ModelFs::new();
        let mut baseline = ready(&reference);
        if generation == 2 {
            success(baseline.apply_view_lifecycle(lifecycle_build()));
        }
        let base = baseline.base_snapshot().unwrap();
        let cut = baseline.published_commit();
        reference.short_writes(31);
        let start = reference.trace().len();
        let receipt = success(baseline.apply_view_lifecycle(request.clone()));
        assert_lifecycle(&baseline, generation);
        let phases = reference.trace()[start..].to_vec();
        drop(baseline);
        for (offset, boundary) in phases.iter().enumerate() {
            let disk = ModelFs::new();
            let mut store = ready(&disk);
            if generation == 2 {
                success(store.apply_view_lifecycle(lifecycle_build()));
            }
            disk.short_writes(31);
            disk.fail_at(disk.trace().len() + offset);
            let outcome = store.apply_view_lifecycle(request.clone());
            let ack = matches!(outcome, CommitOutcome::Committed(_));
            assert_eq!(store.published_commit(), cut + u64::from(ack));
            assert_lifecycle(&store, generation - u64::from(!ack));
            drop(store);
            disk.crash();
            let mut recovered = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
            let recovered_cut = recovered.published_commit();
            assert!(
                [cut, cut + 1].contains(&recovered_cut),
                "{generation}/{boundary}"
            );
            if ack {
                assert_eq!(recovered_cut, cut + 1);
            } else if matches!(outcome, CommitOutcome::Rejected(_)) {
                assert_eq!(recovered_cut, cut);
            }
            assert_lifecycle(&recovered, generation - u64::from(recovered_cut == cut));
            assert_eq!(recovered.base_snapshot().unwrap(), base);
            assert_eq!(
                success(recovered.apply_view_lifecycle(request.clone())),
                receipt
            );
            assert_eq!(
                success(recovered.apply_view_lifecycle(request.clone())),
                receipt
            );
            assert_eq!(recovered.published_commit(), cut + 1);
            assert_lifecycle(&recovered, generation);
            boundaries += 1;
        }
    }
    assert!(boundaries > 0);
    eprintln!("view lifecycle modeled I/O boundaries: {boundaries}");
}

#[test]
fn catalog_and_registration_io_failures_replay_whole_metadata_and_original_receipts() {
    let mut count = 0;
    let mut client = oracle_support::OracleClient::new().unwrap();
    for step in 1..=3 {
        let reference = ModelFs::new();
        let mut baseline = catalog_prefix(&reference, step - 1);
        let start = reference.trace().len();
        let receipt = success(catalog_step(&mut baseline, step));
        let phases = reference.trace()[start..].to_vec();
        drop(baseline);
        for (offset, point) in phases.iter().enumerate() {
            let disk = ModelFs::new();
            let mut store = catalog_prefix(&disk, step - 1);
            disk.fail_at(disk.trace().len() + offset);
            let outcome = catalog_step(&mut store, step);
            let acknowledged = matches!(outcome, CommitOutcome::Committed(_));
            let rejected = matches!(outcome, CommitOutcome::Rejected(_));
            drop(store);
            disk.crash();
            let mut recovered = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
            let cut = recovered.published_commit();
            assert!([step - 1, step].contains(&cut), "step{step}/{point}");
            if acknowledged {
                assert_eq!(cut, step);
            }
            if rejected {
                assert_eq!(cut, step - 1);
            }
            let base = recovered.base_snapshot().unwrap();
            assert_eq!(base.len(), usize::from(cut >= 1));
            assert!(base.iter().all(|table| table.rows.is_empty()));
            let queries = if cut >= 2 {
                serde_json::json!([{"id":VIEW,"sql":"SELECT COUNT(*) AS n, SUM(amount) AS total FROM facts","types":["int128","int128"]}])
            } else {
                serde_json::json!([])
            };
            let checked = client
                .exchange(&serde_json::json!({"tables":base,"queries":queries}))
                .unwrap();
            assert_eq!(checked["outcome"], "ok");
            assert_eq!(checked["version"], "2.0.0");
            if cut >= 2 {
                let expected = vec![
                    rowvane_core::Value::Int128(Some(0)),
                    rowvane_core::Value::Int128(None),
                ];
                assert_eq!(
                    checked["results"][0]["rows"],
                    serde_json::json!([{"values":expected,"multiplicity":"1"}])
                );
                assert_eq!(
                    recovered.snapshot(VIEW).unwrap().result.rows(),
                    &std::collections::BTreeMap::from([(expected, 1)])
                );
            }
            assert_eq!(success(catalog_step(&mut recovered, step)), receipt);
            assert_eq!(recovered.published_commit(), step);
            assert_eq!(recovered.base_snapshot().unwrap().len(), 1);
            if step >= 2 {
                assert_eq!(recovered.snapshot(VIEW).unwrap().commit, step);
            }
            if step == 3 {
                assert_eq!(
                    recovered
                        .producer_status(&id(PRODUCER))
                        .unwrap()
                        .high_water_sequence,
                    0
                );
            }
            assert_eq!(success(catalog_step(&mut recovered, step)), receipt);
            count += 1;
        }
    }
    eprintln!("catalog/producer I/O crash boundaries: {count}");
}

#[test]
fn each_request_io_boundary_recovers_an_atomic_prefix_and_resolves_the_same_identity() {
    let reference = ModelFs::new();
    let mut baseline = ready(&reference);
    reference.short_writes(31);
    let start = reference.trace().len();
    let original = success(baseline.submit(&id(PRODUCER), 2, request()));
    let phases = reference.trace()[start..].to_vec();
    drop(baseline);
    let mut client = oracle_support::OracleClient::new().unwrap();
    for (offset, phase) in phases.iter().enumerate() {
        let disk = ModelFs::new();
        let mut store = ready(&disk);
        disk.short_writes(31);
        disk.fail_at(disk.trace().len() + offset);
        // The caller tracks this issued request and its response independently.
        let outcome = store.submit(&id(PRODUCER), 2, request());
        let published = store.published_commit();
        let acknowledged = matches!(outcome, CommitOutcome::Committed(_));
        let rejected = matches!(outcome, CommitOutcome::Rejected(_));
        if acknowledged {
            assert_eq!(published, NEW_COMMIT);
        } else {
            assert_eq!(published, OLD_COMMIT);
        }
        if matches!(outcome, CommitOutcome::Unknown(_)) {
            assert_eq!(store.lifecycle(), StoreLifecycle::Faulted);
            assert!(
                matches!(store.submit(&id(PRODUCER),2,request()),CommitOutcome::Rejected(e) if e.code=="WRITER_FAULTED")
            );
        }
        drop(store);
        disk.crash();
        let mut recovered =
            EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
        let cut = recovered.published_commit();
        assert!([OLD_COMMIT, NEW_COMMIT].contains(&cut), "{offset}:{phase}");
        if acknowledged {
            assert_eq!(cut, NEW_COMMIT);
        }
        if rejected {
            assert_eq!(cut, OLD_COMMIT);
        }
        assert_oracle(&recovered, &mut client);
        assert_eq!(
            success(recovered.submit(&id(PRODUCER), 2, request())),
            original
        );
        assert_eq!(recovered.published_commit(), NEW_COMMIT);
        assert_cut(&recovered);
        drop(recovered);
        disk.crash();
        assert_oracle(
            &EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap(),
            &mut client,
        );
    }
    eprintln!(
        "request I/O crash boundaries: {} (31-byte short writes)",
        phases.len()
    );
}

#[test]
fn each_publication_and_response_loss_boundary_preserves_acknowledged_prefixes() {
    let mut client = oracle_support::OracleClient::new().unwrap();
    for point in [
        CommitPoint::Prepared,
        CommitPoint::BeforeAppend,
        CommitPoint::Written,
        CommitPoint::Synchronized,
        CommitPoint::Published,
    ] {
        let disk = ModelFs::new();
        let mut store = ready(&disk);
        store.set_observer(move |current, _| {
            if current == point {
                panic!("owned crash at {point:?}");
            }
        });
        assert!(
            catch_unwind(AssertUnwindSafe(|| store.submit(
                &id(PRODUCER),
                2,
                request()
            )))
            .is_err()
        );
        drop(store);
        disk.crash();
        let mut recovered =
            EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
        assert_eq!(
            recovered.published_commit(),
            if matches!(point, CommitPoint::Synchronized | CommitPoint::Published) {
                NEW_COMMIT
            } else {
                OLD_COMMIT
            }
        );
        assert_oracle(&recovered, &mut client);
        assert_eq!(
            success(recovered.submit(&id(PRODUCER), 2, request())).commit(),
            NEW_COMMIT
        );
    }
    let disk = ModelFs::new();
    let mut store = ready(&disk);
    let acknowledged = success(store.submit(&id(PRODUCER), 2, request()));
    drop(store);
    disk.crash();
    let mut recovered = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_eq!(recovered.published_commit(), NEW_COMMIT);
    assert_oracle(&recovered, &mut client);
    assert_eq!(
        success(recovered.submit(&id(PRODUCER), 2, request())),
        acknowledged
    );
}

fn tail_fixture() -> (Vec<u8>, Vec<u8>) {
    let disk = ModelFs::new();
    let mut store = ready(&disk);
    let before = disk.files()[WAL].clone();
    success(store.submit(&id(PRODUCER), 2, request()));
    let after = disk.files()[WAL].clone();
    assert!(after.starts_with(&before));
    (before.clone(), after[before.len()..].to_vec())
}
fn inject_tail(disk: &ModelFs, tail: &[u8]) {
    let mut file = disk.clone().open_file(StorageFile::Wal(1)).unwrap();
    file.seek(SeekFrom::End(0)).unwrap();
    file.write_all(tail).unwrap();
    file.sync_all().unwrap();
}

#[test]
fn persisted_torn_append_cuts_repair_only_incomplete_eof_and_keep_exact_evidence() {
    let (before, frame) = tail_fixture();
    let mut client = oracle_support::OracleClient::new().unwrap();
    let mut cuts = vec![
        0,
        1,
        7,
        8,
        16,
        24,
        39,
        40,
        63,
        64,
        67,
        68,
        71,
        72,
        73,
        frame.len() / 2,
        frame.len() - 25,
        frame.len() - 24,
        frame.len() - 1,
        frame.len(),
    ];
    cuts.sort();
    cuts.dedup();
    for cut in &cuts {
        let disk = ModelFs::new();
        drop(ready(&disk));
        inject_tail(&disk, &frame[..*cut]);
        disk.crash();
        let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default()).unwrap();
        assert_eq!(
            store.published_commit(),
            if *cut == frame.len() {
                NEW_COMMIT
            } else {
                OLD_COMMIT
            }
        );
        assert_oracle(&store, &mut client);
        if *cut > 0 && *cut < frame.len() {
            assert_eq!(disk.files()[WAL], before);
            let path = store.recovery_report().quarantine_file.unwrap();
            assert_eq!(disk.files()[&path.relative()], frame[..*cut]);
            assert_eq!(store.recovery_report().repaired_tail_bytes, *cut as u64);
        }
        assert_eq!(
            success(store.submit(&id(PRODUCER), 2, request())).commit(),
            NEW_COMMIT
        );
        assert_cut(&store);
    }
    eprintln!("persisted torn append structural cuts: {}", cuts.len());
}

#[test]
fn each_tail_repair_io_failure_preserves_committed_prefix_and_recovers_after_faults_stop() {
    let mut client = oracle_support::OracleClient::new().unwrap();
    let (before, frame) = tail_fixture();
    let tail = &frame[..frame.len() - 1];
    let reference = ModelFs::new();
    drop(ready(&reference));
    inject_tail(&reference, tail);
    reference.crash();
    let start = reference.trace().len();
    drop(EngineStore::open_with_fs(reference.clone(), StoreOptions::default()).unwrap());
    let phases = reference.trace()[start..].to_vec();
    for (cut, point) in phases.iter().enumerate() {
        let disk = ModelFs::new();
        drop(ready(&disk));
        inject_tail(&disk, tail);
        disk.crash();
        disk.fail_at(cut);
        let result = EngineStore::open_with_fs(disk.clone(), StoreOptions::default());
        drop(result);
        disk.crash();
        let mut store = EngineStore::open_with_fs(disk.clone(), StoreOptions::default())
            .unwrap_or_else(|e| panic!("repair liveness {cut}:{point}: {e}"));
        assert_eq!(store.published_commit(), OLD_COMMIT);
        assert_oracle(&store, &mut client);
        assert_eq!(disk.files()[WAL], before);
        assert!(
            disk.files()
                .iter()
                .any(|(path, data)| path.starts_with("diagnostics/") && data == tail),
            "durable quarantine lost at {cut}:{point}"
        );
        assert_eq!(
            success(store.submit(&id(PRODUCER), 2, request())).commit(),
            NEW_COMMIT
        );
        assert_cut(&store);
    }
    eprintln!("tail recovery fault boundaries: {}", phases.len());
}

#[test]
fn pinned_read_state_and_pre_append_cancellation_keep_the_exact_published_generation() {
    use rowvane_core::Error;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    let disk = ModelFs::new();
    let mut store = ready(&disk);
    success(store.apply_view_lifecycle(lifecycle_build()));
    let pin = store.pin_read_state();
    let old = pin.database().snapshot(LIFECYCLE_VIEW).unwrap();
    let image = disk.files();
    let rejected = store.apply_view_lifecycle_controlled(lifecycle_replace(), |point| {
        if point == LifecycleCheck::BeforeAppend {
            return Err(Error::new(
                "VIEW_BUILD_CANCELLED",
                "owned test cancellation",
            ));
        }
        Ok(())
    });
    assert!(
        matches!(rejected, CommitOutcome::Rejected(error) if error.code == "VIEW_BUILD_CANCELLED")
    );
    assert_eq!(disk.files(), image);
    assert_eq!(store.snapshot(LIFECYCLE_VIEW).unwrap(), old);
    assert!(Arc::ptr_eq(&pin, &store.pin_read_state()));

    let cancelled = Arc::new(AtomicBool::new(false));
    let during_append = cancelled.clone();
    store.set_observer(move |point, _| {
        if point == CommitPoint::Written {
            during_append.store(true, Ordering::Release);
        }
    });
    let receipt = success(
        store.apply_view_lifecycle_controlled(lifecycle_replace(), |_| {
            if cancelled.load(Ordering::Acquire) {
                return Err(Error::new(
                    "VIEW_BUILD_CANCELLED",
                    "owned test cancellation",
                ));
            }
            Ok(())
        }),
    );
    assert!(cancelled.load(Ordering::Acquire));
    assert_eq!(receipt.commit(), LIFECYCLE_REPLACE_CUT);
    assert_lifecycle(&store, 2);
    assert_eq!(pin.database().snapshot(LIFECYCLE_VIEW).unwrap(), old);
    assert_eq!(pin.commit(), LIFECYCLE_BUILD_CUT);
    assert!(!Arc::ptr_eq(&pin, &store.pin_read_state()));
    assert_eq!(
        success(
            store.apply_view_lifecycle_controlled(lifecycle_replace(), |_| {
                panic!("retained exact retry checked current admission")
            })
        ),
        receipt
    );
    drop(store);
    let reopened = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_lifecycle(&reopened, 2);
}
