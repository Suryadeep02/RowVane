mod crash_support;
#[allow(dead_code)]
mod oracle_support;
mod storage_support;
use crash_support::*;
use rowvane_core::{
    Value, checkpoint::*, database::Mutation, durable::*, limits::Limits, storage::*,
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    io::Cursor,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};
use storage_support::ModelFs;
struct Meter;
static ALLOCATED: AtomicU64 = AtomicU64::new(0);
static SERIAL: Mutex<()> = Mutex::new(());
// SAFETY: delegate all pointer/layout ownership to System; counters allocate
// nothing. The guard serializes both tests, including their fixture setup.
unsafe impl GlobalAlloc for Meter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forward the valid caller layout unchanged.
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            ALLOCATED.fetch_add(layout.size() as u64, Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        // SAFETY: return the exact pointer/layout to its owning allocator.
        unsafe { System.dealloc(p, layout) }
    }
}
#[global_allocator]
static HEAP: Meter = Meter;
fn fixture(rows: i64) -> (ModelFs, EngineStore<ModelFs>) {
    let disk = ModelFs::new();
    let mut store = EngineStore::initialize_with_fs(
        disk.clone(),
        id(INSTANCE),
        StoreOptions {
            checkpoint_commits: 0,
            checkpoint_wal_bytes: 0,
            ..StoreOptions::default()
        },
    )
    .unwrap();
    populate(&mut store);
    let mut sequence = 1;
    for start in (1..=rows).step_by(500) {
        let mut operations = Vec::new();
        if start == 1 {
            operations.push(Mutation::Delete {
                table_id: LABELS.into(),
                key: Value::Int64(Some(1)),
            });
        }
        for key in start..(start + 500).min(rows + 1) {
            operations.push(Mutation::Upsert {
                table_id: TABLE.into(),
                row: row(key, Some(key)),
            });
            if key % 2 == 0 {
                operations.push(Mutation::Upsert {
                    table_id: LABELS.into(),
                    row: vec![Value::Int64(Some(key))],
                });
            }
        }
        sequence += 1;
        success(store.submit(
            &id(PRODUCER),
            sequence,
            Request {
                schema_versions: Default::default(),
                expected_commit: None,
                operations,
            },
        ));
    }
    (disk, store)
}
#[test]
fn empty_commit_admission_does_not_allocate_serializations_of_unchanged_complete_state() {
    let _guard = SERIAL.lock().unwrap_or_else(|poison| poison.into_inner());
    let (_disk, mut store) = fixture(10000);
    for _ in 0..3 {
        let sequence = store
            .producer_status(&id(PRODUCER))
            .unwrap()
            .high_water_sequence
            + 1;
        let before = ALLOCATED.load(Relaxed);
        let started = std::time::Instant::now();
        let outcome = store.submit(
            &id(PRODUCER),
            sequence,
            Request {
                schema_versions: Default::default(),
                expected_commit: None,
                operations: vec![],
            },
        );
        let nanos = started.elapsed().as_nanos();
        let bytes = ALLOCATED.load(Relaxed) - before;
        success(outcome);
        eprintln!("10k/5k empty-commit total allocated bytes={bytes} elapsed_ns={nanos}");
        // Allows the current transaction's immutable-root clones. Reencoding
        // every unchanged base/derived row adds tens of MB per empty commit.
        assert!(
            bytes < 24 * 1_048_576,
            "full-state admission serialization allocated {bytes}"
        );
    }
}
#[test]
fn private_rebuild_allocation_volume_is_bounded_and_rebuilt_indexes_retract_exactly() {
    let _guard = SERIAL.lock().unwrap_or_else(|poison| poison.into_inner());
    let (disk, mut store) = fixture(1000);
    let CheckpointOutcome::Completed(report) = store.checkpoint() else {
        panic!("checkpoint");
    };
    let bytes = disk.files()[&StorageFile::Checkpoint(report.cut).relative()].clone();
    let before = ALLOCATED.load(Relaxed);
    let loaded = read_checkpoint(
        &mut Cursor::new(&bytes),
        &id(INSTANCE),
        report.cut,
        Limits::default(),
    );
    let allocated = ALLOCATED.load(Relaxed) - before;
    let (mut restored, _) = loaded.unwrap();
    eprintln!("1k/500 private rebuild total allocated bytes={allocated}");
    assert!(
        allocated < 64 * 1_048_576,
        "growing-state reconstruction clones allocated {allocated}"
    );
    assert_eq!(restored.database().base_snapshot(), store.base_snapshot());
    drop(store);
    let reopened = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    let work = &reopened.recovery_report().checkpoint_work;
    assert_eq!(
        (
            work.base_rows,
            work.arrangement_rows,
            work.joined_pairs,
            work.view_input_rows,
            work.result_rows
        ),
        (1500, 1500, 500, 1500, 1001)
    );
    let sequence = restored
        .producer_status(&id(PRODUCER))
        .unwrap()
        .high_water_sequence
        + 1;
    let DurablePreparation::Pending(candidate) = restored
        .prepare_submit(
            &id(PRODUCER),
            sequence,
            Request {
                schema_versions: Default::default(),
                expected_commit: None,
                operations: vec![Mutation::Delete {
                    table_id: TABLE.into(),
                    key: Value::Int64(Some(2)),
                }],
            },
        )
        .unwrap()
    else {
        panic!()
    };
    restored.publish(*candidate).unwrap();
    assert_eq!(
        restored.database().snapshot(VIEW).unwrap().result.rows(),
        &std::collections::BTreeMap::from([(
            vec![Value::Int128(Some(499)), Value::Int128(Some(250498))],
            1
        )])
    );
}
