//! One test per executable keeps unrelated test allocations out of the meter.
mod storage_support;
use rowvane_core::{
    DataType, Identifier, Value, database::Mutation, durable::*, limits::Limits, storage::*,
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};
use storage_support::ModelFs;
struct Meter;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static PREPARED: AtomicUsize = AtomicUsize::new(0);
// SAFETY: every allocation/deallocation is forwarded unchanged to System;
// atomic counters neither allocate nor alter pointer/layout ownership.
unsafe impl GlobalAlloc for Meter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller supplied the allocator's required valid layout.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            let live = LIVE.fetch_add(layout.size(), Relaxed) + layout.size();
            PEAK.fetch_max(live, Relaxed);
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        // SAFETY: pointer/layout are forwarded to the allocator that owns them.
        unsafe { System.dealloc(pointer, layout) }
    }
}
#[global_allocator]
static HEAP: Meter = Meter;
fn id(n: u32) -> Id {
    Id::new(&format!("{n:08x}-0000-4000-8000-000000000000")).unwrap()
}
fn name(text: &str) -> Identifier {
    Identifier::new(text, false).unwrap()
}
fn request() -> Request {
    Request {
        schema_versions: Default::default(),
        expected_commit: None,
        operations: vec![
            Mutation::Upsert {
                table_id: id(1).as_str().into(),
                row: vec![Value::Int64(Some(1))]
            };
            1000
        ],
    }
}
fn measure<T>(work: impl FnOnce() -> T) -> (T, usize) {
    let base = LIVE.load(Relaxed);
    PEAK.store(base, Relaxed);
    let result = work();
    (result, PEAK.load(Relaxed).saturating_sub(base))
}
fn success(outcome: CommitOutcome) {
    assert!(
        matches!(outcome, CommitOutcome::Committed(_)),
        "{outcome:?}"
    );
}

#[test]
fn rejected_serialization_and_recovery_refuse_before_large_heap_materialization() {
    let disk = ModelFs::new();
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(10), StoreOptions::default()).unwrap();
    success(store.create_table(
        id(1),
        TableDefinition {
            name: name("fact"),
            primary_key_column_id: id(3),
            columns: vec![StoredColumn {
                column_id: id(3),
                name: name("id"),
                data_type: DataType::Int64,
                nullable: false,
            }],
        },
    ));
    success(store.register_producer(
        id(2),
        RegistrationDefinition {
            label: "writer".into(),
        },
    ));
    success(store.submit(&id(2), 1, request()));
    drop(store);
    let mut store = EngineStore::open_with_fs(
        disk.clone(),
        StoreOptions {
            max_payload_bytes: 1024,
            ..StoreOptions::default()
        },
    )
    .unwrap();
    store.set_observer(|point, _| {
        if point == CommitPoint::Prepared {
            let base = LIVE.load(Relaxed);
            PREPARED.store(base, Relaxed);
            PEAK.store(base, Relaxed);
        }
    });
    let outcome = store.submit(&id(2), 2, request());
    let serialization_peak = PEAK.load(Relaxed).saturating_sub(PREPARED.load(Relaxed));
    assert!(matches!(outcome,CommitOutcome::Rejected(e) if e.code=="FRAME_LIMIT"));
    assert_eq!(store.published_commit(), 3);
    drop(store);
    let before = disk.files();
    let (recovery, recovery_peak) = measure(|| {
        EngineStore::open_with_fs(
            disk.clone(),
            StoreOptions {
                limits: Limits {
                    max_staged_bytes: 65536,
                    ..Limits::default()
                },
                ..StoreOptions::default()
            },
        )
    });
    assert_eq!(
        recovery.err().unwrap().code,
        "RECOVERY_RESOURCE_INCOMPATIBLE"
    );
    assert_eq!(disk.files(), before);
    // This cap permits both frame buffers; only JSON/typed preflight can keep
    // the reconstruction below it. A scanner-only byte check is insufficient.
    let (decoded, decode_peak) = measure(|| {
        EngineStore::open_with_fs(
            disk.clone(),
            StoreOptions {
                limits: Limits {
                    max_staged_bytes: 524288,
                    ..Limits::default()
                },
                ..StoreOptions::default()
            },
        )
    });
    assert_eq!(
        decoded.err().unwrap().code,
        "RECOVERY_RESOURCE_INCOMPATIBLE"
    );
    assert_eq!(disk.files(), before);
    let state = DurableState::new(Limits {
        max_staged_bytes: 4096,
        ..Limits::default()
    });
    let columns = (0..20_000)
        .map(|n| StoredColumn {
            column_id: id(n + 100),
            name: name(&format!("c{n}")),
            data_type: DataType::Int64,
            nullable: false,
        })
        .collect();
    let definition = TableDefinition {
        name: name("wide"),
        primary_key_column_id: id(100),
        columns,
    };
    let (rejection, catalog_peak) = measure(|| state.prepare_table(id(4), definition));
    assert_eq!(rejection.err().unwrap().code, "MEMORY_LIMIT");
    assert_eq!(state.commit(), 0);
    // These generous allocation ceilings catch constructing ~1–2 MiB JSON or
    // schema trees before refusal. They are regression probes, not RSS claims.
    eprintln!(
        "early-refusal extra live Rust heap: serialization={serialization_peak}, recovery={recovery_peak}, decode={decode_peak}, catalog={catalog_peak}"
    );
    assert!(
        serialization_peak < 32_768,
        "late payload rejection allocated {serialization_peak}"
    );
    assert!(
        recovery_peak < 65_536,
        "late recovery admission allocated {recovery_peak}"
    );
    assert!(
        decode_peak < 524_288,
        "late JSON admission allocated {decode_peak}"
    );
    assert!(
        catalog_peak < 16_384,
        "late catalog admission allocated {catalog_peak}"
    );
    // Metadata uses a separate versioned byte bound, but the coordinator's
    // configured reconstruction budget must apply before its buffer/JSON too.
    use rowvane_core::journal::JournalIo;
    use std::io::{Seek, SeekFrom, Write};
    let original = before["MANIFEST"].clone();
    let mut value: serde_json::Value =
        serde_json::from_slice(&original[32..original.len() - 16]).unwrap();
    value["padding"] = serde_json::Value::String("x".repeat(200_000));
    let payload = serde_json::to_vec(&value).unwrap();
    let total = payload.len() + 48;
    let mut damaged = original[..32].to_vec();
    damaged[16..24].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    damaged[24..28].copy_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
    let crc = crc32c::crc32c(&damaged[..28]);
    damaged[28..32].copy_from_slice(&crc.to_le_bytes());
    damaged.extend_from_slice(&payload);
    damaged.extend_from_slice(&(total as u64).to_le_bytes());
    damaged.extend_from_slice(b"RVNMEND1");
    let replace = |bytes: &[u8]| {
        let mut file = disk.clone().open_file(StorageFile::Manifest).unwrap();
        file.set_len(0).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
    };
    replace(&damaged);
    let damaged_files = disk.files();
    let (metadata, metadata_peak) = measure(|| {
        EngineStore::open_with_fs(
            disk.clone(),
            StoreOptions {
                limits: Limits {
                    max_staged_bytes: 65536,
                    ..Limits::default()
                },
                ..StoreOptions::default()
            },
        )
    });
    let metadata_error = metadata.err().unwrap();
    eprintln!(
        "metadata early refusal: {}, extra heap {metadata_peak}",
        metadata_error.code
    );
    assert_eq!(metadata_error.code, "RECOVERY_RESOURCE_INCOMPATIBLE");
    assert!(metadata_peak < 65536);
    assert_eq!(disk.files(), damaged_files);
    replace(&original);
    let mut store = EngineStore::open_with_fs(disk, StoreOptions::default()).unwrap();
    assert_eq!(store.published_commit(), 3);
    success(store.submit(&id(2), 2, request()));
    assert_eq!(store.published_commit(), 4);
}
