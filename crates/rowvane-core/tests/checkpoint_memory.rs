mod checkpoint_support;
use checkpoint_support::*;
use rowvane_core::{Value, checkpoint::*, database::Mutation, durable::*, limits::Limits};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    io::{self, Cursor, Read, Write},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};
struct Meter;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
// SAFETY: pointer/layout ownership remains System's; atomic metrics allocate
// nothing. Only one test runs in this integration executable.
unsafe impl GlobalAlloc for Meter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forward the caller's valid allocation layout unchanged.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            let live = LIVE.fetch_add(layout.size(), Relaxed) + layout.size();
            PEAK.fetch_max(live, Relaxed);
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        // SAFETY: pointer/layout are forwarded to their owning allocator.
        unsafe { System.dealloc(pointer, layout) }
    }
}
#[global_allocator]
static HEAP: Meter = Meter;
fn measure<T>(work: impl FnOnce() -> T) -> (T, usize) {
    let base = LIVE.load(Relaxed);
    PEAK.store(base, Relaxed);
    let result = work();
    (result, PEAK.load(Relaxed).saturating_sub(base))
}
fn add(state: &mut DurableState, start: i64, end: i64) {
    let operations = (start..end)
        .map(|key| Mutation::Upsert {
            table_id: TABLE.into(),
            row: vec![
                Value::Text(Some("x".repeat(16384))),
                Value::Int64(Some(key)),
            ],
        })
        .collect();
    let next = state
        .producer_status(&id(PRODUCER))
        .unwrap()
        .high_water_sequence
        + 1;
    let DurablePreparation::Pending(candidate) = state
        .prepare_submit(
            &id(PRODUCER),
            next,
            Request {
                schema_versions: Default::default(),
                expected_commit: None,
                operations,
            },
        )
        .unwrap()
    else {
        panic!("new request")
    };
    state.publish(*candidate).unwrap();
}
#[derive(Default)]
struct CountingSink {
    bytes: u64,
    largest: usize,
}
impl Write for CountingSink {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.bytes += data.len() as u64;
        self.largest = self.largest.max(data.len());
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
struct SmallReads<R>(R);
impl<R: Read> Read for SmallReads<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let n = out.len().min(4096);
        self.0.read(&mut out[..n])
    }
}

#[test]
fn checkpoint_resource_preflight_and_optional_large_stream_are_bounded() {
    let mut state = fixture();
    add(&mut state, 1, 49);
    let (written, write_peak) = measure(|| {
        write_checkpoint(
            &mut io::sink(),
            &id(INSTANCE),
            &state,
            CheckpointBudget {
                max_staged_bytes: 65536,
            },
        )
    });
    assert_eq!(written.unwrap_err().code, "MEMORY_LIMIT");
    assert!(
        write_peak < 65536,
        "late encoding refusal allocated {write_peak}"
    );
    let mut bytes = Vec::new();
    write_checkpoint(
        &mut bytes,
        &id(INSTANCE),
        &state,
        CheckpointBudget::default(),
    )
    .unwrap();
    let (read, read_peak) = measure(|| {
        read_checkpoint(
            &mut Cursor::new(&bytes),
            &id(INSTANCE),
            state.commit(),
            Limits {
                max_staged_bytes: 65536,
                ..Limits::default()
            },
        )
    });
    assert_eq!(read.err().unwrap().code, "RECOVERY_RESOURCE_INCOMPATIBLE");
    assert!(
        read_peak < 65536,
        "late frame/JSON refusal allocated {read_peak}"
    );
    let (restored, summary) = read_checkpoint(
        &mut Cursor::new(&bytes),
        &id(INSTANCE),
        state.commit(),
        Limits::default(),
    )
    .unwrap();
    assert_eq!(summary.rows, 50);
    assert_eq!(
        restored.snapshot_state().unwrap(),
        state.snapshot_state().unwrap()
    );
    drop(restored);
    drop(bytes);
    eprintln!("checkpoint low-budget extra heap: writer={write_peak}, reader={read_peak}");
    if std::env::var_os("ROWVANE_CHECKPOINT_LARGE").is_none() {
        return;
    }
    for start in (49..=5000).step_by(50) {
        add(&mut state, start, (start + 50).min(5001));
    }
    let mut sink = CountingSink::default();
    let (result, write_peak) = measure(|| {
        write_checkpoint(
            &mut sink,
            &id(INSTANCE),
            &state,
            CheckpointBudget::default(),
        )
    });
    let summary = result.unwrap();
    assert!(summary.bytes > 64 * 1_048_576);
    assert_eq!(summary.bytes, sink.bytes);
    assert_eq!(summary.rows, 5002);
    assert!(
        sink.largest < 4 * 1_048_576,
        "whole output write: {}",
        sink.largest
    );
    assert!(
        write_peak < 16 * 1_048_576,
        "whole output allocation: {write_peak}"
    );
    let mut bytes = Vec::new();
    assert_eq!(
        write_checkpoint(
            &mut bytes,
            &id(INSTANCE),
            &state,
            CheckpointBudget::default()
        )
        .unwrap(),
        summary
    );
    let (result, read_peak) = measure(|| {
        read_checkpoint(
            &mut SmallReads(Cursor::new(&bytes)),
            &id(INSTANCE),
            state.commit(),
            Limits::default(),
        )
    });
    let (restored, loaded) = result.unwrap();
    assert_eq!(loaded, summary);
    assert!(
        read_peak < 112 * 1_048_576,
        "whole input allocation: {read_peak}"
    );
    assert_eq!(
        restored.database().base_snapshot().unwrap(),
        state.database().base_snapshot().unwrap()
    );
    assert_eq!(
        restored.database().snapshot(VIEW).unwrap(),
        state.database().snapshot(VIEW).unwrap()
    );
    eprintln!(
        "large checkpoint bytes={}, rows={}, writer_extra_heap={}, reader_extra_heap={}",
        summary.bytes, summary.rows, write_peak, read_peak
    );
}
