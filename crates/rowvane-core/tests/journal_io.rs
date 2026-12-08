use rowvane_core::{
    Error,
    journal::{
        Frame, FrameContext, JournalIo, JournalWriter, RecordKind, ScanReport, WriterStatus,
        encode_frame, scan_journal,
    },
};
use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};
fn context(next_commit: u64) -> FrameContext {
    FrameContext {
        instance: [1; 16],
        generation: 7,
        next_commit,
    }
}
fn frame(commit: u64) -> Frame {
    Frame {
        kind: RecordKind::DataBatch,
        instance: [1; 16],
        generation: 7,
        commit,
        previous_commit: commit - 1,
        payload: br#"{"ok":true}"#.to_vec(),
    }
}
fn bytes(commit: u64) -> Vec<u8> {
    encode_frame(&frame(commit), 1024).unwrap()
}
fn scan(data: &[u8], next: u64) -> ScanReport {
    scan_journal(&mut Cursor::new(data), context(next), |_| Ok(())).unwrap()
}

struct ShortReader<'a> {
    data: &'a [u8],
    interrupted: bool,
}
impl Read for ShortReader<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if !self.interrupted {
            self.interrupted = true;
            return Err(io::ErrorKind::Interrupted.into());
        }
        let n = out.len().min(3).min(self.data.len());
        out[..n].copy_from_slice(&self.data[..n]);
        self.data = &self.data[n..];
        Ok(n)
    }
}

#[test]
fn scanner_reports_exact_complete_prefix_at_every_two_frame_truncation() {
    let first = bytes(1);
    let second = bytes(2);
    let data = [first.clone(), second].concat();
    for end in 0..=data.len() {
        let mut applied = Vec::new();
        let report = scan_journal(
            &mut ShortReader {
                data: &data[..end],
                interrupted: false,
            },
            context(1),
            |f| {
                applied.push(f.commit);
                Ok(())
            },
        )
        .unwrap();
        let count = if end == data.len() {
            2
        } else if end >= first.len() {
            1
        } else {
            0
        };
        let valid = count * first.len();
        assert_eq!(
            applied,
            match count {
                0 => vec![],
                1 => vec![1],
                _ => vec![1, 2],
            },
            "cut {end}"
        );
        assert_eq!(report.last_commit, count as u64);
        assert_eq!(report.frames_replayed, count as u64);
        assert_eq!(report.valid_bytes, valid as u64);
        assert_eq!(report.incomplete_tail, data[valid..end]);
    }
}

#[test]
fn scanner_refuses_corrupt_full_tail_and_propagates_replay_refusal() {
    let mut second = bytes(2);
    second[73] ^= 1;
    let data = [bytes(1), second].concat();
    let before = data.clone();
    let mut applied = Vec::new();
    assert_eq!(
        scan_journal(&mut Cursor::new(&data), context(1), |f| {
            applied.push(f.commit);
            Ok(())
        })
        .unwrap_err()
        .code,
        "CORRUPT_JOURNAL"
    );
    assert_eq!(applied, vec![1]);
    assert_eq!(data, before);
    let data = [bytes(1), bytes(2), bytes(3)].concat();
    let mut called = Vec::new();
    assert_eq!(
        scan_journal(&mut Cursor::new(data), context(1), |f| {
            called.push(f.commit);
            if f.commit == 2 {
                Err(Error::new(
                    "BEFORE_IMAGE_MISMATCH",
                    "synthetic replay refusal",
                ))
            } else {
                Ok(())
            }
        })
        .unwrap_err()
        .code,
        "BEFORE_IMAGE_MISMATCH"
    );
    assert_eq!(called, vec![1, 2]);
}

#[test]
fn scanner_treats_io_failure_as_error_and_handles_terminal_commit_without_wrap() {
    struct Broken;
    impl Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::ErrorKind::UnexpectedEof.into())
        }
    }
    assert_eq!(
        scan_journal(&mut Broken, context(1), |_| Ok(()))
            .unwrap_err()
            .code,
        "STORAGE_IO"
    );
    let final_frame = bytes(u64::MAX);
    let report = scan(&final_frame, u64::MAX);
    assert_eq!(report.last_commit, u64::MAX);
    assert_eq!(report.frames_replayed, 1);
    let mut trailing = final_frame;
    trailing.push(0);
    assert!(scan_journal(&mut Cursor::new(trailing), context(u64::MAX), |_| Ok(())).is_err());
}

#[derive(Clone, Copy)]
enum Fault {
    None,
    Write { after: usize, kind: io::ErrorKind },
    Zero,
    Sync { retain: bool },
}
struct Disk {
    visible: Cursor<Vec<u8>>,
    durable: Vec<u8>,
    fault: Fault,
    interrupt: bool,
    chunk: usize,
    syncs: usize,
    sync_lengths: Vec<usize>,
    sync_marker: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
    write_marker: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
}
impl Disk {
    fn new(fault: Fault) -> Self {
        Self {
            visible: Cursor::new(Vec::new()),
            durable: Vec::new(),
            fault,
            interrupt: true,
            chunk: 3,
            syncs: 0,
            sync_lengths: Vec::new(),
            sync_marker: None,
            write_marker: None,
        }
    }
}
impl Read for Disk {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.visible.read(out)
    }
}
impl Seek for Disk {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.visible.seek(pos)
    }
}
impl Write for Disk {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        if self.interrupt {
            self.interrupt = false;
            return Err(io::ErrorKind::Interrupted.into());
        }
        if matches!(self.fault, Fault::Zero) {
            return Ok(0);
        }
        let mut n = input.len().min(self.chunk);
        if let Fault::Write { after, kind } = self.fault {
            if self.visible.get_ref().len() >= after {
                return Err(kind.into());
            }
            n = n.min(after - self.visible.get_ref().len());
        }
        let written = self.visible.write(&input[..n])?;
        if let Some(marker) = &self.write_marker {
            marker.fetch_add(written, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(written)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl JournalIo for Disk {
    fn sync_all(&mut self) -> io::Result<()> {
        self.syncs += 1;
        if let Some(marker) = &self.sync_marker {
            marker.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        self.sync_lengths.push(self.visible.get_ref().len());
        if let Fault::Sync { retain } = self.fault {
            if retain {
                self.durable = self.visible.get_ref().clone();
            }
            return Err(io::ErrorKind::Other.into());
        }
        self.durable = self.visible.get_ref().clone();
        Ok(())
    }
    fn set_len(&mut self, length: u64) -> io::Result<()> {
        self.visible.get_mut().truncate(length as usize);
        Ok(())
    }
}

#[test]
fn observed_append_boundary_is_after_complete_bytes_and_before_synchronization() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let syncs = Arc::new(AtomicUsize::new(0));
    let writes = Arc::new(AtomicUsize::new(0));
    let mut disk = Disk::new(Fault::None);
    disk.sync_marker = Some(syncs.clone());
    disk.write_marker = Some(writes.clone());
    let mut writer = JournalWriter::new(disk, context(1), 1024).unwrap();
    let mut observed = false;
    writer
        .append_sync_observed(&frame(1), || {
            assert_eq!(writes.load(Ordering::SeqCst), bytes(1).len());
            assert_eq!(syncs.load(Ordering::SeqCst), 0);
            observed = true;
        })
        .unwrap();
    assert!(observed);
    assert_eq!(syncs.load(Ordering::SeqCst), 1);
    assert_eq!(scan(&writer.into_inner().durable, 1).last_commit, 1);
}

#[test]
fn panic_at_append_observer_faults_writer_with_complete_unsynchronized_bytes() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let mut writer = JournalWriter::new(Disk::new(Fault::None), context(1), 1024).unwrap();
    assert!(
        catch_unwind(AssertUnwindSafe(|| writer
            .append_sync_observed(&frame(1), || panic!(
                "synthetic append observer failure"
            ))))
        .is_err()
    );
    assert_eq!(writer.status(), WriterStatus::Faulted);
    assert_eq!(
        writer.append_sync(&frame(1)).unwrap_err().code,
        "WRITER_FAULTED"
    );
    let disk = writer.into_inner();
    assert_eq!(disk.syncs, 0);
    assert_eq!(scan(disk.visible.get_ref(), 1).last_commit, 1);
    assert!(disk.durable.is_empty());
}

#[test]
fn writer_handles_interrupted_short_writes_then_syncs_complete_frames_once() {
    let mut writer = JournalWriter::new(Disk::new(Fault::None), context(1), 1024).unwrap();
    writer.append_sync(&frame(1)).unwrap();
    writer.append_sync(&frame(2)).unwrap();
    assert_eq!(writer.status(), WriterStatus::Ready);
    assert_eq!(writer.position(), (bytes(1).len() * 2) as u64);
    let disk = writer.into_inner();
    assert_eq!(disk.syncs, 2);
    assert_eq!(disk.sync_lengths, vec![bytes(1).len(), bytes(1).len() * 2]);
    assert_eq!(scan(&disk.durable, 1).last_commit, 2);
}

#[test]
fn grouped_append_writes_normal_frames_in_order_before_its_single_sync() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let syncs = Arc::new(AtomicUsize::new(0));
    let writes = Arc::new(AtomicUsize::new(0));
    let mut disk = Disk::new(Fault::None);
    disk.sync_marker = Some(syncs.clone());
    disk.write_marker = Some(writes.clone());
    let mut writer = JournalWriter::new(disk, context(1), 1024).unwrap();
    let expected = [bytes(1), bytes(2), bytes(3)].concat();

    let mut observed = vec![];
    writer
        .append_group_sync_observed(&[frame(1), frame(2), frame(3)], |commit| {
            observed.push(commit);
            assert_eq!(
                writes.load(Ordering::SeqCst),
                bytes(1).len() * observed.len()
            );
            assert_eq!(syncs.load(Ordering::SeqCst), 0);
        })
        .unwrap();
    assert_eq!(observed, [1, 2, 3]);
    assert_eq!(writer.position(), expected.len() as u64);
    let disk = writer.into_inner();
    assert_eq!(disk.syncs, 1);
    assert_eq!(disk.durable, expected);
    assert_eq!(scan(&disk.durable, 1).last_commit, 3);
}

#[test]
fn grouped_preflight_rejects_a_gap_before_writing_the_first_frame() {
    let mut writer = JournalWriter::new(Disk::new(Fault::None), context(1), 1024).unwrap();
    assert!(
        writer
            .append_group_sync_observed(&[frame(1), frame(3)], |_| {
                panic!("validation must precede the first append");
            })
            .is_err()
    );
    assert_eq!(writer.status(), WriterStatus::Ready);
    assert_eq!(writer.position(), 0);
    let disk = writer.into_inner();
    assert!(disk.visible.get_ref().is_empty());
    assert_eq!(disk.syncs, 0);
}

#[test]
fn group_count_and_payload_caps_refuse_before_append() {
    let mut writer = JournalWriter::new(Disk::new(Fault::None), context(1), 1_048_576).unwrap();
    let mut excessive_payload = [frame(1), frame(2)];
    excessive_payload[0].payload = vec![b'x'; 524_288];
    excessive_payload[1].payload = vec![b'x'; 524_289];
    for frames in [
        (1..=17).map(frame).collect::<Vec<_>>(),
        excessive_payload.to_vec(),
    ] {
        let error = writer
            .append_group_sync_observed(&frames, |_| {
                panic!("group limits precede every append");
            })
            .unwrap_err();
        assert_eq!(error.code, "GROUP_LIMIT");
        assert_eq!(writer.status(), WriterStatus::Ready);
    }
    let disk = writer.into_inner();
    assert!(disk.visible.get_ref().is_empty());
    assert_eq!(disk.syncs, 0);
}

#[test]
fn a_failed_group_sync_can_leave_multiple_complete_frames() {
    let mut writer =
        JournalWriter::new(Disk::new(Fault::Sync { retain: true }), context(1), 1024).unwrap();
    let error = writer
        .append_group_sync_observed(&[frame(1), frame(2)], |_| {})
        .unwrap_err();
    assert_eq!(error.code, "OUTCOME_UNKNOWN");
    assert_eq!(writer.status(), WriterStatus::Faulted);
    let disk = writer.into_inner();
    assert_eq!(disk.syncs, 1);
    assert_eq!(scan(&disk.durable, 1).last_commit, 2);
}

#[test]
fn incomplete_group_preserves_only_the_possible_ordered_prefix() {
    let prefix = bytes(1);
    let width = prefix.len();
    let expected = [prefix.clone(), bytes(2), bytes(3), bytes(4)].concat();
    for end in width..expected.len() {
        let fault = Fault::Write {
            after: end,
            kind: io::ErrorKind::StorageFull,
        };
        let mut writer = JournalWriter::new(Disk::new(fault), context(1), 1024).unwrap();
        writer.append_sync(&frame(1)).unwrap();
        let mut observed = vec![];
        let error = writer
            .append_group_sync_observed(&[frame(2), frame(3), frame(4)], |commit| {
                observed.push(commit);
            })
            .unwrap_err();
        assert_eq!(error.code, "OUTCOME_UNKNOWN", "cut {end}");
        assert_eq!(writer.status(), WriterStatus::Faulted);
        let complete = (end / width) as u64;
        assert_eq!(observed, (2..=complete).collect::<Vec<_>>());
        let disk = writer.into_inner();
        assert_eq!(disk.syncs, 1);
        assert_eq!(disk.durable, prefix);
        assert_eq!(disk.visible.get_ref(), &expected[..end]);
        let visible = scan(disk.visible.get_ref(), 1);
        assert_eq!(visible.last_commit, complete);
        assert_eq!(visible.incomplete_tail.len(), end % width);
    }
}

#[test]
fn append_or_sync_failure_is_unknown_and_faults_all_further_writes() {
    for (fault, recovered) in [
        (Fault::Zero, 0),
        (
            Fault::Write {
                after: 0,
                kind: io::ErrorKind::Other,
            },
            0,
        ),
        (
            Fault::Write {
                after: 23,
                kind: io::ErrorKind::StorageFull,
            },
            0,
        ),
        (Fault::Sync { retain: false }, 0),
        (Fault::Sync { retain: true }, 1),
    ] {
        let mut writer = JournalWriter::new(Disk::new(fault), context(1), 1024).unwrap();
        assert_eq!(
            writer.append_sync(&frame(1)).unwrap_err().code,
            "OUTCOME_UNKNOWN"
        );
        assert_eq!(writer.status(), WriterStatus::Faulted);
        assert_eq!(
            writer.append_sync(&frame(1)).unwrap_err().code,
            "WRITER_FAULTED"
        );
        let disk = writer.into_inner();
        assert!(disk.syncs <= 1);
        assert_eq!(scan(&disk.durable, 1).last_commit, recovered);
        // A short write may itself survive opportunistically. It is an incomplete
        // tail with no committed effect, rather than a record to skip or apply.
        if let Fault::Write { after: 23, .. } = fault {
            let report = scan(disk.visible.get_ref(), 1);
            assert_eq!(report.last_commit, 0);
            assert_eq!(report.incomplete_tail.len(), 23);
        }
    }
}

#[test]
fn preappend_rejection_preserves_ready_writer_and_terminal_commit_exhausts_it() {
    let mut writer = JournalWriter::new(Disk::new(Fault::None), context(1), 1024).unwrap();
    assert!(writer.append_sync(&frame(2)).is_err());
    assert_eq!(writer.status(), WriterStatus::Ready);
    assert_eq!(writer.position(), 0);
    writer.append_sync(&frame(1)).unwrap();
    assert_eq!(writer.into_inner().syncs, 1);
    let mut writer = JournalWriter::new(Disk::new(Fault::None), context(u64::MAX), 1024).unwrap();
    writer.append_sync(&frame(u64::MAX)).unwrap();
    assert_eq!(writer.status(), WriterStatus::Exhausted);
    assert_eq!(
        writer.append_sync(&frame(u64::MAX)).unwrap_err().code,
        "COUNTER_OVERFLOW"
    );
    assert_eq!(writer.into_inner().syncs, 1);
}
