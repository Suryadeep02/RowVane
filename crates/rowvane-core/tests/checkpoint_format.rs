mod checkpoint_support;
use checkpoint_support::*;
use rowvane_core::{
    checkpoint::*,
    durable::{
        DecimalU64, DurablePreparation, DurableState, ProducerSlotAction, ProducerSlotKey,
        ProducerSlotRequest,
    },
    limits::Limits,
};
use std::io::{self, Cursor, Read, Write};
const EMPTY: &[u8] = include_bytes!("fixtures/checkpoint/empty-v1.bin");
const STATE: &[u8] = include_bytes!("fixtures/checkpoint/state-v1.bin");
fn read(bytes: &[u8], cut: u64) -> rowvane_core::Result<(DurableState, CheckpointSummary)> {
    read_checkpoint(
        &mut Cursor::new(bytes),
        &id(INSTANCE),
        cut,
        Limits::default(),
    )
}
fn fix_header(bytes: &mut [u8], offset: usize) {
    let crc = crc32c::crc32c(&bytes[offset..offset + 28]);
    bytes[offset + 28..offset + 32].copy_from_slice(&crc.to_le_bytes());
}
fn fix_file_header(bytes: &mut [u8]) {
    let crc = crc32c::crc32c(&bytes[..60]);
    bytes[60..64].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn changing_a_producer_slot_record_invalidates_the_checkpoint_digest() {
    let mut state = fixture();
    let original = "11111111-1111-4111-8111-111111111115";
    let replacement = "11111111-1111-4111-8111-111111111116";
    let DurablePreparation::Pending(prepared) = state
        .prepare_producer_slot(ProducerSlotRequest {
            key: ProducerSlotKey {
                slot: 1,
                generation: DecimalU64::new(1),
            },
            operation_id: id(original),
            expected_commit: DecimalU64::new(4),
            action: ProducerSlotAction::Adopt {
                producer_id: id(PRODUCER),
            },
        })
        .unwrap()
    else {
        panic!("fresh slot adoption")
    };
    state.publish(*prepared).unwrap();
    let mut bytes = Vec::new();
    let summary = write_checkpoint(
        &mut bytes,
        &id(INSTANCE),
        &state,
        CheckpointBudget::default(),
    )
    .unwrap();
    assert_eq!(read(&bytes, 5).unwrap().1, summary);
    let mut offset = 64;
    loop {
        let kind = u16::from_le_bytes(bytes[offset + 10..offset + 12].try_into().unwrap());
        let length =
            u32::from_le_bytes(bytes[offset + 24..offset + 28].try_into().unwrap()) as usize;
        let start = offset + 32;
        let end = start + length;
        if kind == 5 {
            let original_slot = std::str::from_utf8(&bytes[start..end]).unwrap();
            assert_eq!(original_slot.matches(original).count(), 2);
            let revised_slot = original_slot.replace(original, replacement);
            bytes[start..end].copy_from_slice(revised_slot.as_bytes());
            let checksum = crc32c::crc32c(revised_slot.as_bytes());
            bytes[end + 8..end + 12].copy_from_slice(&checksum.to_le_bytes());
            break;
        }
        offset = end + 16;
        assert!(offset < bytes.len(), "missing slot record");
    }
    assert_eq!(read(&bytes, 5).unwrap_err().code, "CORRUPT_CHECKPOINT");
}

fn raw_records() -> Vec<(u16, Vec<u8>)> {
    let mut offset = 64;
    let mut records = Vec::new();
    while offset < STATE.len() {
        let kind = u16::from_le_bytes(STATE[offset + 10..offset + 12].try_into().unwrap());
        let length =
            u32::from_le_bytes(STATE[offset + 24..offset + 28].try_into().unwrap()) as usize;
        records.push((kind, STATE[offset + 32..offset + 32 + length].to_vec()));
        offset += 48 + length;
    }
    records
}
fn rebuild(records: Vec<(u16, Vec<u8>)>) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let mut logical = Sha256::new();
    logical.update(b"rowvane-logical-state-v1\0");
    logical.update(&STATE[16..40]);
    for (kind, payload) in &records {
        if *kind != 4 {
            logical.update(kind.to_le_bytes());
            logical.update((payload.len() as u64).to_le_bytes());
            logical.update(payload);
        }
    }
    let digest = format!("{:x}", logical.finalize());
    let mut bytes = STATE[..64].to_vec();
    for (index, (kind, mut payload)) in records.into_iter().enumerate() {
        if kind == 4 {
            let mut value: serde_json::Value = serde_json::from_slice(&payload).unwrap();
            value["logical_sha256"] = serde_json::json!(digest);
            payload = serde_json::to_vec(&value).unwrap();
        }
        let start = bytes.len();
        bytes.extend_from_slice(b"RVNSREC1");
        bytes.extend_from_slice(&1u16.to_le_bytes());
        bytes.extend_from_slice(&kind.to_le_bytes());
        bytes.extend_from_slice(&32u32.to_le_bytes());
        bytes.extend_from_slice(&(index as u64 + 1).to_le_bytes());
        bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&0u32.to_le_bytes());
        fix_header(&mut bytes, start);
        bytes.extend_from_slice(&payload);
        bytes.extend_from_slice(&(payload.len() as u64 + 48).to_le_bytes());
        bytes.extend_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
        bytes.extend_from_slice(b"SNP1");
    }
    bytes
}

#[test]
fn internally_checksummed_payloads_still_require_canonical_schema_order_and_rebuilt_digests() {
    verify(&read(STATE, 4).unwrap().0);
    for variant in 0..8 {
        let mut records = raw_records();
        let index = match variant {
            0 | 1 => 1,
            2 => 2,
            3..=5 => 3,
            _ => 5,
        };
        let mut value: serde_json::Value = serde_json::from_slice(&records[index].1).unwrap();
        let mut code = "CORRUPT_CHECKPOINT";
        match variant {
            0 => {
                value["semantic_version"] = serde_json::json!("2");
                value["kind"] = serde_json::json!("future_catalog");
                code = "UNSUPPORTED_SEMANTICS";
            }
            1 => value["definition"]["output_schema"][1]["nullable"] = serde_json::json!(false),
            2 => {
                value.as_object_mut().unwrap().remove("latest_receipt");
            }
            3 => value["key"]["value"] = serde_json::json!("0"),
            4 => value["extra"] = serde_json::json!("unsupported"),
            5 => {}
            6 => value["derived_sha256"] = serde_json::json!("0".repeat(64)),
            _ => value["table_rows"][0]["rows"] = serde_json::json!("3"),
        }
        records[index].1 = if variant == 5 {
            serde_json::to_vec_pretty(&value).unwrap()
        } else {
            serde_json::to_vec(&value).unwrap()
        };
        assert_eq!(
            read(&rebuild(records), 4).unwrap_err().code,
            code,
            "variant {variant}"
        );
    }
    let mut records = raw_records();
    records.swap(1, 2);
    assert!(read(&rebuild(records), 4).is_err());
    let mut records = raw_records();
    let row = records[3].1.clone();
    let mut duplicate = br#"{"table_id":"11111111-1111-4111-8111-111111111111","#.to_vec();
    duplicate.extend_from_slice(&row[1..]);
    records[3].1 = duplicate;
    assert!(read(&rebuild(records), 4).is_err());
}

#[test]
fn checkpoint_matches_independent_empty_and_state_binary_goldens_and_all_digests() {
    let expected: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/checkpoint/summaries-v1.json")).unwrap();
    for (key, original, golden) in [
        ("empty", DurableState::new(Limits::default()), EMPTY),
        ("state", fixture(), STATE),
    ] {
        let mut bytes = Vec::new();
        let written = write_checkpoint(
            &mut bytes,
            &id(INSTANCE),
            &original,
            CheckpointBudget::default(),
        )
        .unwrap();
        assert_eq!(bytes, golden);
        let (rebuilt, loaded) = read(golden, original.commit()).unwrap();
        assert_eq!(loaded, written);
        assert_eq!(
            rebuilt.snapshot_state().unwrap(),
            original.snapshot_state().unwrap()
        );
        assert_eq!(
            measure_checkpoint(&id(INSTANCE), &original, CheckpointBudget::default()).unwrap(),
            written
        );
        assert_eq!(written.bytes, expected[key]["bytes"].as_u64().unwrap());
        assert_eq!(
            written.logical_sha256,
            expected[key]["logical_sha256"].as_str().unwrap()
        );
        assert_eq!(
            written.derived_sha256,
            expected[key]["derived_sha256"].as_str().unwrap()
        );
        assert_eq!(
            written.file_sha256,
            expected[key]["file_sha256"].as_str().unwrap()
        );
        assert_eq!(
            written.records,
            expected[key]["records"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
        );
        assert_eq!(
            written.rows,
            expected[key]["row_records"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
        );
        if key == "state" {
            verify(&rebuilt);
            assert_eq!(
                written.file_sha256,
                "251e7c64b6448a8b530b2633f94abbe46f594015b38a1c49296441e7db03b139"
            );
        }
    }
}

#[test]
fn every_checkpoint_truncation_or_single_byte_corruption_refuses_without_tail_repair() {
    for (golden, cut) in [(EMPTY, 0), (STATE, 4)] {
        read(golden, cut).unwrap();
        for end in 0..golden.len() {
            assert!(
                read(&golden[..end], cut).is_err(),
                "accepted incomplete checkpoint at {end}"
            );
        }
        for offset in 0..golden.len() {
            let mut corrupt = golden.to_vec();
            corrupt[offset] ^= 1;
            assert!(
                read(&corrupt, cut).is_err(),
                "accepted damaged checkpoint byte {offset}"
            );
        }
    }
}

#[test]
fn valid_checksums_do_not_allow_wrong_identity_cut_version_kind_order_or_summary() {
    verify(&read(STATE, 4).unwrap().0);
    assert!(read_checkpoint(&mut Cursor::new(STATE), &id(TABLE), 4, Limits::default()).is_err());
    assert!(read(STATE, 3).is_err());
    for (offset, data, code) in [
        (
            8,
            2u16.to_le_bytes().to_vec(),
            "UNSUPPORTED_CHECKPOINT_FORMAT",
        ),
        (40, 2u32.to_le_bytes().to_vec(), "UNSUPPORTED_SEMANTICS"),
    ] {
        let mut changed = STATE.to_vec();
        changed[offset..offset + data.len()].copy_from_slice(&data);
        fix_file_header(&mut changed);
        assert_eq!(read(&changed, 4).unwrap_err().code, code);
    }
    let mut changed = STATE.to_vec();
    changed[64 + 10..64 + 12].copy_from_slice(&0u16.to_le_bytes());
    fix_header(&mut changed, 64);
    assert_eq!(read(&changed, 4).unwrap_err().code, "CORRUPT_CHECKPOINT");
    let mut changed = STATE.to_vec();
    changed[64 + 16..64 + 24].copy_from_slice(&2u64.to_le_bytes());
    fix_header(&mut changed, 64);
    assert_eq!(read(&changed, 4).unwrap_err().code, "CORRUPT_CHECKPOINT");
    let mut extra = STATE.to_vec();
    extra.push(0);
    assert!(read(&extra, 4).is_err());
    let mut duplicate = STATE.to_vec();
    duplicate.extend_from_slice(&EMPTY[64..]);
    assert!(read(&duplicate, 4).is_err());
}

struct Short<R> {
    inner: R,
    calls: usize,
}
impl<R: Read> Read for Short<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.calls += 1;
        if self.calls % 5 == 1 {
            return Err(io::Error::from(io::ErrorKind::Interrupted));
        }
        let length = out.len().min(3);
        self.inner.read(&mut out[..length])
    }
}
struct ShortWriter {
    bytes: Vec<u8>,
    calls: usize,
    limit: usize,
}
impl Write for ShortWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.calls += 1;
        if self.calls % 5 == 1 {
            return Err(io::Error::from(io::ErrorKind::Interrupted));
        }
        if self.bytes.len() >= self.limit {
            return Err(io::Error::other("synthetic ENOSPC"));
        }
        let n = bytes.len().min(3).min(self.limit - self.bytes.len());
        self.bytes.extend_from_slice(&bytes[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn checkpoint_short_interrupted_io_handles_complete_bytes_and_reports_write_failure() {
    let original = fixture();
    let mut writer = ShortWriter {
        bytes: Vec::new(),
        calls: 0,
        limit: usize::MAX,
    };
    let expected = write_checkpoint(
        &mut writer,
        &id(INSTANCE),
        &original,
        CheckpointBudget::default(),
    )
    .unwrap();
    assert_eq!(writer.bytes, STATE);
    let (rebuilt, summary) = read_checkpoint(
        &mut Short {
            inner: Cursor::new(&writer.bytes),
            calls: 0,
        },
        &id(INSTANCE),
        4,
        Limits::default(),
    )
    .unwrap();
    verify(&rebuilt);
    assert_eq!(summary, expected);
    let mut writer = ShortWriter {
        bytes: Vec::new(),
        calls: 0,
        limit: 100,
    };
    assert_eq!(
        write_checkpoint(
            &mut writer,
            &id(INSTANCE),
            &original,
            CheckpointBudget::default()
        )
        .unwrap_err()
        .code,
        "STORAGE_IO"
    );
    assert_eq!(writer.bytes.len(), 100);
    assert_eq!(original.commit(), 4);
}

struct HeaderOnly {
    bytes: Cursor<Vec<u8>>,
    read: usize,
}
impl Read for HeaderOnly {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.read >= 96 {
            return Err(io::Error::other(
                "payload read attempted before resource admission",
            ));
        }
        let n = out.len().min(96 - self.read);
        let n = self.bytes.read(&mut out[..n])?;
        self.read += n;
        Ok(n)
    }
}
#[test]
fn checkpoint_recovery_admits_declared_frame_memory_before_body_reads() {
    read(EMPTY, 0).unwrap();
    let mut bytes = EMPTY.to_vec();
    bytes[64 + 24..64 + 28].copy_from_slice(&((64 * 1_048_576 - 96) as u32).to_le_bytes());
    fix_header(&mut bytes, 64);
    let mut reader = HeaderOnly {
        bytes: Cursor::new(bytes),
        read: 0,
    };
    assert_eq!(
        read_checkpoint(
            &mut reader,
            &id(INSTANCE),
            0,
            Limits {
                max_staged_bytes: 65536,
                ..Limits::default()
            }
        )
        .unwrap_err()
        .code,
        "RECOVERY_RESOURCE_INCOMPATIBLE"
    );
    assert!(reader.read <= 96);
}
