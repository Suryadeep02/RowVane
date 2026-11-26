use rowvane_core::journal::{
    Frame, FrameContext, FrameRead, MAX_FRAME_BYTES, RecordKind, decode_frame, encode_frame,
};

fn instance() -> [u8; 16] {
    let mut id = [0x11; 16];
    id[6] = 0x41;
    id[8] = 0x81;
    id
}
fn frame() -> Frame {
    Frame {
        kind: RecordKind::DataBatch,
        instance: instance(),
        generation: 7,
        commit: 42,
        previous_commit: 41,
        payload: br#"{"n":"1"}"#.to_vec(),
    }
}
fn context() -> FrameContext {
    FrameContext {
        instance: instance(),
        generation: 7,
        next_commit: 42,
    }
}
fn checksum_header(bytes: &mut [u8]) {
    let checksum = crc32c::crc32c(&bytes[..68]);
    bytes[68..72].copy_from_slice(&checksum.to_le_bytes());
}

#[test]
fn zero_payload_header_rejects_any_impossible_available_payload_crc_prefix() {
    let mut empty = frame();
    empty.payload.clear();
    let valid = encode_frame(&empty, 0).unwrap();
    for offset in 64..68 {
        let mut bytes = valid.clone();
        bytes[offset] = 1;
        assert_eq!(
            decode_frame(&bytes[..offset + 1], context())
                .unwrap_err()
                .code,
            "CORRUPT_JOURNAL"
        );
    }
}
fn complete(bytes: &[u8]) -> Frame {
    match decode_frame(bytes, context()).unwrap() {
        FrameRead::Complete { frame, consumed } => {
            assert_eq!(consumed, 105);
            frame
        }
        FrameRead::Incomplete => panic!("complete golden frame reported incomplete"),
    }
}

#[test]
fn frame_matches_independent_v1_golden_and_known_crc32c_vectors() {
    assert_eq!(crc32c::crc32c(b"123456789"), 0xe3069283);
    assert_eq!(crc32c::crc32c(b""), 0);
    let golden = include_bytes!("fixtures/journal/frame-v1.bin");
    assert_eq!(encode_frame(&frame(), 8 * 1_048_576).unwrap(), golden);
    assert_eq!(complete(golden), frame());
}

#[test]
fn all_record_kinds_and_maximum_commit_round_trip() {
    for kind in [
        RecordKind::Catalog,
        RecordKind::DataBatch,
        RecordKind::ProducerRegistration,
    ] {
        let mut frame = frame();
        frame.kind = kind;
        frame.commit = u64::MAX;
        frame.previous_commit = u64::MAX - 1;
        let bytes = encode_frame(&frame, 8 * 1_048_576).unwrap();
        assert!(
            matches!(decode_frame(&bytes,FrameContext{next_commit:u64::MAX,..context()}).unwrap(),FrameRead::Complete{frame:decoded,consumed:105} if decoded==frame)
        );
    }
}

#[test]
fn every_valid_truncated_prefix_is_an_incomplete_physical_tail() {
    let golden = include_bytes!("fixtures/journal/frame-v1.bin");
    for end in 0..golden.len() {
        assert_eq!(
            decode_frame(&golden[..end], context()).unwrap(),
            FrameRead::Incomplete,
            "cut {end}"
        );
    }
    let mut concatenated = golden.to_vec();
    concatenated.extend_from_slice(golden);
    assert_eq!(complete(&concatenated), frame());
}

#[test]
fn full_frame_corruption_never_becomes_a_repairable_tail() {
    let golden = include_bytes!("fixtures/journal/frame-v1.bin");
    for offset in 0..golden.len() {
        let mut bad = golden.to_vec();
        bad[offset] ^= 0x40;
        assert!(
            decode_frame(&bad, context()).is_err(),
            "corrupt offset {offset}"
        );
    }
}

#[test]
fn future_versions_unknown_kinds_impossible_lengths_and_context_reject() {
    let golden = include_bytes!("fixtures/journal/frame-v1.bin");
    for (start, value) in [(8, 2u16), (10, 0), (10, 4)] {
        let mut bad = golden.to_vec();
        bad[start..start + 2].copy_from_slice(&value.to_le_bytes());
        checksum_header(&mut bad);
        assert!(decode_frame(&bad, context()).is_err());
    }
    for length in [
        u64::MAX,
        MAX_FRAME_BYTES as u64,
        MAX_FRAME_BYTES as u64 - 95,
    ] {
        let mut bad = golden[..72].to_vec();
        bad[16..24].copy_from_slice(&length.to_le_bytes());
        checksum_header(&mut bad);
        assert_eq!(
            decode_frame(&bad, context()).unwrap_err().code,
            "FRAME_LIMIT"
        );
    }
    for changed in [
        FrameContext {
            generation: 8,
            ..context()
        },
        FrameContext {
            next_commit: 41,
            ..context()
        },
        FrameContext {
            next_commit: 43,
            ..context()
        },
        FrameContext {
            instance: [0; 16],
            ..context()
        },
    ] {
        assert!(decode_frame(golden, changed).is_err());
    }
}

#[test]
fn known_bad_partial_headers_and_footers_fail_closed_before_eof_repair() {
    let golden = include_bytes!("fixtures/journal/frame-v1.bin");
    // Each available fixed/expected field is already inconsistent, even though
    // the rest of this record has not arrived. It cannot be a valid prefix.
    for offset in [
        0, 7, 8, 9, 10, 11, 12, 15, 24, 39, 40, 47, 48, 55, 56, 63, 68, 71, 81, 88, 89, 96, 97, 104,
    ] {
        let mut bad = golden[..=offset].to_vec();
        bad[offset] ^= 0x40;
        assert!(
            decode_frame(&bad, context()).is_err(),
            "partial corruption {offset}"
        );
    }
    let mut bad_payload = golden[..81].to_vec();
    bad_payload[72] ^= 1;
    assert!(
        decode_frame(&bad_payload, context()).is_err(),
        "complete bad payload with absent footer"
    );
    let mut impossible = golden[..24].to_vec();
    impossible[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
    assert_eq!(
        decode_frame(&impossible, context()).unwrap_err().code,
        "FRAME_LIMIT"
    );
}

#[test]
fn admission_bounds_and_invalid_order_are_rejected_before_encoding() {
    assert_eq!(encode_frame(&frame(), 8).unwrap_err().code, "FRAME_LIMIT");
    for (generation, commit, previous) in [(0, 42, 41), (7, 0, 0), (7, 42, 40), (7, 1, u64::MAX)] {
        let mut bad = frame();
        bad.generation = generation;
        bad.commit = commit;
        bad.previous_commit = previous;
        assert!(encode_frame(&bad, 8 * 1_048_576).is_err());
    }
    let mut too_large = frame();
    too_large.payload = vec![0; MAX_FRAME_BYTES - 95];
    assert_eq!(
        encode_frame(&too_large, usize::MAX).unwrap_err().code,
        "FRAME_LIMIT"
    );
}
