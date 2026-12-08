use rowvane_core::{
    durable::Id,
    storage::{
        InitialMetadata, MetadataKind, MetadataRecord, decode_metadata, encode_metadata,
        validate_metadata_set,
    },
};
const IDENTITY: &[u8] = include_bytes!("fixtures/storage/identity-v1.bin");
const CHECKPOINT: &[u8] = include_bytes!("fixtures/storage/checkpoint-zero-v1.bin");
const WAL: &[u8] = include_bytes!("fixtures/storage/wal-header-v1.bin");
const MANIFEST: &[u8] = include_bytes!("fixtures/storage/manifest-v1.bin");
fn id() -> Id {
    Id::new("11111111-1111-4111-8111-111111111111").unwrap()
}
fn envelope(value: &serde_json::Value, magic: &[u8; 8]) -> Vec<u8> {
    let payload = serde_json::to_vec(value).unwrap();
    envelope_raw(&payload, magic)
}
fn envelope_raw(payload: &[u8], magic: &[u8; 8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(magic);
    bytes.extend_from_slice(&1u16.to_le_bytes());
    bytes.extend_from_slice(&32u16.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&crc32c::crc32c(payload).to_le_bytes());
    bytes.extend_from_slice(&crc32c::crc32c(&bytes[..28]).to_le_bytes());
    bytes.extend_from_slice(payload);
    bytes.extend_from_slice(&(payload.len() as u64 + 48).to_le_bytes());
    bytes.extend_from_slice(b"RVNMEND1");
    bytes
}

#[test]
fn initial_metadata_matches_four_independent_binary_goldens_and_manifest_binding() {
    let initial = InitialMetadata::new(id()).unwrap();
    for (record, expected, kind) in [
        (&initial.identity, IDENTITY, MetadataKind::Identity),
        (
            &initial.checkpoint,
            CHECKPOINT,
            MetadataKind::CheckpointZero,
        ),
        (&initial.wal_header, WAL, MetadataKind::WalHeader),
        (&initial.manifest, MANIFEST, MetadataKind::Manifest),
    ] {
        assert_eq!(encode_metadata(record).unwrap(), expected);
        assert_eq!(decode_metadata(expected, kind).unwrap(), *record);
    }
    validate_metadata_set(&initial).unwrap();
}

#[test]
fn metadata_truncation_or_any_single_byte_damage_is_never_repaired_or_ignored() {
    for (bytes, kind) in [
        (IDENTITY, MetadataKind::Identity),
        (CHECKPOINT, MetadataKind::CheckpointZero),
        (WAL, MetadataKind::WalHeader),
        (MANIFEST, MetadataKind::Manifest),
    ] {
        decode_metadata(bytes, kind).unwrap();
        for cut in 0..bytes.len() {
            assert!(decode_metadata(&bytes[..cut], kind).is_err(), "cut {cut}");
        }
        for offset in 0..bytes.len() {
            let mut damaged = bytes.to_vec();
            damaged[offset] ^= 0x40;
            assert!(decode_metadata(&damaged, kind).is_err(), "offset {offset}");
        }
        let mut trailing = bytes.to_vec();
        trailing.push(0);
        assert!(decode_metadata(&trailing, kind).is_err());
    }
}

#[test]
fn metadata_rejects_impossible_lengths_future_versions_wrong_kinds_and_noncanonical_json() {
    assert!(decode_metadata(IDENTITY, MetadataKind::Manifest).is_err());
    for (offset, bytes) in [
        (8, 2u16.to_le_bytes().to_vec()),
        (16, u64::MAX.to_le_bytes().to_vec()),
    ] {
        let mut header = IDENTITY[..32].to_vec();
        header[offset..offset + bytes.len()].copy_from_slice(&bytes);
        let crc = crc32c::crc32c(&header[..28]);
        header[28..32].copy_from_slice(&crc.to_le_bytes());
        assert!(decode_metadata(&header, MetadataKind::Identity).is_err());
    }
    let body: serde_json::Value =
        serde_json::from_slice(&IDENTITY[32..IDENTITY.len() - 16]).unwrap();
    let mut unknown = body.clone();
    unknown["unexpected"] = serde_json::json!(true);
    assert!(decode_metadata(&envelope(&unknown, b"RVNIDENT"), MetadataKind::Identity).is_err());
    let mut future = body;
    future["format_version"] = serde_json::json!("99");
    assert!(
        decode_metadata(&envelope(&future, b"RVNIDENT"), MetadataKind::Identity)
            .unwrap_err()
            .code
            .starts_with("UNSUPPORTED_")
    );
    future["kind"] = serde_json::json!("future_metadata_kind");
    assert!(
        decode_metadata(&envelope(&future, b"RVNIDENT"), MetadataKind::Identity)
            .unwrap_err()
            .code
            .starts_with("UNSUPPORTED_")
    );
    let mut padded = vec![b' '];
    padded.extend_from_slice(&IDENTITY[32..IDENTITY.len() - 16]);
    assert!(decode_metadata(&envelope_raw(&padded, b"RVNIDENT"), MetadataKind::Identity).is_err());
    let text = std::str::from_utf8(&IDENTITY[32..IDENTITY.len() - 16]).unwrap();
    let duplicate = format!("{{\"family\":\"rowvane\",{}", &text[1..]);
    assert!(
        decode_metadata(
            &envelope_raw(duplicate.as_bytes(), b"RVNIDENT"),
            MetadataKind::Identity
        )
        .is_err()
    );
}

#[test]
fn manifest_paths_identity_hash_and_start_cut_must_match_all_referenced_metadata() {
    let mut initial = InitialMetadata::new(id()).unwrap();
    let MetadataRecord::Manifest(manifest) = &mut initial.manifest else {
        panic!("manifest")
    };
    manifest.checkpoint.file = "../../foreign.bin".into();
    assert!(encode_metadata(&initial.manifest).is_err());
    let mut initial = InitialMetadata::new(id()).unwrap();
    let MetadataRecord::Manifest(manifest) = &mut initial.manifest else {
        panic!("manifest")
    };
    manifest.checkpoint.sha256 = "0".repeat(64);
    assert!(validate_metadata_set(&initial).is_err());
    let mut initial = InitialMetadata::new(id()).unwrap();
    let MetadataRecord::WalHeader(wal) = &mut initial.wal_header else {
        panic!("WAL")
    };
    wal.instance_id = Id::new("22222222-2222-4222-8222-222222222222").unwrap();
    assert!(validate_metadata_set(&initial).is_err());
    let mut initial = InitialMetadata::new(id()).unwrap();
    let MetadataRecord::Manifest(manifest) = &mut initial.manifest else {
        panic!("manifest")
    };
    manifest.wal.first_commit = rowvane_core::durable::DecimalU64::new(2);
    assert!(encode_metadata(&initial.manifest).is_err());
}
