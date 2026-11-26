use rowvane_core::storage::*;
const GOLDEN: &[u8] = include_bytes!("fixtures/checkpoint/manifest-v2.bin");
fn envelope(value: &serde_json::Value) -> Vec<u8> {
    let payload = serde_json::to_vec(value).unwrap();
    let mut bytes = GOLDEN[..32].to_vec();
    bytes[16..24].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    bytes[24..28].copy_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..28]);
    bytes[28..32].copy_from_slice(&crc.to_le_bytes());
    bytes.extend_from_slice(&payload);
    bytes.extend_from_slice(&(payload.len() as u64 + 48).to_le_bytes());
    bytes.extend_from_slice(b"RVNMEND1");
    bytes
}
fn value() -> serde_json::Value {
    serde_json::from_slice(&GOLDEN[32..GOLDEN.len() - 16]).unwrap()
}
#[test]
fn manifest_payload_two_matches_independent_golden_and_keeps_previous_generation() {
    let record = decode_metadata(GOLDEN, MetadataKind::Manifest).unwrap();
    assert_eq!(encode_metadata(&record).unwrap(), GOLDEN);
    let MetadataRecord::ManifestV2(manifest) = record else {
        panic!("expected manifest2");
    };
    assert_eq!(manifest.checkpoint.commit.get(), 4);
    assert_eq!(
        manifest.checkpoint.sha256,
        "251e7c64b6448a8b530b2633f94abbe46f594015b38a1c49296441e7db03b139"
    );
    assert_eq!(manifest.wal.first_commit.get(), 5);
    let previous = manifest.previous.unwrap();
    assert_eq!(previous.checkpoint.commit.get(), 0);
    assert_eq!(previous.wal.generation.get(), 1);
    assert!(!manifest.exhausted);
}
#[test]
fn manifest_two_requires_nullable_previous_and_checks_versions_paths_cuts_and_exhaustion() {
    for variant in 0..10 {
        let mut value = value();
        match variant {
            0 => {
                value.as_object_mut().unwrap().remove("previous");
            }
            1 => value["exhausted"] = serde_json::json!(true),
            2 => value["previous"]["checkpoint"] = value["checkpoint"].clone(),
            3 => value["previous"]["wal"] = value["wal"].clone(),
            4 => value["wal"]["first_commit"] = serde_json::json!("6"),
            5 => value["checkpoint"]["file"] = serde_json::json!("../foreign"),
            6 => value["previous"]["checkpoint"]["sha256"] = serde_json::json!("BAD"),
            7 => value["format_version"] = serde_json::json!("3"),
            8 => value["semantic_version"] = serde_json::json!("2"),
            _ => value["format_version"] = serde_json::json!("1"),
        }
        let error = decode_metadata(&envelope(&value), MetadataKind::Manifest).unwrap_err();
        if variant == 7 {
            assert_eq!(error.code, "UNSUPPORTED_STORAGE_FORMAT");
        } else if variant == 8 {
            assert_eq!(error.code, "UNSUPPORTED_SEMANTICS");
        }
    }
    let mut value = value();
    value["previous"] = serde_json::Value::Null;
    decode_metadata(&envelope(&value), MetadataKind::Manifest).unwrap();
}
