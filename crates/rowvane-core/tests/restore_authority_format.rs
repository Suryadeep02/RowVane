use rowvane_core::storage::*;
#[test]
fn restore_manifest4_matches_independent_bytes_and_rejects_damage_or_nested_authority() {
    let bytes = include_bytes!("fixtures/backup/MANIFEST-restore-v4.bin");
    let record = decode_metadata(bytes, MetadataKind::Manifest).unwrap();
    assert_eq!(encode_metadata(&record).unwrap(), bytes);
    for n in 0..bytes.len() {
        assert!(
            decode_metadata(&bytes[..n], MetadataKind::Manifest).is_err(),
            "cut{n}"
        );
        let mut bad = bytes.to_vec();
        bad[n] ^= 1;
        assert!(
            decode_metadata(&bad, MetadataKind::Manifest).is_err(),
            "damage{n}"
        );
    }
    let MetadataRecord::ManifestV4(mut payload) = record.clone() else {
        panic!("guarded authority")
    };
    payload.source_manifest = Box::new(record);
    assert!(encode_metadata(&MetadataRecord::ManifestV4(payload)).is_err());
}
