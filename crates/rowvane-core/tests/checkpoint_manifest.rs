use rowvane_core::storage::*;
mod checkpoint_support;
mod storage_support;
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
#[test]
fn manifest_three_seals_exact_owned_validated_history_and_matches_independent_bytes() {
    use checkpoint_support::*;
    use rowvane_core::durable::*;
    let snapshot = fixture().snapshot_state().unwrap();
    let disk = storage_support::ModelFs::new();
    let mut store =
        EngineStore::initialize_with_fs(disk.clone(), id(INSTANCE), StoreOptions::default())
            .unwrap();
    let Transition::Catalog(table) = &snapshot.catalog[0] else {
        panic!()
    };
    let CatalogDefinition::Table(definition) = &table.definition else {
        panic!()
    };
    assert!(matches!(
        store.create_table(table.catalog_id.clone(), definition.clone()),
        CommitOutcome::Committed(_)
    ));
    let producer = &snapshot.producers[0];
    assert!(matches!(
        store.register_producer(
            producer.producer_id.clone(),
            producer.registration.definition.clone()
        ),
        CommitOutcome::Committed(_)
    ));
    let Transition::Catalog(view) = &snapshot.catalog[1] else {
        panic!()
    };
    let CatalogDefinition::View(definition) = &view.definition else {
        panic!()
    };
    assert!(matches!(
        store.register_view(
            view.catalog_id.clone(),
            definition.name.clone(),
            definition.sql.clone()
        ),
        CommitOutcome::Committed(_)
    ));
    let request = serde_json::from_str(producer.latest_request_json.as_ref().unwrap()).unwrap();
    assert!(matches!(
        store.submit(&producer.producer_id, 1, request),
        CommitOutcome::Committed(_)
    ));
    assert_eq!(
        disk.files()[&StorageFile::Wal(1).relative()],
        include_bytes!("fixtures/checkpoint/sealed-wal-v1.bin")
    );
    assert!(matches!(
        store.checkpoint(),
        CheckpointOutcome::Completed(_)
    ));
    let golden = include_bytes!("fixtures/checkpoint/manifest-v3.bin");
    assert_eq!(&disk.files()["MANIFEST"], golden);
    let record = decode_metadata(golden, MetadataKind::Manifest).unwrap();
    assert_eq!(encode_metadata(&record).unwrap(), golden);
    let MetadataRecord::ManifestV3(manifest) = record else {
        panic!()
    };
    let seal = manifest.previous.unwrap().wal_seal;
    assert_eq!(seal.end_commit.get(), 4);
    assert_eq!(
        seal.bytes.get(),
        include_bytes!("fixtures/checkpoint/sealed-wal-v1.bin").len() as u64
    );
}
#[test]
fn manifest_three_requires_and_validates_the_complete_seal_and_preserves_old_tags() {
    let golden = include_bytes!("fixtures/checkpoint/manifest-v3.bin");
    let original: serde_json::Value =
        serde_json::from_slice(&golden[32..golden.len() - 16]).unwrap();
    for variant in 0..9 {
        let mut v = original.clone();
        match variant {
            0 => {
                v.as_object_mut().unwrap().remove("previous");
            }
            1 => {
                v["previous"].as_object_mut().unwrap().remove("wal_seal");
            }
            2 => v["previous"]["wal_seal"]["bytes"] = serde_json::json!("0"),
            3 => v["previous"]["wal_seal"]["end_commit"] = serde_json::json!("3"),
            4 => v["previous"]["wal_seal"]["sha256"] = serde_json::json!("A".repeat(64)),
            5 => {
                v["previous"]["wal_seal"]
                    .as_object_mut()
                    .unwrap()
                    .remove("sha256");
            }
            6 => v["format_version"] = serde_json::json!("2"),
            7 => v["semantic_version"] = serde_json::json!("2"),
            _ => v["format_version"] = serde_json::json!("4"),
        }
        assert!(
            decode_metadata(&envelope(&v), MetadataKind::Manifest).is_err(),
            "variant={variant}"
        );
    }
    let mut nullable = original;
    nullable["previous"] = serde_json::Value::Null;
    decode_metadata(&envelope(&nullable), MetadataKind::Manifest).unwrap();
}
