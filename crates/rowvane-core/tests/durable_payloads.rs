use rowvane_core::{
    DataType, Value, canonical,
    durable::{
        CatalogDefinition, DecimalU64, Id, Transition, decode_transition, encode_transition,
        request_bytes, request_sha256,
    },
    journal::{Frame, RecordKind},
};
use serde_json::{Value as Json, json};
const DATA: &[u8] = include_bytes!("fixtures/durable/data-v1.json");
const TABLE: &[u8] = include_bytes!("fixtures/durable/table-v1.json");
fn frame(payload: Vec<u8>, kind: RecordKind, commit: u64) -> Frame {
    Frame {
        kind,
        instance: [1; 16],
        generation: 1,
        commit,
        previous_commit: commit - 1,
        payload,
    }
}
fn data(payload: Json) -> Frame {
    frame(
        serde_json::to_vec(&payload).unwrap(),
        RecordKind::DataBatch,
        4,
    )
}
fn bad(payload: Json) -> String {
    decode_transition(&data(payload))
        .expect_err("invalid durable payload accepted")
        .code
}
fn parsed(bytes: &[u8]) -> Json {
    serde_json::from_slice(bytes).unwrap()
}

#[test]
fn future_payload_or_semantics_is_reported_before_interpreting_future_tags() {
    for (version, code) in [
        ("payload_version", "UNSUPPORTED_PAYLOAD_VERSION"),
        ("semantic_version", "UNSUPPORTED_SEMANTICS"),
    ] {
        let mut value = parsed(DATA);
        value[version] = json!("2");
        value["kind"] = json!("future_transition");
        assert_eq!(bad(value), code);
    }
}
fn rehash(value: &mut Json) {
    use sha2::{Digest, Sha256};
    value["request_sha256"] = json!(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&value["request"]).unwrap())
    ));
}

#[test]
fn independent_catalog_producer_and_data_goldens_round_trip_exactly() {
    for (payload, kind, commit) in [
        (TABLE, RecordKind::Catalog, 1),
        (
            include_bytes!("fixtures/durable/producer-v1.json").as_slice(),
            RecordKind::ProducerRegistration,
            2,
        ),
        (
            include_bytes!("fixtures/durable/view-v1.json").as_slice(),
            RecordKind::Catalog,
            3,
        ),
        (DATA, RecordKind::DataBatch, 4),
        (
            include_bytes!("fixtures/durable/data-null-v1.json").as_slice(),
            RecordKind::DataBatch,
            4,
        ),
    ] {
        let transition = decode_transition(&frame(payload.to_vec(), kind, commit)).unwrap();
        assert_eq!(encode_transition(&transition).unwrap(), payload);
        assert_eq!(transition.commit(), commit);
        assert_eq!(transition.kind(), kind);
    }
    let Transition::Catalog(catalog) =
        decode_transition(&frame(TABLE.to_vec(), RecordKind::Catalog, 1)).unwrap()
    else {
        panic!("catalog kind")
    };
    let CatalogDefinition::Table(definition) = catalog.definition else {
        panic!("table definition")
    };
    let schema = definition.schema().unwrap();
    assert_eq!(schema.primary_key(), 0);
    assert_eq!(schema.columns()[1].data_type, DataType::Text);
    assert_eq!(
        definition.columns[0].column_id.as_str(),
        "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    );
    let Transition::DataBatch(batch) =
        decode_transition(&frame(DATA.to_vec(), RecordKind::DataBatch, 4)).unwrap()
    else {
        panic!("batch kind")
    };
    assert_eq!(
        request_sha256(&batch.request).unwrap(),
        "4ea567c0cdac8b3325e229cb385ebad80da9da504ce7c4a927893399ae1656fd"
    );
    assert_eq!(request_bytes(&batch.request).unwrap(),br#"{"expected_commit":null,"operations":[{"op":"insert","row":[{"type":"int64","value":"7"},{"type":"text","value":"A"}],"table_id":"11111111-1111-4111-8111-111111111111"}]}"#);
    let Transition::DataBatch(batch) = decode_transition(&frame(
        include_bytes!("fixtures/durable/data-null-v1.json").to_vec(),
        RecordKind::DataBatch,
        4,
    ))
    .unwrap() else {
        panic!("batch kind")
    };
    assert!(batch.changes[0].before.is_none());
    assert_eq!(
        batch.changes[0].after.as_ref().unwrap()[1],
        Value::Text(None)
    );
}

#[test]
fn wire_ids_and_u64_counters_have_one_exact_spelling() {
    for value in [0, u64::MAX] {
        let wire = format!("\"{value}\"");
        let counter: DecimalU64 = serde_json::from_str(&wire).unwrap();
        assert_eq!(counter.get(), value);
        assert_eq!(serde_json::to_string(&counter).unwrap(), wire);
    }
    for bad in [
        "0",
        "1",
        "\"01\"",
        "\"-1\"",
        "\"-0\"",
        "\"+1\"",
        "\" 1\"",
        "\"1e2\"",
        "\"18446744073709551616\"",
    ] {
        assert!(serde_json::from_str::<DecimalU64>(bad).is_err(), "{bad}");
    }
    assert_eq!(
        Id::new("11111111-1111-4111-8111-111111111111")
            .unwrap()
            .as_str(),
        "11111111-1111-4111-8111-111111111111"
    );
    for id in [
        "not-an-id",
        "AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA",
        "11111111-1111-1111-8111-111111111111",
        "11111111-1111-4111-7111-111111111111",
    ] {
        assert!(Id::new(id).is_err());
    }
}

#[test]
fn changed_digest_kind_receipt_versions_and_noncanonical_json_fail_closed() {
    let mut value = parsed(DATA);
    value["request_sha256"] = json!("0".repeat(64));
    assert_eq!(bad(value), "REQUEST_HASH_MISMATCH");
    let wrong = frame(DATA.to_vec(), RecordKind::Catalog, 4);
    assert_eq!(
        decode_transition(&wrong).unwrap_err().code,
        "DURABLE_KIND_MISMATCH"
    );
    let wrong = frame(DATA.to_vec(), RecordKind::DataBatch, 5);
    assert_eq!(
        decode_transition(&wrong).unwrap_err().code,
        "DURABLE_COMMIT_MISMATCH"
    );
    for key in ["payload_version", "semantic_version"] {
        let mut value = parsed(DATA);
        value[key] = json!("2");
        assert!(bad(value).starts_with("UNSUPPORTED_"));
    }
    let mut padded = DATA.to_vec();
    padded.push(b'\n');
    assert_eq!(
        decode_transition(&frame(padded, RecordKind::DataBatch, 4))
            .unwrap_err()
            .code,
        "NONCANONICAL_PAYLOAD"
    );
    let duplicate = br#"{"kind":"data_batch","kind":"catalog"}"#.to_vec();
    assert!(decode_transition(&frame(duplicate, RecordKind::DataBatch, 4)).is_err());
}

#[test]
fn missing_unknown_fields_and_numeric_coercions_cannot_enter_durable_state() {
    for path in ["top", "request", "change", "receipt", "typed"] {
        let mut value = parsed(DATA);
        let object = match path {
            "top" => &mut value,
            "request" => &mut value["request"],
            "change" => &mut value["changes"][0],
            "receipt" => &mut value["receipt"],
            _ => &mut value["request"]["operations"][0]["row"][0],
        };
        object["unexpected"] = json!(true);
        assert!(bad(value).starts_with("INVALID_"), "{path}");
    }
    for (object, key) in [
        ("request", "expected_commit"),
        ("change", "before"),
        ("change", "after"),
    ] {
        let mut value = parsed(DATA);
        let object = if object == "request" {
            &mut value["request"]
        } else {
            &mut value["changes"][0]
        };
        object.as_object_mut().unwrap().remove(key);
        assert!(bad(value).starts_with("INVALID_"), "missing {key}");
    }
    let mut value = parsed(DATA);
    value["sequence"] = json!(1);
    assert!(bad(value).starts_with("INVALID_"));
    let mut value = parsed(DATA);
    value["sequence"] = json!("0");
    assert_eq!(bad(value), "INVALID_SEQUENCE");
}

#[test]
fn normalized_changes_require_unique_sorted_keys_and_real_effects() {
    for mode in ["none", "equal", "duplicate", "wrong_count", "null_key"] {
        let mut value = parsed(DATA);
        match mode {
            "none" => value["changes"][0]["after"] = Json::Null,
            "equal" => value["changes"][0]["before"] = value["changes"][0]["after"].clone(),
            "duplicate" => {
                let change = value["changes"][0].clone();
                value["changes"].as_array_mut().unwrap().push(change);
                value["receipt"]["changed_key_count"] = json!("2");
                let mut retry = value["request"]["operations"][0].clone();
                retry["op"] = json!("upsert");
                value["request"]["operations"]
                    .as_array_mut()
                    .unwrap()
                    .push(retry);
                value["receipt"]["operation_count"] = json!("2");
                rehash(&mut value);
            }
            "wrong_count" => value["receipt"]["changed_key_count"] = json!("0"),
            _ => value["changes"][0]["key"]["value"] = Json::Null,
        }
        assert!(bad(value).starts_with("INVALID_"), "{mode}");
    }
    let mut value = parsed(DATA);
    let mut lower = value["changes"][0].clone();
    lower["key"]["value"] = json!("2");
    value["changes"].as_array_mut().unwrap().push(lower);
    value["receipt"]["changed_key_count"] = json!("2");
    let mut operation = value["request"]["operations"][0].clone();
    operation["row"][0]["value"] = json!("2");
    value["changes"][1]["after"] = operation["row"].clone();
    value["request"]["operations"]
        .as_array_mut()
        .unwrap()
        .push(operation);
    value["receipt"]["operation_count"] = json!("2");
    rehash(&mut value);
    assert!(bad(value).starts_with("INVALID_"));
}

#[test]
fn table_definitions_validate_stable_column_identity_and_primary_key_contract() {
    assert!(decode_transition(&frame(TABLE.to_vec(), RecordKind::Catalog, 1)).is_ok());
    let mut nonfirst = parsed(TABLE);
    nonfirst["definition"]["primary_key_column_id"] = json!("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb");
    nonfirst["definition"]["columns"][1]["nullable"] = json!(false);
    let Transition::Catalog(catalog) = decode_transition(&frame(
        serde_json::to_vec(&nonfirst).unwrap(),
        RecordKind::Catalog,
        1,
    ))
    .unwrap() else {
        panic!("catalog kind")
    };
    let CatalogDefinition::Table(table) = catalog.definition else {
        panic!("table definition")
    };
    assert_eq!(table.schema().unwrap().primary_key(), 1);
    for mode in [
        "missing_key",
        "duplicate_id",
        "duplicate_name",
        "nullable_key",
        "int128",
    ] {
        let mut value = parsed(TABLE);
        match mode {
            "missing_key" => {
                value["definition"]["primary_key_column_id"] =
                    json!("cccccccc-cccc-4ccc-8ccc-cccccccccccc")
            }
            "duplicate_id" => {
                value["definition"]["columns"][1]["column_id"] =
                    value["definition"]["columns"][0]["column_id"].clone()
            }
            "duplicate_name" => value["definition"]["columns"][1]["name"] = json!("id"),
            "nullable_key" => value["definition"]["columns"][0]["nullable"] = json!(true),
            _ => value["definition"]["columns"][1]["type"] = json!("int128"),
        }
        assert!(
            decode_transition(&frame(
                serde_json::to_vec(&value).unwrap(),
                RecordKind::Catalog,
                1
            ))
            .is_err(),
            "{mode}"
        );
    }
}

#[test]
fn normalized_payload_larger_than_request_limit_round_trips_under_format_limits() {
    let mut value = parsed(DATA);
    let mut operations = Vec::new();
    let mut changes = Vec::new();
    for key in 1..=40 {
        let row = json!([{"type":"int64","value":key.to_string()},{"type":"text","value":"x".repeat(16_384)}]);
        let old = json!([{"type":"int64","value":key.to_string()},{"type":"text","value":"y".repeat(16_384)}]);
        operations.push(
            json!({"op":"upsert","table_id":"11111111-1111-4111-8111-111111111111","row":row}),
        );
        changes.push(json!({"table_id":"11111111-1111-4111-8111-111111111111","key":{"type":"int64","value":key.to_string()},"before":old,"after":row}));
    }
    value["request"]["operations"] = json!(operations);
    value["changes"] = json!(changes);
    value["receipt"]["operation_count"] = json!("40");
    value["receipt"]["changed_key_count"] = json!("40");
    // Hash input independently with SHA256 and serde_json's sorted map writer.
    use sha2::{Digest, Sha256};
    let request = serde_json::to_vec(&value["request"]).unwrap();
    assert!(request.len() < 1_048_576);
    value["request_sha256"] = json!(format!("{:x}", Sha256::digest(request)));
    let payload = serde_json::to_vec(&value).unwrap();
    assert!(payload.len() > 1_048_576);
    assert!(canonical::parse_json(std::str::from_utf8(&payload).unwrap()).is_err());
    let transition = decode_transition(&frame(payload.clone(), RecordKind::DataBatch, 4)).unwrap();
    assert_eq!(encode_transition(&transition).unwrap(), payload);
}

const BUILD_VIEW: &[u8] = include_bytes!("fixtures/durable/view-build-v2.json");
const REPLACE_VIEW: &[u8] = include_bytes!("fixtures/durable/view-replace-v2.json");

#[test]
fn version_two_view_operations_match_independent_payload_goldens() {
    for (wire, cut, generation) in [(BUILD_VIEW, 7, 1), (REPLACE_VIEW, 9, 2)] {
        let framed = frame(wire.to_vec(), RecordKind::Catalog, cut);
        let decoded = decode_transition(&framed).unwrap();
        assert_eq!(decoded.kind(), RecordKind::Catalog);
        assert_eq!(decoded.commit(), cut);
        assert_eq!(encode_transition(&decoded).unwrap(), wire);
        let Transition::ViewLifecycle(payload) = decoded else {
            panic!("view lifecycle kind");
        };
        assert_eq!(payload.receipt.generation.get(), generation);
        assert_eq!(
            payload.receipt.view_id.as_str(),
            "25252525-2525-4525-a525-252525252525"
        );
    }
}

#[test]
fn view_operations_bind_version_identity_cut_digest_and_generation() {
    let replace = parsed(REPLACE_VIEW);
    let check = |value: Json, kind: RecordKind, cut| {
        decode_transition(&frame(serde_json::to_vec(&value).unwrap(), kind, cut))
            .unwrap_err()
            .code
    };
    for (field, value, code) in [
        ("payload_version", json!("1"), "UNSUPPORTED_PAYLOAD_VERSION"),
        ("semantic_version", json!("1"), "UNSUPPORTED_SEMANTICS"),
        (
            "request_sha256",
            json!("f".repeat(64)),
            "REQUEST_HASH_MISMATCH",
        ),
    ] {
        let mut altered = replace.clone();
        altered[field] = value;
        assert_eq!(check(altered, RecordKind::Catalog, 9), code);
    }
    for (section, field, value, should_rehash) in [
        (
            "receipt",
            "operation_id",
            json!("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"),
            false,
        ),
        (
            "receipt",
            "view_id",
            json!("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"),
            false,
        ),
        ("receipt", "generation", json!("3"), false),
        (
            "request",
            "expected_generation",
            json!("18446744073709551615"),
            true,
        ),
        ("request", "expected_commit", json!("7"), true),
        ("definition", "sql", json!("SELECT id FROM facts"), false),
    ] {
        let mut altered = replace.clone();
        altered[section][field] = value;
        if should_rehash {
            rehash(&mut altered);
        }
        assert_eq!(
            check(altered, RecordKind::Catalog, 9),
            "INVALID_DURABLE_PAYLOAD",
            "{section}.{field}"
        );
    }
    let mut build = parsed(BUILD_VIEW);
    build["definition"]["name"] = json!("different");
    assert_eq!(
        check(build, RecordKind::Catalog, 7),
        "INVALID_DURABLE_PAYLOAD"
    );
    assert_eq!(
        check(replace.clone(), RecordKind::DataBatch, 9),
        "DURABLE_KIND_MISMATCH"
    );
    assert_eq!(
        check(replace, RecordKind::Catalog, 10),
        "DURABLE_COMMIT_MISMATCH"
    );
}
