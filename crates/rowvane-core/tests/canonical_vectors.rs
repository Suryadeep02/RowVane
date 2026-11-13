use rowvane_core::{
    Value,
    canonical::{encode, fingerprint, parse_json, row_bytes},
};
use serde_json::json;

#[test]
fn canonical_objects_sort_recursively_and_preserve_array_order() {
    let input = parse_json(r#"{"z":[{"b":false,"a":"é\n"},null],"a":2}"#).unwrap();
    assert_eq!(
        encode(&input).unwrap(),
        b"{\"a\":2,\"z\":[{\"a\":\"\xc3\xa9\\n\",\"b\":false},null]}"
    );
    assert_ne!(
        encode(&json!([1, 2])).unwrap(),
        encode(&json!([2, 1])).unwrap()
    );
}

#[test]
fn known_sha256_vector_and_equivalent_request_objects_match() {
    assert_eq!(
        fingerprint(&json!({})).unwrap(),
        "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
    );
    let a =
        parse_json(r#"{"operations":[{"op":"delete","key":"1"}],"expected_commit":null}"#).unwrap();
    let b = parse_json(
        r#" { "expected_commit": null, "operations": [ {"key":"1", "op":"delete"} ] } "#,
    )
    .unwrap();
    assert_eq!(fingerprint(&a).unwrap(), fingerprint(&b).unwrap());
    assert_ne!(
        fingerprint(&a).unwrap(),
        fingerprint(&json!({"operations":[],"expected_commit":null})).unwrap()
    );
}

#[test]
fn strict_parser_rejects_duplicate_fields_even_when_nested() {
    for input in [r#"{"a":1,"a":2}"#, r#"{"v":[{"x":null,"x":null}]}"#] {
        assert!(parse_json(input).is_err());
    }
    assert!(parse_json(r#"{"a":1,"A":2}"#).is_ok());
}

#[test]
fn floats_and_trailing_or_malformed_json_reject() {
    for input in [
        "1.0",
        "1e0",
        r#"{"v":0.5}"#,
        "{} {}",
        "[1,]",
        "-9223372036854775809",
    ] {
        assert!(parse_json(input).is_err(), "accepted {input}");
    }
    assert!(encode(&json!({"nested":[0.25]})).is_err());
    assert_eq!(
        encode(&parse_json("18446744073709551615").unwrap()).unwrap(),
        b"18446744073709551615"
    );
}

#[test]
fn row_identity_includes_scalar_type_and_null_tags() {
    assert_eq!(row_bytes(&[Value::Int64(Some(1)),Value::Text(None),Value::Bool(Some(false))]).unwrap(),
        br#"[{"type":"int64","value":"1"},{"type":"text","value":null},{"type":"bool","value":false}]"#);
    assert_ne!(
        row_bytes(&[Value::Int64(None)]).unwrap(),
        row_bytes(&[Value::Text(None)]).unwrap()
    );
    assert_ne!(
        row_bytes(&[Value::Text(None)]).unwrap(),
        row_bytes(&[Value::Text(Some("null".into()))]).unwrap()
    );
}

#[test]
fn json_depth_and_request_bytes_are_bounded() {
    assert!(parse_json(&format!("{}0{}", "[".repeat(33), "]".repeat(33))).is_err());
    assert!(parse_json(&format!("\"{}\"", "x".repeat(1_048_576))).is_err());
    assert_eq!(
        parse_json("[null,true,\"x\",-1]").unwrap(),
        json!([null, true, "x", -1])
    );
}
