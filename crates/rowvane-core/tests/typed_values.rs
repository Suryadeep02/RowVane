use rowvane_core::{Column, DataType, Identifier, Schema, Value};

fn col(name: &str, data_type: DataType, nullable: bool) -> Column {
    Column {
        name: Identifier::new(name, false).unwrap(),
        data_type,
        nullable,
    }
}

#[test]
fn canonical_int64_accepts_exact_boundaries_without_rounding() {
    for (text, value) in [
        ("0", 0),
        ("-1", -1),
        ("9007199254740993", 9_007_199_254_740_993),
        ("9223372036854775807", i64::MAX),
        ("-9223372036854775808", i64::MIN),
    ] {
        assert_eq!(Value::parse_int64(text).unwrap(), Value::Int64(Some(value)));
    }
}

#[test]
fn noncanonical_and_out_of_range_int64_reject() {
    for text in [
        "",
        "-0",
        "01",
        "-01",
        "+1",
        " 1",
        "1 ",
        "1.0",
        "1e3",
        "--1",
        "١",
        "9223372036854775808",
        "-9223372036854775809",
    ] {
        assert!(Value::parse_int64(text).is_err(), "accepted {text:?}");
    }
}

#[test]
fn wire_integers_are_decimal_strings_including_wide_results() {
    let fixtures = [
        (
            Value::Int64(Some(i64::MIN)),
            r#"{"type":"int64","value":"-9223372036854775808"}"#,
        ),
        (
            Value::Int128(Some(i128::MAX)),
            r#"{"type":"int128","value":"170141183460469231731687303715884105727"}"#,
        ),
        (Value::Bool(Some(true)), r#"{"type":"bool","value":true}"#),
        (
            Value::Text(Some("null".into())),
            r#"{"type":"text","value":"null"}"#,
        ),
    ];
    for (value, wire) in fixtures {
        assert_eq!(serde_json::to_string(&value).unwrap(), wire);
        assert_eq!(serde_json::from_str::<Value>(wire).unwrap(), value);
    }
}

#[test]
fn wire_rejects_coercions_unknown_fields_and_noncanonical_strings() {
    for wire in [
        r#"{"type":"int64","value":1}"#,
        r#"{"type":"int64","value":"01"}"#,
        r#"{"type":"int64","value":"-0"}"#,
        r#"{"type":"int128","value":"+1"}"#,
        r#"{"type":"bool","value":"true"}"#,
        r#"{"type":"text","value":1}"#,
        r#"{"type":"int64","value":"1","extra":false}"#,
        r#"{"type":"float","value":1}"#,
        r#"{"type":"int64"}"#,
    ] {
        assert!(
            serde_json::from_str::<Value>(wire).is_err(),
            "accepted {wire}"
        );
    }
}

#[test]
fn typed_null_preserves_its_type_and_differs_from_text() {
    for (value, ty) in [
        (Value::Int64(None), DataType::Int64),
        (Value::Int128(None), DataType::Int128),
        (Value::Text(None), DataType::Text),
        (Value::Bool(None), DataType::Bool),
    ] {
        assert!(value.is_null());
        assert_eq!(value.data_type(), ty);
        let wire = serde_json::to_string(&value).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&wire).unwrap(), value);
        assert_ne!(value, Value::Text(Some("null".into())));
    }
}

#[test]
fn utc_wire_requires_exact_microseconds_in_a_canonical_string() {
    let kind = serde_json::from_str::<DataType>(r#""timestamp_utc""#).unwrap();
    for input in [
        None,
        Some("-9223372036854775808"),
        Some("-1"),
        Some("0"),
        Some("9223372036854775807"),
    ] {
        let wire = serde_json::json!({"type":"timestamp_utc", "value":input});
        let value = serde_json::from_value::<Value>(wire.clone()).unwrap();
        assert_eq!(value.data_type(), kind);
        assert_eq!(value.is_null(), input.is_none());
        assert_eq!(serde_json::to_value(value).unwrap(), wire);
    }
    for invalid in [
        serde_json::json!(1),
        serde_json::json!("-0"),
        serde_json::json!("+1"),
        serde_json::json!("01"),
        serde_json::json!("9223372036854775808"),
        serde_json::json!("1970-01-01T00:00:00Z"),
    ] {
        assert!(
            serde_json::from_value::<Value>(
                serde_json::json!({"type":"timestamp_utc", "value":invalid})
            )
            .is_err()
        );
    }
    assert_eq!(
        Schema::new(vec![col("time", kind, false)], 0)
            .unwrap_err()
            .code,
        "INVALID_SCHEMA"
    );
}

#[test]
fn utc_text_normalizes_offsets_leap_days_and_fractional_microseconds() {
    for (text, micros) in [
        ("0001-01-01T00:00:00Z", -62_135_596_800_000_000),
        ("1969-12-31T23:59:59.999999Z", -1),
        ("1970-01-01T05:30:00.000001+05:30", 1),
        ("1969-12-31T19:00:00.000001-05:00", 1),
        ("2000-02-29T00:00:00.123Z", 951_782_400_123_000),
        ("2025-03-09T02:30:00-05:00", 1_741_505_400_000_000),
        ("2025-11-02T01:30:00-04:00", 1_762_061_400_000_000),
        ("2025-11-02T01:30:00-05:00", 1_762_065_000_000_000),
        ("9999-12-31T23:59:59.999999Z", 253_402_300_799_999_999),
    ] {
        assert_eq!(
            Value::parse_timestamp_text(text).unwrap(),
            Value::TimestampUtc(Some(micros)),
            "{text}"
        );
    }
    for text in [
        "1970-01-01T00:00:00",
        "1970-01-01T00:00:00-00:00",
        "1970-01-01T24:00:00Z",
        "2025-03-09T02:30:00",
        "1900-02-29T00:00:00Z",
        "2000-04-31T00:00:00Z",
        "2000-01-01T00:00:60Z",
        "0000-01-01T00:00:00Z",
        "2000-01-01T00:00:00.Z",
        "2000-01-01T00:00:00.0000001Z",
        "2000-01-01T00:00:00+00:60",
        "2000-01-01T00:00:00+24:00",
        "2000-01-01T00:00:00Z\n",
    ] {
        assert_eq!(
            Value::parse_timestamp_text(text).unwrap_err().code,
            "INVALID_TIMESTAMP",
            "{text}"
        );
    }
}

#[test]
fn identifier_case_folding_does_not_normalize_data_text() {
    assert_eq!(Identifier::new("Orders", false).unwrap().as_str(), "orders");
    assert_eq!(
        Identifier::new("orders", true).unwrap(),
        Identifier::new("ORDERS", false).unwrap()
    );
    assert_ne!(
        Identifier::new("Orders", true).unwrap(),
        Identifier::new("orders", false).unwrap()
    );
    assert!(Identifier::new("two words", false).is_err());
    assert!(Identifier::new("two words", true).is_ok());
    assert!(Identifier::new("", true).is_err());
    assert!(Identifier::new("a\0b", true).is_err());
    assert_ne!(
        Value::Text(Some("é".into())),
        Value::Text(Some("e\u{301}".into()))
    );
}

#[test]
fn schema_accepts_exact_nullable_cells_and_rejects_wrong_shape_or_type() {
    let schema = Schema::new(
        vec![
            col("id", DataType::Int64, false),
            col("note", DataType::Text, true),
        ],
        0,
    )
    .unwrap();
    assert!(
        schema
            .validate(&[Value::Int64(Some(1)), Value::Text(None)])
            .is_ok()
    );
    assert!(
        schema
            .validate(&[Value::Int64(None), Value::Text(None)])
            .is_err()
    );
    assert!(
        schema
            .validate(&[Value::Int64(Some(1)), Value::Int64(None)])
            .is_err()
    );
    assert!(schema.validate(&[Value::Int64(Some(1))]).is_err());
}

#[test]
fn schema_rejects_ambiguous_names_and_invalid_primary_keys() {
    assert!(Schema::new(vec![], 0).is_err());
    assert!(Schema::new(vec![col("id", DataType::Int64, false)], 1).is_err());
    assert!(Schema::new(vec![col("id", DataType::Int64, true)], 0).is_err());
    assert!(Schema::new(vec![col("id", DataType::Bool, false)], 0).is_err());
    assert!(Schema::new(vec![col("id", DataType::Int128, false)], 0).is_err());
    assert!(
        Schema::new(
            vec![
                col("ID", DataType::Int64, false),
                col("id", DataType::Text, true)
            ],
            0
        )
        .is_err()
    );
    assert!(Schema::new(vec![col("id", DataType::Text, false)], 0).is_ok());
    assert!(
        Schema::new(
            vec![
                col("id", DataType::Int64, false),
                col("result_only", DataType::Int128, true)
            ],
            0
        )
        .is_err()
    );
}

#[test]
fn text_budget_counts_utf8_bytes_and_is_checked_at_wire_and_schema_boundaries() {
    let schema = Schema::new(vec![col("id", DataType::Text, false)], 0).unwrap();
    assert!(
        schema
            .validate(&[Value::Text(Some("a".repeat(16_384)))])
            .is_ok()
    );
    assert!(
        schema
            .validate(&[Value::Text(Some("é".repeat(8_193)))])
            .is_err()
    );
    let wire = format!(r#"{{"type":"text","value":"{}"}}"#, "a".repeat(16_385));
    assert!(serde_json::from_str::<Value>(&wire).is_err());
}

#[test]
fn deserialized_schema_cannot_bypass_primary_key_validation() {
    let wire = r#"{"columns":[{"name":"id","data_type":"bool","nullable":false}],"primary_key":0}"#;
    assert!(serde_json::from_str::<Schema>(wire).is_err());
}
#[test]
fn decimals_round_trip_canonically_at_the_declared_scale() {
    use rowvane_core::Value;
    let cases = [
        r#"{"type":"decimal(5,2)","value":"-0.01"}"#,
        r#"{"type":"decimal(5,2)","value":"999.99"}"#,
        r#"{"type":"decimal(2,2)","value":"0.99"}"#,
        r#"{"type":"decimal(38,0)","value":"99999999999999999999999999999999999999"}"#,
        r#"{"type":"decimal(5,2)","value":null}"#,
    ];
    for body in cases {
        let value: Value = serde_json::from_str(body).unwrap();
        assert_eq!(serde_json::to_string(&value).unwrap(), body);
    }
    for body in [
        r#"{"type":"decimal(5,2)","value":1.25}"#,
        r#"{"type":"decimal(5,2)","value":"1.250"}"#,
        r#"{"type":"decimal(5,2)","value":"1000.00"}"#,
        r#"{"type":"decimal(5,2)","value":"-0.00"}"#,
        r#"{"type":"decimal(5,2)","value":"01.25"}"#,
        r#"{"type":"decimal(5,2)","value":"+1.25"}"#,
        r#"{"type":"decimal(5,2)","value":"1e2"}"#,
        r#"{"type":"decimal(2,3)","value":null}"#,
        r#"{"type":"decimal(38,10)","value":null}"#,
        r#"{"type":"decimal(05,2)","value":null}"#,
    ] {
        assert!(serde_json::from_str::<Value>(body).is_err(), "{body}");
    }
}
