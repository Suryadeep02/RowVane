use rowvane_core::durable::{BuildViewRequest, ReplaceViewRequest, ViewLifecycleRequest};
use serde_json::{Value, json};

const BUILD: &str = r#"{"expected_commit":null,"name":"exact_ids","operation":"build","operation_id":"15151515-1515-4515-8515-151515151515","sql":"SELECT id FROM facts","view_id":"25252525-2525-4525-a525-252525252525"}"#;
const REPLACE: &str = r#"{"expected_commit":"9007199254740999","expected_generation":"9007199254740993","operation":"replace","operation_id":"15151515-1515-4515-8515-151515151515","sql":"SELECT COUNT(*) AS total FROM facts","view_id":"25252525-2525-4525-a525-252525252525"}"#;

fn endpoint_body(tagged: &str) -> Value {
    let mut body: Value = serde_json::from_str(tagged).unwrap();
    body.as_object_mut().unwrap().remove("operation");
    body
}

#[test]
fn lifecycle_bodies_have_independent_canonical_bytes_and_digests() {
    let build: BuildViewRequest = serde_json::from_value(endpoint_body(BUILD)).unwrap();
    assert!(build.expected_commit.is_none());
    let replace: ReplaceViewRequest = serde_json::from_value(endpoint_body(REPLACE)).unwrap();
    assert_eq!(replace.expected_generation.get(), 9_007_199_254_740_993);
    assert_eq!(
        replace.expected_commit.unwrap().get(),
        9_007_199_254_740_999
    );
    // Bytes and SHA-256 were computed independently with Python's JSON and hashlib.
    for (typed, bytes, digest) in [
        (
            ViewLifecycleRequest::Build(build),
            BUILD,
            "428d7a39842d343c1cd7698d33d42d01ee383c63e0304853dc3f2365b6e23540",
        ),
        (
            ViewLifecycleRequest::Replace(replace),
            REPLACE,
            "d743fca2529c58486cc5007eab611d3c22adc70ef54e59a19861da9269f24b40",
        ),
    ] {
        assert_eq!(
            serde_json::from_str::<ViewLifecycleRequest>(bytes).unwrap(),
            typed
        );
        assert_eq!(typed.canonical_bytes().unwrap(), bytes.as_bytes());
        assert_eq!(typed.fingerprint().unwrap(), digest);
    }
}

#[test]
fn strict_lifecycle_bodies_refuse_missing_fields_and_mixed_operations() {
    let replace = endpoint_body(REPLACE);
    for (field, invalid) in [
        ("expected_generation", json!("0")),
        ("expected_generation", json!("01")),
        ("expected_generation", json!(1)),
        ("expected_generation", Value::Null),
        ("expected_commit", json!(9007199254740999_u64)),
        ("operation_id", json!("not-a-uuid")),
        ("name", json!("forbidden here")),
    ] {
        let mut altered = replace.clone();
        altered[field] = invalid;
        assert!(
            serde_json::from_value::<ReplaceViewRequest>(altered).is_err(),
            "{field}"
        );
    }
    let build = endpoint_body(BUILD);
    let mut missing_cut = build.clone();
    missing_cut
        .as_object_mut()
        .unwrap()
        .remove("expected_commit");
    assert!(serde_json::from_value::<BuildViewRequest>(missing_cut).is_err());
    let mut missing_cut = replace.clone();
    missing_cut
        .as_object_mut()
        .unwrap()
        .remove("expected_commit");
    assert!(serde_json::from_value::<ReplaceViewRequest>(missing_cut).is_err());
    let mut mixed = build;
    mixed["expected_generation"] = json!("1");
    assert!(serde_json::from_value::<BuildViewRequest>(mixed).is_err());
    let mut tagged: Value = serde_json::from_str(REPLACE).unwrap();
    tagged["operation"] = json!("build");
    assert!(serde_json::from_value::<ViewLifecycleRequest>(tagged).is_err());
}
