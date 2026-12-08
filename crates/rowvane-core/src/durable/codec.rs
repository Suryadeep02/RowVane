use super::{Request, Transition, producer_slot, view_lifecycle};
use crate::{Error, Result, canonical, journal::Frame};
use serde::Serialize;
use sha2::{Digest, Sha256};
pub fn request_bytes(request: &Request) -> Result<Vec<u8>> {
    canonical_request_bytes(request)
}
pub(super) fn canonical_request_bytes(request: &impl Serialize) -> Result<Vec<u8>> {
    let value = serde_json::to_value(request)
        .map_err(|_| Error::new("INVALID_DURABLE_PAYLOAD", "invalid typed request"))?;
    canonical::encode_journal(&value)
}
pub fn request_sha256(request: &Request) -> Result<String> {
    canonical_request_sha256(request)
}
pub(super) fn canonical_request_sha256(request: &impl Serialize) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(canonical_request_bytes(request)?)
    ))
}
pub fn encode_transition(transition: &Transition) -> Result<Vec<u8>> {
    encode_transition_limited(transition, crate::journal::MAX_FRAME_BYTES - 96, u64::MAX)
}
pub(crate) fn encode_transition_limited(
    transition: &Transition,
    byte_limit: usize,
    memory_limit: u64,
) -> Result<Vec<u8>> {
    canonical::metrics::serialized(transition, byte_limit, memory_limit)?;
    transition.validate()?;
    let value = serde_json::to_value(transition).map_err(|_| {
        Error::new(
            "INVALID_DURABLE_PAYLOAD",
            "cannot encode durable transition",
        )
    })?;
    canonical::encode_journal(&value)
}
pub fn decode_transition(frame: &Frame) -> Result<Transition> {
    decode_transition_limited(frame, u64::MAX)
}
pub(crate) fn catalog_payload_version(
    value: &serde_json::Value,
    legacy: &'static str,
) -> &'static str {
    if value.get("kind").and_then(serde_json::Value::as_str) == Some("schema_migration") {
        super::migration::VERSION
    } else if matches!(
        value.get("kind").and_then(serde_json::Value::as_str),
        Some("catalog" | "view_lifecycle")
    ) {
        use super::payload::{
            DECIMAL_CATALOG_VERSION, TIMESTAMP_CATALOG_VERSION, WINDOW_CATALOG_VERSION,
        };
        match value
            .get("payload_version")
            .and_then(serde_json::Value::as_str)
        {
            Some(DECIMAL_CATALOG_VERSION) => DECIMAL_CATALOG_VERSION,
            Some(TIMESTAMP_CATALOG_VERSION) => TIMESTAMP_CATALOG_VERSION,
            Some(WINDOW_CATALOG_VERSION) => WINDOW_CATALOG_VERSION,
            Some(super::rolling_clock::VERSION) => super::rolling_clock::VERSION,
            _ => legacy,
        }
    } else {
        legacy
    }
}
pub(crate) fn decode_transition_limited(frame: &Frame, memory_limit: u64) -> Result<Transition> {
    canonical::metrics::input(&frame.payload, memory_limit)?;
    let text = std::str::from_utf8(&frame.payload)
        .map_err(|_| Error::new("INVALID_DURABLE_PAYLOAD", "durable payload is not UTF-8"))?;
    let value = canonical::parse_journal(text)?;
    // Report the compatibility boundary before interpreting a version's fields.
    let supported_version = match value.get("kind").and_then(serde_json::Value::as_str) {
        Some("view_lifecycle") => view_lifecycle::VERSION,
        Some("producer_slot") => producer_slot::VERSION,
        Some("source_registration" | "source_control")
            if value
                .get("payload_version")
                .and_then(serde_json::Value::as_str)
                == Some(super::WINDOW_RETENTION_VERSION) =>
        {
            super::WINDOW_RETENTION_VERSION
        }
        Some("source_batch")
            if value
                .get("payload_version")
                .and_then(serde_json::Value::as_str)
                == Some(super::migration::VERSION) =>
        {
            super::migration::VERSION
        }
        Some("source_registration" | "source_batch") => super::source::VERSION,
        Some("source_control") => super::source_control::VERSION,
        Some("rolling_clock") => super::rolling_clock::VERSION,
        Some("data_batch")
            if value
                .get("payload_version")
                .and_then(serde_json::Value::as_str)
                == Some(super::migration::VERSION) =>
        {
            super::migration::VERSION
        }
        Some("data_batch") if value.get("slot").is_some_and(|slot| !slot.is_null()) => {
            producer_slot::VERSION
        }
        _ => "1",
    };
    let supported_version = catalog_payload_version(&value, supported_version);
    for (key, code) in [
        ("payload_version", "UNSUPPORTED_PAYLOAD_VERSION"),
        ("semantic_version", "UNSUPPORTED_SEMANTICS"),
    ] {
        if value
            .get(key)
            .and_then(serde_json::Value::as_str)
            .is_some_and(|version| version != supported_version)
        {
            return Err(Error::new(
                code,
                "unsupported durable version; preserve history and use a compatible reader",
            ));
        }
    }
    let transition: Transition = serde_json::from_value(value).map_err(|_| {
        Error::new(
            "INVALID_DURABLE_PAYLOAD",
            "durable payload fields or types are invalid",
        )
    })?;
    if transition.kind() != frame.kind {
        return Err(Error::new(
            "DURABLE_KIND_MISMATCH",
            "header and payload kinds differ",
        ));
    }
    if transition.commit() != frame.commit {
        return Err(Error::new(
            "DURABLE_COMMIT_MISMATCH",
            "header and stable receipt commits differ",
        ));
    }
    if encode_transition(&transition)? != frame.payload {
        return Err(Error::new(
            "NONCANONICAL_PAYLOAD",
            "durable payload differs from its canonical encoding",
        ));
    }
    Ok(transition)
}
