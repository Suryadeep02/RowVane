use super::{
    metadata::*,
    metadata_validate::{validate_record, validate_versions},
};
use crate::{Error, Result, canonical, durable::DecimalU64};
pub(super) const MAX_METADATA_PAYLOAD: usize = 1_048_576;
fn corrupt() -> Error {
    Error::new(
        "CORRUPT_METADATA",
        "metadata envelope or canonical payload is invalid",
    )
}
pub(super) fn encoded_length(header: &[u8], kind: MetadataKind) -> Result<usize> {
    if header.len() < 32 || &header[..8] != kind.magic() {
        return Err(corrupt());
    }
    if header[8..10] != 1u16.to_le_bytes() {
        return Err(Error::new(
            "UNSUPPORTED_STORAGE_FORMAT",
            "unsupported metadata envelope version",
        ));
    }
    if header[10..12] != 32u16.to_le_bytes() || header[12..16] != [0; 4] {
        return Err(corrupt());
    }
    if crc32c::crc32c(&header[..28])
        != u32::from_le_bytes(header[28..32].try_into().expect("validated header"))
    {
        return Err(corrupt());
    }
    let length = u64::from_le_bytes(header[16..24].try_into().expect("validated header"));
    if length > MAX_METADATA_PAYLOAD as u64 {
        return Err(Error::new(
            "METADATA_LIMIT",
            "metadata payload exceeds its format bound",
        ));
    }
    Ok(48 + length as usize)
}
pub fn encode_metadata(record: &MetadataRecord) -> Result<Vec<u8>> {
    validate_record(record)?;
    let json = serde_json::to_value(record).map_err(|_| corrupt())?;
    let payload = canonical::encode(&json)?;
    if payload.len() > MAX_METADATA_PAYLOAD {
        return Err(Error::new(
            "METADATA_LIMIT",
            "metadata payload exceeds its format bound",
        ));
    }
    let mut bytes = Vec::with_capacity(48 + payload.len());
    bytes.extend_from_slice(record.kind().magic());
    bytes.extend_from_slice(&1u16.to_le_bytes());
    bytes.extend_from_slice(&32u16.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
    bytes.extend_from_slice(&crc32c::crc32c(&bytes[..28]).to_le_bytes());
    bytes.extend_from_slice(&payload);
    bytes.extend_from_slice(&(payload.len() as u64 + 48).to_le_bytes());
    bytes.extend_from_slice(b"RVNMEND1");
    Ok(bytes)
}
pub fn decode_metadata(bytes: &[u8], kind: MetadataKind) -> Result<MetadataRecord> {
    let total = encoded_length(bytes, kind)?;
    if bytes.len() != total {
        return Err(corrupt());
    }
    let payload_end = total - 16;
    if crc32c::crc32c(&bytes[32..payload_end])
        != u32::from_le_bytes(bytes[24..28].try_into().expect("validated header"))
        || bytes[payload_end..payload_end + 8] != (total as u64).to_le_bytes()
        || &bytes[payload_end + 8..] != b"RVNMEND1"
    {
        return Err(corrupt());
    }
    let text = std::str::from_utf8(&bytes[32..payload_end]).map_err(|_| corrupt())?;
    let value = canonical::parse_json(text)?;
    // Check declared versions before interpreting a possibly future tagged
    // schema. A known future version is incompatible history, not corruption.
    let format: DecimalU64 =
        serde_json::from_value(value.get("format_version").cloned().ok_or_else(corrupt)?)
            .map_err(|_| corrupt())?;
    let semantic: DecimalU64 =
        serde_json::from_value(value.get("semantic_version").cloned().ok_or_else(corrupt)?)
            .map_err(|_| corrupt())?;
    if (kind == MetadataKind::Manifest && matches!(format.get(), 2..=6))
        || (kind == MetadataKind::Identity && matches!(format.get(), 2..=4))
    {
        validate_versions(1, semantic.get())?;
    } else {
        validate_versions(format.get(), semantic.get())?;
    }
    let record: MetadataRecord = serde_json::from_value(value).map_err(|_| corrupt())?;
    if record.kind() != kind {
        return Err(corrupt());
    }
    if encode_metadata(&record)? != bytes {
        return Err(corrupt());
    }
    Ok(record)
}
