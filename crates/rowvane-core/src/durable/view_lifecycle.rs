use super::{
    DecimalU64, Id, ViewDefinition,
    codec::{canonical_request_bytes, canonical_request_sha256},
    payload::required_option,
};
use crate::{Error, Identifier, Result};
use serde::{Deserialize, Deserializer, Serialize};

pub(super) const VERSION: &str = "2";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildViewRequest {
    pub operation_id: Id,
    pub view_id: Id,
    pub name: Identifier,
    pub sql: String,
    #[serde(deserialize_with = "required_option")]
    pub expected_commit: Option<DecimalU64>,
}

fn positive_generation<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<DecimalU64, D::Error> {
    let generation = DecimalU64::deserialize(deserializer)?;
    if generation.get() == 0 {
        return Err(serde::de::Error::custom("view generation starts at one"));
    }
    Ok(generation)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplaceViewRequest {
    pub operation_id: Id,
    pub view_id: Id,
    #[serde(deserialize_with = "positive_generation")]
    pub expected_generation: DecimalU64,
    pub sql: String,
    #[serde(deserialize_with = "required_option")]
    pub expected_commit: Option<DecimalU64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewLifecycleRequest {
    Build(BuildViewRequest),
    Replace(ReplaceViewRequest),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewLifecycleReceipt {
    pub operation_id: Id,
    pub view_id: Id,
    pub commit: DecimalU64,
    pub generation: DecimalU64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewLifecyclePayload {
    pub payload_version: String,
    pub semantic_version: String,
    pub request: ViewLifecycleRequest,
    pub request_sha256: String,
    pub definition: ViewDefinition,
    pub receipt: ViewLifecycleReceipt,
}

impl ViewLifecycleRequest {
    pub fn canonical_bytes(&self) -> Result<Vec<u8>> {
        self.validate()?;
        canonical_request_bytes(self)
    }

    pub fn fingerprint(&self) -> Result<String> {
        self.validate()?;
        canonical_request_sha256(self)
    }

    pub(super) fn validate(&self) -> Result<()> {
        let sql = match self {
            Self::Build(request) if request.name.as_str().len() <= 16_384 => &request.sql,
            Self::Replace(request) if request.expected_generation.get() > 0 => &request.sql,
            _ => return Err(invalid_request()),
        };
        if sql.is_empty() || sql.len() > 32_768 {
            return Err(invalid_request());
        }
        Ok(())
    }
}

fn invalid_request() -> Error {
    Error::new("INVALID_DURABLE_PAYLOAD", "invalid view lifecycle request")
}
