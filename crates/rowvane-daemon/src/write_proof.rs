use crate::{
    api::ReadCut,
    catalog_apply::SourceLineage,
    client_submit::{
        Client, input_bytes, is_digest, open_private_directory, read_session, same_live_session,
    },
};
use rowvane_core::{
    Error, Result, canonical,
    durable::{DecimalU64, DurableState, Id, MAX_PRODUCERS, ProducerSlotKey, StableReceipt},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;

pub(crate) const CAPABILITY: &str = "write_receipt_export";
pub(crate) const CHECK_ROUTE: &str = "/api/v1/write-proofs/check";
pub(crate) const MAX_PROOF_BYTES: usize = 4096;

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WriteProof {
    pub(crate) format_version: String,
    pub(crate) instance_id: Id,
    #[serde(deserialize_with = "crate::watch_view::deserialize_lineage")]
    pub(crate) lineage: SourceLineage,
    pub(crate) published_commit: DecimalU64,
    pub(crate) producer_id: Id,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) key: Option<ProducerSlotKey>,
    pub(crate) sequence: DecimalU64,
    pub(crate) request_sha256: String,
    pub(crate) receipt: StableReceipt,
}

impl WriteProof {
    pub(crate) fn read(path: &Path) -> Result<Self> {
        let bytes = input_bytes(path, MAX_PROOF_BYTES).map_err(|_| invalid())?;
        Self::parse(&bytes)
    }

    pub(crate) fn parse(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > MAX_PROOF_BYTES {
            return Err(invalid());
        }
        let text = std::str::from_utf8(bytes).map_err(|_| invalid())?;
        let json = canonical::parse_json(text).map_err(|_| invalid())?;
        let proof = Self::decode_document(json)?;
        proof.validate()?;
        Ok(proof)
    }

    pub(crate) fn decode_document(mut raw: Value) -> Result<Self> {
        // Direct proofs historically allowed an explicit null key. Normal
        // writer output omits it; every other field retains its wire shape.
        if let Some(fields) = raw.as_object_mut()
            && fields.get("key") == Some(&Value::Null)
        {
            fields.remove("key");
        }
        let proof: Self = serde_json::from_value(raw.clone()).map_err(|_| invalid())?;
        if serde_json::to_value(&proof).ok().as_ref() != Some(&raw) {
            return Err(invalid());
        }
        Ok(proof)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.format_version != "1"
            || !self.lineage.valid()
            || self.sequence.get() == 0
            || !is_digest(&self.request_sha256)
            || self.receipt.commit.get() == 0
            || self.receipt.commit > self.published_commit
            || self.receipt.changed_key_count > self.receipt.operation_count
            || self.key.is_some_and(|key| {
                key.slot == 0 || usize::from(key.slot) > MAX_PRODUCERS || key.generation.get() == 0
            })
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) fn verify(
        &self,
        instance_id: &Id,
        lineage: &SourceLineage,
        state: &DurableState,
    ) -> Result<()> {
        self.validate()?;
        if &self.instance_id != instance_id
            || &self.lineage != lineage
            || self.published_commit.get() > state.commit()
        {
            return Err(mismatch());
        }
        let producer = match self.key {
            Some(key) => {
                if state.slot_producer(key).map_err(|_| mismatch())? != &self.producer_id {
                    return Err(mismatch());
                }
                state.producer_status_in_slot(key)
            }
            None => state.producer_status(&self.producer_id),
        }
        .map_err(|_| mismatch())?;
        if producer.high_water_sequence != self.sequence.get()
            || producer.latest_request_sha256.as_ref() != Some(&self.request_sha256)
            || producer.latest_receipt.as_ref() != Some(&self.receipt)
        {
            return Err(mismatch());
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct Status {
    #[serde(flatten)]
    cut: ReadCut,
    api_major: u16,
    capabilities: Vec<String>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct CheckReport {
    #[serde(flatten)]
    cut: ReadCut,
    state: String,
    proof: WriteProof,
}

pub(crate) async fn check(runtime_path: &Path, path: &Path) -> Result<CheckReport> {
    let proof = WriteProof::read(path)?;
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1 {
        return Err(unsupported());
    }
    require_support(&status.capabilities)?;
    if proof.instance_id != status.cut.instance_id
        || proof.published_commit > status.cut.published_commit
    {
        return Err(mismatch());
    }
    let checked: CheckReport = client.checked_post(CHECK_ROUTE, &proof).await?;
    if checked.cut.instance_id != status.cut.instance_id
        || checked.cut.run_id != client.run_id
        || checked.cut.published_commit < status.cut.published_commit
        || checked.state != "retained"
        || checked.proof != proof
    {
        return Err(mismatch());
    }
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed during write proof verification",
        ));
    }
    Ok(checked)
}

fn invalid() -> Error {
    Error::new(
        "WRITE_PROOF_INPUT",
        "provide a valid version 1 proof from prepare-write-proof",
    )
}

pub(crate) fn mismatch() -> Error {
    Error::new(
        "WRITE_PROOF_MISMATCH",
        "the exact write receipt is no longer retained on this workspace branch",
    )
}

pub(crate) fn unsupported() -> Error {
    Error::new(
        "WRITE_PROOF_UNSUPPORTED",
        "the running daemon cannot guard exports with direct write receipts",
    )
}

pub(crate) fn require_support(capabilities: &[String]) -> Result<()> {
    if capabilities.iter().any(|name| name == CAPABILITY) {
        Ok(())
    } else {
        Err(unsupported())
    }
}
