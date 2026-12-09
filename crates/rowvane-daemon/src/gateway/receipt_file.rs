use super::Receipt;
use crate::{
    api::{ReadCut, decode},
    client_submit::{
        Client, input_bytes, is_digest, open_private_directory, read_session, same_live_session,
    },
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, StableReceipt},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

const MAX_RECEIPT_FILE_BYTES: usize = 4096;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ReceiptFile {
    format_version: String,
    instance_id: Id,
    #[serde(deserialize_with = "required_authority")]
    authority_epoch: Option<Id>,
    gateway_producer_id: Id,
    slot: DecimalU64,
    generation: DecimalU64,
    sequence: DecimalU64,
    submission_id: Id,
    sha256: String,
    engine_sequence: DecimalU64,
    receipt: StableReceipt,
}

impl ReceiptFile {
    fn valid(&self) -> bool {
        self.format_version == "1"
            && (1..=u64::from(u32::MAX)).contains(&self.slot.get())
            && self.generation.get() > 0
            && self.sequence.get() > 0
            && self.engine_sequence.get() > 0
            && is_digest(&self.sha256)
            && self.receipt.commit.get() > 0
            && self.receipt.changed_key_count <= self.receipt.operation_count
    }
}

fn required_authority<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Id>, D::Error> {
    Option::deserialize(deserializer)
}

#[derive(Deserialize)]
struct GatewayAuthority {
    producer_id: Id,
}

#[derive(Deserialize)]
struct Status {
    #[serde(flatten)]
    cut: ReadCut,
    api_major: u16,
    lifecycle: String,
    authority_epoch: Option<Id>,
    delivery_gateway: Option<GatewayAuthority>,
}

#[derive(Serialize)]
struct Lookup<'a> {
    generation: DecimalU64,
    sequence: DecimalU64,
    submission_id: &'a Id,
    sha256: &'a str,
}

#[derive(Deserialize)]
struct Observation {
    #[serde(flatten)]
    cut: ReadCut,
    request_id: DecimalU64,
    slot: DecimalU64,
    generation: DecimalU64,
    sequence: DecimalU64,
    submission_id: Id,
    sha256: String,
    state: String,
    engine_sequence: Option<DecimalU64>,
    receipt: Option<Receipt>,
}

#[derive(Serialize)]
pub(crate) struct Report {
    #[serde(flatten)]
    cut: ReadCut,
    delivery_state: String,
    delivery: ReceiptFile,
}

fn invalid() -> Error {
    Error::new(
        "GATEWAY_RECEIPT_INPUT",
        "provide a valid committed gateway receipt file",
    )
}

fn mismatch() -> Error {
    Error::new(
        "GATEWAY_RECEIPT_MISMATCH",
        "the receipt does not match a retained delivery at this workspace authority",
    )
}

pub(crate) async fn check(runtime_path: &Path, receipt_path: &Path) -> Result<Report> {
    let bytes = input_bytes(receipt_path, MAX_RECEIPT_FILE_BYTES).map_err(|_| invalid())?;
    let delivery: ReceiptFile = decode(&bytes).map_err(|_| invalid())?;
    if !delivery.valid() {
        return Err(invalid());
    }
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1
        || !matches!(status.lifecycle.as_str(), "ready" | "faulted")
        || status.cut.instance_id != delivery.instance_id
        || status.cut.published_commit < delivery.receipt.commit
        || status.authority_epoch != delivery.authority_epoch
        || status
            .delivery_gateway
            .as_ref()
            .map(|gateway| &gateway.producer_id)
            != Some(&delivery.gateway_producer_id)
    {
        return Err(mismatch());
    }
    let lookup = Lookup {
        generation: delivery.generation,
        sequence: delivery.sequence,
        submission_id: &delivery.submission_id,
        sha256: &delivery.sha256,
    };
    let result = client
        .checked_post_bounded::<Observation>(
            &format!("/api/v1/clients/{}/lookup", delivery.slot.get()),
            &lookup,
            MAX_RECEIPT_FILE_BYTES,
        )
        .await;
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "GATEWAY_RECEIPT_SESSION_CHANGED",
            "the live session changed during gateway receipt verification",
        ));
    }
    let observed = result.map_err(|error| match error.code.as_str() {
        "CLIENT_SLOT_VACANT"
        | "CLIENT_GENERATION_STALE"
        | "CLIENT_SEQUENCE_STALE"
        | "CLIENT_SEQUENCE_GAP"
        | "GATEWAY_IDEMPOTENCY_CONFLICT" => mismatch(),
        _ => error,
    })?;
    if observed.cut.instance_id != status.cut.instance_id
        || observed.cut.run_id != status.cut.run_id
        || observed.cut.published_commit < status.cut.published_commit
        || observed.request_id.get() == 0
        || !matches!(observed.state.as_str(), "engine_committed" | "acknowledged")
        || observed.slot != delivery.slot
        || observed.generation != delivery.generation
        || observed.sequence != delivery.sequence
        || observed.submission_id != delivery.submission_id
        || observed.sha256 != delivery.sha256
        || observed.engine_sequence != Some(delivery.engine_sequence)
        || !matches!(&observed.receipt, Some(Receipt::Committed(receipt)) if receipt == &delivery.receipt)
    {
        return Err(mismatch());
    }
    Ok(Report {
        cut: observed.cut,
        delivery_state: observed.state,
        delivery,
    })
}
