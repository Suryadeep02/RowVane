use super::{
    Client, Workspace, decode, input_bytes, is_digest, open_private_directory, read_session,
};
use crate::{
    api::ReadCut, catalog_apply::SourceLineage, client_submit::same_live_session,
    gateway::GatewayDirectory, snapshot_export::ResultFile, transport::BODY_LIMIT,
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, SourceBatch, SourceOutcome, SourceReceipt},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

const MAX_BINDING_BYTES: usize = 4096;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    format_version: String,
    instance_id: Id,
    lineage: SourceLineage,
    published_commit: DecimalU64,
    source_id: Id,
    epoch: DecimalU64,
    partition: u32,
    offset: DecimalU64,
    request_sha256: String,
}

impl Binding {
    fn read(path: &Path) -> Result<Self> {
        let invalid = || {
            Error::new(
                "SOURCE_BATCH_BINDING_INPUT",
                "provide a version 1 binding from prepare-source-batch",
            )
        };
        let bytes = input_bytes(path, MAX_BINDING_BYTES).map_err(|_| invalid())?;
        let binding: Self = decode(&bytes).map_err(|_| invalid())?;
        if binding.format_version != "1"
            || binding.published_commit.get() == 0
            || binding.epoch.get() == 0
            || binding.offset.get() == 0
            || !binding.lineage.valid()
            || !is_digest(&binding.request_sha256)
        {
            return Err(invalid());
        }
        Ok(binding)
    }

    fn check_request(&self, request: &SourceBatch) -> Result<()> {
        if self.source_id != request.source_id
            || self.epoch != request.epoch
            || self.partition != request.partition
            || self.offset != request.offset
            || self.request_sha256 != request.fingerprint()?
        {
            return Err(binding_mismatch());
        }
        Ok(())
    }
}

struct Session {
    runtime: GatewayDirectory,
    client: Client,
    status: Workspace,
    lineage: Option<SourceLineage>,
}

#[derive(Deserialize)]
struct Status {
    #[serde(flatten)]
    workspace: Workspace,
    write_lineage: Option<SourceLineage>,
}

impl Session {
    async fn open(runtime_path: &Path) -> Result<Self> {
        let runtime = open_private_directory(runtime_path)?;
        let client = Client::new(read_session(&runtime)?)?;
        let status: Status = client.checked_get("/api/v1/status").await?;
        if !status.workspace.supports("ordered_sources") {
            return Err(Error::new(
                "SOURCE_BATCH_UNSUPPORTED",
                "the daemon does not provide ordered sources",
            ));
        }
        Ok(Self {
            runtime,
            client,
            status: status.workspace,
            lineage: status.write_lineage,
        })
    }

    fn lineage(&self) -> Result<&SourceLineage> {
        match (&self.lineage, &self.status.authority_epoch) {
            (Some(lineage @ SourceLineage::Original), None) => Ok(lineage),
            (Some(lineage @ SourceLineage::Released { authority_epoch }), Some(current))
                if current == authority_epoch =>
            {
                Ok(lineage)
            }
            _ => Err(Error::new(
                "SOURCE_BATCH_UNAVAILABLE",
                "use the original workspace or a restored workspace released for writes",
            )),
        }
    }

    async fn position(&self, request: &SourceBatch) -> Result<Position> {
        let route = format!(
            "/api/v1/sources/{}/partitions/{}",
            request.source_id.as_str(),
            request.partition,
        );
        let position: Position = self.client.checked_get_large(&route).await?;
        let retained_valid = match (&position.latest_request_sha256, &position.latest_receipt) {
            (None, None) => position.high_water.get() == 0,
            (Some(digest), Some(receipt)) => {
                is_digest(digest)
                    && valid_receipt(receipt, position.high_water, position.cut.published_commit)
            }
            _ => false,
        };
        if position.cut.instance_id != self.status.instance_id
            || position.cut.published_commit < self.status.published_commit
            || position.partition != request.partition
            || position.epoch.get() == 0
            || position.schema_version.is_some_and(|version| {
                version.get() == 0 || version > position.cut.published_commit
            })
            || !retained_valid
        {
            return Err(Error::new(
                "SOURCE_BATCH_PROTOCOL",
                "the daemon returned inconsistent source position metadata",
            ));
        }
        Ok(position)
    }

    fn verify(&self, path: &Path) -> Result<()> {
        if !same_live_session(path, &self.runtime, &self.client)? {
            return Err(Error::new(
                "WORKSPACE_CHANGED",
                "the live session changed during the source batch operation",
            ));
        }
        Ok(())
    }

    fn require_ready(&self) -> Result<()> {
        if self.status.lifecycle != "ready" {
            return Err(Error::new(
                "SOURCE_BATCH_UNAVAILABLE",
                "submitting a new source batch requires a write-ready workspace",
            ));
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct Position {
    #[serde(flatten)]
    cut: ReadCut,
    epoch: DecimalU64,
    partition: u32,
    high_water: DecimalU64,
    schema_version: Option<DecimalU64>,
    latest_request_sha256: Option<String>,
    latest_receipt: Option<SourceReceipt>,
    partition_ended: bool,
}

impl Position {
    fn match_request(&self, request: &SourceBatch, digest: &str) -> Result<Option<&SourceReceipt>> {
        if self.epoch != request.epoch {
            return Err(Error::new(
                "SOURCE_EPOCH_STALE",
                "source request uses a different epoch",
            ));
        }
        if self.high_water == request.offset {
            return self
                .latest_receipt
                .as_ref()
                .filter(|receipt| {
                    self.latest_request_sha256.as_deref() == Some(digest)
                        && receipt.outcomes.len() == request.events.len()
                })
                .map(Some)
                .ok_or_else(|| {
                    Error::new(
                        "SOURCE_OFFSET_CONFLICT",
                        "source offset already has a different request",
                    )
                });
        }
        if self.high_water > request.offset {
            return Err(Error::new(
                "SOURCE_OFFSET_EXPIRED",
                "only the latest partition receipt is retained",
            ));
        }
        if self.high_water.get().checked_add(1) != Some(request.offset.get()) {
            return Err(Error::new(
                "SOURCE_OFFSET_GAP",
                "partition offset must advance by exactly one",
            ));
        }
        if self.partition_ended {
            return Err(Error::new(
                "SOURCE_PARTITION_ENDED",
                "source partition has ended",
            ));
        }
        let version = |value: Option<DecimalU64>| value.map_or(1, DecimalU64::get);
        if version(self.schema_version) != version(request.schema_version) {
            return Err(Error::new(
                "SCHEMA_VERSION_STALE",
                "table schema version changed",
            ));
        }
        Ok(None)
    }
}

#[derive(Deserialize)]
struct Submitted {
    #[serde(flatten)]
    cut: ReadCut,
    source_id: Id,
    partition: u32,
    commit_id: DecimalU64,
    outcome: String,
    replayed_receipt: bool,
    receipt: SourceReceipt,
}

#[derive(Serialize)]
pub(crate) struct Receipt {
    #[serde(flatten)]
    cut: ReadCut,
    source_id: Id,
    epoch: DecimalU64,
    partition: u32,
    request_sha256: String,
    outcome: &'static str,
    commit_id: DecimalU64,
    replayed_receipt: bool,
    receipt: SourceReceipt,
}

pub(crate) async fn prepare_source_batch(
    runtime: &Path,
    input: &Path,
    output: &Path,
) -> Result<Binding> {
    let request = read_request(input)?;
    let request_sha256 = request.fingerprint()?;
    let session = Session::open(runtime).await?;
    let lineage = session.lineage()?.clone();
    let position = session.position(&request).await?;
    if position.match_request(&request, &request_sha256)?.is_none() {
        session.require_ready()?;
    }
    let binding = Binding {
        format_version: "1".into(),
        instance_id: position.cut.instance_id,
        lineage,
        published_commit: position.cut.published_commit,
        source_id: request.source_id,
        epoch: request.epoch,
        partition: request.partition,
        offset: request.offset,
        request_sha256,
    };
    session.verify(runtime)?;
    ResultFile::write_json_outside(output, &binding, &[&session.runtime.folder]).map_err(|_| {
        Error::new(
            "SOURCE_BATCH_DESTINATION",
            "select a new binding path outside the runtime directory",
        )
    })?;
    Ok(binding)
}

pub(crate) async fn submit_source_batch(
    runtime: &Path,
    input: &Path,
    binding: &Path,
) -> Result<Receipt> {
    let request = read_request(input)?;
    let binding = Binding::read(binding)?;
    binding.check_request(&request)?;
    let mut session = Session::open(runtime).await?;
    if binding.instance_id != session.status.instance_id
        || session.lineage.as_ref() != Some(&binding.lineage)
        || binding.published_commit > session.status.published_commit
    {
        return Err(binding_mismatch());
    }
    session.lineage()?;
    let position = session.position(&request).await?;
    session.verify(runtime)?;
    let retained = position
        .match_request(&request, &binding.request_sha256)?
        .cloned();
    let (cut, replayed_receipt, receipt) = if let Some(retained) = retained {
        (position.cut, true, retained)
    } else {
        session.require_ready()?;
        session
            .client
            .write_epoch
            .clone_from(&session.status.authority_epoch);
        let submitted: Submitted =
            session
                .client
                .submit_source_batch(&request)
                .await
                .map_err(|error| {
                    if matches!(
                        error.code.as_str(),
                        "CLIENT_NETWORK" | "CLIENT_PROTOCOL" | "OUTCOME_UNKNOWN"
                    ) {
                        outcome_unknown()
                    } else {
                        error
                    }
                })?;
        if submitted.cut.instance_id != binding.instance_id
            || submitted.source_id != request.source_id
            || submitted.partition != request.partition
            || submitted.outcome != "committed"
            || submitted.commit_id != submitted.receipt.commit
            || submitted.commit_id <= position.cut.published_commit
            || !valid_receipt(
                &submitted.receipt,
                request.offset,
                submitted.cut.published_commit,
            )
            || submitted.receipt.outcomes.len() != request.events.len()
        {
            return Err(outcome_unknown());
        }
        session.verify(runtime).map_err(|_| outcome_unknown())?;
        (submitted.cut, submitted.replayed_receipt, submitted.receipt)
    };
    Ok(Receipt {
        cut,
        source_id: request.source_id,
        epoch: request.epoch,
        partition: request.partition,
        request_sha256: binding.request_sha256,
        outcome: "committed",
        commit_id: receipt.commit,
        replayed_receipt,
        receipt,
    })
}

fn valid_receipt(receipt: &SourceReceipt, offset: DecimalU64, cut: DecimalU64) -> bool {
    let applied = receipt
        .outcomes
        .iter()
        .filter(|outcome| **outcome == SourceOutcome::Applied)
        .count();
    offset.get() > 0
        && receipt.offset == offset
        && receipt.commit >= offset
        && receipt.commit <= cut
        && !receipt.outcomes.is_empty()
        && receipt.changed_key_count.get() <= applied as u64
}

fn read_request(path: &Path) -> Result<SourceBatch> {
    let invalid = || {
        Error::new(
            "SOURCE_BATCH_INPUT",
            "provide a regular JSON file with one typed source batch",
        )
    };
    let request: SourceBatch =
        decode(&input_bytes(path, BODY_LIMIT).map_err(|_| invalid())?).map_err(|_| invalid())?;
    if request.epoch.get() == 0 || request.offset.get() == 0 || request.events.is_empty() {
        return Err(invalid());
    }
    Ok(request)
}

fn binding_mismatch() -> Error {
    Error::new(
        "SOURCE_BATCH_BINDING_MISMATCH",
        "the source request or current workspace branch differs from the saved binding",
    )
}

fn outcome_unknown() -> Error {
    Error::new(
        "SOURCE_BATCH_OUTCOME_UNKNOWN",
        "reconnect and submit the same source request and binding files",
    )
}
