use super::{Client, Workspace, decode, input_bytes, open_private_directory, read_session};
use crate::{
    api::{
        ReadCut,
        source_batch_check::{CheckState, Observation, Request},
    },
    client_submit::same_live_session,
    transport::BODY_LIMIT,
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, SourceBatch, SourceOutcome},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Deserialize, Serialize)]
pub(crate) struct Report {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    #[serde(flatten)]
    observation: Observation,
}

pub(crate) async fn check_source_batch(runtime_path: &Path, input: &Path) -> Result<Report> {
    let invalid_input = || {
        Error::new(
            "SOURCE_BATCH_CHECK_INPUT",
            "provide a regular JSON file with one typed source batch",
        )
    };
    let request: SourceBatch =
        decode(&input_bytes(input, BODY_LIMIT).map_err(|_| invalid_input())?)
            .map_err(|_| invalid_input())?;
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Workspace = client.checked_get("/api/v1/status").await?;
    if !status.supports("source_batch_check") {
        return Err(Error::new(
            "SOURCE_BATCH_CHECK_UNSUPPORTED",
            "the workspace does not provide source batch checks",
        ));
    }
    let expected = ReadCut {
        instance_id: status.instance_id,
        run_id: client.run_id.clone(),
        published_commit: status.published_commit,
    };
    let request = Request {
        expected,
        request,
        report_impact: None,
    };
    let report: Report = client
        .checked_post("/api/v1/source-batches/check", &request)
        .await?;
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "SOURCE_BATCH_CUT_CHANGED",
            "the session changed during the source batch check",
        ));
    }
    report.check(&request)?;
    Ok(report)
}

impl Report {
    fn check(&self, input: &Request) -> Result<()> {
        let batch = &input.request;
        let expected = &input.expected;
        let result = &self.observation;
        let valid_receipt = match result.state {
            CheckState::WouldApply => result.receipt_commit.is_none(),
            CheckState::AlreadyCommitted => result
                .receipt_commit
                .is_some_and(|commit| commit.get() > 0 && commit <= self.published_commit),
        };
        let applied = result
            .outcomes
            .iter()
            .filter(|outcome| **outcome == SourceOutcome::Applied)
            .count();
        if self.instance_id != expected.instance_id
            || self.run_id != expected.run_id
            || self.published_commit != expected.published_commit
            || result.source_id != batch.source_id
            || result.epoch != batch.epoch
            || result.partition != batch.partition
            || result.offset != batch.offset
            || result
                .request_sha256
                .as_ref()
                .is_some_and(|observed| batch.fingerprint().as_ref() != Ok(observed))
            || result.outcomes.len() != batch.events.len()
            || result.changed_key_count.get() > applied as u64
            || !valid_receipt
            || result.report_impact.is_some()
        {
            return Err(Error::new(
                "SOURCE_BATCH_CHECK_MISMATCH",
                "the daemon returned inconsistent source batch check metadata",
            ));
        }
        Ok(())
    }
}
