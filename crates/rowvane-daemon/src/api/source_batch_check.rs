use super::{
    EngineAccess, Envelope, ReadCut, Reply, StoreLifecycle, decode, encode_reply, published_reply,
    transaction_check::{ReportObservation, ReportSelector, require_ready_cut},
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, SourceBatch, SourceBatchCheck, SourceOutcome},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub(crate) expected: ReadCut,
    pub(crate) request: SourceBatch,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) report_impact: Option<ReportSelector>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CheckState {
    WouldApply,
    AlreadyCommitted,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Observation {
    pub(crate) state: CheckState,
    pub(crate) source_id: Id,
    pub(crate) epoch: DecimalU64,
    pub(crate) partition: u32,
    pub(crate) offset: DecimalU64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) request_sha256: Option<String>,
    pub(crate) outcomes: Vec<SourceOutcome>,
    pub(crate) changed_key_count: DecimalU64,
    pub(crate) receipt_commit: Option<DecimalU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) report_impact: Option<ReportObservation>,
}

impl EngineAccess {
    pub(super) fn check_source_batch(&self, command: &Envelope) -> Result<Reply> {
        let _evaluation = self.read_evaluation.try_lock().map_err(|_| {
            Error::new(
                "SOURCE_BATCH_CHECK_BUSY",
                "another bounded evaluation is running",
            )
        })?;
        let Request {
            expected,
            request,
            report_impact,
        } = decode(&command.body)?;
        if report_impact
            .as_ref()
            .is_some_and(|report| report.generation.get() == 0)
        {
            return Err(Error::new(
                "INVALID_BODY",
                "report generation must be positive",
            ));
        }
        let (state, options) = {
            let published = self.published.read().expect("published read root");
            let (root, events) = published.as_ref().expect("initialized published read root");
            if !expected.matches(root, events.run_id()) {
                return Err(Error::new(
                    "SOURCE_BATCH_CUT_CHANGED",
                    "source batch check moved to a different cut",
                ));
            }
            match root.lifecycle {
                StoreLifecycle::Ready => {}
                StoreLifecycle::Faulted => {
                    return Err(Error::new("WRITER_FAULTED", "engine requires recovery"));
                }
                StoreLifecycle::ReconciliationRequired => {
                    return Err(Error::new(
                        "RESTORE_RECONCILIATION_REQUIRED",
                        "the restored engine requires reconciliation before writes",
                    ));
                }
            }
            if self.active.lock().expect("writer admission").is_some() {
                return Ok(super::view_building());
            }
            (Arc::clone(&root.state), root.options.clone())
        };
        let source_id = request.source_id.clone();
        let epoch = request.epoch;
        let partition = request.partition;
        let request_sha256 = request.fingerprint()?;
        let selected = report_impact.as_ref().map(ReportSelector::target);
        let (observation, summary) = options
            .check_source_batch_with_report(&state, request, selected)
            .map_err(|error| match error.code.as_str() {
                "WORK_LIMIT" | "MEMORY_LIMIT" | "GROUP_LIMIT" | "DELTA_LIMIT" => Error::new(
                    "SOURCE_BATCH_CHECK_LIMIT",
                    "source batch exceeded its check budget",
                ),
                _ => error,
            })?;
        drop(state);
        let published = report_impact
            .as_ref()
            .map(|_| self.published.read().expect("published read root"));
        if let Some(published) = &published {
            let (root, events) = published.as_ref().expect("initialized published read root");
            require_ready_cut(&expected, root, events.run_id(), "SOURCE_BATCH_CUT_CHANGED")?;
            if self.active.lock().expect("writer admission").is_some() {
                return Ok(super::view_building());
            }
        }
        let report_impact = report_impact
            .zip(summary)
            .map(|(report, summary)| ReportObservation::capture(report, summary));
        let (state, receipt) = match observation {
            SourceBatchCheck::WouldApply(receipt) => (CheckState::WouldApply, receipt),
            SourceBatchCheck::AlreadyCommitted(receipt) => (CheckState::AlreadyCommitted, receipt),
        };
        let receipt_commit = (state == CheckState::AlreadyCommitted).then_some(receipt.commit);
        Ok(encode_reply(published_reply(
            &expected.instance_id,
            expected.published_commit.get(),
            expected.run_id.as_str(),
            command.id,
            Observation {
                state,
                source_id,
                epoch,
                partition,
                offset: receipt.offset,
                request_sha256: Some(request_sha256),
                outcomes: receipt.outcomes,
                changed_key_count: receipt.changed_key_count,
                receipt_commit,
                report_impact,
            },
        )))
    }
}
