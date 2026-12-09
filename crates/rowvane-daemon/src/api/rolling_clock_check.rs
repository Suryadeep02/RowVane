use super::{
    EngineAccess, Envelope, ReadCut, Reply, decode, encode_reply, published_reply,
    transaction_check::{CheckState, ReportObservation, ReportSelector, require_ready_cut},
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, RollingClock},
    storage::RollingClockCheck,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub(crate) const CAPABILITY: &str = "rolling_clock_check";
const MOVED: &str = "ROLLING_CLOCK_CHECK_CUT_CHANGED";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub(crate) expected: ReadCut,
    pub(crate) request: RollingClock,
    pub(crate) report_impact: ReportSelector,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Observation {
    pub(crate) source_id: Id,
    pub(crate) epoch: DecimalU64,
    pub(crate) sequence: DecimalU64,
    pub(crate) request_sha256: String,
    pub(crate) state: CheckState,
    pub(crate) receipt_commit: Option<DecimalU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) report_impact: Option<ReportObservation>,
}

impl EngineAccess {
    pub(super) fn check_rolling_clock(&self, command: &Envelope) -> Result<Reply> {
        let _evaluation = self.read_evaluation.try_lock().map_err(|_| {
            Error::new(
                "ROLLING_CLOCK_CHECK_BUSY",
                "another bounded evaluation is running",
            )
        })?;
        let Request {
            expected,
            request,
            report_impact,
        } = decode(&command.body)?;
        if report_impact.generation.get() == 0 {
            return Err(Error::new(
                "INVALID_BODY",
                "report generation must be positive",
            ));
        }
        let (state, options) = {
            let published = self.published.read().expect("published read root");
            let (root, events) = published.as_ref().expect("initialized published read root");
            require_ready_cut(&expected, root, events.run_id(), MOVED)?;
            if self.active.lock().expect("writer admission").is_some() {
                return Ok(super::view_building());
            }
            (Arc::clone(&root.state), root.options.clone())
        };
        let source_id = request.source_id.clone();
        let epoch = request.epoch;
        let sequence = request.sequence;
        let request_sha256 = request.fingerprint()?;
        let observed = options
            .check_rolling_clock(&state, request, report_impact.target())
            .map_err(|error| match error.code.as_str() {
                "BATCH_LIMIT" | "WORK_LIMIT" | "MEMORY_LIMIT" | "GROUP_LIMIT" | "DELTA_LIMIT" => {
                    Error::new(
                        "ROLLING_CLOCK_CHECK_LIMIT",
                        "the clock exceeded its check budget",
                    )
                }
                _ => error,
            });
        drop(state);
        let published = self.published.read().expect("published read root");
        let (root, events) = published.as_ref().expect("initialized published read root");
        require_ready_cut(&expected, root, events.run_id(), MOVED)?;
        if self.active.lock().expect("writer admission").is_some() {
            return Ok(super::view_building());
        }
        let (state, receipt_commit, report_impact) = match observed? {
            RollingClockCheck::WouldCommit(impact) => (
                CheckState::WouldCommit,
                None,
                Some(ReportObservation::capture(report_impact, impact)),
            ),
            RollingClockCheck::AlreadyCommitted(receipt) => {
                (CheckState::AlreadyCommitted, Some(receipt.commit), None)
            }
        };
        Ok(encode_reply(published_reply(
            &expected.instance_id,
            expected.published_commit.get(),
            expected.run_id.as_str(),
            command.id,
            Observation {
                source_id,
                epoch,
                sequence,
                request_sha256,
                state,
                receipt_commit,
                report_impact,
            },
        )))
    }
}
