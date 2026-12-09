use super::{
    EngineAccess, Envelope, ReadCut, Reply, decode, encode_reply, published_reply,
    transaction_check::{CheckState, require_ready_cut},
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, SourceControl, SourceControlProjection},
    storage::SourceControlCheck,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub(crate) const CAPABILITY: &str = "source_control_check";
pub(crate) const FINALIZE_ROUTE: &str = "/api/v1/source-controls/finalize";
const MOVED: &str = "SOURCE_CONTROL_CHECK_CUT_CHANGED";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub(crate) expected: ReadCut,
    pub(crate) request: SourceControl,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Finalization {
    pub(crate) expected: ReadCut,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub(crate) authority_epoch: Option<Id>,
    pub(crate) request: SourceControl,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Observation {
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub(crate) authority_epoch: Option<Id>,
    pub(crate) source_id: Id,
    pub(crate) epoch: DecimalU64,
    pub(crate) partition: u32,
    pub(crate) sequence: DecimalU64,
    pub(crate) expected_offset: DecimalU64,
    pub(crate) request_sha256: String,
    pub(crate) state: CheckState,
    pub(crate) receipt_commit: Option<DecimalU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) projection: Option<SourceControlProjection>,
}

impl EngineAccess {
    pub(super) fn check_source_control(&self, command: &Envelope) -> Result<Reply> {
        let _evaluation = self.read_evaluation.try_lock().map_err(|_| {
            Error::new(
                "SOURCE_CONTROL_CHECK_BUSY",
                "another bounded evaluation is running",
            )
        })?;
        let Request { expected, request } = decode(&command.body)?;
        let (state, options, authority_epoch) = {
            let published = self.published.read().expect("published read root");
            let (root, events) = published.as_ref().expect("initialized published read root");
            require_ready_cut(&expected, root, events.run_id(), MOVED)?;
            if self.active.lock().expect("writer admission").is_some() {
                return Ok(super::view_building());
            }
            (
                Arc::clone(&root.state),
                root.options.clone(),
                root.authority_epoch.clone(),
            )
        };
        let request_sha256 = request.fingerprint()?;
        let source_id = request.source_id.clone();
        let epoch = request.epoch;
        let partition = request.partition;
        let sequence = request.sequence;
        let expected_offset = request.expected_offset;
        let observed = options
            .check_source_control(&state, request)
            .map_err(|error| match error.code.as_str() {
                "BATCH_LIMIT" | "WORK_LIMIT" | "MEMORY_LIMIT" | "GROUP_LIMIT" | "DELTA_LIMIT" => {
                    Error::new(
                        "SOURCE_CONTROL_CHECK_LIMIT",
                        "the source control exceeded its check budget",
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
        let (state, receipt_commit, projection) = match observed? {
            SourceControlCheck::WouldCommit(projection) => {
                (CheckState::WouldCommit, None, Some(projection))
            }
            SourceControlCheck::AlreadyCommitted(receipt) => {
                (CheckState::AlreadyCommitted, Some(receipt.commit), None)
            }
        };
        Ok(encode_reply(published_reply(
            &expected.instance_id,
            expected.published_commit.get(),
            expected.run_id.as_str(),
            command.id,
            Observation {
                authority_epoch,
                source_id,
                epoch,
                partition,
                sequence,
                expected_offset,
                request_sha256,
                state,
                receipt_commit,
                projection,
            },
        )))
    }
}
