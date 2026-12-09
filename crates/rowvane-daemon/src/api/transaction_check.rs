use super::{
    EngineAccess, Envelope, PublishedRead, ReadCut, Reply, StoreLifecycle, TransactionInput,
    decode, encode_reply, published_reply,
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub(crate) const CAPABILITY: &str = "transaction_check";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckRequest {
    expected: ReadCut,
    request: TransactionInput,
}

#[derive(Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CheckState {
    WouldCommit,
    AlreadyCommitted,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Observation {
    pub(crate) producer_id: Id,
    pub(crate) sequence: DecimalU64,
    pub(crate) request_sha256: String,
    pub(crate) state: CheckState,
    pub(crate) operation_count: DecimalU64,
    pub(crate) changed_key_count: DecimalU64,
    pub(crate) receipt_commit: Option<DecimalU64>,
}

impl EngineAccess {
    pub(super) fn check_transaction(&self, command: &Envelope) -> Result<Reply> {
        let _evaluation = self.read_evaluation.try_lock().map_err(|_| {
            Error::new(
                "TRANSACTION_CHECK_BUSY",
                "another bounded evaluation is running",
            )
        })?;
        let CheckRequest { expected, request } = decode(&command.body)?;
        let (producer_id, sequence, request) = request.into_parts();
        let (state, options) = {
            let published = self.published.read().expect("published read root");
            let (root, events) = published.as_ref().expect("initialized published read root");
            require_cut(&expected, root, events.run_id())?;
            if self.active.lock().expect("writer admission").is_some() {
                return Ok(super::view_building());
            }
            (Arc::clone(&root.state), root.options.clone())
        };
        let observation = options
            .check_transaction(&state, &producer_id, sequence.get(), request)
            .map_err(|error| match error.code.as_str() {
                "BATCH_LIMIT" | "WORK_LIMIT" | "MEMORY_LIMIT" | "GROUP_LIMIT" | "DELTA_LIMIT" => {
                    Error::new(
                        "TRANSACTION_CHECK_LIMIT",
                        "transaction exceeded the check budget",
                    )
                }
                _ => error,
            });
        drop(state);

        let published = self.published.read().expect("published read root");
        let (root, events) = published.as_ref().expect("initialized published read root");
        require_cut(&expected, root, events.run_id())?;
        if self.active.lock().expect("writer admission").is_some() {
            return Ok(super::view_building());
        }
        let observation = observation?;
        let receipt = observation.receipt;
        Ok(encode_reply(published_reply(
            &expected.instance_id,
            expected.published_commit.get(),
            expected.run_id.as_str(),
            command.id,
            Observation {
                producer_id,
                sequence,
                request_sha256: observation.request_sha256,
                state: if observation.already_committed {
                    CheckState::AlreadyCommitted
                } else {
                    CheckState::WouldCommit
                },
                operation_count: receipt.operation_count,
                changed_key_count: receipt.changed_key_count,
                receipt_commit: observation.already_committed.then_some(receipt.commit),
            },
        )))
    }
}

fn require_cut(expected: &ReadCut, root: &PublishedRead, run: &str) -> Result<()> {
    if !expected.matches(root, run) {
        return Err(Error::new(
            "TRANSACTION_CHECK_CUT_CHANGED",
            "transaction check moved to a different cut",
        ));
    }
    match root.lifecycle {
        StoreLifecycle::Ready => Ok(()),
        StoreLifecycle::Faulted => Err(Error::new("WRITER_FAULTED", "engine requires recovery")),
        StoreLifecycle::ReconciliationRequired => Err(Error::new(
            "RESTORE_RECONCILIATION_REQUIRED",
            "the restored engine requires reconciliation before writes",
        )),
    }
}
