use super::{
    EngineAccess, Envelope, GroupOrigin, PublishedRead, ReadCut, Reply, SlotTransactionInput,
    StoreLifecycle, TransactionInput, decode, encode_reply, published_reply,
};
use rowvane_core::{
    Error, Result,
    database::ReportImpactTarget,
    durable::{DecimalU64, Id, ProducerSlotKey},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub(crate) const CAPABILITY: &str = "transaction_check";
pub(crate) const SLOT_CAPABILITY: &str = "producer_slot_transaction_check";
pub(crate) const REPORT_CAPABILITY: &str = "transaction_report_impact";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckRequest {
    expected: ReadCut,
    request: CheckInput,
    report_impact: Option<ReportSelector>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReportSelector {
    pub(crate) view_id: Id,
    pub(crate) generation: DecimalU64,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum CheckInput {
    Direct(TransactionInput),
    Managed(SlotTransactionInput),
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) key: Option<ProducerSlotKey>,
    pub(crate) sequence: DecimalU64,
    pub(crate) request_sha256: String,
    pub(crate) state: CheckState,
    pub(crate) operation_count: DecimalU64,
    pub(crate) changed_key_count: DecimalU64,
    pub(crate) receipt_commit: Option<DecimalU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) report_impact: Option<ReportObservation>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReportObservation {
    pub(crate) view_id: Id,
    pub(crate) generation: DecimalU64,
    pub(crate) changed_distinct_rows: DecimalU64,
    pub(crate) added_multiplicity: String,
    pub(crate) removed_multiplicity: String,
}

impl Observation {
    pub(crate) fn matches_report(&self, requested: Option<&ReportSelector>) -> bool {
        let Some(requested) = requested else {
            return self.report_impact.is_none();
        };
        let Some(report) = &self.report_impact else {
            return false;
        };
        let counts = crate::bag_prefix::count(&report.added_multiplicity)
            .zip(crate::bag_prefix::count(&report.removed_multiplicity));
        report.view_id == requested.view_id
            && report.generation == requested.generation
            && counts.is_some_and(|(added, removed)| {
                let changed = u128::from(report.changed_distinct_rows.get());
                let total = added.saturating_add(removed);
                changed <= total && (changed == 0) == (total == 0)
            })
    }
}

impl EngineAccess {
    pub(super) fn check_transaction(&self, command: &Envelope) -> Result<Reply> {
        let _evaluation = self.read_evaluation.try_lock().map_err(|_| {
            Error::new(
                "TRANSACTION_CHECK_BUSY",
                "another bounded evaluation is running",
            )
        })?;
        let CheckRequest {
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
        let (origin, sequence, request) = match request {
            CheckInput::Direct(input) => {
                let (producer, sequence, request) = input.into_parts();
                (GroupOrigin::Producer(producer), sequence, request)
            }
            CheckInput::Managed(input) => {
                let (key, sequence, request) = input.into_parts();
                (GroupOrigin::Slot(key), sequence, request)
            }
        };
        let (state, options) = {
            let published = self.published.read().expect("published read root");
            let (root, events) = published.as_ref().expect("initialized published read root");
            require_cut(&expected, root, events.run_id())?;
            if self.active.lock().expect("writer admission").is_some() {
                return Ok(super::view_building());
            }
            (Arc::clone(&root.state), root.options.clone())
        };
        let report = report_impact.as_ref().map(|report| ReportImpactTarget {
            view_id: report.view_id.as_str(),
            generation: report.generation.get(),
        });
        let observation = options
            .check_transaction_for(&state, &origin, sequence.get(), request, report)
            .and_then(|checked| {
                let (producer, key) = match origin {
                    GroupOrigin::Producer(producer) => (producer, None),
                    GroupOrigin::Slot(key) => (state.slot_producer(key)?.clone(), Some(key)),
                };
                Ok((producer, key, checked))
            })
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
        let (producer_id, key, observation) = observation?;
        let receipt = observation.receipt;
        let report_impact = report_impact
            .zip(observation.report_impact)
            .map(|(report, impact)| ReportObservation {
                view_id: report.view_id,
                generation: report.generation,
                changed_distinct_rows: DecimalU64::new(impact.changed_distinct_rows),
                added_multiplicity: impact.added_multiplicity.to_string(),
                removed_multiplicity: impact.removed_multiplicity.to_string(),
            });
        Ok(encode_reply(published_reply(
            &expected.instance_id,
            expected.published_commit.get(),
            expected.run_id.as_str(),
            command.id,
            Observation {
                producer_id,
                key,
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
                report_impact,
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
