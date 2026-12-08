use super::{
    CommitReceipt, DecimalU64, DurablePreparation, DurableReceipt, DurableState, Id, Transition,
    codec::canonical_request_sha256, source::RegisteredSource, state::EngineCandidate,
};
use crate::{Error, Result, Value};
use serde::{Deserialize, Serialize, Serializer};
use std::{collections::BTreeMap, sync::Arc};

pub(super) const VERSION: &str = "6";
pub(super) const CONTROL_BYTES: u64 = 608;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum SourceControlAction {
    AdvanceWatermark { watermark: Value },
    EndPartition,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceControl {
    pub source_id: Id,
    pub epoch: DecimalU64,
    pub partition: u32,
    pub sequence: DecimalU64,
    pub expected_offset: DecimalU64,
    pub action: SourceControlAction,
}

impl SourceControl {
    pub fn fingerprint(&self) -> Result<String> {
        canonical_request_sha256(self)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct SourceClock {
    #[serde(serialize_with = "serialize_watermark")]
    pub watermark: Option<i64>,
    pub complete: bool,
}

fn serialize_watermark<S: Serializer>(
    watermark: &Option<i64>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    watermark
        .map(|micros| Value::TimestampUtc(Some(micros)))
        .serialize(serializer)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceControlPayload {
    pub payload_version: String,
    pub semantic_version: String,
    pub request: SourceControl,
    pub request_sha256: String,
    #[serde(deserialize_with = "super::payload::required_option")]
    pub partition_watermark: Option<Value>,
    pub receipt: CommitReceipt,
}

pub(super) type SourceControls = BTreeMap<u32, Arc<SourceControlPayload>>;

impl SourceControlPayload {
    pub(super) fn ended(&self) -> bool {
        self.request.action == SourceControlAction::EndPartition
    }

    pub(super) fn watermark(&self) -> Option<i64> {
        match self.partition_watermark {
            Some(Value::TimestampUtc(micros)) => micros,
            _ => None,
        }
    }

    pub(super) fn validate(&self) -> Result<()> {
        super::validate::versions(&self.payload_version, &self.semantic_version, VERSION)?;
        if self.request.epoch.get() == 0
            || self.request.sequence.get() == 0
            || self.receipt.commit.get() == 0
        {
            return Err(invalid());
        }
        match &self.request.action {
            SourceControlAction::AdvanceWatermark {
                watermark: Value::TimestampUtc(Some(micros)),
            } if self.watermark() == Some(*micros) => {}
            SourceControlAction::EndPartition
                if self.request.sequence.get() == 1 && self.partition_watermark.is_none() => {}
            SourceControlAction::EndPartition
                if self.request.sequence.get() > 1 && self.watermark().is_some() => {}
            _ => return Err(invalid()),
        }
        super::validate::request_digest(&self.request_sha256, || self.request.fingerprint())
    }
}

fn invalid() -> Error {
    Error::new("INVALID_DURABLE_PAYLOAD", "invalid source control record")
}

pub(super) fn fingerprint_workspace(request: &SourceControl, staged_limit: u64) -> Result<u64> {
    crate::canonical::metrics::serialized(
        request,
        crate::journal::MAX_FRAME_BYTES - 96,
        staged_limit,
    )
    .map(|size| size.working_bytes())
}

impl RegisteredSource {
    pub(super) fn clock(&self) -> SourceClock {
        let mut active_min: Option<i64> = None;
        let mut last_max: Option<i64> = None;
        let mut complete = true;
        for partition in 0..self.registration.definition.partitions {
            let control = self.controls.get(&partition);
            let watermark = control.and_then(|control| control.watermark());
            let Some(watermark) = watermark else {
                if control.is_some_and(|control| control.ended()) {
                    continue;
                }
                return SourceClock {
                    watermark: None,
                    complete: false,
                };
            };
            last_max = Some(last_max.map_or(watermark, |max| max.max(watermark)));
            if control.is_some_and(|control| !control.ended()) {
                active_min = Some(active_min.map_or(watermark, |min| min.min(watermark)));
                complete = false;
            }
        }
        SourceClock {
            watermark: if complete { last_max } else { active_min },
            complete,
        }
    }
}

impl DurableState {
    pub fn source_clock(&self, id: &Id) -> Result<SourceClock> {
        Ok(self.get_source(id)?.clock())
    }

    pub(crate) fn prepare_source_control(
        &self,
        request: SourceControl,
        recovery: bool,
    ) -> Result<DurablePreparation> {
        let source = self.get_source(&request.source_id)?;
        if request.epoch != source.registration.epoch {
            return Err(Error::new(
                "SOURCE_EPOCH_STALE",
                "source control uses a different epoch",
            ));
        }
        let offset = source
            .position(request.partition)?
            .map_or(0, |latest| latest.receipt.offset.get());
        let previous = source.controls.get(&request.partition);
        let sequence = request.sequence.get();
        let last = previous.map_or(0, |prior| prior.request.sequence.get());
        if let Some(prior) = previous.filter(|_| sequence == last) {
            return if prior.request == request {
                Ok(DurablePreparation::Existing(DurableReceipt::SourceControl(
                    prior.receipt.clone(),
                )))
            } else {
                Err(Error::new(
                    "SOURCE_CONTROL_CONFLICT",
                    "control sequence already has a different request",
                ))
            };
        }
        if sequence <= last {
            return Err(Error::new(
                "SOURCE_CONTROL_EXPIRED",
                "only the latest partition control receipt is retained",
            ));
        }
        if last.checked_add(1) != Some(sequence) {
            return Err(Error::new(
                "SOURCE_CONTROL_GAP",
                "control sequence must advance by exactly one",
            ));
        }
        if previous.is_some_and(|prior| prior.ended()) {
            return Err(Error::new(
                "SOURCE_PARTITION_ENDED",
                "source partition has ended",
            ));
        }
        if offset != request.expected_offset.get() {
            return Err(Error::new(
                "SOURCE_OFFSET_CONFLICT",
                "source data offset changed before the control",
            ));
        }
        let previous_watermark = previous.and_then(|control| control.watermark());
        let watermark = match request.action {
            SourceControlAction::AdvanceWatermark {
                watermark: Value::TimestampUtc(Some(micros)),
            } => {
                if previous_watermark.is_some_and(|prior| micros < prior) {
                    return Err(Error::new(
                        "WATERMARK_REGRESSION",
                        "partition watermark cannot move backwards",
                    ));
                }
                Some(micros)
            }
            SourceControlAction::AdvanceWatermark { .. } => {
                return Err(Error::new(
                    "INVALID_WATERMARK",
                    "watermark must be a non-null UTC timestamp",
                ));
            }
            SourceControlAction::EndPartition => previous_watermark,
        };
        let mut budget = self.budget(recovery)?;
        budget
            .charge((self.sources.len() + source.positions.len() + source.controls.len()) as u64)?;
        budget.reserve_bytes(
            (self.sources.len() as u64 * 128)
                + (source.controls.len() as u64 * 96)
                + (source.positions.len() as u64 * 32)
                + 2 * CONTROL_BYTES,
        )?;
        let available = budget
            .limits
            .max_staged_bytes
            .saturating_sub(budget.staged_bytes());
        budget.reserve_bytes(fingerprint_workspace(&request, available)?)?;
        let id = request.source_id.clone();
        let partition = request.partition;
        let commit = self
            .commit()
            .checked_add(1)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "commit counter exhausted"))?;
        let payload = SourceControlPayload {
            payload_version: VERSION.into(),
            semantic_version: VERSION.into(),
            request_sha256: request.fingerprint()?,
            request,
            partition_watermark: watermark.map(|micros| Value::TimestampUtc(Some(micros))),
            receipt: CommitReceipt {
                commit: DecimalU64::new(commit),
            },
        };
        let transition = Arc::new(Transition::SourceControl(Box::new(payload.clone())));
        let mut next = source.clone();
        if Arc::make_mut(&mut next.controls)
            .insert(partition, Arc::new(payload))
            .is_none()
        {
            next.estimated_bytes = next.estimated_bytes.saturating_add(CONTROL_BYTES);
        }
        let candidate = self.database.prepare_source_watermark(
            source.registration.definition.table_id.as_str(),
            next.clock().watermark,
            &self.core_limits(&budget, recovery),
            recovery,
        )?;
        budget.reserve_bytes(candidate.receipt().staged_bytes_estimate)?;
        budget.charge(candidate.receipt().work_units)?;
        let mut sources = self.sources.as_ref().clone();
        sources.insert(id, Arc::new(next));
        self.finish_with_metadata(
            EngineCandidate::Data(candidate),
            transition,
            self.catalog.clone(),
            self.producers.clone(),
            (self.slots.clone(), Arc::new(sources)),
            budget,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        DataType, Identifier,
        durable::{SourceDefinition, SourceMode, StoredColumn, TableDefinition},
        limits::Limits,
    };

    #[test]
    fn control_fingerprint_workspace_is_reserved_at_admission() {
        let table = Id::new("55552222-0000-4000-8000-000000000001").unwrap();
        let key = Id::new("55552222-0000-4000-8000-000000000002").unwrap();
        let source = Id::new("55552222-0000-4000-8000-000000000003").unwrap();
        let mut state = DurableState::new(Limits::default());
        let DurablePreparation::Pending(table_definition) = state
            .prepare_table(
                table.clone(),
                TableDefinition {
                    name: Identifier::new("events", false).unwrap(),
                    primary_key_column_id: key.clone(),
                    columns: vec![StoredColumn {
                        column_id: key,
                        name: Identifier::new("id", false).unwrap(),
                        data_type: DataType::Int64,
                        nullable: false,
                    }],
                },
            )
            .unwrap()
        else {
            panic!("expected new table");
        };
        state.publish(*table_definition).unwrap();
        let DurablePreparation::Pending(registration) = state
            .prepare_source_registration(
                source.clone(),
                SourceDefinition {
                    table_id: table,
                    partitions: 1,
                    mode: SourceMode::Versioned,
                },
                false,
            )
            .unwrap()
        else {
            panic!("expected new source");
        };
        state.publish(*registration).unwrap();
        let request = |micros| SourceControl {
            source_id: source.clone(),
            epoch: DecimalU64::new(1),
            partition: 0,
            sequence: DecimalU64::new(1),
            expected_offset: DecimalU64::new(0),
            action: SourceControlAction::AdvanceWatermark {
                watermark: Value::TimestampUtc(Some(micros)),
            },
        };
        let DurablePreparation::Pending(small) =
            state.prepare_source_control(request(0), false).unwrap()
        else {
            panic!("expected new control");
        };
        state.limits.max_staged_bytes = small.staged_bytes_estimate();
        assert_eq!(
            state
                .prepare_source_control(request(i64::MIN), false)
                .unwrap_err()
                .code,
            "MEMORY_LIMIT"
        );
        assert_eq!(
            state
                .source_status(&source, 0)
                .unwrap()
                .control_sequence
                .get(),
            0
        );
        let DurablePreparation::Pending(small) =
            state.prepare_source_control(request(0), false).unwrap()
        else {
            panic!("expected unchanged control sequence");
        };
        state.publish(*small).unwrap();
        assert_eq!(state.source_clock(&source).unwrap().watermark, Some(0));
    }
}
