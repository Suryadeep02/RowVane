use super::{
    CommitReceipt, DecimalU64, DurablePreparation, DurableReceipt, DurableState, Id,
    RollingClockPayload, RollingClockPosition, SourceRetention, SourceRevision, Transition,
    WINDOW_RETENTION_VERSION,
    codec::canonical_request_sha256,
    source::{
        RegisteredSource, RetiredInstant, RetiredRevision, retirement_bytes,
        revision_allocation_bytes, revision_bytes,
    },
    state::EngineCandidate,
};
use crate::{Error, Result, Value, limits::Limits};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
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

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceClock {
    #[serde(
        serialize_with = "serialize_watermark",
        deserialize_with = "deserialize_watermark"
    )]
    pub watermark: Option<i64>,
    pub complete: bool,
}

#[derive(Serialize)]
pub struct SourceClockDetails<'a> {
    source_id: &'a Id,
    table_id: &'a Id,
    epoch: DecimalU64,
    clock: SourceClock,
    rolling_clock: Option<RollingClockPosition>,
    partitions: Vec<PartitionClockDetails<'a>>,
}

#[derive(Serialize)]
struct PartitionClockDetails<'a> {
    partition: u32,
    ended: bool,
    watermark: Option<&'a Value>,
}

fn serialize_watermark<S: Serializer>(
    watermark: &Option<i64>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    watermark
        .map(|micros| Value::TimestampUtc(Some(micros)))
        .serialize(serializer)
}

fn deserialize_watermark<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<i64>, D::Error> {
    match Option::<Value>::deserialize(deserializer)? {
        None => Ok(None),
        Some(Value::TimestampUtc(Some(micros))) => Ok(Some(micros)),
        Some(_) => Err(serde::de::Error::custom(
            "expected a typed UTC watermark or null",
        )),
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retirement: Option<RetirementSummary>,
    pub receipt: CommitReceipt,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetirementSummary {
    pub count: DecimalU64,
    pub sha256: String,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceControlProjection {
    pub partition_ended: bool,
    pub clock: SourceClock,
    pub retired_rows: DecimalU64,
}

pub(super) type SourceControls = BTreeMap<u32, Arc<SourceControlPayload>>;

pub(super) fn payload_bytes(payload: &SourceControlPayload) -> u64 {
    CONTROL_BYTES
        + payload
            .retirement
            .as_ref()
            .map_or(0, |summary| summary.sha256.capacity() as u64)
}

pub(super) fn retirement_digest() -> Sha256 {
    let mut digest = Sha256::new();
    digest.update(b"rowvane-retired-upserts-v1\0");
    digest
}

pub(super) fn hash_retired_revision(
    digest: &mut Sha256,
    record: &SourceRevision,
    instants: &[RetiredInstant],
) -> Result<()> {
    match &record.key {
        Value::Int64(Some(key)) => {
            digest.update([0]);
            digest.update(key.to_le_bytes());
        }
        Value::Text(Some(key)) => {
            digest.update([1]);
            digest.update((key.len() as u64).to_le_bytes());
            digest.update(key.as_bytes());
        }
        _ => return Err(invalid()),
    }
    digest.update(record.revision.get().to_le_bytes());
    digest.update(record.sha256.as_bytes());
    if let Some(version) = record.schema_version {
        digest.update(b"schema\0");
        digest.update(version.get().to_le_bytes());
    }
    digest.update((instants.len() as u64).to_le_bytes());
    for instant in instants {
        digest.update((instant.column as u64).to_le_bytes());
        digest.update(instant.timestamp.to_le_bytes());
    }
    Ok(())
}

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
        let version = if self.payload_version == WINDOW_RETENTION_VERSION {
            WINDOW_RETENTION_VERSION
        } else {
            VERSION
        };
        super::validate::versions(&self.payload_version, &self.semantic_version, version)?;
        if let Some(summary) = &self.retirement
            && (version == VERSION
                || summary.count.get() == 0
                || summary.sha256.len() != 64
                || !summary
                    .sha256
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
        {
            return Err(invalid());
        }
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

pub(super) fn fingerprint_workspace(request: &impl Serialize, staged_limit: u64) -> Result<u64> {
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

    pub fn source_rolling_clock(&self, id: &Id) -> Result<Option<RollingClockPosition>> {
        Ok(self
            .get_source(id)?
            .rolling_clock
            .as_deref()
            .map(RollingClockPayload::position))
    }

    pub fn source_clock_details(&self, id: &Id) -> Result<SourceClockDetails<'_>> {
        let source = self.get_source(id)?;
        let registration = &source.registration;
        let definition = &registration.definition;
        let partitions = (0..definition.partitions)
            .map(|partition| {
                let control = source.controls.get(&partition);
                PartitionClockDetails {
                    partition,
                    ended: control.is_some_and(|control| control.ended()),
                    watermark: control.and_then(|control| control.partition_watermark.as_ref()),
                }
            })
            .collect();
        Ok(SourceClockDetails {
            source_id: &registration.source_id,
            table_id: &definition.table_id,
            epoch: registration.epoch,
            clock: source.clock(),
            rolling_clock: source
                .rolling_clock
                .as_deref()
                .map(RollingClockPayload::position),
            partitions,
        })
    }

    pub(crate) fn prepare_source_control(
        &self,
        request: SourceControl,
        recovery: bool,
    ) -> Result<DurablePreparation> {
        let limits = if recovery {
            self.limits.recovery()
        } else {
            self.limits.clone()
        };
        self.prepare_source_control_limited(request, recovery, limits, None)
    }

    pub(crate) fn prepare_source_control_check(
        &self,
        request: SourceControl,
        staged_limit: u64,
    ) -> Result<DurablePreparation> {
        let mut limits = self.limits.clone();
        limits.max_work = limits.max_work.min(250_000);
        limits.max_staged_bytes = limits.max_staged_bytes.min(staged_limit);
        self.prepare_source_control_limited(request, false, limits, None)
    }

    pub(crate) fn prepare_source_control_at_cut(
        &self,
        request: SourceControl,
        checked: Option<(DecimalU64, bool)>,
    ) -> Result<DurablePreparation> {
        self.prepare_source_control_limited(request, false, self.limits.clone(), checked)
    }

    fn prepare_source_control_limited(
        &self,
        request: SourceControl,
        recovery: bool,
        limits: Limits,
        checked: Option<(DecimalU64, bool)>,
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
                if checked.is_some_and(|(commit, _)| {
                    commit.get().checked_add(1) != Some(prior.receipt.commit.get())
                }) {
                    return Err(checked_cut_moved());
                }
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
        if checked.is_some_and(|(commit, same_run)| !same_run || commit.get() != self.commit()) {
            return Err(checked_cut_moved());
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
        let mut budget = self.budget_with_limits(&limits)?;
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
        let sequence = request.sequence;
        let retain = source.registration.definition.retention == SourceRetention::WindowOnly;
        let version = if retain {
            WINDOW_RETENTION_VERSION
        } else {
            VERSION
        };
        let commit = self
            .commit()
            .checked_add(1)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "commit counter exhausted"))?;
        let payload = SourceControlPayload {
            payload_version: version.into(),
            semantic_version: version.into(),
            request_sha256: request.fingerprint()?,
            request,
            partition_watermark: watermark.map(|micros| Value::TimestampUtc(Some(micros))),
            retirement: None,
            receipt: CommitReceipt {
                commit: DecimalU64::new(commit),
            },
        };
        let mut next = source.clone();
        Arc::make_mut(&mut next.controls).insert(partition, Arc::new(payload));
        let candidate = self.database.prepare_source_watermark(
            source.registration.definition.table_id.as_str(),
            next.clock().watermark,
            retain,
            &Self::remaining_limits(&budget, limits),
            recovery,
        )?;
        budget.reserve_bytes(candidate.receipt().staged_bytes_estimate)?;
        budget.charge(candidate.receipt().work_units)?;
        let payload = Arc::get_mut(&mut next.controls)
            .and_then(|controls| controls.get_mut(&partition))
            .and_then(Arc::get_mut)
            .ok_or_else(|| {
                Error::new("INVARIANT_VIOLATION", "new source control is not private")
            })?;
        if !candidate.changes().is_empty() {
            budget.charge(candidate.changes().len() as u64)?;
            next.revisions
                .reserve_edits(candidate.changes().len(), 0, &mut budget)?;
            budget.reserve_bytes(192)?;
            let table = source.registration.definition.table_id.as_str();
            let mut columns = Vec::new();
            for window in self.database.windows_on(table) {
                budget.charge(1)?;
                budget.reserve_bytes(2 * std::mem::size_of::<usize>() as u64)?;
                columns.push(window.input_column);
            }
            columns.sort_unstable();
            columns.dedup();
            let mut digest = retirement_digest();
            for change in candidate.changes() {
                let record = next
                    .revisions
                    .get(&change.key)
                    .filter(|record| !record.deleted)
                    .ok_or_else(|| {
                        Error::new(
                            "INVARIANT_VIOLATION",
                            "retired source row has no live revision",
                        )
                    })?;
                let row = change.before.as_ref().ok_or_else(|| {
                    Error::new(
                        "INVARIANT_VIOLATION",
                        "retired source row has no before image",
                    )
                })?;
                budget.charge(columns.len() as u64)?;
                if let Value::Text(Some(key)) = &record.key {
                    budget.charge((key.len() as u64).div_ceil(64))?;
                }
                let extra = retirement_bytes(columns.len());
                let bytes = revision_bytes(record).saturating_add(extra);
                budget.reserve_bytes(revision_allocation_bytes(record).saturating_add(extra))?;
                let mut instants = Vec::with_capacity(columns.len());
                for &column in &columns {
                    let Some(Value::TimestampUtc(Some(timestamp))) = row.get(column) else {
                        return Err(Error::new(
                            "INVARIANT_VIOLATION",
                            "retired source row has no timestamp proof",
                        ));
                    };
                    instants.push(RetiredInstant {
                        column,
                        timestamp: *timestamp,
                    });
                }
                hash_retired_revision(&mut digest, record, &instants)?;
                let mut record = record.clone();
                record.deleted = true;
                record.retirement = Some(Box::new(RetiredRevision {
                    commit: DecimalU64::new(commit),
                    partition,
                    sequence,
                    instants,
                }));
                next.revisions
                    .insert_reserved(change.key.clone(), record, bytes, &mut budget)?;
            }
            next.estimated_bytes = next.estimated_bytes - source.revisions.entries_bytes()
                + next.revisions.entries_bytes();
            next.retired_count += candidate.changes().len();
            payload.retirement = Some(RetirementSummary {
                count: DecimalU64::new(candidate.changes().len() as u64),
                sha256: format!("{:x}", digest.finalize()),
            });
        }
        next.estimated_bytes = next.estimated_bytes
            - previous.map_or(0, |prior| payload_bytes(prior))
            + payload_bytes(payload);
        let transition = Arc::new(Transition::SourceControl(Box::new(payload.clone())));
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

fn checked_cut_moved() -> Error {
    Error::new(
        "SOURCE_CONTROL_CHECK_CUT_CHANGED",
        "the checked control does not match this cut or retained receipt",
    )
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
                    retention: Default::default(),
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
        let candidate_bytes = small.staged_bytes_estimate();
        assert_eq!(
            state
                .prepare_source_control_check(request(0), candidate_bytes - 1)
                .unwrap_err()
                .code,
            "MEMORY_LIMIT"
        );
        let DurablePreparation::Pending(checked) = state
            .prepare_source_control_check(request(0), candidate_bytes)
            .unwrap()
        else {
            panic!("expected staged source control");
        };
        let projection = checked.source_control_projection().unwrap();
        assert_eq!(projection.clock.watermark, Some(0));
        assert_eq!(projection.retired_rows.get(), 0);
        assert_eq!(state.source_clock(&source).unwrap().watermark, None);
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
