use super::{
    CommitReceipt, DecimalU64, DurablePreparation, DurableReceipt, DurableState, Id,
    SourceRetention, Transition, codec::canonical_request_sha256,
    source_control::fingerprint_workspace, state::EngineCandidate,
};
use crate::{Error, Result, Value, database::ReportImpactCheck};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub(super) const VERSION: &str = "9";
pub(super) const CLOCK_BYTES: u64 = 608;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RollingClock {
    pub source_id: Id,
    pub epoch: DecimalU64,
    pub sequence: DecimalU64,
    pub time: Value,
}

impl RollingClock {
    pub fn fingerprint(&self) -> Result<String> {
        canonical_request_sha256(self)
    }

    pub(super) fn instant(&self) -> Result<i64> {
        match self.time {
            Value::TimestampUtc(Some(instant)) => Ok(instant),
            _ => Err(Error::new(
                "INVALID_ROLLING_CLOCK",
                "logical clock needs a non-null UTC timestamp",
            )),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RollingClockPayload {
    pub payload_version: String,
    pub semantic_version: String,
    pub request: RollingClock,
    pub request_sha256: String,
    pub receipt: CommitReceipt,
}

impl RollingClockPayload {
    pub(super) fn position(&self) -> RollingClockPosition {
        RollingClockPosition {
            time: self.request.time.clone(),
            sequence: self.request.sequence,
        }
    }

    pub(super) fn validate(&self) -> Result<()> {
        super::validate::versions(&self.payload_version, &self.semantic_version, VERSION)?;
        self.request.instant()?;
        if self.request.epoch.get() == 0
            || self.request.sequence.get() == 0
            || self.receipt.commit.get() == 0
            || self.request.fingerprint()? != self.request_sha256
        {
            return Err(Error::new(
                "INVALID_DURABLE_PAYLOAD",
                "invalid rolling clock record",
            ));
        }
        Ok(())
    }

    pub(super) fn status(&self) -> RollingClockStatus {
        RollingClockStatus {
            time: self.request.time.clone(),
            sequence: self.request.sequence,
            latest_request_sha256: self.request_sha256.clone(),
            latest_receipt: self.receipt.clone(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct RollingClockStatus {
    pub time: Value,
    pub sequence: DecimalU64,
    pub latest_request_sha256: String,
    pub latest_receipt: CommitReceipt,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RollingClockPosition {
    pub time: Value,
    pub sequence: DecimalU64,
}

impl RollingClockPosition {
    pub fn micros(&self) -> Option<i64> {
        match self.time {
            Value::TimestampUtc(value) => value,
            _ => None,
        }
    }

    pub fn valid_at(&self, commit: DecimalU64) -> bool {
        self.micros().is_some() && self.sequence.get() > 0 && self.sequence <= commit
    }
}

impl DurableState {
    pub(crate) fn prepare_rolling_clock(
        &self,
        request: RollingClock,
        recovery: bool,
    ) -> Result<DurablePreparation> {
        self.prepare_rolling_clock_with_report(request, recovery, None)
    }

    pub(crate) fn prepare_rolling_clock_with_report(
        &self,
        request: RollingClock,
        recovery: bool,
        report: Option<ReportImpactCheck<'_>>,
    ) -> Result<DurablePreparation> {
        let source = self.get_source(&request.source_id)?;
        if source.registration.epoch != request.epoch {
            return Err(Error::new(
                "SOURCE_EPOCH_STALE",
                "source epoch differs from registration",
            ));
        }
        if source.registration.definition.retention == SourceRetention::WindowOnly {
            return Err(Error::new(
                "WINDOW_ONLY_SOURCE",
                "rolling clocks require retained base rows",
            ));
        }
        let time = request.instant()?;
        let previous = source.rolling_clock.as_deref();
        let last = previous.map_or(0, |prior| prior.request.sequence.get());
        let sequence = request.sequence.get();
        if sequence == 0 || sequence < last || sequence.saturating_sub(last) > 1 {
            return Err(Error::new(
                "ROLLING_CLOCK_SEQUENCE",
                "rolling clock sequence must retry or follow the latest sequence",
            ));
        }
        if let Some(previous) = previous {
            if sequence == last {
                if previous.request == request {
                    return Ok(DurablePreparation::Existing(DurableReceipt::RollingClock(
                        previous.receipt.clone(),
                    )));
                }
                return Err(Error::new(
                    "ROLLING_CLOCK_CONFLICT",
                    "rolling clock sequence was used for another request",
                ));
            }
            if time < previous.request.instant()? {
                return Err(Error::new(
                    "ROLLING_CLOCK_REGRESSION",
                    "rolling clock cannot move backwards",
                ));
            }
        }

        let mut limits = if recovery {
            self.limits.recovery()
        } else {
            self.limits.clone()
        };
        if report.is_some() {
            limits.max_staged_bytes = limits.max_staged_bytes.min(32 * 1_048_576);
            limits.max_work = limits.max_work.min(250_000);
        }
        let mut budget = self.budget_with_limits(&limits)?;
        let available = budget
            .limits
            .max_staged_bytes
            .saturating_sub(budget.staged_bytes());
        budget.reserve_bytes(fingerprint_workspace(&request, available)?)?;
        let fingerprint = request.fingerprint()?;
        budget.charge((self.sources.len() + source.positions.len()) as u64)?;
        budget.reserve_bytes(
            2 * CLOCK_BYTES + self.sources.len() as u64 * 128 + source.positions.len() as u64 * 32,
        )?;
        let table = source.registration.definition.table_id.as_str();
        let candidate = self.database.prepare_source_clock(
            table,
            time,
            &Self::remaining_limits(&budget, limits),
            recovery,
            report,
        )?;
        budget.reserve_bytes(candidate.receipt().staged_bytes_estimate)?;
        budget.charge(candidate.receipt().work_units)?;
        let id = request.source_id.clone();
        let payload = RollingClockPayload {
            payload_version: VERSION.into(),
            semantic_version: VERSION.into(),
            request,
            request_sha256: fingerprint,
            receipt: CommitReceipt {
                commit: DecimalU64::new(candidate.receipt().commit),
            },
        };
        let transition = Arc::new(Transition::RollingClock(Box::new(payload.clone())));
        let mut next = source.clone();
        if next.rolling_clock.replace(Arc::new(payload)).is_none() {
            next.estimated_bytes += CLOCK_BYTES;
        }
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
