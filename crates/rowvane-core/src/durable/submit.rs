use super::{
    memory,
    producer::{Latest, Producer, generation_required},
    producer_slot,
    state::EngineCandidate,
    *,
};
use crate::{
    Error, Result,
    database::{Batch, BeforeImages, ReportImpactCheck},
};
use sha2::{Digest, Sha256};
use std::{
    io::{self, Write},
    sync::Arc,
};

pub const TRANSACTION_CHECK_MAX_OPS: usize = 1_000;

struct Counter {
    bytes: usize,
    limit: usize,
}

pub(crate) type LoadBefore<'a> =
    &'a mut dyn FnMut(&DurableState, &Batch, u64) -> Result<(BeforeImages, u64)>;

#[derive(Default)]
struct SubmitScope<'a> {
    recovery: bool,
    retained: u64,
    load: Option<LoadBefore<'a>>,
    check_bytes: Option<u64>,
    report: Option<ReportImpactCheck<'a>>,
}
impl Write for Counter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() > self.limit.saturating_sub(self.bytes) {
            return Err(io::Error::other("request byte limit"));
        }
        self.bytes += data.len();
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn measure(request: &Request, limit: usize) -> Result<usize> {
    let mut counter = Counter { bytes: 0, limit };
    serde_json::to_writer(&mut counter, request).map_err(|error| {
        Error::new(
            if error.is_io() {
                "REQUEST_LIMIT"
            } else {
                "INVALID_VALUE"
            },
            "request violates typed encoding or its byte bound",
        )
    })?;
    Ok(counter.bytes)
}
impl DurableState {
    pub fn prepare_submit(
        &self,
        id: &Id,
        sequence: u64,
        request: Request,
    ) -> Result<DurablePreparation> {
        self.prepare_submit_mode(id, None, sequence, request, false)
    }
    pub fn prepare_submit_in_slot(
        &self,
        key: ProducerSlotKey,
        sequence: u64,
        request: Request,
    ) -> Result<DurablePreparation> {
        self.prepare_submit_mode(
            self.slot_producer(key)?,
            Some(key),
            sequence,
            request,
            false,
        )
    }
    pub(crate) fn prepare_submit_check(
        &self,
        id: &Id,
        slot: Option<ProducerSlotKey>,
        sequence: u64,
        request: Request,
        max_staged_bytes: u64,
        report: Option<ReportImpactCheck<'_>>,
    ) -> Result<DurablePreparation> {
        self.prepare_submit_bounded(
            id,
            slot,
            sequence,
            request,
            SubmitScope {
                check_bytes: Some(max_staged_bytes),
                report,
                ..SubmitScope::default()
            },
        )
    }

    pub(super) fn prepare_submit_mode(
        &self,
        id: &Id,
        slot: Option<ProducerSlotKey>,
        sequence: u64,
        request: Request,
        recovery: bool,
    ) -> Result<DurablePreparation> {
        self.prepare_submit_bounded(
            id,
            slot,
            sequence,
            request,
            SubmitScope {
                recovery,
                ..SubmitScope::default()
            },
        )
    }

    pub(crate) fn prepare_group_submit(
        &self,
        id: &Id,
        slot: Option<ProducerSlotKey>,
        sequence: u64,
        request: Request,
        retained: u64,
    ) -> Result<DurablePreparation> {
        self.prepare_submit_bounded(
            id,
            slot,
            sequence,
            request,
            SubmitScope {
                retained,
                ..SubmitScope::default()
            },
        )
    }

    pub(crate) fn prepare_cold_submit(
        &self,
        id: &Id,
        slot: Option<ProducerSlotKey>,
        sequence: u64,
        request: Request,
        load: LoadBefore<'_>,
        recovery: bool,
    ) -> Result<DurablePreparation> {
        self.prepare_submit_bounded(
            id,
            slot,
            sequence,
            request,
            SubmitScope {
                load: Some(load),
                recovery,
                ..SubmitScope::default()
            },
        )
    }

    fn prepare_submit_bounded(
        &self,
        id: &Id,
        slot: Option<ProducerSlotKey>,
        sequence: u64,
        request: Request,
        scope: SubmitScope<'_>,
    ) -> Result<DurablePreparation> {
        let SubmitScope {
            recovery,
            retained,
            load,
            check_bytes,
            report,
        } = scope;
        let mut limits = if recovery {
            self.limits.recovery()
        } else {
            self.limits.clone()
        };
        let encoding_budget = if let Some(max_staged_bytes) = check_bytes {
            limits.max_staged_bytes = limits.max_staged_bytes.min(max_staged_bytes);
            limits.max_work = limits.max_work.min(250_000);
            limits.max_batch_ops = limits.max_batch_ops.min(TRANSACTION_CHECK_MAX_OPS);
            limits.max_staged_bytes
        } else {
            self.limits.max_staged_bytes
        };
        match slot {
            Some(key) if self.slot_producer(key)? != id => {
                return Err(Error::new(
                    "PRODUCER_CONFLICT",
                    "producer does not belong to this slot",
                ));
            }
            None if self.slot_reserves(id) => return Err(generation_required()),
            _ => {}
        }
        let producer = self
            .producers
            .get(id)
            .ok_or_else(|| Error::new("UNKNOWN_PRODUCER", "producer is not registered"))?;
        if sequence == 0 {
            return Err(Error::new(
                "INVALID_SEQUENCE",
                "data sequence starts at one",
            ));
        }
        // Identity resolution intentionally precedes current admission and
        // expected-commit/schema checks. Exact bytes also guard hash collisions.
        if sequence == producer.high_water
            && let Some(latest) = &producer.latest
        {
            let length = measure(&request, crate::journal::MAX_FRAME_BYTES - 96)?;
            if length == latest.bytes.len() {
                crate::canonical::metrics::serialized(
                    &request,
                    crate::journal::MAX_FRAME_BYTES - 96,
                    encoding_budget.saturating_sub(retained),
                )?;
                let bytes = request_bytes(&request)?;
                if bytes.as_slice() == latest.bytes.as_ref()
                    && format!("{:x}", Sha256::digest(&bytes)) == latest.sha256
                {
                    return Ok(DurablePreparation::Existing(DurableReceipt::Data(
                        latest.receipt.clone(),
                    )));
                }
            }
            return Err(Error::new(
                "IDEMPOTENCY_CONFLICT",
                "latest sequence already has a different canonical request",
            ));
        }
        if sequence < producer.high_water {
            return Err(Error::new(
                "SEQUENCE_EXPIRED",
                "only the latest request receipt is retained",
            ));
        }
        let next = producer
            .high_water
            .checked_add(1)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "producer sequence exhausted"))?;
        if sequence != next {
            return Err(Error::new(
                "SEQUENCE_GAP",
                "producer sequence must advance by exactly one",
            ));
        }
        if request
            .operations
            .iter()
            .any(|operation| self.owns_source_table(operation.table_id()))
        {
            return Err(Error::new(
                "SOURCE_OWNS_TABLE",
                "source-owned tables use source ingestion",
            ));
        }
        let length = measure(
            &request,
            if recovery {
                crate::journal::MAX_FRAME_BYTES - 96
            } else {
                1_048_576
            },
        )?;
        let mut budget = self.budget_with_limits(&limits)?;
        budget.reserve_bytes(retained)?;
        if !request.schema_versions.is_empty()
            || self
                .catalog
                .values()
                .any(|record| matches!(record.as_ref(), Transition::SchemaMigration(_)))
        {
            self.database
                .check_expected_commit(request.expected_commit.map(DecimalU64::get))?;
            budget.charge(
                request.operations.len() as u64 * request.schema_versions.len().max(1) as u64,
            )?;
            request.validate_schema_versions(|table| self.database.table_schema_version(table))?;
        }
        let json = crate::canonical::metrics::serialized(
            &request,
            crate::journal::MAX_FRAME_BYTES - 96,
            encoding_budget.saturating_sub(retained),
        )?;
        budget.reserve_bytes(
            memory::request(&request)
                .saturating_add((length as u64).saturating_mul(2))
                .saturating_add(json.working_bytes())
                .saturating_add((std::mem::size_of::<Producer>() + 256) as u64),
        )?;
        let canonical = request_bytes(&request)?;
        let digest = format!("{:x}", Sha256::digest(&canonical));
        let batch = Batch {
            expected_commit: request.expected_commit.map(DecimalU64::get),
            operations: request.operations,
        };
        let candidate = if let Some(load) = load {
            self.database.check_expected_commit(batch.expected_commit)?;
            let load_limits = Self::remaining_limits(&budget, limits.clone());
            if batch.operations.len() > load_limits.max_batch_ops {
                return Err(Error::new("BATCH_LIMIT", "batch operation limit exceeded"));
            }
            let (before, held) = load(self, &batch, load_limits.max_staged_bytes)?;
            budget.reserve_bytes(held)?;
            self.database.prepare_cold_policy(
                &batch,
                &Self::remaining_limits(&budget, limits),
                recovery,
                &before,
            )?
        } else if let Some(report) = report {
            self.database.prepare_report_impact(
                &batch,
                &Self::remaining_limits(&budget, limits),
                report,
            )?
        } else {
            self.database.prepare_policy(
                &batch,
                &Self::remaining_limits(&budget, limits),
                recovery,
            )?
        };
        budget.reserve_bytes(candidate.receipt().staged_bytes_estimate)?;
        budget.charge(candidate.receipt().work_units)?;
        budget.reserve_bytes(memory::changes(candidate.changes()))?;
        let mut changes = Vec::with_capacity(candidate.changes().len());
        for c in candidate.changes() {
            changes.push(Change {
                table_id: Id::new(&c.table_id)?,
                key: c.key.clone(),
                before: c.before.clone(),
                after: c.after.clone(),
            });
        }
        let receipt = StableReceipt {
            commit: DecimalU64::new(candidate.receipt().commit),
            operation_count: DecimalU64::new(candidate.receipt().operation_count as u64),
            changed_key_count: DecimalU64::new(candidate.receipt().changed_key_count as u64),
        };
        let request = Request {
            schema_versions: request.schema_versions,
            expected_commit: batch.expected_commit.map(DecimalU64::new),
            operations: batch.operations,
        };
        let schema_guarded = !request.schema_versions.is_empty();
        let version = if schema_guarded {
            super::migration::VERSION
        } else {
            slot.map_or("1", |_| producer_slot::VERSION)
        };
        let transition = Arc::new(Transition::DataBatch(DataPayload {
            payload_version: version.into(),
            semantic_version: version.into(),
            producer_id: id.clone(),
            slot,
            sequence: DecimalU64::new(sequence),
            request,
            request_sha256: digest.clone(),
            changes,
            receipt: receipt.clone(),
        }));
        let latest = Latest {
            schema_guarded,
            bytes: Arc::from(canonical),
            sha256: digest,
            receipt,
        };
        let mut producers = self.producers.clone();
        producers.insert(
            id.clone(),
            Arc::new(Producer {
                registration: producer.registration.clone(),
                high_water: sequence,
                latest: Some(latest),
            }),
        );
        self.finish(
            EngineCandidate::Data(candidate),
            transition,
            self.catalog.clone(),
            producers,
            budget,
        )
    }
}
