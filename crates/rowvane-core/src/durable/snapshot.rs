use super::*;
use crate::{Error, Result, Row, limits::Limits};
use serde::{Deserialize, Deserializer, Serialize};
use std::{collections::BTreeMap, sync::Arc};
#[derive(Clone, Copy)]
pub(crate) struct CheckpointSource<'a> {
    pub(super) database: &'a crate::database::Database,
    pub(super) catalog: &'a BTreeMap<Id, Arc<Transition>>,
    pub(super) replacements: &'a BTreeMap<Id, Arc<Transition>>,
    pub(super) producers: &'a BTreeMap<Id, Arc<super::producer::Producer>>,
    pub(super) slots: &'a super::producer_slot::ProducerSlots,
    pub(super) sources: &'a super::source::SourceRegistry,
    pub(super) max_staged_bytes: u64,
}
fn required<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::deserialize(d)
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateSnapshot {
    pub commit: DecimalU64,
    pub catalog: Vec<Transition>,
    pub producers: Vec<ProducerSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub producer_slots: Vec<ProducerSlotPayload>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<SourceSnapshot>,
    pub tables: Vec<SnapshotTable>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerSnapshot {
    pub producer_id: Id,
    pub registration: ProducerPayload,
    pub high_water_sequence: DecimalU64,
    #[serde(deserialize_with = "required")]
    pub latest_request_json: Option<String>,
    #[serde(deserialize_with = "required")]
    pub latest_request_sha256: Option<String>,
    #[serde(deserialize_with = "required")]
    pub latest_receipt: Option<StableReceipt>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotTable {
    pub table_id: Id,
    pub rows: Vec<Row>,
}
#[derive(Serialize)]
pub(crate) struct ProducerSnapshotRef<'a> {
    pub producer_id: &'a Id,
    pub registration: &'a ProducerPayload,
    pub high_water_sequence: DecimalU64,
    pub latest_request_json: Option<&'a str>,
    pub latest_request_sha256: Option<&'a str>,
    pub latest_receipt: Option<&'a StableReceipt>,
}
impl ProducerSnapshotRef<'_> {
    fn owned(self) -> ProducerSnapshot {
        ProducerSnapshot {
            producer_id: self.producer_id.clone(),
            registration: self.registration.clone(),
            high_water_sequence: self.high_water_sequence,
            latest_request_json: self.latest_request_json.map(str::to_owned),
            latest_request_sha256: self.latest_request_sha256.map(str::to_owned),
            latest_receipt: self.latest_receipt.cloned(),
        }
    }
}
pub(super) fn incompatible() -> Error {
    Error::new(
        "RECOVERY_RESOURCE_INCOMPATIBLE",
        "checkpoint reconstruction exceeds configured state/staging estimate; preserve history and provide adequate resources",
    )
}
pub(super) fn checkpoint_error(error: Error) -> Error {
    if error.code == "MEMORY_LIMIT"
        || error.code == "RESOURCE_LIMIT"
        || error.code == "RECOVERY_RESOURCE_INCOMPATIBLE"
    {
        incompatible()
    } else if error.code.starts_with("UNSUPPORTED_") {
        error
    } else {
        Error::new(
            "CORRUPT_CHECKPOINT",
            "checkpoint catalog, rows or retry metadata are inconsistent",
        )
    }
}
impl<'a> CheckpointSource<'a> {
    pub(crate) fn commit(self) -> u64 {
        self.database.commit()
    }
    pub(crate) fn database(self) -> &'a crate::database::Database {
        self.database
    }
    pub(crate) fn has_lifecycle(self) -> bool {
        !self.replacements.is_empty()
            || self
                .catalog
                .values()
                .any(|record| matches!(record.as_ref(), Transition::ViewLifecycle(_)))
    }
    pub(crate) fn has_source_controls(self) -> bool {
        self.sources
            .values()
            .any(|source| !source.controls.is_empty())
    }
    pub(crate) fn has_rolling_clocks(self) -> bool {
        self.sources
            .values()
            .any(|source| source.rolling_clock.is_some())
    }
    pub(crate) fn has_versioned_schemas(self) -> bool {
        self.catalog
            .values()
            .any(|record| matches!(record.as_ref(), Transition::SchemaMigration(_)))
            || self.sources.values().any(|source| {
                source
                    .positions
                    .iter()
                    .flatten()
                    .any(|batch| batch.request.schema_version.is_some())
            })
            || self.producers.values().any(|producer| {
                producer
                    .latest
                    .as_ref()
                    .is_some_and(|latest| latest.schema_guarded)
            })
    }
    pub(crate) fn replacement_count(self) -> usize {
        self.replacements.len()
    }
    pub(crate) fn checkpoint_catalog(
        self,
        available_staged_bytes: u64,
    ) -> Result<Vec<&'a Transition>> {
        let retained = self.catalog.len() + self.replacements.len();
        if (retained * std::mem::size_of::<&Transition>()) as u64
            > self.max_staged_bytes.min(available_staged_bytes)
        {
            return Err(incompatible());
        }
        let mut records = Vec::new();
        records
            .try_reserve_exact(retained)
            .map_err(|_| incompatible())?;
        records.extend(
            self.catalog
                .values()
                .chain(self.replacements.values())
                .map(AsRef::as_ref),
        );
        records.sort_unstable_by_key(|record| record.commit());
        Ok(records)
    }
    pub(crate) fn checkpoint_producers(self) -> impl Iterator<Item = ProducerSnapshotRef<'a>> + 'a {
        self.producers
            .iter()
            .map(|(id, producer)| ProducerSnapshotRef {
                producer_id: id,
                registration: producer.registration(),
                high_water_sequence: DecimalU64::new(producer.high_water),
                latest_request_json: producer.latest.as_ref().map(|latest| {
                    std::str::from_utf8(&latest.bytes).expect("validated canonical UTF8")
                }),
                latest_request_sha256: producer
                    .latest
                    .as_ref()
                    .map(|latest| latest.sha256.as_str()),
                latest_receipt: producer.latest.as_ref().map(|latest| &latest.receipt),
            })
    }
    pub(crate) fn checkpoint_slots(self) -> impl ExactSizeIterator<Item = &'a ProducerSlotPayload> {
        self.slots.values().map(Arc::as_ref)
    }
    pub(crate) fn checkpoint_sources(
        self,
    ) -> impl ExactSizeIterator<Item = super::source::SourceSnapshotRef<'a>> {
        self.sources.values().map(|source| source.snapshot())
    }
    pub(crate) fn checkpoint_tables(
        self,
    ) -> impl Iterator<Item = (&'a str, &'a std::collections::BTreeMap<crate::Value, Row>)> + 'a
    {
        self.database.checkpoint_tables()
    }
}
impl DurableState {
    pub(crate) fn checkpoint_source(&self) -> CheckpointSource<'_> {
        CheckpointSource {
            database: &self.database,
            catalog: &self.catalog,
            replacements: &self.replacements,
            producers: &self.producers,
            slots: &self.slots,
            sources: &self.sources,
            max_staged_bytes: self.limits.max_staged_bytes,
        }
    }
    pub(crate) fn checkpoint_catalog(&self, available: u64) -> Result<Vec<&Transition>> {
        self.checkpoint_source().checkpoint_catalog(available)
    }
    pub(crate) fn checkpoint_producers(&self) -> impl Iterator<Item = ProducerSnapshotRef<'_>> {
        self.checkpoint_source().checkpoint_producers()
    }
    pub(crate) fn checkpoint_tables(
        &self,
    ) -> impl Iterator<Item = (&str, &BTreeMap<crate::Value, Row>)> {
        self.checkpoint_source().checkpoint_tables()
    }
    /// Owned convenience for bounded callers. Storage uses borrowed records so
    /// a full state does not need a second in-memory snapshot representation.
    pub fn snapshot_state(&self) -> Result<StateSnapshot> {
        let mut bytes = (std::mem::size_of::<StateSnapshot>() + 128) as u64;
        for record in self.catalog.values().chain(self.replacements.values()) {
            bytes = bytes.saturating_add(memory::transition(record));
        }
        for producer in self.producers.values() {
            bytes = bytes
                .saturating_add(memory::transition(&producer.registration))
                .saturating_add((std::mem::size_of::<ProducerSnapshot>() + 128) as u64);
            if let Some(latest) = &producer.latest {
                bytes = bytes
                    .saturating_add(latest.bytes.len() as u64)
                    .saturating_add(128);
            }
        }
        for slot in self.producer_slots() {
            bytes = bytes.saturating_add(memory::slot_record_bytes(slot));
        }
        bytes = bytes.saturating_add(super::source::registry_bytes(&self.sources));
        for (_, rows) in self.checkpoint_tables() {
            bytes = bytes.saturating_add((std::mem::size_of::<SnapshotTable>() + 64) as u64);
            for row in rows.values() {
                bytes = bytes
                    .saturating_add(crate::memory::row(row))
                    .saturating_add(32);
            }
        }
        if bytes > self.limits.max_staged_bytes {
            return Err(incompatible());
        }
        let catalog = self
            .checkpoint_catalog(self.limits.max_staged_bytes)?
            .into_iter()
            .cloned()
            .collect();
        let producers = self
            .checkpoint_producers()
            .map(ProducerSnapshotRef::owned)
            .collect();
        let tables = self
            .checkpoint_tables()
            .map(|(id, rows)| SnapshotTable {
                table_id: Id::new(id).expect("validated table identity"),
                rows: rows.values().cloned().collect(),
            })
            .collect();
        Ok(StateSnapshot {
            commit: DecimalU64::new(self.commit()),
            catalog,
            producers,
            producer_slots: self.producer_slots().cloned().collect(),
            sources: self
                .checkpoint_source()
                .checkpoint_sources()
                .map(|source| source.owned())
                .collect(),
            tables,
        })
    }
    pub fn from_snapshot(snapshot: StateSnapshot, limits: Limits) -> Result<Self> {
        (|| {
            let input_bytes = snapshot_input_bytes(&snapshot);
            let mut builder = SnapshotBuilder::new(snapshot.commit.get(), limits)?;
            builder.reserve_input(input_bytes)?;
            for record in snapshot.catalog {
                builder.catalog(record, false)?;
            }
            for producer in snapshot.producers {
                builder.producer(producer)?;
            }
            for slot in snapshot.producer_slots {
                builder.producer_slot(slot)?;
            }
            for source in snapshot.sources {
                let id = source.registration.source_id.clone();
                builder.source_registration(source.registration)?;
                for position in source.positions {
                    builder.source_position(position)?;
                }
                for control in source.controls {
                    builder.source_control(control)?;
                }
                if let Some(clock) = source.rolling_clock {
                    builder.rolling_clock(clock)?;
                }
                for revision in source.revisions {
                    builder.source_revision(id.clone(), revision)?;
                }
            }
            let mut last_table = None;
            for table in snapshot.tables {
                if last_table
                    .as_ref()
                    .is_some_and(|last| last >= &table.table_id)
                {
                    return Err(Error::new(
                        "CORRUPT_CHECKPOINT",
                        "table sections are not strictly ordered",
                    ));
                }
                builder.table(&table.table_id)?;
                for row in table.rows {
                    builder.row(table.table_id.clone(), row)?;
                }
                last_table = Some(table.table_id);
            }
            builder.finish()
        })()
        .map_err(checkpoint_error)
    }
}
fn snapshot_input_bytes(snapshot: &StateSnapshot) -> u64 {
    let mut bytes = (std::mem::size_of::<StateSnapshot>()
        + snapshot.catalog.capacity() * std::mem::size_of::<Transition>()
        + snapshot.producers.capacity() * std::mem::size_of::<ProducerSnapshot>()
        + snapshot.tables.capacity() * std::mem::size_of::<SnapshotTable>())
        as u64;
    for record in &snapshot.catalog {
        bytes = bytes.saturating_add(memory::transition(record));
    }
    for producer in &snapshot.producers {
        bytes = bytes.saturating_add(
            (1024
                + producer.registration.payload_version.capacity()
                + producer.registration.semantic_version.capacity()
                + producer.registration.definition.label.capacity()
                + producer
                    .latest_request_json
                    .as_ref()
                    .map_or(0, String::capacity)
                + producer
                    .latest_request_sha256
                    .as_ref()
                    .map_or(0, String::capacity)) as u64,
        );
    }
    for slot in &snapshot.producer_slots {
        bytes = bytes.saturating_add(memory::slot_record_bytes(slot));
    }
    for source in &snapshot.sources {
        bytes = bytes.saturating_add(640);
        for position in &source.positions {
            bytes = bytes.saturating_add(super::source::batch_payload_bytes(position));
        }
        for control in &source.controls {
            bytes = bytes.saturating_add(super::source_control::payload_bytes(control));
        }
        if source.rolling_clock.is_some() {
            bytes = bytes.saturating_add(super::rolling_clock::CLOCK_BYTES);
        }
        for revision in &source.revisions {
            bytes = bytes.saturating_add(super::source::revision_bytes(revision));
        }
    }
    for table in &snapshot.tables {
        bytes =
            bytes.saturating_add((36 + table.rows.capacity() * std::mem::size_of::<Row>()) as u64);
        for row in &table.rows {
            bytes = bytes.saturating_add(crate::memory::row(row));
        }
    }
    bytes
}
