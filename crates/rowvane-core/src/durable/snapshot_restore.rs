use super::{
    producer::{Latest, Producer},
    producer_slot::{self, ProducerSlots},
    snapshot::{checkpoint_error, incompatible},
    *,
};
use crate::{Error, Result, Row, Value, canonical, database::RestoreDatabase, limits::Limits};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
pub(crate) struct SnapshotBuilder {
    cut: u64,
    limits: Limits,
    database: RestoreDatabase,
    catalog: BTreeMap<Id, Arc<Transition>>,
    replacements: BTreeMap<Id, Arc<Transition>>,
    producers: BTreeMap<Id, Arc<Producer>>,
    slots: ProducerSlots,
    commits: BTreeSet<u64>,
    table_sections: BTreeSet<Id>,
    last_producer: Option<Id>,
    last_row: Option<(Id, Value)>,
    phase: u8,
    reserved_input: u64,
}
impl SnapshotBuilder {
    pub(crate) fn keyed_row(&mut self, table_id: Id, key: Value, row: Row) -> Result<()> {
        let Some(Transition::Catalog(CatalogPayload {
            definition: CatalogDefinition::Table(table),
            ..
        })) = self.catalog.get(&table_id).map(Arc::as_ref)
        else {
            return Err(Self::corrupt());
        };
        let primary = table
            .columns
            .iter()
            .position(|column| column.column_id == table.primary_key_column_id)
            .ok_or_else(Self::corrupt)?;
        if row.get(primary) != Some(&key) {
            return Err(Self::corrupt());
        }
        self.row(table_id, row)
    }
    fn validate_latest_request(&self, request: &Request, receipt: &StableReceipt) -> Result<()> {
        use crate::database::Mutation;
        if request
            .expected_commit
            .is_some_and(|expected| expected.get().checked_add(1) != Some(receipt.commit.get()))
        {
            return Err(Self::corrupt());
        }
        for operation in &request.operations {
            let table_id = match operation {
                Mutation::Insert { table_id, .. }
                | Mutation::Upsert { table_id, .. }
                | Mutation::Delete { table_id, .. } => {
                    Id::new(table_id).map_err(checkpoint_error)?
                }
            };
            let Some(Transition::Catalog(payload)) = self.catalog.get(&table_id).map(Arc::as_ref)
            else {
                return Err(Self::corrupt());
            };
            let CatalogDefinition::Table(table) = &payload.definition else {
                return Err(Self::corrupt());
            };
            if payload.receipt.commit.get() >= receipt.commit.get() {
                return Err(Self::corrupt());
            }
            match operation {
                Mutation::Insert { row, .. } | Mutation::Upsert { row, .. } => {
                    if row.len() != table.columns.len() {
                        return Err(Self::corrupt());
                    }
                    for (value, column) in row.iter().zip(&table.columns) {
                        value.validate().map_err(checkpoint_error)?;
                        if value.data_type() != column.data_type
                            || (!column.nullable && value.is_null())
                        {
                            return Err(Self::corrupt());
                        }
                    }
                }
                Mutation::Delete { key, .. } => {
                    key.validate().map_err(checkpoint_error)?;
                    let primary = table
                        .columns
                        .iter()
                        .find(|column| column.column_id == table.primary_key_column_id)
                        .ok_or_else(Self::corrupt)?;
                    if key.is_null() || key.data_type() != primary.data_type {
                        return Err(Self::corrupt());
                    }
                }
            }
        }
        Ok(())
    }
    pub(crate) fn new(cut: u64, limits: Limits) -> Result<Self> {
        let database = RestoreDatabase::new(limits.clone()).map_err(checkpoint_error)?;
        let builder = Self {
            cut,
            limits,
            database,
            catalog: BTreeMap::new(),
            replacements: BTreeMap::new(),
            producers: BTreeMap::new(),
            slots: BTreeMap::new(),
            commits: BTreeSet::new(),
            table_sections: BTreeSet::new(),
            last_producer: None,
            last_row: None,
            phase: 0,
            reserved_input: 0,
        };
        builder.check_memory()?;
        Ok(builder)
    }
    fn corrupt() -> Error {
        Error::new(
            "CORRUPT_CHECKPOINT",
            "checkpoint ordering, identity or logical counters are inconsistent",
        )
    }
    fn metadata_bytes(&self) -> u64 {
        memory::metadata_bytes(
            &self.catalog,
            &self.replacements,
            &self.producers,
            &self.slots,
        )
    }
    fn workspace_bytes(&self) -> u64 {
        ((self.commits.len() + self.table_sections.len()) * 160 + std::mem::size_of::<Self>() + 256)
            as u64
            + self
                .last_row
                .as_ref()
                .map_or(0, |(_, key)| crate::memory::value(key).saturating_add(36))
    }
    pub(crate) fn reserve_input(&mut self, bytes: u64) -> Result<()> {
        if bytes > self.limits.max_staged_bytes {
            return Err(incompatible());
        }
        self.reserved_input = bytes;
        Ok(())
    }
    fn working(&self, extra: u64) -> Result<Limits> {
        let reserved = self
            .reserved_input
            .saturating_add(self.metadata_bytes())
            .saturating_add(self.workspace_bytes())
            .saturating_add(extra);
        if reserved > self.limits.max_staged_bytes {
            return Err(incompatible());
        }
        let mut limits = self.limits.recovery();
        limits.max_staged_bytes -= reserved;
        Ok(limits)
    }
    fn check_memory(&self) -> Result<()> {
        if self
            .database
            .estimated_bytes()
            .saturating_add(self.metadata_bytes())
            > self.limits.max_state_bytes
        {
            Err(incompatible())
        } else {
            Ok(())
        }
    }
    fn receipt(&mut self, commit: u64) -> Result<()> {
        if commit == 0 || commit > self.cut || !self.commits.insert(commit) {
            return Err(Self::corrupt());
        }
        Ok(())
    }
    pub(crate) fn catalog(&mut self, record: Transition, wire_preflighted: bool) -> Result<()> {
        if self.phase != 0 {
            return Err(Self::corrupt());
        }
        let limits = self.working(memory::transition(&record).saturating_mul(2))?;
        if !wire_preflighted {
            canonical::metrics::serialized(
                &record,
                crate::journal::MAX_FRAME_BYTES - 96,
                limits.max_staged_bytes,
            )
            .map_err(checkpoint_error)?;
        }
        record.validate().map_err(checkpoint_error)?;
        let (id, replacement) = match &record {
            Transition::Catalog(payload) => (&payload.catalog_id, false),
            Transition::ViewLifecycle(payload) => {
                let id = &payload.receipt.view_id;
                let replacement = matches!(payload.request, ViewLifecycleRequest::Replace(_));
                if replacement {
                    let original = self
                        .catalog
                        .get(id)
                        .map(Arc::as_ref)
                        .ok_or_else(Self::corrupt)?;
                    if original.view_definition().is_none()
                        || matches!(original, Transition::ViewLifecycle(creation) if creation.receipt.operation_id == payload.receipt.operation_id)
                        || record
                            .commit()
                            .checked_sub(original.commit())
                            .is_none_or(|difference| {
                                difference < payload.receipt.generation.get() - 1
                            })
                    {
                        return Err(Self::corrupt());
                    }
                }
                (id, replacement)
            }
            _ => return Err(Self::corrupt()),
        };
        let retained = if replacement {
            &self.replacements
        } else {
            &self.catalog
        };
        if retained.contains_key(id) {
            return Err(Self::corrupt());
        }
        self.receipt(record.commit())?;
        self.database
            .catalog(&record, &limits)
            .map_err(checkpoint_error)?;
        let retained = if replacement {
            &mut self.replacements
        } else {
            &mut self.catalog
        };
        retained.insert(id.clone(), Arc::new(record));
        self.check_memory()
    }
    pub(crate) fn producer(&mut self, snapshot: ProducerSnapshot) -> Result<()> {
        if self.phase > 1
            || self
                .last_producer
                .as_ref()
                .is_some_and(|last| last >= &snapshot.producer_id)
        {
            return Err(Self::corrupt());
        }
        self.phase = 1;
        if snapshot.producer_id != snapshot.registration.producer_id {
            return Err(Self::corrupt());
        }
        let length = snapshot.latest_request_json.as_ref().map_or(0, String::len) as u64;
        let limits = self.working(length.saturating_mul(3).saturating_add(2048))?;
        let registration = Transition::ProducerRegistration(snapshot.registration);
        registration.validate().map_err(checkpoint_error)?;
        self.receipt(registration.commit())?;
        let high_water = snapshot.high_water_sequence.get();
        let latest = match (
            high_water,
            snapshot.latest_request_json,
            snapshot.latest_request_sha256,
            snapshot.latest_receipt,
        ) {
            (0, None, None, None) => None,
            (sequence, Some(json), Some(sha256), Some(receipt)) if sequence > 0 => {
                if registration
                    .commit()
                    .checked_add(sequence)
                    .is_none_or(|minimum| receipt.commit.get() < minimum)
                    || receipt.commit.get() > self.cut
                {
                    return Err(Self::corrupt());
                }
                canonical::metrics::input(json.as_bytes(), limits.max_staged_bytes)
                    .map_err(checkpoint_error)?;
                let value = canonical::parse_journal(&json).map_err(checkpoint_error)?;
                let request: Request =
                    serde_json::from_value(value).map_err(|_| Self::corrupt())?;
                if request_bytes(&request).map_err(checkpoint_error)? != json.as_bytes()
                    || request_sha256(&request).map_err(checkpoint_error)? != sha256
                    || receipt.operation_count.get() != request.operations.len() as u64
                    || receipt.changed_key_count.get() > receipt.operation_count.get()
                {
                    return Err(Self::corrupt());
                }
                self.validate_latest_request(&request, &receipt)?;
                self.receipt(receipt.commit.get())?;
                Some(Latest {
                    bytes: Arc::from(json.into_bytes()),
                    sha256,
                    receipt,
                })
            }
            _ => return Err(Self::corrupt()),
        };
        let id = snapshot.producer_id;
        self.last_producer = Some(id.clone());
        self.producers.insert(
            id,
            Arc::new(Producer {
                registration: Arc::new(registration),
                high_water,
                latest,
            }),
        );
        self.check_memory()
    }
    pub(crate) fn producer_slot(&mut self, slot: ProducerSlotPayload) -> Result<()> {
        let next = slot.receipt.key.slot;
        if self.phase > 2
            || self
                .slots
                .last_key_value()
                .is_some_and(|(&last, _)| next <= last)
            || self.slots.values().any(|entry| {
                entry.receipt.producer_id == slot.receipt.producer_id
                    || entry.receipt.operation_id == slot.receipt.operation_id
            })
        {
            return Err(Self::corrupt());
        }
        self.phase = 2;
        if slot.payload_version != producer_slot::VERSION
            || slot.semantic_version != producer_slot::VERSION
        {
            return Err(Error::new(
                "UNSUPPORTED_PAYLOAD_VERSION",
                "unsupported checkpoint producer slot version",
            ));
        }
        slot.validate().map_err(checkpoint_error)?;
        self.working(memory::slot_record_bytes(&slot).saturating_add(256))?;
        let producer = self
            .producers
            .get(&slot.receipt.producer_id)
            .map(Arc::as_ref);
        let commit = slot.receipt.commit.get();
        match (&slot.request.action, producer) {
            (ProducerSlotAction::Activate { definition, .. }, Some(producer)) => {
                let registered = producer.registration();
                if registered.receipt.registration_commit.get() != commit
                    || &registered.definition != definition
                {
                    return Err(Self::corrupt());
                }
            }
            (ProducerSlotAction::Adopt { .. }, Some(producer)) => {
                let registered = producer.registration();
                if registered.receipt.registration_commit.get() >= commit
                    || delivery_producer_label_matches(
                        &registered.producer_id,
                        &registered.definition.label,
                    )
                {
                    return Err(Self::corrupt());
                }
                self.receipt(commit)?;
            }
            (ProducerSlotAction::Retire { .. }, None) => self.receipt(commit)?,
            _ => return Err(Self::corrupt()),
        }
        self.slots.insert(next, Arc::new(slot));
        self.check_memory()
    }
    pub(crate) fn table(&mut self, id: &Id) -> Result<()> {
        self.phase = 3;
        if !matches!(
            self.catalog.get(id).map(Arc::as_ref),
            Some(Transition::Catalog(CatalogPayload {
                definition: CatalogDefinition::Table(_),
                ..
            }))
        ) || !self.table_sections.insert(id.clone())
        {
            return Err(Self::corrupt());
        }
        Ok(())
    }
    pub(crate) fn row(&mut self, table_id: Id, row: Row) -> Result<()> {
        // A base row needs at least one committed batch, including batches
        // whose producer has since retired.
        if self.last_row.is_none()
            && self
                .producers
                .values()
                .all(|producer| producer.high_water == 0)
            && self
                .slots
                .values()
                .all(|slot| slot.retired_batches.get() == 0)
        {
            return Err(Self::corrupt());
        }
        if self.phase != 3 || !self.table_sections.contains(&table_id) {
            return Err(Self::corrupt());
        }
        let Some(Transition::Catalog(CatalogPayload {
            definition: CatalogDefinition::Table(table),
            ..
        })) = self.catalog.get(&table_id).map(Arc::as_ref)
        else {
            return Err(Self::corrupt());
        };
        let primary = table
            .columns
            .iter()
            .position(|column| column.column_id == table.primary_key_column_id)
            .ok_or_else(Self::corrupt)?;
        let key = row.get(primary).ok_or_else(Self::corrupt)?;
        if self.last_row.as_ref().is_some_and(|(last_id, last_key)| {
            last_id > &table_id || (last_id == &table_id && last_key >= key)
        }) {
            return Err(Self::corrupt());
        }
        let mut limits = self.working(
            crate::memory::row(&row)
                .saturating_add(crate::memory::value(key))
                .saturating_add(256),
        )?;
        limits.max_state_bytes = limits.max_state_bytes.saturating_sub(self.metadata_bytes());
        let next = (table_id.clone(), key.clone());
        self.database
            .row(&table_id, row, &limits)
            .map_err(checkpoint_error)?;
        self.last_row = Some(next);
        self.check_memory()
    }
    fn validate_sparse_history(&self) -> Result<()> {
        // A retained producer sequence or view generation accounts for omitted
        // writes strictly between its creation and latest receipt. They compete
        // for free positions. Assign those intervals by earliest deadline.
        self.working(
            ((self.producers.len() + self.replacements.len() + self.slots.len()) as u64)
                .saturating_mul(96),
        )?;
        let mut active = BTreeMap::<u64, u64>::new();
        for slot in self.slots.values() {
            let omitted = slot.omitted_commits().ok_or_else(Self::corrupt)?;
            if omitted > 0 {
                active.insert(slot.receipt.commit.get(), omitted);
            }
        }
        let mut previous = 0u64;
        for &position in &self.commits {
            let mut free = position
                .checked_sub(previous)
                .and_then(|gap| gap.checked_sub(1))
                .ok_or_else(Self::corrupt)?;
            while free > 0 {
                let Some((&deadline, &needed)) = active.first_key_value() else {
                    return Err(Self::corrupt());
                };
                if deadline < position {
                    return Err(Self::corrupt());
                }
                let consumed = needed.min(free);
                free -= consumed;
                if consumed == needed {
                    active.remove(&deadline);
                } else {
                    *active.get_mut(&deadline).expect("active interval") -= consumed;
                }
            }
            if active
                .first_key_value()
                .is_some_and(|(deadline, _)| *deadline <= position)
            {
                return Err(Self::corrupt());
            }
            for producer in self.producers.values() {
                if producer.registration().receipt.registration_commit.get() == position
                    && producer.high_water > 1
                {
                    let latest = producer.latest.as_ref().ok_or_else(Self::corrupt)?;
                    if active
                        .insert(latest.receipt.commit.get(), producer.high_water - 1)
                        .is_some()
                    {
                        return Err(Self::corrupt());
                    }
                }
            }
            for (id, record) in &self.replacements {
                if self.catalog[id].commit() == position {
                    let Transition::ViewLifecycle(payload) = record.as_ref() else {
                        return Err(Self::corrupt());
                    };
                    let omitted = payload.receipt.generation.get() - 2;
                    if omitted > 0 && active.insert(record.commit(), omitted).is_some() {
                        return Err(Self::corrupt());
                    }
                }
            }
            previous = position;
        }
        if previous != self.cut || !active.is_empty() {
            return Err(Self::corrupt());
        }
        Ok(())
    }
    pub(crate) fn finish(self) -> Result<DurableState> {
        self.finish_with_work().map(|(state, _)| state)
    }
    pub(crate) fn finish_with_work(
        self,
    ) -> Result<(DurableState, crate::database::ReconstructionWork)> {
        let table_count = self
            .catalog
            .values()
            .filter(|record| {
                matches!(
                    record.as_ref(),
                    Transition::Catalog(CatalogPayload {
                        definition: CatalogDefinition::Table(_),
                        ..
                    })
                )
            })
            .count();
        if self.table_sections.len() != table_count {
            return Err(Self::corrupt());
        }
        if !self.slots.is_empty()
            && self.producers.len()
                + self
                    .slots
                    .values()
                    .filter(|slot| !slot.receipt.active)
                    .count()
                > MAX_PRODUCERS
        {
            return Err(Self::corrupt());
        }
        let mut count = self.commits.len() as u64;
        for producer in self.producers.values() {
            count = count
                .checked_add(producer.high_water.saturating_sub(1))
                .ok_or_else(Self::corrupt)?;
        }
        for record in self.replacements.values() {
            let Transition::ViewLifecycle(payload) = record.as_ref() else {
                return Err(Self::corrupt());
            };
            count = count
                .checked_add(payload.receipt.generation.get() - 2)
                .ok_or_else(Self::corrupt)?;
        }
        for slot in self.slots.values() {
            count = count
                .checked_add(slot.omitted_commits().ok_or_else(Self::corrupt)?)
                .ok_or_else(Self::corrupt)?;
        }
        if count != self.cut {
            return Err(Self::corrupt());
        }
        self.validate_sparse_history()?;
        self.check_memory()?;
        let mut limits = self.working(0)?;
        limits.max_state_bytes = limits.max_state_bytes.saturating_sub(self.metadata_bytes());
        let (database, work) = self
            .database
            .finish(self.cut, &limits)
            .map_err(checkpoint_error)?;
        Ok((
            DurableState::reconstructed(
                database,
                self.limits,
                self.catalog,
                self.replacements,
                self.producers,
                self.slots,
            ),
            work,
        ))
    }
}
