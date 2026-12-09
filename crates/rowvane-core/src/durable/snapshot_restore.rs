use super::{
    producer::{Latest, Producer},
    producer_slot::{self, ProducerSlots},
    snapshot::{checkpoint_error, incompatible},
    source::{
        MAX_SOURCE_KEYS, MAX_SOURCES, RegisteredSource, SourceRegistry, batch_payload_bytes,
        registry_bytes, revision_allocation_bytes, revision_bytes,
    },
    *,
};
use crate::{
    Error, Result, Row, Value, canonical, database::RestoreDatabase, limits::Limits,
    operators::WorkBudget,
};
use sha2::{Digest, Sha256};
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
    rolling_catalog: BTreeMap<u64, crate::sql::RollingPlan>,
    producers: BTreeMap<Id, Arc<Producer>>,
    slots: ProducerSlots,
    sources: SourceRegistry,
    commits: BTreeSet<u64>,
    table_sections: BTreeSet<Id>,
    last_producer: Option<Id>,
    last_row: Option<(Id, Value)>,
    phase: u8,
    reserved_input: u64,
}

struct RollingProof {
    start: u64,
    end: Option<u64>,
    plan: crate::sql::RollingPlan,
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
        request
            .validate_schema_version_shape()
            .map_err(checkpoint_error)?;
        let migrations = self
            .catalog
            .values()
            .any(|record| matches!(record.as_ref(), Transition::SchemaMigration(_)));
        if migrations {
            self.working(self.metadata_bytes())?;
        }
        let mut historical = BTreeMap::new();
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
            let (version, table) = if migrations {
                let (version, definition) = match historical.entry(table_id.clone()) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => entry.insert(
                        super::migration::table_definition_at(
                            &self.catalog,
                            &table_id,
                            receipt.commit.get() - 1,
                        )
                        .map_err(checkpoint_error)?,
                    ),
                };
                (*version, &*definition)
            } else {
                (1, table)
            };
            if request
                .schema_versions
                .get(&table_id)
                .map_or(1, |version| version.get())
                != version
            {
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
            rolling_catalog: BTreeMap::new(),
            producers: BTreeMap::new(),
            slots: BTreeMap::new(),
            sources: BTreeMap::new(),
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
        .saturating_add(registry_bytes(&self.sources))
    }
    fn workspace_bytes(&self) -> u64 {
        ((self.commits.len() + self.table_sections.len() + self.rolling_catalog.len()) * 160
            + std::mem::size_of::<Self>()
            - crate::database::Database::DISK_STATE_FIELDS_BYTES
            - std::mem::size_of::<u64>()
            + 256) as u64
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

    pub(crate) fn source_registration(
        &mut self,
        registration: SourceRegistrationPayload,
    ) -> Result<()> {
        if self.phase > 2
            || self.sources.len() >= MAX_SOURCES
            || self
                .sources
                .last_key_value()
                .is_some_and(|(last, _)| last >= &registration.source_id)
            || self.sources.values().any(|source| {
                source.registration.definition.table_id == registration.definition.table_id
            })
        {
            return Err(Self::corrupt());
        }
        self.phase = 2;
        registration.validate().map_err(checkpoint_error)?;
        let (table_commit, _) = self.source_table(&registration.definition.table_id)?;
        if table_commit >= registration.receipt.commit.get() {
            return Err(Self::corrupt());
        }
        self.working(1024)?;
        self.receipt(registration.receipt.commit.get())?;
        self.sources.insert(
            registration.source_id.clone(),
            Arc::new(RegisteredSource::new(Arc::new(registration))),
        );
        self.check_memory()
    }

    pub(crate) fn source_position(&mut self, payload: SourceBatchPayload) -> Result<()> {
        let Some((id, source)) = self.sources.last_key_value() else {
            return Err(Self::corrupt());
        };
        if self.phase != 2
            || id != &payload.request.source_id
            || payload.request.epoch != source.registration.epoch
            || payload.receipt.commit <= source.registration.receipt.commit
            || !source.revisions.is_empty()
            || !source.controls.is_empty()
            || source.rolling_clock.is_some()
            || payload.request.partition >= source.registration.definition.partitions
            || source.positions[payload.request.partition as usize..]
                .iter()
                .any(Option::is_some)
            || payload
                .changes
                .iter()
                .any(|change| change.table_id != source.registration.definition.table_id)
        {
            return Err(Self::corrupt());
        }
        let bytes = batch_payload_bytes(&payload);
        self.working(
            bytes
                .saturating_add(160)
                .saturating_add(payload.request.events.len() as u64 * 96),
        )?;
        payload.validate().map_err(checkpoint_error)?;
        let table = &source.registration.definition.table_id;
        let (version, schema) = self.source_schema_at(table, payload.receipt.commit.get() - 1)?;
        if version != payload.request.schema_version() {
            return Err(Self::corrupt());
        }
        let mut applied = BTreeMap::new();
        for (event, outcome) in payload.request.events.iter().zip(&payload.receipt.outcomes) {
            if event.revision.is_some()
                != (source.registration.definition.mode == SourceMode::Versioned)
                || (event.revision.is_none() && *outcome != super::SourceOutcome::Applied)
            {
                return Err(Self::corrupt());
            }
            let key = event.change.key(&schema).map_err(checkpoint_error)?;
            if *outcome == SourceOutcome::Applied {
                applied.insert(key, &event.change);
            }
        }
        for change in &payload.changes {
            for image in [&change.before, &change.after].into_iter().flatten() {
                schema.validate(image).map_err(checkpoint_error)?;
                if image[schema.primary_key()] != change.key {
                    return Err(Self::corrupt());
                }
            }
            match (applied.get(&change.key), &change.after) {
                (Some(SourceChange::Upsert { row }), Some(after)) if row == after => {}
                (Some(SourceChange::Delete { .. }), None) => {}
                _ => return Err(Self::corrupt()),
            }
        }
        let slot = payload.request.partition as usize;
        let id = payload.request.source_id.clone();
        self.receipt(payload.receipt.commit.get())?;
        let source = Arc::get_mut(self.sources.get_mut(&id).expect("validated source"))
            .expect("private source builder");
        source.estimated_bytes += bytes;
        source.positions[slot] = Some(Arc::new(payload));
        self.check_memory()
    }

    pub(crate) fn source_control(&mut self, payload: SourceControlPayload) -> Result<()> {
        use super::source_control::{fingerprint_workspace, payload_bytes};
        let Some((id, source)) = self.sources.last_key_value() else {
            return Err(Self::corrupt());
        };
        let request = &payload.request;
        if self.phase != 2
            || id != &request.source_id
            || request.epoch != source.registration.epoch
            || payload.receipt.commit <= source.registration.receipt.commit
            || !source.revisions.is_empty()
            || source.rolling_clock.is_some()
            || source
                .controls
                .last_key_value()
                .is_some_and(|(last, _)| *last >= request.partition)
        {
            return Err(Self::corrupt());
        }
        let retained = payload_bytes(&payload);
        let staging = retained.saturating_mul(2);
        let workspace = self.working(staging)?;
        let validation =
            fingerprint_workspace(request, workspace.max_staged_bytes).map_err(checkpoint_error)?;
        self.working(staging.saturating_add(validation))?;
        payload.validate().map_err(checkpoint_error)?;
        let window_only = source.registration.definition.retention == SourceRetention::WindowOnly;
        if window_only != (payload.payload_version == WINDOW_RETENTION_VERSION) {
            return Err(Self::corrupt());
        }
        let latest = source
            .position(request.partition)
            .map_err(checkpoint_error)?;
        let expected = request.expected_offset.get();
        if expected
            .checked_add(request.sequence.get())
            .is_none_or(|minimum| {
                payload.receipt.commit.get() - source.registration.receipt.commit.get() < minimum
            })
        {
            return Err(Self::corrupt());
        }
        let valid_offset = latest.map_or(expected == 0, |latest| {
            let offset = latest.receipt.offset.get();
            if payload.receipt.commit > latest.receipt.commit {
                expected == offset
            } else {
                !payload.ended() && expected < offset
            }
        });
        if !valid_offset {
            return Err(Self::corrupt());
        }
        let partition = request.partition;
        let id = id.clone();
        self.receipt(payload.receipt.commit.get())?;
        let source = self
            .sources
            .get_mut(&id)
            .and_then(Arc::get_mut)
            .ok_or_else(Self::corrupt)?;
        Arc::get_mut(&mut source.controls)
            .ok_or_else(Self::corrupt)?
            .insert(partition, Arc::new(payload));
        source.estimated_bytes = source.estimated_bytes.saturating_add(retained);
        self.check_memory()
    }

    pub(crate) fn rolling_clock(&mut self, payload: RollingClockPayload) -> Result<()> {
        use super::{rolling_clock::CLOCK_BYTES, source_control::fingerprint_workspace};
        let Some((id, source)) = self.sources.last_key_value() else {
            return Err(Self::corrupt());
        };
        if self.phase != 2
            || id != &payload.request.source_id
            || payload.request.epoch != source.registration.epoch
            || source.registration.definition.retention != SourceRetention::KeepRows
            || source.rolling_clock.is_some()
            || !source.revisions.is_empty()
            || payload
                .receipt
                .commit
                .get()
                .checked_sub(source.registration.receipt.commit.get())
                .is_none_or(|elapsed| elapsed < payload.request.sequence.get())
        {
            return Err(Self::corrupt());
        }
        let staged = CLOCK_BYTES * 2;
        let workspace = self.working(staged)?;
        let hash = fingerprint_workspace(&payload.request, workspace.max_staged_bytes)
            .map_err(checkpoint_error)?;
        self.working(staged.saturating_add(hash))?;
        payload.validate().map_err(checkpoint_error)?;
        let id = id.clone();
        self.receipt(payload.receipt.commit.get())?;
        let source = self
            .sources
            .get_mut(&id)
            .and_then(Arc::get_mut)
            .ok_or_else(Self::corrupt)?;
        source.rolling_clock = Some(Arc::new(payload));
        source.estimated_bytes = source.estimated_bytes.saturating_add(CLOCK_BYTES);
        self.check_memory()
    }

    pub(crate) fn source_revision(&mut self, id: Id, record: SourceRevision) -> Result<()> {
        let Some((last, source)) = self.sources.last_key_value() else {
            return Err(Self::corrupt());
        };
        if self.phase != 2
            || *last != id
            || source.registration.definition.mode != SourceMode::Versioned
            || (record.retirement.is_some()
                && (!record.deleted
                    || source.registration.definition.retention != SourceRetention::WindowOnly
                    || source.controls.is_empty()))
            || source.revisions.len() >= MAX_SOURCE_KEYS
            || source
                .revisions
                .keys()
                .next_back()
                .is_some_and(|key| key >= &record.key)
            || !source.positions.iter().any(Option::is_some)
            || record.sha256.len() != 64
            || !record
                .sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(Self::corrupt());
        }
        let table = source.registration.definition.table_id.as_str();
        let schema = self
            .database
            .table_schema(table)
            .map_err(checkpoint_error)?;
        let version = self
            .database
            .table_schema_version(table)
            .map_err(checkpoint_error)?;
        if record.schema_version().max(1) != record.schema_version()
            || record.schema_version() > version
        {
            return Err(Self::corrupt());
        }
        record.key.validate().map_err(checkpoint_error)?;
        if record.key.is_null()
            || record.key.data_type() != schema.columns()[schema.primary_key()].data_type
        {
            return Err(Self::corrupt());
        }
        if let Some(retirement) = &record.retirement {
            let control = source
                .controls
                .get(&retirement.partition)
                .ok_or_else(Self::corrupt)?;
            let elapsed = control
                .receipt
                .commit
                .get()
                .checked_sub(retirement.commit.get());
            let sequences = control
                .request
                .sequence
                .get()
                .checked_sub(retirement.sequence.get());
            let plausible = match (sequences, elapsed) {
                (Some(0), Some(0)) => true,
                (Some(gap), Some(elapsed)) if gap > 0 => elapsed >= gap,
                _ => false,
            };
            if !plausible
                || retirement.sequence.get() == 0
                || retirement.commit <= source.registration.receipt.commit
                || retirement.instants.is_empty()
                || retirement
                    .instants
                    .windows(2)
                    .any(|instants| instants[0].column >= instants[1].column)
                || retirement.instants.iter().any(|instant| {
                    !schema.columns().get(instant.column).is_some_and(|column| {
                        column.data_type == crate::DataType::TimestampUtc && !column.nullable
                    })
                })
            {
                return Err(Self::corrupt());
            }
        }
        let bytes = revision_bytes(&record);
        let workspace = self.working(revision_allocation_bytes(&record))?;
        let source = Arc::get_mut(self.sources.get_mut(&id).expect("validated source"))
            .expect("private source builder");
        source.retired_count += usize::from(record.retirement.is_some());
        source
            .revisions
            .build_insert(
                record.key.clone(),
                record,
                bytes,
                &mut WorkBudget::new(&workspace),
            )
            .map_err(checkpoint_error)?;
        source.estimated_bytes += bytes;
        self.check_memory()
    }

    fn source_table(&self, id: &Id) -> Result<(u64, crate::Schema)> {
        let Some(Transition::Catalog(payload)) = self.catalog.get(id).map(Arc::as_ref) else {
            return Err(Self::corrupt());
        };
        let CatalogDefinition::Table(table) = &payload.definition else {
            return Err(Self::corrupt());
        };
        Ok((
            payload.receipt.commit.get(),
            table.schema().map_err(checkpoint_error)?,
        ))
    }
    fn source_schema_at(&self, table: &Id, cut: u64) -> Result<(u64, crate::Schema)> {
        if !self
            .catalog
            .values()
            .any(|record| matches!(record.as_ref(), Transition::SchemaMigration(_)))
        {
            let (created, schema) = self.source_table(table)?;
            if created > cut {
                return Err(Self::corrupt());
            }
            return Ok((1, schema));
        }
        let (version, table) = super::migration::table_definition_at(&self.catalog, table, cut)
            .map_err(checkpoint_error)?;
        Ok((version, table.schema().map_err(checkpoint_error)?))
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
            Transition::SchemaMigration(payload) => {
                if super::migration::column_id_exists(
                    &self.catalog,
                    &payload.request.table_id,
                    &payload.request.column.column_id,
                ) {
                    return Err(Self::corrupt());
                }
                (&payload.request.operation_id, false)
            }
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
        if record
            .view_definition()
            .is_some_and(|view| view.plan_semantic_version == "9")
        {
            self.working(160)?;
            let plan = self
                .database
                .view_plan(id.as_str())
                .map_err(checkpoint_error)?;
            self.rolling_catalog.insert(
                record.commit(),
                *plan.rolling.as_deref().ok_or_else(Self::corrupt)?,
            );
        }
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
                    schema_guarded: !request.schema_versions.is_empty(),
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
        if self.phase < 3
            && self
                .catalog
                .values()
                .any(|record| matches!(record.as_ref(), Transition::SchemaMigration(_)))
        {
            let mut limits = self.working(0)?;
            limits.max_state_bytes = limits.max_state_bytes.saturating_sub(self.metadata_bytes());
            self.database
                .rebind_migrated_views(&limits)
                .map_err(checkpoint_error)?;
        }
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
            && self
                .sources
                .values()
                .all(|source| source.positions.iter().all(Option::is_none))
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
            ((self.producers.len()
                + self.replacements.len()
                + self.slots.len()
                + self
                    .sources
                    .values()
                    .map(|source| {
                        source.positions.len()
                            + 2 * source.controls.len()
                            + 2 * usize::from(source.rolling_clock.is_some())
                    })
                    .sum::<usize>()) as u64)
                .saturating_mul(96),
        )?;
        let mut active = BTreeMap::<u64, u64>::new();
        let mut after_controls = BTreeMap::<u64, (u64, u64)>::new();
        for source in self.sources.values() {
            for control in source.controls.values() {
                let control_commit = control.receipt.commit.get();
                if let Some(latest) = source
                    .position(control.request.partition)
                    .map_err(checkpoint_error)?
                    && latest.receipt.commit.get() > control_commit
                {
                    let after =
                        latest.receipt.offset.get() - 1 - control.request.expected_offset.get();
                    if after > 0 {
                        after_controls.insert(control_commit, (latest.receipt.commit.get(), after));
                    }
                }
            }
        }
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
            for source in self
                .sources
                .values()
                .filter(|source| source.registration.receipt.commit.get() == position)
            {
                for latest in source.positions.iter().flatten() {
                    let (deadline, omitted) = match source.controls.get(&latest.request.partition) {
                        Some(control) if control.receipt.commit < latest.receipt.commit => (
                            control.receipt.commit.get(),
                            control.request.expected_offset.get(),
                        ),
                        _ => (latest.receipt.commit.get(), latest.receipt.offset.get() - 1),
                    };
                    if omitted > 0 && active.insert(deadline, omitted).is_some() {
                        return Err(Self::corrupt());
                    }
                }
                for control in source.controls.values() {
                    let omitted = control.request.sequence.get() - 1;
                    if omitted > 0 {
                        let required = active.entry(control.receipt.commit.get()).or_default();
                        *required = required.checked_add(omitted).ok_or_else(Self::corrupt)?;
                    }
                }
                if let Some(clock) = &source.rolling_clock {
                    let latest = clock.receipt.commit.get();
                    let mut omitted = clock.request.sequence.get() - 1;
                    let table = &source.registration.definition.table_id;
                    let first_use = self
                        .catalog
                        .values()
                        .chain(self.replacements.values())
                        .filter(|record| {
                            record.view_definition().is_some_and(|view| {
                                view.plan_semantic_version == "9"
                                    && view.bound_table_ids.as_slice()
                                        == std::slice::from_ref(table)
                            })
                        })
                        .map(|record| record.commit())
                        .min();
                    if let Some(first_use) = first_use.filter(|use_at| *use_at < latest) {
                        omitted = omitted.checked_sub(1).ok_or_else(Self::corrupt)?;
                        let required = active.entry(first_use).or_default();
                        *required = required.checked_add(1).ok_or_else(Self::corrupt)?;
                    }
                    if omitted > 0 && active.insert(latest, omitted).is_some() {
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
                    if omitted > 0 {
                        let required = active.entry(record.commit()).or_default();
                        *required = required.checked_add(omitted).ok_or_else(Self::corrupt)?;
                    }
                }
            }
            if let Some((deadline, omitted)) = after_controls.remove(&position)
                && active.insert(deadline, omitted).is_some()
            {
                return Err(Self::corrupt());
            }
            previous = position;
        }
        if previous != self.cut || !active.is_empty() {
            return Err(Self::corrupt());
        }
        Ok(())
    }

    fn validate_retained_rolling_events(&self, source: &RegisteredSource) -> Result<()> {
        let Some(clock) = &source.rolling_clock else {
            return Ok(());
        };
        let table = &source.registration.definition.table_id;
        if self.rolling_catalog.is_empty() {
            return Ok(());
        }
        let max_plans = self.rolling_catalog.len();
        let view_bytes = (max_plans * std::mem::size_of::<RollingProof>()) as u64;
        self.working(view_bytes)?;
        let mut proofs = Vec::with_capacity(max_plans);
        let mut add = |record: &Transition, end| {
            if let Some(&plan) = self.rolling_catalog.get(&record.commit())
                && record.view_definition().is_some_and(|view| {
                    view.bound_table_ids.as_slice() == std::slice::from_ref(table)
                })
            {
                proofs.push(RollingProof {
                    start: record.commit(),
                    end,
                    plan,
                });
            }
        };
        for (id, created) in &self.catalog {
            if let Some(current) = self.replacements.get(id) {
                if matches!(current.as_ref(), Transition::ViewLifecycle(payload) if payload.receipt.generation.get() == 2)
                {
                    add(created, Some(current.commit()));
                }
                add(current, None);
            } else {
                add(created, None);
            }
        }
        if proofs.is_empty() {
            return Ok(());
        }
        let current_version = self
            .database
            .table_schema_version(table.as_str())
            .map_err(checkpoint_error)?;
        let additions_bytes = if current_version > 1 {
            current_version
                .saturating_mul(2 * std::mem::size_of::<&SchemaMigrationPayload>() as u64)
        } else {
            0
        };
        self.working(view_bytes.saturating_add(additions_bytes))?;
        let additions = if current_version > 1 {
            super::migration::schema_additions(&self.catalog, table, self.cut)
        } else {
            Vec::new()
        };
        let rows = self
            .database
            .table_rows(table.as_str())
            .map_err(checkpoint_error)?;
        let time = clock.request.instant().map_err(checkpoint_error)?;
        let latest = source
            .positions
            .iter()
            .flatten()
            .map(|batch| batch.receipt.commit)
            .max();
        for payload in source.positions.iter().flatten() {
            let cut = payload.receipt.commit.get();
            let active_proofs = || {
                proofs
                    .iter()
                    .filter(|proof| proof.start < cut && proof.end.is_none_or(|end| cut < end))
            };
            let check_base = Some(payload.receipt.commit) == latest;
            if active_proofs().next().is_none() && !check_base {
                continue;
            }
            let (version, schema) = self.source_schema_at(table, cut - 1)?;
            let limits = self.working(
                view_bytes
                    .saturating_add(additions_bytes)
                    .saturating_add(crate::memory::schema(&schema))
                    .saturating_add(payload.request.events.len() as u64 * 96),
            )?;
            let mut budget = crate::operators::WorkBudget::new(&limits);
            let applied = || {
                payload
                    .request
                    .events
                    .iter()
                    .zip(&payload.receipt.outcomes)
                    .filter_map(|(event, outcome)| {
                        (*outcome == SourceOutcome::Applied).then_some(&event.change)
                    })
            };
            let mut images = BTreeMap::new();
            // Keys omitted from the normalized changes ended where they started.
            for change in applied() {
                images.insert(change.key(&schema).map_err(checkpoint_error)?, change.row());
            }
            if check_base {
                for (key, after) in &images {
                    match (rows.get(key), after) {
                        (None, None) => {}
                        (Some(current), Some(recorded))
                            if super::source::row_at_schema(
                                current,
                                current_version,
                                version,
                                &additions,
                                &mut budget,
                            )
                            .map_err(checkpoint_error)?
                                == Some(recorded.as_slice()) => {}
                        _ => return Err(Self::corrupt()),
                    }
                }
            }
            for change in &payload.changes {
                images.insert(&change.key, change.before.as_ref());
            }
            for change in applied() {
                let after = change.row();
                let before = images
                    .insert(change.key(&schema).map_err(checkpoint_error)?, after)
                    .flatten();
                for proof in active_proofs() {
                    // A later retained clock only supplies an upper bound on the old clock.
                    proof
                        .plan
                        .validate_change(
                            before,
                            after,
                            time,
                            payload.receipt.commit > clock.receipt.commit,
                            &mut budget,
                        )
                        .map_err(checkpoint_error)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<DurableState> {
        self.finish_with_work(None).map(|(state, _)| state)
    }
    pub(crate) fn set_cold_counts(&mut self, counts: BTreeMap<String, usize>) -> Result<()> {
        if !self.sources.is_empty()
            || (counts.values().any(|count| *count > 0)
                && self
                    .producers
                    .values()
                    .all(|producer| producer.high_water == 0)
                && self
                    .slots
                    .values()
                    .all(|slot| slot.retired_batches.get() == 0))
        {
            return Err(Self::corrupt());
        }
        self.database.set_cold_counts(counts)?;
        self.check_memory()
    }
    pub(crate) fn cold_schema_version(&self, table: &str) -> Result<u64> {
        self.database.table_schema_version(table)
    }
    pub(crate) fn finish_with_work(
        mut self,
        cold_rows: Option<&mut crate::database::VisitBaseRows<'_>>,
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
        for latest in self
            .sources
            .values()
            .flat_map(|source| source.positions.iter().flatten())
        {
            count = count
                .checked_add(latest.receipt.offset.get() - 1)
                .ok_or_else(Self::corrupt)?;
        }
        for control in self
            .sources
            .values()
            .flat_map(|source| source.controls.values())
        {
            count = count
                .checked_add(control.request.sequence.get() - 1)
                .ok_or_else(Self::corrupt)?;
        }
        for clock in self
            .sources
            .values()
            .filter_map(|source| source.rolling_clock.as_deref())
        {
            count = count
                .checked_add(clock.request.sequence.get() - 1)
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
        for latest in self
            .producers
            .values()
            .filter_map(|producer| producer.latest.as_ref())
        {
            let older_sources = || {
                self.sources
                    .values()
                    .filter(|source| source.registration.receipt.commit < latest.receipt.commit)
            };
            if older_sources().next().is_none() {
                continue;
            }
            let bytes = &latest.bytes;
            let limits = self.working(bytes.len() as u64 * 3 + 2048)?;
            canonical::metrics::input(bytes, limits.max_staged_bytes).map_err(checkpoint_error)?;
            let text = std::str::from_utf8(bytes).map_err(|_| Self::corrupt())?;
            let request: Request =
                serde_json::from_value(canonical::parse_journal(text).map_err(checkpoint_error)?)
                    .map_err(|_| Self::corrupt())?;
            for op in &request.operations {
                use crate::database::Mutation;
                let table = match op {
                    Mutation::Insert { table_id, .. }
                    | Mutation::Upsert { table_id, .. }
                    | Mutation::Delete { table_id, .. } => table_id,
                };
                if older_sources()
                    .any(|source| source.registration.definition.table_id.as_str() == table)
                {
                    return Err(Self::corrupt());
                }
            }
        }
        for record in self.catalog.values().chain(self.replacements.values()) {
            if let Some(view) = record.view_definition()
                && matches!(view.plan_semantic_version.as_str(), "7" | "9")
            {
                let [table] = view.bound_table_ids.as_slice() else {
                    return Err(Self::corrupt());
                };
                if !self.sources.values().any(|source| {
                    &source.registration.definition.table_id == table
                        && source.registration.receipt.commit.get() < record.commit()
                        && (view.plan_semantic_version != "9" || source.rolling_clock.is_some())
                }) {
                    return Err(Self::corrupt());
                }
            }
        }
        for source in self.sources.values() {
            if let Some(clock) = &source.rolling_clock {
                self.validate_retained_rolling_events(source)?;
                let mut limits = self.working(256)?;
                limits.max_state_bytes =
                    limits.max_state_bytes.saturating_sub(self.metadata_bytes());
                self.database
                    .rolling_clock(
                        source.registration.definition.table_id.as_str(),
                        clock.request.instant().map_err(checkpoint_error)?,
                        &limits,
                    )
                    .map_err(checkpoint_error)?;
            }
            if let Some(watermark) = source.clock().watermark {
                let mut limits = self.working(256)?;
                limits.max_state_bytes =
                    limits.max_state_bytes.saturating_sub(self.metadata_bytes());
                self.database
                    .source_watermark(
                        source.registration.definition.table_id.as_str(),
                        watermark,
                        &limits,
                    )
                    .map_err(checkpoint_error)?;
            }
        }
        let mut limits = self.working(0)?;
        limits.max_state_bytes = limits.max_state_bytes.saturating_sub(self.metadata_bytes());
        let (database, work) = self
            .database
            .finish(self.cut, &limits, cold_rows)
            .map_err(checkpoint_error)?;
        for source in self.sources.values() {
            let table = source.registration.definition.table_id.as_str();
            if source.registration.definition.retention == SourceRetention::WindowOnly {
                Self::validate_retirement(
                    source,
                    table,
                    &database,
                    &self.commits,
                    limits.max_staged_bytes,
                )?;
            }
            let rows = database
                .table_rows(source.registration.definition.table_id.as_str())
                .map_err(checkpoint_error)?;
            if !rows.is_empty() && source.positions.iter().all(Option::is_none) {
                return Err(Self::corrupt());
            }
            if source.registration.definition.mode != SourceMode::Versioned {
                continue;
            }
            let primary = database
                .table_schema(table)
                .map_err(checkpoint_error)?
                .primary_key();
            let current_version = database
                .table_schema_version(table)
                .map_err(checkpoint_error)?;
            let mut work_limits = limits.clone();
            if current_version > 1 {
                let bytes = current_version
                    .saturating_mul(2 * std::mem::size_of::<&SchemaMigrationPayload>() as u64);
                work_limits.max_staged_bytes = work_limits
                    .max_staged_bytes
                    .checked_sub(bytes)
                    .ok_or_else(incompatible)?;
            }
            let additions = if current_version > 1 {
                super::migration::schema_additions(
                    &self.catalog,
                    &source.registration.definition.table_id,
                    self.cut,
                )
            } else {
                Vec::new()
            };
            for payload in source.positions.iter().flatten() {
                let event_version = payload.request.schema_version();
                for (event, outcome) in payload.request.events.iter().zip(&payload.receipt.outcomes)
                {
                    let key = match &event.change {
                        SourceChange::Upsert { row } => {
                            row.get(primary).ok_or_else(Self::corrupt)?
                        }
                        SourceChange::Delete { key } => key,
                    };
                    let marker = source.revisions.get(key).ok_or_else(Self::corrupt)?;
                    let revision = event.revision.ok_or_else(Self::corrupt)?;
                    if marker.revision == revision
                        && let Some(retirement) = &marker.retirement
                    {
                        let SourceChange::Upsert { row } = &event.change else {
                            return Err(Self::corrupt());
                        };
                        if (payload.receipt.commit >= retirement.commit
                            && *outcome == SourceOutcome::Applied)
                            || retirement.instants.iter().any(|instant| {
                                row.get(instant.column).or_else(|| {
                                    let added = instant.column.checked_sub(row.len())?;
                                    let version = event_version.checked_add(added as u64 + 1)?;
                                    additions
                                        .iter()
                                        .find(|migration| {
                                            migration.receipt.schema_version.get() == version
                                        })
                                        .and_then(|migration| migration.request.default.as_ref())
                                }) != Some(&Value::TimestampUtc(Some(instant.timestamp)))
                            })
                        {
                            return Err(Self::corrupt());
                        }
                    }
                    if marker.revision < revision {
                        return Err(Self::corrupt());
                    }
                    if marker.revision == revision {
                        let recorded_version = marker.schema_version();
                        if *outcome == SourceOutcome::Stale
                            || recorded_version > event_version
                            || (*outcome == SourceOutcome::Applied
                                && recorded_version != event_version)
                        {
                            return Err(Self::corrupt());
                        }
                        let mut budget = crate::operators::WorkBudget::new(&work_limits);
                        let digest = super::source::revision_fingerprint(
                            &event.change,
                            event_version,
                            recorded_version,
                            &additions,
                            &mut budget,
                        )
                        .map_err(checkpoint_error)?;
                        if digest.as_deref() != Some(&marker.sha256) {
                            return Err(Self::corrupt());
                        }
                    }
                }
            }
            if rows.len()
                != source
                    .revisions
                    .values()
                    .filter(|record| !record.deleted)
                    .count()
            {
                return Err(Self::corrupt());
            }
            for (key, revision) in source.revisions.iter() {
                let mut budget = crate::operators::WorkBudget::new(&work_limits);
                let change = match (revision.deleted, rows.get(key)) {
                    (true, None) if revision.retirement.is_some() => continue,
                    (true, None) => SourceChange::Delete { key: key.clone() },
                    (false, Some(row)) => {
                        let original = super::source::row_at_schema(
                            row,
                            current_version,
                            revision.schema_version(),
                            &additions,
                            &mut budget,
                        )
                        .map_err(checkpoint_error)?
                        .ok_or_else(Self::corrupt)?;
                        budget
                            .reserve_bytes(crate::memory::row(row))
                            .map_err(checkpoint_error)?;
                        SourceChange::Upsert {
                            row: original.to_vec(),
                        }
                    }
                    _ => return Err(Self::corrupt()),
                };
                if super::codec::canonical_request_sha256(&change).map_err(checkpoint_error)?
                    != revision.sha256
                {
                    return Err(Self::corrupt());
                }
            }
        }
        Ok((
            DurableState::reconstructed(
                database,
                self.limits,
                self.catalog,
                self.replacements,
                self.producers,
                self.slots,
                self.sources,
            ),
            work,
        ))
    }

    fn validate_retirement(
        source: &RegisteredSource,
        table: &str,
        database: &crate::database::Database,
        commits: &BTreeSet<u64>,
        available: u64,
    ) -> Result<()> {
        use super::source_control::{hash_retired_revision, retirement_digest};
        use crate::window::WindowPhase;
        let frontier = source.clock().watermark;
        if database.has_unwindowed_view_on(table) {
            return Err(Self::corrupt());
        }
        let window_count = database.windows_on(table).count();
        if source.retired_count > 0 && (frontier.is_none() || window_count == 0) {
            return Err(Self::corrupt());
        }
        let scratch = source.controls.len() * (std::mem::size_of::<Sha256>() + 144)
            + window_count * std::mem::size_of::<&crate::sql::WindowPlan>();
        if scratch as u64 > available {
            return Err(incompatible());
        }
        let windows: Vec<_> = database.windows_on(table).collect();
        let mut checks: BTreeMap<_, _> = source
            .controls
            .values()
            .map(|control| {
                (
                    control.receipt.commit,
                    (control.retirement.as_ref(), 0u64, retirement_digest()),
                )
            })
            .collect();
        for marker in source.revisions.values() {
            let Some(retirement) = &marker.retirement else {
                continue;
            };
            for window in &windows {
                let index = retirement
                    .instants
                    .binary_search_by_key(&window.input_column, |instant| instant.column)
                    .map_err(|_| Self::corrupt())?;
                let bounds = window
                    .geometry
                    .bounds(retirement.instants[index].timestamp)
                    .map_err(checkpoint_error)?;
                if window.geometry.phase(bounds, frontier) != WindowPhase::Expired {
                    return Err(Self::corrupt());
                }
            }
            if let Some((_, count, digest)) = checks.get_mut(&retirement.commit) {
                *count += 1;
                hash_retired_revision(digest, marker, &retirement.instants)
                    .map_err(checkpoint_error)?;
            } else if commits.contains(&retirement.commit.get()) {
                return Err(Self::corrupt());
            }
        }
        for (_, (expected, count, digest)) in checks {
            match expected {
                None if count == 0 => {}
                Some(expected)
                    if expected.count.get() == count
                        && expected.sha256 == format!("{:x}", digest.finalize()) => {}
                _ => return Err(Self::corrupt()),
            }
        }
        Ok(())
    }
}
