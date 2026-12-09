use super::{
    memory::metadata_bytes, producer::Producer, producer_slot::ProducerSlots,
    source::SourceRegistry, *,
};
use crate::{
    Error, Result,
    database::{Database, PreparedBatch, PreparedCatalog},
    limits::Limits,
    operators::WorkBudget,
};
use std::{collections::BTreeMap, sync::Arc};
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DurableReceipt {
    Catalog(CommitReceipt),
    Producer(RegistrationReceipt),
    ProducerSlot(ProducerSlotReceipt),
    Data(StableReceipt),
    ViewLifecycle(ViewLifecycleReceipt),
    SourceRegistration(CommitReceipt),
    Source(SourceReceipt),
    SourceControl(CommitReceipt),
    RollingClock(CommitReceipt),
    SchemaMigration(SchemaMigrationReceipt),
}
impl DurableReceipt {
    pub fn commit(&self) -> u64 {
        match self {
            Self::Catalog(r) => r.commit.get(),
            Self::Producer(r) => r.registration_commit.get(),
            Self::ProducerSlot(r) => r.commit.get(),
            Self::Data(r) => r.commit.get(),
            Self::ViewLifecycle(r) => r.commit.get(),
            Self::SourceRegistration(r) => r.commit.get(),
            Self::Source(r) => r.commit.get(),
            Self::SourceControl(r) | Self::RollingClock(r) => r.commit.get(),
            Self::SchemaMigration(r) => r.commit.get(),
        }
    }
    pub(super) fn from_transition(t: &Transition) -> Self {
        match t {
            Transition::Catalog(p) => Self::Catalog(p.receipt.clone()),
            Transition::ProducerRegistration(p) => Self::Producer(p.receipt.clone()),
            Transition::ProducerSlot(p) => Self::ProducerSlot(p.receipt.clone()),
            Transition::DataBatch(p) => Self::Data(p.receipt.clone()),
            Transition::ViewLifecycle(p) => Self::ViewLifecycle(p.receipt.clone()),
            Transition::SourceRegistration(p) => Self::SourceRegistration(p.receipt.clone()),
            Transition::SourceBatch(p) => Self::Source(p.receipt.clone()),
            Transition::SourceControl(p) => Self::SourceControl(p.receipt.clone()),
            Transition::RollingClock(p) => Self::RollingClock(p.receipt.clone()),
            Transition::SchemaMigration(p) => Self::SchemaMigration(p.receipt.clone()),
        }
    }
}
#[derive(Debug)]
pub enum DurablePreparation {
    Existing(DurableReceipt),
    Pending(Box<PreparedTransition>),
}
#[derive(Debug)]
pub(super) enum EngineCandidate {
    Catalog(PreparedCatalog),
    Data(PreparedBatch),
}
impl EngineCandidate {
    fn database(&self) -> &Database {
        match self {
            Self::Catalog(c) => c.database(),
            Self::Data(c) => c.database(),
        }
    }
}
#[derive(Debug)]
pub struct PreparedTransition {
    base_commit: u64,
    base_root: Arc<()>,
    next_root: Arc<()>,
    engine: EngineCandidate,
    catalog: BTreeMap<Id, Arc<Transition>>,
    replacements: BTreeMap<Id, Arc<Transition>>,
    producers: BTreeMap<Id, Arc<Producer>>,
    slots: Arc<ProducerSlots>,
    sources: Arc<SourceRegistry>,
    transition: Arc<Transition>,
    receipt: DurableReceipt,
    staged_bytes: u64,
    work_units: u64,
    state_bytes: u64,
}
impl PreparedTransition {
    pub(crate) fn changes(&self) -> &[crate::database::NormalizedChange] {
        match &self.engine {
            EngineCandidate::Data(candidate) => candidate.changes(),
            EngineCandidate::Catalog(_) => &[],
        }
    }

    pub(crate) fn checkpoint_source(&self) -> super::snapshot::CheckpointSource<'_> {
        super::snapshot::CheckpointSource {
            database: self.engine.database(),
            catalog: &self.catalog,
            replacements: &self.replacements,
            producers: &self.producers,
            slots: &self.slots,
            sources: &self.sources,
            max_staged_bytes: u64::MAX,
        }
    }
    pub fn transition(&self) -> &Transition {
        &self.transition
    }
    pub fn receipt(&self) -> &DurableReceipt {
        &self.receipt
    }
    pub(crate) fn source_control_projection(&self) -> Option<SourceControlProjection> {
        let Transition::SourceControl(payload) = self.transition() else {
            return None;
        };
        let source = self.sources.get(&payload.request.source_id)?;
        Some(SourceControlProjection {
            partition_ended: payload.ended(),
            clock: source.clock(),
            retired_rows: payload
                .retirement
                .as_ref()
                .map_or(DecimalU64::new(0), |summary| summary.count),
        })
    }
    pub fn staged_bytes_estimate(&self) -> u64 {
        self.staged_bytes
    }
    pub fn work_units(&self) -> u64 {
        self.work_units
    }
    pub fn state_bytes_estimate(&self) -> u64 {
        self.state_bytes
    }
}
#[derive(Clone, Debug)]
pub struct DurableState {
    pub(super) database: Database,
    pub(super) limits: Limits,
    pub(super) catalog: BTreeMap<Id, Arc<Transition>>,
    pub(super) replacements: BTreeMap<Id, Arc<Transition>>,
    pub(super) producers: BTreeMap<Id, Arc<Producer>>,
    pub(super) slots: Arc<ProducerSlots>,
    pub(super) sources: Arc<SourceRegistry>,
    root: Arc<()>,
}
impl DurableState {
    pub(crate) fn estimated_clone_bytes(&self) -> u64 {
        self.database.estimated_clone_bytes().saturating_add(
            512 + (self.catalog.len() + self.replacements.len() + self.producers.len()) as u64
                * 192,
        )
    }
    pub(crate) fn evict_base_rows(&mut self) {
        self.database.evict_base_rows();
    }
    pub(super) fn reconstructed(
        database: Database,
        limits: Limits,
        catalog: BTreeMap<Id, Arc<Transition>>,
        replacements: BTreeMap<Id, Arc<Transition>>,
        producers: BTreeMap<Id, Arc<Producer>>,
        slots: ProducerSlots,
        sources: SourceRegistry,
    ) -> Self {
        Self {
            database,
            limits,
            catalog,
            replacements,
            producers,
            slots: Arc::new(slots),
            sources: Arc::new(sources),
            root: Arc::new(()),
        }
    }
    pub fn new(limits: Limits) -> Self {
        Self {
            database: Database::new(limits.clone()),
            limits,
            catalog: BTreeMap::new(),
            replacements: BTreeMap::new(),
            producers: BTreeMap::new(),
            slots: Arc::default(),
            sources: Arc::default(),
            root: Arc::new(()),
        }
    }
    pub fn commit(&self) -> u64 {
        self.database.commit()
    }
    pub fn catalog_operations(&self) -> impl ExactSizeIterator<Item = &Transition> {
        self.catalog.values().map(Arc::as_ref)
    }
    pub fn catalog_views(&self) -> impl Iterator<Item = (&Id, &ViewDefinition, u64)> {
        self.catalog.iter().filter_map(|(id, creation)| {
            let current = self.replacements.get(id).unwrap_or(creation).as_ref();
            let definition = current.view_definition()?;
            let generation = match current {
                Transition::ViewLifecycle(payload) => payload.receipt.generation.get(),
                _ => 1,
            };
            Some((id, definition, generation))
        })
    }
    pub fn database(&self) -> &Database {
        &self.database
    }
    pub(crate) fn state_bytes_estimate(&self) -> u64 {
        self.database
            .estimated_bytes()
            .saturating_add(metadata_bytes(
                &self.catalog,
                &self.replacements,
                &self.producers,
                &self.slots,
            ))
            .saturating_add(source::registry_bytes(&self.sources))
    }
    pub fn publish(&mut self, candidate: PreparedTransition) -> Result<DurableReceipt> {
        let (next, receipt) = self.complete(candidate)?;
        *self = next;
        Ok(receipt)
    }
    pub(crate) fn complete(&self, candidate: PreparedTransition) -> Result<(Self, DurableReceipt)> {
        if candidate.base_commit != self.commit() || !Arc::ptr_eq(&candidate.base_root, &self.root)
        {
            return Err(Error::new(
                "CONFLICT",
                "durable candidate is based on another published root",
            ));
        }
        let database = match candidate.engine {
            EngineCandidate::Catalog(c) => self.database.complete_catalog(c)?.0,
            EngineCandidate::Data(c) => self.database.complete_batch(c)?.0,
        };
        let next = Self {
            database,
            limits: self.limits.clone(),
            catalog: candidate.catalog,
            replacements: candidate.replacements,
            producers: candidate.producers,
            slots: candidate.slots,
            sources: candidate.sources,
            root: candidate.next_root,
        };
        Ok((next, candidate.receipt))
    }
    pub(super) fn budget(&self, recovery: bool) -> Result<WorkBudget> {
        let limits = if recovery {
            self.limits.recovery()
        } else {
            self.limits.clone()
        };
        self.budget_with_limits(&limits)
    }
    pub(super) fn budget_with_limits(&self, limits: &Limits) -> Result<WorkBudget> {
        let mut budget = WorkBudget::new(limits);
        let metadata_entries = self.catalog.len() + self.replacements.len() + self.producers.len();
        budget.charge((1 + metadata_entries) as u64)?;
        let candidate = std::mem::size_of::<PreparedTransition>() + 64;
        let disk_fields = if self.database.uses_cold_rows() {
            0
        } else {
            Database::DISK_STATE_FIELDS_BYTES
        };
        budget.reserve_bytes((candidate - disk_fields) as u64)?;
        budget.reserve_bytes(
            (metadata_entries * (std::mem::size_of::<(Id, Arc<Transition>)>() + 36 + 80)) as u64,
        )?;
        Ok(budget)
    }
    pub(super) fn core_limits(&self, budget: &WorkBudget, recovery: bool) -> Limits {
        let limits = if recovery {
            self.limits.recovery()
        } else {
            self.limits.clone()
        };
        Self::remaining_limits(budget, limits)
    }
    pub(super) fn remaining_limits(budget: &WorkBudget, mut limits: Limits) -> Limits {
        limits.max_staged_bytes = limits
            .max_staged_bytes
            .saturating_sub(budget.staged_bytes());
        limits.max_work = limits.max_work.saturating_sub(budget.used());
        limits
    }
    pub(super) fn finish(
        &self,
        engine: EngineCandidate,
        transition: Arc<Transition>,
        catalog: BTreeMap<Id, Arc<Transition>>,
        producers: BTreeMap<Id, Arc<Producer>>,
        budget: WorkBudget,
    ) -> Result<DurablePreparation> {
        self.finish_with_slots(
            engine,
            transition,
            catalog,
            producers,
            self.slots.clone(),
            budget,
        )
    }
    pub(super) fn finish_with_slots(
        &self,
        engine: EngineCandidate,
        transition: Arc<Transition>,
        catalog: BTreeMap<Id, Arc<Transition>>,
        producers: BTreeMap<Id, Arc<Producer>>,
        slots: Arc<ProducerSlots>,
        budget: WorkBudget,
    ) -> Result<DurablePreparation> {
        self.finish_with_metadata(
            engine,
            transition,
            catalog,
            producers,
            (slots, self.sources.clone()),
            budget,
        )
    }

    pub(super) fn finish_with_metadata(
        &self,
        engine: EngineCandidate,
        transition: Arc<Transition>,
        catalog: BTreeMap<Id, Arc<Transition>>,
        producers: BTreeMap<Id, Arc<Producer>>,
        (slots, sources): (Arc<ProducerSlots>, Arc<SourceRegistry>),
        budget: WorkBudget,
    ) -> Result<DurablePreparation> {
        transition.validate()?;
        let mut replacements = self.replacements.clone();
        if let Transition::ViewLifecycle(payload) = transition.as_ref()
            && matches!(payload.request, ViewLifecycleRequest::Replace(_))
        {
            replacements.insert(payload.receipt.view_id.clone(), transition.clone());
        }
        let size = engine
            .database()
            .estimated_bytes()
            .saturating_add(metadata_bytes(&catalog, &replacements, &producers, &slots))
            .saturating_add(source::registry_bytes(&sources));
        if size > self.limits.max_state_bytes {
            return Err(Error::new(
                "MEMORY_LIMIT",
                "complete durable candidate exceeds state byte estimate",
            ));
        }
        let receipt = DurableReceipt::from_transition(&transition);
        Ok(DurablePreparation::Pending(Box::new(PreparedTransition {
            base_commit: self.commit(),
            base_root: self.root.clone(),
            next_root: Arc::new(()),
            engine,
            catalog,
            replacements,
            producers,
            slots,
            sources,
            transition,
            receipt,
            staged_bytes: budget.staged_bytes(),
            work_units: budget.used(),
            state_bytes: size,
        })))
    }
}
