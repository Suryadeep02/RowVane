use super::*;
use crate::{Error, Result};
impl DurableState {
    /// Apply only validated committed history into a private recovering root.
    /// The owning store must finish the complete required WAL and sync repairs
    /// before exposing this state or accepting new work.
    pub fn apply_replay(&mut self, transition: &Transition, commit: u64) -> Result<()> {
        self.apply_replay_reserved(transition, commit, 0)
    }
    pub(crate) fn apply_replay_reserved(
        &mut self,
        transition: &Transition,
        commit: u64,
        reserved: u64,
    ) -> Result<()> {
        let candidate = self.prepare_replay_reserved(transition, commit, reserved)?;
        self.publish(candidate).map(|_| ())
    }
    pub(crate) fn prepare_replay_reserved(
        &mut self,
        transition: &Transition,
        commit: u64,
        reserved: u64,
    ) -> Result<PreparedTransition> {
        let previous_limit = self.limits.max_staged_bytes;
        self.limits.max_staged_bytes = previous_limit.saturating_sub(reserved);
        let result = self.prepare_replay(transition, commit);
        self.limits.max_staged_bytes = previous_limit;
        result
    }
    pub(crate) fn prepare_replay(
        &self,
        transition: &Transition,
        commit: u64,
    ) -> Result<PreparedTransition> {
        if self.commit().checked_add(1) != Some(commit) || transition.commit() != commit {
            return Err(Error::new(
                "REPLAY_ORDER",
                "replay commit is not the next consecutive history position",
            ));
        }
        let result = (|| {
            crate::canonical::metrics::serialized(
                transition,
                crate::journal::MAX_FRAME_BYTES - 96,
                self.limits.max_staged_bytes,
            )?;
            transition.validate()?;
            let preparation = match transition {
                Transition::Catalog(p) => match &p.definition {
                    CatalogDefinition::Table(definition) => {
                        self.prepare_table_mode(p.catalog_id.clone(), definition.clone(), true)?
                    }
                    CatalogDefinition::View(definition) => self.prepare_view_mode(
                        p.catalog_id.clone(),
                        definition.name.clone(),
                        definition.sql.clone(),
                        true,
                    )?,
                },
                Transition::ProducerRegistration(p) => {
                    self.prepare_producer_mode(p.producer_id.clone(), p.definition.clone(), true)?
                }
                Transition::ProducerSlot(p) => {
                    self.prepare_producer_slot_mode(p.request.clone(), true)?
                }
                Transition::DataBatch(p) => self.prepare_submit_mode(
                    &p.producer_id,
                    p.slot,
                    p.sequence.get(),
                    p.request.clone(),
                    true,
                )?,
                Transition::ViewLifecycle(p) => {
                    self.prepare_view_lifecycle_mode(p.request.clone(), true, || Ok(()))?
                }
                Transition::SourceRegistration(p) => self.prepare_source_registration(
                    p.source_id.clone(),
                    p.definition.clone(),
                    true,
                )?,
                Transition::SourceBatch(p) => self.prepare_source_batch(p.request.clone(), true)?,
                Transition::SourceControl(p) => {
                    self.prepare_source_control(p.request.clone(), true)?
                }
                Transition::RollingClock(p) => {
                    self.prepare_rolling_clock(p.request.clone(), true)?
                }
                Transition::SchemaMigration(p) => {
                    self.prepare_schema_migration(p.request.clone(), true, || Ok(()))?
                }
            };
            let DurablePreparation::Pending(candidate) = preparation else {
                return Err(Error::new(
                    "REPLAY_MISMATCH",
                    "committed record repeats an existing logical identity",
                ));
            };
            // Valid typed equality is equivalent to canonical equality; avoid
            // materializing two full JSON trees/byte buffers just to compare.
            if candidate.transition() != transition {
                return Err(Error::new(
                    "REPLAY_MISMATCH",
                    "recomputed effects or bound definitions differ from committed history",
                ));
            }
            Ok(*candidate)
        })();
        result.map_err(|error| {
            if error.code=="MEMORY_LIMIT" {Error::new("RECOVERY_RESOURCE_INCOMPATIBLE","current memory budgets cannot reconstruct committed history; preserve the storage and provide adequate resources")}
            else if error.code.starts_with("UNSUPPORTED_")||error.code=="REPLAY_MISMATCH" {error}
            else {Error::new("REPLAY_MISMATCH","committed transition cannot be reconstructed under its declared semantics")}
        })
    }
}
