use super::*;
use crate::{
    Error, Result,
    checkpoint::{CheckpointBudget, measure_candidate, measure_checkpoint},
    durable::PreparedTransition,
    journal::Frame,
};
impl<F: StorageFs> EngineStore<F> {
    pub(super) fn maintain_before_append(
        &mut self,
        candidate: &PreparedTransition,
        frame: &mut Frame,
    ) -> Result<()> {
        // The prepared private root and canonical payload remain owned while
        // checkpointing the unchanged published root. They are not free space.
        let retained = candidate
            .staged_bytes_estimate()
            .saturating_add(frame.payload.capacity() as u64)
            .saturating_add(256);
        let budget = CheckpointBudget {
            max_staged_bytes: self
                .options
                .limits
                .max_staged_bytes
                .saturating_sub(retained)
                .saturating_sub(8192),
        };
        let future = measure_candidate(self.directory.instance_id(), candidate, budget)?;
        let current = self.directory.metadata.current();
        let frame_bytes = (frame.payload.len() as u64).saturating_add(96);
        let over_ceiling = self
            .writer
            .position()
            .checked_add(frame_bytes)
            .is_none_or(|end| end > self.options.max_wal_bytes);
        if over_ceiling
            && self
                .directory
                .wal_header_bytes()
                .checked_add(frame_bytes)
                .is_none_or(|minimum| minimum > self.options.max_wal_bytes)
        {
            return Err(capacity());
        }
        let due = (self.options.checkpoint_wal_bytes != 0
            && self.writer.position() >= self.options.checkpoint_wal_bytes)
            || (self.options.checkpoint_commits != 0
                && self
                    .state
                    .commit()
                    .saturating_sub(current.checkpoint.commit.get())
                    >= self.options.checkpoint_commits)
            || over_ceiling;
        let mut needed = future.bytes;
        if due && self.state.commit() != current.checkpoint.commit.get() {
            needed = needed
                .max(measure_checkpoint(self.directory.instance_id(), &self.state, budget)?.bytes);
        }
        let reserve = needed
            .saturating_add(self.options.max_payload_bytes as u64)
            .saturating_add(96)
            .max(self.options.minimum_free_bytes);
        if self.directory.fs.available_space()? < reserve {
            return Err(capacity());
        }
        if due {
            match self.checkpoint_reserved(retained) {
                CheckpointOutcome::Completed(_) => {}
                CheckpointOutcome::Rejected(error) => return Err(error),
                CheckpointOutcome::Unknown(error) => {
                    return Err(Error::new(
                        "CHECKPOINT_MAINTENANCE_FAILED",
                        format!(
                            "new request was not appended; checkpoint maintenance failed ({}); recover before retrying the same identity",
                            error.code
                        ),
                    ));
                }
            }
        }
        if self
            .writer
            .position()
            .checked_add(frame_bytes)
            .is_none_or(|end| end > self.options.max_wal_bytes)
        {
            return Err(capacity());
        }
        frame.generation = self.directory.metadata.current().wal.generation.get();
        Ok(())
    }
}
fn capacity() -> Error {
    Error::new(
        "DISK_BUDGET_EXCEEDED",
        "WAL ceiling or advisory checkpoint-plus-frame reserve cannot admit this request",
    )
}
