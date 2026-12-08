use super::*;
use crate::{
    Error, Result,
    checkpoint::{CheckpointBudget, CheckpointSize},
    durable::PreparedTransition,
    journal::Frame,
};
impl<F: StorageFs> EngineStore<F> {
    pub(super) fn journal_envelope_overhead(&self) -> usize {
        if self.options.workspace_key.is_some() {
            crate::privacy::JOURNAL_ENVELOPE_BYTES
        } else {
            0
        }
    }
    pub(super) fn stored_checkpoint_bytes(&self, plaintext: u64) -> u64 {
        if self.options.workspace_key.is_some() {
            crate::privacy::checkpoint_wire_bytes(plaintext)
        } else {
            plaintext
        }
    }

    pub(super) fn maintain_before_append(
        &mut self,
        candidate: &PreparedTransition,
        frame: &mut Frame,
        segment_root: Option<&segments::SegmentRoot>,
    ) -> Result<CheckpointSize> {
        // The prepared private root and canonical payload remain owned while
        // checkpointing the unchanged published root. They are not free space.
        let retained = candidate
            .staged_bytes_estimate()
            .saturating_add(frame.payload.capacity() as u64)
            .saturating_add(256)
            .saturating_add(self.checkpoint_size.estimated_bytes().saturating_mul(2));
        let budget = CheckpointBudget {
            max_staged_bytes: self
                .options
                .limits
                .max_staged_bytes
                .saturating_sub(retained)
                .saturating_sub(8192),
        };
        let future =
            self.checkpoint_size
                .candidate(&self.state, candidate, budget.max_staged_bytes)?;
        let future_bytes = self.stored_checkpoint_bytes(
            future.bytes_with_root(budget.max_staged_bytes, segment_root)?,
        );
        if candidate
            .state_bytes_estimate()
            .saturating_add(future.estimated_bytes())
            > self.options.limits.max_state_bytes
        {
            return Err(Error::new(
                "MEMORY_LIMIT",
                "checkpoint size metadata exceeds candidate state estimate",
            ));
        }
        let current = self.directory.metadata.current();
        let frame_bytes = (frame.payload.len() as u64)
            .saturating_add(96 + self.journal_envelope_overhead() as u64);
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
        let mut needed = future_bytes;
        if due && self.state.commit() != current.checkpoint.commit.get() {
            needed = needed.max(
                self.stored_checkpoint_bytes(
                    self.checkpoint_size
                        .bytes_with_root(budget.max_staged_bytes, self.segment_root.as_ref())?,
                ),
            );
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
            // Rotation consumed checkpoint/header/manifest bytes. The new
            // request still needs the future-root reserve before its append;
            // the earlier advisory sample cannot be reused after those writes.
            let future_reserve = future_bytes
                .saturating_add(self.options.max_payload_bytes as u64)
                .saturating_add(96)
                .max(self.options.minimum_free_bytes);
            if self.directory.fs.available_space()? < future_reserve {
                return Err(capacity());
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
        Ok(future)
    }
}
pub(super) fn capacity() -> Error {
    Error::new(
        "DISK_BUDGET_EXCEEDED",
        "WAL ceiling or advisory checkpoint-plus-frame reserve cannot admit this request",
    )
}
