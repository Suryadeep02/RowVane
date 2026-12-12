use super::*;
use crate::{
    Error, Result,
    checkpoint::CheckpointSize,
    durable::{DurablePreparation, DurableReceipt, DurableState, Id, ProducerSlotKey, Request},
    journal::{Frame, MAX_GROUP_FRAMES, MAX_GROUP_PAYLOAD_BYTES, WriterStatus},
};
use coordinator::{elapsed_us, faulted};
use std::{collections::BTreeMap, sync::Arc, time::Instant};

#[derive(Clone)]
pub enum GroupOrigin {
    Producer(Id),
    Slot(ProducerSlotKey),
}

impl GroupOrigin {
    fn resolve<'a>(
        &'a self,
        state: &'a DurableState,
    ) -> crate::Result<(&'a Id, Option<ProducerSlotKey>)> {
        match self {
            Self::Producer(id) => Ok((id, None)),
            Self::Slot(key) => Ok((state.slot_producer(*key)?, Some(*key))),
        }
    }
}

#[derive(Clone)]
pub struct GroupSubmission {
    pub origin: GroupOrigin,
    pub sequence: u64,
    pub request: Request,
}

struct Pending {
    index: usize,
    state: Arc<DurableState>,
    state_bytes: u64,
    wal_end: u64,
    size: CheckpointSize,
    receipt: DurableReceipt,
    work_units: u64,
    staged_bytes: u64,
}

struct Group {
    frames: Vec<Frame>,
    pending: Vec<Pending>,
    results: Vec<GroupResult>,
}

enum GroupResult {
    Pending,
    PendingRetry(DurableReceipt),
    StagedRejection(Error),
    Resolved(CommitOutcome),
}

impl<F: StorageFs> EngineStore<F> {
    pub fn submit_data(&mut self, submission: GroupSubmission) -> CommitOutcome {
        match submission.origin {
            GroupOrigin::Producer(id) => self.submit(&id, submission.sequence, submission.request),
            GroupOrigin::Slot(key) => {
                self.submit_in_slot(key, submission.sequence, submission.request)
            }
        }
    }

    /// Resolve queued data submissions in arrival order. A request that reaches
    /// a group boundary may be loaded again for the next group or a single append.
    /// `published` runs only for newly installed roots after their journal sync.
    pub fn submit_group(
        &mut self,
        request_count: usize,
        mut load: impl FnMut(&Self, usize) -> Result<GroupSubmission>,
        mut published: impl FnMut(&Self, usize, &DurableReceipt, Option<CommitSummary>),
    ) -> Vec<CommitOutcome> {
        let mut outcomes = Vec::with_capacity(request_count);
        while outcomes.len() < request_count {
            let offset = outcomes.len();
            if let Some(group) = self.prepare_group(request_count - offset, |store, index| {
                load(store, offset + index)
            }) {
                outcomes.extend(self.commit_group(group, |store, index, receipt, summary| {
                    published(store, offset + index, receipt, summary);
                }));
            } else {
                let before = self.published_commit();
                let outcome = match load(self, offset) {
                    Ok(request) => self.submit_data(request),
                    Err(error) => CommitOutcome::Rejected(error),
                };
                if self.published_commit() != before
                    && let CommitOutcome::Committed(receipt) = &outcome
                {
                    published(self, offset, receipt, self.commit_summary);
                }
                outcomes.push(outcome);
            }
        }
        outcomes
    }

    fn prepare_group(
        &mut self,
        remaining: usize,
        mut load: impl FnMut(&Self, usize) -> Result<GroupSubmission>,
    ) -> Option<Group> {
        if self.restore_status.is_some()
            || self.faulted
            || self.segment_root.is_some()
            || self.options.workspace_key.is_some()
            || remaining < 2
        {
            return None;
        }
        let group_len = remaining.min(MAX_GROUP_FRAMES);
        let max_stage = self.options.limits.max_staged_bytes;
        let mut staged = (group_len
            * (std::mem::size_of::<Frame>()
                + std::mem::size_of::<Pending>()
                + std::mem::size_of::<GroupResult>()
                + 128)) as u64;
        if staged > max_stage {
            return None;
        }
        let mut group = Group {
            frames: Vec::with_capacity(group_len),
            pending: Vec::with_capacity(group_len),
            results: Vec::with_capacity(group_len),
        };
        let mut producers = BTreeMap::new();
        let mut current = Arc::clone(&self.state);
        let mut payload_bytes = 0_u64;
        let mut appended = 0_u64;
        let mut reserve = 0_u64;
        let directory = self.directory.metadata.current();
        let checkpoint_cut = directory.checkpoint.commit.get();
        let position = self.writer.position();

        for index in 0..group_len {
            let submission = match load(self, index) {
                Ok(submission) => submission,
                Err(error) => {
                    group
                        .results
                        .push(GroupResult::Resolved(CommitOutcome::Rejected(error)));
                    continue;
                }
            };
            let (id, slot) = match submission.origin.resolve(&current) {
                Ok(origin) => origin,
                Err(error) => {
                    group
                        .results
                        .push(GroupResult::Resolved(CommitOutcome::Rejected(error)));
                    continue;
                }
            };
            let pending_sequence = producers.get(id);
            if pending_sequence.is_some_and(|sequence| *sequence != submission.sequence) {
                break;
            }
            let preparation = current.prepare_group_submit(
                id,
                slot,
                submission.sequence,
                submission.request,
                staged,
            );
            let pending = match preparation {
                Ok(DurablePreparation::Pending(candidate)) => candidate,
                Ok(DurablePreparation::Existing(receipt)) => {
                    group.results.push(if pending_sequence.is_some() {
                        GroupResult::PendingRetry(receipt)
                    } else {
                        GroupResult::Resolved(CommitOutcome::Committed(receipt))
                    });
                    continue;
                }
                Err(error) if pending_sequence.is_some() || error.code == "MEMORY_LIMIT" => break,
                Err(error) => {
                    group.results.push(if group.pending.is_empty() {
                        GroupResult::Resolved(CommitOutcome::Rejected(error))
                    } else {
                        GroupResult::StagedRejection(error)
                    });
                    continue;
                }
            };
            let Ok(frame) = self.frame(&pending, current.commit()) else {
                break;
            };
            payload_bytes = payload_bytes.checked_add(frame.payload.len() as u64)?;
            let frame_bytes = frame.payload.len() as u64 + 96;
            let before = position.checked_add(appended)?;
            let after = before.checked_add(frame_bytes)?;
            if payload_bytes > MAX_GROUP_PAYLOAD_BYTES as u64
                || after > self.options.max_wal_bytes
                || (self.options.checkpoint_wal_bytes != 0
                    && before >= self.options.checkpoint_wal_bytes)
                || (self.options.checkpoint_commits != 0
                    && current.commit().saturating_sub(checkpoint_cut)
                        >= self.options.checkpoint_commits)
            {
                break;
            }
            let work_units = pending.work_units();
            let staged_bytes = pending.staged_bytes_estimate() - staged;
            let current_size = group
                .pending
                .last()
                .map_or(&self.checkpoint_size, |pending| &pending.size);
            staged = pending
                .staged_bytes_estimate()
                .saturating_add(frame.payload.capacity() as u64)
                .saturating_add(frame_bytes)
                .saturating_add(current_size.estimated_bytes().saturating_mul(2))
                .saturating_add(256);
            if staged > max_stage {
                break;
            }
            let available = (max_stage - staged).saturating_sub(8192);
            let Ok(size) = current_size.candidate(&current, &pending, available) else {
                break;
            };
            let state_bytes = pending.state_bytes_estimate();
            if state_bytes.saturating_add(size.estimated_bytes())
                > self.options.limits.max_state_bytes
            {
                break;
            }
            let Ok(bytes) = size.bytes(available) else {
                break;
            };
            let needed = bytes
                .saturating_add(self.options.max_payload_bytes as u64)
                .saturating_add(96)
                .max(self.options.minimum_free_bytes)
                .saturating_add(appended);
            reserve = reserve.max(needed);
            appended = after - position;

            let (state, receipt) = current.complete(*pending).ok()?;
            producers.insert(id.clone(), submission.sequence);
            current = Arc::new(state);
            group.frames.push(frame);
            group.results.push(GroupResult::Pending);
            group.pending.push(Pending {
                index,
                state: current.clone(),
                state_bytes,
                wal_end: after,
                size,
                receipt,
                work_units,
                staged_bytes,
            });
        }
        if !group.pending.is_empty() && self.directory.fs.available_space().ok()? < reserve {
            return None;
        }
        (!group.results.is_empty()).then_some(group)
    }

    fn commit_group(
        &mut self,
        mut group: Group,
        mut published: impl FnMut(&Self, usize, &DurableReceipt, Option<CommitSummary>),
    ) -> Vec<CommitOutcome> {
        if !group.pending.is_empty() {
            let started = self.capture_commit_summaries.then(Instant::now);
            self.observe(CommitPoint::Prepared);
            self.observe(CommitPoint::BeforeAppend);
            self.faulted = true;
            let state = &self.state;
            let observer = &mut self.observer;
            let written = self.writer.append_group_sync_observed(&group.frames, |_| {
                if let Some(observer) = observer {
                    observer(CommitPoint::Written, state);
                }
            });
            match written {
                Ok(()) => {
                    self.record_data_sync(group.frames.len());
                    let synchronized = started.map(elapsed_us);
                    self.observe(CommitPoint::Synchronized);
                    for pending in group.pending {
                        self.state = pending.state;
                        self.published_state_bytes = pending.state_bytes;
                        self.published_wal_bytes = pending.wal_end;
                        self.checkpoint_size = pending.size;
                        self.commit_summary =
                            synchronized.zip(started).map(|(synchronized, started)| {
                                let DurableReceipt::Data(data) = &pending.receipt else {
                                    unreachable!("group commits only data requests");
                                };
                                CommitSummary {
                                    commit: data.commit.get(),
                                    work_units: pending.work_units,
                                    staged_bytes_estimate: pending.staged_bytes,
                                    synchronized_elapsed_us: synchronized,
                                    published_elapsed_us: elapsed_us(started),
                                    operation_count: Some(data.operation_count.get()),
                                    changed_key_count: Some(data.changed_key_count.get()),
                                }
                            });
                        self.observe(CommitPoint::Published);
                        published(self, pending.index, &pending.receipt, self.commit_summary);
                        group.results[pending.index] =
                            GroupResult::Resolved(CommitOutcome::Committed(pending.receipt));
                    }
                    self.faulted = false;
                }
                Err(error) => {
                    self.faulted = self.writer.status() == WriterStatus::Faulted;
                    for result in &mut group.results {
                        let outcome = match result {
                            GroupResult::Resolved(_) => continue,
                            GroupResult::StagedRejection(_) if self.faulted => faulted(),
                            GroupResult::Pending | GroupResult::PendingRetry(_) if self.faulted => {
                                CommitOutcome::Unknown(error.clone())
                            }
                            _ => CommitOutcome::Rejected(error.clone()),
                        };
                        *result = GroupResult::Resolved(outcome);
                    }
                }
            }
        }
        group
            .results
            .into_iter()
            .map(|result| match result {
                GroupResult::Resolved(outcome) => outcome,
                GroupResult::StagedRejection(error) => CommitOutcome::Rejected(error),
                GroupResult::PendingRetry(receipt) => CommitOutcome::Committed(receipt),
                GroupResult::Pending => unreachable!("group request result"),
            })
            .collect()
    }
}
