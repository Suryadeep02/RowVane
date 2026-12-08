use super::*;
use crate::{
    Error, Result,
    durable::{
        DurableState, Id, PreparedTransition, ReplayInput, Transition, decode_transition_limited,
    },
    journal::{Frame, FrameContext, JournalIo, JournalWriter},
    limits::Limits,
};
use segments::{RootLimits, SegmentLimits, SegmentRoot};
use std::io::{SeekFrom, Write};

pub(super) fn instance_bytes(id: &Id) -> [u8; 16] {
    // Id already guarantees the lowercase UUIDv4 representation.
    u128::from_str_radix(&id.as_str().replace('-', ""), 16)
        .expect("validated Id")
        .to_be_bytes()
}
fn io_error() -> Error {
    Error::new(
        "STORAGE_IO",
        "recovery synchronization or quarantine failed; preserve files and retry recovery",
    )
}
pub(super) fn empty_state(limits: &Limits) -> Result<DurableState> {
    let state = DurableState::new(limits.clone());
    if state.state_bytes_estimate() > limits.max_state_bytes {
        return Err(Error::new(
            "RECOVERY_RESOURCE_INCOMPATIBLE",
            "memory limit cannot represent the empty durable root",
        ));
    }
    Ok(state)
}
type Recovered<F> = (
    DurableState,
    JournalWriter<<F as StorageFs>::File>,
    RecoveryReport,
    crate::checkpoint::CheckpointSummary,
    Option<SegmentRoot>,
    Option<SegmentRoot>,
);
pub(super) fn recover<F: StorageFs>(
    directory: &mut OwnedDirectory<F>,
    options: &StoreOptions,
) -> Result<Recovered<F>> {
    let manifest = directory.metadata().current();
    let generation = manifest.wal.generation.get();
    let context = FrameContext {
        instance: instance_bytes(directory.instance_id()),
        generation,
        next_commit: manifest.wal.first_commit.get(),
    };
    let super::inspect::InspectedHistory {
        state,
        checkpoint_summary,
        checkpoint_work,
        scan,
        wal_cut: cut,
        verified_hash,
        segment_root,
        checkpoint_segments,
    } = super::inspect::inspect_history(
        directory,
        &options.limits,
        options.workspace_key.as_deref(),
    )?;
    let mut wal = directory.fs.open_file(StorageFile::Wal(generation))?;
    let quarantine_file = if scan.incomplete_tail.is_empty() {
        None
    } else {
        let path = quarantine(&mut directory.fs, generation, cut, &scan.incomplete_tail)?;
        wal.set_len(cut).map_err(|_| io_error())?;
        Some(path)
    };
    // Complete unacknowledged surviving records are durable before READY too.
    wal.sync_all().map_err(|_| io_error())?;
    directory.fs.sync_dir(StorageDir::Root)?;
    let next = scan.last_commit.checked_add(1);
    let resumed = FrameContext {
        next_commit: next.unwrap_or(u64::MAX),
        ..context
    };
    let writer = if next.is_some() {
        JournalWriter::new(wal, resumed, options.max_payload_bytes)?
    } else {
        JournalWriter::resume_exhausted(wal, resumed, options.max_payload_bytes)?
    }
    .with_verified_prefix(verified_hash, cut)?;
    if segment_root.is_some() && directory.restore_status.is_none() {
        super::retire::remove_segments(
            &mut directory.fs,
            options.limits.max_staged_bytes,
            |file| match file {
                StorageFile::Segment { commit, .. } => commit > scan.last_commit,
                StorageFile::SegmentAttempt { .. } => true,
                _ => false,
            },
        )?;
    }
    Ok((
        state,
        writer,
        RecoveryReport {
            checkpoint_work,
            last_commit: scan.last_commit,
            replayed_frames: scan.frames_replayed,
            repaired_tail_bytes: scan.incomplete_tail.len() as u64,
            quarantine_file,
        },
        checkpoint_summary,
        segment_root,
        checkpoint_segments,
    ))
}
pub(super) struct FrameKeys<'a> {
    pub key: Option<&'a crate::privacy::WorkspaceKey>,
    pub stored: bool,
}

pub(super) fn decode_protected_frame(
    frame: &Frame,
    retained: &mut u64,
    limits: &Limits,
    key: Option<&crate::privacy::WorkspaceKey>,
) -> Result<Option<Frame>> {
    if let Some(key) = key {
        *retained = retained.saturating_add((frame.payload.capacity() as u64).saturating_mul(2));
        if *retained > limits.max_staged_bytes {
            return Err(resource_error(Error::new(
                "MEMORY_LIMIT",
                "encrypted journal decode exceeds the available estimate",
            )));
        }
        Ok(Some(key.open_frame(
            frame.clone(),
            crate::journal::MAX_FRAME_BYTES - 96,
        )?))
    } else {
        Ok(None)
    }
}

pub(super) fn prepare_record<F: StorageFs>(
    fs: &mut F,
    root: Option<&SegmentRoot>,
    state: &mut DurableState,
    frame: &Frame,
    mut retained: u64,
    limits: &Limits,
    keys: FrameKeys<'_>,
) -> Result<(PreparedTransition, Option<SegmentRoot>)> {
    let opened = if keys.stored {
        decode_protected_frame(frame, &mut retained, limits, keys.key)?
    } else {
        None
    };
    let frame = opened.as_ref().unwrap_or(frame);
    let workspace = limits.max_staged_bytes.saturating_sub(retained);
    let sizing =
        crate::canonical::metrics::input(&frame.payload, workspace).map_err(resource_error)?;
    let mut segment_limits = SegmentLimits::default().with_key(keys.key);
    segment_limits.max_working_bytes = segment_limits.max_working_bytes.min(workspace);
    let (transition, next_root) = if let Some(root) = root {
        let budget = workspace.saturating_add(frame.payload.capacity() as u64);
        let (transition, next) = segments::recover_commit(
            frame,
            root,
            fs,
            segment_limits,
            RootLimits::with_bytes(limits.max_live_segment_bytes),
            budget,
        )
        .map_err(resource_error)?;
        (transition, Some(next))
    } else {
        (
            decode_transition_limited(frame, workspace).map_err(resource_error)?,
            None,
        )
    };
    let replay_budget = retained.saturating_add(sizing.working_bytes());
    let candidate = if state.database().uses_cold_rows()
        && let Some(root) = root
    {
        if matches!(transition, Transition::ViewLifecycle(_)) {
            let mut limits = segment_limits;
            limits.max_working_bytes = limits.max_working_bytes.min(workspace / 4);
            state.prepare_replay_with_loader(
                &transition,
                frame.commit,
                replay_budget,
                Some(ReplayInput::Build((
                    limits.max_working_bytes,
                    &mut |table, schema, version, emit| {
                        root.visit_base_rows(fs, table, schema, version, limits, emit)
                    },
                ))),
            )?
        } else {
            state.prepare_replay_with_loader(
                &transition,
                frame.commit,
                replay_budget,
                Some(ReplayInput::Before(&mut |state, batch, budget| {
                    root.load_base_before(fs, state, batch, budget, keys.key)
                })),
            )?
        }
    } else {
        state.prepare_replay_reserved(&transition, frame.commit, replay_budget)?
    };
    if let (Some(previous), Some(next)) = (root, &next_root) {
        segment_limits.max_working_bytes = segment_limits
            .max_working_bytes
            .min(workspace.saturating_sub(candidate.staged_bytes_estimate()));
        previous
            .verify_base_changes(fs, state, next, candidate.changes(), segment_limits)
            .map_err(resource_error)?;
    }
    Ok((candidate, next_root))
}

pub(super) fn validate_tail_payload<F: StorageFs>(
    fs: &mut F,
    root: Option<&SegmentRoot>,
    tail: &Vec<u8>,
    state: &mut DurableState,
    context: FrameContext,
    limits: &Limits,
    key: Option<&crate::privacy::WorkspaceKey>,
) -> Result<()> {
    // Every durable transition is a nonempty versioned JSON object. Once the
    // complete declared length is zero, no missing header/footer suffix can
    // turn this prefix into a legitimate append, even if its empty CRC is zero.
    if tail.len() >= 24 && tail[16..24] == [0; 8] {
        return Err(Error::new(
            "INVALID_DURABLE_PAYLOAD",
            "journal prefix declares an impossible empty durable transition",
        ));
    }
    if tail.len() < 72 {
        return Ok(());
    }
    let payload = u64::from_le_bytes(tail[16..24].try_into().expect("scanner validated header"));
    if payload.saturating_add(72) > tail.len() as u64 {
        return Ok(());
    }
    let held = (tail.capacity() + std::mem::size_of::<crate::journal::Frame>()) as u64 + payload;
    if held > limits.max_staged_bytes {
        return Err(Error::new(
            "RECOVERY_RESOURCE_INCOMPATIBLE",
            "tail payload validation exceeds staging estimate",
        ));
    }
    let Some(frame) = crate::journal::complete_payload(tail, context)? else {
        return Ok(());
    };
    // Validate all decidable typed/semantic effects, but never publish a record
    // with an incomplete footer. A valid tail is still discarded and retried.
    prepare_record(
        fs,
        root,
        state,
        &frame,
        held,
        limits,
        FrameKeys { key, stored: true },
    )?;
    Ok(())
}
pub(super) fn resource_error(error: Error) -> Error {
    if error.code == "MEMORY_LIMIT" {
        Error::new(
            "RECOVERY_RESOURCE_INCOMPATIBLE",
            "recovery decoding exceeds configured staging estimate; preserve history and provide adequate resources",
        )
    } else {
        error
    }
}
fn quarantine<F: StorageFs>(
    fs: &mut F,
    generation: u64,
    cut: u64,
    tail: &[u8],
) -> Result<StorageFile> {
    if !fs.directory_exists(StorageDir::Diagnostics)? {
        fs.create_dir(StorageDir::Diagnostics)?;
    }
    fs.sync_dir(StorageDir::Diagnostics)?;
    fs.sync_dir(StorageDir::Root)?;
    // Preserve partial evidence. Reuse an identical complete quarantine on retry.
    for slot in 0..1024 {
        let path = StorageFile::TailQuarantine {
            generation,
            cut,
            slot,
        };
        let mut file = if fs.file_exists(path)? {
            let mut file = fs.open_file(path)?;
            if !matches_tail(&mut file, tail)? {
                continue;
            }
            file
        } else {
            let mut file = fs.create_file(path)?;
            file.write_all(tail).map_err(|_| io_error())?;
            file
        };
        file.sync_all().map_err(|_| io_error())?;
        fs.sync_dir(StorageDir::Diagnostics)?;
        return Ok(path);
    }
    Err(Error::new(
        "RECOVERY_RESOURCE_INCOMPATIBLE",
        "diagnostic quarantine slots exhausted; preserve evidence for offline diagnosis",
    ))
}
fn matches_tail(file: &mut impl JournalIo, tail: &[u8]) -> Result<bool> {
    if file.seek(SeekFrom::End(0)).map_err(|_| io_error())? != tail.len() as u64 {
        return Ok(false);
    }
    file.seek(SeekFrom::Start(0)).map_err(|_| io_error())?;
    let mut buffer = [0; 8192];
    for chunk in tail.chunks(buffer.len()) {
        file.read_exact(&mut buffer[..chunk.len()])
            .map_err(|_| io_error())?;
        if &buffer[..chunk.len()] != chunk {
            return Ok(false);
        }
    }
    Ok(true)
}
