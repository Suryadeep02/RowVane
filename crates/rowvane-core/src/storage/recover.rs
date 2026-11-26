use super::*;
use crate::{
    Error, Result,
    durable::{DurableState, Id, decode_transition_limited},
    journal::{FrameContext, JournalIo, JournalWriter},
    limits::Limits,
};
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
    } = super::inspect::inspect_history(directory, &options.limits)?;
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
    ))
}
pub(super) fn validate_tail_payload(
    tail: &Vec<u8>,
    state: &mut DurableState,
    context: FrameContext,
    max_staged: u64,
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
    if held > max_staged {
        return Err(Error::new(
            "RECOVERY_RESOURCE_INCOMPATIBLE",
            "tail payload validation exceeds staging estimate",
        ));
    }
    let Some(frame) = crate::journal::complete_payload(tail, context)? else {
        return Ok(());
    };
    let available = max_staged - held;
    let sizing =
        crate::canonical::metrics::input(&frame.payload, available).map_err(resource_error)?;
    let transition = decode_transition_limited(&frame, available).map_err(resource_error)?;
    // Validate all decidable typed/semantic effects, but never publish a record
    // with an incomplete footer. A valid tail is still discarded and retried.
    state.prepare_replay_reserved(
        &transition,
        frame.commit,
        held.saturating_add(sizing.working_bytes()),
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
