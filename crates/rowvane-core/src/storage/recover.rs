use super::*;
use crate::{
    Error, Result,
    durable::{DurableState, Id, decode_transition_limited},
    journal::{FrameContext, JournalIo, JournalWriter, ScanReport, scan_journal_limited_observed},
    limits::Limits,
};
use sha2::{Digest, Sha256};
use std::io::{Read, Seek, SeekFrom, Write};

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
    let header = directory.wal_header_bytes();
    let mut verified_hash = Sha256::new();
    verified_hash.update(encode_metadata(&directory.metadata().wal_header)?);
    let mut checkpoint_work = crate::database::ReconstructionWork::default();
    let (mut state, checkpoint_summary) = if manifest.checkpoint.commit.get() == 0 {
        use sha2::{Digest, Sha256};
        let empty_digest = |domain: &[u8]| {
            let mut hash = Sha256::new();
            hash.update(domain);
            hash.update(instance_bytes(directory.instance_id()));
            hash.update(0u64.to_le_bytes());
            format!("{:x}", hash.finalize())
        };
        (
            empty_state(&options.limits)?,
            crate::checkpoint::CheckpointSummary {
                cut: 0,
                bytes: directory.checkpoint_bytes,
                records: 0,
                rows: 0,
                logical_sha256: empty_digest(b"rowvane-logical-state-v1\0"),
                derived_sha256: empty_digest(b"rowvane-derived-state-v1\0"),
                file_sha256: manifest.checkpoint.sha256.clone(),
            },
        )
    } else {
        let mut file = directory
            .fs
            .open_readonly(StorageFile::Checkpoint(manifest.checkpoint.commit.get()))?;
        let (state, summary, work) = crate::checkpoint::read_checkpoint_with_work(
            &mut file,
            directory.instance_id(),
            manifest.checkpoint.commit.get(),
            options.limits.clone(),
        )?;
        if summary.file_sha256 != manifest.checkpoint.sha256 {
            return Err(super::authority::corrupt());
        }
        checkpoint_work = work;
        (state, summary)
    };
    let mut wal = directory.fs.open_file(StorageFile::Wal(generation))?;
    wal.seek(SeekFrom::Start(header)).map_err(|_| io_error())?;
    let scan = if directory.metadata().exhausted() {
        let mut byte = [0; 1];
        loop {
            match wal.read(&mut byte) {
                Ok(0) => break,
                Ok(_) => {
                    return Err(Error::new(
                        "CORRUPT_JOURNAL",
                        "bytes follow an exhausted checkpoint root",
                    ));
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => return Err(io_error()),
            }
        }
        ScanReport {
            last_commit: u64::MAX,
            valid_bytes: 0,
            frames_replayed: 0,
            incomplete_tail: Vec::new(),
        }
    } else {
        scan_journal_limited_observed(
            &mut wal,
            context,
            options.limits.max_staged_bytes,
            |frame| {
                let held = (frame.payload.capacity() + std::mem::size_of_val(frame)) as u64;
                let available = options.limits.max_staged_bytes.saturating_sub(held);
                let sizing = crate::canonical::metrics::input(&frame.payload, available)
                    .map_err(resource_error)?;
                let transition =
                    decode_transition_limited(frame, available).map_err(resource_error)?;
                state.apply_replay_reserved(
                    &transition,
                    frame.commit,
                    held.saturating_add(sizing.working_bytes()),
                )
            },
            |bytes| verified_hash.update(bytes),
        )?
    };
    let cut = header
        .checked_add(scan.valid_bytes)
        .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "WAL size exhausted"))?;
    let quarantine_file = if scan.incomplete_tail.is_empty() {
        None
    } else {
        validate_tail_payload(
            &scan.incomplete_tail,
            &mut state,
            FrameContext {
                next_commit: scan
                    .last_commit
                    .checked_add(1)
                    .ok_or_else(|| Error::new("CORRUPT_JOURNAL", "tail follows terminal commit"))?,
                ..context
            },
            options.limits.max_staged_bytes,
        )?;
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
fn validate_tail_payload(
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
fn resource_error(error: Error) -> Error {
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
