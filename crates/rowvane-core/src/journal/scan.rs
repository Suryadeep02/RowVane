use super::{Frame, FrameContext, FrameRead, decode_frame, frame::header_total};
use crate::{Error, Result};
use std::io::{self, Read};
#[derive(Debug, Eq, PartialEq)]
pub struct ScanReport {
    pub last_commit: u64,
    pub valid_bytes: u64,
    pub frames_replayed: u64,
    pub incomplete_tail: Vec<u8>,
}
fn fill<R: Read>(reader: &mut R, out: &mut [u8]) -> Result<usize> {
    let mut length = 0;
    while length < out.len() {
        match reader.read(&mut out[length..]) {
            Ok(0) => break,
            Ok(n) => length += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => {
                return Err(Error::new(
                    "STORAGE_IO",
                    "journal read failed; preserve the storage for diagnosis",
                ));
            }
        }
    }
    Ok(length)
}
/// Reports an incomplete physical tail without altering the underlying file.
/// The caller must keep replay state private until the whole scan succeeds.
pub fn scan_journal<R: Read>(
    reader: &mut R,
    context: FrameContext,
    apply: impl FnMut(&Frame) -> Result<()>,
) -> Result<ScanReport> {
    scan_journal_limited(reader, context, u64::MAX, apply)
}
pub(crate) fn scan_journal_limited<R: Read>(
    reader: &mut R,
    context: FrameContext,
    max_staged_bytes: u64,
    apply: impl FnMut(&Frame) -> Result<()>,
) -> Result<ScanReport> {
    scan_journal_limited_observed(reader, context, max_staged_bytes, apply, |_| {})
}
pub(crate) fn scan_journal_limited_observed<R: Read>(
    reader: &mut R,
    context: FrameContext,
    max_staged_bytes: u64,
    mut apply: impl FnMut(&Frame) -> Result<()>,
    mut complete_bytes: impl FnMut(&[u8]),
) -> Result<ScanReport> {
    header_total(&[], context)?;
    let mut report = ScanReport {
        last_commit: context.next_commit - 1,
        valid_bytes: 0,
        frames_replayed: 0,
        incomplete_tail: Vec::new(),
    };
    let mut next_commit = Some(context.next_commit);
    loop {
        let mut header = [0u8; 72];
        let length = fill(reader, &mut header)?;
        if length == 0 {
            return Ok(report);
        }
        let next = next_commit.ok_or_else(|| {
            Error::new(
                "CORRUPT_JOURNAL",
                "bytes follow the maximum possible commit",
            )
        })?;
        let expected = FrameContext {
            next_commit: next,
            ..context
        };
        let Some(total) = header_total(&header[..length], expected)? else {
            report.incomplete_tail = header[..length].to_vec();
            return Ok(report);
        };
        // decode_frame temporarily owns both encoded bytes and its payload.
        // Refuse before either large allocation, independently of admission.
        if (total as u64).saturating_mul(2) > max_staged_bytes {
            return Err(Error::new(
                "RECOVERY_RESOURCE_INCOMPATIBLE",
                "recovery frame buffers exceed configured staging estimate",
            ));
        }
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(total).map_err(|_| {
            Error::new(
                "RECOVERY_RESOURCE_INCOMPATIBLE",
                "cannot allocate bounded recovery frame",
            )
        })?;
        bytes.extend_from_slice(&header);
        bytes.resize(total, 0);
        let body = fill(reader, &mut bytes[72..])?;
        bytes.truncate(72 + body);
        match decode_frame(&bytes, expected)? {
            FrameRead::Incomplete => {
                report.incomplete_tail = bytes;
                return Ok(report);
            }
            FrameRead::Complete { frame, consumed } => {
                // The owner may bind the exact wire bytes to successful typed
                // replay. No proof is returned if this or a later apply fails.
                complete_bytes(&bytes[..consumed]);
                // Only the owned payload must coexist with typed decoding.
                drop(bytes);
                apply(&frame)?;
                report.valid_bytes =
                    report
                        .valid_bytes
                        .checked_add(consumed as u64)
                        .ok_or_else(|| {
                            Error::new("COUNTER_OVERFLOW", "journal byte counter exhausted")
                        })?;
                report.frames_replayed = report
                    .frames_replayed
                    .checked_add(1)
                    .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "replay counter exhausted"))?;
                report.last_commit = frame.commit;
                next_commit = frame.commit.checked_add(1);
            }
        }
    }
}
