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
    mut apply: impl FnMut(&Frame) -> Result<()>,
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
        let mut bytes = header[..length].to_vec();
        let Some(total) = header_total(&bytes, expected)? else {
            report.incomplete_tail = bytes;
            return Ok(report);
        };
        bytes.try_reserve_exact(total - bytes.len()).map_err(|_| {
            Error::new(
                "RECOVERY_RESOURCE_INCOMPATIBLE",
                "cannot allocate bounded recovery frame",
            )
        })?;
        bytes.resize(total, 0);
        let body = fill(reader, &mut bytes[72..])?;
        bytes.truncate(72 + body);
        match decode_frame(&bytes, expected)? {
            FrameRead::Incomplete => {
                report.incomplete_tail = bytes;
                return Ok(report);
            }
            FrameRead::Complete { frame, consumed } => {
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
