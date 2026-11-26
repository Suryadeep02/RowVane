use super::{Frame, FrameContext, encode_frame, frame::header_total};
use crate::{Error, Result};
use sha2::{Digest, Sha256};
use std::io::{self, Read, Seek, SeekFrom, Write};
pub trait JournalIo: Read + Write + Seek {
    fn sync_all(&mut self) -> io::Result<()>;
    fn set_len(&mut self, length: u64) -> io::Result<()>;
}
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum WriterStatus {
    Ready,
    Faulted,
    Exhausted,
}
pub struct JournalWriter<T: JournalIo> {
    io: T,
    context: FrameContext,
    next_commit: Option<u64>,
    max_payload: usize,
    position: u64,
    faulted: bool,
    verified_hash: Option<Sha256>,
}
impl<T: JournalIo> JournalWriter<T> {
    /// Open only after the owner has verified/repaired the existing complete
    /// prefix and synchronized it. `context` names that prefix's next record.
    pub fn new(mut io: T, context: FrameContext, max_payload: usize) -> Result<Self> {
        header_total(&[], context)?;
        let position = io
            .seek(SeekFrom::End(0))
            .map_err(|_| Error::new("STORAGE_IO", "cannot locate journal append position"))?;
        Ok(Self {
            io,
            context,
            next_commit: Some(context.next_commit),
            max_payload,
            position,
            faulted: false,
            verified_hash: None,
        })
    }
    pub(crate) fn with_verified_prefix(mut self, hash: Sha256, bytes: u64) -> Result<Self> {
        if self.position != bytes {
            return Err(Error::new(
                "CORRUPT_JOURNAL",
                "verified prefix length differs from append position",
            ));
        }
        self.verified_hash = Some(hash);
        Ok(self)
    }
    pub(crate) fn verified_prefix(&self) -> Option<(u64, u64, String)> {
        if self.faulted {
            return None;
        }
        self.verified_hash.as_ref().map(|hash| {
            (
                self.position,
                self.next_commit.map_or(u64::MAX, |next| next - 1),
                format!("{:x}", hash.clone().finalize()),
            )
        })
    }
    /// The owner has verified a terminal recovered root and EOF. No next
    /// record exists; context's MAX value is an explicit exhausted sentinel.
    pub(crate) fn resume_exhausted(
        io: T,
        context: FrameContext,
        max_payload: usize,
    ) -> Result<Self> {
        if context.next_commit != u64::MAX {
            return Err(Error::new(
                "CORRUPT_JOURNAL",
                "invalid exhausted writer sentinel",
            ));
        }
        let mut writer = Self::new(io, context, max_payload)?;
        writer.next_commit = None;
        Ok(writer)
    }
    /// A successful return establishes synchronized bytes only. The owning
    /// coordinator must still publish its prepared state before acknowledging.
    pub fn append_sync(&mut self, frame: &Frame) -> Result<()> {
        self.append_sync_observed(frame, || {})
    }
    /// Observe complete append before sync for truthful diagnostics and owned
    /// crash supervisors. Unwinding from the observer requires recovery too.
    pub fn append_sync_observed(
        &mut self,
        frame: &Frame,
        after_write: impl FnOnce(),
    ) -> Result<()> {
        if self.faulted {
            return Err(Error::new(
                "WRITER_FAULTED",
                "recovery is required before further writes",
            ));
        }
        let next = self
            .next_commit
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "commit counter exhausted"))?;
        let bytes = encode_frame(frame, self.max_payload)?;
        header_total(
            &bytes[..72],
            FrameContext {
                next_commit: next,
                ..self.context
            },
        )?;
        let position = self
            .position
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "journal byte counter exhausted"))?;
        // Once append starts even an error from its first syscall is uncertain.
        // Keep the writer faulted; never infer rollback from write/sync failure.
        self.faulted = true;
        if self.io.write_all(&bytes).is_err() {
            return Err(unknown());
        }
        after_write();
        if self.io.sync_all().is_err() {
            return Err(Error::new(
                "OUTCOME_UNKNOWN",
                "journal append or synchronization failed; recover and resolve the same request identity",
            ));
        }
        if let Some(hash) = &mut self.verified_hash {
            hash.update(&bytes);
        }
        self.position = position;
        self.next_commit = next.checked_add(1);
        self.faulted = false;
        Ok(())
    }
    pub fn status(&self) -> WriterStatus {
        if self.faulted {
            WriterStatus::Faulted
        } else if self.next_commit.is_none() {
            WriterStatus::Exhausted
        } else {
            WriterStatus::Ready
        }
    }
    pub fn position(&self) -> u64 {
        self.position
    }
    pub fn into_inner(self) -> T {
        self.io
    }
}
fn unknown() -> Error {
    Error::new(
        "OUTCOME_UNKNOWN",
        "journal append or synchronization failed; recover and resolve the same request identity",
    )
}
