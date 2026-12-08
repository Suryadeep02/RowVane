use super::{Frame, FrameContext, encode_frame, frame::header_total};
use crate::{Error, Result};
use sha2::{Digest, Sha256};
use std::io::{self, Read, Seek, SeekFrom, Write};

pub const MAX_GROUP_FRAMES: usize = 16;
pub const MAX_GROUP_PAYLOAD_BYTES: usize = 1_048_576;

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
        let commit = self.ready_commit()?;
        let (bytes, position) = self.encode_at(frame, commit, self.position)?;
        let mut after_write = Some(after_write);
        self.sync_frames(
            std::iter::once((commit, bytes.as_slice())),
            position,
            commit.checked_add(1),
            |_| after_write.take().expect("one frame observer")(),
        )
    }

    /// Validate every frame before appending any of them. Each observed
    /// frame is complete at the write boundary, with one sync for the group.
    pub fn append_group_sync_observed(
        &mut self,
        frames: &[Frame],
        after_write: impl FnMut(u64),
    ) -> Result<()> {
        let mut next = Some(self.ready_commit()?);
        if frames.is_empty() || frames.len() > MAX_GROUP_FRAMES {
            return Err(Error::new(
                "GROUP_LIMIT",
                "journal groups require between 1 and 16 frames",
            ));
        }
        let payload_bytes = frames
            .iter()
            .map(|frame| frame.payload.len())
            .fold(0, usize::saturating_add);
        if payload_bytes > MAX_GROUP_PAYLOAD_BYTES {
            return Err(Error::new(
                "GROUP_LIMIT",
                "group canonical payload exceeds 1 MiB",
            ));
        }
        let mut position = self.position;
        let mut encoded = Vec::with_capacity(frames.len());
        for frame in frames {
            let commit = next.ok_or_else(exhausted)?;
            let (bytes, end) = self.encode_at(frame, commit, position)?;
            position = end;
            next = commit.checked_add(1);
            encoded.push((commit, bytes));
        }
        self.sync_frames(
            encoded
                .iter()
                .map(|(commit, bytes)| (*commit, bytes.as_slice())),
            position,
            next,
            after_write,
        )
    }

    fn ready_commit(&self) -> Result<u64> {
        if self.faulted {
            return Err(Error::new(
                "WRITER_FAULTED",
                "recovery is required before further writes",
            ));
        }
        self.next_commit.ok_or_else(exhausted)
    }

    fn encode_at(&self, frame: &Frame, commit: u64, position: u64) -> Result<(Vec<u8>, u64)> {
        let bytes = encode_frame(frame, self.max_payload)?;
        header_total(
            &bytes[..72],
            FrameContext {
                next_commit: commit,
                ..self.context
            },
        )?;
        let end = position
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "journal byte counter exhausted"))?;
        Ok((bytes, end))
    }

    fn sync_frames<'a>(
        &mut self,
        encoded: impl Iterator<Item = (u64, &'a [u8])>,
        position: u64,
        next_commit: Option<u64>,
        mut after_write: impl FnMut(u64),
    ) -> Result<()> {
        // An error or unwind after the first append leaves an uncertain
        // prefix. Verified positions stay unavailable until recovery.
        self.faulted = true;
        for (commit, bytes) in encoded {
            self.io.write_all(bytes).map_err(|_| unknown())?;
            after_write(commit);
            if let Some(hash) = &mut self.verified_hash {
                hash.update(bytes);
            }
        }
        self.io.sync_all().map_err(|_| unknown())?;
        self.position = position;
        self.next_commit = next_commit;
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
fn exhausted() -> Error {
    Error::new("COUNTER_OVERFLOW", "commit counter exhausted")
}
fn unknown() -> Error {
    Error::new(
        "OUTCOME_UNKNOWN",
        "journal append or synchronization failed; recover and resolve the same request identity",
    )
}
