use crate::{Error, Result};
pub const MAX_FRAME_BYTES: usize = 64 * 1_048_576;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecordKind {
    Catalog,
    DataBatch,
    ProducerRegistration,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Frame {
    pub kind: RecordKind,
    pub instance: [u8; 16],
    pub generation: u64,
    pub commit: u64,
    pub previous_commit: u64,
    pub payload: Vec<u8>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FrameContext {
    pub instance: [u8; 16],
    pub generation: u64,
    pub next_commit: u64,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FrameRead {
    Complete { frame: Frame, consumed: usize },
    Incomplete,
}
const HEADER: usize = 72;
const OVERHEAD: usize = 96;
const MAGIC: &[u8; 8] = b"IVMLOG01";
const END: &[u8; 8] = b"IVMEND01";
fn corrupt(message: &str) -> Error {
    Error::new("CORRUPT_JOURNAL", message)
}
fn frame_limit() -> Error {
    Error::new("FRAME_LIMIT", "journal frame exceeds its bounded length")
}
impl RecordKind {
    fn code(self) -> u16 {
        match self {
            Self::Catalog => 1,
            Self::DataBatch => 2,
            Self::ProducerRegistration => 3,
        }
    }
    fn decode(value: u16) -> Result<Self> {
        match value {
            1 => Ok(Self::Catalog),
            2 => Ok(Self::DataBatch),
            3 => Ok(Self::ProducerRegistration),
            _ => Err(corrupt("unknown journal record kind")),
        }
    }
}
fn total_length(payload: u64) -> Result<usize> {
    if payload > (MAX_FRAME_BYTES - OVERHEAD) as u64 {
        return Err(frame_limit());
    }
    usize::try_from(payload)
        .ok()
        .and_then(|n| n.checked_add(OVERHEAD))
        .ok_or_else(frame_limit)
}
fn order(generation: u64, commit: u64, previous: u64) -> Result<()> {
    if generation == 0 || commit == 0 || previous.checked_add(1) != Some(commit) {
        return Err(corrupt("invalid journal generation or commit order"));
    }
    Ok(())
}
pub fn encode_frame(frame: &Frame, max_payload: usize) -> Result<Vec<u8>> {
    order(frame.generation, frame.commit, frame.previous_commit)?;
    if frame.payload.len() > max_payload {
        return Err(frame_limit());
    }
    let total = total_length(frame.payload.len() as u64)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(total)
        .map_err(|_| Error::new("RESOURCE_LIMIT", "cannot allocate bounded journal frame"))?;
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&1u16.to_le_bytes());
    bytes.extend_from_slice(&frame.kind.code().to_le_bytes());
    bytes.extend_from_slice(&(HEADER as u32).to_le_bytes());
    bytes.extend_from_slice(&(frame.payload.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&frame.instance);
    bytes.extend_from_slice(&frame.generation.to_le_bytes());
    bytes.extend_from_slice(&frame.commit.to_le_bytes());
    bytes.extend_from_slice(&frame.previous_commit.to_le_bytes());
    bytes.extend_from_slice(&crc32c::crc32c(&frame.payload).to_le_bytes());
    bytes.extend_from_slice(&crc32c::crc32c(&bytes[..68]).to_le_bytes());
    bytes.extend_from_slice(&frame.payload);
    bytes.extend_from_slice(&(total as u64).to_le_bytes());
    bytes.extend_from_slice(&frame.commit.to_le_bytes());
    bytes.extend_from_slice(END);
    Ok(bytes)
}

// Compare whatever bytes of a fixed/expected field are already available.
// Missing suffix bytes alone do not imply corruption; a conflicting prefix does.
fn matches_prefix(bytes: &[u8], offset: usize, expected: &[u8]) -> bool {
    let length = bytes.len().saturating_sub(offset).min(expected.len());
    length == 0 || bytes[offset..offset + length] == expected[..length]
}
fn expect_prefix(bytes: &[u8], offset: usize, expected: &[u8]) -> Result<()> {
    if !matches_prefix(bytes, offset, expected) {
        return Err(corrupt(
            "journal field differs from required format or history",
        ));
    }
    Ok(())
}
pub(crate) fn header_total(bytes: &[u8], context: FrameContext) -> Result<Option<usize>> {
    let previous = context
        .next_commit
        .checked_sub(1)
        .ok_or_else(|| corrupt("next commit cannot be zero"))?;
    if context.generation == 0 {
        return Err(corrupt("generation cannot be zero"));
    }
    expect_prefix(bytes, 0, MAGIC)?;
    if !matches_prefix(bytes, 8, &1u16.to_le_bytes()) {
        return Err(Error::new(
            "UNSUPPORTED_FORMAT",
            "unsupported journal frame version",
        ));
    }
    if ![1u16, 2, 3]
        .iter()
        .any(|kind| matches_prefix(bytes, 10, &kind.to_le_bytes()))
    {
        return Err(corrupt("unknown journal record kind"));
    }
    expect_prefix(bytes, 12, &(HEADER as u32).to_le_bytes())?;
    expect_prefix(bytes, 24, &context.instance)?;
    expect_prefix(bytes, 40, &context.generation.to_le_bytes())?;
    expect_prefix(bytes, 48, &context.next_commit.to_le_bytes())?;
    expect_prefix(bytes, 56, &previous.to_le_bytes())?;
    if bytes.len() >= 68 {
        expect_prefix(bytes, 68, &crc32c::crc32c(&bytes[..68]).to_le_bytes())?;
    }
    // Even a partial little-endian length can already exceed the format cap:
    // unread high bytes cannot make its minimum possible value smaller.
    let available = bytes.len().saturating_sub(16).min(8);
    let mut partial_length = [0u8; 8];
    if available > 0 {
        partial_length[..available].copy_from_slice(&bytes[16..16 + available]);
    }
    total_length(u64::from_le_bytes(partial_length))?;
    // Once all length bytes declare an empty payload its CRC is already
    // decidable, even if the remainder of the header has not been written.
    if bytes.len() >= 24 && partial_length == [0; 8] {
        expect_prefix(bytes, 64, &0u32.to_le_bytes())?;
    }
    if bytes.len() < HEADER {
        return Ok(None);
    }
    let payload = u64::from_le_bytes(bytes[16..24].try_into().expect("validated header width"));
    Ok(Some(total_length(payload)?))
}
pub fn decode_frame(bytes: &[u8], context: FrameContext) -> Result<FrameRead> {
    let Some(total) = header_total(bytes, context)? else {
        return Ok(FrameRead::Incomplete);
    };
    let payload_end = total - 24;
    if bytes.len() < payload_end {
        return Ok(FrameRead::Incomplete);
    }
    let checksum = u32::from_le_bytes(bytes[64..68].try_into().expect("validated header width"));
    if crc32c::crc32c(&bytes[HEADER..payload_end]) != checksum {
        return Err(corrupt("journal payload checksum mismatch"));
    }
    expect_prefix(bytes, payload_end, &(total as u64).to_le_bytes())?;
    expect_prefix(bytes, payload_end + 8, &context.next_commit.to_le_bytes())?;
    expect_prefix(bytes, payload_end + 16, END)?;
    if bytes.len() < total {
        return Ok(FrameRead::Incomplete);
    }
    let kind = RecordKind::decode(u16::from_le_bytes(
        bytes[10..12].try_into().expect("validated header width"),
    ))?;
    Ok(FrameRead::Complete {
        frame: Frame {
            kind,
            instance: context.instance,
            generation: context.generation,
            commit: context.next_commit,
            previous_commit: context.next_commit - 1,
            payload: bytes[HEADER..payload_end].to_vec(),
        },
        consumed: total,
    })
}

/// A payload can already be fully present and checksummed while its footer is
/// incomplete. The storage owner must validate that payload before tail repair.
pub(crate) fn complete_payload(bytes: &[u8], context: FrameContext) -> Result<Option<Frame>> {
    let Some(total) = header_total(bytes, context)? else {
        return Ok(None);
    };
    let end = total - 24;
    if bytes.len() < end {
        return Ok(None);
    }
    if crc32c::crc32c(&bytes[72..end])
        != u32::from_le_bytes(bytes[64..68].try_into().expect("validated header"))
    {
        return Err(corrupt("journal payload checksum mismatch"));
    }
    Ok(Some(Frame {
        kind: RecordKind::decode(u16::from_le_bytes(
            bytes[10..12].try_into().expect("validated header"),
        ))?,
        instance: context.instance,
        generation: context.generation,
        commit: context.next_commit,
        previous_commit: context.next_commit - 1,
        payload: bytes[72..end].to_vec(),
    }))
}
