use super::*;
use crate::canonical;
use sha2::{Digest, Sha256};
use std::io::{self, Read, Write};

const HEADER: u64 = 72;
const RECORD: u64 = 8;
const FOOTER: u64 = 16;
const MAX_RECORD: usize = 1_048_576;

fn storage_io() -> Error {
    Error::new("STORAGE_IO", "state segment read or write failed")
}

fn io_error(error: io::Error) -> Error {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        corrupt()
    } else {
        storage_io()
    }
}

pub(super) fn header(identity: &SegmentIdentity) -> Result<[u8; HEADER as usize]> {
    if identity.commit == 0 || identity.schema_version == 0 {
        return Err(Error::new(
            "INVALID_SEGMENT_IDENTITY",
            "segment commit and schema start at one",
        ));
    }
    let mut bytes = [0; HEADER as usize];
    bytes[..8].copy_from_slice(b"RVNSEG01");
    bytes[8..10].copy_from_slice(&1_u16.to_le_bytes());
    bytes[10..12].copy_from_slice(&(HEADER as u16).to_le_bytes());
    bytes[12..28].copy_from_slice(&super::super::recover::instance_bytes(&identity.instance));
    bytes[28..44].copy_from_slice(&super::super::recover::instance_bytes(&identity.relation));
    bytes[44..52].copy_from_slice(&identity.schema_version.to_le_bytes());
    bytes[52..60].copy_from_slice(&identity.commit.to_le_bytes());
    bytes[60..64].copy_from_slice(&identity.ordinal.to_le_bytes());
    bytes[64..68].copy_from_slice(
        &identity
            .key_column
            .map_or(u32::MAX, u32::from)
            .to_le_bytes(),
    );
    let crc = crc32c::crc32c(&bytes[..68]);
    bytes[68..].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

fn footer(entries: u64) -> [u8; FOOTER as usize] {
    let mut bytes = [0; FOOTER as usize];
    bytes[..8].copy_from_slice(b"RVNSEAL1");
    bytes[8..].copy_from_slice(&entries.to_le_bytes());
    bytes
}

fn write_piece(writer: &mut impl Write, digest: &mut Sha256, bytes: &[u8]) -> Result<()> {
    writer.write_all(bytes).map_err(|_| storage_io())?;
    digest.update(bytes);
    Ok(())
}

#[cfg(test)]
pub(super) fn write_segment(
    writer: impl Write,
    identity: SegmentIdentity,
    entries: impl IntoIterator<Item = Result<SegmentEntry>>,
    limits: SegmentLimits<'_>,
) -> Result<SegmentReference> {
    write_segment_chunk(
        writer,
        identity,
        &mut entries.into_iter().peekable(),
        limits,
        false,
    )
}

pub(super) fn write_segment_chunk(
    mut writer: impl Write,
    identity: SegmentIdentity,
    entries: &mut std::iter::Peekable<impl Iterator<Item = Result<SegmentEntry>>>,
    limits: SegmentLimits<'_>,
    split: bool,
) -> Result<SegmentReference> {
    if limits.max_bytes < HEADER + FOOTER {
        return Err(size_limit());
    }
    let mut digest = Sha256::new();
    write_piece(&mut writer, &mut digest, &header(&identity)?)?;
    let mut bytes = HEADER;
    let mut count = 0;
    let mut previous = None;
    while let Some(entry) = entries.peek() {
        let entry = entry.as_ref().map_err(Clone::clone)?;
        entry.validate(&identity)?;
        if previous.as_ref().is_some_and(|key| key >= &entry.key) {
            return Err(Error::new(
                "INVALID_SEGMENT_ORDER",
                "segment keys must be strictly increasing",
            ));
        }
        let room = (limits.max_bytes - bytes).saturating_sub(RECORD + FOOTER);
        let byte_limit = limits.max_record_bytes.min(MAX_RECORD);
        let retained = previous
            .as_ref()
            .map_or(0, crate::memory::row)
            .saturating_add(entry.estimated_bytes());
        let workspace = limits
            .max_working_bytes
            .checked_sub(retained)
            .ok_or_else(memory_limit)?;
        let metrics =
            canonical::metrics::serialized(entry, byte_limit, workspace).map_err(|error| {
                if error.code == "FRAME_LIMIT" {
                    size_limit()
                } else {
                    error
                }
            })?;
        if metrics.bytes as u64 > room {
            if split && count > 0 {
                break;
            }
            return Err(size_limit());
        }
        let entry = entries.next().expect("peeked entry")?;
        let json = serde_json::to_value(&entry)
            .map_err(|_| Error::new("INVALID_SEGMENT_ENTRY", "cannot encode typed entry"))?;
        let payload = canonical::encode(&json)?;
        if payload.len() > byte_limit || payload.len() as u64 > room {
            return Err(size_limit());
        }
        let mut record = [0; RECORD as usize];
        record[..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        record[4..].copy_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
        write_piece(&mut writer, &mut digest, &record)?;
        write_piece(&mut writer, &mut digest, &payload)?;
        bytes += RECORD + payload.len() as u64;
        count += 1;
        previous = Some(entry.key);
    }
    write_piece(&mut writer, &mut digest, &footer(count))?;
    Ok(SegmentReference {
        identity,
        entries: count,
        bytes: bytes + FOOTER,
        sha256: digest.finalize().into(),
    })
}

pub(super) struct SegmentReader<R> {
    input: R,
    pub(super) reference: SegmentReference,
    max_record_bytes: usize,
    max_working_bytes: u64,
    digest: Sha256,
    bytes: u64,
    count: u64,
    previous: Option<Vec<Value>>,
    sealed: bool,
    failed: bool,
}

impl<R: Read> SegmentReader<R> {
    pub(super) fn open(
        input: R,
        reference: SegmentReference,
        limits: SegmentLimits<'_>,
    ) -> Result<Self> {
        if reference.bytes > limits.max_bytes {
            return Err(size_limit());
        }
        if reference.bytes < HEADER + FOOTER
            || reference.entries > (reference.bytes - HEADER - FOOTER) / (RECORD + 1)
        {
            return Err(corrupt());
        }
        let mut reader = Self {
            input,
            reference,
            max_record_bytes: limits.max_record_bytes,
            max_working_bytes: limits.max_working_bytes,
            digest: Sha256::new(),
            bytes: 0,
            count: 0,
            previous: None,
            sealed: false,
            failed: false,
        };
        let mut actual = [0; HEADER as usize];
        reader.read_piece(&mut actual)?;
        if actual != header(&reader.reference.identity).map_err(|_| corrupt())? {
            return Err(corrupt());
        }
        Ok(reader)
    }

    pub(super) fn limit_workspace(&mut self, maximum: u64) {
        self.max_working_bytes = self.max_working_bytes.min(maximum);
    }

    pub(super) fn is_unread(&self) -> bool {
        self.bytes == HEADER && !self.failed && !self.sealed
    }

    fn read_piece(&mut self, bytes: &mut [u8]) -> Result<()> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len() as u64)
            .filter(|total| *total <= self.reference.bytes)
            .ok_or_else(corrupt)?;
        self.input.read_exact(bytes).map_err(io_error)?;
        self.digest.update(bytes);
        Ok(())
    }

    /// Entries are tentative until a successful EOF verifies the reference digest.
    pub(super) fn next_entry(&mut self) -> Result<Option<SegmentEntry>> {
        if self.failed {
            return Err(corrupt());
        }
        if self.sealed {
            return Ok(None);
        }
        let result = self.read_next();
        self.failed = result.is_err();
        result
    }

    fn read_next(&mut self) -> Result<Option<SegmentEntry>> {
        if self.count == self.reference.entries {
            let mut seal = [0; FOOTER as usize];
            self.read_piece(&mut seal)?;
            let digest: [u8; 32] = std::mem::take(&mut self.digest).finalize().into();
            if seal != footer(self.count)
                || self.bytes != self.reference.bytes
                || digest != self.reference.sha256
            {
                return Err(corrupt());
            }
            match self.input.read_exact(&mut [0]) {
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {}
                Ok(()) => return Err(corrupt()),
                Err(error) => return Err(io_error(error)),
            }
            self.sealed = true;
            return Ok(None);
        }
        let mut record = [0; RECORD as usize];
        self.read_piece(&mut record)?;
        let length =
            u32::from_le_bytes(record[..4].try_into().expect("fixed record header")) as usize;
        if length == 0
            || length > MAX_RECORD
            || (length as u64) > (self.reference.bytes - self.bytes).saturating_sub(FOOTER)
        {
            return Err(corrupt());
        }
        if length > self.max_record_bytes {
            return Err(size_limit());
        }
        let workspace = self
            .max_working_bytes
            .saturating_sub(self.previous.as_ref().map_or(0, crate::memory::row));
        if length as u64 > workspace {
            return Err(memory_limit());
        }
        let mut payload = vec![0; length];
        self.read_piece(&mut payload)?;
        if crc32c::crc32c(&payload).to_le_bytes() != record[4..] {
            return Err(corrupt());
        }
        canonical::metrics::input(&payload, workspace).map_err(|error| {
            if error.code == "MEMORY_LIMIT" {
                error
            } else {
                corrupt()
            }
        })?;
        let text = std::str::from_utf8(&payload).map_err(|_| corrupt())?;
        let json = canonical::parse_json(text).map_err(|_| corrupt())?;
        if canonical::encode(&json).map_err(|_| corrupt())? != payload {
            return Err(corrupt());
        }
        let entry: SegmentEntry = serde_json::from_value(json).map_err(|_| corrupt())?;
        entry
            .validate(&self.reference.identity)
            .map_err(|_| corrupt())?;
        if self.previous.as_ref().is_some_and(|key| key >= &entry.key) {
            return Err(corrupt());
        }
        if entry
            .estimated_bytes()
            .saturating_add(crate::memory::row(&entry.key))
            .saturating_add(payload.capacity() as u64)
            > workspace
        {
            return Err(memory_limit());
        }
        self.previous = Some(entry.key.clone());
        self.count += 1;
        Ok(Some(entry))
    }
}
