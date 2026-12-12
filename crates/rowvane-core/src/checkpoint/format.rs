use crate::{Error, Result, durable::Id};
use sha2::{Digest, Sha256};
use std::io::{self, IoSlice, Read, Write};
pub(super) const CAP: usize = crate::journal::MAX_FRAME_BYTES - 96;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Version {
    V1 = 1,
    V2 = 2,
    V3 = 3,
    V4 = 4,
    V5 = 5,
    V6 = 6,
    V7 = 7,
    V8 = 8,
}

impl Version {
    pub(super) fn logical_domain(self) -> &'static [u8] {
        match self {
            Self::V1 => b"rowvane-logical-state-v1\0",
            Self::V2 => b"rowvane-logical-state-v2\0",
            Self::V3 => b"rowvane-logical-state-v3\0",
            Self::V4 => b"rowvane-logical-state-v4\0",
            Self::V5 => b"rowvane-logical-state-v5\0",
            Self::V6 => b"rowvane-logical-state-v6\0",
            Self::V7 => b"rowvane-logical-state-v7\0",
            Self::V8 => b"rowvane-logical-state-v8\0",
        }
    }

    pub(super) fn derived_domain(self) -> &'static [u8] {
        match self {
            Self::V1 => b"rowvane-derived-state-v1\0",
            Self::V2 => b"rowvane-derived-state-v2\0",
            Self::V3 => b"rowvane-derived-state-v3\0",
            Self::V4 => b"rowvane-derived-state-v4\0",
            Self::V5 => b"rowvane-derived-state-v5\0",
            Self::V6 => b"rowvane-derived-state-v6\0",
            Self::V7 => b"rowvane-derived-state-v7\0",
            Self::V8 => b"rowvane-derived-state-v8\0",
        }
    }
}
pub(super) fn corrupt() -> Error {
    Error::new(
        "CORRUPT_CHECKPOINT",
        "checkpoint envelope, ordering or integrity validation failed",
    )
}
pub(super) fn resource() -> Error {
    Error::new(
        "RECOVERY_RESOURCE_INCOMPATIBLE",
        "checkpoint buffers or reconstruction exceed configured estimates; preserve history and provide adequate resources",
    )
}
pub(super) fn io_error() -> Error {
    Error::new(
        "STORAGE_IO",
        "checkpoint read/write failed; preserve files for recovery",
    )
}
pub(super) fn map_error(error: Error) -> Error {
    if error.code == "MEMORY_LIMIT"
        || error.code == "RESOURCE_LIMIT"
        || error.code == "RECOVERY_RESOURCE_INCOMPATIBLE"
    {
        resource()
    } else if error.code.starts_with("UNSUPPORTED_") {
        error
    } else {
        corrupt()
    }
}
pub(super) fn identity(id: &Id) -> [u8; 16] {
    u128::from_str_radix(&id.as_str().replace('-', ""), 16)
        .expect("validated UUID")
        .to_be_bytes()
}
pub(super) fn header(instance: &Id, cut: u64, version: Version) -> [u8; 64] {
    let mut bytes = [0; 64];
    bytes[..8].copy_from_slice(b"RVNSNP01");
    bytes[8..10].copy_from_slice(&(version as u16).to_le_bytes());
    bytes[10..12].copy_from_slice(&64u16.to_le_bytes());
    bytes[16..32].copy_from_slice(&identity(instance));
    bytes[32..40].copy_from_slice(&cut.to_le_bytes());
    bytes[40..44].copy_from_slice(&(version as u32).to_le_bytes());
    bytes[44..48].copy_from_slice(&(CAP as u32).to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..60]);
    bytes[60..64].copy_from_slice(&crc.to_le_bytes());
    bytes
}
pub(super) fn validate_header(bytes: &[u8; 64], instance: &Id, cut: u64) -> Result<Version> {
    if &bytes[..8] != b"RVNSNP01" {
        return Err(corrupt());
    }
    let format = u16::from_le_bytes(bytes[8..10].try_into().expect("fixed header"));
    let semantics = u32::from_le_bytes(bytes[40..44].try_into().expect("fixed header"));
    let version = match (format, semantics) {
        (1, 1) => Version::V1,
        (2, 2) => Version::V2,
        (3, 3) => Version::V3,
        (4, 4) => Version::V4,
        (5, 5) => Version::V5,
        (6, 6) => Version::V6,
        (7, 7) => Version::V7,
        (8, 8) => Version::V8,
        (1, _) => {
            return Err(Error::new(
                "UNSUPPORTED_SEMANTICS",
                "unsupported checkpoint semantics",
            ));
        }
        _ => {
            return Err(Error::new(
                "UNSUPPORTED_CHECKPOINT_FORMAT",
                "unsupported streaming checkpoint format",
            ));
        }
    };
    if bytes[10..12] != 64u16.to_le_bytes()
        || bytes[12..16] != [0; 4]
        || bytes[16..32] != identity(instance)
        || bytes[32..40] != cut.to_le_bytes()
        || bytes[44..48] != (CAP as u32).to_le_bytes()
        || bytes[48..60] != [0; 12]
        || bytes[60..64] != crc32c::crc32c(&bytes[..60]).to_le_bytes()
    {
        return Err(corrupt());
    }
    Ok(version)
}
pub(super) fn record_header(kind: u16, ordinal: u64, length: usize) -> Result<[u8; 32]> {
    if !(1..=10).contains(&kind) || ordinal == 0 || length > CAP {
        return Err(corrupt());
    }
    let mut bytes = [0; 32];
    bytes[..8].copy_from_slice(b"RVNSREC1");
    bytes[8..10].copy_from_slice(&1u16.to_le_bytes());
    bytes[10..12].copy_from_slice(&kind.to_le_bytes());
    bytes[12..16].copy_from_slice(&32u32.to_le_bytes());
    bytes[16..24].copy_from_slice(&ordinal.to_le_bytes());
    bytes[24..28].copy_from_slice(&(length as u32).to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..28]);
    bytes[28..32].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}
pub(super) fn record_length(bytes: &[u8; 32], ordinal: u64) -> Result<(u16, usize)> {
    if &bytes[..8] != b"RVNSREC1" {
        return Err(corrupt());
    }
    if bytes[8..10] != 1u16.to_le_bytes() {
        return Err(Error::new(
            "UNSUPPORTED_CHECKPOINT_FORMAT",
            "unsupported checkpoint record format",
        ));
    }
    let kind = u16::from_le_bytes(bytes[10..12].try_into().expect("fixed header"));
    let length = u32::from_le_bytes(bytes[24..28].try_into().expect("fixed header")) as usize;
    if bytes[12..16] != 32u32.to_le_bytes()
        || bytes[16..24] != ordinal.to_le_bytes()
        || bytes[28..32] != crc32c::crc32c(&bytes[..28]).to_le_bytes()
        || !(1..=10).contains(&kind)
        || length > CAP
    {
        return Err(corrupt());
    }
    Ok((kind, length))
}
pub(super) fn footer(payload: &[u8]) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&(payload.len() as u64 + 48).to_le_bytes());
    bytes[8..12].copy_from_slice(&crc32c::crc32c(payload).to_le_bytes());
    bytes[12..].copy_from_slice(b"SNP1");
    bytes
}
pub(super) fn exact(reader: &mut impl Read, bytes: &mut [u8]) -> Result<()> {
    reader.read_exact(bytes).map_err(|error| {
        if error.kind() == io::ErrorKind::UnexpectedEof {
            corrupt()
        } else {
            io_error()
        }
    })
}
pub(super) struct Output<'a, W: Write> {
    pub inner: &'a mut W,
    pub hash: Sha256,
    pub bytes: u64,
}
impl<W: Write> Output<'_, W> {
    pub(super) fn write_record(&mut self, pieces: [&[u8]; 3]) -> io::Result<()> {
        let length = pieces.iter().map(|piece| piece.len() as u64).sum();
        let total = self
            .bytes
            .checked_add(length)
            .ok_or_else(|| io::Error::other("checkpoint byte counter overflow"))?;
        let mut vectors = pieces.map(IoSlice::new);
        let mut pending = vectors.as_mut_slice();
        while !pending.is_empty() {
            match self.inner.write_vectored(pending) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => IoSlice::advance_slices(&mut pending, written),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
        for piece in pieces {
            self.hash.update(piece);
        }
        self.bytes = total;
        Ok(())
    }
}
impl<W: Write> Write for Output<'_, W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(data)?;
        let total = self
            .bytes
            .checked_add(n as u64)
            .ok_or_else(|| io::Error::other("checkpoint byte counter overflow"))?;
        self.hash.update(&data[..n]);
        self.bytes = total;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
pub(super) struct Input<'a, R: Read> {
    pub inner: &'a mut R,
    pub hash: Sha256,
    pub bytes: u64,
}
impl<R: Read> Read for Input<'_, R> {
    fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(data)?;
        self.bytes = self
            .bytes
            .checked_add(n as u64)
            .ok_or_else(|| io::Error::other("checkpoint byte counter overflow"))?;
        self.hash.update(&data[..n]);
        Ok(n)
    }
}
