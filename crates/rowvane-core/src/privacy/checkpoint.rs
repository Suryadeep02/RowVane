#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encrypted_checkpoint_checks_the_complete_chunk_stream_and_cut() {
        let key = [97; 32];
        let id = [29; 16];
        let instance = [37; 16];
        let marker = b"checkpoint test payload";
        let clear = marker.repeat(4000);
        let sealed = encode(&clear, instance, id, 13, &key).unwrap();
        assert!(!sealed.windows(marker.len()).any(|part| part == marker));
        assert_eq!(decode(&sealed, instance, id, 13, &key).unwrap(), clear);
        assert!(decode(&sealed, instance, id, 14, &key).is_err());
        for end in [72, sealed.len() / 2, sealed.len() - 1] {
            assert!(decode(&sealed[..end], instance, id, 13, &key).is_err());
        }
        let mut extra = sealed;
        extra.push(0);
        assert!(decode(&extra, instance, id, 13, &key).is_err());
    }
}

#[cfg(test)]
fn encode(
    clear: &[u8],
    instance: [u8; 16],
    id: [u8; 16],
    cut: u64,
    key: &[u8; 32],
) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut writer = EncryptedOutput::open(
        &mut bytes,
        Artifact::Checkpoint,
        instance,
        id,
        checkpoint_binding(cut),
        key,
    )?;
    writer.write_all(clear)?;
    let digest = writer.finish()?;
    assert_eq!(digest.bytes, bytes.len() as u64);
    assert_eq!(digest.sha256, format!("{:x}", Sha256::digest(&bytes)));
    Ok(bytes)
}

#[cfg(test)]
fn decode(
    sealed: &[u8],
    instance: [u8; 16],
    id: [u8; 16],
    cut: u64,
    key: &[u8; 32],
) -> io::Result<Vec<u8>> {
    let mut plain = Vec::new();
    let mut reader = EncryptedInput::open(
        sealed,
        Artifact::Checkpoint,
        instance,
        id,
        checkpoint_binding(cut),
        key,
    )?;
    reader.read_to_end(&mut plain)?;
    let digest = reader.finish()?;
    assert_eq!(digest.bytes, sealed.len() as u64);
    assert_eq!(digest.sha256, format!("{:x}", Sha256::digest(sealed)));
    Ok(plain)
}
use super::record::{Artifact, RecordReader, RecordWriter};
use sha2::{Digest, Sha256};
use std::io::{self, Read, Write};
use zeroize::{Zeroize, Zeroizing};

pub(super) const CHUNK_BYTES: usize = 32 * 1024;
const HEADER_BYTES: usize = 64;
const RECORD_BYTES: usize = 16;
const TAG_BYTES: usize = 16;

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct FileDigest {
    pub bytes: u64,
    pub sha256: String,
}

pub(crate) struct EncryptedOutput<W> {
    inner: W,
    record: RecordWriter,
    buffer: Zeroizing<Vec<u8>>,
    bytes: u64,
    digest: Sha256,
}

pub(crate) struct EncryptedInput<R> {
    inner: R,
    record: RecordReader,
    buffer: Zeroizing<Vec<u8>>,
    consumed: usize,
    ended: bool,
    bytes: u64,
    digest: Sha256,
}

fn rejected(_: super::record::Error) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "encrypted file record failed validation",
    )
}

impl<W: Write> EncryptedOutput<W> {
    pub(super) fn open(
        inner: W,
        artifact: Artifact,
        instance: [u8; 16],
        key_id: [u8; 16],
        binding: [u8; 32],
        key: &[u8; 32],
    ) -> io::Result<Self> {
        let record = RecordWriter::fresh_bound(artifact, instance, key_id, key, binding)
            .map_err(rejected)?;
        let header = record.header();
        let mut out = Self {
            inner,
            record,
            buffer: Zeroizing::new(Vec::with_capacity(CHUNK_BYTES)),
            bytes: 0,
            digest: Sha256::new(),
        };
        out.write_ciphertext(&header)?;
        Ok(out)
    }

    fn write_ciphertext(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.inner.write_all(bytes)?;
        self.bytes = self
            .bytes
            .checked_add(bytes.len() as u64)
            .ok_or(io::ErrorKind::InvalidData)?;
        self.digest.update(bytes);
        Ok(())
    }

    fn seal(&mut self, final_record: bool) -> io::Result<()> {
        let packet = self
            .record
            .seal(&self.buffer, final_record, CHUNK_BYTES)
            .map_err(rejected)?;
        self.buffer.as_mut_slice().zeroize();
        self.buffer.clear();
        self.write_ciphertext(&packet)
    }

    pub(crate) fn finish(mut self) -> io::Result<FileDigest> {
        self.seal(true)?;
        self.inner.flush()?;
        Ok(FileDigest {
            bytes: self.bytes,
            sha256: format!("{:x}", self.digest.finalize()),
        })
    }
}

impl<W: Write> Write for EncryptedOutput<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        if self.buffer.len() == CHUNK_BYTES {
            self.seal(false)?;
        }
        let count = data.len().min(CHUNK_BYTES - self.buffer.len());
        self.buffer.extend_from_slice(&data[..count]);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buffer.is_empty() {
            self.seal(false)?;
        }
        self.inner.flush()
    }
}

impl<R: Read> EncryptedInput<R> {
    pub(super) fn open(
        mut inner: R,
        artifact: Artifact,
        instance: [u8; 16],
        key_id: [u8; 16],
        binding: [u8; 32],
        key: &[u8; 32],
    ) -> io::Result<Self> {
        let mut header = [0; HEADER_BYTES];
        inner.read_exact(&mut header)?;
        let record = RecordReader::open_bound(header, artifact, instance, key_id, key, binding)
            .map_err(rejected)?;
        let mut digest = Sha256::new();
        digest.update(header);
        Ok(Self {
            inner,
            record,
            buffer: Zeroizing::new(Vec::new()),
            consumed: 0,
            ended: false,
            bytes: HEADER_BYTES as u64,
            digest,
        })
    }

    fn refill(&mut self) -> io::Result<()> {
        let mut header = [0; RECORD_BYTES];
        self.inner.read_exact(&mut header)?;
        let bytes = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        if bytes > CHUNK_BYTES {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut packet = vec![0; RECORD_BYTES + bytes + TAG_BYTES];
        packet[..RECORD_BYTES].copy_from_slice(&header);
        self.inner.read_exact(&mut packet[RECORD_BYTES..])?;
        let (clear, end) = self.record.unseal(&packet, CHUNK_BYTES).map_err(rejected)?;
        self.buffer = Zeroizing::new(clear);
        self.consumed = 0;
        self.ended = end;
        self.bytes = self
            .bytes
            .checked_add(packet.len() as u64)
            .ok_or(io::ErrorKind::InvalidData)?;
        self.digest.update(packet);
        if end {
            let mut trailing = [0];
            loop {
                match self.inner.read(&mut trailing) {
                    Ok(0) => break,
                    Ok(_) => return Err(io::ErrorKind::InvalidData.into()),
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> io::Result<FileDigest> {
        if !self.ended || self.consumed != self.buffer.len() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(FileDigest {
            bytes: self.bytes,
            sha256: format!("{:x}", self.digest.finalize()),
        })
    }
}

impl<R: Read> Read for EncryptedInput<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        while !self.ended && self.consumed == self.buffer.len() {
            self.refill()?;
        }
        let count = out.len().min(self.buffer.len() - self.consumed);
        let end = self.consumed + count;
        out[..count].copy_from_slice(&self.buffer[self.consumed..end]);
        self.buffer[self.consumed..end].zeroize();
        self.consumed = end;
        Ok(count)
    }
}

pub(super) fn checkpoint_binding(cut: u64) -> [u8; 32] {
    let mut binding = [0; 32];
    binding[..8].copy_from_slice(&cut.to_le_bytes());
    binding
}
