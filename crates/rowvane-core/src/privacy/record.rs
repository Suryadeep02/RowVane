use chacha20poly1305::{AeadInOut, KeyInit, Tag, XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroizing;

const MAGIC: &[u8; 8] = b"RVNCRYPT";
const HEADER_BYTES: usize = 64;
const RECORD_BYTES: usize = 16;
const TAG_BYTES: usize = 16;
type Header = [u8; HEADER_BYTES];
type RecordHeader = [u8; RECORD_BYTES];
type Binding = [u8; 32];

#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum Artifact {
    Journal = 1,
    Checkpoint = 2,
    KeyWrap = 3,
    Identity = 4,
    Segment = 5,
    Manifest = 6,
    Gateway = 7,
    Backup = 8,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Error {
    Authentication,
    Entropy,
    Identity,
    Length,
    Order,
}

struct FileCipher {
    header: Header,
    key: XChaCha20Poly1305,
    binding: Binding,
    next: Option<u64>,
}

pub(super) struct RecordWriter(FileCipher);
pub(super) struct RecordReader(FileCipher);

impl FileCipher {
    fn new(header: Header, workspace_key: &[u8; 32], binding: Binding) -> Result<Self, Error> {
        let mut file_key = Zeroizing::new([0; 32]);
        let mut info = [0; HEADER_BYTES + 8];
        info[..8].copy_from_slice(b"rvnfile1");
        info[8..].copy_from_slice(&header);
        Hkdf::<Sha256>::new(Some(&header[48..]), workspace_key)
            .expand(&info, file_key.as_mut())
            .map_err(|_| Error::Identity)?;
        Ok(Self {
            header,
            key: XChaCha20Poly1305::new((&*file_key).into()),
            binding,
            next: Some(1),
        })
    }

    fn nonce_and_aad(
        &self,
        record: &RecordHeader,
    ) -> (XNonce, [u8; HEADER_BYTES + RECORD_BYTES + 32]) {
        let mut nonce = [0; 24];
        nonce[..16].copy_from_slice(&self.header[48..]);
        nonce[16..].copy_from_slice(&record[..8]);
        let mut aad = [0; HEADER_BYTES + RECORD_BYTES + 32];
        aad[..HEADER_BYTES].copy_from_slice(&self.header);
        aad[HEADER_BYTES..HEADER_BYTES + RECORD_BYTES].copy_from_slice(record);
        aad[HEADER_BYTES + RECORD_BYTES..].copy_from_slice(&self.binding);
        (nonce.into(), aad)
    }

    fn advance(&mut self, ordinal: u64, final_record: bool) {
        self.next = if final_record {
            None
        } else {
            ordinal.checked_add(1)
        };
    }
}

fn file_header(artifact: Artifact, instance: [u8; 16], key_id: [u8; 16]) -> Header {
    let mut header = [0; HEADER_BYTES];
    header[..8].copy_from_slice(MAGIC);
    header[8..10].copy_from_slice(&1u16.to_le_bytes());
    header[10] = artifact as u8;
    header[16..32].copy_from_slice(&instance);
    header[32..48].copy_from_slice(&key_id);
    header
}

impl RecordWriter {
    pub(super) fn fresh(
        artifact: Artifact,
        instance: [u8; 16],
        key_id: [u8; 16],
        key: &[u8; 32],
    ) -> Result<Self, Error> {
        Self::fresh_bound(artifact, instance, key_id, key, [0; 32])
    }

    pub(super) fn fresh_bound(
        artifact: Artifact,
        instance: [u8; 16],
        key_id: [u8; 16],
        key: &[u8; 32],
        binding: Binding,
    ) -> Result<Self, Error> {
        let mut header = file_header(artifact, instance, key_id);
        getrandom::fill(&mut header[48..]).map_err(|_| Error::Entropy)?;
        FileCipher::new(header, key, binding).map(Self)
    }

    pub(super) fn header(&self) -> Header {
        self.0.header
    }

    pub(super) fn seal(
        &mut self,
        clear: &[u8],
        final_record: bool,
        cap: usize,
    ) -> Result<Vec<u8>, Error> {
        let ordinal = self.0.next.ok_or(Error::Order)?;
        let bytes = u32::try_from(clear.len()).map_err(|_| Error::Length)?;
        if clear.len() > cap {
            return Err(Error::Length);
        }
        let mut record = [0; RECORD_BYTES];
        record[..8].copy_from_slice(&ordinal.to_le_bytes());
        record[8..12].copy_from_slice(&bytes.to_le_bytes());
        record[12] = u8::from(final_record);
        let (nonce, aad) = self.0.nonce_and_aad(&record);
        let mut sealed = Zeroizing::new(Vec::new());
        let total = clear
            .len()
            .checked_add(RECORD_BYTES + TAG_BYTES)
            .ok_or(Error::Length)?;
        sealed.try_reserve_exact(total).map_err(|_| Error::Length)?;
        sealed.extend_from_slice(&record);
        sealed.extend_from_slice(clear);
        // Burn the nonce even if the library rejects the record.
        self.0.advance(ordinal, final_record);
        let tag = self
            .0
            .key
            .encrypt_inout_detached(&nonce, &aad, (&mut sealed[RECORD_BYTES..]).into())
            .map_err(|_| Error::Authentication)?;
        sealed.extend_from_slice(&tag);
        Ok(std::mem::take(&mut *sealed))
    }
}

impl RecordReader {
    pub(super) fn open(
        header: Header,
        artifact: Artifact,
        instance: [u8; 16],
        key_id: [u8; 16],
        key: &[u8; 32],
    ) -> Result<Self, Error> {
        Self::open_bound(header, artifact, instance, key_id, key, [0; 32])
    }

    pub(super) fn open_bound(
        header: Header,
        artifact: Artifact,
        instance: [u8; 16],
        key_id: [u8; 16],
        key: &[u8; 32],
        binding: Binding,
    ) -> Result<Self, Error> {
        let expected = file_header(artifact, instance, key_id);
        if header[..48] != expected[..48] {
            return Err(Error::Identity);
        }
        FileCipher::new(header, key, binding).map(Self)
    }

    pub(super) fn unseal(&mut self, sealed: &[u8], cap: usize) -> Result<(Vec<u8>, bool), Error> {
        let record: RecordHeader = sealed
            .get(..RECORD_BYTES)
            .and_then(|header| header.try_into().ok())
            .ok_or(Error::Length)?;
        let ordinal = u64::from_le_bytes(record[..8].try_into().unwrap());
        if self.0.next != Some(ordinal) {
            return Err(Error::Order);
        }
        let final_record = match record[12..] {
            [0, 0, 0, 0] => false,
            [1, 0, 0, 0] => true,
            _ => return Err(Error::Identity),
        };
        let bytes = u32::from_le_bytes(record[8..12].try_into().unwrap()) as usize;
        if bytes > cap || bytes.checked_add(RECORD_BYTES + TAG_BYTES) != Some(sealed.len()) {
            return Err(Error::Length);
        }
        let (nonce, aad) = self.0.nonce_and_aad(&record);
        let tail = RECORD_BYTES + bytes;
        let tag: [u8; TAG_BYTES] = sealed[tail..].try_into().unwrap();
        let mut plaintext = Zeroizing::new(Vec::new());
        plaintext
            .try_reserve_exact(bytes)
            .map_err(|_| Error::Length)?;
        plaintext.extend_from_slice(&sealed[RECORD_BYTES..tail]);
        self.0
            .key
            .decrypt_inout_detached(
                &nonce,
                &aad,
                plaintext.as_mut_slice().into(),
                &Tag::from(tag),
            )
            .map_err(|_| Error::Authentication)?;
        self.0.advance(ordinal, final_record);
        Ok((std::mem::take(&mut *plaintext), final_record))
    }
}
