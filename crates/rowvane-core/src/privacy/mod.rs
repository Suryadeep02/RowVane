mod checkpoint;
pub(crate) use checkpoint::EncryptedInput;
pub(crate) use checkpoint::FileDigest;
pub(crate) use journal::ENVELOPE_BYTES as JOURNAL_ENVELOPE_BYTES;
use std::io::{Read, Write};
mod journal;
mod record;
mod wrapping;

use crate::{Error, Result, journal::Frame};
use serde::{Deserialize, Serialize};
use std::fmt;
use zeroize::Zeroizing;

pub struct WorkspaceKey {
    id: [u8; 16],
    bytes: Zeroizing<[u8; 32]>,
    owner_id: [u8; 16],
    owner_bytes: Zeroizing<[u8; 32]>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyProof {
    pub key_id: [u8; 16],
    pub sealed: Vec<u8>,
}

const IDENTITY_PROOF: &[u8] = b"rowvane encrypted workspace v1";
pub(crate) const CHECKPOINT_WORKSPACE: u64 = (checkpoint::CHUNK_BYTES * 4 + 4096) as u64;

pub(crate) fn checkpoint_wire_bytes(plaintext: u64) -> u64 {
    plaintext.saturating_add(64).saturating_add(
        plaintext
            .div_ceil(checkpoint::CHUNK_BYTES as u64)
            .max(1)
            .saturating_mul(32),
    )
}

pub(crate) fn file_error(_: std::io::Error) -> Error {
    Error::new(
        "ENCRYPTED_CHECKPOINT_IO",
        "encrypted checkpoint validation or I/O failed",
    )
}

pub(crate) fn key_required() -> Error {
    Error::new("KEY_REQUIRED", "encrypted workspace requires its key")
}

fn authentication() -> Error {
    Error::new(
        "KEY_AUTHENTICATION",
        "encrypted workspace authentication failed",
    )
}

fn crypto_error(error: record::Error) -> Error {
    match error {
        record::Error::Length => Error::new(
            "ENCRYPTED_RECORD_LIMIT",
            "encrypted record exceeds the available length",
        ),
        record::Error::Entropy => {
            Error::new("RANDOM_SOURCE", "cannot create encrypted file identity")
        }
        _ => authentication(),
    }
}

impl WorkspaceKey {
    pub fn generate_replacement(&self) -> Result<Self> {
        let (id, bytes) = generate_key_material()?;
        Ok(Self {
            id,
            bytes,
            owner_id: self.owner_id,
            owner_bytes: self.owner_bytes.clone(),
        })
    }

    pub fn generate() -> Result<Self> {
        let (id, bytes) = generate_key_material()?;
        let (owner_id, owner_bytes) = generate_key_material()?;
        Ok(Self {
            id,
            bytes,
            owner_id,
            owner_bytes,
        })
    }

    pub fn id(&self) -> [u8; 16] {
        self.id
    }

    pub fn wrap_recovery_key(&self, instance: [u8; 16], passphrase: &[u8]) -> Result<Vec<u8>> {
        let mut bundle = Zeroizing::new([0; wrapping::KEY_BYTES]);
        bundle[..32].copy_from_slice(self.bytes.as_ref());
        bundle[32..48].copy_from_slice(&self.owner_id);
        bundle[48..].copy_from_slice(self.owner_bytes.as_ref());
        wrapping::wrap(instance, self.id, &bundle, passphrase).map_err(crypto_error)
    }

    pub fn unwrap_recovery_key(packet: &[u8], passphrase: &[u8]) -> Result<Self> {
        let (instance, id) = wrapping::key_identity(packet).map_err(crypto_error)?;
        let bundle =
            wrapping::unwrap_key(packet, instance, id, passphrase).map_err(crypto_error)?;
        let mut bytes = Zeroizing::new([0; 32]);
        bytes.copy_from_slice(&bundle[..32]);
        let mut owner_id = [0; 16];
        owner_id.copy_from_slice(&bundle[32..48]);
        let mut owner_bytes = Zeroizing::new([0; 32]);
        owner_bytes.copy_from_slice(&bundle[48..]);
        Ok(Self {
            id,
            bytes,
            owner_id,
            owner_bytes,
        })
    }

    pub fn seal_gateway_field(
        &self,
        instance: [u8; 16],
        binding: [u8; 32],
        clear: &[u8],
        max_bytes: usize,
    ) -> Result<Vec<u8>> {
        let mut writer = record::RecordWriter::fresh_bound(
            record::Artifact::Gateway,
            instance,
            self.owner_id,
            &self.owner_bytes,
            binding,
        )
        .map_err(crypto_error)?;
        let sealed = writer.seal(clear, true, max_bytes).map_err(crypto_error)?;
        let mut result = writer.header().to_vec();
        result.extend(sealed);
        Ok(result)
    }

    pub fn open_gateway_field(
        &self,
        instance: [u8; 16],
        binding: [u8; 32],
        sealed: &[u8],
        max_bytes: usize,
    ) -> Result<Zeroizing<Vec<u8>>> {
        if sealed.len() < 96 || sealed.len() - 96 > max_bytes {
            return Err(crypto_error(record::Error::Length));
        }
        let mut reader = record::RecordReader::open_bound(
            sealed[..64].try_into().expect("validated field header"),
            record::Artifact::Gateway,
            instance,
            self.owner_id,
            &self.owner_bytes,
            binding,
        )
        .map_err(crypto_error)?;
        let (clear, final_record) = reader
            .unseal(&sealed[64..], max_bytes)
            .map_err(crypto_error)?;
        let clear = Zeroizing::new(clear);
        if !final_record {
            return Err(authentication());
        }
        Ok(clear)
    }

    pub(crate) fn prove(&self, instance: [u8; 16], disk: bool) -> Result<KeyProof> {
        self.make_proof(record::Artifact::Identity, instance, identity_binding(disk))
    }

    pub(crate) fn prove_manifest(&self, instance: [u8; 16], binding: [u8; 32]) -> Result<KeyProof> {
        self.make_proof(record::Artifact::Manifest, instance, binding)
    }

    pub fn prove_backup(&self, instance: [u8; 16], binding: [u8; 32]) -> Result<KeyProof> {
        self.make_proof(record::Artifact::Backup, instance, binding)
    }

    pub fn verify_backup(
        &self,
        instance: [u8; 16],
        binding: [u8; 32],
        proof: &KeyProof,
    ) -> Result<()> {
        self.verify_proof(record::Artifact::Backup, instance, binding, proof)
    }

    fn make_proof(
        &self,
        role: record::Artifact,
        instance: [u8; 16],
        binding: [u8; 32],
    ) -> Result<KeyProof> {
        let (id, bytes) = self.proof_key(role);
        let mut writer = record::RecordWriter::fresh_bound(role, instance, id, bytes, binding)
            .map_err(crypto_error)?;
        let mut sealed = writer.header().to_vec();
        sealed.extend(
            writer
                .seal(IDENTITY_PROOF, true, IDENTITY_PROOF.len())
                .map_err(crypto_error)?,
        );
        Ok(KeyProof { key_id: id, sealed })
    }

    pub(crate) fn validate_proof(
        &self,
        instance: [u8; 16],
        disk: bool,
        proof: &KeyProof,
    ) -> Result<()> {
        self.verify_proof(
            record::Artifact::Identity,
            instance,
            identity_binding(disk),
            proof,
        )
    }

    pub(crate) fn validate_manifest(
        &self,
        instance: [u8; 16],
        binding: [u8; 32],
        proof: &KeyProof,
    ) -> Result<()> {
        self.verify_proof(record::Artifact::Manifest, instance, binding, proof)
    }

    fn verify_proof(
        &self,
        role: record::Artifact,
        instance: [u8; 16],
        binding: [u8; 32],
        proof: &KeyProof,
    ) -> Result<()> {
        let (id, bytes) = self.proof_key(role);
        if proof.key_id != id || proof.sealed.len() != 96 + IDENTITY_PROOF.len() {
            return Err(authentication());
        }
        let mut reader = record::RecordReader::open_bound(
            proof.sealed[..64]
                .try_into()
                .expect("validated proof length"),
            role,
            instance,
            id,
            bytes,
            binding,
        )
        .map_err(crypto_error)?;
        let (clear, final_record) = reader
            .unseal(&proof.sealed[64..], IDENTITY_PROOF.len())
            .map_err(crypto_error)?;
        if !final_record || clear != IDENTITY_PROOF {
            return Err(authentication());
        }
        Ok(())
    }

    fn proof_key(&self, role: record::Artifact) -> ([u8; 16], &[u8; 32]) {
        if matches!(role, record::Artifact::Identity) {
            (self.owner_id, &self.owner_bytes)
        } else {
            (self.id, &self.bytes)
        }
    }

    pub(crate) fn seal_frame(&self, frame: Frame, cap: usize) -> Result<Frame> {
        journal::protect(frame, self.id, &self.bytes, cap).map_err(crypto_error)
    }

    pub(crate) fn open_frame(&self, frame: Frame, cap: usize) -> Result<Frame> {
        journal::recover(frame, self.id, &self.bytes, cap).map_err(crypto_error)
    }

    pub(crate) fn checkpoint_writer<W: Write>(
        &self,
        writer: W,
        instance: [u8; 16],
        cut: u64,
    ) -> Result<checkpoint::EncryptedOutput<W>> {
        checkpoint::EncryptedOutput::open(
            writer,
            record::Artifact::Checkpoint,
            instance,
            self.id,
            checkpoint::checkpoint_binding(cut),
            &self.bytes,
        )
        .map_err(file_error)
    }

    pub(crate) fn checkpoint_reader<R: Read>(
        &self,
        reader: R,
        instance: [u8; 16],
        cut: u64,
    ) -> Result<checkpoint::EncryptedInput<R>> {
        checkpoint::EncryptedInput::open(
            reader,
            record::Artifact::Checkpoint,
            instance,
            self.id,
            checkpoint::checkpoint_binding(cut),
            &self.bytes,
        )
        .map_err(file_error)
    }

    pub(crate) fn segment_writer<W: Write>(
        &self,
        writer: W,
        instance: [u8; 16],
        binding: [u8; 32],
    ) -> Result<checkpoint::EncryptedOutput<W>> {
        checkpoint::EncryptedOutput::open(
            writer,
            record::Artifact::Segment,
            instance,
            self.id,
            binding,
            &self.bytes,
        )
        .map_err(file_error)
    }

    pub(crate) fn segment_reader<R: Read>(
        &self,
        reader: R,
        instance: [u8; 16],
        binding: [u8; 32],
    ) -> Result<checkpoint::EncryptedInput<R>> {
        checkpoint::EncryptedInput::open(
            reader,
            record::Artifact::Segment,
            instance,
            self.id,
            binding,
            &self.bytes,
        )
        .map_err(file_error)
    }
}

fn generate_key_material() -> Result<([u8; 16], Zeroizing<[u8; 32]>)> {
    let mut id = [0; 16];
    let mut bytes = Zeroizing::new([0; 32]);
    getrandom::fill(&mut id)
        .and_then(|_| getrandom::fill(bytes.as_mut()))
        .map_err(|_| Error::new("RANDOM_SOURCE", "cannot generate encrypted workspace key"))?;
    Ok((id, bytes))
}

fn identity_binding(disk: bool) -> [u8; 32] {
    let mut binding = [0; 32];
    binding[0] = u8::from(disk);
    binding
}

impl fmt::Debug for WorkspaceKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("WorkspaceKey")
    }
}
