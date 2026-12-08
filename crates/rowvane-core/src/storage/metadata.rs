use crate::durable::{DecimalU64, Id};
use serde::{Deserialize, Serialize};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MetadataKind {
    Identity,
    Manifest,
    CheckpointZero,
    WalHeader,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdentityMetadata {
    pub format_version: DecimalU64,
    pub semantic_version: DecimalU64,
    pub instance_id: Id,
    pub family: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_proof: Option<crate::privacy::KeyProof>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ZeroCheckpointMetadata {
    pub format_version: DecimalU64,
    pub semantic_version: DecimalU64,
    pub instance_id: Id,
    pub commit: DecimalU64,
    pub catalog: Vec<()>,
    pub tables: Vec<()>,
    pub producers: Vec<()>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalHeaderMetadata {
    pub format_version: DecimalU64,
    pub semantic_version: DecimalU64,
    pub instance_id: Id,
    pub generation: DecimalU64,
    pub first_commit: DecimalU64,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointReference {
    pub file: String,
    pub commit: DecimalU64,
    pub sha256: String,
}
impl CheckpointReference {
    pub(super) fn storage_file(&self, generation: u64) -> crate::Result<super::StorageFile> {
        let cut = self.commit.get();
        let ordinary = super::StorageFile::Checkpoint(cut);
        let replacement = super::StorageFile::CheckpointGeneration { cut, generation };
        [ordinary, replacement]
            .into_iter()
            .find(|file| file.name() == self.file)
            .ok_or_else(super::authority::corrupt)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalReference {
    pub file: String,
    pub generation: DecimalU64,
    pub first_commit: DecimalU64,
    pub header_sha256: String,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestMetadata {
    pub format_version: DecimalU64,
    pub semantic_version: DecimalU64,
    pub instance_id: Id,
    pub checkpoint: CheckpointReference,
    pub wal: WalReference,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenerationReference {
    pub checkpoint: CheckpointReference,
    pub wal: WalReference,
}
fn required_previous<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<GenerationReference>, D::Error> {
    Option::deserialize(d)
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointManifest {
    pub format_version: DecimalU64,
    pub semantic_version: DecimalU64,
    pub instance_id: Id,
    pub checkpoint: CheckpointReference,
    pub wal: WalReference,
    #[serde(deserialize_with = "required_previous")]
    pub previous: Option<GenerationReference>,
    pub exhausted: bool,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalSeal {
    pub bytes: DecimalU64,
    pub end_commit: DecimalU64,
    pub sha256: String,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SealedGenerationReference {
    pub generation: GenerationReference,
    pub wal_seal: WalSeal,
}
fn required_sealed_previous<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<SealedGenerationReference>, D::Error> {
    Option::deserialize(d)
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SealedCheckpointManifest {
    pub format_version: DecimalU64,
    pub semantic_version: DecimalU64,
    pub instance_id: Id,
    pub checkpoint: CheckpointReference,
    pub wal: WalReference,
    #[serde(deserialize_with = "required_sealed_previous")]
    pub previous: Option<SealedGenerationReference>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retiring: Vec<SealedGenerationReference>,
    pub exhausted: bool,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreManifest {
    pub format_version: DecimalU64,
    pub semantic_version: DecimalU64,
    pub instance_id: Id,
    pub source_manifest: Box<MetadataRecord>,
    pub restore_marker_sha256: String,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconciledWriteAuthority {
    pub epoch: Id,
    pub restored_commit: DecimalU64,
    pub decision_sha256: String,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconciledManifest {
    pub format_version: DecimalU64,
    pub semantic_version: DecimalU64,
    pub instance_id: Id,
    pub source_manifest: Box<MetadataRecord>,
    pub restore_marker_sha256: String,
    pub authority: ReconciledWriteAuthority,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MetadataRecord {
    Identity(IdentityMetadata),
    Manifest(ManifestMetadata),
    ManifestV2(CheckpointManifest),
    ManifestV3(SealedCheckpointManifest),
    ManifestV4(RestoreManifest),
    ManifestV5(ReconciledManifest),
    ManifestV6(AuthenticatedManifest),
    CheckpointZero(ZeroCheckpointMetadata),
    WalHeader(WalHeaderMetadata),
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthenticatedManifest {
    pub format_version: DecimalU64,
    pub semantic_version: DecimalU64,
    pub instance_id: Id,
    pub contents: Box<MetadataRecord>,
    pub proof: crate::privacy::KeyProof,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InitialMetadata {
    pub identity: MetadataRecord,
    pub checkpoint: MetadataRecord,
    pub wal_header: MetadataRecord,
    pub manifest: MetadataRecord,
}
impl MetadataKind {
    pub(super) fn magic(self) -> &'static [u8; 8] {
        match self {
            Self::Identity => b"RVNIDENT",
            Self::Manifest => b"RVNMAN01",
            Self::CheckpointZero => b"RVNCKP01",
            Self::WalHeader => b"RVNWAL01",
        }
    }
}
impl MetadataRecord {
    pub(super) fn manifest_contents(&self) -> &Self {
        match self {
            Self::ManifestV6(record) => &record.contents,
            _ => self,
        }
    }

    pub(super) fn base_manifest(&self) -> &Self {
        match self.manifest_contents() {
            Self::ManifestV4(p) => &p.source_manifest,
            Self::ManifestV5(p) => &p.source_manifest,
            record => record,
        }
    }

    pub fn kind(&self) -> MetadataKind {
        match self {
            Self::Identity(_) => MetadataKind::Identity,
            Self::Manifest(_) => MetadataKind::Manifest,
            Self::ManifestV2(_) => MetadataKind::Manifest,
            Self::ManifestV3(_) => MetadataKind::Manifest,
            Self::ManifestV4(_) => MetadataKind::Manifest,
            Self::ManifestV5(_) => MetadataKind::Manifest,
            Self::ManifestV6(_) => MetadataKind::Manifest,
            Self::CheckpointZero(_) => MetadataKind::CheckpointZero,
            Self::WalHeader(_) => MetadataKind::WalHeader,
        }
    }
    pub fn instance_id(&self) -> &Id {
        match self {
            Self::Identity(p) => &p.instance_id,
            Self::Manifest(p) => &p.instance_id,
            Self::ManifestV2(p) => &p.instance_id,
            Self::ManifestV3(p) => &p.instance_id,
            Self::ManifestV4(p) => &p.instance_id,
            Self::ManifestV5(p) => &p.instance_id,
            Self::ManifestV6(p) => &p.instance_id,
            Self::CheckpointZero(p) => &p.instance_id,
            Self::WalHeader(p) => &p.instance_id,
        }
    }
    pub(super) fn versions(&self) -> (u64, u64) {
        match self {
            Self::Identity(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::Manifest(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::ManifestV2(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::ManifestV3(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::ManifestV4(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::ManifestV5(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::ManifestV6(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::CheckpointZero(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::WalHeader(p) => (p.format_version.get(), p.semantic_version.get()),
        }
    }
}
