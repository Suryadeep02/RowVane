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
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MetadataRecord {
    Identity(IdentityMetadata),
    Manifest(ManifestMetadata),
    ManifestV2(CheckpointManifest),
    CheckpointZero(ZeroCheckpointMetadata),
    WalHeader(WalHeaderMetadata),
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
    pub fn kind(&self) -> MetadataKind {
        match self {
            Self::Identity(_) => MetadataKind::Identity,
            Self::Manifest(_) => MetadataKind::Manifest,
            Self::ManifestV2(_) => MetadataKind::Manifest,
            Self::CheckpointZero(_) => MetadataKind::CheckpointZero,
            Self::WalHeader(_) => MetadataKind::WalHeader,
        }
    }
    pub fn instance_id(&self) -> &Id {
        match self {
            Self::Identity(p) => &p.instance_id,
            Self::Manifest(p) => &p.instance_id,
            Self::ManifestV2(p) => &p.instance_id,
            Self::CheckpointZero(p) => &p.instance_id,
            Self::WalHeader(p) => &p.instance_id,
        }
    }
    pub(super) fn versions(&self) -> (u64, u64) {
        match self {
            Self::Identity(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::Manifest(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::ManifestV2(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::CheckpointZero(p) => (p.format_version.get(), p.semantic_version.get()),
            Self::WalHeader(p) => (p.format_version.get(), p.semantic_version.get()),
        }
    }
}
