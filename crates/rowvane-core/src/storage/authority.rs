use super::*;
use crate::{Error, Result};
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectoryAuthority {
    pub identity: MetadataRecord,
    pub manifest: MetadataRecord,
    pub wal_header: MetadataRecord,
}
impl DirectoryAuthority {
    pub fn previous(&self) -> Option<&GenerationReference> {
        match self.manifest.base_manifest() {
            MetadataRecord::ManifestV2(p) => p.previous.as_ref(),
            MetadataRecord::ManifestV3(p) => {
                p.previous.as_ref().map(|previous| &previous.generation)
            }
            _ => None,
        }
    }
    pub fn current(&self) -> GenerationReference {
        match self.manifest.base_manifest() {
            MetadataRecord::Manifest(p) => GenerationReference {
                checkpoint: p.checkpoint.clone(),
                wal: p.wal.clone(),
            },
            MetadataRecord::ManifestV2(p) => GenerationReference {
                checkpoint: p.checkpoint.clone(),
                wal: p.wal.clone(),
            },
            MetadataRecord::ManifestV3(p) => GenerationReference {
                checkpoint: p.checkpoint.clone(),
                wal: p.wal.clone(),
            },
            _ => unreachable!("validated manifest"),
        }
    }
    pub fn exhausted(&self) -> bool {
        match self.manifest.base_manifest() {
            MetadataRecord::ManifestV2(p) => p.exhausted,
            MetadataRecord::ManifestV3(p) => p.exhausted,
            _ => false,
        }
    }
    pub(super) fn sealed_previous(&self) -> Option<&SealedGenerationReference> {
        match self.manifest.base_manifest() {
            MetadataRecord::ManifestV3(p) => p.previous.as_ref(),
            _ => None,
        }
    }
    pub(super) fn validate(&self) -> Result<()> {
        for record in [&self.identity, &self.manifest, &self.wal_header] {
            super::metadata_validate::validate_record(record)?;
            if record.instance_id() != self.identity.instance_id() {
                return Err(corrupt());
            }
        }
        if !matches!(self.identity, MetadataRecord::Identity(_)) {
            return Err(corrupt());
        }
        let MetadataRecord::WalHeader(wal) = &self.wal_header else {
            return Err(corrupt());
        };
        let current = self.current();
        if wal.generation != current.wal.generation
            || wal.first_commit != current.wal.first_commit
            || hash(&encode_metadata(&self.wal_header)?) != current.wal.header_sha256
        {
            return Err(corrupt());
        }
        Ok(())
    }
}
pub(super) fn corrupt() -> Error {
    Error::new(
        "CORRUPT_METADATA",
        "authoritative metadata and referenced history do not agree",
    )
}
pub(super) fn hash(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}
