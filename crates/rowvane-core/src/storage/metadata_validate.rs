use super::{metadata::*, metadata_codec::encode_metadata};
use crate::{
    Error, Result,
    durable::{DecimalU64, Id},
};
use sha2::{Digest, Sha256};
pub(super) fn checkpoint_file(commit: u64) -> String {
    format!("checkpoint-{commit:020}.bin")
}
pub(super) fn wal_file(generation: u64) -> String {
    format!("wal-{generation:020}.log")
}
fn invalid() -> Error {
    Error::new(
        "CORRUPT_METADATA",
        "metadata definitions or referenced history do not agree",
    )
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn valid_digest(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub(super) fn validate_record(record: &MetadataRecord) -> Result<()> {
    let (format, semantic) = record.versions();
    if (matches!(record, MetadataRecord::ManifestV2(_)) && format == 2)
        || (matches!(record, MetadataRecord::ManifestV3(_)) && format == 3)
        || (matches!(record, MetadataRecord::ManifestV4(_)) && format == 4)
        || (matches!(record, MetadataRecord::ManifestV5(_)) && format == 5)
        || (matches!(record, MetadataRecord::ManifestV6(_)) && format == 6)
        || (matches!(record, MetadataRecord::Identity(_)) && matches!(format, 2..=4))
    {
        validate_versions(1, semantic)?;
    } else {
        validate_versions(format, semantic)?;
        if matches!(
            record,
            MetadataRecord::ManifestV2(_)
                | MetadataRecord::ManifestV3(_)
                | MetadataRecord::ManifestV4(_)
                | MetadataRecord::ManifestV5(_)
                | MetadataRecord::ManifestV6(_)
        ) {
            return Err(invalid());
        }
    }
    validate_body(record)
}
pub(super) fn validate_versions(format: u64, semantic: u64) -> Result<()> {
    if format != 1 {
        return Err(Error::new(
            "UNSUPPORTED_STORAGE_FORMAT",
            "unsupported metadata payload format",
        ));
    }
    if semantic != 1 {
        return Err(Error::new(
            "UNSUPPORTED_SEMANTICS",
            "unsupported stored semantics",
        ));
    }
    Ok(())
}
fn validate_body(record: &MetadataRecord) -> Result<()> {
    match record {
        MetadataRecord::ManifestV4(p) => {
            if !matches!(
                p.source_manifest.as_ref(),
                MetadataRecord::Manifest(_)
                    | MetadataRecord::ManifestV2(_)
                    | MetadataRecord::ManifestV3(_)
            ) || p.source_manifest.instance_id() != &p.instance_id
                || !valid_digest(&p.restore_marker_sha256)
            {
                return Err(invalid());
            }
            validate_record(&p.source_manifest)?;
        }
        MetadataRecord::ManifestV5(p) => {
            if !matches!(
                p.source_manifest.as_ref(),
                MetadataRecord::Manifest(_)
                    | MetadataRecord::ManifestV2(_)
                    | MetadataRecord::ManifestV3(_)
            ) || p.source_manifest.instance_id() != &p.instance_id
                || !valid_digest(&p.restore_marker_sha256)
                || !valid_digest(&p.authority.decision_sha256)
            {
                return Err(invalid());
            }
            validate_record(&p.source_manifest)?;
        }
        MetadataRecord::ManifestV6(p) => {
            if !matches!(
                p.contents.as_ref(),
                MetadataRecord::Manifest(_)
                    | MetadataRecord::ManifestV2(_)
                    | MetadataRecord::ManifestV3(_)
                    | MetadataRecord::ManifestV4(_)
                    | MetadataRecord::ManifestV5(_)
            ) || p.contents.instance_id() != &p.instance_id
            {
                return Err(invalid());
            }
            validate_record(&p.contents)?;
        }
        MetadataRecord::Identity(p) => {
            if !matches!(
                (
                    p.format_version.get(),
                    p.family.as_str(),
                    p.key_proof.is_some()
                ),
                (1, "rowvane", false)
                    | (2, "rowvane-segmented", false)
                    | (3, "rowvane-encrypted", true)
                    | (4, "rowvane-encrypted-segmented", true)
            ) {
                return Err(invalid());
            }
        }
        MetadataRecord::CheckpointZero(p) => {
            if p.commit.get() != 0
                || !p.catalog.is_empty()
                || !p.tables.is_empty()
                || !p.producers.is_empty()
            {
                return Err(Error::new(
                    "UNSUPPORTED_CHECKPOINT",
                    "checkpoint-zero format cannot contain nonzero state",
                ));
            }
        }
        MetadataRecord::WalHeader(p) => {
            if p.generation.get() == 0 || p.first_commit.get() == 0 {
                return Err(invalid());
            }
        }
        MetadataRecord::Manifest(p) => {
            if p.checkpoint.file != checkpoint_file(p.checkpoint.commit.get())
                || p.wal.file != wal_file(p.wal.generation.get())
                || p.wal.generation.get() == 0
                || p.checkpoint.commit.get().checked_add(1) != Some(p.wal.first_commit.get())
                || !valid_digest(&p.checkpoint.sha256)
                || !valid_digest(&p.wal.header_sha256)
            {
                return Err(invalid());
            }
        }
        MetadataRecord::ManifestV2(p) => {
            validate_generation(&p.checkpoint, &p.wal, p.exhausted)?;
            if let Some(previous) = &p.previous {
                validate_generation(&previous.checkpoint, &previous.wal, false)?;
                if previous.checkpoint.commit >= p.checkpoint.commit
                    || previous.wal.generation >= p.wal.generation
                {
                    return Err(invalid());
                }
            }
        }
        MetadataRecord::ManifestV3(p) => {
            validate_generation(&p.checkpoint, &p.wal, p.exhausted)?;
            if p.retiring.len() > 2 || (!p.retiring.is_empty() && p.previous.is_some()) {
                return Err(invalid());
            }
            let mut last_wal = 0;
            for retiring in &p.retiring {
                let old = &retiring.generation;
                validate_generation(
                    &old.checkpoint,
                    &old.wal,
                    old.checkpoint.commit.get() == u64::MAX,
                )?;
                if old.checkpoint.file == p.checkpoint.file
                    || old.wal.generation.get() <= last_wal
                    || old.wal.generation >= p.wal.generation
                    || retiring.wal_seal.end_commit < old.checkpoint.commit
                    || retiring.wal_seal.end_commit > p.checkpoint.commit
                    || retiring.wal_seal.bytes.get() == 0
                    || !valid_digest(&retiring.wal_seal.sha256)
                {
                    return Err(invalid());
                }
                last_wal = old.wal.generation.get();
            }
            if let Some(previous) = &p.previous {
                let old = &previous.generation;
                validate_generation(&old.checkpoint, &old.wal, false)?;
                let old_header = MetadataRecord::WalHeader(WalHeaderMetadata {
                    format_version: DecimalU64::new(1),
                    semantic_version: DecimalU64::new(1),
                    instance_id: p.instance_id.clone(),
                    generation: old.wal.generation,
                    first_commit: old.wal.first_commit,
                });
                if old.checkpoint.commit >= p.checkpoint.commit
                    || old.wal.generation >= p.wal.generation
                    || previous.wal_seal.end_commit != p.checkpoint.commit
                    || previous.wal_seal.bytes.get()
                        < encode_metadata(&old_header)?.len() as u64 + 96
                    || !valid_digest(&previous.wal_seal.sha256)
                {
                    return Err(invalid());
                }
            }
        }
    }
    Ok(())
}
fn validate_generation(
    checkpoint: &CheckpointReference,
    wal: &WalReference,
    exhausted: bool,
) -> Result<()> {
    let next = checkpoint.commit.get().checked_add(1);
    if checkpoint.storage_file(wal.generation.get()).is_err()
        || wal.file != wal_file(wal.generation.get())
        || wal.generation.get() == 0
        || exhausted != next.is_none()
        || wal.first_commit.get() != next.unwrap_or(u64::MAX)
        || !valid_digest(&checkpoint.sha256)
        || !valid_digest(&wal.header_sha256)
    {
        return Err(invalid());
    }
    Ok(())
}
impl InitialMetadata {
    pub fn new(id: Id) -> Result<Self> {
        let one = DecimalU64::new(1);
        let zero = DecimalU64::new(0);
        let identity = MetadataRecord::Identity(IdentityMetadata {
            format_version: one,
            semantic_version: one,
            instance_id: id.clone(),
            family: "rowvane".into(),
            key_proof: None,
        });
        let checkpoint = MetadataRecord::CheckpointZero(ZeroCheckpointMetadata {
            format_version: one,
            semantic_version: one,
            instance_id: id.clone(),
            commit: zero,
            catalog: vec![],
            tables: vec![],
            producers: vec![],
        });
        let wal_header = MetadataRecord::WalHeader(WalHeaderMetadata {
            format_version: one,
            semantic_version: one,
            instance_id: id.clone(),
            generation: one,
            first_commit: one,
        });
        let manifest = MetadataRecord::Manifest(ManifestMetadata {
            format_version: one,
            semantic_version: one,
            instance_id: id,
            checkpoint: CheckpointReference {
                file: checkpoint_file(0),
                commit: zero,
                sha256: digest(&encode_metadata(&checkpoint)?),
            },
            wal: WalReference {
                file: wal_file(1),
                generation: one,
                first_commit: one,
                header_sha256: digest(&encode_metadata(&wal_header)?),
            },
        });
        Ok(Self {
            identity,
            checkpoint,
            wal_header,
            manifest,
        })
    }
}
pub fn validate_metadata_set(set: &InitialMetadata) -> Result<()> {
    for record in [
        &set.identity,
        &set.checkpoint,
        &set.wal_header,
        &set.manifest,
    ] {
        validate_record(record)?;
        if record.instance_id() != set.identity.instance_id() {
            return Err(invalid());
        }
    }
    let (
        MetadataRecord::Identity(_),
        MetadataRecord::CheckpointZero(checkpoint),
        MetadataRecord::WalHeader(wal),
        MetadataRecord::Manifest(manifest),
    ) = (
        &set.identity,
        &set.checkpoint,
        &set.wal_header,
        &set.manifest,
    )
    else {
        return Err(invalid());
    };
    if checkpoint.commit != manifest.checkpoint.commit
        || wal.generation != manifest.wal.generation
        || wal.first_commit != manifest.wal.first_commit
        || digest(&encode_metadata(&set.checkpoint)?) != manifest.checkpoint.sha256
        || digest(&encode_metadata(&set.wal_header)?) != manifest.wal.header_sha256
    {
        return Err(invalid());
    }
    Ok(())
}
