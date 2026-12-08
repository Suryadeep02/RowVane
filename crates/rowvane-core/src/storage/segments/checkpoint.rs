use super::*;
use crate::{canonical, durable::DecimalU64};

const MAX_ROOT_PAYLOAD: usize = 1_048_576;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointFile {
    commit: DecimalU64,
    reference: commit::FileReference,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointRoot {
    version: u8,
    instance: Id,
    cut: DecimalU64,
    segments: Vec<CheckpointFile>,
    root_sha256: String,
}

impl SegmentRoot {
    #[cfg(test)]
    pub(super) fn encode_checkpoint(&self, memory: u64) -> Result<Vec<u8>> {
        canonical::encode(&self.checkpoint_value(memory)?)
    }

    pub(crate) fn checkpoint_value(&self, memory: u64) -> Result<serde_json::Value> {
        let retained =
            ((std::mem::size_of::<CheckpointFile>() + 36) * self.references().len()) as u64 + 512;
        let workspace = memory.checked_sub(retained).ok_or_else(memory_limit)?;
        let root = CheckpointRoot {
            version: 1,
            instance: self.instance().clone(),
            cut: DecimalU64::new(self.cut),
            segments: self
                .references()
                .iter()
                .map(|reference| CheckpointFile {
                    commit: DecimalU64::new(reference.identity.commit),
                    reference: commit::FileReference::new(reference),
                })
                .collect(),
            root_sha256: self.digest()?,
        };
        canonical::metrics::serialized(&root, MAX_ROOT_PAYLOAD, workspace)?;
        serde_json::to_value(root).map_err(|_| corrupt())
    }

    #[cfg(test)]
    pub(super) fn decode_checkpoint(
        payload: &[u8],
        instance: &Id,
        cut: u64,
        root_limits: RootLimits,
        memory: u64,
    ) -> Result<Self> {
        if payload.len() > MAX_ROOT_PAYLOAD {
            return Err(size_limit());
        }
        let workspace = memory
            .checked_sub(payload.len() as u64)
            .ok_or_else(memory_limit)?;
        canonical::metrics::input(payload, workspace)?;
        let text = std::str::from_utf8(payload).map_err(|_| corrupt())?;
        Self::from_checkpoint_value(canonical::parse_json(text)?, instance, cut, root_limits)
    }

    pub(crate) fn from_checkpoint_value(
        value: serde_json::Value,
        instance: &Id,
        cut: u64,
        root_limits: RootLimits,
    ) -> Result<Self> {
        let root: CheckpointRoot = serde_json::from_value(value).map_err(|_| corrupt())?;
        if root.version != 1 {
            return Err(Error::new(
                "UNSUPPORTED_STORAGE_FORMAT",
                "unsupported segment root checkpoint",
            ));
        }
        if root.instance != *instance || root.cut.get() != cut {
            return Err(corrupt());
        }
        let references = root
            .segments
            .into_iter()
            .map(|file| file.reference.at(instance, file.commit.get()))
            .collect();
        let candidate = Self::from_checkpoint(instance.clone(), cut, references, root_limits)?;
        if candidate.digest()? != root.root_sha256 {
            return Err(corrupt());
        }
        Ok(candidate)
    }
}
