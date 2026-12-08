use super::*;
use crate::{
    canonical,
    durable::{DecimalU64, Transition, decode_transition_limited},
    journal::{Frame, MAX_FRAME_BYTES},
};

const VERSION: &str = "11";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FileReference {
    relation: Id,
    schema_version: DecimalU64,
    key_column: Option<u16>,
    ordinal: u32,
    entries: DecimalU64,
    bytes: DecimalU64,
    sha256: [u8; 32],
}

impl FileReference {
    pub(super) fn new(reference: &SegmentReference) -> Self {
        Self {
            relation: reference.identity.relation.clone(),
            schema_version: DecimalU64::new(reference.identity.schema_version),
            key_column: reference.identity.key_column,
            ordinal: reference.identity.ordinal,
            entries: DecimalU64::new(reference.entries),
            bytes: DecimalU64::new(reference.bytes),
            sha256: reference.sha256,
        }
    }

    pub(super) fn at(self, instance: &Id, commit: u64) -> SegmentReference {
        SegmentReference {
            identity: SegmentIdentity {
                instance: instance.clone(),
                relation: self.relation,
                schema_version: self.schema_version.get(),
                key_column: self.key_column,
                commit,
                ordinal: self.ordinal,
            },
            entries: self.entries.get(),
            bytes: self.bytes.get(),
            sha256: self.sha256,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    kind: String,
    payload_version: String,
    semantic_version: String,
    operation: serde_json::Value,
    added: Vec<FileReference>,
    replaced: Vec<(DecimalU64, u32)>,
    root_sha256: String,
}

fn invalid() -> Error {
    Error::new(
        "INVALID_SEGMENT_ROOT",
        "journal record disagrees with its segment root",
    )
}

pub(in crate::storage) fn bind_commit(
    mut frame: Frame,
    root: &SegmentRoot,
    replaced: &[(u64, u32)],
    added: &[SegmentReference],
    payload_limit: usize,
    memory_limit: u64,
) -> Result<Frame> {
    if !root.matches_frame(frame.instance, frame.commit)
        || !root
            .references()
            .iter()
            .filter(|reference| reference.identity.commit == frame.commit)
            .eq(added)
    {
        return Err(invalid());
    }
    let workspace = memory_limit
        .checked_sub(frame.payload.capacity() as u64)
        .ok_or_else(memory_limit_error)?;
    canonical::metrics::input(&frame.payload, workspace)?;
    let text = std::str::from_utf8(&frame.payload).map_err(|_| invalid())?;
    let operation = canonical::parse_journal(text)?;
    let envelope = Envelope {
        kind: "segment_commit".into(),
        payload_version: VERSION.into(),
        semantic_version: VERSION.into(),
        operation,
        added: added.iter().map(FileReference::new).collect(),
        replaced: replaced
            .iter()
            .map(|(commit, ordinal)| (DecimalU64::new(*commit), *ordinal))
            .collect(),
        root_sha256: root.digest()?,
    };
    canonical::metrics::serialized(
        &envelope,
        payload_limit.min(MAX_FRAME_BYTES - 96),
        workspace,
    )?;
    frame.payload =
        canonical::encode_journal(&serde_json::to_value(envelope).map_err(|_| invalid())?)?;
    Ok(frame)
}

pub(in crate::storage) fn recover_commit(
    frame: &Frame,
    previous: &SegmentRoot,
    fs: &mut impl StorageFs,
    segment_limits: SegmentLimits,
    root_limits: RootLimits,
    memory_limit: u64,
) -> Result<(Transition, SegmentRoot)> {
    if !previous.matches_frame(frame.instance, frame.previous_commit) {
        return Err(invalid());
    }
    let workspace = memory_limit
        .checked_sub(frame.payload.capacity() as u64)
        .ok_or_else(memory_limit_error)?;
    let sizing = canonical::metrics::input(&frame.payload, workspace)?;
    let text = std::str::from_utf8(&frame.payload).map_err(|_| invalid())?;
    let envelope: Envelope =
        serde_json::from_value(canonical::parse_journal(text)?).map_err(|_| invalid())?;
    if envelope.kind != "segment_commit" {
        return Err(invalid());
    }
    if envelope.payload_version != VERSION || envelope.semantic_version != VERSION {
        return Err(Error::new(
            "UNSUPPORTED_PAYLOAD_VERSION",
            "unsupported segment journal record",
        ));
    }
    let workspace = workspace
        .checked_sub(sizing.working_bytes())
        .ok_or_else(memory_limit_error)?;
    let payload = canonical::encode_journal(&envelope.operation)?;
    let inner = Frame {
        instance: frame.instance,
        generation: frame.generation,
        commit: frame.commit,
        previous_commit: frame.previous_commit,
        kind: frame.kind,
        payload,
    };
    let nested_workspace = workspace
        .checked_sub(inner.payload.capacity() as u64)
        .ok_or_else(memory_limit_error)?;
    let operation = decode_transition_limited(&inner, nested_workspace)?;
    let replaced = envelope
        .replaced
        .iter()
        .map(|(commit, ordinal)| (commit.get(), *ordinal))
        .collect::<Vec<_>>();
    let added = envelope
        .added
        .into_iter()
        .map(|reference| reference.at(previous.instance(), frame.commit));
    let candidate = previous.advance(frame.commit, &replaced, added, root_limits)?;
    if candidate.digest()? != envelope.root_sha256 {
        return Err(invalid());
    }
    for reference in candidate
        .references()
        .iter()
        .filter(|reference| reference.identity.commit == frame.commit)
    {
        root::verify_reference(fs, reference, segment_limits)?;
    }
    Ok((operation, candidate))
}

fn memory_limit_error() -> Error {
    super::memory_limit()
}
