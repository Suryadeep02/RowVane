use super::{
    MAX_TRANSACTION_ROWS,
    progress::{ProgressFile, SavedProgress, SourcePosition},
    reconcile,
};
use crate::client_submit::{Client, open_private_directory, read_session};
use rowvane_core::{
    Result,
    durable::{DecimalU64, Id, SourceReceipt},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::Path;

#[derive(Deserialize)]
struct Workspace {
    api_major: u16,
    instance_id: Id,
    authority_epoch: Option<Id>,
    lifecycle: String,
    published_commit: DecimalU64,
    capabilities: Vec<String>,
}

#[derive(Deserialize)]
struct Remote {
    instance_id: Id,
    published_commit: DecimalU64,
    partition: u32,
    epoch: DecimalU64,
    high_water: DecimalU64,
    latest_request_sha256: Option<String>,
    latest_receipt: Option<SourceReceipt>,
    partition_ended: bool,
}

impl Remote {
    fn position(&self) -> SourcePosition<'_> {
        SourcePosition {
            epoch: self.epoch,
            high_water: self.high_water,
            latest_request_sha256: self.latest_request_sha256.as_deref(),
            latest_receipt: self.latest_receipt.as_ref(),
        }
    }
}

pub(crate) async fn run(path: &Path, source: &Id, partition: u32) -> Result<Value> {
    let runtime = open_private_directory(path)?;
    let file = ProgressFile::for_inspection(&runtime, source, partition)?;
    let saved = file.read_saved()?;
    let progress = match &saved {
        SavedProgress::File(progress) => progress,
        SavedProgress::Series(series) => &series.cursor,
    };
    let client = Client::new(read_session(&runtime)?)?;
    let workspace: Workspace = client.checked_get("/api/v1/status").await?;
    if workspace.api_major != 1
        || progress.binding.instance_id != workspace.instance_id
        || progress.binding.write_epoch != workspace.authority_epoch
    {
        return Err(reconcile());
    }
    let route = format!("/api/v1/sources/{}/partitions/{partition}", source.as_str());
    let remote = match client.checked_get::<Remote>(&route).await {
        Ok(remote)
            if remote.partition == partition
                && remote.instance_id == workspace.instance_id
                && remote.published_commit >= workspace.published_commit =>
        {
            Some(remote)
        }
        Ok(_) => return Err(reconcile()),
        Err(error) if error.code == "UNKNOWN_SOURCE" => None,
        Err(error) => return Err(error),
    };
    if matches!(&saved, SavedProgress::Series(series) if series.has_completed()) && remote.is_none()
    {
        return Err(reconcile());
    }
    progress.verify_position(remote.as_ref().map(Remote::position), DecimalU64::new(1))?;
    let outcome = match (&progress.pending, &remote) {
        (Some(pending), Some(remote)) if remote.high_water == pending.offset => {
            let receipt = remote.latest_receipt.as_ref().ok_or_else(reconcile)?;
            if receipt.offset != pending.offset
                || receipt.commit.get() == 0
                || receipt.commit > remote.published_commit
                || progress
                    .confirmed
                    .as_ref()
                    .is_some_and(|confirmed| receipt.commit <= confirmed.receipt.commit)
                || !(1..=MAX_TRANSACTION_ROWS).contains(&receipt.outcomes.len())
                || receipt.changed_key_count.get() > receipt.outcomes.len() as u64
            {
                return Err(reconcile());
            }
            "committed_pending"
        }
        (Some(_), Some(_)) => "pending",
        (None, Some(_)) => "synchronized",
        (None, None) => "not_registered",
        _ => return Err(reconcile()),
    };
    file.verify()?;
    let mut report = json!({
        "source_id":source,
        "partition":partition,
        "state":outcome,
        "lifecycle":workspace.lifecycle,
        "write_ready":workspace.lifecycle == "ready"
            && workspace.capabilities.iter().any(|capability| capability == "ordered_sources")
            && remote.as_ref().is_none_or(|source| !source.partition_ended),
        "partition_ended":remote.as_ref().is_some_and(|source| source.partition_ended),
        "published_commit":remote.as_ref().map_or(workspace.published_commit, |source| source.published_commit),
        "confirmed_offset":progress.high_water().to_string(),
        "source_offset":remote.as_ref().map(|source| source.high_water),
        "pending_offset":progress.pending.as_ref().map(|position| position.offset),
    });
    if let SavedProgress::Series(series) = saved {
        report["series"] = series.inspection()?;
    }
    Ok(report)
}
