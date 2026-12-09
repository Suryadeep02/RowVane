use super::{
    Progress, ProgressState, Requirements, inspect, inventory_path, read_requirements, watermarks,
};
use crate::{
    catalog_apply::{SourceInventory, SourceLineage},
    client_submit::{Client, open_private_directory, read_session, same_live_session},
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
};
use serde::Serialize;
use std::path::Path;

pub(crate) const MAX_REPORT_BYTES: usize = 512 * 1024;

#[derive(Serialize)]
pub(crate) struct SourceProgressReport {
    kind: &'static str,
    requirements_version: String,
    status: &'static str,
    instance_id: Id,
    lineage: SourceLineage,
    run_id: Id,
    published_commit: DecimalU64,
    positions: Vec<ReportedOffset>,
    #[serde(skip_serializing_if = "Option::is_none")]
    watermarks: Option<Vec<ReportedWatermark>>,
}

#[derive(Serialize)]
struct ReportedOffset {
    #[serde(flatten)]
    progress: Progress,
    state: ProgressState,
    partition_ended: bool,
}

#[derive(Serialize)]
struct ReportedWatermark {
    #[serde(flatten)]
    progress: watermarks::Progress,
    state: ProgressState,
}

pub(crate) async fn check(runtime_path: &Path, input: &Path) -> Result<SourceProgressReport> {
    let requirements = read_requirements(input)?;
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let inventory: SourceInventory = client
        .checked_get_large(inventory_path(requirements.watermarks.is_some()))
        .await?;
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the workspace session changed while checking source progress",
        ));
    }
    check_inventory(&requirements, inventory, &client.run_id)
}

pub(crate) fn check_inventory(
    requirements: &Requirements,
    inventory: SourceInventory,
    run: &Id,
) -> Result<SourceProgressReport> {
    let progress = inspect(requirements, inventory, run, None)?;
    let status = if progress.reached() {
        "ready"
    } else if progress.ended_below_threshold().is_some() {
        "blocked"
    } else {
        "waiting"
    };
    let report = SourceProgressReport {
        kind: "rowvane-source-progress-v1",
        requirements_version: progress.format_version,
        status,
        instance_id: progress.instance_id,
        lineage: progress.lineage,
        run_id: progress.run_id,
        published_commit: progress.published_commit,
        positions: progress
            .positions
            .into_iter()
            .map(|item| ReportedOffset {
                state: item.state(),
                partition_ended: item.partition_ended,
                progress: item,
            })
            .collect(),
        watermarks: progress.watermarks.map(|items| {
            items
                .into_iter()
                .map(|item| ReportedWatermark {
                    state: item.state(),
                    progress: item,
                })
                .collect()
        }),
    };
    let limit = || {
        Error::new(
            "SOURCE_PROGRESS_LIMIT",
            "the checked report exceeds the report file limit",
        )
    };
    if serde_json::to_vec(&report).map_err(|_| limit())?.len() >= MAX_REPORT_BYTES {
        return Err(limit());
    }
    Ok(report)
}
