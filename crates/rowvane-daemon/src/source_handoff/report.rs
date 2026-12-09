use super::{
    Progress, ProgressState, Requirements, inspect, inspect_offsets, inventory_path,
    read_requirements, rolling, watermarks,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    rolling_clocks: Option<Vec<ReportedRollingClock>>,
}

#[derive(Serialize)]
struct ReportedOffset {
    #[serde(flatten)]
    progress: Progress,
    state: ProgressState,
    partition_ended: bool,
}

impl From<Progress> for ReportedOffset {
    fn from(progress: Progress) -> Self {
        Self {
            state: progress.state(),
            partition_ended: progress.partition_ended,
            progress,
        }
    }
}

#[derive(Serialize)]
pub(crate) struct BackupSourceProgress {
    requirements_version: String,
    status: &'static str,
    positions: Vec<ReportedOffset>,
    #[serde(skip_serializing_if = "Option::is_none")]
    watermarks: Option<Vec<ReportedWatermark>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rolling_clocks: Option<Vec<ReportedRollingClock>>,
}

pub(crate) fn check_backup_inventory(
    requirements: &Requirements,
    inventory: &SourceInventory,
) -> Result<BackupSourceProgress> {
    let positions: Vec<_> = inspect_offsets(requirements, inventory, None)?
        .into_iter()
        .map(ReportedOffset::from)
        .collect();
    let watermarks = requirements
        .watermarks
        .as_deref()
        .map(|desired| {
            watermarks::inspect(desired, inventory, None, None).map(|clocks| {
                clocks
                    .into_iter()
                    .map(ReportedWatermark::from)
                    .collect::<Vec<_>>()
            })
        })
        .transpose()?;
    let rolling_clocks = requirements
        .rolling_clocks
        .as_deref()
        .map(|desired| {
            rolling::inspect(desired, inventory, None, None).map(|clocks| {
                clocks
                    .into_iter()
                    .map(ReportedRollingClock::from)
                    .collect::<Vec<_>>()
            })
        })
        .transpose()?;
    let mut states = positions
        .iter()
        .map(|position| position.state)
        .chain(watermarks.iter().flatten().map(|clock| clock.state))
        .chain(rolling_clocks.iter().flatten().map(|clock| clock.state));
    let status = if states.clone().all(|state| state == ProgressState::Reached) {
        "ready"
    } else if states.any(|state| state == ProgressState::EndedBelowThreshold) {
        "blocked"
    } else {
        "waiting"
    };
    Ok(BackupSourceProgress {
        requirements_version: requirements.format_version.clone(),
        status,
        positions,
        watermarks,
        rolling_clocks,
    })
}

#[derive(Serialize)]
struct ReportedWatermark {
    #[serde(flatten)]
    progress: watermarks::Progress,
    state: ProgressState,
}

impl From<watermarks::Progress> for ReportedWatermark {
    fn from(progress: watermarks::Progress) -> Self {
        Self {
            state: progress.state(),
            progress,
        }
    }
}

#[derive(Serialize)]
struct ReportedRollingClock {
    #[serde(flatten)]
    progress: rolling::Progress,
    state: ProgressState,
}

impl From<rolling::Progress> for ReportedRollingClock {
    fn from(progress: rolling::Progress) -> Self {
        Self {
            state: progress.state(),
            progress,
        }
    }
}

pub(crate) async fn check(runtime_path: &Path, input: &Path) -> Result<SourceProgressReport> {
    let requirements = read_requirements(input)?;
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let inventory: SourceInventory = client
        .checked_get_large(inventory_path(
            requirements.includes_clocks(),
            requirements.includes_rolling_clocks(),
        ))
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
            .map(ReportedOffset::from)
            .collect(),
        watermarks: progress
            .watermarks
            .map(|items| items.into_iter().map(ReportedWatermark::from).collect()),
        rolling_clocks: progress
            .rolling_clocks
            .map(|items| items.into_iter().map(ReportedRollingClock::from).collect()),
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
