use super::{
    Completion, incomplete,
    live::{self, ExportGuard, STREAM_TIME, Snapshot, Status, destination},
    spool::ReportDirectory,
};
use crate::{
    api::{ReadCut, decode},
    client_submit::{Client, input_bytes, open_private_directory, read_session, same_live_session},
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{ffi::OsStr, fs::File, io::Write, path::Path};

pub(crate) const REPORT_SNAPSHOTS_ROUTE: &str = "/api/v1/report-snapshots";
pub(crate) const REPORT_PAIR_CAPABILITY: &str = "report_pair_export";
pub(crate) const MAX_REPORT_PAIR_REQUEST_BYTES: usize = 4096;

mod offline;
pub(crate) use offline::{convert_report_pair, verify_report_pair};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReportView {
    pub(crate) view_id: Id,
    pub(crate) generation: DecimalU64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReportRequest {
    format_version: String,
    views: [ReportView; 2],
}

impl ReportRequest {
    fn read(path: &Path) -> Result<Self> {
        let bytes = input_bytes(path, MAX_REPORT_PAIR_REQUEST_BYTES).map_err(|_| invalid())?;
        let request: Self = decode(&bytes).map_err(|_| invalid())?;
        if request.format_version != "1" {
            return Err(invalid());
        }
        check_report_views(&request.views)?;
        Ok(request)
    }
}

#[derive(Deserialize)]
struct OpenedReports {
    #[serde(flatten)]
    cut: ReadCut,
    snapshots: [Snapshot; 2],
}

#[derive(Serialize)]
pub(crate) struct ReportCompletion {
    kind: &'static str,
    format_version: &'static str,
    #[serde(flatten)]
    cut: ReadCut,
    reports: [ReportMember; 2],
}

#[derive(Serialize)]
struct ReportMember {
    file: String,
    completion: Completion,
}

fn invalid() -> Error {
    Error::new(
        "REPORT_PAIR_INPUT",
        "provide exactly two distinct saved view IDs and positive generations",
    )
}

pub(crate) fn check_report_views(views: &[ReportView; 2]) -> Result<()> {
    if views[0].view_id == views[1].view_id || views.iter().any(|view| view.generation.get() == 0) {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) async fn export_report_pair(
    runtime_path: &Path,
    request_path: &Path,
    name: &OsStr,
    consent: bool,
    guard: Option<ExportGuard<'_>>,
    fence: &crate::live_workspace::StatusFence,
) -> Result<ReportCompletion> {
    if matches!(guard, Some(ExportGuard::Both(_, _))) {
        return Err(Error::new(
            "REPORT_PAIR_UNSUPPORTED",
            "combined source and write proofs require a single report export",
        ));
    }
    let request = ReportRequest::read(request_path)?;
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    fence.check(&status.instance_id, status.published_commit)?;
    live::check_export_status(&status, consent)?;
    if !status
        .capabilities
        .iter()
        .any(|name| name == REPORT_PAIR_CAPABILITY)
    {
        return Err(Error::new(
            "REPORT_PAIR_UNSUPPORTED",
            "the daemon cannot open two reports at one cut",
        ));
    }
    let minimum = live::checked_minimum(&client, &status, guard).await?;
    let files = request
        .views
        .each_ref()
        .map(|view| format!("{}.ndjson", view.view_id.as_str()));
    let mut publication = ReportDirectory::in_runtime(&runtime, name).map_err(destination)?;
    let mut input = json!({"minimum":ReadCut {
        instance_id: status.instance_id.clone(), run_id: client.run_id.clone(), published_commit: minimum,
    },"views":request.views});
    if let Some(ExportGuard::Write(proof)) = guard {
        input["after_write"] = json!(proof);
    }
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed before opening the reports",
        ));
    }
    let wire = client.open_report_snapshots(&input).await?;
    let path = |index: usize| {
        let id = Id::new(wire["snapshots"][index]["handle"].as_str()?).ok()?;
        Some(format!("/api/v1/snapshot-handles/{}", id.as_str()))
    };
    let first_path = path(0);
    let second_path = path(1).filter(|second| Some(second) != first_path.as_ref());
    let receive = async {
        let opened: OpenedReports = serde_json::from_value(wire).map_err(|_| incomplete())?;
        let [first, second] = opened.snapshots;
        let first_path = first_path.as_deref().ok_or_else(incomplete)?;
        let second_path = second_path.as_deref().ok_or_else(incomplete)?;
        if opened.cut.instance_id != status.instance_id
            || opened.cut.run_id != client.run_id
            || opened.cut.published_commit < minimum
        {
            return Err(incomplete());
        }
        for (view, found) in request.views.iter().zip([&first, &second]) {
            if found.cut.instance_id != opened.cut.instance_id
                || found.cut.run_id.as_deref() != Some(opened.cut.run_id.as_str())
                || found.cut.published_commit != opened.cut.published_commit
                || found.cut.view_id != view.view_id
                || found.cut.generation != view.generation
                || found.cut.write_lineage.is_some()
            {
                return Err(incomplete());
            }
        }
        let mut first_rows = publication.file(&files[0]).map_err(destination)?;
        let mut second_rows = publication.file(&files[1]).map_err(destination)?;
        let (first, second) = tokio::try_join!(
            download(
                &client,
                first_path,
                first,
                &mut first_rows,
                status.max_bytes(),
                consent
            ),
            download(
                &client,
                second_path,
                second,
                &mut second_rows,
                status.max_bytes(),
                consent
            ),
        )?;
        Ok((opened.cut, [first, second]))
    };
    let downloaded = tokio::time::timeout(STREAM_TIME, receive)
        .await
        .map_err(|_| incomplete());
    tokio::join!(
        release(&client, first_path.as_deref()),
        release(&client, second_path.as_deref())
    );
    let (cut, [first, second]) = downloaded??;
    let [first_name, second_name] = files;
    let report = ReportCompletion {
        kind: "complete",
        format_version: "1",
        cut,
        reports: [
            ReportMember {
                file: first_name,
                completion: first,
            },
            ReportMember {
                file: second_name,
                completion: second,
            },
        ],
    };
    for member in &report.reports {
        write_json(
            publication.file(&format!("{}.manifest.json", member.file)),
            &member.completion,
        )?;
    }
    write_json(publication.file("complete.json"), &report)?;
    publication.sync_members().map_err(destination)?;
    runtime.verify().map_err(destination)?;
    live::check_publication_session(runtime_path, &runtime, &client, fence)?;
    publication.publish_synced().map_err(destination)?;
    Ok(report)
}

async fn release(client: &Client, path: Option<&str>) {
    if let Some(path) = path {
        let _ = client.delete(path).await;
    }
}

async fn download(
    client: &Client,
    route: &str,
    snapshot: Snapshot,
    output: &mut File,
    max_bytes: usize,
    consent: bool,
) -> Result<Completion> {
    let (body, _connection) = client
        .get_ndjson(&format!("{route}/export"), consent)
        .await?;
    live::verify(body, output, snapshot, max_bytes).await
}

fn write_json(file: std::io::Result<File>, document: &impl Serialize) -> Result<()> {
    let mut file = file.map_err(destination)?;
    serde_json::to_writer(&mut file, document)
        .map_err(|error| destination(std::io::Error::other(error)))?;
    file.write_all(b"\n").map_err(destination)
}
