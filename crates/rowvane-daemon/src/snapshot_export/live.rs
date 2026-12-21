use super::{
    Completion, DUAL_PROOF_CAPABILITY, ExportCut, LINEAGE_CAPABILITY, MAX_EXPORT_BYTES, incomplete,
    spool::Publication,
    verification::{FOOTER_LIMIT, Verification, parse},
};
use crate::api::ReadCut;
use crate::catalog_apply::SourceLineage;
use crate::client_submit::{
    Client, check_runtime_path, open_private_directory, read_session, same_live_session,
};
use crate::gateway::GatewayDirectory;
use crate::live_workspace::StatusFence;
use crate::source_handoff::{self, SourceProof};
use crate::view_cli::{Selector, check_expected_generation};
use crate::watch_view::valid_lineage;
use crate::write_proof::{self, WriteProof};
use http_body_util::BodyExt;
use hyper::body::{Body, Bytes};
use rowvane_core::{
    Column, Error, Result, Value,
    durable::{DecimalU64, Id},
};
use serde::Deserialize;
use std::{
    ffi::OsStr,
    io::{self, Write},
    path::Path,
    time::Duration,
};

pub(super) const STREAM_TIME: Duration = Duration::from_secs(45);

#[derive(Clone, Copy)]
pub(crate) enum ExportGuard<'a> {
    Source(&'a SourceProof),
    Write(&'a WriteProof),
    Both(&'a SourceProof, &'a WriteProof),
}

#[derive(Clone, Copy)]
pub(crate) struct ExportOptions {
    pub(crate) consent: bool,
    pub(crate) include_lineage: bool,
}

impl ExportOptions {
    fn check(&self, status: &Status) -> Result<bool> {
        let encrypted = check_export_status(status, self.consent)?;
        if self.include_lineage
            && !status
                .capabilities
                .iter()
                .any(|name| name == LINEAGE_CAPABILITY)
        {
            return Err(Error::new(
                "EXPORT_UNSUPPORTED",
                "the daemon does not support lineage-aware result export",
            ));
        }
        Ok(encrypted)
    }

    fn expected_lineage(
        &self,
        status: &Status,
        guard: Option<ExportGuard<'_>>,
    ) -> Result<Option<SourceLineage>> {
        if !self.include_lineage {
            return Ok(None);
        }
        let lineage = status.checked_lineage()?;
        if guard.is_some_and(|guard| {
            let expected = match guard {
                ExportGuard::Source(proof) | ExportGuard::Both(proof, _) => proof.lineage(),
                ExportGuard::Write(proof) => &proof.lineage,
            };
            expected != &lineage
        }) {
            return Err(lineage_mismatch());
        }
        Ok(Some(lineage))
    }
}

fn lineage_mismatch() -> Error {
    Error::new(
        "EXPORT_LINEAGE_MISMATCH",
        "the live result requires a valid write lineage matching the status and any supplied proof",
    )
}

#[derive(Deserialize)]
pub(super) struct Status {
    api_major: u16,
    pub(super) instance_id: Id,
    pub(super) published_commit: DecimalU64,
    pub(super) capabilities: Vec<String>,
    limits: Limits,
    #[serde(default, deserialize_with = "crate::live_workspace::present_lineage")]
    write_lineage: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "crate::live_workspace::present_lineage")]
    authority_epoch: Option<serde_json::Value>,
}

impl Status {
    fn checked_lineage(&self) -> Result<SourceLineage> {
        let claimed = self.write_lineage.as_ref().ok_or_else(lineage_mismatch)?;
        let lineage = SourceLineage::deserialize(claimed)
            .ok()
            .filter(|lineage| valid_lineage(claimed, lineage))
            .ok_or_else(lineage_mismatch)?;
        let authority_matches = match &lineage {
            SourceLineage::Original | SourceLineage::Guarded { .. } => {
                self.authority_epoch.is_none()
            }
            SourceLineage::Released { authority_epoch } => {
                self.authority_epoch.as_ref().is_some_and(|raw| {
                    serde_json::to_value(authority_epoch).is_ok_and(|expected| expected == *raw)
                })
            }
        };
        if !authority_matches {
            return Err(lineage_mismatch());
        }
        Ok(lineage)
    }

    pub(super) fn max_bytes(&self) -> usize {
        self.limits
            .snapshot_export_bytes
            .get()
            .min(MAX_EXPORT_BYTES as u64) as usize
    }
}

#[derive(Deserialize)]
struct Limits {
    snapshot_export_bytes: DecimalU64,
}

#[derive(Deserialize)]
pub(super) struct Snapshot {
    #[serde(flatten)]
    pub(super) cut: ExportCut,
    columns: Vec<Column>,
    total_rows: DecimalU64,
    total_multiplicity: String,
    offset: DecimalU64,
    rows: Vec<FirstRow>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FirstRow {
    values: Vec<Value>,
    multiplicity: String,
}

pub(crate) async fn wait_for_export(
    runtime_path: &Path,
    requirements: &Path,
    duration: Duration,
    name: &OsStr,
    options: ExportOptions,
    selector: &mut Selector,
    expected_generation: Option<DecimalU64>,
) -> Result<SourceProof> {
    {
        let runtime = open_private_directory(runtime_path)?;
        Publication::check_runtime_destination(&runtime.folder, name).map_err(destination)?;
    }
    source_handoff::wait_with_check(
        runtime_path,
        requirements,
        duration,
        async |client, proof| {
            let (verified_instance, source_commit) = proof.observed_cut();
            let status: Status = client.checked_get("/api/v1/status").await?;
            options.check(&status)?;
            options.expected_lineage(&status, Some(ExportGuard::Source(proof)))?;
            if &status.instance_id != verified_instance || status.published_commit < source_commit {
                return Err(Error::new(
                    "WORKSPACE_CHANGED",
                    "the view status does not match the observed source workspace and cut",
                ));
            }
            if expected_generation.is_some() {
                let selected = selector
                    .resolve(
                        client,
                        &status.instance_id,
                        status.published_commit,
                        expected_generation,
                    )
                    .await?;
                let minimum = selected
                    .discovered_commit()
                    .unwrap_or(status.published_commit);
                *selector = Selector::Id(selected.id);
                return Ok(minimum);
            }
            Ok(status.published_commit)
        },
    )
    .await
}

pub(super) fn check_export_status(status: &Status, consent: bool) -> Result<bool> {
    let supports = |name| {
        status
            .capabilities
            .iter()
            .any(|capability| capability == name)
    };
    if status.api_major != 1 || !supports("snapshot_export") || !supports("snapshot_paging") {
        return Err(Error::new(
            "EXPORT_UNSUPPORTED",
            "the daemon does not support pinned result export",
        ));
    }
    let encrypted = supports("encrypted_storage");
    if encrypted && !consent {
        return Err(Error::new(
            "PLAINTEXT_EXPORT_CONFIRMATION",
            "this writes unencrypted rows to the selected file; use --confirm-plaintext yes to proceed",
        ));
    }
    Ok(encrypted)
}

pub(super) async fn checked_minimum(
    client: &Client,
    status: &Status,
    guard: Option<ExportGuard<'_>>,
) -> Result<DecimalU64> {
    match guard {
        Some(ExportGuard::Source(proof)) => {
            if status.write_lineage.is_some() && &status.checked_lineage()? != proof.lineage() {
                return Err(source_handoff::proof_mismatch());
            }
            proof
                .verify(client, &status.instance_id, status.published_commit)
                .await
        }
        Some(ExportGuard::Write(proof)) => {
            write_proof::require_support(&status.capabilities)?;
            if proof.instance_id != status.instance_id
                || proof.published_commit > status.published_commit
            {
                return Err(write_proof::mismatch());
            }
            if status.write_lineage.is_some() && status.checked_lineage()? != proof.lineage {
                return Err(write_proof::mismatch());
            }
            Ok(status.published_commit)
        }
        Some(ExportGuard::Both(source, write)) => {
            write_proof::require_support(&status.capabilities)?;
            if !status
                .capabilities
                .iter()
                .any(|name| name == DUAL_PROOF_CAPABILITY)
            {
                return Err(Error::new(
                    "EXPORT_UNSUPPORTED",
                    "the daemon does not support combined source and write proof export",
                ));
            }
            let (instance, _) = source.observed_cut();
            if instance != &write.instance_id
                || write.instance_id != status.instance_id
                || write.published_commit > status.published_commit
                || source.lineage() != &write.lineage
            {
                return Err(write_proof::mismatch());
            }
            if &status.checked_lineage()? != source.lineage() {
                return Err(lineage_mismatch());
            }
            source
                .verify(client, &status.instance_id, status.published_commit)
                .await
        }
        None => Ok(status.published_commit),
    }
}

pub(crate) async fn export_live(
    runtime_path: &Path,
    selector: &Selector,
    name: &OsStr,
    options: ExportOptions,
    guard: Option<ExportGuard<'_>>,
    expected_generation: Option<DecimalU64>,
    fence: &StatusFence,
) -> Result<Completion> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    fence.check(&status.instance_id, status.published_commit)?;
    let encrypted = options.check(&status)?;
    let expected_lineage = options.expected_lineage(&status, guard)?;
    let max_bytes = status.max_bytes();
    let minimum = checked_minimum(&client, &status, guard).await?;
    let both = matches!(guard, Some(ExportGuard::Both(_, _)));
    let view = if both {
        selector
            .resolve_exact(&client, &status.instance_id, minimum, expected_generation)
            .await?
    } else {
        selector
            .resolve(&client, &status.instance_id, minimum, expected_generation)
            .await?
    };
    Publication::check_runtime_destination(&runtime.folder, name).map_err(destination)?;
    let after_write = match guard {
        Some(ExportGuard::Write(proof) | ExportGuard::Both(_, proof)) => Some(proof),
        _ => None,
    };
    let (after_source, expected_generation) = match guard {
        Some(ExportGuard::Both(source, _)) => {
            let generation = view.discovered_generation().ok_or_else(incomplete)?;
            let commit = view.discovered_commit().ok_or_else(incomplete)?;
            let source = serde_json::json!({"proof":source,"generation":generation,"minimum":ReadCut {
                instance_id:status.instance_id.clone(),
                run_id:client.run_id.clone(),
                published_commit:commit,
            }});
            (Some(source), Some(generation))
        }
        _ => (None, expected_generation),
    };
    let bound = guard.is_some() || fence.is_fenced();
    if bound && !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed before opening the export",
        ));
    }
    let snapshot = client
        .open_snapshot(
            &format!("/api/v1/views/{}/snapshot-handles", view.id.as_str()),
            after_write,
            after_source,
            options.include_lineage,
        )
        .await?;
    let handle: Id =
        serde_json::from_value(snapshot["handle"].clone()).map_err(|_| incomplete())?;
    let route = format!("/api/v1/snapshot-handles/{}", handle.as_str());
    let receive = async {
        let claimed_lineage = snapshot.get("write_lineage").cloned();
        let snapshot: Snapshot = serde_json::from_value(snapshot).map_err(|_| incomplete())?;
        let lineage_matches = if let Some(expected) = expected_lineage.as_ref() {
            snapshot.cut.write_lineage.as_ref() == Some(expected)
                && claimed_lineage
                    .as_ref()
                    .is_some_and(|value| valid_lineage(value, expected))
        } else {
            claimed_lineage.is_none()
        };
        if !lineage_matches {
            return Err(if options.include_lineage {
                lineage_mismatch()
            } else {
                incomplete()
            });
        }
        if snapshot.cut.run_id.as_deref() != Some(client.run_id.as_str())
            || snapshot.cut.instance_id != status.instance_id
            || snapshot.cut.view_id != view.id
            || snapshot.cut.published_commit < minimum
        {
            return Err(incomplete());
        }
        check_expected_generation(expected_generation, snapshot.cut.generation)?;
        if !view.includes(snapshot.cut.published_commit, snapshot.cut.generation) {
            return Err(incomplete());
        }
        let (body, _connection) = client
            .get_ndjson(&format!("{route}/export"), options.consent)
            .await?;
        let mut publication =
            Publication::in_runtime(&runtime.folder, name).map_err(destination)?;
        let mut data = publication.data_file(encrypted).map_err(destination)?;
        let completion = verify(body, &mut data, snapshot, max_bytes).await?;
        Ok((completion, data, publication))
    };
    let downloaded = tokio::time::timeout(STREAM_TIME, receive)
        .await
        .map_err(|_| incomplete())
        .and_then(|received| received);
    // Releasing the lease is best effort. Fenced publication checks the current session below.
    let _ = client.delete(&route).await;
    let (completion, data, mut publication) = downloaded?;
    runtime.verify().map_err(destination)?;
    data.sync_all().map_err(destination)?;
    let mut manifest = publication.manifest_file().map_err(destination)?;
    serde_json::to_writer_pretty(&mut manifest, &completion)
        .map_err(io::Error::other)
        .map_err(destination)?;
    manifest.write_all(b"\n").map_err(destination)?;
    manifest.sync_all().map_err(destination)?;
    if both && !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed before publishing the export",
        ));
    }
    if bound && !both {
        check_publication_session(runtime_path, &runtime, &client, fence)?;
    }
    publication.publish(&data, &manifest).map_err(destination)?;
    Ok(completion)
}

pub(super) fn check_publication_session(
    runtime_path: &Path,
    runtime: &GatewayDirectory,
    client: &Client,
    fence: &StatusFence,
) -> Result<()> {
    if fence.is_fenced() {
        if !same_live_session(runtime_path, runtime, client)? {
            return Err(Error::new(
                "WORKSPACE_CHANGED",
                "the live session changed before publishing the export",
            ));
        }
        Ok(())
    } else {
        check_runtime_path(runtime_path, runtime)
    }
}

pub(super) async fn verify(
    mut body: impl Body<Data = Bytes> + Unpin,
    mut output: impl Write,
    snapshot: Snapshot,
    max_bytes: usize,
) -> Result<Completion> {
    if snapshot.offset.get() != 0
        || snapshot.rows.len() != usize::from(snapshot.total_rows.get() > 0)
    {
        return Err(incomplete());
    }
    let mut verification: Option<Verification> = None;
    let mut completion = None;
    let mut line = Vec::new();
    while let Some(frame) = body.frame().await {
        let data = frame
            .map_err(|_| incomplete())?
            .into_data()
            .map_err(|_| incomplete())?;
        for part in data.split_inclusive(|&byte| byte == b'\n') {
            let bytes = verification
                .as_ref()
                .map_or(0, |verification| verification.bytes);
            if completion.is_some()
                || line.len() + part.len() > max_bytes.saturating_sub(bytes) + FOOTER_LIMIT
            {
                return Err(incomplete());
            }
            line.extend_from_slice(part);
            if !line.ends_with(b"\n") {
                continue;
            }
            let record = parse(&line, max_bytes + FOOTER_LIMIT)?;
            match verification.as_mut() {
                None => {
                    let started = Verification::start(record, &line, max_bytes)?;
                    if started.header.cut != snapshot.cut
                        || started.header.columns != snapshot.columns
                        || started.header.total_rows != snapshot.total_rows
                        || started.header.total_multiplicity != snapshot.total_multiplicity
                    {
                        return Err(incomplete());
                    }
                    verification = Some(started);
                }
                Some(_) if record["kind"] == "complete" => {
                    if line.len() > FOOTER_LIMIT {
                        return Err(incomplete());
                    }
                    completion = Some(verification.take().ok_or_else(incomplete)?.finish(record)?);
                    line.clear();
                    continue;
                }
                Some(verification) => {
                    let first = verification.rows == 0;
                    let row = verification.record(record, &line)?;
                    if first
                        && !snapshot.rows.first().is_some_and(|first| {
                            first.values == row.values && first.multiplicity == row.multiplicity
                        })
                    {
                        return Err(incomplete());
                    }
                }
            }
            output.write_all(&line).map_err(destination)?;
            line.clear();
        }
    }
    if !line.is_empty() {
        return Err(incomplete());
    }
    completion.ok_or_else(incomplete)
}

pub(super) fn destination(error: io::Error) -> Error {
    Error::new("EXPORT_DESTINATION", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot_export::ExportEncoder;
    use http_body_util::Full;
    use rowvane_core::{DataType, Identifier};
    use sha2::{Digest, Sha256};

    fn sample() -> (Snapshot, String, String, Completion) {
        let snapshot = Snapshot {
            cut: ExportCut {
                instance_id: Id::new("2d933afa-55d6-4ed0-a1ee-d5d3364dd4e0").unwrap(),
                run_id: Some("2d933afa-55d6-4ed0-a1ee-d5d3364dd4e1".into()),
                view_id: Id::new("2d933afa-55d6-4ed0-a1ee-d5d3364dd4e2").unwrap(),
                published_commit: DecimalU64::new(4),
                generation: DecimalU64::new(1),
                write_lineage: None,
            },
            columns: vec![Column {
                name: Identifier::new("v", false).unwrap(),
                data_type: DataType::Int64,
                nullable: true,
            }],
            total_rows: DecimalU64::new(1),
            total_multiplicity: "2".into(),
            offset: DecimalU64::new(0),
            rows: vec![FirstRow {
                values: vec![Value::Int64(None)],
                multiplicity: "2".into(),
            }],
        };
        let (mut encoder, header) =
            ExportEncoder::start(snapshot.cut.clone(), &snapshot.columns, 1, 2, 4096).unwrap();
        let mut row = Vec::new();
        encoder
            .write_row(&mut row, &[Value::Int64(None)], 2)
            .unwrap();
        (
            snapshot,
            String::from_utf8(header).unwrap(),
            String::from_utf8(row).unwrap(),
            encoder.finish().unwrap(),
        )
    }

    #[tokio::test]
    async fn refuses_duplicate_fields_even_with_matching_digest_and_totals() {
        for part in ["header", "row", "cell", "complete"] {
            let (snapshot, mut header, mut row, mut footer) = sample();
            match part {
                "header" => {
                    header =
                        header.replacen(r#""kind":"header""#, r#""kind":"row","kind":"header""#, 1)
                }
                "row" => {
                    row = row.replacen(r#""kind":"row""#, r#""kind":"complete","kind":"row""#, 1)
                }
                "cell" => row = row.replacen(r#""value":null"#, r#""value":"9","value":null"#, 1),
                _ => {}
            }
            let mut stream = header + &row;
            footer.bytes = DecimalU64::new(stream.len() as u64);
            footer.sha256 = format!("{:x}", Sha256::digest(stream.as_bytes()));
            let mut footer = serde_json::to_string(&footer).unwrap();
            if part == "complete" {
                footer = footer.replacen(
                    r#""kind":"complete""#,
                    r#""kind":"incomplete","kind":"complete""#,
                    1,
                );
            }
            stream.push_str(&footer);
            stream.push('\n');
            assert!(
                verify(Full::new(Bytes::from(stream)), Vec::new(), snapshot, 4096)
                    .await
                    .is_err(),
                "accepted duplicate in {part}"
            );
        }
    }

    #[tokio::test]
    async fn requires_one_valid_footer_last_and_preserves_data_bytes() {
        let (snapshot, header, row, footer) = sample();
        let mut output = Vec::new();
        let data = header + &row;
        let footer = serde_json::to_string(&footer).unwrap();
        let body = Full::new(Bytes::from(format!("{data}{footer}\n")));
        let checked = verify(body, &mut output, snapshot, data.len())
            .await
            .unwrap();
        assert_eq!(output, data.as_bytes());
        assert_eq!(serde_json::to_string(&checked).unwrap(), footer);
        for candidate in [
            data.clone(),
            format!("{data}{footer}"),
            format!("{data}{footer}\n{footer}\n"),
            format!("{data}{footer}\nx"),
            format!("{data}{{\"kind\":\"incomplete\"}}\n"),
            format!(
                "{data}{}\n",
                footer.replace("\"published_commit\":\"4\"", "\"published_commit\":\"5\"")
            ),
            format!(
                "{data}{}\n",
                footer.replace(&checked.sha256, &"0".repeat(64))
            ),
        ] {
            assert!(
                verify(
                    Full::new(Bytes::from(candidate)),
                    Vec::new(),
                    sample().0,
                    data.len()
                )
                .await
                .is_err()
            );
        }
        assert!(
            verify(
                Full::new(Bytes::from(format!("{data}{footer}\n"))),
                Vec::new(),
                sample().0,
                data.len() - 1
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn checks_the_pinned_first_row_and_requires_distinct_sorted_tuples() {
        for (first, rows, accepted) in [
            (1, [1, 2], true),
            (0, [1, 2], false),
            (1, [1, 1], false),
            (2, [2, 1], false),
        ] {
            let (mut snapshot, _, _, _) = sample();
            snapshot.total_rows = DecimalU64::new(2);
            snapshot.rows = vec![FirstRow {
                values: vec![Value::Int64(Some(first))],
                multiplicity: "1".into(),
            }];
            let (mut encoder, mut bytes) =
                ExportEncoder::start(snapshot.cut.clone(), &snapshot.columns, 2, 2, 4096).unwrap();
            for row in rows {
                encoder
                    .write_row(&mut bytes, &[Value::Int64(Some(row))], 1)
                    .unwrap();
            }
            serde_json::to_writer(&mut bytes, &encoder.finish().unwrap()).unwrap();
            bytes.push(b'\n');
            assert_eq!(
                verify(Full::new(Bytes::from(bytes)), Vec::new(), snapshot, 4096)
                    .await
                    .is_ok(),
                accepted
            );
        }
    }
}
