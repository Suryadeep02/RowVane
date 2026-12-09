use super::{Completion, ExportCut, FORMAT, MAX_EXPORT_BYTES, incomplete, spool::Publication};
use crate::client_submit::{Client, open_private_directory, read_session};
use http_body_util::BodyExt;
use hyper::body::{Body, Bytes};
use rowvane_core::{
    Column, Error, Result, Value, canonical,
    durable::{DecimalU64, Id},
};
use serde::Deserialize;
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use std::{
    ffi::OsStr,
    io::{self, Write},
    path::Path,
    time::Duration,
};

const FOOTER_LIMIT: usize = 4096;
const STREAM_TIME: Duration = Duration::from_secs(45);

#[derive(Deserialize)]
struct Status {
    api_major: u16,
    instance_id: Id,
    published_commit: DecimalU64,
    capabilities: Vec<String>,
    limits: Limits,
}

#[derive(Deserialize)]
struct Limits {
    snapshot_export_bytes: DecimalU64,
}

#[derive(Deserialize)]
struct Snapshot {
    #[serde(flatten)]
    cut: ExportCut,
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

pub(crate) async fn export_live(
    runtime_path: &Path,
    view: &Id,
    name: &OsStr,
    consent: bool,
) -> Result<Completion> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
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
    let max_bytes = status
        .limits
        .snapshot_export_bytes
        .get()
        .min(MAX_EXPORT_BYTES as u64) as usize;
    let mut publication = Publication::in_runtime(&runtime.folder, name).map_err(destination)?;
    let snapshot = client
        .open_snapshot(&format!("/api/v1/views/{}/snapshot-handles", view.as_str()))
        .await?;
    let handle: Id =
        serde_json::from_value(snapshot["handle"].clone()).map_err(|_| incomplete())?;
    let route = format!("/api/v1/snapshot-handles/{}", handle.as_str());
    let receive = async {
        let snapshot: Snapshot = serde_json::from_value(snapshot).map_err(|_| incomplete())?;
        if snapshot.cut.run_id.as_deref() != Some(client.run_id.as_str())
            || snapshot.cut.instance_id != status.instance_id
            || snapshot.cut.view_id != *view
            || snapshot.cut.published_commit < status.published_commit
        {
            return Err(incomplete());
        }
        let (body, _connection) = client.export(&format!("{route}/export"), consent).await?;
        let mut data = publication.data_file(encrypted).map_err(destination)?;
        let completion = verify(body, &mut data, snapshot, max_bytes).await?;
        Ok((completion, data))
    };
    let downloaded = tokio::time::timeout(STREAM_TIME, receive)
        .await
        .map_err(|_| incomplete())
        .and_then(|received| received);
    // A completed cut remains valid if the session ended before release.
    let _ = client.delete(&route).await;
    let (completion, data) = downloaded?;
    runtime.verify().map_err(destination)?;
    data.sync_all().map_err(destination)?;
    let mut manifest = publication.manifest_file().map_err(destination)?;
    serde_json::to_writer_pretty(&mut manifest, &completion)
        .map_err(io::Error::other)
        .map_err(destination)?;
    manifest.write_all(b"\n").map_err(destination)?;
    manifest.sync_all().map_err(destination)?;
    publication.publish(&data, &manifest).map_err(destination)?;
    Ok(completion)
}

async fn verify(
    mut body: impl Body<Data = Bytes> + Unpin,
    mut output: impl Write,
    snapshot: Snapshot,
    max_bytes: usize,
) -> Result<Completion> {
    let total_weight = canonical_weight(&snapshot.total_multiplicity)?;
    if snapshot.offset.get() != 0
        || snapshot.rows.len() != usize::from(snapshot.total_rows.get() > 0)
    {
        return Err(incomplete());
    }
    let mut received_header = false;
    let mut completion = None;
    let mut rows = 0_u64;
    let mut weight = 0_u128;
    let mut bytes = 0;
    let mut digest = Sha256::new();
    let mut line = Vec::new();
    let mut previous = None;
    while let Some(frame) = body.frame().await {
        let data = frame
            .map_err(|_| incomplete())?
            .into_data()
            .map_err(|_| incomplete())?;
        for part in data.split_inclusive(|&byte| byte == b'\n') {
            if completion.is_some()
                || line.len() + part.len() > max_bytes.saturating_sub(bytes) + FOOTER_LIMIT
            {
                return Err(incomplete());
            }
            line.extend_from_slice(part);
            if !line.ends_with(b"\n") {
                continue;
            }
            let raw = std::str::from_utf8(&line).map_err(|_| incomplete())?;
            let record: Json = canonical::parse_json_with_byte_limit(raw, max_bytes + FOOTER_LIMIT)
                .map_err(|_| incomplete())?;
            if !received_header {
                let mut header = serde_json::to_value(&snapshot.cut).map_err(|_| incomplete())?;
                header["kind"] = json!("header");
                header["format"] = json!(FORMAT);
                header["columns"] = json!(snapshot.columns);
                header["total_rows"] = json!(snapshot.total_rows);
                header["total_multiplicity"] = json!(snapshot.total_multiplicity);
                if record != header {
                    return Err(incomplete());
                }
                received_header = true;
            } else if record["kind"] == "complete" {
                if line.len() > FOOTER_LIMIT
                    || rows != snapshot.total_rows.get()
                    || weight != total_weight
                {
                    return Err(incomplete());
                }
                let expected = Completion {
                    kind: "complete",
                    format: FORMAT,
                    cut: snapshot.cut.clone(),
                    total_rows: snapshot.total_rows,
                    total_multiplicity: snapshot.total_multiplicity.clone(),
                    bytes: DecimalU64::new(bytes as u64),
                    sha256: format!("{:x}", digest.clone().finalize()),
                };
                if record != serde_json::to_value(&expected).map_err(|_| incomplete())? {
                    return Err(incomplete());
                }
                completion = Some(expected);
                line.clear();
                continue;
            } else {
                let row: Row = serde_json::from_value(record).map_err(|_| incomplete())?;
                let count = canonical_weight(&row.multiplicity)?;
                if count == 0
                    || count > i128::MAX as u128
                    || row.values.len() != snapshot.columns.len()
                    || !row
                        .values
                        .iter()
                        .zip(&snapshot.columns)
                        .all(|(value, column)| {
                            value.data_type() == column.data_type
                                && (column.nullable || !value.is_null())
                        })
                {
                    return Err(incomplete());
                }
                if let Some(previous) = &previous {
                    if previous >= &row.values {
                        return Err(incomplete());
                    }
                } else if !snapshot.rows.first().is_some_and(|first| {
                    first.values == row.values && first.multiplicity == row.multiplicity
                }) {
                    return Err(incomplete());
                }
                previous = Some(row.values);
                rows += 1;
                weight = weight.checked_add(count).ok_or_else(incomplete)?;
                if rows > snapshot.total_rows.get() || weight > total_weight {
                    return Err(incomplete());
                }
            }
            bytes += line.len();
            if bytes > max_bytes {
                return Err(incomplete());
            }
            digest.update(&line);
            output.write_all(&line).map_err(destination)?;
            line.clear();
        }
    }
    if !line.is_empty() {
        return Err(incomplete());
    }
    completion.ok_or_else(incomplete)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    #[serde(rename = "kind")]
    _kind: RowKind,
    values: Vec<Value>,
    multiplicity: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum RowKind {
    Row,
}

fn canonical_weight(value: &str) -> Result<u128> {
    value
        .parse::<u128>()
        .ok()
        .filter(|parsed| parsed.to_string() == value)
        .ok_or_else(incomplete)
}

fn destination(error: io::Error) -> Error {
    Error::new("EXPORT_DESTINATION", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot_export::ExportEncoder;
    use http_body_util::Full;
    use rowvane_core::{DataType, Identifier};

    fn sample() -> (Snapshot, String, String, Completion) {
        let snapshot = Snapshot {
            cut: ExportCut {
                instance_id: Id::new("2d933afa-55d6-4ed0-a1ee-d5d3364dd4e0").unwrap(),
                run_id: Some("2d933afa-55d6-4ed0-a1ee-d5d3364dd4e1".into()),
                view_id: Id::new("2d933afa-55d6-4ed0-a1ee-d5d3364dd4e2").unwrap(),
                published_commit: DecimalU64::new(4),
                generation: DecimalU64::new(1),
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
