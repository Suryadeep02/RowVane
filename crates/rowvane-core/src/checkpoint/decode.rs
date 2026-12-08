use super::{digest::*, format::*, *};
use crate::{
    Error, Result, canonical,
    durable::{
        CatalogDefinition, DurableState, ProducerSnapshot, SnapshotBuilder, SourceRevisionRecord,
        Transition,
    },
    limits::Limits,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{ErrorKind, Read},
};
fn versions(value: &serde_json::Value, expected: &str) -> Result<()> {
    for (key, code) in [
        ("payload_version", "UNSUPPORTED_PAYLOAD_VERSION"),
        ("semantic_version", "UNSUPPORTED_SEMANTICS"),
    ] {
        if value
            .get(key)
            .and_then(serde_json::Value::as_str)
            .is_some_and(|version| version != expected)
        {
            return Err(Error::new(code, "unsupported checkpoint record semantics"));
        }
    }
    Ok(())
}
fn begin_rows(builder: &mut SnapshotBuilder, tables: &BTreeMap<Id, u64>) -> Result<()> {
    for id in tables.keys() {
        builder.table(id)?;
    }
    Ok(())
}
pub(crate) fn read_checkpoint_with_work<R: Read>(
    reader: &mut R,
    expected_instance: &Id,
    expected_cut: u64,
    limits: Limits,
) -> Result<(
    DurableState,
    CheckpointSummary,
    crate::database::ReconstructionWork,
)> {
    read_inner(reader, expected_instance, expected_cut, limits).map_err(|error| {
        if error.code == "STORAGE_IO" {
            error
        } else {
            map_error(error)
        }
    })
}
fn read_inner<R: Read>(
    reader: &mut R,
    instance: &Id,
    cut: u64,
    limits: Limits,
) -> Result<(
    DurableState,
    CheckpointSummary,
    crate::database::ReconstructionWork,
)> {
    let mut input = Input {
        inner: reader,
        hash: Sha256::new(),
        bytes: 0,
    };
    let mut file_header = [0; 64];
    exact(&mut input, &mut file_header)?;
    let version = validate_header(&file_header, instance, cut)?;
    if limits.max_staged_bytes < 4096 {
        return Err(resource());
    }
    let mut builder = SnapshotBuilder::new(cut, limits.clone())?;
    let mut logical = seed(version.logical_domain(), instance, cut);
    let mut tables = BTreeMap::<Id, u64>::new();
    let mut ordinal = 0u64;
    let mut catalogs = 0u64;
    let mut producers = 0u64;
    let mut slots = 0u64;
    let mut sources = 0u64;
    let mut controls = 0u64;
    let mut rolling_clocks = 0u64;
    let mut rows = 0u64;
    let mut phase = 0;
    let end = loop {
        ordinal = ordinal.checked_add(1).ok_or_else(corrupt)?;
        let mut header = [0; 32];
        exact(&mut input, &mut header)?;
        let (kind, length) = record_length(&header, ordinal)?;
        let control = 4096u64.saturating_add((tables.len() as u64).saturating_mul(256));
        let available = limits.max_staged_bytes.saturating_sub(control);
        if (length as u64).saturating_mul(2).saturating_add(512) > available {
            return Err(resource());
        }
        let mut payload = Vec::new();
        payload.try_reserve_exact(length).map_err(|_| resource())?;
        payload.resize(length, 0);
        exact(&mut input, &mut payload)?;
        let mut footer_bytes = [0; 16];
        exact(&mut input, &mut footer_bytes)?;
        if footer_bytes != footer(&payload) {
            return Err(corrupt());
        }
        let held = (payload.capacity() + 48) as u64;
        let sizing = canonical::metrics::input(&payload, available.saturating_sub(held))?;
        let text = std::str::from_utf8(&payload).map_err(|_| corrupt())?;
        let value = canonical::parse_journal(text)?;
        if canonical::encode_journal(&value)? != payload {
            return Err(corrupt());
        }
        builder.reserve_input(
            control
                .saturating_add(held)
                .saturating_add(sizing.working_bytes()),
        )?;
        if kind != 4 {
            logical_record(&mut logical, kind, &payload);
        }
        match kind {
            1 => {
                if phase != 0 {
                    return Err(corrupt());
                }
                let lifecycle =
                    value.get("kind").and_then(serde_json::Value::as_str) == Some("view_lifecycle");
                let expected = if lifecycle && version != Version::V1 {
                    "2"
                } else {
                    "1"
                };
                versions(
                    &value,
                    crate::durable::catalog_payload_version(&value, expected),
                )?;
                let record: Transition = serde_json::from_value(value).map_err(|_| corrupt())?;
                if let Transition::Catalog(catalog) = &record {
                    if matches!(&catalog.definition, CatalogDefinition::Table(_)) {
                        if control
                            .saturating_add(256)
                            .saturating_add(held)
                            .saturating_add(sizing.working_bytes())
                            > limits.max_staged_bytes
                        {
                            return Err(resource());
                        }
                        builder.reserve_input(
                            control
                                .saturating_add(256)
                                .saturating_add(held)
                                .saturating_add(sizing.working_bytes()),
                        )?;
                        if tables.insert(catalog.catalog_id.clone(), 0).is_some() {
                            return Err(corrupt());
                        }
                    }
                } else if !matches!(&record, Transition::ViewLifecycle(_) if version != Version::V1)
                    && !matches!(&record, Transition::SchemaMigration(_) if version == Version::V7)
                {
                    return Err(corrupt());
                }
                // The bounded record decoder has already metered the input JSON.
                builder.catalog(record, true)?;
                catalogs = catalogs.checked_add(1).ok_or_else(corrupt)?;
            }
            2 => {
                if phase > 1 {
                    return Err(corrupt());
                }
                phase = 1;
                if let Some(registration) = value.get("registration") {
                    versions(registration, "1")?;
                }
                let producer: ProducerSnapshot =
                    serde_json::from_value(value).map_err(|_| corrupt())?;
                builder.producer(producer)?;
                producers = producers.checked_add(1).ok_or_else(corrupt)?;
            }
            5 => {
                if phase > 2
                    || !matches!(
                        version,
                        Version::V3 | Version::V4 | Version::V5 | Version::V6 | Version::V7
                    )
                {
                    return Err(corrupt());
                }
                phase = 2;
                versions(&value, "2")?;
                builder.producer_slot(serde_json::from_value(value).map_err(|_| corrupt())?)?;
                slots = slots.checked_add(1).ok_or_else(corrupt)?;
            }
            6..=10 => {
                if phase > 3
                    || !matches!(
                        version,
                        Version::V4 | Version::V5 | Version::V6 | Version::V7
                    )
                {
                    return Err(corrupt());
                }
                phase = 3;
                match kind {
                    6 => {
                        let version = match value
                            .get("payload_version")
                            .and_then(serde_json::Value::as_str)
                        {
                            Some(crate::durable::WINDOW_RETENTION_VERSION) => {
                                crate::durable::WINDOW_RETENTION_VERSION
                            }
                            _ => "3",
                        };
                        versions(&value, version)?;
                        builder.source_registration(
                            serde_json::from_value(value).map_err(|_| corrupt())?,
                        )?;
                    }
                    7 => {
                        let payload = if version == Version::V7
                            && value
                                .get("payload_version")
                                .and_then(serde_json::Value::as_str)
                                == Some("10")
                        {
                            "10"
                        } else {
                            "3"
                        };
                        versions(&value, payload)?;
                        builder.source_position(
                            serde_json::from_value(value).map_err(|_| corrupt())?,
                        )?;
                    }
                    8 => {
                        let record: SourceRevisionRecord =
                            serde_json::from_value(value).map_err(|_| corrupt())?;
                        builder.source_revision(record.source_id, record.revision)?;
                    }
                    9 if matches!(version, Version::V5 | Version::V6 | Version::V7) => {
                        let payload = match value
                            .get("payload_version")
                            .and_then(serde_json::Value::as_str)
                        {
                            Some(crate::durable::WINDOW_RETENTION_VERSION) => {
                                crate::durable::WINDOW_RETENTION_VERSION
                            }
                            _ => "6",
                        };
                        versions(&value, payload)?;
                        builder.source_control(
                            serde_json::from_value(value).map_err(|_| corrupt())?,
                        )?;
                        controls = controls.checked_add(1).ok_or_else(corrupt)?;
                    }
                    10 if matches!(version, Version::V6 | Version::V7) => {
                        versions(&value, "9")?;
                        builder
                            .rolling_clock(serde_json::from_value(value).map_err(|_| corrupt())?)?;
                        rolling_clocks = rolling_clocks.checked_add(1).ok_or_else(corrupt)?;
                    }
                    9 | 10 => return Err(corrupt()),
                    _ => unreachable!("bound source record kind"),
                }
                sources = sources.checked_add(1).ok_or_else(corrupt)?;
            }
            3 => {
                if phase < 4 {
                    begin_rows(&mut builder, &tables)?;
                    phase = 4;
                }
                let row: StoredRow = serde_json::from_value(value).map_err(|_| corrupt())?;
                let count = tables.get_mut(&row.table_id).ok_or_else(corrupt)?;
                *count = count.checked_add(1).ok_or_else(corrupt)?;
                builder.keyed_row(row.table_id, row.key, row.values)?;
                rows = rows.checked_add(1).ok_or_else(corrupt)?;
            }
            4 => {
                if phase < 4 {
                    begin_rows(&mut builder, &tables)?;
                }
                let end: End = serde_json::from_value(value).map_err(|_| corrupt())?;
                break end;
            }
            _ => return Err(corrupt()),
        }
    };
    let logical_sha256 = format!("{:x}", logical.finalize());
    if end.commit.get() != cut
        || end.catalog_records.get() != catalogs
        || end.producer_records.get() != producers
        || (version == Version::V3 && slots == 0)
        || end.slot_records != (slots > 0).then_some(DecimalU64::new(slots))
        || (version == Version::V4 && sources == 0)
        || (version == Version::V5 && controls == 0)
        || (version == Version::V6 && rolling_clocks == 0)
        || end.source_records != (sources > 0).then_some(DecimalU64::new(sources))
        || end.row_records.get() != rows
        || end.records.get() != ordinal
        || end.logical_sha256 != logical_sha256
        || end.table_rows.len() != tables.len()
        || !end
            .table_rows
            .iter()
            .zip(tables.iter())
            .all(|(stored, (id, count))| stored.table_id == *id && stored.rows.get() == *count)
    {
        return Err(corrupt());
    }
    let mut trailing = [0; 1];
    loop {
        match input.read(&mut trailing) {
            Ok(0) => break,
            Ok(_) => return Err(corrupt()),
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(_) => return Err(io_error()),
        }
    }
    let bytes = input.bytes;
    let file_sha256 = format!("{:x}", input.hash.finalize());
    let (state, work) = builder.finish_with_work()?;
    // Re-encode the reconstructed borrowed logical state into a counting/hash
    // sink. This checks rebuilt state and derived results without a file buffer.
    let measured = super::encode::measure_checkpoint(
        instance,
        &state,
        CheckpointBudget {
            max_staged_bytes: limits
                .max_staged_bytes
                .saturating_sub(4096 + (tables.len() as u64) * 256),
        },
    )?;
    if measured.bytes != bytes
        || measured.records != ordinal
        || measured.rows != rows
        || measured.logical_sha256 != logical_sha256
        || measured.derived_sha256 != end.derived_sha256
        || measured.file_sha256 != file_sha256
    {
        return Err(corrupt());
    }
    Ok((
        state,
        CheckpointSummary {
            cut,
            bytes,
            records: ordinal,
            rows,
            logical_sha256,
            derived_sha256: end.derived_sha256,
            file_sha256,
        },
        work,
    ))
}

pub fn read_checkpoint<R: Read>(
    reader: &mut R,
    instance: &Id,
    cut: u64,
    limits: Limits,
) -> Result<(DurableState, CheckpointSummary)> {
    read_checkpoint_with_work(reader, instance, cut, limits)
        .map(|(state, summary, _)| (state, summary))
}
