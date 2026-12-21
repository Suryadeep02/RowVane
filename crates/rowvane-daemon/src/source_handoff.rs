use crate::{
    catalog_apply::{SourceInventory, SourceLineage},
    client_submit::{
        Client, check_runtime_path, input_bytes, open_private_directory, read_session_if_present,
        same_live_session,
    },
};
use rowvane_core::{
    Error, Result, canonical,
    durable::{DecimalU64, DurableState, Id, MAX_SOURCES},
};
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use std::{collections::BTreeSet, path::Path, time::Duration};
use tokio::time::{Instant, sleep, timeout_at};

mod report;
mod rolling;
mod watermarks;
pub(crate) use report::{
    BackupSourceProgress, MAX_REPORT_BYTES, check, check_backup_inventory, check_inventory,
};

const OFFSET_VERSION: &str = "1";
const WATERMARK_VERSION: &str = "2";
const ROLLING_VERSION: &str = "3";
pub(crate) const ROLLING_CAPABILITY: &str = "rolling_source_requirements";
const MAX_PARTITIONS: u32 = 32;
const MAX_POSITIONS: usize = MAX_SOURCES * MAX_PARTITIONS as usize;
pub(crate) const MAX_INPUT_BYTES: usize = 256 * 1024;
const RETRY: Duration = Duration::from_millis(100);
const INVENTORY: &str = "/api/v1/sources";
pub(crate) const CLOCK_INVENTORY: &str = "/api/v1/source-progress";
pub(crate) const ROLLING_INVENTORY: &str = "/api/v1/source-progress?rolling=yes";
pub(crate) const DETAILS_CHECK_ROUTE: &str = "/api/v1/source-progress/check?details=yes";
pub(crate) const DETAILS_CAPABILITY: &str = "source_progress_details";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Requirements {
    format_version: String,
    instance_id: Id,
    #[serde(deserialize_with = "crate::watch_view::deserialize_lineage")]
    lineage: SourceLineage,
    positions: Vec<Requirement>,
    #[serde(default, deserialize_with = "present_items")]
    watermarks: Option<Vec<watermarks::Requirement>>,
    #[serde(default, deserialize_with = "present_items")]
    rolling_clocks: Option<Vec<rolling::Requirement>>,
}

impl Requirements {
    pub(crate) fn includes_clocks(&self) -> bool {
        self.watermarks.is_some() || self.includes_rolling_clocks()
    }

    pub(crate) fn includes_rolling_clocks(&self) -> bool {
        self.rolling_clocks.is_some()
    }

    pub(crate) fn watermark_sources(&self) -> impl Iterator<Item = &Id> {
        self.watermarks.iter().flatten().map(|item| &item.source_id)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Requirement {
    source_id: Id,
    epoch: DecimalU64,
    partition: u32,
    min_offset: DecimalU64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceProof {
    format_version: String,
    instance_id: Id,
    #[serde(deserialize_with = "crate::watch_view::deserialize_lineage")]
    lineage: SourceLineage,
    run_id: Id,
    published_commit: DecimalU64,
    positions: Vec<Progress>,
    #[serde(
        default,
        deserialize_with = "present_items",
        skip_serializing_if = "Option::is_none"
    )]
    watermarks: Option<Vec<watermarks::Progress>>,
    #[serde(
        default,
        deserialize_with = "present_items",
        skip_serializing_if = "Option::is_none"
    )]
    rolling_clocks: Option<Vec<rolling::Progress>>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Progress {
    source_id: Id,
    table_id: Id,
    epoch: DecimalU64,
    partition: u32,
    min_offset: DecimalU64,
    high_water: DecimalU64,
    #[serde(skip)]
    partition_ended: bool,
}

#[derive(Clone, Copy, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ProgressState {
    Reached,
    Waiting,
    EndedBelowThreshold,
}

impl ProgressState {
    fn observed(reached: bool, ended: bool) -> Self {
        match (reached, ended) {
            (true, _) => Self::Reached,
            (false, true) => Self::EndedBelowThreshold,
            (false, false) => Self::Waiting,
        }
    }
}

impl Progress {
    fn state(&self) -> ProgressState {
        ProgressState::observed(self.high_water >= self.min_offset, self.partition_ended)
    }
}

fn source_input() -> Error {
    Error::new(
        "SOURCE_WAIT_INPUT",
        "provide version 1 offsets, version 2 watermarks, or version 3 rolling clock requirements",
    )
}

pub(crate) fn rolling_unavailable() -> Error {
    Error::new(
        "SOURCE_WAIT_ROLLING_UNAVAILABLE",
        "rolling time needs memory-backed sources",
    )
}

pub(crate) fn proof_mismatch() -> Error {
    Error::new(
        "SOURCE_HANDOFF_MISMATCH",
        "the source proof does not match the live workspace and progress",
    )
}

fn wait_lineage_changed() -> Error {
    Error::new(
        "SOURCE_WAIT_LINEAGE_CHANGED",
        "the source requirements do not match this workspace's write history",
    )
}

fn checked_inventory_lineage(
    raw: serde_json::Value,
    expected: &SourceLineage,
    mismatch: fn() -> Error,
) -> Result<SourceInventory> {
    if !crate::watch_view::valid_lineage(&raw["lineage"], expected) {
        return Err(mismatch());
    }
    serde_json::from_value(raw).map_err(|_| {
        Error::new(
            "CLIENT_PROTOCOL",
            "the daemon returned an incompatible or incomplete response",
        )
    })
}

fn proof_input() -> Error {
    Error::new(
        "SOURCE_HANDOFF_INPUT",
        "provide a version 1, 2 or 3 source proof from wait-source",
    )
}

fn timed_out() -> Error {
    Error::new(
        "SOURCE_WAIT_TIMEOUT",
        "the source requirements were not confirmed before the deadline; use check-source-progress for a current observation",
    )
}

fn read<T: DeserializeOwned>(path: &Path, invalid: fn() -> Error) -> Result<T> {
    let bytes = input_bytes(path, MAX_INPUT_BYTES).map_err(|_| invalid())?;
    parse_document(&bytes).ok_or_else(invalid)
}

fn parse_document<T: DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    if bytes.len() > MAX_INPUT_BYTES {
        return None;
    }
    let json = std::str::from_utf8(bytes)
        .ok()
        .and_then(|text| canonical::parse_json(text).ok());
    json.and_then(|value| serde_json::from_value(value).ok())
}

fn valid_keys<'a>(positions: impl Iterator<Item = (&'a Id, u32, DecimalU64)>) -> bool {
    let mut keys = BTreeSet::new();
    for (source, partition, epoch) in positions {
        if partition >= MAX_PARTITIONS || epoch.get() == 0 || !keys.insert((source, partition)) {
            return false;
        }
    }
    keys.len() <= MAX_POSITIONS
}

fn present_items<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Vec<T>>, D::Error> {
    Vec::deserialize(deserializer).map(Some)
}

fn valid_shape(version: &str, offsets: usize, has_watermarks: bool, has_rolling: bool) -> bool {
    match (version, has_watermarks, has_rolling) {
        (OFFSET_VERSION, false, false) => offsets > 0,
        (WATERMARK_VERSION, true, false) | (ROLLING_VERSION, _, true) => true,
        _ => false,
    }
}

fn inventory_path(includes_clocks: bool, includes_rolling: bool) -> &'static str {
    if includes_rolling {
        ROLLING_INVENTORY
    } else if includes_clocks {
        CLOCK_INVENTORY
    } else {
        INVENTORY
    }
}

pub(crate) fn read_requirements(input: &Path) -> Result<Requirements> {
    let bytes = input_bytes(input, MAX_INPUT_BYTES).map_err(|_| source_input())?;
    parse_requirements(&bytes)
}

pub(crate) fn parse_requirements(bytes: &[u8]) -> Result<Requirements> {
    let requirements: Requirements = parse_document(bytes).ok_or_else(source_input)?;
    if !valid_shape(
        &requirements.format_version,
        requirements.positions.len(),
        requirements.watermarks.is_some(),
        requirements.includes_rolling_clocks(),
    ) || !requirements.lineage.valid()
        || !valid_keys(
            requirements
                .positions
                .iter()
                .map(|item| (&item.source_id, item.partition, item.epoch)),
        )
        || requirements
            .watermarks
            .as_deref()
            .is_some_and(|items| !watermarks::valid_requirements(items))
        || requirements
            .rolling_clocks
            .as_deref()
            .is_some_and(|items| !rolling::valid_requirements(items))
    {
        return Err(source_input());
    }
    Ok(requirements)
}

pub(crate) async fn wait(
    runtime_path: &Path,
    input: &Path,
    duration: Duration,
) -> Result<SourceProof> {
    wait_with_check(runtime_path, input, duration, async |_, proof| {
        Ok(proof.published_commit)
    })
    .await
}

pub(crate) async fn wait_with_check(
    runtime_path: &Path,
    input: &Path,
    duration: Duration,
    mut check_session: impl AsyncFnMut(&Client, &SourceProof) -> Result<DecimalU64>,
) -> Result<SourceProof> {
    let requirements = read_requirements(input)?;
    let runtime = open_private_directory(runtime_path)?;
    let deadline = Instant::now()
        .checked_add(duration)
        .ok_or_else(source_input)?;
    let mut latest: Option<SourceProof> = None;
    let mut checked_run = None;
    let mut minimum_commit = DecimalU64::new(0);
    let inventory = inventory_path(
        requirements.includes_clocks(),
        requirements.includes_rolling_clocks(),
    );
    timeout_at(deadline, async {
        loop {
            check_runtime_path(runtime_path, &runtime)?;
            if let Some(session) = read_session_if_present(&runtime)? {
                let client = Client::new(session)?;
                let observed: Result<Option<SourceProof>> = async {
                    let raw = client
                        .checked_get_large::<serde_json::Value>(inventory)
                        .await?;
                    if !same_live_session(runtime_path, &runtime, &client)? {
                        return Ok(None);
                    }
                    let inventory = checked_inventory_lineage(
                        raw,
                        &requirements.lineage,
                        wait_lineage_changed,
                    )?;
                    let checked =
                        inspect(&requirements, inventory, &client.run_id, latest.as_ref())?;
                    if checked_run.as_ref() != Some(&client.run_id) {
                        minimum_commit =
                            minimum_commit.max(check_session(&client, &checked).await?);
                        if !same_live_session(runtime_path, &runtime, &client)? {
                            return Ok(None);
                        }
                        checked_run = Some(client.run_id.clone());
                    }
                    Ok(Some(checked))
                }
                .await;
                match observed {
                    Ok(Some(checked)) => {
                        if let Some(error) = checked.ended_below_threshold() {
                            return Err(error);
                        }
                        if checked.published_commit >= minimum_commit && checked.reached() {
                            if serde_json::to_vec(&checked)
                                .map_err(|_| source_input())?
                                .len()
                                >= MAX_INPUT_BYTES
                            {
                                return Err(Error::new(
                                    "SOURCE_WAIT_LIMIT",
                                    "the completed proof exceeds the proof file limit",
                                ));
                            }
                            if Instant::now() >= deadline {
                                return Err(timed_out());
                            }
                            return Ok(checked);
                        }
                        latest = Some(checked);
                    }
                    Ok(None) => {}
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            "NOT_READY" | "CLIENT_NETWORK" | "QUEUE_FULL"
                        ) => {}
                    Err(error)
                        if error.code == "UNAUTHORIZED"
                            && !same_live_session(runtime_path, &runtime, &client)? => {}
                    Err(error) => return Err(error),
                }
            }
            sleep(RETRY).await;
        }
    })
    .await
    .map_err(|_| timed_out())?
}

fn inspect(
    requirements: &Requirements,
    inventory: SourceInventory,
    run: &Id,
    previous: Option<&SourceProof>,
) -> Result<SourceProof> {
    let positions = inspect_offsets(requirements, &inventory, previous)?;
    let (instance, commit) = inventory.cut();
    let watermarks = requirements
        .watermarks
        .as_deref()
        .map(|entries| {
            watermarks::inspect(
                entries,
                &inventory,
                Some(run),
                previous.and_then(|old| {
                    old.watermarks
                        .as_deref()
                        .map(|clocks| (clocks, old.published_commit))
                }),
            )
        })
        .transpose()?;
    let rolling_clocks = requirements
        .rolling_clocks
        .as_deref()
        .map(|entries| {
            let prior = previous.and_then(|old| {
                old.rolling_clocks
                    .as_deref()
                    .map(|clocks| (clocks, old.published_commit))
            });
            rolling::inspect(entries, &inventory, Some(run), prior)
        })
        .transpose()?;
    Ok(SourceProof {
        format_version: requirements.format_version.clone(),
        instance_id: instance.clone(),
        lineage: requirements.lineage.clone(),
        run_id: run.clone(),
        published_commit: commit,
        positions,
        watermarks,
        rolling_clocks,
    })
}

fn inspect_offsets(
    requirements: &Requirements,
    inventory: &SourceInventory,
    previous: Option<&SourceProof>,
) -> Result<Vec<Progress>> {
    let (instance, commit) = inventory.cut();
    if instance != &requirements.instance_id
        || previous.is_some_and(|old| commit < old.published_commit)
    {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "source inventory moved to a different workspace or earlier cut",
        ));
    }
    inventory.check(instance, commit)?;
    if inventory.lineage.as_ref() != Some(&requirements.lineage) {
        return Err(wait_lineage_changed());
    }
    let mut positions = Vec::with_capacity(requirements.positions.len());
    for (index, desired) in requirements.positions.iter().enumerate() {
        let (table_id, current) = inventory.progress(&desired.source_id, desired.partition)?;
        if current.high_water > commit || current.schema_version.get() == 0 {
            return Err(Error::new(
                "SOURCE_WAIT_PROTOCOL",
                "the source position is inconsistent with its published cut",
            ));
        }
        if current.epoch != desired.epoch {
            return Err(Error::new(
                "SOURCE_WAIT_EPOCH_CHANGED",
                format!(
                    "source {} no longer uses the requested epoch",
                    desired.source_id.as_str()
                ),
            ));
        }
        if previous.is_some_and(|old| {
            let prior = &old.positions[index];
            table_id != &prior.table_id
                || current.high_water < prior.high_water
                || ((commit == old.published_commit || prior.partition_ended)
                    && (current.high_water != prior.high_water
                        || current.partition_ended != prior.partition_ended))
        }) {
            return Err(Error::new(
                "SOURCE_WAIT_REGRESSED",
                "a checked source position moved or regressed",
            ));
        }
        positions.push(Progress {
            source_id: desired.source_id.clone(),
            table_id: table_id.clone(),
            epoch: current.epoch,
            partition: desired.partition,
            min_offset: desired.min_offset,
            high_water: current.high_water,
            partition_ended: current.partition_ended,
        });
    }
    Ok(positions)
}

impl SourceProof {
    pub(crate) fn observed_cut(&self) -> (&Id, DecimalU64) {
        (&self.instance_id, self.published_commit)
    }

    pub(crate) fn lineage(&self) -> &SourceLineage {
        &self.lineage
    }

    fn ended_below_threshold(&self) -> Option<Error> {
        if let Some(item) = self
            .positions
            .iter()
            .find(|item| item.state() == ProgressState::EndedBelowThreshold)
        {
            return Some(Error::new(
                "SOURCE_WAIT_ENDED",
                format!(
                    "source {} partition {} ended below the requested offset",
                    item.source_id.as_str(),
                    item.partition
                ),
            ));
        }
        self.watermarks
            .as_ref()?
            .iter()
            .find_map(watermarks::Progress::ended_error)
    }

    fn reached(&self) -> bool {
        self.positions
            .iter()
            .all(|item| item.high_water >= item.min_offset)
            && self
                .watermarks
                .as_ref()
                .is_none_or(|items| items.iter().all(watermarks::Progress::reached))
            && self
                .rolling_clocks
                .as_ref()
                .is_none_or(|items| items.iter().all(rolling::Progress::reached))
    }

    pub(crate) fn read(path: &Path) -> Result<Self> {
        let raw: serde_json::Value = read(path, proof_input)?;
        let proof: Self = serde_json::from_value(raw.clone()).map_err(|_| proof_input())?;
        if serde_json::to_value(&proof).ok().as_ref() != Some(&raw) {
            return Err(proof_input());
        }
        proof.validate()?;
        Ok(proof)
    }

    fn validate(&self) -> Result<()> {
        if !valid_shape(
            &self.format_version,
            self.positions.len(),
            self.watermarks.is_some(),
            self.rolling_clocks.is_some(),
        ) || !self.lineage.valid()
            || !valid_keys(
                self.positions
                    .iter()
                    .map(|item| (&item.source_id, item.partition, item.epoch)),
            )
            || self.positions.iter().any(|item| {
                item.high_water < item.min_offset || item.high_water > self.published_commit
            })
            || self
                .watermarks
                .as_deref()
                .is_some_and(|items| !watermarks::valid_proof(items))
            || self
                .rolling_clocks
                .as_deref()
                .is_some_and(|items| !rolling::valid_proof(items, self.published_commit))
        {
            return Err(proof_input());
        }
        Ok(())
    }

    pub(crate) async fn verify(
        &self,
        client: &Client,
        instance: &Id,
        commit: DecimalU64,
    ) -> Result<DecimalU64> {
        if &self.instance_id != instance || self.published_commit > commit {
            return Err(proof_mismatch());
        }
        let raw: serde_json::Value = client
            .checked_get_large(inventory_path(
                self.watermarks.is_some(),
                self.rolling_clocks.is_some(),
            ))
            .await?;
        let inventory = checked_inventory_lineage(raw, &self.lineage, proof_mismatch)?;
        self.verify_inventory(&inventory, instance, commit, &client.run_id)
    }

    pub(crate) fn verify_pinned(
        &self,
        state: &DurableState,
        instance: &Id,
        run: &Id,
        lineage: &SourceLineage,
        disk_state: bool,
    ) -> Result<()> {
        self.validate()?;
        if self.rolling_clocks.is_some() && disk_state {
            return Err(rolling_unavailable());
        }
        let inventory = SourceInventory::capture(
            state,
            instance,
            run,
            lineage,
            self.watermarks.is_some() || self.rolling_clocks.is_some(),
            self.rolling_clocks.is_some(),
        )?;
        self.verify_inventory(&inventory, instance, DecimalU64::new(state.commit()), run)?;
        Ok(())
    }

    fn verify_inventory(
        &self,
        inventory: &SourceInventory,
        instance: &Id,
        commit: DecimalU64,
        run: &Id,
    ) -> Result<DecimalU64> {
        if &self.instance_id != instance || self.published_commit > commit {
            return Err(proof_mismatch());
        }
        inventory
            .check(instance, commit)
            .map_err(|_| proof_mismatch())?;
        if inventory.lineage.as_ref() != Some(&self.lineage) {
            return Err(proof_mismatch());
        }
        let (_, inventory_commit) = inventory.cut();
        for recorded in &self.positions {
            let (table, live) = inventory
                .progress(&recorded.source_id, recorded.partition)
                .map_err(|_| proof_mismatch())?;
            if table != &recorded.table_id
                || live.epoch != recorded.epoch
                || live.high_water < recorded.high_water
                || (inventory_commit == self.published_commit
                    && live.high_water != recorded.high_water)
                || live.high_water > inventory_commit
                || live.schema_version.get() == 0
            {
                return Err(proof_mismatch());
            }
        }
        if let Some(watermarks) = &self.watermarks {
            inventory.check_clocks(run).map_err(|_| proof_mismatch())?;
            for recorded in watermarks {
                if !recorded
                    .matches(inventory, inventory_commit == self.published_commit)
                    .map_err(|_| proof_mismatch())?
                {
                    return Err(proof_mismatch());
                }
            }
        }
        if let Some(clocks) = &self.rolling_clocks {
            inventory
                .check_rolling_scope(Some(run))
                .map_err(|_| proof_mismatch())?;
            for recorded in clocks {
                if !recorded
                    .matches(inventory, inventory_commit == self.published_commit)
                    .map_err(|_| proof_mismatch())?
                {
                    return Err(proof_mismatch());
                }
            }
        }
        Ok(inventory_commit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn proof_with_every_source_and_partition_fits_the_reader_with_its_trailing_newline() {
        let id = |number| format!("97328d7f-41ff-4f92-968c-{number:012x}");
        let wide = u64::MAX.to_string();
        let positions: Vec<_> = (1..=MAX_SOURCES)
            .flat_map(|source| {
                let wide = wide.clone();
                (0..MAX_PARTITIONS).map(move |partition| {
                    json!({
                        "source_id":id(source),"table_id":id(source + MAX_SOURCES),"epoch":wide,
                        "partition":partition,"min_offset":wide,"high_water":wide,
                    })
                })
            })
            .collect();
        let minimum = json!({"type":"timestamp_utc","value":i64::MIN.to_string()});
        let observed = json!({"type":"timestamp_utc","value":i64::MAX.to_string()});
        let clocks: Vec<_> = (1..=MAX_SOURCES)
            .map(|source| {
                json!({
                    "source_id":id(source),"table_id":id(source + MAX_SOURCES),"epoch":wide,
                    "min_watermark":minimum,"observed_watermark":observed,"source_complete":false,
                })
            })
            .collect();
        let mut document = json!({
            "format_version":"2","instance_id":id(1000),"run_id":id(1001),"published_commit":wide,
            "lineage":{"kind":"guarded","backup_index_sha256":"f".repeat(64)},
            "positions":positions,"watermarks":clocks,
        });
        for version in [WATERMARK_VERSION, ROLLING_VERSION] {
            document["format_version"] = json!(version);
            if version == ROLLING_VERSION {
                document["rolling_clocks"] = json!((1..=MAX_SOURCES).map(|source| {
                    json!({"source_id":id(source),"table_id":id(source + MAX_SOURCES),"epoch":wide,
                        "min_rolling_time":minimum,"observed_clock":{"time":observed,"sequence":wide}})
                }).collect::<Vec<_>>());
            }
            let proof: SourceProof = serde_json::from_value(document.clone()).unwrap();
            assert!(proof.reached());
            assert_eq!(serde_json::to_value(&proof).unwrap(), document);
            assert!(serde_json::to_vec(&proof).unwrap().len() < MAX_INPUT_BYTES);
        }
    }

    #[test]
    fn explicitly_present_watermark_fields_cannot_extend_a_version_one_document() {
        let mut document = json!({
            "format_version":"1","instance_id":"97328d7f-41ff-4f92-968c-000000000001",
            "lineage":{"kind":"original"},
            "positions":[{"source_id":"97328d7f-41ff-4f92-968c-000000000002","epoch":"1","partition":0,"min_offset":"1"}],
        });
        let old: Requirements = serde_json::from_value(document.clone()).unwrap();
        assert!(old.watermarks.is_none());
        assert!(valid_shape(
            &old.format_version,
            old.positions.len(),
            false,
            false
        ));
        document["watermarks"] = json!([]);
        let extended: Requirements = serde_json::from_value(document.clone()).unwrap();
        assert!(!valid_shape(
            &extended.format_version,
            extended.positions.len(),
            true,
            false,
        ));
        document["watermarks"] = json!(null);
        assert!(serde_json::from_value::<Requirements>(document).is_err());
    }

    #[test]
    fn rolling_requirements_need_one_exact_signed_target_per_source() {
        let source = "97328d7f-41ff-4f92-968c-000000000001";
        let mut input = json!({"format_version":"3","instance_id":"97328d7f-41ff-4f92-968c-000000000002",
        "lineage":{"kind":"original"},"positions":[],"rolling_clocks":[{
            "source_id":source,"epoch":"1",
            "min_rolling_time":{"type":"timestamp_utc","value":i64::MIN.to_string()},
        }]});
        let parse = |value: &serde_json::Value| parse_requirements(&value.to_string().into_bytes());
        assert!(parse(&input).unwrap().includes_rolling_clocks());
        input["rolling_clocks"][0]["min_rolling_time"]["value"] = json!(i64::MAX.to_string());
        assert!(parse(&input).is_ok());
        let target = input["rolling_clocks"][0].clone();
        for clocks in [
            json!(null),
            json!([]),
            json!([target, target]),
            json!([{"source_id":source,"epoch":"0","min_rolling_time":{"type":"timestamp_utc","value":"0"}}]),
        ] {
            let mut invalid = input.clone();
            invalid["rolling_clocks"] = clocks;
            assert_eq!(parse(&invalid).err().unwrap().code, "SOURCE_WAIT_INPUT");
        }
        for value in [
            json!(null),
            json!("-0"),
            json!("9223372036854775808"),
            json!(1),
        ] {
            let mut invalid = input.clone();
            invalid["rolling_clocks"][0]["min_rolling_time"]["value"] = value;
            assert_eq!(parse(&invalid).err().unwrap().code, "SOURCE_WAIT_INPUT");
        }
        input["format_version"] = json!("2");
        input["watermarks"] = json!([{"source_id":source,"epoch":"1","min_watermark":{"type":"timestamp_utc","value":"0"}}]);
        assert_eq!(parse(&input).err().unwrap().code, "SOURCE_WAIT_INPUT");
    }
}
