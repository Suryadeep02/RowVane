use crate::{
    catalog_apply::{SourceInventory, SourceLineage},
    client_submit::{
        Client, check_runtime_path, input_bytes, open_private_directory, read_session_if_present,
        same_live_session,
    },
};
use rowvane_core::{
    Error, Result, canonical,
    durable::{DecimalU64, Id, MAX_SOURCES},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{collections::BTreeSet, path::Path, time::Duration};
use tokio::time::{Instant, sleep, timeout_at};

const VERSION: &str = "1";
const MAX_PARTITIONS: u32 = 32;
const MAX_POSITIONS: usize = MAX_SOURCES * MAX_PARTITIONS as usize;
const MAX_INPUT_BYTES: usize = 256 * 1024;
const RETRY: Duration = Duration::from_millis(100);
const INVENTORY: &str = "/api/v1/sources";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Requirements {
    format_version: String,
    instance_id: Id,
    lineage: SourceLineage,
    positions: Vec<Requirement>,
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
    lineage: SourceLineage,
    run_id: Id,
    published_commit: DecimalU64,
    positions: Vec<Progress>,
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
}

fn source_input() -> Error {
    Error::new(
        "SOURCE_WAIT_INPUT",
        "provide a version 1 file with distinct source partitions and typed offsets",
    )
}

fn proof_mismatch() -> Error {
    Error::new(
        "SOURCE_HANDOFF_MISMATCH",
        "the source proof does not match the live workspace and offsets",
    )
}

fn timed_out() -> Error {
    Error::new(
        "SOURCE_WAIT_TIMEOUT",
        "the required source offsets were not confirmed before the deadline",
    )
}

fn read<T: DeserializeOwned>(path: &Path, invalid: fn() -> Error) -> Result<T> {
    let bytes = input_bytes(path, MAX_INPUT_BYTES).map_err(|_| invalid())?;
    let json = std::str::from_utf8(&bytes)
        .ok()
        .and_then(|text| canonical::parse_json(text).ok());
    json.and_then(|value| serde_json::from_value(value).ok())
        .ok_or_else(invalid)
}

fn valid_keys<'a>(positions: impl Iterator<Item = (&'a Id, u32, DecimalU64)>) -> bool {
    let mut keys = BTreeSet::new();
    for (source, partition, epoch) in positions {
        if partition >= MAX_PARTITIONS || epoch.get() == 0 || !keys.insert((source, partition)) {
            return false;
        }
    }
    (1..=MAX_POSITIONS).contains(&keys.len())
}

pub(crate) async fn wait(
    runtime_path: &Path,
    input: &Path,
    duration: Duration,
) -> Result<SourceProof> {
    let requirements: Requirements = read(input, source_input)?;
    if requirements.format_version != VERSION
        || !requirements.lineage.valid()
        || !valid_keys(
            requirements
                .positions
                .iter()
                .map(|item| (&item.source_id, item.partition, item.epoch)),
        )
    {
        return Err(source_input());
    }
    let runtime = open_private_directory(runtime_path)?;
    let deadline = Instant::now()
        .checked_add(duration)
        .ok_or_else(source_input)?;
    let mut latest: Option<SourceProof> = None;
    timeout_at(deadline, async {
        loop {
            check_runtime_path(runtime_path, &runtime)?;
            if let Some(session) = read_session_if_present(&runtime)? {
                let client = Client::new(session)?;
                match client.checked_get_large::<SourceInventory>(INVENTORY).await {
                    Ok(inventory) => {
                        if same_live_session(runtime_path, &runtime, &client)? {
                            let checked =
                                inspect(&requirements, inventory, &client.run_id, latest.as_ref())?;
                            if checked
                                .positions
                                .iter()
                                .all(|item| item.high_water >= item.min_offset)
                            {
                                if Instant::now() >= deadline {
                                    return Err(timed_out());
                                }
                                return Ok(checked);
                            }
                            latest = Some(checked);
                        }
                    }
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
        return Err(Error::new(
            "SOURCE_WAIT_LINEAGE_CHANGED",
            "the source requirements do not match this workspace's write history",
        ));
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
                || (commit == old.published_commit && current.high_water != prior.high_water)
        }) {
            return Err(Error::new(
                "SOURCE_WAIT_REGRESSED",
                "a checked source position moved or regressed",
            ));
        }
        if current.partition_ended && current.high_water < desired.min_offset {
            return Err(Error::new(
                "SOURCE_WAIT_ENDED",
                format!(
                    "source {} partition {} ended below the requested offset",
                    desired.source_id.as_str(),
                    desired.partition,
                ),
            ));
        }
        positions.push(Progress {
            source_id: desired.source_id.clone(),
            table_id: table_id.clone(),
            epoch: current.epoch,
            partition: desired.partition,
            min_offset: desired.min_offset,
            high_water: current.high_water,
        });
    }
    Ok(SourceProof {
        format_version: VERSION.into(),
        instance_id: instance.clone(),
        lineage: requirements.lineage.clone(),
        run_id: run.clone(),
        published_commit: commit,
        positions,
    })
}

impl SourceProof {
    pub(crate) fn read(path: &Path) -> Result<Self> {
        let invalid = || {
            Error::new(
                "SOURCE_HANDOFF_INPUT",
                "provide the version 1 output from wait-source",
            )
        };
        let proof: Self = read(path, invalid)?;
        if proof.format_version != VERSION
            || !proof.lineage.valid()
            || !valid_keys(
                proof
                    .positions
                    .iter()
                    .map(|item| (&item.source_id, item.partition, item.epoch)),
            )
            || proof.positions.iter().any(|item| {
                item.high_water < item.min_offset || item.high_water > proof.published_commit
            })
        {
            return Err(invalid());
        }
        Ok(proof)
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
        let inventory: SourceInventory = client.checked_get_large(INVENTORY).await?;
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
        Ok(inventory_commit)
    }
}
