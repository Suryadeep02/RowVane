use super::ProgressState;
use crate::catalog_apply::SourceInventory;
use rowvane_core::{
    Error, Result, Value,
    durable::{DecimalU64, Id, MAX_SOURCES},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(try_from = "Value", into = "Value")]
pub(super) struct Watermark(pub(super) i64);

impl TryFrom<Value> for Watermark {
    type Error = &'static str;

    fn try_from(value: Value) -> std::result::Result<Self, Self::Error> {
        match value {
            Value::TimestampUtc(Some(micros)) => Ok(Self(micros)),
            _ => Err("expected a non-null typed UTC watermark"),
        }
    }
}

impl From<Watermark> for Value {
    fn from(watermark: Watermark) -> Self {
        Self::TimestampUtc(Some(watermark.0))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Requirement {
    pub(super) source_id: Id,
    epoch: DecimalU64,
    min_watermark: Watermark,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Progress {
    source_id: Id,
    table_id: Id,
    epoch: DecimalU64,
    min_watermark: Watermark,
    observed_watermark: Option<Watermark>,
    source_complete: bool,
}

pub(super) fn valid_requirements(entries: &[Requirement]) -> bool {
    valid_sources(entries.iter().map(|item| (&item.source_id, item.epoch)))
}

pub(super) fn valid_proof(entries: &[Progress]) -> bool {
    valid_sources(entries.iter().map(|item| (&item.source_id, item.epoch)))
        && entries.iter().all(Progress::reached)
}

pub(super) fn valid_sources<'a>(entries: impl Iterator<Item = (&'a Id, DecimalU64)>) -> bool {
    let mut sources = BTreeSet::new();
    for (source, epoch) in entries {
        if epoch.get() == 0 || !sources.insert(source) {
            return false;
        }
    }
    (1..=MAX_SOURCES).contains(&sources.len())
}

pub(super) fn inspect(
    wanted: &[Requirement],
    inventory: &SourceInventory,
    checked_run: Option<&Id>,
    prior: Option<(&[Progress], DecimalU64)>,
) -> Result<Vec<Progress>> {
    inventory.check_clock_scope(checked_run)?;
    let (_, current_commit) = inventory.cut();
    let mut checked = Vec::with_capacity(wanted.len());
    for (index, desired) in wanted.iter().enumerate() {
        let (table_id, epoch, clock) = inventory.source_clock(&desired.source_id)?;
        let observed = clock.watermark.map(Watermark);
        if epoch != desired.epoch {
            return Err(Error::new(
                "SOURCE_WAIT_EPOCH_CHANGED",
                format!(
                    "source {} no longer uses the requested epoch",
                    desired.source_id.as_str()
                ),
            ));
        }
        if let Some((earlier, earlier_commit)) = prior {
            let record = &earlier[index];
            if table_id != &record.table_id
                || !record.matches_clock(observed, clock.complete, earlier_commit == current_commit)
            {
                return Err(Error::new(
                    "SOURCE_WAIT_REGRESSED",
                    "a checked source clock moved or regressed",
                ));
            }
        }
        let progress = Progress {
            source_id: desired.source_id.clone(),
            table_id: table_id.clone(),
            epoch,
            min_watermark: desired.min_watermark,
            observed_watermark: observed,
            source_complete: clock.complete,
        };
        checked.push(progress);
    }
    Ok(checked)
}

impl Progress {
    pub(super) fn state(&self) -> ProgressState {
        ProgressState::observed(self.reached(), self.source_complete)
    }

    pub(super) fn ended_error(&self) -> Option<Error> {
        (self.state() == ProgressState::EndedBelowThreshold).then(|| {
            Error::new(
                "SOURCE_WAIT_ENDED",
                format!(
                    "source {} ended below the requested watermark",
                    self.source_id.as_str()
                ),
            )
        })
    }

    pub(super) fn reached(&self) -> bool {
        self.observed_watermark
            .is_some_and(|observed| observed >= self.min_watermark)
    }

    fn matches_clock(&self, live: Option<Watermark>, complete: bool, same_cut: bool) -> bool {
        if same_cut || self.source_complete {
            self.observed_watermark == live && self.source_complete == complete
        } else {
            live >= self.observed_watermark
        }
    }

    pub(super) fn matches(&self, live: &SourceInventory, same_cut: bool) -> Result<bool> {
        let (table, epoch, clock) = live.source_clock(&self.source_id)?;
        Ok(table == &self.table_id
            && epoch == self.epoch
            && self.matches_clock(clock.watermark.map(Watermark), clock.complete, same_cut))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn typed_watermarks_preserve_signed_endpoints_and_reject_missing_numeric_or_noncanonical_values()
     {
        for micros in [i64::MIN, 0, i64::MAX] {
            let cell = json!({"type":"timestamp_utc","value":micros.to_string()});
            let watermark: Watermark = serde_json::from_value(cell.clone()).unwrap();
            assert_eq!(watermark.0, micros);
            assert_eq!(serde_json::to_value(watermark).unwrap(), cell);
        }
        for cell in [
            json!(null),
            json!({"type":"timestamp_utc","value":null}),
            json!({"type":"timestamp_utc","value":1}),
            json!({"type":"timestamp_utc","value":"-0"}),
            json!({"type":"timestamp_utc","value":"9223372036854775808"}),
            json!({"type":"int64","value":"1"}),
        ] {
            assert!(serde_json::from_value::<Watermark>(cell).is_err());
        }
    }

    #[test]
    fn clock_observations_require_every_source_and_agree_with_terminal_partition_states() {
        let source = "97328d7f-41ff-4f92-968c-000000000001";
        let table = "97328d7f-41ff-4f92-968c-000000000002";
        let run = Id::new("97328d7f-41ff-4f92-968c-000000000003").unwrap();
        let mut document = json!({
            "instance_id":"97328d7f-41ff-4f92-968c-000000000004","run_id":run,"published_commit":"5",
            "lineage":{"kind":"original"},
            "sources":[{"source_id":source,"table_id":table,"mode":"versioned","retention":"keep_rows",
                        "epoch":"1","schema_version":"1","partitions":[{"partition":0,"high_water":"0","partition_ended":true}]}],
            "clocks":[{"source_id":source,"clock":{"watermark":null,"complete":true}}],
        });
        let source = Id::new(source).unwrap();
        let valid: SourceInventory = serde_json::from_value(document.clone()).unwrap();
        valid.check_clocks(&run).unwrap();
        let (_, epoch, observed) = valid.source_clock(&source).unwrap();
        assert_eq!(epoch.get(), 1);
        assert_eq!(observed.watermark, None);
        assert!(observed.complete);
        let required: Requirement = serde_json::from_value(json!({
            "source_id":source,"epoch":"1",
            "min_watermark":{"type":"timestamp_utc","value":i64::MIN.to_string()},
        }))
        .unwrap();
        let checked = inspect(&[required], &valid, Some(&run), None).unwrap();
        assert!(!checked[0].reached());
        assert!(checked[0].state() == ProgressState::EndedBelowThreshold);
        assert_eq!(checked[0].ended_error().unwrap().code, "SOURCE_WAIT_ENDED");
        for (field, invalid) in [
            ("epoch", json!(null)),
            ("schema_version", json!(null)),
            ("schema_version", json!("0")),
        ] {
            let mut invalid_identity = document.clone();
            invalid_identity["sources"][0][field] = invalid;
            let invalid_identity: SourceInventory =
                serde_json::from_value(invalid_identity).unwrap();
            assert!(invalid_identity.check_clocks(&run).is_err());
        }
        let mut zero_cut = document.clone();
        zero_cut["published_commit"] = json!("0");
        let zero_cut: SourceInventory = serde_json::from_value(zero_cut).unwrap();
        assert!(zero_cut.check_clocks(&run).is_err());
        document["clocks"][0]["clock"]["complete"] = json!(false);
        let contradictory: SourceInventory = serde_json::from_value(document.clone()).unwrap();
        assert!(contradictory.check_clocks(&run).is_err());
        document["clocks"] = json!([]);
        let missing: SourceInventory = serde_json::from_value(document).unwrap();
        assert!(missing.check_clocks(&run).is_err());
    }
}
