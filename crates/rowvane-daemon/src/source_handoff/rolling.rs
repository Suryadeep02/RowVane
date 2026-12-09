use super::{
    ProgressState,
    watermarks::{Watermark, valid_sources},
};
use crate::catalog_apply::SourceInventory;
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id, RollingClockPosition},
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Requirement {
    source_id: Id,
    epoch: DecimalU64,
    min_rolling_time: Watermark,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Progress {
    source_id: Id,
    table_id: Id,
    epoch: DecimalU64,
    min_rolling_time: Watermark,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    observed_clock: Option<RollingClockPosition>,
}

pub(super) fn valid_requirements(entries: &[Requirement]) -> bool {
    valid_sources(entries.iter().map(|item| (&item.source_id, item.epoch)))
}

pub(super) fn valid_proof(entries: &[Progress], commit: DecimalU64) -> bool {
    valid_sources(entries.iter().map(|item| (&item.source_id, item.epoch)))
        && entries.iter().all(|item| {
            item.reached()
                && item
                    .observed_clock
                    .as_ref()
                    .is_some_and(|clock| clock.valid_at(commit))
        })
}

pub(super) fn inspect(
    wanted: &[Requirement],
    inventory: &SourceInventory,
    run: Option<&Id>,
    prior: Option<(&[Progress], DecimalU64)>,
) -> Result<Vec<Progress>> {
    inventory.check_rolling_scope(run)?;
    let (_, current_commit) = inventory.cut();
    let mut checked = Vec::with_capacity(wanted.len());
    for (index, desired) in wanted.iter().enumerate() {
        let (table_id, epoch, observed_clock) =
            inventory.source_rolling_clock(&desired.source_id)?;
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
                || !continues(
                    record.observed_clock.as_ref(),
                    observed_clock,
                    earlier_commit == current_commit,
                )
            {
                return Err(Error::new(
                    "SOURCE_WAIT_REGRESSED",
                    "a checked rolling clock moved or regressed",
                ));
            }
        }
        checked.push(Progress {
            source_id: desired.source_id.clone(),
            table_id: table_id.clone(),
            epoch,
            min_rolling_time: desired.min_rolling_time,
            observed_clock: observed_clock.cloned(),
        });
    }
    Ok(checked)
}

impl Progress {
    pub(super) fn state(&self) -> ProgressState {
        ProgressState::observed(self.reached(), false)
    }

    pub(super) fn reached(&self) -> bool {
        self.observed_clock
            .as_ref()
            .and_then(RollingClockPosition::micros)
            .is_some_and(|observed| observed >= self.min_rolling_time.0)
    }

    pub(super) fn matches(&self, live: &SourceInventory, same_cut: bool) -> Result<bool> {
        let (table, epoch, clock) = live.source_rolling_clock(&self.source_id)?;
        Ok(table == &self.table_id
            && epoch == self.epoch
            && continues(self.observed_clock.as_ref(), clock, same_cut))
    }
}

fn continues(
    prior: Option<&RollingClockPosition>,
    live: Option<&RollingClockPosition>,
    same_cut: bool,
) -> bool {
    if same_cut {
        return live == prior;
    }
    match (prior, live) {
        (None, _) => true,
        (Some(prior), Some(live)) => {
            live == prior || (live.sequence > prior.sequence && live.micros() >= prior.micros())
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rowvane_core::Value;

    #[test]
    fn observations_preserve_time_and_sequence_independently() {
        let clock = |sequence, time| RollingClockPosition {
            sequence: DecimalU64::new(sequence),
            time: Value::TimestampUtc(Some(time)),
        };
        let old = clock(9_007_199_254_740_993, i64::MIN + 1);
        let same_time = clock(9_007_199_254_740_994, i64::MIN + 1);
        let later = clock(9_007_199_254_740_994, i64::MAX);
        assert!(continues(Some(&old), Some(&old), true));
        assert!(continues(None, None, true));
        assert!(!continues(None, Some(&old), true));
        assert!(!continues(Some(&old), Some(&same_time), true));
        assert!(continues(None, Some(&old), false));
        assert!(continues(Some(&old), Some(&later), false));
        assert!(continues(Some(&old), Some(&same_time), false));
        assert!(!continues(Some(&old), None, false));
        let rewound_time = clock(later.sequence.get(), i64::MIN);
        let rewound_sequence = clock(old.sequence.get() - 1, i64::MAX);
        let skipped_time = clock(old.sequence.get(), i64::MAX);
        for changed in [&rewound_time, &rewound_sequence, &skipped_time] {
            assert!(!continues(Some(&old), Some(changed), false));
        }
    }
}
