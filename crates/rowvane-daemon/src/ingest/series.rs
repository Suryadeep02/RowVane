use super::{
    Manifest,
    progress::{Binding, Progress, different_plan},
    reconcile,
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[derive(Serialize)]
pub(crate) struct SeriesBoundary {
    pub(crate) segment: DecimalU64,
    pub(crate) previous_offset: DecimalU64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Segment {
    pub(super) number: DecimalU64,
    pub(super) previous_offset: DecimalU64,
    pub(super) manifest_sha256: String,
}

impl Segment {
    fn same_boundary(&self, other: &Self) -> bool {
        self.number == other.number && self.previous_offset == other.previous_offset
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Completed {
    segment: Segment,
    end_offset: DecimalU64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SeriesProgress {
    version: u8,
    completed: Option<Completed>,
    active: Option<Segment>,
    pub(super) cursor: Progress,
}

#[derive(Clone, Copy)]
pub(super) enum SegmentState {
    New,
    Active,
    Complete,
}

impl SeriesProgress {
    pub(super) fn has_completed(&self) -> bool {
        self.completed.is_some()
    }

    pub(super) fn new(binding: Binding) -> Self {
        Self {
            version: 2,
            completed: None,
            active: None,
            cursor: Progress::new(binding),
        }
    }

    pub(super) fn select(&mut self, binding: &Binding, segment: &Segment) -> Result<SegmentState> {
        let (last_segment, previous_offset) = self.boundary()?;
        let next_segment = last_segment.checked_add(1);
        self.cursor
            .binding
            .verify_workspace(&binding.instance_id, binding.write_epoch.as_ref())?;
        if &self.cursor.binding != binding {
            return Err(different_plan());
        }
        if let Some(active) = &self.active {
            return if active == segment {
                Ok(SegmentState::Active)
            } else if active.same_boundary(segment) {
                Err(different_plan())
            } else {
                Err(reconcile())
            };
        }
        if let Some(last) = self
            .completed
            .as_ref()
            .filter(|last| last.segment.same_boundary(segment))
        {
            return if &last.segment == segment {
                Ok(SegmentState::Complete)
            } else {
                Err(different_plan())
            };
        }
        if Some(segment.number.get()) != next_segment
            || segment.previous_offset.get() != previous_offset
        {
            return Err(reconcile());
        }
        self.active = Some(segment.clone());
        Ok(SegmentState::New)
    }

    fn boundary(&self) -> Result<(u64, u64)> {
        let (last_segment, previous_offset) = self.completed.as_ref().map_or((0, 0), |last| {
            (last.segment.number.get(), last.end_offset.get())
        });
        if self.version != 2
            || self.completed.as_ref().is_some_and(|last| {
                last.segment.number.get() == 0
                    || (last.segment.number.get() == 1 && last.segment.previous_offset.get() != 0)
                    || last.segment.previous_offset > last.end_offset
            })
            || self.cursor.high_water() < previous_offset
        {
            return Err(reconcile());
        }
        let valid = match &self.active {
            Some(active) => {
                Some(active.number.get()) == last_segment.checked_add(1)
                    && active.previous_offset.get() == previous_offset
            }
            None => self.cursor.high_water() == previous_offset && self.cursor.pending.is_none(),
        };
        if !valid {
            return Err(reconcile());
        }
        Ok((last_segment, previous_offset))
    }

    pub(super) fn inspection(&self) -> Result<Value> {
        let (last_segment, previous_offset) = self.boundary()?;
        Ok(json!({
            "completed_segment": (last_segment > 0).then(|| DecimalU64::new(last_segment)),
            "active_segment": self.active.as_ref().map(|segment| segment.number),
            "next_segment": if self.active.is_none() {
                last_segment.checked_add(1).map(DecimalU64::new)
            } else {
                None
            },
            "previous_offset": DecimalU64::new(previous_offset),
        }))
    }

    pub(super) fn next_prepared_boundary(&self) -> Result<SeriesBoundary> {
        let (last, offset) = self.boundary()?;
        if last == 0 || self.active.is_some() {
            return Err(Error::new(
                "IMPORT_SERIES_NOT_READY",
                "finish importing the current file with its original manifest before preparing the next segment",
            ));
        }
        let next = last.checked_add(1).ok_or_else(|| {
            Error::new(
                "IMPORT_SERIES_LIMIT",
                "the series has reached its last segment",
            )
        })?;
        Ok(SeriesBoundary {
            segment: DecimalU64::new(next),
            previous_offset: DecimalU64::new(offset),
        })
    }

    pub(super) fn finish(&mut self) -> Result<()> {
        if self.cursor.pending.is_some() {
            return Err(reconcile());
        }
        let segment = self.active.take().ok_or_else(reconcile)?;
        self.completed = Some(Completed {
            segment,
            end_offset: DecimalU64::new(self.cursor.high_water()),
        });
        Ok(())
    }
}

pub(super) fn binding(
    manifest: &Manifest,
    instance_id: Id,
    write_epoch: Option<Id>,
) -> Result<Binding> {
    let definition = json!({
        "format_version":"2",
        "source_id":manifest.source_id,
        "table_id":manifest.table_id,
        "epoch":manifest.epoch,
        "schema_version":manifest.schema_version,
        "partitions":manifest.partitions,
        "partition":manifest.partition,
        "mode":manifest.mode,
        "retention":manifest.retention.unwrap_or_default(),
        "primary_key_column_id":manifest.primary_key_column_id,
        "columns":manifest.columns,
    });
    let bytes = serde_json::to_vec(&definition).map_err(|_| reconcile())?;
    Ok(Binding {
        manifest_sha256: format!("{:x}", Sha256::digest(bytes)),
        instance_id,
        write_epoch,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::progress::{Confirmed, Position};
    use rowvane_core::durable::SourceReceipt;

    fn segment(number: u64, previous_offset: u64, manifest_sha256: &str) -> Segment {
        Segment {
            number: DecimalU64::new(number),
            previous_offset: DecimalU64::new(previous_offset),
            manifest_sha256: manifest_sha256.repeat(64),
        }
    }

    #[test]
    fn series_keeps_only_the_last_completed_segment_and_an_exact_active_segment() {
        let binding = Binding {
            manifest_sha256: "1".repeat(64),
            instance_id: Id::new("d21544b9-32e1-4422-aa01-000000000001").unwrap(),
            write_epoch: None,
        };
        let mut progress = SeriesProgress::new(binding.clone());
        let first = segment(1, 0, "a");
        let second = segment(2, 4, "b");
        assert!(progress.select(&binding, &second).is_err());
        assert!(matches!(
            progress.select(&binding, &first),
            Ok(SegmentState::New)
        ));
        assert!(matches!(
            progress.select(&binding, &first),
            Ok(SegmentState::Active)
        ));
        let mismatched = progress
            .select(&binding, &segment(1, 0, "c"))
            .err()
            .unwrap();
        assert!(mismatched.message.contains("different import plan"));
        progress.cursor.confirmed = Some(Confirmed {
            position: Position {
                offset: DecimalU64::new(4),
                next_byte: 50,
                next_line: 3,
                request_sha256: "d".repeat(64),
            },
            receipt: SourceReceipt {
                commit: DecimalU64::new(9),
                offset: DecimalU64::new(4),
                outcomes: vec![],
                changed_key_count: DecimalU64::new(0),
            },
        });
        progress.finish().unwrap();
        assert!(matches!(
            progress.select(&binding, &first),
            Ok(SegmentState::Complete)
        ));
        let mismatched = progress
            .select(&binding, &segment(1, 0, "c"))
            .err()
            .unwrap();
        assert!(mismatched.message.contains("different import plan"));
        assert!(progress.select(&binding, &segment(2, 3, "b")).is_err());
        assert!(matches!(
            progress.select(&binding, &second),
            Ok(SegmentState::New)
        ));
        assert!(progress.select(&binding, &first).is_err());
        progress.finish().unwrap();
        assert!(progress.select(&binding, &first).is_err());
        assert!(matches!(
            progress.select(&binding, &second),
            Ok(SegmentState::Complete)
        ));
        let persisted = serde_json::to_value(&progress).unwrap();
        assert_eq!(persisted["completed"]["segment"]["number"], "2");
        assert!(persisted["active"].is_null());
    }
}
