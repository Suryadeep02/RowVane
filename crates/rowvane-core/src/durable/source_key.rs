use super::{DecimalU64, DurableState, Id, SourceMode};
use crate::{DataType, Error, Result, Value};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceKeyState {
    Unseen,
    Live,
    Deleted,
    Retired,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceKeyRetirement {
    pub commit: DecimalU64,
    pub partition: u32,
    pub control_sequence: DecimalU64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SourceKeyInspection {
    pub source_id: Id,
    pub table_id: Id,
    pub epoch: DecimalU64,
    pub schema_version: DecimalU64,
    pub key_type: DataType,
    pub state: SourceKeyState,
    #[serde(deserialize_with = "super::payload::required_option")]
    pub revision: Option<DecimalU64>,
    #[serde(deserialize_with = "super::payload::required_option")]
    pub revision_schema_version: Option<DecimalU64>,
    #[serde(deserialize_with = "super::payload::required_option")]
    pub retirement: Option<SourceKeyRetirement>,
}

impl DurableState {
    /// Inspect the one retained version marker for an exact key without loading its row.
    pub fn inspect_source_key(&self, id: &Id, key: &Value) -> Result<SourceKeyInspection> {
        let source = self.get_source(id)?;
        let definition = &source.registration.definition;
        if definition.mode != SourceMode::Versioned {
            return Err(Error::new(
                "SOURCE_REVISIONS_UNAVAILABLE",
                "arrival-order sources do not retain per-key revisions",
            ));
        }
        let table_id = &definition.table_id;
        let schema = self.database().table_schema(table_id.as_str())?;
        let key_type = schema.columns()[schema.primary_key()].data_type;
        if key.is_null() || key.data_type() != key_type {
            return Err(Error::new(
                "SOURCE_KEY_TYPE",
                "use the source table's exact non-null primary key type",
            ));
        }
        key.validate()?;
        let marker = source.revisions.get(key);
        let retirement = marker
            .and_then(|record| record.retirement.as_deref())
            .map(|proof| SourceKeyRetirement {
                commit: proof.commit,
                partition: proof.partition,
                control_sequence: proof.sequence,
            });
        let state = match marker {
            None => SourceKeyState::Unseen,
            Some(_) if retirement.is_some() => SourceKeyState::Retired,
            Some(record) if record.deleted => SourceKeyState::Deleted,
            Some(_) => SourceKeyState::Live,
        };
        Ok(SourceKeyInspection {
            source_id: id.clone(),
            table_id: table_id.clone(),
            epoch: source.registration.epoch,
            schema_version: self.table_schema_version(table_id)?,
            key_type,
            state,
            revision: marker.map(|record| record.revision),
            revision_schema_version: marker.map(|record| DecimalU64::new(record.schema_version())),
            retirement,
        })
    }
}
