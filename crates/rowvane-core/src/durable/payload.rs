use super::{
    DecimalU64, Id, ProducerSlotKey, ProducerSlotPayload, RollingClockPayload,
    SchemaMigrationPayload, SourceBatchPayload, SourceControlPayload, SourceRegistrationPayload,
    ViewLifecyclePayload,
};
use crate::{DataType, Identifier, Row, Value, database::Mutation, journal::RecordKind};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;
pub(super) const DECIMAL_CATALOG_VERSION: &str = "4";
pub(super) const TIMESTAMP_CATALOG_VERSION: &str = "5";
pub(super) const WINDOW_CATALOG_VERSION: &str = "7";
pub(super) fn required_option<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::<T>::deserialize(deserializer)
}
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct StoredColumn {
    pub column_id: Id,
    pub name: Identifier,
    #[serde(rename = "type")]
    pub data_type: DataType,
    pub nullable: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TableDefinition {
    pub name: Identifier,
    pub primary_key_column_id: Id,
    pub columns: Vec<StoredColumn>,
}
impl TableDefinition {
    pub(super) fn catalog_version(&self) -> &'static str {
        if self
            .columns
            .iter()
            .any(|column| column.data_type == DataType::TimestampUtc)
        {
            TIMESTAMP_CATALOG_VERSION
        } else if self
            .columns
            .iter()
            .any(|column| matches!(column.data_type, DataType::Decimal(_)))
        {
            DECIMAL_CATALOG_VERSION
        } else {
            "1"
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ResultColumn {
    pub name: Identifier,
    #[serde(rename = "type")]
    pub data_type: DataType,
    pub nullable: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ViewDefinition {
    pub name: Identifier,
    pub sql: String,
    pub bound_table_ids: Vec<Id>,
    pub output_schema: Vec<ResultColumn>,
    pub plan_semantic_version: String,
}
impl ViewDefinition {
    pub(super) fn catalog_version(&self, legacy: &'static str) -> &'static str {
        match self.plan_semantic_version.as_str() {
            "4" => DECIMAL_CATALOG_VERSION,
            "5" => TIMESTAMP_CATALOG_VERSION,
            "7" => WINDOW_CATALOG_VERSION,
            "9" => super::rolling_clock::VERSION,
            _ => legacy,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(untagged)]
pub enum CatalogDefinition {
    Table(TableDefinition),
    View(ViewDefinition),
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum CatalogOperation {
    CreateTable,
    RegisterView,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogPayload {
    pub payload_version: String,
    pub semantic_version: String,
    pub operation: CatalogOperation,
    pub catalog_id: Id,
    pub definition: CatalogDefinition,
    pub receipt: CommitReceipt,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitReceipt {
    pub commit: DecimalU64,
}
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RegistrationDefinition {
    pub label: String,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistrationReceipt {
    pub registration_commit: DecimalU64,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerPayload {
    pub payload_version: String,
    pub semantic_version: String,
    pub producer_id: Id,
    pub definition: RegistrationDefinition,
    pub receipt: RegistrationReceipt,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    #[serde(deserialize_with = "required_option")]
    pub expected_commit: Option<DecimalU64>,
    pub operations: Vec<Mutation>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub schema_versions: BTreeMap<Id, DecimalU64>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Change {
    pub table_id: Id,
    pub key: Value,
    #[serde(deserialize_with = "required_option")]
    pub before: Option<Row>,
    #[serde(deserialize_with = "required_option")]
    pub after: Option<Row>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StableReceipt {
    pub commit: DecimalU64,
    pub operation_count: DecimalU64,
    pub changed_key_count: DecimalU64,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataPayload {
    pub payload_version: String,
    pub semantic_version: String,
    pub producer_id: Id,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<ProducerSlotKey>,
    pub sequence: DecimalU64,
    pub request: Request,
    pub request_sha256: String,
    pub changes: Vec<Change>,
    pub receipt: StableReceipt,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Transition {
    Catalog(CatalogPayload),
    DataBatch(DataPayload),
    ProducerRegistration(ProducerPayload),
    ProducerSlot(Box<ProducerSlotPayload>),
    ViewLifecycle(Box<ViewLifecyclePayload>),
    SourceRegistration(Box<SourceRegistrationPayload>),
    SourceBatch(Box<SourceBatchPayload>),
    SourceControl(Box<SourceControlPayload>),
    RollingClock(Box<RollingClockPayload>),
    SchemaMigration(Box<SchemaMigrationPayload>),
}
impl Transition {
    pub(crate) fn view_definition(&self) -> Option<&ViewDefinition> {
        match self {
            Self::Catalog(CatalogPayload {
                definition: CatalogDefinition::View(view),
                ..
            }) => Some(view),
            Self::ViewLifecycle(payload) => Some(&payload.definition),
            _ => None,
        }
    }

    pub fn kind(&self) -> RecordKind {
        match self {
            Self::Catalog(_)
            | Self::ViewLifecycle(_)
            | Self::SourceRegistration(_)
            | Self::SchemaMigration(_) => RecordKind::Catalog,
            Self::DataBatch(_)
            | Self::SourceBatch(_)
            | Self::SourceControl(_)
            | Self::RollingClock(_) => RecordKind::DataBatch,
            Self::ProducerRegistration(_) | Self::ProducerSlot(_) => {
                RecordKind::ProducerRegistration
            }
        }
    }
    pub fn commit(&self) -> u64 {
        match self {
            Self::Catalog(p) => p.receipt.commit.get(),
            Self::DataBatch(p) => p.receipt.commit.get(),
            Self::ProducerRegistration(p) => p.receipt.registration_commit.get(),
            Self::ProducerSlot(p) => p.receipt.commit.get(),
            Self::ViewLifecycle(p) => p.receipt.commit.get(),
            Self::SourceRegistration(p) => p.receipt.commit.get(),
            Self::SourceBatch(p) => p.receipt.commit.get(),
            Self::SourceControl(p) => p.receipt.commit.get(),
            Self::RollingClock(p) => p.receipt.commit.get(),
            Self::SchemaMigration(p) => p.receipt.commit.get(),
        }
    }
}
