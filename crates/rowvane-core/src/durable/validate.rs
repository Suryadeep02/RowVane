use super::{
    SourceBatchPayload, SourceRegistrationPayload, ViewLifecyclePayload, ViewLifecycleRequest,
    codec::request_sha256, payload::*, producer, producer_slot, view_lifecycle, wire::Id,
};
use crate::{Column, DataType, Error, Identifier, Result, Row, Schema, Value, database::Mutation};
use std::collections::BTreeSet;
fn invalid() -> Error {
    Error::new(
        "INVALID_DURABLE_PAYLOAD",
        "durable transition violates its versioned contract",
    )
}
fn name(name: &Identifier) -> Result<()> {
    if name.as_str().len() > 16_384 {
        return Err(invalid());
    }
    Ok(())
}
pub(super) fn versions(payload: &str, semantic: &str, expected: &str) -> Result<()> {
    if payload != expected {
        return Err(Error::new(
            "UNSUPPORTED_PAYLOAD_VERSION",
            "unsupported durable payload version",
        ));
    }
    if semantic != expected {
        return Err(Error::new(
            "UNSUPPORTED_SEMANTICS",
            "unsupported durable semantic version",
        ));
    }
    Ok(())
}
pub(super) fn request_digest(
    recorded: &str,
    calculate: impl FnOnce() -> Result<String>,
) -> Result<()> {
    if recorded.len() != 64
        || !recorded
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(invalid());
    }
    if calculate()? != recorded {
        return Err(Error::new(
            "REQUEST_HASH_MISMATCH",
            "durable request differs from its SHA256 fingerprint",
        ));
    }
    Ok(())
}
fn row(row: &Row) -> Result<()> {
    if row.is_empty() {
        return Err(invalid());
    }
    for value in row {
        value.validate()?;
        if value.data_type() == DataType::Int128 {
            return Err(invalid());
        }
    }
    Ok(())
}
fn key(value: &Value) -> Result<()> {
    value.validate()?;
    if !matches!(value, Value::Int64(Some(_)) | Value::Text(Some(_))) {
        return Err(invalid());
    }
    Ok(())
}

fn changes(changes: &[Change]) -> Result<()> {
    let mut previous = None;
    for change in changes {
        key(&change.key)?;
        if change.before == change.after {
            return Err(invalid());
        }
        for image in [&change.before, &change.after].into_iter().flatten() {
            row(image)?;
        }
        if let (Some(before), Some(after)) = (&change.before, &change.after)
            && before.len() != after.len()
        {
            return Err(invalid());
        }
        let identity = (&change.table_id, &change.key);
        if previous.is_some_and(|previous| previous >= identity) {
            return Err(invalid());
        }
        previous = Some(identity);
    }
    Ok(())
}

impl SourceRegistrationPayload {
    pub(super) fn validate(&self) -> Result<()> {
        versions(
            &self.payload_version,
            &self.semantic_version,
            self.definition.version(),
        )?;
        if self.epoch.get() != 1 {
            return Err(invalid());
        }
        self.definition.validate()
    }
}

impl SourceBatchPayload {
    pub(super) fn validate(&self) -> Result<()> {
        versions(
            &self.payload_version,
            &self.semantic_version,
            self.request.payload_version(),
        )?;
        if self.request.epoch.get() == 0
            || self.request.schema_version() == 0
            || self.request.offset.get() == 0
            || self.receipt.offset != self.request.offset
            || self.receipt.outcomes.len() != self.request.events.len()
            || self.receipt.changed_key_count.get() != self.changes.len() as u64
            || self.changes.len() > self.request.events.len()
            || self.request.events.is_empty()
        {
            return Err(invalid());
        }
        for event in &self.request.events {
            match &event.change {
                super::SourceChange::Upsert { row: values } => row(values)?,
                super::SourceChange::Delete { key: value } => key(value)?,
            }
        }
        changes(&self.changes)?;
        request_digest(&self.request_sha256, || {
            super::codec::canonical_request_sha256(&self.request)
        })
    }
}
impl TableDefinition {
    /// Check a table or stored column name against the durable identifier limit.
    pub fn validate_name(identifier: &Identifier) -> Result<()> {
        name(identifier)
    }

    pub fn schema(&self) -> Result<Schema> {
        Self::validate_name(&self.name)?;
        let mut ids = BTreeSet::new();
        for column in &self.columns {
            Self::validate_name(&column.name)?;
            if !ids.insert(&column.column_id) {
                return Err(invalid());
            }
        }
        let primary_key = self
            .columns
            .iter()
            .position(|c| c.column_id == self.primary_key_column_id)
            .ok_or_else(invalid)?;
        Schema::new(
            self.columns
                .iter()
                .map(|c| Column {
                    name: c.name.clone(),
                    data_type: c.data_type,
                    nullable: c.nullable,
                })
                .collect(),
            primary_key,
        )
    }
}
impl ViewDefinition {
    /// Check a view name against the durable identifier limit.
    pub fn validate_name(identifier: &Identifier) -> Result<()> {
        name(identifier)
    }

    fn validate(&self) -> Result<()> {
        Self::validate_name(&self.name)?;
        if !matches!(
            self.plan_semantic_version.as_str(),
            "1" | "2" | "3" | "4" | "5" | "7" | "9"
        ) {
            return Err(Error::new(
                "UNSUPPORTED_SEMANTICS",
                "unsupported stored plan semantic version",
            ));
        }
        if self.sql.is_empty()
            || self.sql.len() > 32_768
            || self.bound_table_ids.is_empty()
            || self.bound_table_ids.len() > 2
        {
            return Err(invalid());
        }
        let mut ids = BTreeSet::new();
        for id in &self.bound_table_ids {
            if !ids.insert(id) {
                return Err(invalid());
            }
        }
        Self::validate_output_column_names(self.output_schema.iter().map(|column| &column.name))
    }

    /// Check the shape and names of a stored view's output columns.
    pub fn validate_output_column_names<'a>(
        columns: impl ExactSizeIterator<Item = &'a Identifier>,
    ) -> Result<()> {
        if !(1..=2_000).contains(&columns.len()) {
            return Err(invalid());
        }
        let mut names = BTreeSet::new();
        for column in columns {
            name(column)?;
            if !names.insert(column) {
                return Err(invalid());
            }
        }
        Ok(())
    }
}
impl ViewLifecyclePayload {
    fn validate(&self) -> Result<()> {
        versions(
            &self.payload_version,
            &self.semantic_version,
            self.definition.catalog_version(view_lifecycle::VERSION),
        )?;
        self.definition.validate()?;
        let (operation_id, view_id, sql, expected_commit, generation) = match &self.request {
            ViewLifecycleRequest::Build(request) if request.name == self.definition.name => (
                &request.operation_id,
                &request.view_id,
                &request.sql,
                request.expected_commit,
                Some(1),
            ),
            ViewLifecycleRequest::Replace(request) => (
                &request.operation_id,
                &request.view_id,
                &request.sql,
                request.expected_commit,
                request.expected_generation.get().checked_add(1),
            ),
            _ => return Err(invalid()),
        };
        if operation_id != &self.receipt.operation_id
            || view_id != &self.receipt.view_id
            || *sql != self.definition.sql
            || generation != Some(self.receipt.generation.get())
            || expected_commit
                .is_some_and(|cut| cut.get().checked_add(1) != Some(self.receipt.commit.get()))
        {
            return Err(invalid());
        }
        request_digest(&self.request_sha256, || self.request.fingerprint())
    }
}
impl Transition {
    pub(super) fn validate(&self) -> Result<()> {
        if self.commit() == 0 {
            return Err(invalid());
        }
        match self {
            Self::Catalog(payload) => match (&payload.operation, &payload.definition) {
                (CatalogOperation::CreateTable, CatalogDefinition::Table(table)) => {
                    versions(
                        &payload.payload_version,
                        &payload.semantic_version,
                        table.catalog_version(),
                    )?;
                    table.schema()?;
                }
                (CatalogOperation::RegisterView, CatalogDefinition::View(view)) => {
                    versions(
                        &payload.payload_version,
                        &payload.semantic_version,
                        view.catalog_version("1"),
                    )?;
                    view.validate()?
                }
                _ => return Err(invalid()),
            },
            Self::ProducerRegistration(payload) => {
                versions(&payload.payload_version, &payload.semantic_version, "1")?;
                producer::validate_registration(&payload.definition)?;
            }
            Self::ProducerSlot(payload) => {
                versions(
                    &payload.payload_version,
                    &payload.semantic_version,
                    producer_slot::VERSION,
                )?;
                payload.validate()?;
            }
            Self::SourceRegistration(payload) => payload.validate()?,
            Self::SourceBatch(payload) => payload.validate()?,
            Self::SourceControl(payload) => payload.validate()?,
            Self::RollingClock(payload) => payload.validate()?,
            Self::SchemaMigration(payload) => payload.validate()?,
            Self::DataBatch(payload) => {
                if let Some(slot) = payload.slot {
                    slot.validate()?;
                }
                let version = if !payload.request.schema_versions.is_empty() {
                    super::migration::VERSION
                } else if payload.slot.is_some() {
                    producer_slot::VERSION
                } else {
                    "1"
                };
                versions(&payload.payload_version, &payload.semantic_version, version)?;
                payload.request.validate_schema_version_shape()?;
                if payload.sequence.get() == 0 {
                    return Err(Error::new(
                        "INVALID_SEQUENCE",
                        "durable data sequence starts at one",
                    ));
                }
                if payload.receipt.operation_count.get() != payload.request.operations.len() as u64
                    || payload.receipt.changed_key_count.get() != payload.changes.len() as u64
                    || payload.changes.len() > payload.request.operations.len()
                    || payload
                        .request
                        .expected_commit
                        .is_some_and(|expected| expected.get() != payload.receipt.commit.get() - 1)
                {
                    return Err(invalid());
                }
                for operation in &payload.request.operations {
                    let table_id = match operation {
                        Mutation::Insert {
                            table_id,
                            row: values,
                        }
                        | Mutation::Upsert {
                            table_id,
                            row: values,
                        } => {
                            row(values)?;
                            table_id
                        }
                        Mutation::Delete {
                            table_id,
                            key: value,
                        } => {
                            key(value)?;
                            table_id
                        }
                    };
                    Id::new(table_id)?;
                }
                changes(&payload.changes)?;
                request_digest(&payload.request_sha256, || request_sha256(&payload.request))?;
            }
            Self::ViewLifecycle(payload) => payload.validate()?,
        }
        Ok(())
    }
}
