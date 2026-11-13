use super::{codec::request_sha256, payload::*, wire::Id};
use crate::{Column, DataType, Error, Identifier, Result, Row, Schema, Value, database::Mutation};
use std::collections::BTreeSet;
fn invalid() -> Error {
    Error::new(
        "INVALID_DURABLE_PAYLOAD",
        "durable transition violates its v1 contract",
    )
}
fn name(name: &Identifier) -> Result<()> {
    if name.as_str().len() > 16_384 {
        return Err(invalid());
    }
    Ok(())
}
fn versions(payload: &str, semantic: &str) -> Result<()> {
    if payload != "1" {
        return Err(Error::new(
            "UNSUPPORTED_PAYLOAD_VERSION",
            "unsupported durable payload version",
        ));
    }
    if semantic != "1" {
        return Err(Error::new(
            "UNSUPPORTED_SEMANTICS",
            "unsupported durable semantic version",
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
impl TableDefinition {
    pub fn schema(&self) -> Result<Schema> {
        name(&self.name)?;
        let mut ids = BTreeSet::new();
        for column in &self.columns {
            name(&column.name)?;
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
    fn validate(&self) -> Result<()> {
        name(&self.name)?;
        if self.plan_semantic_version != "1" {
            return Err(Error::new(
                "UNSUPPORTED_SEMANTICS",
                "unsupported stored plan semantic version",
            ));
        }
        if self.sql.is_empty()
            || self.sql.len() > 32_768
            || self.bound_table_ids.is_empty()
            || self.bound_table_ids.len() > 2
            || self.output_schema.is_empty()
            || self.output_schema.len() > 2_000
        {
            return Err(invalid());
        }
        let mut ids = BTreeSet::new();
        for id in &self.bound_table_ids {
            if !ids.insert(id) {
                return Err(invalid());
            }
        }
        let mut names = BTreeSet::new();
        for column in &self.output_schema {
            name(&column.name)?;
            if !names.insert(&column.name) {
                return Err(invalid());
            }
        }
        Ok(())
    }
}
impl Transition {
    pub(super) fn validate(&self) -> Result<()> {
        if self.commit() == 0 {
            return Err(invalid());
        }
        match self {
            Self::Catalog(payload) => {
                versions(&payload.payload_version, &payload.semantic_version)?;
                match (&payload.operation, &payload.definition) {
                    (CatalogOperation::CreateTable, CatalogDefinition::Table(table)) => {
                        table.schema()?;
                    }
                    (CatalogOperation::RegisterView, CatalogDefinition::View(view)) => {
                        view.validate()?
                    }
                    _ => return Err(invalid()),
                }
            }
            Self::ProducerRegistration(payload) => {
                versions(&payload.payload_version, &payload.semantic_version)?;
                if payload.definition.label.is_empty()
                    || payload.definition.label.len() > 256
                    || payload.definition.label.contains('\0')
                {
                    return Err(invalid());
                }
            }
            Self::DataBatch(payload) => {
                versions(&payload.payload_version, &payload.semantic_version)?;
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
                let mut previous = None;
                for change in &payload.changes {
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
                if payload.request_sha256.len() != 64
                    || !payload
                        .request_sha256
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err(invalid());
                }
                if request_sha256(&payload.request)? != payload.request_sha256 {
                    return Err(Error::new(
                        "REQUEST_HASH_MISMATCH",
                        "durable request differs from its SHA256 fingerprint",
                    ));
                }
            }
        }
        Ok(())
    }
}
