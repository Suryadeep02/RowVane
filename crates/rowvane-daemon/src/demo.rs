use crate::{events::host_executable_sha256, session};
use rowvane_core::{
    Column, Identifier, Schema,
    database::{Batch, Database, Mutation},
    durable::{Id, TableDefinition},
    limits::Limits,
    storage::{CommitOutcome, EngineStore, StoreOptions},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{ffi::OsStr, fs::DirBuilder, io, os::unix::fs::DirBuilderExt, path::Path};

const REVENUE: &str = include_str!("../../../fixtures/revenue.json");
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Deserialize)]
struct SampleTable {
    table_id: Id,
    definition: TableDefinition,
}

#[derive(Deserialize)]
struct Sample {
    tables: Vec<SampleTable>,
    view: SampleView,
    batches: Vec<SampleBatch>,
}

#[derive(Deserialize)]
struct SampleView {
    view_id: Id,
    name: Identifier,
    sql: String,
}

#[derive(Deserialize)]
struct SampleBatch {
    label: String,
    mutations: Vec<Mutation>,
}

fn fixture(name: &OsStr) -> Result<Sample> {
    if name != "revenue" {
        return Err("unknown sample; use revenue".into());
    }
    Ok(serde_json::from_str(REVENUE)?)
}

pub(crate) fn initialize(data: &Path, sample: &OsStr, options: StoreOptions) -> Result<Value> {
    let fixture = fixture(sample)?;
    DirBuilder::new()
        .mode(0o700)
        .create(data)
        .map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "DEMO_TARGET_EXISTS: select a fresh sample directory",
                )
            } else {
                error
            }
        })?;
    let id = Id::new(&session::random_id()?)?;
    let mut store = EngineStore::initialize(data, id, options)?;
    install_tables(&mut store, fixture.tables)?;
    Ok(json!({
        "sample":"revenue", "instance_id":store.instance_id(),
        "published_commit":store.published_commit().to_string(), "source_rows":"0",
    }))
}

pub(crate) fn install_revenue_tables(store: &mut EngineStore) -> rowvane_core::Result<()> {
    let fixture = fixture(OsStr::new("revenue")).map_err(|_| {
        rowvane_core::Error::new("DEMO_FIXTURE", "the bundled revenue sample is invalid")
    })?;
    install_tables(store, fixture.tables)
}

fn install_tables(store: &mut EngineStore, tables: Vec<SampleTable>) -> rowvane_core::Result<()> {
    for table in tables {
        match store.create_table(table.table_id, table.definition) {
            CommitOutcome::Committed(_) => {}
            CommitOutcome::Rejected(error) => return Err(error),
            CommitOutcome::Unknown(_) => {
                return Err(rowvane_core::Error::new(
                    "OUTCOME_UNKNOWN",
                    "recover and inspect the sample directory before continuing",
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn record_trace(sample: &OsStr) -> Result<Value> {
    let fixture = fixture(sample)?;
    let mut database = Database::new(Limits::default());
    let mut tables = Vec::with_capacity(fixture.tables.len());
    for SampleTable {
        table_id,
        definition,
    } in fixture.tables
    {
        let key = definition
            .columns
            .iter()
            .position(|column| column.column_id == definition.primary_key_column_id)
            .ok_or("the sample schema has no primary key")?;
        let columns = definition
            .columns
            .into_iter()
            .map(|column| Column {
                name: column.name,
                data_type: column.data_type,
                nullable: column.nullable,
            })
            .collect();
        tables.push(json!({"table_id":table_id,"name":definition.name}));
        database.create_table(
            table_id.as_str(),
            definition.name,
            Schema::new(columns, key)?,
        )?;
    }
    let view_id = fixture.view.view_id;
    database.register_view(view_id.as_str(), fixture.view.name, &fixture.view.sql)?;
    let mut steps = Vec::with_capacity(fixture.batches.len());
    for step in fixture.batches {
        let batch = Batch {
            expected_commit: Some(database.commit()),
            operations: step.mutations,
        };
        let (candidate, observation) = database.prepare_recorded(&batch)?;
        let receipt = database.publish(candidate)?;
        let snapshot = database.snapshot_ref(view_id.as_str())?;
        let rows: Vec<_> = snapshot
            .result
            .rows()
            .iter()
            .map(
                |(row, multiplicity)| json!({"values":row,"multiplicity":multiplicity.to_string()}),
            )
            .collect();
        steps.push(json!({
            "label":step.label,
            "commit":receipt.commit.to_string(),"work_units":receipt.work_units.to_string(),
            "observation":observation,"result_rows":rows,
        }));
    }
    Ok(json!({
        "schema":"1","scenario":"revenue","mode":"recorded_synthetic_memory",
        "fixture_sha256":format!("{:x}", Sha256::digest(REVENUE.as_bytes())),
        "daemon_sha256":host_executable_sha256(),
        "view_id":view_id,"view_generation":"1","tables":tables,"steps":steps,
    }))
}
