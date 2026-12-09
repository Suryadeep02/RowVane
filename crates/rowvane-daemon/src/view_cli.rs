use crate::{
    api::{QueryBuildPreview, query_candidate_rows},
    client_submit::{Client, input_bytes, open_private_directory, read_session},
};
use rowvane_core::{
    Column, Error, Identifier, Result,
    durable::{DecimalU64, Id},
    sql::{JoinKind, MAX_SQL_BYTES},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, path::Path};

mod preview;
pub(crate) use preview::preview;

#[derive(Deserialize)]
struct Status {
    api_major: u16,
    instance_id: Id,
    published_commit: DecimalU64,
}

pub(crate) enum Selector {
    Id(Id),
    Name(Identifier),
}

pub(crate) struct SelectedView {
    pub(crate) id: Id,
    discovered_at: Option<(DecimalU64, DecimalU64)>,
}

impl SelectedView {
    pub(crate) fn includes(&self, commit: DecimalU64, generation: DecimalU64) -> bool {
        self.discovered_at
            .is_none_or(|(cut, discovered_generation)| {
                (commit == cut && generation == discovered_generation)
                    || (commit > cut && generation >= discovered_generation)
            })
    }
}

impl Selector {
    pub(crate) async fn resolve(
        &self,
        client: &Client,
        instance: &Id,
        commit: DecimalU64,
    ) -> Result<SelectedView> {
        let name = match self {
            Self::Id(id) => {
                return Ok(SelectedView {
                    id: id.clone(),
                    discovered_at: None,
                });
            }
            Self::Name(name) => name,
        };
        let catalog = read_inventory(client, instance, commit).await?;
        let mut matches = catalog.views.into_iter().filter(|view| &view.name == name);
        let view = matches.next().ok_or_else(|| {
            Error::new(
                "VIEW_NAME_NOT_FOUND",
                "no view has that exact name; use list-views to see available names",
            )
        })?;
        if matches.next().is_some() {
            return Err(incompatible());
        }
        Ok(SelectedView {
            id: view.view_id,
            discovered_at: Some((catalog.published_commit, view.generation)),
        })
    }
}

#[derive(Deserialize, Serialize)]
pub(crate) struct ViewInventory {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    views: Vec<View>,
}

#[derive(Deserialize, Serialize)]
struct View {
    view_id: Id,
    name: Identifier,
    generation: DecimalU64,
}

async fn read_inventory(
    client: &Client,
    instance: &Id,
    minimum: DecimalU64,
) -> Result<ViewInventory> {
    let catalog: ViewInventory = client.checked_catalog().await?;
    if &catalog.instance_id != instance
        || catalog.published_commit < minimum
        || catalog
            .views
            .iter()
            .any(|view| view.generation.get() == 0 || view.generation > catalog.published_commit)
    {
        return Err(incompatible());
    }
    Ok(catalog)
}

pub(crate) async fn list(runtime_path: &Path) -> Result<ViewInventory> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1 {
        return Err(incompatible());
    }
    read_inventory(&client, &status.instance_id, status.published_commit).await
}

#[derive(Serialize)]
pub(crate) struct QueryValidation {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    output_schema: Vec<Column>,
    build_preview: QueryBuildPreview,
}

fn read_query_sql(path: &Path) -> Result<String> {
    let invalid = || {
        Error::new(
            "QUERY_INPUT",
            "provide a regular UTF-8 SQL file within the 32 KiB SQL limit",
        )
    };
    let bytes = input_bytes(path, MAX_SQL_BYTES).map_err(|_| invalid())?;
    String::from_utf8(bytes).map_err(|_| invalid())
}

pub(crate) async fn validate(runtime_path: &Path, path: &Path) -> Result<QueryValidation> {
    #[derive(Deserialize)]
    struct BoundInput {
        id: Id,
    }
    #[derive(Deserialize)]
    struct Join {
        kind: Option<JoinKind>,
    }
    #[derive(Deserialize)]
    struct Plan {
        inputs: Vec<BoundInput>,
        join: Option<Join>,
        output_schema: Vec<Column>,
    }
    #[derive(Deserialize)]
    struct ValidationReply {
        instance_id: Id,
        run_id: Id,
        published_commit: DecimalU64,
        plan: Plan,
        build_preview: QueryBuildPreview,
    }
    let sql = read_query_sql(path)?;
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    let incompatible = || {
        Error::new(
            "QUERY_VALIDATION_MISMATCH",
            "the daemon returned inconsistent query validation at this workspace cut",
        )
    };
    if status.api_major != 1 {
        return Err(incompatible());
    }
    let reply: ValidationReply = client.validate_query(&sql).await?;
    let plan = reply.plan;
    let input_count = if plan.join.is_some() { 2 } else { 1 };
    let left_join = plan
        .join
        .is_some_and(|join| join.kind == Some(JoinKind::Left));
    let build_preview = reply.build_preview;
    let names = plan
        .output_schema
        .iter()
        .map(|column| &column.name)
        .collect::<BTreeSet<_>>();
    if reply.instance_id != status.instance_id
        || reply.published_commit < status.published_commit
        || plan.inputs.len() != input_count
        || !plan
            .inputs
            .iter()
            .map(|input| &input.id)
            .eq(build_preview.inputs.iter().map(|input| &input.table_id))
        || build_preview.candidate_rows_upper_bound
            != query_candidate_rows(&build_preview.inputs, left_join)
        || names.is_empty()
        || names.len() != plan.output_schema.len()
    {
        return Err(incompatible());
    }
    Ok(QueryValidation {
        instance_id: reply.instance_id,
        run_id: reply.run_id,
        published_commit: reply.published_commit,
        output_schema: plan.output_schema,
        build_preview,
    })
}

fn incompatible() -> Error {
    Error::new(
        "VIEW_CATALOG_MISMATCH",
        "the daemon returned an inconsistent view catalog",
    )
}
