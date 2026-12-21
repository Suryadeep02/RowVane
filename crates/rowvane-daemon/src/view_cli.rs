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

mod files;
mod prepare;
mod preview;
pub(crate) use files::export_saved_sql;
pub(crate) use prepare::{PrepareView, prepare};
pub(crate) use preview::preview;

#[derive(Deserialize)]
struct Status {
    api_major: u16,
    instance_id: Id,
    published_commit: DecimalU64,
    run_id: Option<Id>,
    #[serde(default)]
    capabilities: Vec<String>,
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
    pub(crate) fn discovered_commit(&self) -> Option<DecimalU64> {
        self.discovered_at.map(|(commit, _)| commit)
    }

    pub(crate) fn discovered_generation(&self) -> Option<DecimalU64> {
        self.discovered_at.map(|(_, generation)| generation)
    }

    pub(crate) fn includes(&self, commit: DecimalU64, generation: DecimalU64) -> bool {
        self.discovered_at
            .is_none_or(|(cut, discovered_generation)| {
                (commit == cut && generation == discovered_generation)
                    || (commit > cut && generation >= discovered_generation)
            })
    }
}

impl Selector {
    fn select<'a, V: 'a>(
        &self,
        views: impl Iterator<Item = &'a V>,
        metadata: impl Fn(&V) -> &View,
    ) -> Result<&'a V> {
        let mut matches = views.filter(|entry| {
            let view = metadata(entry);
            match self {
                Self::Id(id) => &view.view_id == id,
                Self::Name(name) => &view.name == name,
            }
        });
        let view = matches.next().ok_or_else(|| match self {
            Self::Id(_) => Error::new("UNKNOWN_VIEW", "no view has that ID"),
            Self::Name(_) => Error::new(
                "VIEW_NAME_NOT_FOUND",
                "no view has that exact name; use list-views to see available names",
            ),
        })?;
        if matches.next().is_some() {
            return Err(incompatible());
        }
        Ok(view)
    }

    pub(crate) async fn resolve(
        &self,
        client: &Client,
        instance: &Id,
        commit: DecimalU64,
        expected: Option<DecimalU64>,
    ) -> Result<SelectedView> {
        if let Self::Id(id) = self
            && expected.is_none()
        {
            return Ok(SelectedView {
                id: id.clone(),
                discovered_at: None,
            });
        }
        self.resolve_exact(client, instance, commit, expected).await
    }

    pub(crate) async fn resolve_exact(
        &self,
        client: &Client,
        instance: &Id,
        commit: DecimalU64,
        expected: Option<DecimalU64>,
    ) -> Result<SelectedView> {
        let catalog = read_inventory(client, instance, commit).await?;
        let view = self.select(catalog.views.iter(), |view| view)?;
        check_expected_generation(expected, view.generation)?;
        Ok(SelectedView {
            id: view.view_id.clone(),
            discovered_at: Some((catalog.published_commit, view.generation)),
        })
    }
}

pub(crate) fn check_expected_generation(
    expected: Option<DecimalU64>,
    actual: DecimalU64,
) -> Result<()> {
    if expected.is_some_and(|expected| actual != expected) {
        return Err(Error::new(
            "VIEW_GENERATION_CHANGED",
            "the saved view generation differs from the requested generation",
        ));
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
pub(crate) struct ViewInventory<V = View> {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    views: Vec<V>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct View {
    view_id: Id,
    name: Identifier,
    generation: DecimalU64,
}

impl<V> ViewInventory<V> {
    fn check(
        &self,
        instance: &Id,
        minimum: DecimalU64,
        metadata: impl Fn(&V) -> &View,
    ) -> Result<()> {
        if &self.instance_id != instance
            || self.published_commit < minimum
            || self.views.iter().any(|entry| {
                let generation = metadata(entry).generation;
                generation.get() == 0 || generation > self.published_commit
            })
        {
            return Err(incompatible());
        }
        Ok(())
    }
}

async fn read_inventory(
    client: &Client,
    instance: &Id,
    minimum: DecimalU64,
) -> Result<ViewInventory> {
    let catalog: ViewInventory = client.checked_catalog().await?;
    catalog.check(instance, minimum, |view| view)?;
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
    let sql = read_query_sql(path)?;
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1 {
        return Err(validation_mismatch());
    }
    validate_checked(&client, &sql, &status.instance_id, status.published_commit).await
}

async fn validate_checked(
    client: &Client,
    sql: &str,
    instance: &Id,
    minimum: DecimalU64,
) -> Result<QueryValidation> {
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
    let reply: ValidationReply = client.validate_query(sql).await?;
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
    if &reply.instance_id != instance
        || reply.published_commit < minimum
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
        return Err(validation_mismatch());
    }
    Ok(QueryValidation {
        instance_id: reply.instance_id,
        run_id: reply.run_id,
        published_commit: reply.published_commit,
        output_schema: plan.output_schema,
        build_preview,
    })
}

fn validation_mismatch() -> Error {
    Error::new(
        "QUERY_VALIDATION_MISMATCH",
        "the daemon returned inconsistent query validation at this workspace cut",
    )
}

fn incompatible() -> Error {
    Error::new(
        "VIEW_CATALOG_MISMATCH",
        "the daemon returned an inconsistent view catalog",
    )
}
