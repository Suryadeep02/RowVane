use super::{
    EngineAccess, Envelope, PublishedRead, ReadCut, Reply, decode, encode_reply_bounded,
    published_reply,
};
use crate::{
    catalog_apply::TableSelector,
    client_submit::{Client, open_private_directory, read_session, same_live_session},
    transport::BODY_LIMIT,
    view_cli,
};
use rowvane_core::{
    Error, Identifier, Result,
    durable::{
        CatalogDefinition, CatalogOperation, DecimalU64, DurableState, Id, SourceDefinition,
        SourceMode, TableDefinition, Transition, ViewDefinition,
    },
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, path::Path};

pub(crate) const ROUTE: &str = "/api/v1/catalog/dependencies";
pub(crate) const CAPABILITY: &str = "catalog_dependencies";

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Target {
    Table { selector: Selector },
    View { selector: Selector },
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "by", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Selector {
    Id { id: Id },
    Name { name: Identifier },
}

impl Selector {
    fn matches(&self, found: &Id, label: &Identifier) -> bool {
        match self {
            Self::Id { id } => id == found,
            Self::Name { name } => name == label,
        }
    }
}

impl From<TableSelector> for Target {
    fn from(selection: TableSelector) -> Self {
        Self::Table {
            selector: match selection {
                TableSelector::Id(id) => Selector::Id { id },
                TableSelector::Name(name) => Selector::Name { name },
            },
        }
    }
}

impl From<view_cli::Selector> for Target {
    fn from(selection: view_cli::Selector) -> Self {
        Self::View {
            selector: match selection {
                view_cli::Selector::Id(id) => Selector::Id { id },
                view_cli::Selector::Name(name) => Selector::Name { name },
            },
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Request {
    expected: ReadCut,
    target: Target,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Details {
    Table { table: Table, views: Vec<View> },
    View { view: View, tables: Vec<Table> },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Table {
    table_id: Id,
    name: Identifier,
    schema_version: DecimalU64,
    #[serde(deserialize_with = "source_owner")]
    source: Option<Source>,
}

fn source_owner<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Source>, D::Error> {
    Option::deserialize(deserializer)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Source {
    source_id: Id,
    mode: SourceMode,
    partitions: u32,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct View {
    view_id: Id,
    name: Identifier,
    generation: DecimalU64,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Report {
    #[serde(flatten)]
    cut: ReadCut,
    #[serde(skip_serializing)]
    request_id: DecimalU64,
    #[serde(flatten)]
    details: Details,
}

impl Table {
    fn capture(state: &DurableState, table_id: &Id, name: &Identifier) -> Result<Self> {
        let source = state
            .source_for_table(table_id)
            .map(|(id, definition)| Source {
                source_id: id.clone(),
                mode: definition.mode,
                partitions: definition.partitions,
            });
        Ok(Self {
            table_id: table_id.clone(),
            name: name.clone(),
            schema_version: state.table_schema_version(table_id)?,
            source,
        })
    }

    fn valid(&self, cut: DecimalU64) -> bool {
        self.schema_version.get() > 0
            && self.schema_version <= cut
            && TableDefinition::validate_name(&self.name).is_ok()
            && self.source.as_ref().is_none_or(|source| {
                SourceDefinition {
                    table_id: self.table_id.clone(),
                    mode: source.mode,
                    partitions: source.partitions,
                    retention: Default::default(),
                }
                .validate()
                .is_ok()
            })
    }
}

impl View {
    fn capture(view_id: &Id, name: &Identifier, generation: u64) -> Self {
        Self {
            view_id: view_id.clone(),
            name: name.clone(),
            generation: DecimalU64::new(generation),
        }
    }

    fn valid(&self, cut: DecimalU64) -> bool {
        self.generation.get() > 0
            && self.generation <= cut
            && ViewDefinition::validate_name(&self.name).is_ok()
    }
}

fn tables(state: &DurableState) -> impl Iterator<Item = (&Id, &Identifier)> {
    state
        .catalog_operations()
        .filter_map(|operation| match operation {
            Transition::Catalog(operation)
                if operation.operation == CatalogOperation::CreateTable =>
            {
                match &operation.definition {
                    CatalogDefinition::Table(table) => Some((&operation.catalog_id, &table.name)),
                    _ => None,
                }
            }
            _ => None,
        })
}

impl Target {
    fn observe(&self, state: &DurableState) -> Result<Details> {
        match self {
            Self::Table { selector } => {
                let (id, name) = tables(state)
                    .find(|(id, name)| selector.matches(id, name))
                    .ok_or_else(|| {
                        Error::new("TABLE_NOT_FOUND", "no table matches the selection")
                    })?;
                let mut views = Vec::new();
                let mut label_budget = BODY_LIMIT;
                for (view_id, view, generation) in state
                    .catalog_views()
                    .filter(|(_, view, _)| view.bound_table_ids.contains(id))
                {
                    // Bound owned labels and IDs before building the full wire document.
                    label_budget = label_budget
                        .checked_sub(view.name.as_str().len() + view_id.as_str().len())
                        .ok_or_else(|| {
                            Error::new(
                                "RESPONSE_LIMIT",
                                "the catalog dependency report exceeds the response limit",
                            )
                        })?;
                    views.push(View::capture(view_id, &view.name, generation));
                }
                Ok(Details::Table {
                    table: Table::capture(state, id, name)?,
                    views,
                })
            }
            Self::View { selector } => {
                let (id, definition, generation) = state
                    .catalog_views()
                    .find(|(id, view, _)| selector.matches(id, &view.name))
                    .ok_or_else(|| Error::new("VIEW_NOT_FOUND", "no view matches the selection"))?;
                let tables = definition
                    .bound_table_ids
                    .iter()
                    .map(|input| {
                        let (_, name) =
                            tables(state).find(|(id, _)| *id == input).ok_or_else(|| {
                                Error::new(
                                    "INVARIANT_VIOLATION",
                                    "saved view references an unknown table",
                                )
                            })?;
                        Table::capture(state, input, name)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Details::View {
                    view: View::capture(id, &definition.name, generation),
                    tables,
                })
            }
        }
    }
}

impl Report {
    fn valid(&self, target: &Target, expected: &ReadCut) -> bool {
        if self.cut != *expected || self.request_id.get() == 0 {
            return false;
        }
        let cut = self.cut.published_commit;
        match (&self.details, target) {
            (Details::Table { table, views }, Target::Table { selector }) => {
                let mut seen = BTreeSet::new();
                table.valid(cut)
                    && selector.matches(&table.table_id, &table.name)
                    && views
                        .iter()
                        .all(|view| view.valid(cut) && seen.insert(&view.view_id))
            }
            (Details::View { view, tables }, Target::View { selector }) => {
                let mut seen = BTreeSet::new();
                view.valid(cut)
                    && selector.matches(&view.view_id, &view.name)
                    && (1..=2).contains(&tables.len())
                    && tables
                        .iter()
                        .all(|table| table.valid(cut) && seen.insert(&table.table_id))
            }
            _ => false,
        }
    }
}

impl Request {
    fn check(&self, root: &PublishedRead, run: &str) -> Result<Details> {
        if !self.expected.matches(root, run) {
            return Err(Error::new(
                "CATALOG_DEPENDENCIES_CUT_CHANGED",
                "the catalog dependency cut changed",
            ));
        }
        self.target.observe(&root.state)
    }

    fn reply(&self, id: u64, details: Details) -> Reply {
        encode_reply_bounded(
            published_reply(
                &self.expected.instance_id,
                self.expected.published_commit.get(),
                self.expected.run_id.as_str(),
                id,
                details,
            ),
            BODY_LIMIT,
        )
    }
}

impl EngineAccess {
    pub(super) fn read_catalog_dependencies(&self, command: &Envelope) -> Result<Reply> {
        let request: Request = decode(&command.body)?;
        let details = {
            let published = self.published.read().expect("published read root");
            let (root, events) = published.as_ref().expect("initialized published read root");
            request.check(root, events.run_id())?
        };
        Ok(request.reply(command.id, details))
    }
}

impl PublishedRead {
    pub(super) fn catalog_dependencies(&self, run: &str, id: u64, body: &[u8]) -> Result<Reply> {
        let request: Request = decode(body)?;
        Ok(request.reply(id, request.check(self, run)?))
    }
}

#[derive(Deserialize)]
struct Status {
    #[serde(flatten)]
    cut: ReadCut,
    api_major: u16,
    capabilities: Vec<String>,
}

pub(crate) async fn describe(runtime_path: &Path, target: Target) -> Result<Report> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1 || !status.capabilities.iter().any(|name| name == CAPABILITY) {
        return Err(Error::new(
            "CATALOG_DEPENDENCIES_UNSUPPORTED",
            "the running daemon does not provide catalog dependency inspection",
        ));
    }
    let request = Request {
        expected: status.cut,
        target,
    };
    let report: Report = client
        .checked_post_bounded(ROUTE, &request, BODY_LIMIT)
        .await?;
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "CATALOG_DEPENDENCIES_CUT_CHANGED",
            "the live session changed during catalog dependency inspection",
        ));
    }
    if !report.valid(&request.target, &request.expected) {
        return Err(Error::new(
            "CLIENT_PROTOCOL",
            "invalid checked catalog dependencies",
        ));
    }
    Ok(report)
}
