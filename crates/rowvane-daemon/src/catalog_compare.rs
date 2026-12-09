use crate::catalog_apply::Manifest;
use rowvane_core::{
    Error, Result,
    durable::{Id, SourceDefinition, StoredColumn, TableDefinition, ViewDefinition},
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

#[derive(Serialize)]
struct Report<'a> {
    tables: Changes<'a, TableChange<'a>>,
    sources: Changes<'a, DefinitionChange<'a>>,
    views: Changes<'a, DefinitionChange<'a>>,
}

#[derive(Serialize)]
struct Changes<'a, T> {
    added: Vec<&'a Id>,
    removed: Vec<&'a Id>,
    changed: Vec<T>,
}

#[derive(Serialize)]
struct DefinitionChange<'a> {
    id: &'a Id,
    fields: Vec<&'static str>,
}

#[derive(Serialize)]
struct TableChange<'a> {
    #[serde(flatten)]
    definition: DefinitionChange<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    columns: Option<Changes<'a, DefinitionChange<'a>>>,
}

pub(crate) fn compare(before: &Path, after: &Path) -> Result<serde_json::Value> {
    let before = read_comparable(before)?;
    let after = read_comparable(after)?;
    let report = compare_manifests(&before, &after);
    serde_json::to_value(report)
        .map_err(|_| Error::new("CATALOG_COMPARE", "could not encode the catalog comparison"))
}

fn read_comparable(path: &Path) -> Result<Manifest> {
    let manifest = Manifest::read(path)?;
    for table in &manifest.tables {
        table.definition.schema()?;
    }
    for view in &manifest.views {
        ViewDefinition::validate_name(&view.name)?;
    }
    let mut names = BTreeSet::new();
    if manifest
        .tables
        .iter()
        .map(|table| &table.definition.name)
        .chain(manifest.views.iter().map(|view| &view.name))
        .any(|name| !names.insert(name))
    {
        return Err(Error::new(
            "CATALOG_MANIFEST",
            "table and view names must be unique in the manifest",
        ));
    }
    Ok(manifest)
}

fn compare_manifests<'a>(before: &'a Manifest, after: &'a Manifest) -> Report<'a> {
    Report {
        tables: compare_by_id(
            before
                .tables
                .iter()
                .map(|table| (&table.table_id, &table.definition)),
            after
                .tables
                .iter()
                .map(|table| (&table.table_id, &table.definition)),
            compare_table,
        ),
        sources: compare_by_id(
            before
                .sources
                .iter()
                .map(|source| (&source.source_id, &source.definition)),
            after
                .sources
                .iter()
                .map(|source| (&source.source_id, &source.definition)),
            compare_source,
        ),
        views: compare_by_id(
            before.views.iter().map(|view| (&view.view_id, view)),
            after.views.iter().map(|view| (&view.view_id, view)),
            |id, before, after| {
                changed_fields(
                    id,
                    [
                        ("name", before.name != after.name),
                        ("sql", before.sql != after.sql),
                    ],
                )
            },
        ),
    }
}

fn compare_by_id<'a, T: 'a, C>(
    before: impl Iterator<Item = (&'a Id, &'a T)>,
    after: impl Iterator<Item = (&'a Id, &'a T)>,
    compare: impl Fn(&'a Id, &'a T, &'a T) -> Option<C>,
) -> Changes<'a, C> {
    let before: BTreeMap<_, _> = before.collect();
    let after: BTreeMap<_, _> = after.collect();
    Changes {
        added: after
            .keys()
            .copied()
            .filter(|id| !before.contains_key(id))
            .collect(),
        removed: before
            .keys()
            .copied()
            .filter(|id| !after.contains_key(id))
            .collect(),
        changed: before
            .into_iter()
            .filter_map(|(id, previous)| compare(id, previous, after.get(id)?))
            .collect(),
    }
}

fn changed_fields<'a>(
    id: &'a Id,
    checks: impl IntoIterator<Item = (&'static str, bool)>,
) -> Option<DefinitionChange<'a>> {
    let fields: Vec<_> = checks
        .into_iter()
        .filter_map(|(name, changed)| changed.then_some(name))
        .collect();
    (!fields.is_empty()).then_some(DefinitionChange { id, fields })
}

fn compare_table<'a>(
    id: &'a Id,
    before: &'a TableDefinition,
    after: &'a TableDefinition,
) -> Option<TableChange<'a>> {
    let mut columns = None;
    let mut reordered = false;
    if before.columns != after.columns {
        let differences = compare_by_id(
            before
                .columns
                .iter()
                .map(|column| (&column.column_id, column)),
            after
                .columns
                .iter()
                .map(|column| (&column.column_id, column)),
            compare_column,
        );
        reordered = column_order_changed(&before.columns, &after.columns);
        if !differences.added.is_empty()
            || !differences.removed.is_empty()
            || !differences.changed.is_empty()
        {
            columns = Some(differences);
        }
    }
    let definition = changed_fields(
        id,
        [
            ("name", before.name != after.name),
            (
                "primary_key_column_id",
                before.primary_key_column_id != after.primary_key_column_id,
            ),
            ("column_order", reordered),
            ("columns", columns.is_some()),
        ],
    )?;
    Some(TableChange {
        definition,
        columns,
    })
}

fn column_order_changed(before: &[StoredColumn], after: &[StoredColumn]) -> bool {
    let before_order = before.iter().map(|column| &column.column_id);
    let after_order = after.iter().map(|column| &column.column_id);
    let before_set: BTreeSet<_> = before_order.clone().collect();
    let after_set: BTreeSet<_> = after_order.clone().collect();
    !before_order
        .filter(|id| after_set.contains(id))
        .eq(after_order.filter(|id| before_set.contains(id)))
}

fn compare_column<'a>(
    id: &'a Id,
    before: &StoredColumn,
    after: &StoredColumn,
) -> Option<DefinitionChange<'a>> {
    changed_fields(
        id,
        [
            ("name", before.name != after.name),
            ("type", before.data_type != after.data_type),
            ("nullable", before.nullable != after.nullable),
        ],
    )
}

fn compare_source<'a>(
    id: &'a Id,
    before: &SourceDefinition,
    after: &SourceDefinition,
) -> Option<DefinitionChange<'a>> {
    changed_fields(
        id,
        [
            ("table_id", before.table_id != after.table_id),
            ("partitions", before.partitions != after.partitions),
            ("mode", before.mode != after.mode),
            ("retention", before.retention != after.retention),
        ],
    )
}
