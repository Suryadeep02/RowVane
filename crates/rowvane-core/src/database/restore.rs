//! A private database under reconstruction; errors discard the whole builder.
use super::*;
use crate::{
    bag::Delta,
    durable::{CatalogDefinition, CatalogPayload, Id},
    operators::WorkBudget,
};
pub(crate) struct RestoreDatabase {
    database: Database,
    last_catalog_commit: u64,
}
impl RestoreDatabase {
    pub(crate) fn new(limits: Limits) -> Result<Self> {
        let database = Database::new(limits);
        database.check_memory()?;
        Ok(Self {
            database,
            last_catalog_commit: 0,
        })
    }
    pub(crate) fn estimated_bytes(&self) -> u64 {
        self.database.estimated_bytes()
    }
    pub(crate) fn catalog(&mut self, payload: &CatalogPayload, limits: &Limits) -> Result<()> {
        let commit = payload.receipt.commit.get();
        if commit == 0 || commit <= self.last_catalog_commit {
            return Err(Error::new(
                "CORRUPT_CHECKPOINT",
                "catalog creation commits are not strictly ordered",
            ));
        }
        // Only a private recovering database has sparse creation positions.
        // No fake data/producer submissions are used to fill the gaps.
        self.database.commit = commit - 1;
        let candidate = match &payload.definition {
            CatalogDefinition::Table(table) => self.database.prepare_table(
                payload.catalog_id.as_str(),
                table.name.clone(),
                table.schema()?,
                limits,
            )?,
            CatalogDefinition::View(view) => self.database.prepare_view(
                payload.catalog_id.as_str(),
                view.name.clone(),
                &view.sql,
                limits,
            )?,
        };
        self.database.publish_catalog(candidate)?;
        if let CatalogDefinition::View(view) = &payload.definition {
            let plan = self.database.view_plan(payload.catalog_id.as_str())?;
            if !plan
                .inputs
                .iter()
                .map(|input| input.id.as_str())
                .eq(view.bound_table_ids.iter().map(Id::as_str))
                || plan.output_schema.len() != view.output_schema.len()
                || !plan
                    .output_schema
                    .iter()
                    .zip(&view.output_schema)
                    .all(|(actual, stored)| {
                        actual.name == stored.name
                            && actual.data_type == stored.data_type
                            && actual.nullable == stored.nullable
                    })
            {
                return Err(Error::new(
                    "CORRUPT_CHECKPOINT",
                    "rebound view differs from stored semantics",
                ));
            }
        }
        self.last_catalog_commit = commit;
        Ok(())
    }
    pub(crate) fn row(&mut self, table_id: &Id, row: Row, limits: &Limits) -> Result<()> {
        let table = self
            .database
            .tables
            .get(table_id.as_str())
            .ok_or_else(|| Error::new("CORRUPT_CHECKPOINT", "row names an unknown table"))?;
        table.schema.validate(&row)?;
        let primary = &row[table.schema.primary_key()];
        if table.rows.contains_key(primary) {
            return Err(Error::new(
                "CORRUPT_CHECKPOINT",
                "duplicate checkpoint primary key",
            ));
        }
        let mut budget = WorkBudget::new(limits);
        budget.reserve_bytes(self.database.estimated_bytes())?;
        budget.reserve_bytes(
            crate::memory::row(&row)
                .saturating_add(crate::memory::value(primary))
                .saturating_add(256),
        )?;
        let key = primary.clone();
        let mut delta = Delta::default();
        budget.emit_clone(&mut delta, &row, 1)?;
        let mut deltas = BTreeMap::new();
        deltas.insert(table_id.as_str().to_owned(), delta);
        self.database
            .tables
            .get_mut(table_id.as_str())
            .expect("validated table")
            .rows
            .insert(key, row);
        for view in self.database.views.values_mut() {
            if view
                .plan
                .inputs
                .iter()
                .any(|input| input.id == table_id.as_str())
            {
                view.maintain(&deltas, &mut budget)?;
            }
        }
        self.database.check_memory()?;
        Ok(())
    }
    pub(crate) fn finish(mut self, cut: u64) -> Database {
        self.database.commit = cut;
        self.database.root = Arc::new(());
        self.database
    }
}
impl Database {
    pub(crate) fn checkpoint_views(&self) -> impl Iterator<Item = (&str, &[Column], &Relation)> {
        self.views.iter().map(|(id, view)| {
            (
                id.as_str(),
                view.plan.output_schema.as_slice(),
                &view.result,
            )
        })
    }
    pub(crate) fn checkpoint_tables(&self) -> impl Iterator<Item = (&str, &BTreeMap<Value, Row>)> {
        self.tables
            .iter()
            .map(|(id, table)| (id.as_str(), &table.rows))
    }
}
