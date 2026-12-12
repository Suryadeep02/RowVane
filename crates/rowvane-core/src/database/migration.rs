use super::{CatalogReceipt, Database, PreparedCatalog, TableRows, View};
use crate::{Column, Error, Result, Schema, Value, limits::Limits, operators::WorkBudget, sql};
use std::sync::Arc;

impl Database {
    /// Borrow the effective read-only schema of a table at this database cut.
    pub fn table_schema(&self, id: &str) -> Result<&Schema> {
        self.tables
            .get(id)
            .map(|table| &table.schema)
            .ok_or_else(|| Error::new("UNKNOWN_TABLE", "table not found"))
    }

    pub fn table_schema_version(&self, id: &str) -> Result<u64> {
        self.tables
            .get(id)
            .map(|table| table.schema_version)
            .ok_or_else(|| Error::new("UNKNOWN_TABLE", "migration table not found"))
    }

    pub(crate) fn prepare_add_column(
        &self,
        id: &str,
        expected_version: u64,
        column: Column,
        default: Option<Value>,
        limits: &Limits,
    ) -> Result<PreparedCatalog> {
        self.prepare_add_column_mode(id, expected_version, column, default, limits, true)
    }

    pub(super) fn prepare_add_column_mode(
        &self,
        id: &str,
        expected_version: u64,
        column: Column,
        default: Option<Value>,
        limits: &Limits,
        rebuild_views: bool,
    ) -> Result<PreparedCatalog> {
        let table = self
            .tables
            .get(id)
            .ok_or_else(|| Error::new("UNKNOWN_TABLE", "migration table not found"))?;
        if expected_version != table.schema_version {
            return Err(Error::new(
                "SCHEMA_VERSION_STALE",
                "table schema version changed",
            ));
        }
        let version = table
            .schema_version
            .checked_add(1)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "table schema version exhausted"))?;
        let default = default.unwrap_or_else(|| Value::typed_null(column.data_type));
        default.validate()?;
        if default.data_type() != column.data_type || (default.is_null() && !column.nullable) {
            return Err(Error::new(
                "INVALID_COLUMN_DEFAULT",
                "default must match the column type and nullability",
            ));
        }

        let mut budget = self.catalog_budget(limits)?;
        budget.reserve_bytes(
            crate::memory::schema(&table.schema)
                .saturating_mul(2)
                .saturating_add(
                    crate::memory::columns(std::slice::from_ref(&column)).saturating_mul(2),
                ),
        )?;
        let mut columns = table.schema.columns().to_vec();
        columns.push(column);
        let schema = Schema::new(columns, table.schema.primary_key())?;
        let mut next = self.clone();
        let next_table = next.tables.get_mut(id).expect("cloned migration table");
        let mut widened = TableRows::default();
        for (key, row) in table.rows.iter() {
            budget.charge(schema.columns().len() as u64)?;
            budget.reserve_bytes(
                crate::memory::row(row)
                    .saturating_add(crate::memory::value(key))
                    .saturating_add(crate::memory::value(&default)),
            )?;
            let mut next_row = Vec::with_capacity(row.len() + 1);
            next_row.extend_from_slice(row);
            next_row.push(default.clone());
            schema.validate(&next_row)?;
            widened.build_insert(key.clone(), next_row, &mut budget)?;
        }
        next_table.rows = widened;
        next_table.schema = schema.clone();
        next_table.schema_version = version;
        next.catalog
            .tables
            .get_mut(&next_table.name)
            .expect("cloned catalog table")
            .schema = schema;

        budget.charge(self.views.len() as u64)?;
        for (view_id, old) in self.views.iter().filter(|(_, view)| {
            rebuild_views && view.plan.inputs.iter().any(|input| input.id == id)
        }) {
            let plan = old.rebind_schema(&next.catalog, &mut budget)?;
            let (key, mut view) = next
                .views
                .remove_entry(view_id)
                .expect("cloned dependent view");
            view.plan = plan;
            view.initialize_state(&mut budget)?;
            next.materialize_view(view_id, &mut view, &mut budget, None)?;
            next.views.insert(key, view);
        }
        if next.estimated_bytes() > limits.max_state_bytes {
            return Err(Error::new(
                "MEMORY_LIMIT",
                "migration state exceeds the configured estimate",
            ));
        }
        next.commit = self.next_commit()?;
        next.root = Arc::new(());
        let receipt = CatalogReceipt {
            id: id.into(),
            commit: next.commit,
        };
        Ok(PreparedCatalog {
            base_commit: self.commit,
            base_token: self.root.clone(),
            next,
            receipt,
            staged_bytes: budget.staged_bytes(),
            work_units: budget.used(),
        })
    }
}

impl View {
    pub(super) fn needs_schema_rebind(&self, catalog: &sql::Catalog) -> bool {
        self.plan
            .inputs
            .iter()
            .any(|input| catalog.tables[&input.name].schema != input.schema)
    }

    pub(super) fn rebind_schema(
        &self,
        catalog: &sql::Catalog,
        budget: &mut WorkBudget,
    ) -> Result<sql::Plan> {
        let plan = sql::bind(&self.sql, catalog)?;
        budget.charge((plan.outputs.len() + plan.group_by.len() + plan.inputs.len()) as u64)?;
        budget.reserve_bytes(crate::memory::plan(&plan))?;
        if plan.output_schema != self.plan.output_schema {
            return Err(Error::new(
                "MIGRATION_OUTPUT_CHANGED",
                "column addition would change an installed view's output schema",
            ));
        }
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        Column, DataType, Identifier, Schema, Value,
        database::{Batch, Database, Mutation},
        limits::Limits,
    };

    const FACTS: &str = "77660000-0000-4000-8000-000000000001";
    const LABELS: &str = "77660000-0000-4000-8000-000000000002";
    const TOTAL: &str = "77660000-0000-4000-8000-000000000003";

    fn name(value: &str) -> Identifier {
        Identifier::new(value, false).unwrap()
    }

    fn column(label: &str, data_type: DataType, nullable: bool) -> Column {
        Column {
            name: name(label),
            data_type,
            nullable,
        }
    }

    fn loaded() -> Database {
        let mut database = Database::new(Limits::default());
        let key = column("id", DataType::Int64, false);
        database
            .create_table(
                FACTS,
                name("facts"),
                Schema::new(
                    vec![key.clone(), column("amount", DataType::Int64, false)],
                    0,
                )
                .unwrap(),
            )
            .unwrap();
        database
            .create_table(LABELS, name("labels"), Schema::new(vec![key], 0).unwrap())
            .unwrap();
        database
            .register_view(
                TOTAL,
                name("totals"),
                "SELECT SUM(amount) AS total FROM facts JOIN labels ON facts.id = labels.id",
            )
            .unwrap();
        let operations = vec![
            Mutation::Insert {
                table_id: FACTS.into(),
                row: vec![Value::Int64(Some(1)), Value::Int64(Some(7))],
            },
            Mutation::Insert {
                table_id: LABELS.into(),
                row: vec![Value::Int64(Some(1))],
            },
        ];
        let staged = database
            .prepare(&Batch {
                expected_commit: None,
                operations,
            })
            .unwrap();
        database.publish(staged).unwrap();
        database
    }

    #[test]
    fn append_rebuilds_dependent_plans_in_one_cut_and_preserves_the_old_root() {
        let mut database = loaded();
        let old = database.clone();
        let limits = Limits::default();
        let add = database
            .prepare_add_column(
                FACTS,
                1,
                column("note", DataType::Text, true),
                None,
                &limits,
            )
            .unwrap();
        database.publish_catalog(add).unwrap();
        assert_eq!(database.commit(), old.commit() + 1);
        assert_eq!(database.table_schema_version(FACTS).unwrap(), 2);
        assert_eq!(old.table_schema_version(FACTS).unwrap(), 1);
        assert_eq!(
            old.table_rows(FACTS)
                .unwrap()
                .values()
                .next()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            database.table_rows(FACTS).unwrap().values().next().unwrap()[2],
            Value::Text(None)
        );
        assert_eq!(
            database.snapshot(TOTAL).unwrap().result,
            old.snapshot(TOTAL).unwrap().result
        );
        assert_eq!(database.snapshot(TOTAL).unwrap().generation, 1);
        assert_eq!(database.view_plan(TOTAL).unwrap().inputs[1].offset, 3);
        let add = database
            .prepare_add_column(
                FACTS,
                2,
                column("paid", DataType::Bool, false),
                Some(Value::Bool(Some(false))),
                &limits,
            )
            .unwrap();
        database.publish_catalog(add).unwrap();
        let row = database.table_rows(FACTS).unwrap().values().next().unwrap();
        assert_eq!(&row[2..], &[Value::Text(None), Value::Bool(Some(false))]);

        let staged = database
            .prepare(&Batch {
                expected_commit: None,
                operations: vec![Mutation::Upsert {
                    table_id: FACTS.into(),
                    row: vec![
                        Value::Int64(Some(1)),
                        Value::Int64(Some(9)),
                        Value::Text(None),
                        Value::Bool(Some(true)),
                    ],
                }],
            })
            .unwrap();
        database.publish(staged).unwrap();
        assert_eq!(
            database
                .snapshot(TOTAL)
                .unwrap()
                .result
                .rows()
                .keys()
                .next()
                .unwrap(),
            &[Value::Int128(Some(9))]
        );
        assert_eq!(
            old.snapshot(TOTAL)
                .unwrap()
                .result
                .rows()
                .keys()
                .next()
                .unwrap(),
            &[Value::Int128(Some(7))]
        );
    }

    #[test]
    fn stale_defaults_rebinds_and_resource_refusals_do_not_change_the_catalog() {
        let database = loaded();
        let commit = database.commit();
        let snapshot = database.snapshot(TOTAL).unwrap();
        let limits = Limits::default();
        let append = |id, version, column, default, limit: &Limits| {
            database
                .prepare_add_column(id, version, column, default, limit)
                .err()
                .unwrap()
                .code
        };
        assert_eq!(
            append(
                FACTS,
                2,
                column("extra", DataType::Int64, true),
                None,
                &limits
            ),
            "SCHEMA_VERSION_STALE"
        );
        assert_eq!(
            append(
                FACTS,
                1,
                column("extra", DataType::Int64, false),
                None,
                &limits
            ),
            "INVALID_COLUMN_DEFAULT"
        );
        assert_eq!(
            append(
                FACTS,
                1,
                column("extra", DataType::Int64, true),
                Some(Value::Text(Some("1".into()))),
                &limits
            ),
            "INVALID_COLUMN_DEFAULT"
        );
        assert_eq!(
            append(
                LABELS,
                1,
                column("amount", DataType::Int64, true),
                None,
                &limits
            ),
            "AMBIGUOUS_COLUMN"
        );
        let constrained = Limits {
            max_staged_bytes: 64,
            ..limits
        };
        assert_eq!(
            append(
                FACTS,
                1,
                column("extra", DataType::Int64, true),
                None,
                &constrained
            ),
            "MEMORY_LIMIT"
        );
        assert_eq!(database.commit(), commit);
        assert_eq!(database.snapshot(TOTAL).unwrap(), snapshot);
        assert_eq!(database.table_schema_version(FACTS).unwrap(), 1);
    }
}
