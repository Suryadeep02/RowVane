use super::*;
use crate::{
    bag::Delta,
    sql::{self, CatalogTable},
};

#[derive(Clone, Copy)]
enum ViewAdmission<'a> {
    Register,
    Build,
    Replace(&'a View),
}

fn valid_id(id: &str) -> Result<()> {
    let b = id.as_bytes();
    if b.len() != 36
        || !b.iter().enumerate().all(|(i, c)| {
            if [8, 13, 18, 23].contains(&i) {
                *c == b'-'
            } else {
                c.is_ascii_digit() || (*c >= b'a' && *c <= b'f')
            }
        })
        || b[14] != b'4'
        || !matches!(b[19], b'8' | b'9' | b'a' | b'b')
    {
        return Err(Error::new(
            "INVALID_ID",
            "expected canonical lowercase UUIDv4",
        ));
    }
    Ok(())
}

impl Database {
    pub(super) fn next_commit(&self) -> Result<u64> {
        self.commit
            .checked_add(1)
            .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "commit counter exhausted"))
    }
    fn name_exists(&self, name: &Identifier) -> bool {
        self.catalog.tables.contains_key(name) || self.views.values().any(|v| &v.name == name)
    }
    pub(crate) fn check_expected_commit(&self, expected: Option<u64>) -> Result<()> {
        if expected.is_some_and(|commit| commit != self.commit) {
            return Err(Error::new(
                "CONFLICT",
                "expected commit differs from published root",
            ));
        }
        Ok(())
    }
    pub fn create_table(
        &mut self,
        id: &str,
        name: Identifier,
        schema: Schema,
    ) -> Result<CatalogReceipt> {
        if let Some(table) = self.tables.get(id) {
            if table.name == name && table.schema == schema {
                return Ok(table.receipt.clone());
            }
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "table ID already has another definition",
            ));
        }
        let candidate = self.prepare_table(id, name, schema, &self.limits)?;
        self.publish_catalog(candidate)
    }
    pub(crate) fn prepare_table(
        &self,
        id: &str,
        name: Identifier,
        schema: Schema,
        limits: &Limits,
    ) -> Result<PreparedCatalog> {
        valid_id(id)?;
        if self.tables.contains_key(id) || self.views.contains_key(id) || self.name_exists(&name) {
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "catalog ID or normalized name already exists",
            ));
        }
        if self.tables.len() >= limits.max_tables {
            return Err(Error::new("CATALOG_LIMIT", "table limit exceeded"));
        }
        let mut budget = self.catalog_budget(limits)?;
        budget.charge(schema.columns().len() as u64 * 2)?;
        // Both the keyed table and binder catalog own independent schema/name/ID copies.
        budget.reserve_bytes(
            crate::memory::schema(&schema)
                .saturating_mul(2)
                .saturating_add(
                    (4 * id.len()
                        + 2 * name.as_str().len()
                        + std::mem::size_of::<Table>()
                        + std::mem::size_of::<CatalogTable>()
                        + 128) as u64,
                ),
        )?;
        let commit = self.next_commit()?;
        let receipt = CatalogReceipt {
            id: id.into(),
            commit,
        };
        let mut next = self.clone();
        if let Some(counts) = &mut next.cold_rows {
            budget.reserve_bytes(
                self.cold_counts_bytes()
                    .saturating_add(id.len() as u64 + 96),
            )?;
            Arc::make_mut(counts).insert(id.into(), 0);
        }
        next.catalog.tables.insert(
            name.clone(),
            CatalogTable {
                id: id.into(),
                name: name.clone(),
                schema: schema.clone(),
            },
        );
        next.tables.insert(
            id.into(),
            Table {
                name,
                schema,
                schema_version: 1,
                rows: TableRows::default(),
                receipt: receipt.clone(),
            },
        );
        next.check_memory()?;
        next.commit = commit;
        next.root = Arc::new(());
        Ok(PreparedCatalog {
            base_commit: self.commit,
            base_token: self.root.clone(),
            next,
            receipt,
            staged_bytes: budget.staged_bytes(),
            work_units: budget.used(),
        })
    }
    pub fn register_view(
        &mut self,
        id: &str,
        name: Identifier,
        sql: &str,
    ) -> Result<CatalogReceipt> {
        if let Some(view) = self.views.get(id) {
            if view.name == name
                && view.registration_sql() == Some(sql)
                && let Some(receipt) = &view.registration_receipt
            {
                return Ok(receipt.clone());
            }
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "view ID already has another definition",
            ));
        }
        let candidate = self.prepare_view(id, name, sql, &self.limits)?;
        self.require_rolling_clock(candidate.database().view_plan(id)?)?;
        self.publish_catalog(candidate)
    }
    pub(crate) fn prepare_view(
        &self,
        id: &str,
        name: Identifier,
        sql: &str,
        limits: &Limits,
    ) -> Result<PreparedCatalog> {
        self.prepare_view_candidate(id, name, sql, ViewAdmission::Register, limits, None)
    }

    pub fn build_view(
        &mut self,
        id: &str,
        name: Identifier,
        sql: &str,
        expected_commit: Option<u64>,
    ) -> Result<ViewChangeReceipt> {
        let candidate =
            self.prepare_loaded_view(id, name, sql, expected_commit, &self.limits, None)?;
        self.publish_view_change(candidate)
    }

    pub(crate) fn prepare_loaded_view(
        &self,
        id: &str,
        name: Identifier,
        sql: &str,
        expected_commit: Option<u64>,
        limits: &Limits,
        rows: Option<&mut VisitBaseRows<'_>>,
    ) -> Result<PreparedCatalog> {
        self.check_expected_commit(expected_commit)?;
        self.prepare_view_candidate(id, name, sql, ViewAdmission::Build, limits, rows)
    }

    pub fn replace_view(
        &mut self,
        id: &str,
        expected_generation: u64,
        sql: &str,
        expected_commit: Option<u64>,
    ) -> Result<ViewChangeReceipt> {
        let candidate = self.prepare_view_replacement(
            id,
            expected_generation,
            sql,
            expected_commit,
            &self.limits,
            None,
        )?;
        self.publish_view_change(candidate)
    }

    pub(crate) fn prepare_view_replacement(
        &self,
        id: &str,
        expected_generation: u64,
        sql: &str,
        expected_commit: Option<u64>,
        limits: &Limits,
        rows: Option<&mut VisitBaseRows<'_>>,
    ) -> Result<PreparedCatalog> {
        self.check_view_replacement(id, expected_generation, expected_commit)?;
        let view = &self.views[id];
        self.prepare_view_candidate(
            id,
            view.name.clone(),
            sql,
            ViewAdmission::Replace(view),
            limits,
            rows,
        )
    }

    pub(crate) fn check_view_replacement(
        &self,
        id: &str,
        expected_generation: u64,
        expected_commit: Option<u64>,
    ) -> Result<()> {
        self.check_expected_commit(expected_commit)?;
        if self.snapshot_ref(id)?.generation != expected_generation {
            return Err(Error::new(
                "VIEW_GENERATION_STALE",
                "view generation changed",
            ));
        }
        Ok(())
    }

    fn publish_view_change(&mut self, candidate: PreparedCatalog) -> Result<ViewChangeReceipt> {
        let view = &candidate.next.views[&candidate.receipt.id];
        self.require_rolling_clock(&view.plan)?;
        let generation = view.generation;
        let receipt = self.publish_catalog(candidate)?;
        Ok(ViewChangeReceipt {
            view_id: receipt.id,
            commit: receipt.commit,
            generation,
        })
    }

    fn prepare_view_candidate(
        &self,
        id: &str,
        name: Identifier,
        sql: &str,
        admission: ViewAdmission<'_>,
        limits: &Limits,
        rows: Option<&mut VisitBaseRows<'_>>,
    ) -> Result<PreparedCatalog> {
        valid_id(id)?;
        if !matches!(admission, ViewAdmission::Replace(_)) {
            if self.views.contains_key(id)
                || self.tables.contains_key(id)
                || self.name_exists(&name)
            {
                return Err(Error::new(
                    "CATALOG_CONFLICT",
                    "catalog ID or normalized name already exists",
                ));
            }
            if self.views.len() >= limits.max_views {
                return Err(Error::new("CATALOG_LIMIT", "view limit exceeded"));
            }
        }
        let (generation, original_sql) = match admission {
            ViewAdmission::Replace(view) => {
                let generation = view
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| Error::new("COUNTER_OVERFLOW", "view generation exhausted"))?;
                (
                    generation,
                    view.registration_sql().filter(|original| *original != sql),
                )
            }
            _ => (1, None),
        };
        let loaded = !matches!(admission, ViewAdmission::Register);
        let mut budget = self.catalog_budget(limits)?;
        budget.reserve_bytes(
            (3 * id.len()
                + name.as_str().len()
                + sql.len()
                + original_sql.map_or(0, str::len)
                + std::mem::size_of::<View>()
                + 64) as u64,
        )?;
        let plan = sql::bind(sql, &self.catalog)?;
        budget.charge((plan.outputs.len() + plan.group_by.len() + plan.inputs.len()) as u64)?;
        budget.reserve_bytes(crate::memory::plan(&plan))?;
        for input in &plan.inputs {
            let table = self
                .tables
                .get(&input.id)
                .ok_or_else(|| Error::new("UNKNOWN_TABLE", "view input missing"))?;
            let count = self.cold_row_count(&input.id);
            if loaded && rows.is_none() && count.is_some_and(|rows| rows != 0) {
                return Err(Error::new(
                    "COLD_VIEW_BUILD_REQUIRED",
                    "loaded cold views need a streaming row source",
                ));
            }
            if !loaded && count.unwrap_or(table.rows.len()) != 0 {
                return Err(Error::new(
                    "VIEW_REQUIRES_EMPTY_INPUT",
                    "Stage A requires registration before input load",
                ));
            }
        }
        let commit = self.next_commit()?;
        let receipt = CatalogReceipt {
            id: id.into(),
            commit,
        };
        let registration_receipt = match admission {
            ViewAdmission::Register => Some(receipt.clone()),
            ViewAdmission::Build => None,
            ViewAdmission::Replace(view) => view.registration_receipt.clone(),
        };
        let mut view = View {
            name,
            sql: sql.into(),
            original_sql: original_sql.map(str::to_owned),
            generation,
            plan,
            result: Relation::default(),
            aggregate: None,
            indexes: None,
            rolling: None,
            registration_receipt,
        };
        view.initialize_state(&mut budget)?;
        if loaded {
            self.materialize_view(id, &mut view, &mut budget, rows)?;
        }
        let mut next = self.clone();
        next.views.insert(id.into(), view);
        next.check_memory()?;
        next.commit = commit;
        next.root = Arc::new(());
        Ok(PreparedCatalog {
            base_commit: self.commit,
            base_token: self.root.clone(),
            next,
            receipt,
            staged_bytes: budget.staged_bytes(),
            work_units: budget.used(),
        })
    }
    pub(super) fn materialize_view(
        &self,
        id: &str,
        view: &mut View,
        budget: &mut crate::operators::WorkBudget,
        mut rows: Option<&mut VisitBaseRows<'_>>,
    ) -> Result<()> {
        let mut inputs = BTreeMap::new();
        for input in &view.plan.inputs {
            let table = self
                .tables
                .get(&input.id)
                .ok_or_else(|| Error::new("UNKNOWN_TABLE", "view input missing"))?;
            let mut additions = Delta::default();
            let clock = self.rolling_clock_for(&input.id);
            let mut add = |row: &Row| {
                if let Some(window) = view.plan.window.as_deref() {
                    budget.charge(1)?;
                    let watermark = self.window_frontiers.get(&input.id).copied();
                    if window.geometry.phase(window.bounds(row)?, watermark)
                        == crate::window::WindowPhase::Expired
                    {
                        return Ok(());
                    }
                }
                if let Some(plan) = view.plan.rolling.as_deref().copied() {
                    let clock = clock.ok_or_else(super::rolling::clock_required)?;
                    let index = view.rolling.as_mut().expect("initialized rolling index");
                    if !index.insert(row, plan, input.schema.primary_key(), clock, budget)? {
                        return Ok(());
                    }
                }
                budget.emit_clone(&mut additions, row, 1)
            };
            if let Some(visit) = &mut rows {
                visit(&input.id, &table.schema, table.schema_version, &mut add)?;
            } else {
                table.rows.values().try_for_each(add)?;
            }
            if !additions.is_empty() {
                budget.reserve_bytes(input.id.len() as u64 + 80)?;
                inputs.insert(input.id.clone(), additions);
            }
        }
        if !inputs.is_empty() {
            if view.rolling.is_some() {
                let active = &inputs[&view.plan.inputs[0].id];
                view.apply_view_input(id, active, budget, None)?;
            } else {
                let mut reusable = self.reusable_arrangements(&view.plan, None);
                view.maintain(
                    id,
                    &inputs,
                    None,
                    budget,
                    None,
                    |side, old, delta, budget| match reusable[side].take() {
                        Some(index) => {
                            index.check_bucket_limit(budget)?;
                            Ok(index)
                        }
                        None => old.apply(delta, budget),
                    },
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn publish_catalog(&mut self, candidate: PreparedCatalog) -> Result<CatalogReceipt> {
        let (next, receipt) = self.complete_catalog(candidate)?;
        *self = next;
        Ok(receipt)
    }

    pub(crate) fn complete_catalog(
        &self,
        candidate: PreparedCatalog,
    ) -> Result<(Self, CatalogReceipt)> {
        if candidate.base_commit != self.commit || !Arc::ptr_eq(&candidate.base_token, &self.root) {
            return Err(Error::new(
                "CONFLICT",
                "prepared catalog is based on another published root",
            ));
        }
        Ok((candidate.next, candidate.receipt))
    }
}

impl View {
    pub(super) fn initialize_state(
        &mut self,
        budget: &mut crate::operators::WorkBudget,
    ) -> Result<()> {
        let plan = &self.plan;
        let aggregate = if plan.uses_group_state() {
            budget.reserve_bytes(AggregateState::initial_estimated_bytes(plan))?;
            Some(AggregateState::new(plan)?)
        } else {
            None
        };
        let result = aggregate
            .as_ref()
            .map(|a| a.initial_result_budgeted(plan, budget))
            .transpose()?
            .unwrap_or_default();
        if result.rows().len() > budget.limits.max_groups {
            return Err(Error::new(
                "GROUP_LIMIT",
                "initial result exceeds group budget",
            ));
        }
        let indexes = if let Some(join) = &plan.join {
            budget.reserve_bytes((2 * std::mem::size_of::<Arrangement>()) as u64)?;
            let left_width = plan.inputs[0].schema.columns().len();
            Some((
                Arrangement::new(join.left, left_width)?,
                Arrangement::new(
                    join.right - left_width,
                    plan.inputs[1].schema.columns().len(),
                )?,
            ))
        } else {
            None
        };
        let rolling = if plan.rolling.is_some() {
            let index = super::rolling::RollingRows::default();
            budget.reserve_bytes(index.estimated_bytes())?;
            Some(Box::new(index))
        } else {
            None
        };
        self.aggregate = aggregate;
        self.result = result;
        self.indexes = indexes;
        self.rolling = rolling;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unrelated_join_views_do_not_charge_the_affected_arrangement() {
        let id = |n| format!("c2468ace-0246-4ace-8ace-{n:012x}");
        let name = |value| Identifier::new(value, false).unwrap();
        let schema = Schema::new(
            vec![Column {
                name: name("id"),
                data_type: crate::DataType::Int64,
                nullable: false,
            }],
            0,
        )
        .unwrap();
        let mut db = Database::new(Limits {
            max_work: 10,
            ..Limits::default()
        });
        for (index, label) in ["lhs", "rhs", "other_left", "other_right"]
            .into_iter()
            .enumerate()
        {
            db.create_table(&id(index), name(label), schema.clone())
                .unwrap();
        }
        db.register_view(
            &id(10),
            name("unrelated"),
            "SELECT l.id FROM other_left l JOIN other_right r ON l.id = r.id",
        )
        .unwrap();
        let mut loaded = db.clone();
        let insert = Batch {
            expected_commit: None,
            operations: vec![Mutation::Insert {
                table_id: id(0),
                row: vec![Value::Int64(Some(1))],
            }],
        };
        loaded.apply_batch(&insert).unwrap();
        let sql = "SELECT l.id FROM lhs l JOIN rhs r ON l.id = r.id";
        let limits = Limits {
            max_work: 11,
            ..Limits::default()
        };
        assert_eq!(
            loaded
                .prepare_loaded_view(&id(11), name("backfill"), sql, None, &limits, None)
                .unwrap()
                .work_units,
            11
        );
        db.register_view(&id(11), name("affected"), sql).unwrap();
        let receipt = db.apply_batch(&insert).unwrap();
        assert_eq!((receipt.commit, receipt.work_units), (7, 10));
    }

    #[test]
    fn equal_join_keys_share_physical_rows_across_build_write_migration_and_replace() {
        use crate::DataType::{Int64, Text};

        let facts = "88000000-0000-4000-8000-000000000090";
        let lookup = "88000000-0000-4000-8000-000000000091";
        let inner = "88000000-0000-4000-8000-000000000092";
        let outer = "88000000-0000-4000-8000-000000000093";
        let other = "88000000-0000-4000-8000-000000000094";
        let reverse = "88000000-0000-4000-8000-000000000096";
        let name = |value| Identifier::new(value, false).unwrap();
        let column = |value, data_type, nullable| Column {
            name: name(value),
            data_type,
            nullable,
        };
        let limits = Limits::default();
        let mut db = Database::new(limits.clone());
        let schema = vec![column("id", Int64, false), column("ref_id", Int64, true)];
        db.create_table(
            facts,
            name("facts"),
            Schema::new(schema.clone(), 0).unwrap(),
        )
        .unwrap();
        let mut schema = schema;
        schema.push(column("label", Text, false));
        db.create_table(lookup, name("lookup"), Schema::new(schema, 0).unwrap())
            .unwrap();
        let int = |value| Value::Int64(Some(value));
        let text = |value: &str| Value::Text(Some(value.into()));
        let fact = |key, link| Mutation::Upsert {
            table_id: facts.into(),
            row: vec![int(key), Value::Int64(link)],
        };
        let label = |key, link, value| Mutation::Upsert {
            table_id: lookup.into(),
            row: vec![int(key), Value::Int64(link), text(value)],
        };
        db.apply_batch(&Batch {
            expected_commit: None,
            operations: vec![
                fact(1, Some(7)),
                fact(2, None),
                label(1, Some(7), "A"),
                label(3, Some(7), "B"),
                label(2, None, "X"),
            ],
        })
        .unwrap();

        let inner_sql =
            "SELECT r.label FROM facts l JOIN lookup r ON l.ref_id = r.ref_id WHERE l.id > 0";
        let outer_sql = "SELECT r.label FROM facts l LEFT JOIN lookup r ON l.ref_id = r.ref_id";
        let other_sql = "SELECT r.label FROM facts l JOIN lookup r ON l.id = r.id";
        db.build_view(inner, name("inner_report"), inner_sql, None)
            .unwrap();
        db.build_view(outer, name("outer_report"), outer_sql, None)
            .unwrap();
        db.build_view(other, name("by_primary_key"), other_sql, None)
            .unwrap();
        db.build_view(
            reverse,
            name("reversed_join"),
            "SELECT r.label FROM lookup r JOIN facts l ON l.ref_id = r.ref_id",
            None,
        )
        .unwrap();
        let tight = Limits {
            max_join_bucket: 1,
            ..limits.clone()
        };
        let extra = "88000000-0000-4000-8000-000000000095";
        assert_eq!(
            db.prepare_loaded_view(extra, name("too_large"), inner_sql, None, &tight, None)
                .unwrap_err()
                .code,
            "JOIN_BUCKET_LIMIT"
        );
        fn bucket<'a>(db: &'a Database, view: &str, key: &Value) -> &'a Relation {
            db.views[view]
                .indexes
                .as_ref()
                .unwrap()
                .1
                .bucket(key)
                .unwrap()
        }
        let shared = |db: &Database, first, second, key| {
            assert!(
                std::ptr::eq(bucket(db, first, &int(key)), bucket(db, second, &int(key))),
                "equivalent bound index is shared"
            );
        };
        shared(&db, inner, outer, 7);
        assert!(!std::ptr::eq(
            bucket(&db, inner, &int(7)),
            bucket(&db, other, &int(1))
        ));
        let pinned = db.clone();
        let rows = |db: &Database, id| db.snapshot(id).unwrap().result;
        assert_eq!(
            rows(&db, outer).rows(),
            &BTreeMap::from([
                (vec![text("A")], 1),
                (vec![text("B")], 1),
                (vec![Value::Text(None)], 1)
            ])
        );
        db.apply_batch(&Batch {
            expected_commit: None,
            operations: vec![
                fact(1, Some(8)),
                fact(4, Some(8)),
                Mutation::Delete {
                    table_id: lookup.into(),
                    key: int(1),
                },
                label(3, Some(8), "B"),
                label(4, Some(8), "B"),
            ],
        })
        .unwrap();
        shared(&db, inner, outer, 8);
        shared(&pinned, inner, outer, 7);
        assert!(std::ptr::eq(
            bucket(&db, inner, &int(8)),
            db.views[reverse]
                .indexes
                .as_ref()
                .unwrap()
                .0
                .bucket(&int(8))
                .unwrap(),
        ));
        let after = BTreeMap::from([(vec![text("B")], 4), (vec![Value::Text(None)], 1)]);
        assert_eq!(
            rows(&db, inner).rows(),
            &BTreeMap::from([(vec![text("B")], 4)])
        );
        assert_eq!(rows(&db, outer).rows(), &after);
        let before_migration = db.clone();
        let migration = db
            .prepare_add_column(lookup, 1, column("note", Text, true), None, &limits)
            .unwrap();
        db.publish_catalog(migration).unwrap();
        assert_eq!(rows(&db, outer).rows(), &after);
        shared(&db, inner, outer, 8);
        assert!(!std::ptr::eq(
            bucket(&db, inner, &int(8)),
            bucket(&before_migration, inner, &int(8))
        ));
        db.replace_view(outer, 1, other_sql, None).unwrap();
        shared(&db, other, outer, 4);
        assert_eq!(rows(&db, outer), rows(&db, other));
        let last_reference = db.clone();
        db.replace_view(inner, 1, other_sql, None).unwrap();
        db.replace_view(reverse, 1, other_sql, None).unwrap();
        shared(&db, inner, outer, 4);
        assert_eq!(bucket(&last_reference, inner, &int(8)).rows().len(), 2);
    }

    #[test]
    fn empty_batch_and_table_creation_share_untouched_counted_groups() {
        let table = "88000000-0000-4000-8000-000000000066";
        let view = "88000000-0000-4000-8000-000000000067";
        let next_table = "88000000-0000-4000-8000-000000000068";
        let distinct = "88000000-0000-4000-8000-000000000069";
        let name = |value| Identifier::new(value, false).unwrap();
        let limits = Limits::default();
        let mut db = Database::new(limits.clone());
        let schema = Schema::new(
            vec![Column {
                name: name("id"),
                data_type: crate::DataType::Int64,
                nullable: false,
            }],
            0,
        )
        .unwrap();
        db.create_table(table, name("facts"), schema.clone())
            .unwrap();
        db.register_view(
            view,
            name("unique_ids"),
            "SELECT COUNT(DISTINCT id) AS n FROM facts",
        )
        .unwrap();
        db.register_view(distinct, name("all_ids"), "SELECT DISTINCT id FROM facts")
            .unwrap();
        db.apply_batch(&Batch {
            expected_commit: None,
            operations: (1..=3)
                .map(|id| Mutation::Insert {
                    table_id: table.into(),
                    row: vec![Value::Int64(Some(id))],
                })
                .collect(),
        })
        .unwrap();
        let scoped = Limits {
            max_work: 3,
            ..limits
        };
        assert_eq!(
            db.prepare_policy(&Batch::default(), &scoped, false)
                .unwrap()
                .receipt()
                .work_units,
            0
        );
        assert_eq!(
            db.prepare_table(next_table, name("empty"), schema, &scoped)
                .unwrap()
                .work_units,
            3
        );
        assert_eq!(db.commit(), 4);
    }

    #[test]
    fn loaded_build_shares_hidden_join_rows_and_aggregate_groups() {
        let left = "88000000-0000-4000-8000-000000000001";
        let right = "88000000-0000-4000-8000-000000000002";
        let join = "88000000-0000-4000-8000-000000000003";
        let groups = "88000000-0000-4000-8000-000000000004";
        let projection = "88000000-0000-4000-8000-000000000005";
        let name = |value| Identifier::new(value, false).unwrap();
        let limits = Limits::default();
        let mut db = Database::new(limits.clone());
        let schema = Schema::new(
            vec![Column {
                name: name("id"),
                data_type: crate::DataType::Int64,
                nullable: false,
            }],
            0,
        )
        .unwrap();
        db.create_table(left, name("lhs"), schema.clone()).unwrap();
        db.create_table(right, name("rhs"), schema).unwrap();
        db.register_view(
            join,
            name("matched"),
            "SELECT l.id FROM lhs l INNER JOIN rhs r ON l.id = r.id",
        )
        .unwrap();
        db.register_view(
            groups,
            name("counts"),
            "SELECT COUNT(*) AS total FROM lhs GROUP BY id",
        )
        .unwrap();
        db.apply_batch(&Batch {
            expected_commit: None,
            operations: (1..=8)
                .map(|id| Mutation::Insert {
                    table_id: if id <= 4 { left } else { right }.into(),
                    row: vec![Value::Int64(Some(id))],
                })
                .collect(),
        })
        .unwrap();
        let cut = db.commit();
        let join_snapshot = db.snapshot(join).unwrap();
        let group_snapshot = db.snapshot(groups).unwrap();
        assert!(join_snapshot.result.rows().is_empty());
        assert_eq!(group_snapshot.result.rows().len(), 1);
        let sql = "SELECT id FROM lhs";
        let mut without_old_views = db.clone();
        without_old_views.views.clear();
        let work_without_copies = without_old_views
            .prepare_loaded_view(projection, name("ids"), sql, None, &limits, None)
            .unwrap()
            .work_units;
        let shared_budget = Limits {
            max_work: work_without_copies,
            ..limits
        };
        assert_eq!(
            db.prepare_loaded_view(projection, name("ids"), sql, None, &shared_budget, None)
                .unwrap()
                .work_units,
            work_without_copies
        );
        assert_eq!(db.commit(), cut);
        assert_eq!(db.snapshot(join).unwrap(), join_snapshot);
        assert_eq!(db.snapshot(groups).unwrap(), group_snapshot);
        assert_eq!(db.snapshot(projection).unwrap_err().code, "UNKNOWN_VIEW");
    }

    #[test]
    fn replacement_generation_overflow_preserves_the_old_view() {
        let table = "87000000-0000-4000-8000-000000000001";
        let view = "87000000-0000-4000-8000-000000000002";
        let name = |value| Identifier::new(value, false).unwrap();
        let mut db = Database::new(Limits::default());
        let schema = Schema::new(
            vec![Column {
                name: name("id"),
                data_type: crate::DataType::Int64,
                nullable: false,
            }],
            0,
        )
        .unwrap();
        db.create_table(table, name("facts"), schema).unwrap();
        db.register_view(view, name("ids"), "SELECT id FROM facts")
            .unwrap();
        db.views.get_mut(view).unwrap().generation = u64::MAX;
        let original = db.snapshot(view).unwrap();
        assert_eq!(
            db.replace_view(view, u64::MAX, "SELECT COUNT(*) AS n FROM facts", None)
                .unwrap_err()
                .code,
            "COUNTER_OVERFLOW"
        );
        assert_eq!(db.snapshot(view).unwrap(), original);
    }

    #[test]
    fn materialization_checks_work_and_staged_bytes_before_publication() {
        let table = "86000000-0000-4000-8000-000000000001";
        let view = "86000000-0000-4000-8000-000000000002";
        let name = |value| Identifier::new(value, false).unwrap();
        let limits = Limits::default();
        let mut db = Database::new(limits.clone());
        db.create_table(
            table,
            name("facts"),
            Schema::new(
                vec![Column {
                    name: name("id"),
                    data_type: crate::DataType::Int64,
                    nullable: false,
                }],
                0,
            )
            .unwrap(),
        )
        .unwrap();
        db.apply_batch(&Batch {
            expected_commit: None,
            operations: (1..=4)
                .map(|id| Mutation::Insert {
                    table_id: table.into(),
                    row: vec![Value::Int64(Some(id))],
                })
                .collect(),
        })
        .unwrap();
        let sql = "SELECT COUNT(*) AS total FROM facts";
        let candidate = db
            .prepare_loaded_view(view, name("total"), sql, None, &limits, None)
            .unwrap();
        let lower_work = Limits {
            max_work: candidate.work_units - 1,
            ..limits.clone()
        };
        let lower_bytes = Limits {
            max_staged_bytes: candidate.staged_bytes - 1,
            ..limits
        };
        for (limits, code) in [(&lower_work, "WORK_LIMIT"), (&lower_bytes, "MEMORY_LIMIT")] {
            assert_eq!(
                db.prepare_loaded_view(view, name("total"), sql, None, limits, None)
                    .unwrap_err()
                    .code,
                code
            );
            assert_eq!(db.snapshot(view).unwrap_err().code, "UNKNOWN_VIEW");
            assert_eq!(db.commit(), 2);
        }
        assert_eq!(db.publish_view_change(candidate).unwrap().commit, 3);
    }
}
