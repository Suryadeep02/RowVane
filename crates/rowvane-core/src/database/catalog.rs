use super::*;
use crate::sql::{self, CatalogTable, Output};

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
                rows: BTreeMap::new(),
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
            if view.name == name && view.sql == sql {
                return Ok(view.receipt.clone());
            }
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "view ID already has another definition",
            ));
        }
        let candidate = self.prepare_view(id, name, sql, &self.limits)?;
        self.publish_catalog(candidate)
    }
    pub(crate) fn prepare_view(
        &self,
        id: &str,
        name: Identifier,
        sql: &str,
        limits: &Limits,
    ) -> Result<PreparedCatalog> {
        valid_id(id)?;
        if self.views.contains_key(id) || self.tables.contains_key(id) || self.name_exists(&name) {
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "catalog ID or normalized name already exists",
            ));
        }
        if self.views.len() >= limits.max_views {
            return Err(Error::new("CATALOG_LIMIT", "view limit exceeded"));
        }
        let mut budget = self.catalog_budget(limits)?;
        budget.reserve_bytes(
            (3 * id.len() + name.as_str().len() + sql.len() + std::mem::size_of::<View>() + 64)
                as u64,
        )?;
        let plan = sql::bind(sql, &self.catalog)?;
        budget.charge((plan.outputs.len() + plan.group_by.len() + plan.inputs.len()) as u64)?;
        budget.reserve_bytes(crate::memory::plan(&plan))?;
        for input in &plan.inputs {
            let table = self
                .tables
                .get(&input.id)
                .ok_or_else(|| Error::new("UNKNOWN_TABLE", "view input missing"))?;
            if !table.rows.is_empty() {
                return Err(Error::new(
                    "VIEW_REQUIRES_EMPTY_INPUT",
                    "Stage A requires registration before input load",
                ));
            }
        }
        let aggregate = if plan
            .outputs
            .iter()
            .any(|o| matches!(o, Output::Aggregate { .. }))
        {
            budget.reserve_bytes(AggregateState::initial_estimated_bytes(&plan))?;
            Some(AggregateState::new(&plan)?)
        } else {
            None
        };
        if aggregate.is_some() && plan.group_by.is_empty() {
            let singleton = (std::mem::size_of::<Row>()
                + plan.outputs.len() * std::mem::size_of::<Value>()
                + 80) as u64;
            budget.reserve_bytes(singleton.saturating_mul(2))?;
        }
        let result = aggregate
            .as_ref()
            .map(|a| a.initial_result(&plan))
            .transpose()?
            .unwrap_or_default();
        if result.rows().len() > limits.max_groups {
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
        let commit = self.next_commit()?;
        let receipt = CatalogReceipt {
            id: id.into(),
            commit,
        };
        let mut next = self.clone();
        next.views.insert(
            id.into(),
            View {
                name,
                sql: sql.into(),
                plan,
                result,
                aggregate,
                indexes,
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
    pub(crate) fn publish_catalog(&mut self, candidate: PreparedCatalog) -> Result<CatalogReceipt> {
        if candidate.base_commit != self.commit || !Arc::ptr_eq(&candidate.base_token, &self.root) {
            return Err(Error::new(
                "CONFLICT",
                "prepared catalog is based on another published root",
            ));
        }
        *self = candidate.next;
        Ok(candidate.receipt)
    }
}
