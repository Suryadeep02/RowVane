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
        valid_id(id)?;
        if let Some(table) = self.tables.get(id) {
            if table.name == name && table.schema == schema {
                return Ok(table.receipt.clone());
            }
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "table ID already has another definition",
            ));
        }
        if self.views.contains_key(id) || self.name_exists(&name) {
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "catalog ID or normalized name already exists",
            ));
        }
        if self.tables.len() >= self.limits.max_tables {
            return Err(Error::new("CATALOG_LIMIT", "table limit exceeded"));
        }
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
        *self = next;
        Ok(receipt)
    }
    pub fn register_view(
        &mut self,
        id: &str,
        name: Identifier,
        sql: &str,
    ) -> Result<CatalogReceipt> {
        valid_id(id)?;
        if let Some(view) = self.views.get(id) {
            if view.name == name && view.sql == sql {
                return Ok(view.receipt.clone());
            }
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "view ID already has another definition",
            ));
        }
        if self.tables.contains_key(id) || self.name_exists(&name) {
            return Err(Error::new(
                "CATALOG_CONFLICT",
                "catalog ID or normalized name already exists",
            ));
        }
        if self.views.len() >= self.limits.max_views {
            return Err(Error::new("CATALOG_LIMIT", "view limit exceeded"));
        }
        let plan = sql::bind(sql, &self.catalog)?;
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
            Some(AggregateState::new(&plan)?)
        } else {
            None
        };
        let result = aggregate
            .as_ref()
            .map(|a| a.initial_result(&plan))
            .transpose()?
            .unwrap_or_default();
        if result.rows().len() > self.limits.max_groups {
            return Err(Error::new(
                "GROUP_LIMIT",
                "initial result exceeds group budget",
            ));
        }
        let indexes = if let Some(join) = &plan.join {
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
        *self = next;
        Ok(receipt)
    }
}
