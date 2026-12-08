use super::*;

impl Database {
    pub(super) fn catalog_budget(
        &self,
        limits: &Limits,
        copy_derived_state: bool,
    ) -> Result<crate::operators::WorkBudget> {
        let mut budget = crate::operators::WorkBudget::new(limits);
        let rows = self
            .views
            .values()
            .map(|v| v.result.rows().len() as u64)
            .fold(1u64, u64::saturating_add);
        budget.charge(rows)?;
        for view in self.views.values() {
            if let Some(aggregate) = &view.aggregate {
                budget.charge(if copy_derived_state || view.rolling.is_some() {
                    aggregate.copy_work()
                } else {
                    aggregate.counted_copy_work()
                })?;
            }
            if copy_derived_state && let Some((left, right)) = &view.indexes {
                budget.charge(left.copy_work())?;
                budget.charge(right.copy_work())?;
            }
            if let Some(rolling) = &view.rolling {
                budget.charge(rolling.copy_work())?;
            }
        }
        budget.reserve_bytes(self.estimated_clone_bytes())?;
        Ok(budget)
    }
    pub(crate) fn estimated_bytes(&self) -> u64 {
        self.estimate_bytes(true)
    }
    pub(super) fn estimated_clone_bytes(&self) -> u64 {
        self.estimate_bytes(false)
    }
    fn estimate_bytes(&self, include_base_pages: bool) -> u64 {
        let mut bytes = std::mem::size_of::<Self>() as u64;
        for table_id in self
            .window_frontiers
            .keys()
            .chain(self.rolling_clocks.keys())
        {
            bytes = bytes.saturating_add(super::window::frontier_bytes(table_id));
        }
        for (id, table) in &self.tables {
            bytes = bytes
                .saturating_add(crate::memory::schema(&table.schema))
                .saturating_add(
                    (id.len()
                        + table.receipt.id.len()
                        + table.name.as_str().len()
                        + std::mem::size_of::<Table>()
                        + 64) as u64,
                );
            if include_base_pages {
                bytes = bytes.saturating_add(table.rows.estimated_bytes());
            }
        }
        for (name, table) in &self.catalog.tables {
            bytes = bytes
                .saturating_add(crate::memory::schema(&table.schema))
                .saturating_add(
                    (name.as_str().len() + table.name.as_str().len() + table.id.len() + 128) as u64,
                );
        }
        for (id, view) in &self.views {
            bytes = bytes
                .saturating_add(
                    (id.len()
                        + view.registration_receipt.as_ref().map_or(0, |r| r.id.len())
                        + view.name.as_str().len()
                        + view.sql.capacity()
                        + view.original_sql.as_ref().map_or(0, String::capacity)
                        + std::mem::size_of::<View>()
                        + 64) as u64,
                )
                .saturating_add(crate::memory::plan(&view.plan))
                .saturating_add(crate::memory::relation(&view.result));
            if let Some(a) = &view.aggregate {
                bytes = bytes.saturating_add(a.estimated_bytes());
            }
            if let Some((l, r)) = &view.indexes {
                bytes = bytes
                    .saturating_add(l.estimated_bytes())
                    .saturating_add(r.estimated_bytes());
            }
            if let Some(rolling) = &view.rolling {
                bytes = bytes.saturating_add(rolling.estimated_bytes());
            }
        }
        bytes
    }
    pub(super) fn check_memory(&self) -> Result<()> {
        if self.estimated_bytes() > self.limits.max_state_bytes {
            return Err(Error::new(
                "MEMORY_LIMIT",
                "candidate state byte estimate exceeds limit",
            ));
        }
        Ok(())
    }
}
