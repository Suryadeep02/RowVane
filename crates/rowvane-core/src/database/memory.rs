use super::*;

impl Database {
    // Keep the memory-only logical estimate stable across the storage format
    // change. A disk root accounts for its mode-specific fields separately.
    pub(crate) const DISK_STATE_FIELDS_BYTES: usize =
        std::mem::size_of::<Option<Arc<BTreeMap<String, usize>>>>() + std::mem::size_of::<u64>();
    pub(super) fn catalog_budget(&self, limits: &Limits) -> Result<crate::operators::WorkBudget> {
        let mut budget = crate::operators::WorkBudget::new(limits);
        budget.charge(1)?;
        budget.reserve_bytes(self.estimated_clone_bytes())?;
        Ok(budget)
    }
    pub(crate) fn estimated_bytes(&self) -> u64 {
        self.estimate_bytes(true)
    }
    pub(crate) fn estimated_clone_bytes(&self) -> u64 {
        self.estimate_bytes(false)
    }
    fn estimate_bytes(&self, include_pages: bool) -> u64 {
        let mut bytes = (std::mem::size_of::<Self>() - Self::DISK_STATE_FIELDS_BYTES) as u64;
        if self.uses_cold_rows() {
            bytes += Self::DISK_STATE_FIELDS_BYTES as u64;
        }
        if include_pages {
            bytes = bytes.saturating_add(self.cold_counts_bytes());
        }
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
            if include_pages {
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
                .saturating_add(if include_pages {
                    crate::memory::relation(&view.result)
                } else {
                    std::mem::size_of::<Relation>() as u64
                });
            if let Some(a) = &view.aggregate {
                bytes = bytes.saturating_add(if include_pages {
                    a.estimated_bytes()
                } else {
                    a.clone_bytes()
                });
            }
            if let Some((l, r)) = &view.indexes {
                bytes = bytes.saturating_add(if include_pages {
                    l.estimated_bytes().saturating_add(r.estimated_bytes())
                } else {
                    (2 * std::mem::size_of::<Arrangement>()) as u64
                });
            }
            if let Some(rolling) = &view.rolling {
                bytes = bytes.saturating_add(if include_pages {
                    rolling.estimated_bytes()
                } else {
                    std::mem::size_of::<super::rolling::RollingRows>() as u64
                });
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
