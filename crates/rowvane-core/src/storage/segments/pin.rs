use super::*;
use crate::{Schema, storage::EngineStore};
use std::sync::{Arc, Weak};

const MAX_BASE_READ_PINS: usize = 16;

#[derive(Clone)]
pub struct BaseReadPin(Arc<PinnedBase>);

pub(in crate::storage) struct PinnedBase {
    pub(in crate::storage) root: SegmentRoot,
    table: Id,
    schema: Schema,
    schema_version: u64,
    key: Option<Arc<crate::privacy::WorkspaceKey>>,
}

impl BaseReadPin {
    pub fn commit(&self) -> u64 {
        self.0.root.cut
    }
}

impl<F: StorageFs> EngineStore<F> {
    pub fn pin_base_rows(&mut self, table: &Id) -> Result<BaseReadPin> {
        let root = self.segment_root.as_ref().ok_or_else(|| {
            Error::new(
                "COLD_STORAGE_REQUIRED",
                "base pins require disk-backed state",
            )
        })?;
        self.base_pins.retain(|pin| pin.strong_count() != 0);
        if self.base_pins.len() >= MAX_BASE_READ_PINS {
            return Err(memory_limit());
        }
        let schema = self.database().table_schema(table.as_str())?.clone();
        let schema_version = self.table_schema_version(table)?.get();
        let pinned = Arc::new(PinnedBase {
            root: root.clone(),
            table: table.clone(),
            schema,
            schema_version,
            key: self.options.workspace_key.clone(),
        });
        self.base_pins.push(Arc::downgrade(&pinned));
        Ok(BaseReadPin(pinned))
    }

    pub fn visit_pinned_base(
        &mut self,
        pin: &BaseReadPin,
        mut emit: impl FnMut(&Row) -> Result<()>,
    ) -> Result<()> {
        let identity = Arc::downgrade(&pin.0);
        if !self
            .base_pins
            .iter()
            .any(|pin| Weak::ptr_eq(pin, &identity))
        {
            return Err(Error::new(
                "INVALID_READER_PIN",
                "base pin belongs to a different writer",
            ));
        }
        let mut limits = SegmentLimits::default().with_key(pin.0.key.as_deref());
        limits.max_working_bytes = limits
            .max_working_bytes
            .min(self.options.limits.max_staged_bytes);
        pin.0.root.visit_base_rows(
            &mut self.directory.fs,
            pin.0.table.as_str(),
            &pin.0.schema,
            pin.0.schema_version,
            limits,
            &mut emit,
        )
    }
}
