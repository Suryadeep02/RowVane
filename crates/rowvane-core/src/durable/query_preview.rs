use super::{DurableState, SourceRetention, ViewDefinition};
use crate::{Error, Result, database::QueryPreview, sql};

impl DurableState {
    /// Evaluate a bounded, unsaved query against this immutable memory cut.
    pub fn preview_query(&self, sql: &str) -> Result<QueryPreview> {
        let db = self.database();
        if db.uses_cold_rows() {
            return Err(Error::new(
                "QUERY_PREVIEW_UNSUPPORTED",
                "query preview requires in-memory tables",
            ));
        }
        let plan = sql::bind(sql, db.catalog())?;
        ViewDefinition::validate_output_column_names(
            plan.output_schema.iter().map(|column| &column.name),
        )?;
        if plan.window.is_some() || plan.rolling.is_some() {
            return Err(Error::new(
                "QUERY_PREVIEW_UNSUPPORTED",
                "query preview supports ordinary SELECT queries",
            ));
        }
        for input in &plan.inputs {
            SourceRetention::validate_view_input(self.source_retention(&input.id), &plan)?;
        }
        db.materialize_query_preview(plan)
    }
}
