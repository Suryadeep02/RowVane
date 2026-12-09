use rowvane_core::{Column, Row, durable::ViewDefinition};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PreviewRow {
    values: Row,
    multiplicity: String,
}

pub(crate) fn count(value: &str) -> Option<u128> {
    value
        .parse::<u128>()
        .ok()
        .filter(|n| n.to_string() == value)
}

pub(crate) fn check(
    columns: &[Column],
    rows: &[PreviewRow],
    distinct: u64,
    total: u128,
) -> Option<()> {
    ViewDefinition::validate_output_column_names(columns.iter().map(|column| &column.name)).ok()?;
    let mut weight = 0_u128;
    let mut previous = None;
    for row in rows {
        let multiplicity = count(&row.multiplicity)?;
        if multiplicity == 0
            || multiplicity > i128::MAX as u128
            || row.values.len() != columns.len()
            || row.values.iter().zip(columns).any(|(value, column)| {
                value.data_type() != column.data_type || (value.is_null() && !column.nullable)
            })
            || previous.is_some_and(|values| values >= &row.values)
        {
            return None;
        }
        weight = weight.checked_add(multiplicity)?;
        previous = Some(&row.values);
    }
    let remaining = u128::from(distinct.checked_sub(rows.len() as u64)?);
    if (remaining == 0 && weight != total) || weight.checked_add(remaining)? > total {
        return None;
    }
    Some(())
}
