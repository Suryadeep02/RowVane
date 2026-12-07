use crate::{Error, Result};
use sqlparser::ast::{Distinct, Query, Select, SelectFlavor, SetExpr};

pub(super) fn unsupported() -> Error {
    Error::new(
        "UNSUPPORTED_SQL",
        "construct outside the Stage A SQL subset",
    )
}

/// Exhaustive struct patterns deliberately fail compilation on new parser fields.
pub(super) fn select(query: &Query) -> Result<&Select> {
    let Query {
        with,
        body,
        order_by,
        limit_clause,
        fetch,
        locks,
        for_clause,
        settings,
        format_clause,
        pipe_operators,
    } = query;
    if with.is_some()
        || order_by.is_some()
        || limit_clause.is_some()
        || fetch.is_some()
        || !locks.is_empty()
        || for_clause.is_some()
        || settings.is_some()
        || format_clause.is_some()
        || !pipe_operators.is_empty()
    {
        return Err(unsupported());
    }
    let SetExpr::Select(select) = body.as_ref() else {
        return Err(unsupported());
    };
    let Select {
        select_token: _,
        optimizer_hints,
        distinct,
        select_modifiers,
        top,
        top_before_distinct: _,
        projection: _,
        exclude,
        into,
        from: _,
        lateral_views,
        prewhere,
        selection: _,
        connect_by,
        group_by: _,
        cluster_by,
        distribute_by,
        sort_by,
        having,
        named_window,
        qualify,
        window_before_qualify: _,
        value_table_mode,
        flavor,
    } = select.as_ref();
    if !optimizer_hints.is_empty()
        || matches!(distinct, Some(Distinct::All | Distinct::On(_)))
        || select_modifiers.is_some()
        || top.is_some()
        || exclude.is_some()
        || into.is_some()
        || !lateral_views.is_empty()
        || prewhere.is_some()
        || !connect_by.is_empty()
        || !cluster_by.is_empty()
        || !distribute_by.is_empty()
        || !sort_by.is_empty()
        || having.is_some()
        || !named_window.is_empty()
        || qualify.is_some()
        || value_table_mode.is_some()
        || *flavor != SelectFlavor::Standard
    {
        return Err(unsupported());
    }
    Ok(select)
}
