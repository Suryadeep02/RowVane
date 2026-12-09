use super::{Selector, Status, files::publish, read_inventory, read_query_sql, validate_checked};
use crate::{
    client_submit::{Client, open_private_directory, read_session, same_live_session},
    session::random_id,
};
use rowvane_core::{
    Error, Identifier, Result,
    durable::{BuildViewRequest, Id, ReplaceViewRequest, ViewDefinition},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::path::Path;

const MAX_CUT_ATTEMPTS: usize = 3;

pub(crate) enum PrepareView {
    Build(Identifier),
    Replace(Selector),
}

#[derive(Serialize)]
#[serde(untagged)]
pub(crate) enum PreparedView {
    Build(BuildViewRequest),
    Replace(ReplaceViewRequest),
}

impl PreparedView {
    pub(crate) fn publish(&self, output: &Path) -> Result<Value> {
        let request = serde_json::to_value(self).map_err(|_| invalid_request())?;
        let mut bytes = serde_json::to_vec(&request).map_err(|_| invalid_request())?;
        bytes.push(b'\n');
        publish(output, &bytes)?;
        let mut receipt = json!({
            "operation_id":request["operation_id"],
            "view_id":request["view_id"],
            "expected_commit":request["expected_commit"],
        });
        if let Some(generation) = request.get("expected_generation") {
            receipt["expected_generation"] = generation.clone();
        }
        Ok(receipt)
    }
}

pub(crate) async fn prepare(
    runtime_path: &Path,
    sql_path: &Path,
    mode: PrepareView,
) -> Result<PreparedView> {
    if let PrepareView::Build(name) = &mode {
        ViewDefinition::validate_name(name)?;
    }
    let sql = read_query_sql(sql_path)?;
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1
        || !status
            .capabilities
            .iter()
            .any(|name| name == "view_lifecycle")
    {
        return Err(Error::new(
            "VIEW_CHANGE_UNAVAILABLE",
            "preparing a view needs a daemon with view lifecycle support",
        ));
    }
    if status.run_id.as_ref() != Some(&client.run_id) {
        return Err(session_changed());
    }
    let mut minimum = status.published_commit;
    for _ in 0..MAX_CUT_ATTEMPTS {
        let validation = validate_checked(&client, &sql, &status.instance_id, minimum).await?;
        if validation.run_id != client.run_id {
            return Err(session_changed());
        }
        let catalog =
            read_inventory(&client, &status.instance_id, validation.published_commit).await?;
        if catalog.run_id != client.run_id {
            return Err(session_changed());
        }
        if catalog.published_commit != validation.published_commit {
            minimum = catalog.published_commit;
            continue;
        }
        if !same_live_session(runtime_path, &runtime, &client)? {
            return Err(session_changed());
        }
        let expected_commit = Some(catalog.published_commit);
        return match mode {
            PrepareView::Build(name) => {
                if catalog.views.iter().any(|view| view.name == name) {
                    return Err(Error::new(
                        "CATALOG_CONFLICT",
                        "a view already has that exact name",
                    ));
                }
                Ok(PreparedView::Build(BuildViewRequest {
                    operation_id: new_id()?,
                    view_id: new_id()?,
                    name,
                    sql,
                    expected_commit,
                }))
            }
            PrepareView::Replace(selector) => {
                let selected = selector.select(catalog.views.iter(), |view| view)?;
                Ok(PreparedView::Replace(ReplaceViewRequest {
                    operation_id: new_id()?,
                    view_id: selected.view_id.clone(),
                    expected_generation: selected.generation,
                    sql,
                    expected_commit,
                }))
            }
        };
    }
    Err(Error::new(
        "QUERY_CUT_CHANGED",
        "the published cut kept moving while preparing the view; run prepare-view again",
    ))
}

fn invalid_request() -> Error {
    Error::new(
        "VIEW_PREPARE_REQUEST",
        "could not encode the prepared view request",
    )
}

fn new_id() -> Result<Id> {
    Id::new(
        &random_id()
            .map_err(|_| Error::new("VIEW_PREPARE_ID", "could not generate a view request ID"))?,
    )
}

fn session_changed() -> Error {
    Error::new(
        "QUERY_CUT_CHANGED",
        "the workspace session changed while preparing the view",
    )
}
