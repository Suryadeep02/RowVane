use crate::client_submit::{Client, open_private_directory, read_session};
use rowvane_core::{
    Error, Identifier, Result,
    durable::{DecimalU64, Id},
};
use serde::{Deserialize, Serialize};
use std::path::Path;

pub(crate) enum Selector {
    Id(Id),
    Name(Identifier),
}

pub(crate) struct SelectedView {
    pub(crate) id: Id,
    discovered_at: Option<(DecimalU64, DecimalU64)>,
}

impl SelectedView {
    pub(crate) fn includes(&self, commit: DecimalU64, generation: DecimalU64) -> bool {
        self.discovered_at
            .is_none_or(|(cut, discovered_generation)| {
                (commit == cut && generation == discovered_generation)
                    || (commit > cut && generation >= discovered_generation)
            })
    }
}

impl Selector {
    pub(crate) async fn resolve(
        &self,
        client: &Client,
        instance: &Id,
        commit: DecimalU64,
    ) -> Result<SelectedView> {
        let name = match self {
            Self::Id(id) => {
                return Ok(SelectedView {
                    id: id.clone(),
                    discovered_at: None,
                });
            }
            Self::Name(name) => name,
        };
        let catalog = read_inventory(client, instance, commit).await?;
        let mut matches = catalog.views.into_iter().filter(|view| &view.name == name);
        let view = matches.next().ok_or_else(|| {
            Error::new(
                "VIEW_NAME_NOT_FOUND",
                "no view has that exact name; use list-views to see available names",
            )
        })?;
        if matches.next().is_some() {
            return Err(incompatible());
        }
        Ok(SelectedView {
            id: view.view_id,
            discovered_at: Some((catalog.published_commit, view.generation)),
        })
    }
}

#[derive(Deserialize, Serialize)]
pub(crate) struct ViewInventory {
    instance_id: Id,
    run_id: Id,
    published_commit: DecimalU64,
    views: Vec<View>,
}

#[derive(Deserialize, Serialize)]
struct View {
    view_id: Id,
    name: Identifier,
    generation: DecimalU64,
}

async fn read_inventory(
    client: &Client,
    instance: &Id,
    minimum: DecimalU64,
) -> Result<ViewInventory> {
    let catalog: ViewInventory = client.checked_catalog().await?;
    if &catalog.instance_id != instance
        || catalog.published_commit < minimum
        || catalog
            .views
            .iter()
            .any(|view| view.generation.get() == 0 || view.generation > catalog.published_commit)
    {
        return Err(incompatible());
    }
    Ok(catalog)
}

pub(crate) async fn list(runtime_path: &Path) -> Result<ViewInventory> {
    #[derive(Deserialize)]
    struct Status {
        api_major: u16,
        instance_id: Id,
        published_commit: DecimalU64,
    }

    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let status: Status = client.checked_get("/api/v1/status").await?;
    if status.api_major != 1 {
        return Err(incompatible());
    }
    read_inventory(&client, &status.instance_id, status.published_commit).await
}

fn incompatible() -> Error {
    Error::new(
        "VIEW_CATALOG_MISMATCH",
        "the daemon returned an inconsistent view catalog",
    )
}
