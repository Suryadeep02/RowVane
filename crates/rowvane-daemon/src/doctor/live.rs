use super::{check, disk_check};
use crate::{
    client_submit::{Client, open_private_directory, read_session, same_live_session},
    gateway::GatewayDirectory,
};
use rowvane_core::{
    Error, Result,
    durable::{DecimalU64, Id},
    storage::{StoreLifecycle, native_volume_available_bytes},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::Path;

pub(crate) const ROUTE: &str = "/api/v1/diagnostics/live";
pub(crate) const CAPABILITY: &str = "live_doctor";

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Lifecycle {
    Recovering,
    Ready,
    ReconciliationRequired,
    Faulted,
}

impl From<StoreLifecycle> for Lifecycle {
    fn from(value: StoreLifecycle) -> Self {
        match value {
            StoreLifecycle::Ready => Self::Ready,
            StoreLifecycle::ReconciliationRequired => Self::ReconciliationRequired,
            StoreLifecycle::Faulted => Self::Faulted,
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Workspace {
    pub(crate) instance_id: Id,
    pub(crate) published_commit: DecimalU64,
    pub(crate) checkpoint_cut: DecimalU64,
    pub(crate) checkpoint_generation: DecimalU64,
}

pub(crate) struct Sample {
    pub(crate) lifecycle: Lifecycle,
    pub(crate) workspace: Workspace,
    pub(crate) writer_paused: bool,
    pub(crate) gateway_health: Option<&'static str>,
    pub(crate) checkpoint_reserve: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Gateway {
    configured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    health: Option<Lifecycle>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Checks {
    platform: Value,
    disk: Value,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Report {
    api_major: u16,
    run_id: Id,
    #[serde(default, skip_serializing)]
    request_id: Option<DecimalU64>,
    lifecycle: Lifecycle,
    readable: bool,
    write_ready: bool,
    writer_paused: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    workspace: Option<Workspace>,
    gateway: Gateway,
    checks: Checks,
}

impl Report {
    fn can_write(&self) -> bool {
        self.readable
            && self.lifecycle == Lifecycle::Ready
            && !self.writer_paused
            && (!self.gateway.configured || self.gateway.health == Some(Lifecycle::Ready))
    }

    fn valid(&self, run: &Id) -> bool {
        self.api_major == 1
            && &self.run_id == run
            && self.request_id.is_some()
            && self.write_ready == self.can_write()
            && self.readable == self.workspace.is_some()
            && (!self.writer_paused || self.readable)
            && (self.gateway.health.is_some() == (self.readable && self.gateway.configured))
            && match (&self.workspace, self.lifecycle) {
                (None, Lifecycle::Recovering | Lifecycle::Faulted) => true,
                (
                    Some(workspace),
                    Lifecycle::Ready | Lifecycle::ReconciliationRequired | Lifecycle::Faulted,
                ) => workspace.checkpoint_cut <= workspace.published_commit,
                _ => false,
            }
    }
}

pub(crate) fn from_server(
    run: &str,
    startup_lifecycle: Lifecycle,
    sample: Option<Sample>,
    engine: Option<&GatewayDirectory>,
    runtime: &GatewayDirectory,
    gateway: Option<&GatewayDirectory>,
) -> Result<Report> {
    let mut report = Report {
        api_major: 1,
        run_id: Id::new(run)?,
        request_id: None,
        lifecycle: startup_lifecycle,
        readable: false,
        write_ready: false,
        writer_paused: false,
        workspace: None,
        gateway: Gateway {
            configured: gateway.is_some(),
            health: None,
        },
        checks: Checks {
            platform: json!({"code":"NOT_CHECKED"}),
            disk: json!({"code":"NOT_CHECKED"}),
        },
    };
    if let Some(sample) = sample {
        report.lifecycle = sample.lifecycle;
        report.readable = true;
        report.writer_paused = sample.writer_paused;
        report.workspace = Some(sample.workspace);
        report.gateway.health = sample.gateway_health.map(|health| match health {
            "ready" => Lifecycle::Ready,
            "reconciliation_required" => Lifecycle::ReconciliationRequired,
            _ => Lifecycle::Faulted,
        });
        report.checks.platform = platform(engine, runtime, gateway);
        report.checks.disk = disk(engine, sample.checkpoint_reserve);
        report.write_ready = report.can_write();
    }
    Ok(report)
}

fn platform(
    engine: Option<&GatewayDirectory>,
    runtime: &GatewayDirectory,
    gateway: Option<&GatewayDirectory>,
) -> Value {
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    {
        super::linux_platform_report(super::linux_mount::assess_pinned(engine, runtime, gateway))
    }
    #[cfg(not(all(target_os = "linux", target_arch = "aarch64")))]
    {
        let _ = (engine, runtime, gateway);
        super::other_platform_report()
    }
}

fn disk(engine: Option<&GatewayDirectory>, reserve: u64) -> Value {
    let available = engine.and_then(|engine| {
        engine.verify().ok()?;
        native_volume_available_bytes(&engine.folder).ok()
    });
    match available {
        Some(bytes) => disk_check(bytes, reserve),
        None => check(
            "DISK_UNAVAILABLE",
            "verify access to the running engine filesystem",
        ),
    }
}

pub(crate) async fn read(runtime_path: &Path) -> Result<Report> {
    let runtime = open_private_directory(runtime_path)?;
    let client = Client::new(read_session(&runtime)?)?;
    let report: Report = match client.checked_get(ROUTE).await {
        Err(error) if error.code == "NOT_FOUND" => {
            return Err(Error::new(
                "LIVE_DOCTOR_UNSUPPORTED",
                "this daemon does not support live diagnostics",
            ));
        }
        result => result?,
    };
    if !same_live_session(runtime_path, &runtime, &client)? {
        return Err(Error::new(
            "WORKSPACE_CHANGED",
            "the live session changed during diagnostics",
        ));
    }
    if !report.valid(&client.run_id) {
        return Err(Error::new(
            "CLIENT_PROTOCOL",
            "the daemon returned inconsistent live diagnostics",
        ));
    }
    Ok(report)
}
