use crate::{
    Server,
    api::CHECKPOINT_UNKNOWN,
    demo,
    gateway::{
        backup_workspace, inspect_reconciliation, inspect_reconciliation_decisions,
        record_reconciliation_decisions, release_workspace, restore_workspace,
        verify_workspace_backup,
    },
    ingest, session, snapshot_export,
};
use rowvane_core::{
    canonical,
    durable::{DecimalU64, Id},
    storage::{
        BackupLimits, BackupReport, CheckpointOutcome, ColdSource, EngineStore, StoreOptions,
        restore_backup, verify_backup,
    },
};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::File,
    io::{self, Read, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::ExitCode,
};

const USAGE: &str =
    "rowvane-daemon init|status|checkpoint|inspect-log|export-diagnostics --data-dir PATH
rowvane-daemon demo-init --sample revenue --data-dir NEW_PATH
rowvane-daemon demo-trace --sample revenue
rowvane-daemon serve --data-dir PATH --runtime-dir PATH --bind IP:PORT [--console-dir PATH] [--gateway-dir PATH]
rowvane-daemon serve --config PATH
rowvane-daemon backup|restore --data-dir PATH --package PATH
rowvane-daemon verify-backup --package PATH
rowvane-daemon backup-workspace --data-dir PATH --gateway-dir PATH --package PATH
rowvane-daemon verify-workspace-backup --package PATH
rowvane-daemon restore-workspace --package PATH --workspace-dir NEW_PATH
rowvane-daemon inspect-workspace-recovery --workspace-dir PATH [--comparison-package PATH]
rowvane-daemon record-workspace-decisions --workspace-dir PATH --decisions FILE [--comparison-package PATH]
rowvane-daemon inspect-workspace-decisions --workspace-dir PATH
rowvane-daemon release-workspace --workspace-dir PATH --receipt-sha256 SHA256
rowvane-daemon export-results --data-dir PATH --view ID --commit current --output NEW_PATH
rowvane-daemon ingest-file --data-dir PATH --manifest PATH --input PATH --progress-dir PATH
Init and stopped maintenance commands also accept --config PATH. Restore requires an explicit --data-dir.";

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub fn command_line(args: impl IntoIterator<Item = OsString>) -> ExitCode {
    match run(args.into_iter()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("rowvane: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run(mut args: impl Iterator<Item = OsString>) -> Result<()> {
    let command = args.next();
    let command = match command.as_deref() {
        Some(command) => command.to_str().ok_or("command must be UTF-8")?,
        None => "--help",
    };
    if matches!(command, "--help" | "-h") {
        println!("{USAGE}");
        return Ok(());
    }
    let allowed: &[&str] = match command {
        "demo-init" => &["--data-dir", "--sample"],
        "demo-trace" => &["--sample"],
        "serve" => &[
            "--data-dir",
            "--runtime-dir",
            "--bind",
            "--config",
            "--console-dir",
            "--gateway-dir",
        ],
        "backup" | "restore" => &["--data-dir", "--package", "--config"],
        "backup-workspace" => &["--data-dir", "--gateway-dir", "--package", "--config"],
        "restore-workspace" => &["--workspace-dir", "--package", "--config"],
        "inspect-workspace-recovery" => &["--workspace-dir", "--comparison-package", "--config"],
        "record-workspace-decisions" => &[
            "--workspace-dir",
            "--decisions",
            "--comparison-package",
            "--config",
        ],
        "inspect-workspace-decisions" => &["--workspace-dir", "--config"],
        "release-workspace" => &["--workspace-dir", "--receipt-sha256", "--config"],
        "verify-backup" | "verify-workspace-backup" => &["--package", "--config"],
        "export-results" => &["--data-dir", "--config", "--view", "--commit", "--output"],
        "ingest-file" => &[
            "--data-dir",
            "--config",
            "--manifest",
            "--input",
            "--progress-dir",
        ],
        "init" | "status" | "checkpoint" | "inspect-log" | "export-diagnostics" => {
            &["--data-dir", "--config"]
        }
        _ => return Err("unknown command. See --help".into()),
    };
    let mut flags = BTreeMap::new();
    while let Some(flag) = args.next() {
        let Some(flag) = flag.to_str().filter(|s| allowed.contains(s)) else {
            return Err("unknown option for command. See --help".into());
        };
        let value = args
            .next()
            .filter(|v| !v.is_empty())
            .ok_or("missing option value")?;
        if value.to_str().is_some_and(|s| s.starts_with("--")) {
            return Err("missing option value".into());
        }
        if flags.insert(flag.to_owned(), value).is_some() {
            return Err("duplicate option".into());
        }
    }
    let get = |name: &str| flags.get(name).ok_or_else(|| format!("missing {name}"));
    if command == "serve" && flags.contains_key("--config") && flags.len() != 1 {
        return Err("use --config alone or supply explicit server options".into());
    }
    let config = flags
        .get("--config")
        .map(|path| ServeConfig::read(Path::new(path)))
        .transpose()?;
    let data_dir = || {
        flags
            .get("--data-dir")
            .map(Path::new)
            .or_else(|| config.as_ref().map(|config| config.data_dir.as_path()))
            .ok_or("missing --data-dir")
    };
    let options = config
        .as_ref()
        .map(|config| config.limits.store_options())
        .unwrap_or_default();
    let backup_limits = BackupLimits {
        max_staged_bytes: options.limits.max_staged_bytes,
        ..BackupLimits::default()
    };
    match command {
        "serve" => {
            let config = if let Some(config) = config {
                config
            } else {
                ServeConfig {
                    data_dir: get("--data-dir")?.into(),
                    runtime_dir: get("--runtime-dir")?.into(),
                    bind: get("--bind")?
                        .to_str()
                        .ok_or("bind must be numeric IP:port")?
                        .parse()?,
                    console_dir: flags.get("--console-dir").map(PathBuf::from),
                    gateway_dir: flags.get("--gateway-dir").map(PathBuf::from),
                    limits: ApiLimits::default(),
                }
            };
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(serve(config))?;
        }
        "init" => {
            let id = Id::new(&session::random_id()?)?;
            let store = EngineStore::initialize(data_dir()?, id, options)?;
            output(json!({"instance_id":store.instance_id(),"published_commit":"0"}))?;
        }
        "demo-init" => output(demo::initialize(
            Path::new(get("--data-dir")?),
            get("--sample")?,
            options,
        )?)?,
        "demo-trace" => output(demo::record_trace(get("--sample")?)?)?,
        "export-results" => {
            if get("--commit")? != "current" {
                return Err("use --commit current for the stopped engine's published cut".into());
            }
            let directory = data_dir()?;
            let view = Id::new(get("--view")?.to_str().ok_or("view ID must be UTF-8")?)?;
            let source = ColdSource::open(directory, options.limits)?;
            let manifest = snapshot_export::export_files(
                &source,
                directory,
                view,
                Path::new(get("--output")?),
            )?;
            output(serde_json::to_value(manifest)?)?;
        }
        "status" | "inspect-log" | "export-diagnostics" => {
            let source = ColdSource::open(data_dir()?, options.limits)?;
            let info = source.report();
            output(json!({
                "instance_id":info.instance_id,
                "published_commit":info.commit.to_string(),
                "lifecycle":if source.restore_status().is_some(){"reconciliation_required"}else{"closed"},
                "replayed_frames":info.replayed_frames.to_string(),
                "valid_wal_bytes":info.valid_wal_bytes.to_string(),
                "incomplete_tail_bytes":info.incomplete_tail_bytes.to_string(),
                "logical_sha256":info.logical_sha256,
                "derived_sha256":info.derived_sha256,
            }))?;
        }
        "checkpoint" => {
            let mut store = EngineStore::open(data_dir()?, options)?;
            match store.checkpoint() {
                CheckpointOutcome::Completed(report) => output(json!({
                    "instance_id":store.instance_id(),"cut":report.cut.to_string(),
                    "bytes":report.bytes.to_string(),"generation":report.generation.to_string(),
                    "already_current":report.already_current,
                }))?,
                CheckpointOutcome::Rejected(error) => return Err(error.into()),
                CheckpointOutcome::Unknown(_) => {
                    return Err(
                        rowvane_core::Error::new("OUTCOME_UNKNOWN", CHECKPOINT_UNKNOWN).into(),
                    );
                }
            };
        }
        "ingest-file" => output(ingest::run(
            data_dir()?,
            Path::new(get("--manifest")?),
            Path::new(get("--input")?),
            Path::new(get("--progress-dir")?),
            options,
        )?)?,
        "backup" => {
            let source = ColdSource::open(data_dir()?, options.limits)?;
            output(backup_json(
                source.backup_to(get("--package")?, backup_limits)?,
            ))?;
        }
        "verify-backup" => output(backup_json(verify_backup(
            get("--package")?,
            options.limits,
            backup_limits,
        )?))?,
        "backup-workspace" => output(serde_json::to_value(backup_workspace(
            data_dir()?,
            Path::new(get("--gateway-dir")?),
            Path::new(get("--package")?),
            &options.limits,
            &backup_limits,
        )?)?)?,
        "verify-workspace-backup" => output(serde_json::to_value(verify_workspace_backup(
            Path::new(get("--package")?),
            &options.limits,
            &backup_limits,
        )?)?)?,
        "restore-workspace" => output(serde_json::to_value(restore_workspace(
            Path::new(get("--package")?),
            Path::new(get("--workspace-dir")?),
            &options,
            &backup_limits,
        )?)?)?,
        "inspect-workspace-recovery" => output(serde_json::to_value(inspect_reconciliation(
            Path::new(get("--workspace-dir")?),
            flags.get("--comparison-package").map(Path::new),
            &options,
            &backup_limits,
        )?)?)?,
        "record-workspace-decisions" => {
            output(serde_json::to_value(record_reconciliation_decisions(
                Path::new(get("--workspace-dir")?),
                flags.get("--comparison-package").map(Path::new),
                Path::new(get("--decisions")?),
                &options,
                &backup_limits,
            )?)?)?
        }
        "inspect-workspace-decisions" => {
            output(serde_json::to_value(inspect_reconciliation_decisions(
                Path::new(get("--workspace-dir")?),
                &options,
                &backup_limits,
            )?)?)?
        }
        "release-workspace" => {
            let hash = get("--receipt-sha256")?
                .to_str()
                .ok_or("receipt digest must be UTF-8")?;
            output(serde_json::to_value(release_workspace(
                Path::new(get("--workspace-dir")?),
                hash,
                options,
            )?)?)?
        }
        "restore" => {
            let report = restore_backup(
                get("--package")?,
                get("--data-dir")?,
                options,
                backup_limits,
            )?;
            output(json!({
                "backup":backup_json(report.backup),
                "recovered_commit":report.recovered_commit.to_string(),
                "repaired_tail_bytes":report.repaired_tail_bytes.to_string(),
                "reconciliation_required":report.reconciliation_required,
            }))?;
        }
        _ => unreachable!("validated command"),
    }
    Ok(())
}

fn output(v: serde_json::Value) -> io::Result<()> {
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, &v)?;
    writeln!(out)?;
    out.flush()
}

fn backup_json(report: BackupReport) -> serde_json::Value {
    json!({
        "instance_id":report.instance_id,"commit":report.commit.to_string(),
        "files":report.files.to_string(),"directories":report.directories.to_string(),
        "bytes":report.bytes.to_string(),"logical_sha256":report.logical_sha256,
        "derived_sha256":report.derived_sha256,"index_sha256":report.index_sha256,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServeConfig {
    data_dir: PathBuf,
    runtime_dir: PathBuf,
    bind: SocketAddr,
    console_dir: Option<PathBuf>,
    gateway_dir: Option<PathBuf>,
    #[serde(default)]
    limits: ApiLimits,
}
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ApiLimits {
    max_batch_ops: Option<usize>,
    max_state_bytes: Option<DecimalU64>,
    max_staged_bytes: Option<DecimalU64>,
    checkpoint_wal_bytes: Option<DecimalU64>,
    checkpoint_commits: Option<DecimalU64>,
    group_commit: bool,
    disk_state: bool,
    max_live_segment_bytes: Option<DecimalU64>,
}
impl ServeConfig {
    fn read(path: &Path) -> Result<Self> {
        let mut text = String::new();
        File::open(path)?.take(32769).read_to_string(&mut text)?;
        if text.len() > 32768 {
            return Err("configuration exceeds 32 KiB".into());
        }
        Ok(serde_json::from_value(canonical::parse_json(&text)?)?)
    }
}

impl ApiLimits {
    fn store_options(&self) -> StoreOptions {
        let mut options = StoreOptions {
            group_commit: self.group_commit,
            disk_state: self.disk_state,
            ..StoreOptions::default()
        };
        if let Some(n) = self.max_batch_ops {
            options.limits.max_batch_ops = n;
        }
        if let Some(n) = self.max_state_bytes {
            options.limits.max_state_bytes = n.get();
        }
        if let Some(n) = self.max_staged_bytes {
            options.limits.max_staged_bytes = n.get();
        }
        if let Some(n) = self.max_live_segment_bytes {
            options.limits.max_live_segment_bytes = n.get();
        }
        if let Some(n) = self.checkpoint_wal_bytes {
            options.checkpoint_wal_bytes = n.get();
        }
        if let Some(n) = self.checkpoint_commits {
            options.checkpoint_commits = n.get();
        }
        options
    }
}

async fn serve(config: ServeConfig) -> Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let options = config.limits.store_options();
    let server = Server::bind_options(
        config.bind,
        &config.data_dir,
        &config.runtime_dir,
        config.console_dir.as_deref(),
        config.gateway_dir.as_deref(),
        options,
    )
    .await?;
    output(json!({"listening":server.local_addr().to_string(),"api_major":1}))?;
    server
        .run(async {
            tokio::select! {
                _=terminate.recv()=>{}
                _=interrupt.recv()=>{}
            }
        })
        .await?;
    Ok(())
}
