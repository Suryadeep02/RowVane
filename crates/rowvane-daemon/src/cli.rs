use crate::{Server, session};
use rowvane_core::{
    canonical,
    durable::{DecimalU64, Id},
    limits::Limits,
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
rowvane-daemon serve --data-dir PATH --runtime-dir PATH --bind IP:PORT
rowvane-daemon serve --config PATH
rowvane-daemon backup|restore --data-dir PATH --package PATH
rowvane-daemon verify-backup --package PATH";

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
        "serve" => &["--data-dir", "--runtime-dir", "--bind", "--config"],
        "backup" | "restore" => &["--data-dir", "--package"],
        "verify-backup" => &["--package"],
        "init" | "status" | "checkpoint" | "inspect-log" | "export-diagnostics" => &["--data-dir"],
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
    let options = StoreOptions::default();
    match command {
        "serve" => {
            let config = if let Some(path) = flags.get("--config") {
                if flags.len() != 1 {
                    return Err("use --config alone or supply explicit server options".into());
                }
                ServeConfig::read(Path::new(path))?
            } else {
                ServeConfig {
                    data_dir: get("--data-dir")?.into(),
                    runtime_dir: get("--runtime-dir")?.into(),
                    bind: get("--bind")?
                        .to_str()
                        .ok_or("bind must be numeric IP:port")?
                        .parse()?,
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
            let store = EngineStore::initialize(get("--data-dir")?, id, options)?;
            output(json!({"instance_id":store.instance_id(),"published_commit":"0"}))?;
        }
        "status" | "inspect-log" | "export-diagnostics" => {
            let source = ColdSource::open(get("--data-dir")?, Limits::default())?;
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
            let mut store = EngineStore::open(get("--data-dir")?, options)?;
            match store.checkpoint() {
                CheckpointOutcome::Completed(report) => output(json!({
                    "instance_id":store.instance_id(),"cut":report.cut.to_string(),
                    "bytes":report.bytes.to_string(),"generation":report.generation.to_string(),
                    "already_current":report.already_current,
                }))?,
                CheckpointOutcome::Rejected(error) | CheckpointOutcome::Unknown(error) => {
                    return Err(error.into());
                }
            };
        }
        "backup" => {
            let source = ColdSource::open(get("--data-dir")?, Limits::default())?;
            output(backup_json(
                source.backup_to(get("--package")?, BackupLimits::default())?,
            ))?;
        }
        "verify-backup" => output(backup_json(verify_backup(
            get("--package")?,
            Limits::default(),
            BackupLimits::default(),
        )?))?,
        "restore" => {
            let report = restore_backup(
                get("--package")?,
                get("--data-dir")?,
                options,
                BackupLimits::default(),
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

async fn serve(config: ServeConfig) -> Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut options = StoreOptions::default();
    let limits = config.limits;
    if let Some(n) = limits.max_batch_ops {
        options.limits.max_batch_ops = n;
    }
    if let Some(n) = limits.max_state_bytes {
        options.limits.max_state_bytes = n.get();
    }
    if let Some(n) = limits.max_staged_bytes {
        options.limits.max_staged_bytes = n.get();
    }
    if let Some(n) = limits.checkpoint_wal_bytes {
        options.checkpoint_wal_bytes = n.get();
    }
    if let Some(n) = limits.checkpoint_commits {
        options.checkpoint_commits = n.get();
    }
    let server =
        Server::bind_options(config.bind, &config.data_dir, &config.runtime_dir, options).await?;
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
