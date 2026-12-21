use crate::{
    Server,
    api::{
        CHECKPOINT_UNKNOWN, catalog_dependencies, schema_migration_check,
        transaction_check::ReportSelector,
    },
    backup_inventory, catalog_apply, catalog_compare, client_submit, demo, doctor,
    gateway::{
        ComparisonPackage, backup_workspace, check_reconciliation_decisions, gateway_retention,
        inspect_reconciliation, inspect_reconciliation_decisions, prepare_reconciliation_decisions,
        record_reconciliation_decisions, release_workspace, restore_workspace,
        restore_workspace_with_startup, verify_workspace_backup,
    },
    ingest, live_workspace, session, snapshot_export, source_cli, source_handoff,
    startup_config::{MAX_CONFIG_BYTES, StartupConfig},
    table_cli, view_cli, watch_view, workspace_init,
    write_proof::{self, WriteProof},
};
use rowvane_core::{
    Identifier, Value, canonical,
    durable::{DecimalU64, Id, SourceControlAction, SourceMode},
    storage::{
        BackupLimits, BackupReport, CheckpointOutcome, ColdSource, EngineStore, StoreOptions,
        restore_backup, verify_backup_with_options,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::OpenOptions,
    io::{self, Read, Write},
    net::SocketAddr,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

const USAGE: &str =
    "rowvane-daemon init|status|checkpoint|compact-history|inspect-log|export-diagnostics --data-dir PATH
rowvane-daemon init-workspace --workspace-dir NEW_PATH [--bind IP:PORT] [--gateway yes] [--console-dir PATH] [--catalog-manifest FILE | --sample revenue]
rowvane-daemon prepare-service --config PATH --format systemd-user [--expect-instance ID] [--output NEW_PATH]
rowvane-daemon retention-report --data-dir PATH [--gateway-dir PATH] [--package PATH] [--workspace-package PATH] [--output PATH]
rowvane-daemon rotate-key|rewrap-key --config PATH --new-key-file NEW_PATH
rowvane-daemon demo-init --sample revenue --data-dir NEW_PATH
rowvane-daemon demo-trace --sample revenue
rowvane-daemon serve --data-dir PATH --runtime-dir PATH --bind IP:PORT [--console-dir PATH] [--gateway-dir PATH]
rowvane-daemon serve --config PATH
rowvane-daemon serve --service-config PATH [--expect-instance ID]
rowvane-daemon doctor --service-config PATH
rowvane-daemon doctor --data-dir PATH --runtime-dir PATH --bind IP:PORT [--console-dir PATH] [--gateway-dir PATH]
rowvane-daemon doctor --config PATH
rowvane-daemon doctor --runtime-dir PATH
rowvane-daemon status (--runtime-dir PATH | --service-config PATH) [--require-ready yes | --wait-ready SECONDS | --wait-readable SECONDS] [--expect-instance ID] [--min-commit N]
rowvane-daemon watch-workspace (--runtime-dir PATH | --service-config PATH) [--wait-readable SECONDS] [--expect-instance ID] [--min-commit N] [--interval-ms MS] [--count FRAMES]
rowvane-daemon checkpoint --runtime-dir PATH [--profile yes]
rowvane-daemon checkpoint-profile (--runtime-dir PATH | --service-config FILE)
rowvane-daemon writer-pressure (--runtime-dir PATH | --service-config FILE) [--sources yes] [--interval-ms MS --count FRAMES]
rowvane-daemon backup|restore --data-dir PATH --package PATH
rowvane-daemon verify-backup --package PATH
rowvane-daemon inspect-backup --package PATH [--config PATH] [--requirements FILE]
rowvane-daemon backup-workspace --data-dir PATH --gateway-dir PATH --package PATH
rowvane-daemon verify-workspace-backup --package PATH
rowvane-daemon inspect-workspace-backup --package PATH [--config PATH] [--requirements FILE]
rowvane-daemon restore-workspace --package PATH --workspace-dir NEW_PATH [--prepare-startup yes [--console-dir PATH]]
rowvane-daemon inspect-workspace-recovery --workspace-dir PATH [--comparison-package PATH] [--comparison-key-file PATH]
rowvane-daemon prepare-workspace-decisions --workspace-dir PATH [--comparison-package PATH] [--comparison-key-file PATH] [--output NEW_PATH]
rowvane-daemon check-workspace-decisions --workspace-dir PATH --decisions FILE [--comparison-package PATH] [--comparison-key-file PATH]
rowvane-daemon record-workspace-decisions --workspace-dir PATH --decisions FILE [--comparison-package PATH] [--comparison-key-file PATH]
rowvane-daemon inspect-workspace-decisions --workspace-dir PATH
rowvane-daemon release-workspace --workspace-dir PATH --receipt-sha256 SHA256
rowvane-daemon list-workspace-reapplications --runtime-dir PATH
rowvane-daemon inspect-workspace-reapplication --runtime-dir PATH --review N
rowvane-daemon check-gateway-receipt --runtime-dir PATH --receipt FILE
rowvane-daemon export-results --data-dir PATH --view ID --commit current --output NEW_PATH [--confirm-plaintext yes]
rowvane-daemon list-views --runtime-dir PATH
rowvane-daemon export-live-results (--runtime-dir PATH | --service-config PATH) (--view ID | --view-name NAME) --name FILE [--expect-instance ID] [--min-commit N] [--expect-generation N] [[--after PROOF] [--after-write PROOF] | --wait-for REQUIREMENTS --timeout SECONDS] [--confirm-plaintext yes] [--include-lineage yes]
rowvane-daemon export-live-report-pair (--runtime-dir PATH | --service-config PATH) --request FILE --name NEW_DIR [--expect-instance ID] [--min-commit N] [--after PROOF | --after-write PROOF] [--confirm-plaintext yes]
rowvane-daemon export-table-csv (--runtime-dir PATH | --service-config PATH) --table ID --name NEW_DIR [--expect-instance ID] [--min-commit N] [--confirm-plaintext yes]
rowvane-daemon wait-source (--runtime-dir PATH | --service-config PATH) --requirements FILE --timeout SECONDS [--output NEW_PATH]
rowvane-daemon check-source-progress (--runtime-dir PATH | --service-config PATH) --requirements FILE
rowvane-daemon watch-view (--runtime-dir PATH | --service-config PATH) (--view ID | --view-name NAME) [--wait-readable SECONDS] [--expect-instance ID] [--min-commit N] [--expect-generation N] [--after-commit N | --resume-token FILE] [--include-resume-token yes] [--preview ROWS] [--count FRAMES] [--confirm-plaintext yes]
rowvane-daemon convert-results --input FILE --output NEW_PATH [--format csv_snapshot --primary-key NAME [--table-id ID --table-name NAME --source ID [--batch-rows N]]]
rowvane-daemon verify-results --input FILE [--sha256 DIGEST] [--expect-instance ID] [--expect-view ID] [--expect-generation N] [--min-commit N] [--output NEW_PATH]
rowvane-daemon verify-report-pair --input DIRECTORY [--expect-request FILE]
rowvane-daemon convert-report-pair --input DIRECTORY --name NEW_DIR [--expect-request FILE]
rowvane-daemon compare-results --before FILE --after FILE --output NEW_PATH [--format ndjson|csv] [--primary-key NAME [--change added|removed|updated]]
rowvane-daemon check-catalog --runtime-dir PATH (--manifest FILE | --plan FILE)
rowvane-daemon apply-catalog --runtime-dir PATH (--manifest FILE | --plan FILE)
rowvane-daemon export-catalog --runtime-dir PATH --output NEW_PATH [--confirm-plaintext yes]
rowvane-daemon compare-catalog --before FILE --after FILE
rowvane-daemon list-tables --runtime-dir PATH
rowvane-daemon table-schema --runtime-dir PATH (--table ID | --table-name NAME)
rowvane-daemon describe-table --runtime-dir PATH (--table ID | --table-name NAME)
rowvane-daemon describe-view --runtime-dir PATH (--view ID | --view-name NAME)
rowvane-daemon inspect-table --runtime-dir PATH --table ID [--key-file FILE | --after-key-file FILE | --after FILE] [--confirm-plaintext yes]
rowvane-daemon check-source-batch --runtime-dir PATH --request FILE
rowvane-daemon prepare-source-batch --runtime-dir PATH --request FILE --output NEW_PATH
rowvane-daemon submit-source-batch --runtime-dir PATH --request FILE --binding FILE
rowvane-daemon validate-query --runtime-dir PATH --input FILE
rowvane-daemon prepare-view --runtime-dir PATH --input FILE (--new-name NAME | --view ID | --view-name NAME) [--output NEW_PATH]
rowvane-daemon export-view-sql --runtime-dir PATH (--view ID | --view-name NAME) --output NEW_PATH [--confirm-plaintext yes]
rowvane-daemon preview-query --runtime-dir PATH --input FILE [--confirm-plaintext yes]
rowvane-daemon add-column --runtime-dir PATH --request FILE
rowvane-daemon check-add-column --runtime-dir PATH --request FILE
rowvane-daemon build-view --runtime-dir PATH --request FILE
rowvane-daemon replace-view --runtime-dir PATH --request FILE
rowvane-daemon ingest-file --data-dir PATH --manifest PATH --input PATH --progress-dir PATH
rowvane-daemon ingest-live-file --runtime-dir PATH (--manifest FILE | --plan FILE) --input PATH
rowvane-daemon prepare-import --runtime-dir PATH (--table ID | --table-name NAME) --source ID --format csv|ndjson|csv_snapshot --mode versioned|arrival_order --input PATH [--batch-rows N] [--segment N --previous-offset P | --next-segment yes] [--output NEW_PATH]
rowvane-daemon draft-csv-schema --input CSV --table-name NAME --primary-key COLUMN [--output NEW_PATH]
rowvane-daemon profile-csv-snapshot --input CSV --table-name NAME --primary-key COLUMN [--schema-output NEW_PATH] [--key-issues yes]
rowvane-daemon diagnose-csv-snapshot --schema FILE --input CSV
rowvane-daemon compare-csv-snapshots --schema FILE --before CSV --after CSV
rowvane-daemon prepare-csv-snapshot --schema FILE --input CSV [--batch-rows N] [--output NEW_PATH]
rowvane-daemon review-csv-snapshot --plan FILE --input CSV [--bind-plan yes]
rowvane-daemon check-import --runtime-dir PATH (--manifest FILE | --plan FILE) --input PATH [--include-key-capacity yes]
rowvane-daemon check-csv-import --runtime-dir PATH --plan FILE --input CSV
rowvane-daemon list-sources --runtime-dir PATH [--watermarks yes] [--rolling-clocks yes]
rowvane-daemon source-status --runtime-dir PATH --source ID --partition N
rowvane-daemon inspect-source-key --runtime-dir PATH --source ID --key-file FILE
rowvane-daemon prepare-source-control --runtime-dir PATH --source ID --partition N (--watermark TIME | --end-partition yes)
rowvane-daemon source-control --runtime-dir PATH --request FILE [--after-check FILE]
rowvane-daemon check-source-control --runtime-dir PATH --request FILE
rowvane-daemon source-clock --runtime-dir PATH --request FILE
rowvane-daemon prepare-source-clock --runtime-dir PATH --source ID --time TIME
rowvane-daemon check-source-clock --runtime-dir PATH --request FILE --report-view ID --report-generation N
rowvane-daemon inspect-import --runtime-dir PATH --source ID --partition N
rowvane-daemon fingerprint-request --request FILE
rowvane-daemon prepare-transaction --runtime-dir PATH --input FILE --output NEW_PATH
rowvane-daemon check-transaction --runtime-dir PATH --client-dir PATH --request FILE [--report-view UUID --report-generation N]
rowvane-daemon inspect-client --runtime-dir PATH --client-dir PATH
rowvane-daemon prepare-write-proof --runtime-dir PATH --client-dir PATH --output NEW_PATH
rowvane-daemon check-write-proof --runtime-dir PATH --proof FILE
rowvane-daemon submit --runtime-dir PATH --client-dir PATH [--request PATH]
rowvane-daemon list-producer-slots --runtime-dir PATH
rowvane-daemon register-client --runtime-dir PATH --client-dir PATH [--slot N --generation N]
rowvane-daemon retire-client --runtime-dir PATH --client-dir PATH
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
        "init-workspace" => &[
            "--workspace-dir",
            "--bind",
            "--gateway",
            "--console-dir",
            "--catalog-manifest",
            "--sample",
        ],
        "prepare-service" => &["--config", "--format", "--expect-instance", "--output"],
        "demo-init" => &["--data-dir", "--sample"],
        "demo-trace" => &["--sample"],
        "submit" => &["--runtime-dir", "--client-dir", "--request"],
        "register-client" => &["--runtime-dir", "--client-dir", "--slot", "--generation"],
        "retire-client" => &["--runtime-dir", "--client-dir"],
        "prepare-write-proof" => &["--runtime-dir", "--client-dir", "--output"],
        "check-write-proof" => &["--runtime-dir", "--proof"],
        "list-producer-slots" => &["--runtime-dir"],
        "export-live-results" => &[
            "--runtime-dir",
            "--service-config",
            "--view",
            "--view-name",
            "--name",
            "--expect-instance",
            "--min-commit",
            "--expect-generation",
            "--after",
            "--after-write",
            "--wait-for",
            "--timeout",
            "--confirm-plaintext",
            "--include-lineage",
        ],
        "export-live-report-pair" => &[
            "--runtime-dir",
            "--service-config",
            "--request",
            "--name",
            "--expect-instance",
            "--min-commit",
            "--after",
            "--after-write",
            "--confirm-plaintext",
        ],
        "export-table-csv" => &[
            "--runtime-dir",
            "--service-config",
            "--table",
            "--name",
            "--expect-instance",
            "--min-commit",
            "--confirm-plaintext",
        ],
        "wait-source" => &[
            "--runtime-dir",
            "--service-config",
            "--requirements",
            "--timeout",
            "--output",
        ],
        "check-source-progress" => &["--runtime-dir", "--service-config", "--requirements"],
        "watch-workspace" => &[
            "--runtime-dir",
            "--service-config",
            "--wait-readable",
            "--expect-instance",
            "--min-commit",
            "--interval-ms",
            "--count",
        ],
        "watch-view" => &[
            "--runtime-dir",
            "--service-config",
            "--view",
            "--view-name",
            "--expect-instance",
            "--wait-readable",
            "--min-commit",
            "--expect-generation",
            "--after-commit",
            "--resume-token",
            "--include-resume-token",
            "--preview",
            "--count",
            "--confirm-plaintext",
        ],
        "convert-results" => &[
            "--input",
            "--output",
            "--format",
            "--primary-key",
            "--table-id",
            "--table-name",
            "--source",
            "--batch-rows",
        ],
        "verify-report-pair" => &["--input", "--expect-request"],
        "convert-report-pair" => &["--input", "--name", "--expect-request"],
        "verify-results" => &[
            "--input",
            "--sha256",
            "--expect-instance",
            "--expect-view",
            "--expect-generation",
            "--min-commit",
            "--output",
        ],
        "compare-results" => &[
            "--before",
            "--after",
            "--output",
            "--format",
            "--primary-key",
            "--change",
        ],
        "compare-catalog" => &["--before", "--after"],
        "table-schema" | "describe-table" => &["--runtime-dir", "--table", "--table-name"],
        "describe-view" => &["--runtime-dir", "--view", "--view-name"],
        "inspect-table" => &[
            "--runtime-dir",
            "--table",
            "--key-file",
            "--after-key-file",
            "--after",
            "--confirm-plaintext",
        ],
        "validate-query" => &["--runtime-dir", "--input"],
        "prepare-view" => &[
            "--runtime-dir",
            "--input",
            "--new-name",
            "--view",
            "--view-name",
            "--output",
        ],
        "export-view-sql" => &[
            "--runtime-dir",
            "--view",
            "--view-name",
            "--output",
            "--confirm-plaintext",
        ],
        "preview-query" => &["--runtime-dir", "--input", "--confirm-plaintext"],
        "add-column" | "check-add-column" | "build-view" | "replace-view" => {
            &["--runtime-dir", "--request"]
        }
        "check-catalog" | "apply-catalog" => &["--runtime-dir", "--manifest", "--plan"],
        "check-source-batch" => &["--runtime-dir", "--request"],
        "prepare-source-batch" => &["--runtime-dir", "--request", "--output"],
        "submit-source-batch" => &["--runtime-dir", "--request", "--binding"],
        "export-catalog" => &["--runtime-dir", "--output", "--confirm-plaintext"],
        "ingest-live-file" => &["--runtime-dir", "--manifest", "--plan", "--input"],
        "check-import" => &[
            "--runtime-dir",
            "--manifest",
            "--plan",
            "--input",
            "--include-key-capacity",
        ],
        "check-csv-import" => &["--runtime-dir", "--plan", "--input"],
        "prepare-import" => &[
            "--runtime-dir",
            "--table",
            "--table-name",
            "--source",
            "--format",
            "--mode",
            "--input",
            "--batch-rows",
            "--segment",
            "--previous-offset",
            "--next-segment",
            "--output",
        ],
        "draft-csv-schema" => &["--input", "--table-name", "--primary-key", "--output"],
        "profile-csv-snapshot" => &[
            "--input",
            "--table-name",
            "--primary-key",
            "--schema-output",
            "--key-issues",
        ],
        "diagnose-csv-snapshot" => &["--schema", "--input"],
        "compare-csv-snapshots" => &["--schema", "--before", "--after"],
        "prepare-csv-snapshot" => &["--schema", "--input", "--batch-rows", "--output"],
        "review-csv-snapshot" => &["--plan", "--input", "--bind-plan"],
        "list-sources" => &["--runtime-dir", "--watermarks", "--rolling-clocks"],
        "list-views" | "list-tables" => &["--runtime-dir"],
        "source-control" => &["--runtime-dir", "--request", "--after-check"],
        "source-clock" | "check-source-control" => &["--runtime-dir", "--request"],
        "prepare-source-clock" => &["--runtime-dir", "--source", "--time"],
        "check-source-clock" => &[
            "--runtime-dir",
            "--request",
            "--report-view",
            "--report-generation",
        ],
        "prepare-source-control" => &[
            "--runtime-dir",
            "--source",
            "--partition",
            "--watermark",
            "--end-partition",
        ],
        "inspect-import" | "source-status" => &["--runtime-dir", "--source", "--partition"],
        "inspect-source-key" => &["--runtime-dir", "--source", "--key-file"],
        "serve" | "doctor" => &[
            "--data-dir",
            "--runtime-dir",
            "--bind",
            "--config",
            "--service-config",
            "--expect-instance",
            "--console-dir",
            "--gateway-dir",
        ],
        "backup" | "restore" => &["--data-dir", "--package", "--config"],
        "backup-workspace" => &["--data-dir", "--gateway-dir", "--package", "--config"],
        "restore-workspace" => &[
            "--workspace-dir",
            "--package",
            "--config",
            "--prepare-startup",
            "--console-dir",
        ],
        "inspect-workspace-recovery" => &[
            "--workspace-dir",
            "--comparison-package",
            "--comparison-key-file",
            "--config",
        ],
        "prepare-workspace-decisions" => &[
            "--workspace-dir",
            "--comparison-package",
            "--comparison-key-file",
            "--output",
            "--config",
        ],
        "check-workspace-decisions" | "record-workspace-decisions" => &[
            "--workspace-dir",
            "--decisions",
            "--comparison-package",
            "--comparison-key-file",
            "--config",
        ],
        "inspect-workspace-decisions" => &["--workspace-dir", "--config"],
        "release-workspace" => &["--workspace-dir", "--receipt-sha256", "--config"],
        "list-workspace-reapplications" => &["--runtime-dir"],
        "inspect-workspace-reapplication" => &["--runtime-dir", "--review"],
        "check-gateway-receipt" => &["--runtime-dir", "--receipt"],
        "verify-backup" | "verify-workspace-backup" => &["--package", "--config"],
        "inspect-backup" | "inspect-workspace-backup" => {
            &["--package", "--config", "--requirements"]
        }
        "fingerprint-request" => &["--request"],
        "prepare-transaction" => &["--runtime-dir", "--input", "--output"],
        "check-transaction" => &[
            "--runtime-dir",
            "--client-dir",
            "--request",
            "--report-view",
            "--report-generation",
        ],
        "inspect-client" => &["--runtime-dir", "--client-dir"],
        "retention-report" => &[
            "--data-dir",
            "--config",
            "--gateway-dir",
            "--package",
            "--workspace-package",
            "--output",
        ],
        "rotate-key" | "rewrap-key" => &["--config", "--new-key-file"],
        "export-results" => &[
            "--data-dir",
            "--config",
            "--view",
            "--commit",
            "--output",
            "--confirm-plaintext",
        ],
        "ingest-file" => &[
            "--data-dir",
            "--config",
            "--manifest",
            "--input",
            "--progress-dir",
        ],
        "status" => &[
            "--data-dir",
            "--config",
            "--runtime-dir",
            "--service-config",
            "--require-ready",
            "--wait-ready",
            "--wait-readable",
            "--expect-instance",
            "--min-commit",
        ],
        "checkpoint" => &["--data-dir", "--config", "--runtime-dir", "--profile"],
        "checkpoint-profile" => &["--runtime-dir", "--service-config"],
        "writer-pressure" => &[
            "--runtime-dir",
            "--service-config",
            "--sources",
            "--interval-ms",
            "--count",
        ],
        "init" | "compact-history" | "inspect-log" | "export-diagnostics" => {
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
        let exact_name = matches!(flag, "--view-name" | "--table-name")
            || (command == "prepare-view" && flag == "--new-name")
            || (matches!(
                command,
                "compare-results" | "draft-csv-schema" | "profile-csv-snapshot"
            ) && flag == "--primary-key");
        if !exact_name && value.to_str().is_some_and(|s| s.starts_with("--")) {
            return Err("missing option value".into());
        }
        if flags.insert(flag.to_owned(), value).is_some() {
            return Err("duplicate option".into());
        }
    }
    let get = |name: &str| flags.get(name).ok_or_else(|| format!("missing {name}"));
    if command == "fingerprint-request" {
        output(client_submit::fingerprint_request(Path::new(get(
            "--request",
        )?))?)?;
        return Ok(());
    }
    if command == "prepare-transaction" {
        let report = server_runtime()?.block_on(client_submit::prepare_transaction(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--input")?),
            Path::new(get("--output")?),
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "check-transaction" {
        let report = match (flags.get("--report-view"), flags.get("--report-generation")) {
            (None, None) => None,
            (Some(view), Some(generation)) => {
                let view_id = Id::new(view.to_str().ok_or("--report-view requires a UUID")?)?;
                let generation = unsigned_decimal(generation, "--report-generation")?;
                if generation.get() == 0 {
                    return Err("--report-generation requires a positive integer".into());
                }
                Some(ReportSelector {
                    view_id,
                    generation,
                })
            }
            _ => return Err("--report-view and --report-generation must be used together".into()),
        };
        let report = server_runtime()?.block_on(client_submit::check_transaction(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--client-dir")?),
            Path::new(get("--request")?),
            report.as_ref(),
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "inspect-client" {
        output(server_runtime()?.block_on(client_submit::inspect_client(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--client-dir")?),
        ))?)?;
        return Ok(());
    }
    if command == "list-producer-slots" {
        output(
            server_runtime()?.block_on(client_submit::list_producer_slots(Path::new(get(
                "--runtime-dir",
            )?)))?,
        )?;
        return Ok(());
    }
    if command == "list-workspace-reapplications" {
        let report = server_runtime()?.block_on(live_workspace::list_reapplications(Path::new(
            get("--runtime-dir")?,
        )))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "inspect-workspace-reapplication" {
        let report = server_runtime()?.block_on(live_workspace::inspect_reapplication(
            Path::new(get("--runtime-dir")?),
            get("--review")?,
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "check-gateway-receipt" {
        let report = server_runtime()?.block_on(crate::gateway::receipt_file::check(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--receipt")?),
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "checkpoint-profile" {
        let runtime = required_live_runtime_path(&flags)?;
        let report =
            server_runtime()?.block_on(live_workspace::read_checkpoint_profile(&runtime))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "writer-pressure" {
        let runtime = required_live_runtime_path(&flags)?;
        let include_sources = match flags.get("--sources") {
            None => false,
            Some(value) if value == "yes" => true,
            _ => return Err("--sources must be yes".into()),
        };
        match (flags.get("--interval-ms"), flags.get("--count")) {
            (None, None) => {
                let report = server_runtime()?
                    .block_on(crate::writer_pressure::read(&runtime, include_sources))?;
                output(serde_json::to_value(report)?)?;
            }
            (Some(interval), Some(count)) => {
                let interval = unsigned_decimal(interval, "--interval-ms")?.get();
                let count = unsigned_decimal(count, "--count")?.get();
                if !(100..=60_000).contains(&interval) || !(1..=3_600).contains(&count) {
                    return Err("writer-pressure sampling needs --interval-ms from 100 through 60000 and --count from 1 through 3600".into());
                }
                server_runtime()?.block_on(crate::writer_pressure::watch(
                    &runtime,
                    include_sources,
                    Duration::from_millis(interval),
                    count,
                ))?;
            }
            _ => {
                return Err(
                    "writer-pressure sampling requires both --interval-ms and --count".into(),
                );
            }
        }
        return Ok(());
    }
    if matches!(command, "status" | "checkpoint") {
        let require_ready = match flags.get("--require-ready") {
            None => false,
            Some(value) if value == "yes" => true,
            Some(_) => return Err("use --require-ready yes".into()),
        };
        let include_profile = match flags.get("--profile") {
            None => false,
            Some(value) if value == "yes" => true,
            Some(_) => return Err("use --profile yes".into()),
        };
        let wait_option = match (
            flags.contains_key("--wait-ready"),
            flags.contains_key("--wait-readable"),
        ) {
            (true, false) => Some(("--wait-ready", live_workspace::WaitFor::Write)),
            (false, true) => Some(("--wait-readable", live_workspace::WaitFor::Read)),
            (false, false) => None,
            (true, true) => {
                return Err("choose --wait-ready SECONDS or --wait-readable SECONDS".into());
            }
        };
        let wait = wait_option
            .map(|(flag, target)| positive_wait(&flags[flag], flag).map(|wait| (target, wait)))
            .transpose()?;
        if require_ready && wait.is_some() {
            return Err(
                "choose --require-ready yes, --wait-ready SECONDS or --wait-readable SECONDS"
                    .into(),
            );
        }
        let fence = status_fence(&flags)?;
        if let Some(runtime) = live_runtime_path(&flags)? {
            let executor = server_runtime()?;
            let report = if command == "checkpoint" {
                serde_json::to_value(
                    executor.block_on(live_workspace::checkpoint(&runtime, include_profile))?,
                )?
            } else if let Some((target, wait)) = wait {
                serde_json::to_value(
                    executor
                        .block_on(live_workspace::wait_status(&runtime, wait, target, &fence))?,
                )?
            } else {
                serde_json::to_value(executor.block_on(live_workspace::read(
                    &runtime,
                    require_ready,
                    &fence,
                ))?)?
            };
            output(report)?;
            return Ok(());
        }
        if include_profile {
            return Err("--profile needs --runtime-dir".into());
        }
        if require_ready {
            return Err("--require-ready needs --runtime-dir or --service-config".into());
        }
        if let Some((flag, _)) = wait_option {
            return Err(format!("{flag} needs --runtime-dir or --service-config").into());
        }
        if fence.is_fenced() {
            return Err(
                "--expect-instance and --min-commit need --runtime-dir or --service-config".into(),
            );
        }
    }
    if command == "compare-results" {
        let format = match flags.get("--format").map(|format| format.to_str()) {
            None | Some(Some("ndjson")) => snapshot_export::ComparisonFormat::Ndjson,
            Some(Some("csv")) => snapshot_export::ComparisonFormat::Csv,
            _ => return Err("use --format ndjson or csv".into()),
        };
        let primary_key = flags
            .get("--primary-key")
            .map(|name| name.to_str().ok_or("primary key name must be UTF-8"))
            .transpose()?;
        let change = flags
            .get("--change")
            .map(|value| match value.to_str() {
                Some("added") => Ok(snapshot_export::ComparisonChange::Added),
                Some("removed") => Ok(snapshot_export::ComparisonChange::Removed),
                Some("updated") => Ok(snapshot_export::ComparisonChange::Updated),
                _ => Err("use --change added, removed or updated"),
            })
            .transpose()?;
        if change.is_some() && primary_key.is_none() {
            return Err("--change needs --primary-key".into());
        }
        output(snapshot_export::compare(
            Path::new(get("--before")?),
            Path::new(get("--after")?),
            Path::new(get("--output")?),
            format,
            primary_key.map(|name| snapshot_export::KeyedComparison { name, change }),
        )?)?;
        return Ok(());
    }
    if command == "validate-query" {
        let report = server_runtime()?.block_on(view_cli::validate(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--input")?),
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "prepare-view" {
        let mode = match flags.get("--new-name") {
            Some(name) => {
                if flags.contains_key("--view") || flags.contains_key("--view-name") {
                    return Err("choose exactly one of --new-name, --view or --view-name".into());
                }
                view_cli::PrepareView::Build(rowvane_core::Identifier::new(
                    name.to_str().ok_or("view name must be UTF-8")?,
                    true,
                )?)
            }
            None => view_cli::PrepareView::Replace(view_selector(&flags)?),
        };
        let request = server_runtime()?.block_on(view_cli::prepare(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--input")?),
            mode,
        ))?;
        let report = match flags.get("--output") {
            Some(path) => request.publish(Path::new(path))?,
            None => serde_json::to_value(request)?,
        };
        output(report)?;
        return Ok(());
    }
    if command == "export-view-sql" {
        let report = server_runtime()?.block_on(view_cli::export_saved_sql(
            Path::new(get("--runtime-dir")?),
            view_selector(&flags)?,
            Path::new(get("--output")?),
            plaintext_consent(flags.get("--confirm-plaintext"))?,
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "preview-query" {
        let report = server_runtime()?.block_on(view_cli::preview(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--input")?),
            plaintext_consent(flags.get("--confirm-plaintext"))?,
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "inspect-table" {
        let table = Id::new(get("--table")?.to_str().ok_or("table ID must be UTF-8")?)?;
        let input = match (
            flags.get("--key-file"),
            flags.get("--after-key-file"),
            flags.get("--after"),
        ) {
            (Some(file), None, None) => Some(table_cli::Input::Lookup(Path::new(file))),
            (None, Some(file), None) => Some(table_cli::Input::AfterKey(Path::new(file))),
            (None, None, Some(file)) => Some(table_cli::Input::Continuation(Path::new(file))),
            (None, None, None) => None,
            _ => return Err("choose one of --key-file, --after-key-file or --after".into()),
        };
        let report = server_runtime()?.block_on(table_cli::inspect(
            Path::new(get("--runtime-dir")?),
            table,
            input,
            plaintext_consent(flags.get("--confirm-plaintext"))?,
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "list-sources" {
        let route = match flags.get("--watermarks") {
            None => "/api/v1/sources",
            Some(value) if value == "yes" => crate::source_handoff::CLOCK_INVENTORY,
            Some(_) => return Err("use --watermarks yes to include effective source clocks".into()),
        };
        let route = match flags.get("--rolling-clocks") {
            None => route,
            Some(value) if value == "yes" => crate::source_handoff::ROLLING_INVENTORY,
            Some(_) => {
                return Err("use --rolling-clocks yes to include logical rolling clocks".into());
            }
        };
        let runtime = client_submit::open_private_directory(Path::new(get("--runtime-dir")?))?;
        let client = client_submit::Client::new(client_submit::read_session(&runtime)?)?;
        output(server_runtime()?.block_on(client.checked_get_large(route))?)?;
        return Ok(());
    }
    if matches!(command, "draft-csv-schema" | "profile-csv-snapshot") {
        let input = Path::new(get("--input")?);
        let name = Identifier::new(
            get("--table-name")?
                .to_str()
                .ok_or("table name must be UTF-8")?,
            true,
        )?;
        let key = Identifier::new(
            get("--primary-key")?
                .to_str()
                .ok_or("primary key must be UTF-8")?,
            true,
        )?;
        output(if command == "draft-csv-schema" {
            ingest::draft_csv_schema(input, name, key, flags.get("--output").map(Path::new))?
        } else {
            let include_key_issues = match flags.get("--key-issues") {
                None => false,
                Some(value) if value == "yes" => true,
                Some(_) => {
                    return Err(
                        "use --key-issues yes to include physical key issue locations".into(),
                    );
                }
            };
            ingest::profile_csv_snapshot(
                input,
                name,
                key,
                flags.get("--schema-output").map(Path::new),
                include_key_issues,
            )?
        })?;
        return Ok(());
    }
    if command == "diagnose-csv-snapshot" {
        output(ingest::diagnose_csv_snapshot(
            Path::new(get("--schema")?),
            Path::new(get("--input")?),
        )?)?;
        return Ok(());
    }
    if command == "compare-csv-snapshots" {
        output(ingest::compare_csv_snapshots(
            Path::new(get("--schema")?),
            Path::new(get("--before")?),
            Path::new(get("--after")?),
        )?)?;
        return Ok(());
    }
    if command == "prepare-csv-snapshot" {
        let plan = ingest::prepare_csv_snapshot(
            Path::new(get("--schema")?),
            Path::new(get("--input")?),
            requested_batch_rows(flags.get("--batch-rows"))?.unwrap_or(1),
        )?;
        let report = match flags.get("--output") {
            Some(path) => plan.publish(Path::new(path))?,
            None => serde_json::to_value(plan)?,
        };
        output(report)?;
        return Ok(());
    }
    if command == "review-csv-snapshot" {
        let bind_plan = match flags.get("--bind-plan") {
            None => false,
            Some(value) if value == "yes" => true,
            Some(_) => {
                return Err("use --bind-plan yes to attach the prepared plan fingerprint".into());
            }
        };
        output(ingest::review_csv_snapshot(
            Path::new(get("--plan")?),
            Path::new(get("--input")?),
            bind_plan,
        )?)?;
        return Ok(());
    }
    if command == "prepare-source-batch" {
        let binding = server_runtime()?.block_on(source_cli::prepare_source_batch(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--request")?),
            Path::new(get("--output")?),
        ))?;
        output(serde_json::to_value(binding)?)?;
        return Ok(());
    }
    if command == "submit-source-batch" {
        let receipt = server_runtime()?.block_on(source_cli::submit_source_batch(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--request")?),
            Path::new(get("--binding")?),
        ))?;
        output(serde_json::to_value(receipt)?)?;
        return Ok(());
    }
    if command == "check-source-batch" {
        let report = server_runtime()?.block_on(source_cli::check_source_batch(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--request")?),
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if matches!(command, "source-control" | "source-clock") {
        let runtime = Path::new(get("--runtime-dir")?);
        let request = Path::new(get("--request")?);
        let receipt = if command == "source-clock" {
            server_runtime()?.block_on(source_cli::clock(runtime, request))?
        } else {
            server_runtime()?.block_on(source_cli::control(
                runtime,
                request,
                flags.get("--after-check").map(Path::new),
            ))?
        };
        output(serde_json::to_value(receipt)?)?;
        return Ok(());
    }
    if command == "check-source-control" {
        let result = server_runtime()?.block_on(source_cli::check_control(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--request")?),
        ))?;
        output(serde_json::to_value(result)?)?;
        return Ok(());
    }
    if command == "prepare-source-clock" {
        let source = Id::new(get("--source")?.to_str().ok_or("source ID must be UTF-8")?)?;
        let time = get("--time")?
            .to_str()
            .ok_or("rolling time must be UTF-8")?;
        let time = Value::parse_timestamp_utc(time)
            .or_else(|_| Value::parse_timestamp_text(time))
            .map_err(|_| "use signed Unix microseconds or a timestamp with an explicit offset")?;
        let request = server_runtime()?.block_on(source_cli::prepare_clock(
            Path::new(get("--runtime-dir")?),
            source,
            time,
        ))?;
        output(serde_json::to_value(request)?)?;
        return Ok(());
    }
    if command == "check-source-clock" {
        let view_id = Id::new(
            get("--report-view")?
                .to_str()
                .ok_or("--report-view requires a UUID")?,
        )?;
        let generation = unsigned_decimal(get("--report-generation")?, "--report-generation")?;
        if generation.get() == 0 {
            return Err("--report-generation requires a positive integer".into());
        }
        let check = server_runtime()?.block_on(source_cli::check_clock(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--request")?),
            ReportSelector {
                view_id,
                generation,
            },
        ))?;
        output(serde_json::to_value(check)?)?;
        return Ok(());
    }
    if command == "inspect-source-key" {
        let source = Id::new(get("--source")?.to_str().ok_or("source ID must be UTF-8")?)?;
        let result = server_runtime()?.block_on(source_cli::inspect_source_key(
            Path::new(get("--runtime-dir")?),
            source,
            Path::new(get("--key-file")?),
        ))?;
        output(serde_json::to_value(result)?)?;
        return Ok(());
    }
    if matches!(
        command,
        "inspect-import" | "source-status" | "prepare-source-control"
    ) {
        let source = Id::new(get("--source")?.to_str().ok_or("source ID must be UTF-8")?)?;
        let partition = get("--partition")?
            .to_str()
            .and_then(|value| value.parse::<u32>().ok())
            .filter(|&partition| partition < 32)
            .ok_or("partition must be an integer from 0 through 31")?;
        let runtime = Path::new(get("--runtime-dir")?);
        let executor = server_runtime()?;
        let result = match command {
            "source-status" => serde_json::to_value(
                executor.block_on(source_cli::status(runtime, source, partition))?,
            )?,
            "prepare-source-control" => {
                let action = match (flags.get("--watermark"), flags.get("--end-partition")) {
                    (Some(value), None) => {
                        let time = value.to_str().ok_or("watermark must be UTF-8")?;
                        let watermark = Value::parse_timestamp_utc(time)
                            .or_else(|_| Value::parse_timestamp_text(time))
                            .map_err(|_| "use signed Unix microseconds or a timestamp with an explicit offset")?;
                        SourceControlAction::AdvanceWatermark { watermark }
                    }
                    (None, Some(value)) if value == "yes" => SourceControlAction::EndPartition,
                    _ => return Err("choose --watermark TIME or --end-partition yes".into()),
                };
                serde_json::to_value(executor.block_on(source_cli::prepare_control(
                    runtime, source, partition, action,
                ))?)?
            }
            _ => executor.block_on(ingest::inspect_import(runtime, &source, partition))?,
        };
        output(result)?;
        return Ok(());
    }
    if command == "convert-results" {
        let input = Path::new(get("--input")?);
        let path = Path::new(get("--output")?);
        let batch_rows = requested_batch_rows(flags.get("--batch-rows"))?;
        let target = match (
            flags.get("--table-id"),
            flags.get("--table-name"),
            flags.get("--source"),
        ) {
            (None, None, None) if batch_rows.is_none() => None,
            (Some(table), Some(name), Some(source)) => Some(snapshot_export::SnapshotDestination {
                table_id: Id::new(table.to_str().ok_or("table ID must be UTF-8")?)?,
                table_name: Identifier::new(
                    name.to_str().ok_or("table name must be UTF-8")?,
                    true,
                )?,
                source_id: Id::new(source.to_str().ok_or("source ID must be UTF-8")?)?,
                batch_rows,
            }),
            _ => return Err("supply --table-id, --table-name and --source together".into()),
        };
        let result = match flags.get("--format").map(|format| format.to_str()) {
            None | Some(Some("csv"))
                if !flags.contains_key("--primary-key") && target.is_none() =>
            {
                snapshot_export::convert(input, path)?
            }
            Some(Some("csv_snapshot")) => snapshot_export::convert_snapshot(
                input,
                path,
                get("--primary-key")?
                    .to_str()
                    .ok_or("primary key name must be UTF-8")?,
                target,
            )?,
            _ => return Err("use csv, or csv_snapshot with --primary-key NAME".into()),
        };
        output(result)?;
        return Ok(());
    }
    if command == "verify-report-pair" {
        let report = snapshot_export::verify_report_pair(
            Path::new(get("--input")?),
            flags.get("--expect-request").map(Path::new),
        )?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "convert-report-pair" {
        let report = snapshot_export::convert_report_pair(
            Path::new(get("--input")?),
            get("--name")?,
            flags.get("--expect-request").map(Path::new),
        )?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "verify-results" {
        let expected_digest = flags
            .get("--sha256")
            .map(|value| {
                value
                    .to_str()
                    .filter(|digest| client_submit::is_digest(digest))
                    .ok_or("--sha256 requires 64 lowercase hexadecimal digits")
            })
            .transpose()?;
        let expected_decimal = |flag| {
            flags
                .get(flag)
                .map(|value| unsigned_decimal(value, flag))
                .transpose()
        };
        let completion = snapshot_export::verify_results(
            Path::new(get("--input")?),
            snapshot_export::ExportExpectation {
                sha256: expected_digest,
                instance_id: expected_id(&flags, "--expect-instance")?,
                view_id: expected_id(&flags, "--expect-view")?,
                generation: expected_decimal("--expect-generation")?,
                min_commit: expected_decimal("--min-commit")?,
            },
        )?;
        let document = serde_json::to_value(completion)?;
        if let Some(path) = flags.get("--output") {
            snapshot_export::ResultFile::write_json(Path::new(path), &document).map_err(|_| {
                rowvane_core::Error::new(
                    "EXPORT_VERIFICATION_DESTINATION",
                    "could not publish verification at a new owner-only path",
                )
            })?;
        }
        output(document)?;
        return Ok(());
    }
    if command == "prepare-import" {
        let table = table_selector(&flags)?;
        let source = Id::new(get("--source")?.to_str().ok_or("source ID must be UTF-8")?)?;
        let format = match get("--format")?.to_str() {
            Some("csv") => ingest::Encoding::Csv,
            Some("ndjson") => ingest::Encoding::Ndjson,
            Some("csv_snapshot") => ingest::Encoding::CsvSnapshot,
            _ => return Err("use --format csv, ndjson or csv_snapshot".into()),
        };
        let mode = match get("--mode")?.to_str() {
            Some("versioned") => SourceMode::Versioned,
            Some("arrival_order") => SourceMode::ArrivalOrder,
            _ => return Err("use --mode versioned or arrival_order".into()),
        };
        let batch_rows = requested_batch_rows(flags.get("--batch-rows"))?;
        let decimal_flag = |flag| unsigned_decimal(get(flag)?, flag);
        let series = match (
            flags.get("--segment"),
            flags.get("--previous-offset"),
            flags.get("--next-segment"),
        ) {
            (None, None, None) => None,
            (None, None, Some(value)) if value == "yes" => Some(ingest::PrepareSeries::Next),
            (None, None, Some(_)) => return Err("use --next-segment yes".into()),
            (_, _, Some(_)) => {
                return Err(
                    "--next-segment cannot be combined with explicit segment options".into(),
                );
            }
            (Some(_), Some(_), None) => {
                Some(ingest::PrepareSeries::Explicit(ingest::SeriesBoundary {
                    segment: decimal_flag("--segment")?,
                    previous_offset: decimal_flag("--previous-offset")?,
                }))
            }
            _ => return Err("use --segment and --previous-offset together".into()),
        };
        let document = server_runtime()?.block_on(ingest::prepare_import(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--input")?),
            ingest::PrepareOptions {
                table,
                source_id: source,
                format,
                mode,
                batch_rows,
                series,
            },
        ))?;
        if let Some(path) = flags.get("--output") {
            snapshot_export::ResultFile::write_json(Path::new(path), &document).map_err(|_| {
                rowvane_core::Error::new(
                    "IMPORT_MANIFEST_DESTINATION",
                    "could not publish the manifest at a new owner-only path",
                )
            })?;
        }
        output(document)?;
        return Ok(());
    }
    if matches!(command, "ingest-live-file" | "check-import") {
        let runtime = Path::new(get("--runtime-dir")?);
        let manifest = manifest_input(&flags)?;
        let input = Path::new(get("--input")?);
        let executor = server_runtime()?;
        let report = if command == "check-import" {
            let capacity = match flags.get("--include-key-capacity") {
                None => false,
                Some(value) if value == "yes" => true,
                Some(_) => {
                    return Err(
                        "use --include-key-capacity yes to check retained key capacity".into(),
                    );
                }
            };
            executor.block_on(ingest::check_import(runtime, manifest, input, capacity))?
        } else {
            executor.block_on(ingest::run_live(runtime, manifest, input))?
        };
        output(report)?;
        return Ok(());
    }
    if command == "check-csv-import" {
        output(server_runtime()?.block_on(ingest::check_csv_import(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--plan")?),
            Path::new(get("--input")?),
        ))?)?;
        return Ok(());
    }
    if command == "compare-catalog" {
        output(catalog_compare::compare(
            Path::new(get("--before")?),
            Path::new(get("--after")?),
        )?)?;
        return Ok(());
    }
    if matches!(command, "check-catalog" | "apply-catalog") {
        let runtime = Path::new(get("--runtime-dir")?);
        let manifest = match manifest_input(&flags)? {
            ingest::ManifestInput::File(path) => catalog_apply::Manifest::read(path)?,
            ingest::ManifestInput::SnapshotPlan(path) => {
                ingest::read_csv_snapshot_plan(path)?.catalog
            }
        };
        let executor = server_runtime()?;
        let report = if command == "check-catalog" {
            serde_json::to_value(executor.block_on(catalog_apply::check(runtime, manifest))?)?
        } else {
            serde_json::to_value(executor.block_on(catalog_apply::apply(runtime, manifest))?)?
        };
        output(report)?;
        return Ok(());
    }
    if command == "table-schema" {
        let report = server_runtime()?.block_on(catalog_apply::table_schema(
            Path::new(get("--runtime-dir")?),
            table_selector(&flags)?,
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if matches!(command, "describe-table" | "describe-view") {
        let target = if command == "describe-table" {
            table_selector(&flags)?.into()
        } else {
            view_selector(&flags)?.into()
        };
        let report = server_runtime()?.block_on(catalog_dependencies::describe(
            Path::new(get("--runtime-dir")?),
            target,
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "list-tables" {
        let report = server_runtime()?
            .block_on(catalog_apply::list_tables(Path::new(get("--runtime-dir")?)))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "add-column" {
        let receipt = server_runtime()?.block_on(catalog_apply::add_column(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--request")?),
        ))?;
        output(serde_json::to_value(receipt)?)?;
        return Ok(());
    }
    if command == "check-add-column" {
        let report = server_runtime()?.block_on(schema_migration_check::check(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--request")?),
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if matches!(command, "build-view" | "replace-view") {
        let change = if command == "build-view" {
            catalog_apply::ViewChange::Build
        } else {
            catalog_apply::ViewChange::Replace
        };
        let receipt = server_runtime()?.block_on(catalog_apply::change_view(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--request")?),
            change,
        ))?;
        output(serde_json::to_value(receipt)?)?;
        return Ok(());
    }
    if command == "export-catalog" {
        let report = server_runtime()?.block_on(catalog_apply::export(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--output")?),
            plaintext_consent(flags.get("--confirm-plaintext"))?,
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "list-views" {
        let inventory =
            server_runtime()?.block_on(view_cli::list(Path::new(get("--runtime-dir")?)))?;
        output(serde_json::to_value(inventory)?)?;
        return Ok(());
    }
    if command == "watch-workspace" {
        let interval = flags
            .get("--interval-ms")
            .map(|raw| unsigned_decimal(raw, "--interval-ms").map(DecimalU64::get))
            .transpose()?
            .unwrap_or(1000);
        if !(100..=60_000).contains(&interval) {
            return Err("--interval-ms must be from 100 through 60000".into());
        }
        let runtime = required_live_runtime_path(&flags)?;
        server_runtime()?.block_on(live_workspace::watch(
            &runtime,
            live_workspace::WatchOptions {
                fence: status_fence(&flags)?,
                wait: flags
                    .get("--wait-readable")
                    .map(|value| positive_wait(value, "--wait-readable"))
                    .transpose()?,
                interval: Duration::from_millis(interval),
                count: watch_count(&flags)?,
            },
        ))?;
        return Ok(());
    }
    if command == "watch-view" {
        let view = view_selector(&flags)?;
        let fence = status_fence(&flags)?;
        let preview = flags
            .get("--preview")
            .map(|raw| {
                raw.to_str()
                    .and_then(|value| value.parse::<usize>().ok())
                    .filter(|&value| value <= crate::api::MAX_VIEW_PREVIEW)
                    .ok_or("preview must be an integer from 0 through 100")
            })
            .transpose()?
            .unwrap_or(0);
        let runtime = required_live_runtime_path(&flags)?;
        let include_resume_token = match flags.get("--include-resume-token") {
            None => false,
            Some(value) if value == "yes" => true,
            Some(_) => return Err("use --include-resume-token yes to include resume tokens".into()),
        };
        server_runtime()?.block_on(watch_view::watch(
            &runtime,
            &view,
            watch_view::WatchOptions {
                preview,
                limit: watch_count(&flags)?,
                consent: plaintext_consent(flags.get("--confirm-plaintext"))?,
                expected_instance: fence.instance,
                expected_generation: expected_generation(&flags)?,
                minimum_commit: fence.minimum_commit,
                wait_readable: flags
                    .get("--wait-readable")
                    .map(|value| positive_wait(value, "--wait-readable"))
                    .transpose()?,
                after_commit: flags
                    .get("--after-commit")
                    .map(|value| unsigned_decimal(value, "--after-commit"))
                    .transpose()?,
                resume_token: flags
                    .get("--resume-token")
                    .map(|path| watch_view::ResumeToken::read(Path::new(path)))
                    .transpose()?,
                include_resume_token,
            },
        ))?;
        return Ok(());
    }
    if command == "export-live-results" {
        let mut view = view_selector(&flags)?;
        let fence = status_fence(&flags)?;
        let runtime = required_live_runtime_path(&flags)?;
        let name = get("--name")?;
        let options = snapshot_export::ExportOptions {
            consent: plaintext_consent(flags.get("--confirm-plaintext"))?,
            include_lineage: match flags.get("--include-lineage") {
                None => false,
                Some(value) if value == "yes" => true,
                Some(_) => return Err("use --include-lineage yes to include write lineage".into()),
            },
        };
        let expected_generation = expected_generation(&flags)?;
        let after = flags.get("--after").map(Path::new);
        let after_write = flags.get("--after-write").map(Path::new);
        let wait = match (flags.get("--wait-for"), flags.get("--timeout"), after, after_write) {
            (Some(requirements), Some(seconds), None, None) => {
                Some((Path::new(requirements), source_timeout(seconds)?))
            }
            (None, None, _, _) => None,
            _ if after_write.is_some() => return Err("use --after PROOF and/or --after-write PROOF, or --wait-for REQUIREMENTS with --timeout".into()),
            _ => return Err("use --after PROOF or --wait-for REQUIREMENTS with --timeout".into()),
        };
        let manifest = server_runtime()?.block_on(async {
            let source = match wait {
                Some((requirements, duration)) => Some(
                    snapshot_export::wait_for_export(
                        &runtime,
                        requirements,
                        duration,
                        name,
                        options,
                        &mut view,
                        expected_generation,
                    )
                    .await?,
                ),
                None => after.map(source_handoff::SourceProof::read).transpose()?,
            };
            let write = after_write.map(WriteProof::read).transpose()?;
            let guard = match (source.as_ref(), write.as_ref()) {
                (Some(source), Some(write)) => {
                    Some(snapshot_export::ExportGuard::Both(source, write))
                }
                (Some(source), None) => Some(snapshot_export::ExportGuard::Source(source)),
                (None, Some(write)) => Some(snapshot_export::ExportGuard::Write(write)),
                (None, None) => None,
            };
            snapshot_export::export_live(
                &runtime,
                &view,
                name,
                options,
                guard,
                expected_generation,
                &fence,
            )
            .await
        })?;
        output(serde_json::to_value(manifest)?)?;
        return Ok(());
    }
    if command == "export-live-report-pair" {
        let fence = status_fence(&flags)?;
        let runtime = required_live_runtime_path(&flags)?;
        let after = flags.get("--after").map(Path::new);
        let after_write = flags.get("--after-write").map(Path::new);
        if after.is_some() && after_write.is_some() {
            return Err("use one of --after PROOF or --after-write PROOF".into());
        }
        let source = after.map(source_handoff::SourceProof::read).transpose()?;
        let write = after_write.map(WriteProof::read).transpose()?;
        let guard = source
            .as_ref()
            .map(snapshot_export::ExportGuard::Source)
            .or_else(|| write.as_ref().map(snapshot_export::ExportGuard::Write));
        let report = server_runtime()?.block_on(snapshot_export::export_report_pair(
            &runtime,
            Path::new(get("--request")?),
            get("--name")?,
            plaintext_consent(flags.get("--confirm-plaintext"))?,
            guard,
            &fence,
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "export-table-csv" {
        let runtime = required_live_runtime_path(&flags)?;
        let table = expected_id(&flags, "--table")?.ok_or("missing --table")?;
        output(
            server_runtime()?.block_on(snapshot_export::export_table_csv(
                &runtime,
                &table,
                get("--name")?,
                plaintext_consent(flags.get("--confirm-plaintext"))?,
                &status_fence(&flags)?,
            ))?,
        )?;
        return Ok(());
    }
    if command == "prepare-write-proof" {
        let document = server_runtime()?.block_on(client_submit::prepare_write_proof(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--client-dir")?),
            Path::new(get("--output")?),
        ))?;
        output(document)?;
        return Ok(());
    }
    if command == "check-write-proof" {
        let report = server_runtime()?.block_on(write_proof::check(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--proof")?),
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if command == "wait-source" {
        let proof = server_runtime()?.block_on(source_handoff::wait(
            &required_live_runtime_path(&flags)?,
            Path::new(get("--requirements")?),
            source_timeout(get("--timeout")?)?,
        ))?;
        let document = serde_json::to_value(proof)?;
        if let Some(path) = flags.get("--output") {
            snapshot_export::ResultFile::write_json(Path::new(path), &document).map_err(|_| {
                rowvane_core::Error::new(
                    "SOURCE_PROOF_DESTINATION",
                    "could not publish the proof at a new owner-only path",
                )
            })?;
        }
        output(document)?;
        return Ok(());
    }
    if command == "check-source-progress" {
        let report = server_runtime()?.block_on(crate::source_handoff::check(
            &required_live_runtime_path(&flags)?,
            Path::new(get("--requirements")?),
        ))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if matches!(command, "submit" | "register-client" | "retire-client") {
        let action = match command {
            "register-client" => {
                let key = match (flags.get("--slot"), flags.get("--generation")) {
                    (None, None) => None,
                    (Some(slot), Some(generation)) => {
                        Some(client_submit::parse_slot(slot, generation)?)
                    }
                    _ => {
                        return Err(
                            "provide both --slot and --generation for managed registration".into(),
                        );
                    }
                };
                client_submit::Action::Register(key)
            }
            "retire-client" => client_submit::Action::Retire,
            _ => client_submit::Action::Submit(flags.get("--request").map(Path::new)),
        };
        let receipt = server_runtime()?.block_on(client_submit::run(
            Path::new(get("--runtime-dir")?),
            Path::new(get("--client-dir")?),
            action,
        ))?;
        output(receipt)?;
        return Ok(());
    }
    if command == "prepare-service" {
        if get("--format")? != "systemd-user" {
            return Err("use --format systemd-user to prepare a user service".into());
        }
        crate::service_unit::prepare(
            Path::new(get("--config")?),
            flags.get("--output").map(Path::new),
            expected_id(&flags, "--expect-instance")?.as_ref(),
        )?;
        return Ok(());
    }
    if command == "init-workspace" {
        let bind = flags
            .get("--bind")
            .map(|value| {
                value
                    .to_str()
                    .ok_or("bind must be numeric IP:port")?
                    .parse::<SocketAddr>()
                    .map_err(|_| "bind must be numeric IP:port")
            })
            .transpose()?
            .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0)));
        let gateway = match flags.get("--gateway").and_then(|value| value.to_str()) {
            Some("yes") => true,
            Some("no") => false,
            None if !flags.contains_key("--gateway") => false,
            _ => return Err("use --gateway yes to create a delivery gateway directory".into()),
        };
        let seed = match (flags.get("--catalog-manifest"), flags.get("--sample")) {
            (Some(path), None) => workspace_init::Seed::Catalog(Path::new(path)),
            (None, Some(name)) if name == "revenue" => workspace_init::Seed::Revenue,
            (None, Some(_)) => return Err("unknown sample; use revenue".into()),
            (Some(_), Some(_)) => return Err("choose one of --catalog-manifest or --sample".into()),
            (None, None) => workspace_init::Seed::Empty,
        };
        let initialized = workspace_init::initialize(
            Path::new(get("--workspace-dir")?),
            bind,
            gateway,
            flags.get("--console-dir").map(Path::new),
            seed,
        )?;
        output(serde_json::to_value(initialized)?)?;
        return Ok(());
    }
    if command == "doctor" && flags.len() == 1 && flags.contains_key("--runtime-dir") {
        let report =
            server_runtime()?.block_on(doctor::live::read(Path::new(get("--runtime-dir")?)))?;
        output(serde_json::to_value(report)?)?;
        return Ok(());
    }
    if matches!(command, "serve" | "doctor") && flags.contains_key("--config") && flags.len() != 1 {
        return Err("use --config alone or supply explicit server options".into());
    }
    let prepare_restore = match flags.get("--prepare-startup") {
        Some(value) if value == "yes" => true,
        Some(_) => {
            return Err(
                "use --prepare-startup yes to create a restore runtime and configuration".into(),
            );
        }
        None => false,
    };
    if command == "restore-workspace" && flags.contains_key("--console-dir") && !prepare_restore {
        return Err("use --prepare-startup yes with --console-dir".into());
    }
    let service_path = flags.get("--service-config");
    let service_instance = if command == "serve" && service_path.is_some() {
        expected_id(&flags, "--expect-instance")?
    } else {
        if matches!(command, "serve" | "doctor") && flags.contains_key("--expect-instance") {
            return Err("use --expect-instance with serve --service-config".into());
        }
        None
    };
    let config = if let Some(path) = service_path {
        if flags.len() != 1 + usize::from(service_instance.is_some()) {
            return Err("use --service-config separately from other server options".into());
        }
        Some(crate::service_unit::checked_config(Path::new(path))?)
    } else {
        flags
            .get("--config")
            .map(|path| ServeConfig::read(Path::new(path)))
            .transpose()
            .map_err(|error| {
                if command == "doctor" {
                    "cannot read configuration; check the path and supply a valid server JSON file"
                        .into()
                } else {
                    error
                }
            })?
    };
    if command == "doctor" {
        let config = server_config(config, &flags)?;
        let (ok, report) = server_runtime()?.block_on(doctor::diagnose(&config));
        output(report)?;
        return if ok {
            Ok(())
        } else {
            Err("one or more preflight checks failed".into())
        };
    }
    let data_dir = || {
        flags
            .get("--data-dir")
            .map(Path::new)
            .or_else(|| config.as_ref().map(|config| config.data_dir.as_path()))
            .ok_or("missing --data-dir")
    };
    let mut options = config
        .as_ref()
        .map(|config| config.limits.store_options())
        .unwrap_or_default();
    let key_file = config
        .as_ref()
        .and_then(|config| config.key_file.as_deref());
    let restore_key = if prepare_restore {
        key_file.map(crate::keyfile::anchored_path).transpose()?
    } else {
        None
    };
    let key_file = restore_key.as_deref().or(key_file);
    if let Some(path) = key_file
        && command != "init"
    {
        options.workspace_key = Some(crate::keyfile::unlock(path, data_dir().ok())?);
    }
    let backup_limits = BackupLimits {
        max_staged_bytes: options.limits.max_staged_bytes,
        ..BackupLimits::default()
    };
    let mut comparison_options = options.clone();
    if let Some(path) = flags.get("--comparison-key-file") {
        get("--comparison-package")?;
        comparison_options.workspace_key = Some(crate::keyfile::unlock(
            Path::new(path),
            Some(Path::new(get("--workspace-dir")?)),
        )?);
    }
    let comparison = flags
        .get("--comparison-package")
        .map(|path| ComparisonPackage {
            path: Path::new(path),
            options: &comparison_options,
        });
    match command {
        "serve" => server_runtime()?.block_on(serve(
            server_config(config, &flags)?,
            options,
            service_instance,
        ))?,
        "init" => {
            let id = Id::new(&session::random_id()?)?;
            if let Some(path) = key_file {
                options.workspace_key = Some(crate::keyfile::create(path, data_dir()?, &id)?);
            }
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
            if options.workspace_key.is_some()
                && flags
                    .get("--confirm-plaintext")
                    .and_then(|value| value.to_str())
                    != Some("yes")
            {
                return Err("this writes an unencrypted result file at the selected path. Use --confirm-plaintext yes to proceed.".into());
            }
            let directory = data_dir()?;
            let view = Id::new(get("--view")?.to_str().ok_or("view ID must be UTF-8")?)?;
            let source = ColdSource::open_with_options(directory, &options)?;
            let manifest = snapshot_export::export_files(
                &source,
                directory,
                view,
                Path::new(get("--output")?),
            )?;
            output(serde_json::to_value(manifest)?)?;
        }
        "status" | "inspect-log" | "export-diagnostics" => {
            let source = ColdSource::open_with_options(data_dir()?, &options)?;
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
                "encrypted_storage":source.workspace_key().is_some(),
                "storage_key_id":source.workspace_key().map(|key| format!("{:032x}", u128::from_be_bytes(key.id()))),
            }))?;
        }
        "checkpoint" | "compact-history" => {
            let mut store = EngineStore::open(data_dir()?, options)?;
            let outcome = if command == "compact-history" {
                store.compact_history()
            } else {
                store.checkpoint()
            };
            match outcome {
                CheckpointOutcome::Completed(report) => output(json!({
                    "instance_id":store.instance_id(),"cut":report.cut.to_string(),
                    "bytes":report.bytes.to_string(),"generation":report.generation.to_string(),
                    "already_current":report.already_current,"retired_files":report.retired_files,
                }))?,
                CheckpointOutcome::Rejected(error) => return Err(error.into()),
                CheckpointOutcome::Unknown(_) => {
                    return Err(
                        rowvane_core::Error::new("OUTCOME_UNKNOWN", CHECKPOINT_UNKNOWN).into(),
                    );
                }
            };
        }
        "retention-report" => {
            let mut source = ColdSource::open_with_options(data_dir()?, &options)?;
            let gateway = flags
                .get("--gateway-dir")
                .map(Path::new)
                .or_else(|| {
                    config
                        .as_ref()
                        .and_then(|config| config.gateway_dir.as_deref())
                })
                .map(|path| gateway_retention(&source, path, &backup_limits))
                .transpose()?;
            let backup = flags
                .get("--package")
                .map(|path| {
                    verify_backup_with_options(path, &options, backup_limits.clone())
                        .map(backup_json)
                })
                .transpose()?;
            let workspace_backup = flags
                .get("--workspace-package")
                .map(|path| verify_workspace_backup(Path::new(path), &options, &backup_limits))
                .transpose()?;
            let export = flags
                .get("--output")
                .map(|path| export_inventory(Path::new(path)))
                .transpose()?;
            let engine = source.retention_inventory()?;
            output(json!({
                "instance_id":source.instance_id(),"published_commit":source.report().commit.to_string(),
                "encrypted_storage":source.workspace_key().is_some(),"engine":engine,
                "gateway":gateway,"active_snapshot_handles":0,"selected_export":export,
                "selected_backup":backup,"selected_workspace_backup":workspace_backup,
            }))?;
        }
        "rewrap-key" | "rotate-key" => {
            let key = options
                .workspace_key
                .clone()
                .ok_or("configure a recovery key file first")?;
            let new_path = Path::new(get("--new-key-file")?);
            let data = data_dir()?;
            if command == "rewrap-key" {
                let source = ColdSource::open_with_options(data, &options)?;
                crate::keyfile::save(new_path, data, source.instance_id(), &key)?;
                output(
                    json!({"storage_key_id":format!("{:032x}", u128::from_be_bytes(key.id()))}),
                )?;
            } else {
                let mut engine = EngineStore::open(data, options)?;
                let replacement = std::sync::Arc::new(key.generate_replacement()?);
                let new_id = replacement.id();
                crate::keyfile::save(new_path, data, engine.instance_id(), &replacement)?;
                match engine.rotate_key(replacement) {
                    CheckpointOutcome::Completed(report) => output(json!({
                        "storage_key_id":format!("{:032x}",u128::from_be_bytes(new_id)),
                        "cut":report.cut.to_string(),"generation":report.generation.to_string(),
                        "retired_files":report.retired_files,
                    }))?,
                    CheckpointOutcome::Rejected(error) => return Err(error.into()),
                    CheckpointOutcome::Unknown(_) => {
                        return Err(rowvane_core::Error::new(
                            "OUTCOME_UNKNOWN",
                            "keep both recovery files and check stopped status with each key file",
                        )
                        .into());
                    }
                }
            }
        }
        "ingest-file" => output(ingest::run(
            data_dir()?,
            Path::new(get("--manifest")?),
            Path::new(get("--input")?),
            Path::new(get("--progress-dir")?),
            options,
        )?)?,
        "backup" => {
            let source = ColdSource::open_with_options(data_dir()?, &options)?;
            output(backup_json(
                source.backup_to(get("--package")?, backup_limits)?,
            ))?;
        }
        "verify-backup" => output(backup_json(verify_backup_with_options(
            get("--package")?,
            &options,
            backup_limits,
        )?))?,
        "inspect-backup" | "inspect-workspace-backup" => {
            let package = Path::new(get("--package")?);
            let requirements = flags
                .get("--requirements")
                .map(|path| source_handoff::read_requirements(Path::new(path)))
                .transpose()?;
            let inventory = if command == "inspect-backup" {
                backup_inventory::engine(package, &options, backup_limits, requirements.as_ref())?
            } else {
                backup_inventory::workspace(
                    package,
                    &options,
                    &backup_limits,
                    requirements.as_ref(),
                )?
            };
            output(inventory)?;
        }
        "backup-workspace" => output(serde_json::to_value(backup_workspace(
            data_dir()?,
            Path::new(get("--gateway-dir")?),
            Path::new(get("--package")?),
            &options,
            &backup_limits,
        )?)?)?,
        "verify-workspace-backup" => output(serde_json::to_value(verify_workspace_backup(
            Path::new(get("--package")?),
            &options,
            &backup_limits,
        )?)?)?,
        "restore-workspace" => {
            let package = Path::new(get("--package")?);
            let destination = Path::new(get("--workspace-dir")?);
            let report = if prepare_restore {
                let console = flags.get("--console-dir").map(Path::new).or_else(|| {
                    config
                        .as_ref()
                        .and_then(|config| config.console_dir.as_deref())
                });
                let startup = StartupConfig::new(
                    SocketAddr::from(([127, 0, 0, 1], 0)),
                    true,
                    console,
                    restore_key.as_deref(),
                    config.as_ref().map(|config| &config.limits),
                )?;
                serde_json::to_value(restore_workspace_with_startup(
                    package,
                    destination,
                    &options,
                    &backup_limits,
                    &startup,
                )?)?
            } else {
                serde_json::to_value(restore_workspace(
                    package,
                    destination,
                    &options,
                    &backup_limits,
                )?)?
            };
            output(report)?;
        }
        "inspect-workspace-recovery" => output(serde_json::to_value(inspect_reconciliation(
            Path::new(get("--workspace-dir")?),
            comparison,
            &options,
            &backup_limits,
        )?)?)?,
        "prepare-workspace-decisions" => {
            output(serde_json::to_value(prepare_reconciliation_decisions(
                Path::new(get("--workspace-dir")?),
                comparison,
                flags.get("--output").map(Path::new),
                &options,
                &backup_limits,
            )?)?)?
        }
        "check-workspace-decisions" => {
            output(serde_json::to_value(check_reconciliation_decisions(
                Path::new(get("--workspace-dir")?),
                comparison,
                Path::new(get("--decisions")?),
                &options,
                &backup_limits,
            )?)?)?
        }
        "record-workspace-decisions" => {
            output(serde_json::to_value(record_reconciliation_decisions(
                Path::new(get("--workspace-dir")?),
                comparison,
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

fn plaintext_consent(value: Option<&OsString>) -> Result<bool> {
    match value {
        None => Ok(false),
        Some(value) if value == "yes" => Ok(true),
        Some(_) => Err("use --confirm-plaintext yes to consent to plaintext export".into()),
    }
}

fn source_timeout(value: &OsString) -> Result<Duration> {
    positive_wait(value, "--timeout")
}

fn positive_wait(value: &OsString, flag: &str) -> Result<Duration> {
    let seconds = value
        .to_str()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|&seconds| seconds > 0)
        .ok_or_else(|| format!("{flag} needs a positive number of whole seconds"))?;
    Ok(Duration::from_secs(seconds))
}

fn watch_count(flags: &BTreeMap<String, OsString>) -> Result<Option<u64>> {
    flags
        .get("--count")
        .map(|raw| {
            raw.to_str()
                .and_then(|value| value.parse::<u64>().ok())
                .filter(|&value| value != 0)
                .ok_or_else(|| "count must be a positive integer".into())
        })
        .transpose()
}

fn status_fence(flags: &BTreeMap<String, OsString>) -> Result<live_workspace::StatusFence> {
    Ok(live_workspace::StatusFence {
        instance: expected_id(flags, "--expect-instance")?,
        minimum_commit: flags
            .get("--min-commit")
            .map(|value| unsigned_decimal(value, "--min-commit"))
            .transpose()?,
    })
}

fn live_runtime_path(flags: &BTreeMap<String, OsString>) -> Result<Option<PathBuf>> {
    let runtime = flags.get("--runtime-dir");
    let cold = flags.contains_key("--data-dir") || flags.contains_key("--config");
    if let Some(service) = flags.get("--service-config") {
        if runtime.is_some() || cold {
            return Err(
                "use --service-config separately from --runtime-dir, --data-dir, and --config"
                    .into(),
            );
        }
        return Ok(Some(
            crate::service_unit::checked_config(Path::new(service))?.runtime_dir,
        ));
    }
    if runtime.is_some() && cold {
        return Err("use --runtime-dir separately from --data-dir or --config".into());
    }
    Ok(runtime.map(PathBuf::from))
}

fn required_live_runtime_path(flags: &BTreeMap<String, OsString>) -> Result<PathBuf> {
    live_runtime_path(flags)?.ok_or_else(|| "provide --runtime-dir or --service-config".into())
}

fn unsigned_decimal(value: &OsString, flag: &str) -> Result<DecimalU64> {
    value
        .to_str()
        .and_then(|text| {
            text.parse::<u64>()
                .ok()
                .filter(|parsed| parsed.to_string() == text)
        })
        .map(DecimalU64::new)
        .ok_or_else(|| format!("{flag} requires an unsigned decimal integer").into())
}

fn expected_generation(flags: &BTreeMap<String, OsString>) -> Result<Option<DecimalU64>> {
    let Some(value) = flags.get("--expect-generation") else {
        return Ok(None);
    };
    let generation = unsigned_decimal(value, "--expect-generation")?;
    if generation.get() == 0 {
        return Err("--expect-generation requires a positive integer".into());
    }
    Ok(Some(generation))
}

fn expected_id(flags: &BTreeMap<String, OsString>, flag: &str) -> Result<Option<Id>> {
    let Some(value) = flags.get(flag) else {
        return Ok(None);
    };
    Ok(Some(Id::new(
        value.to_str().ok_or("expected ID must be UTF-8")?,
    )?))
}

fn view_selector(flags: &BTreeMap<String, OsString>) -> Result<view_cli::Selector> {
    match (flags.get("--view"), flags.get("--view-name")) {
        (Some(id), None) => Ok(view_cli::Selector::Id(Id::new(
            id.to_str().ok_or("view ID must be UTF-8")?,
        )?)),
        (None, Some(name)) => Ok(view_cli::Selector::Name(rowvane_core::Identifier::new(
            name.to_str().ok_or("view name must be UTF-8")?,
            true,
        )?)),
        _ => Err("choose exactly one of --view or --view-name".into()),
    }
}

fn table_selector(flags: &BTreeMap<String, OsString>) -> Result<catalog_apply::TableSelector> {
    match (flags.get("--table"), flags.get("--table-name")) {
        (Some(id), None) => Ok(catalog_apply::TableSelector::Id(Id::new(
            id.to_str().ok_or("table ID must be UTF-8")?,
        )?)),
        (None, Some(name)) => Ok(catalog_apply::TableSelector::Name(
            rowvane_core::Identifier::new(name.to_str().ok_or("table name must be UTF-8")?, true)?,
        )),
        _ => Err("choose exactly one of --table or --table-name".into()),
    }
}

fn manifest_input(flags: &BTreeMap<String, OsString>) -> Result<ingest::ManifestInput<'_>> {
    match (flags.get("--manifest"), flags.get("--plan")) {
        (Some(path), None) => Ok(ingest::ManifestInput::File(Path::new(path))),
        (None, Some(path)) => Ok(ingest::ManifestInput::SnapshotPlan(Path::new(path))),
        _ => Err("choose exactly one of --manifest or --plan".into()),
    }
}

fn requested_batch_rows(value: Option<&OsString>) -> Result<Option<usize>> {
    Ok(value
        .map(|value| {
            value
                .to_str()
                .and_then(|value| value.parse::<usize>().ok())
                .filter(|count| (1..=ingest::MAX_TRANSACTION_ROWS).contains(count))
                .ok_or("--batch-rows must be from 1 through 1000")
        })
        .transpose()?)
}

fn output(v: serde_json::Value) -> io::Result<()> {
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, &v)?;
    writeln!(out)?;
    out.flush()
}

fn export_inventory(path: &Path) -> io::Result<serde_json::Value> {
    fn regular_size(path: &Path) -> io::Result<u64> {
        let metadata = path.symlink_metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::other("select a regular export file"));
        }
        Ok(metadata.len())
    }
    let mut manifest = path.as_os_str().to_owned();
    manifest.push(".manifest.json");
    let completion_bytes = match regular_size(Path::new(&manifest)) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    Ok(json!({"bytes":regular_size(path)?,"completion_manifest_bytes":completion_bytes}))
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
pub(crate) struct ServeConfig {
    pub(crate) data_dir: PathBuf,
    pub(crate) runtime_dir: PathBuf,
    pub(crate) bind: SocketAddr,
    pub(crate) console_dir: Option<PathBuf>,
    pub(crate) gateway_dir: Option<PathBuf>,
    pub(crate) key_file: Option<PathBuf>,
    path_base: Option<PathBase>,
    #[serde(default)]
    pub(crate) limits: ApiLimits,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PathBase {
    ConfigDirectory,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ApiLimits {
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
        Self::read_config(path, false)
    }

    pub(crate) fn read_private(path: &Path) -> Result<Self> {
        Self::read_config(path, true)
    }

    fn read_config(path: &Path, private: bool) -> Result<Self> {
        let mut text = String::new();
        let flags = if private {
            libc::O_NONBLOCK | libc::O_NOFOLLOW
        } else {
            libc::O_NONBLOCK
        };
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(flags)
            .open(path)?;
        let opened = file.metadata()?;
        if !opened.is_file() {
            return Err("configuration must be a regular file".into());
        }
        if private {
            if !crate::session::private(&opened, 0o600) && !crate::session::private(&opened, 0o400)
            {
                return Err("configuration must be an owner-only readable file".into());
            }
            crate::session::require_no_extended_acl(&file)?;
        }
        (&file)
            .take((MAX_CONFIG_BYTES + 1) as u64)
            .read_to_string(&mut text)?;
        if text.len() > MAX_CONFIG_BYTES {
            return Err("configuration exceeds 32 KiB".into());
        }
        let mut config: Self = serde_json::from_value(canonical::parse_json(&text)?)?;
        if matches!(config.path_base, Some(PathBase::ConfigDirectory)) {
            let selected = path.canonicalize()?;
            let named = selected.symlink_metadata()?;
            if !named.is_file() || (opened.dev(), opened.ino()) != (named.dev(), named.ino()) {
                return Err("configuration changed while reading the file-relative base".into());
            }
            let base = selected
                .parent()
                .ok_or("configuration must have a parent directory")?;
            for selected in [&mut config.data_dir, &mut config.runtime_dir]
                .into_iter()
                .chain(&mut config.console_dir)
                .chain(&mut config.gateway_dir)
                .chain(&mut config.key_file)
            {
                if selected.is_relative() {
                    *selected = base.join(&*selected);
                }
            }
        }
        Ok(config)
    }
}

impl ApiLimits {
    pub(crate) fn store_options(&self) -> StoreOptions {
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

fn server_config(
    config: Option<ServeConfig>,
    flags: &BTreeMap<String, OsString>,
) -> Result<ServeConfig> {
    if let Some(config) = config {
        return Ok(config);
    }
    let get = |name: &str| flags.get(name).ok_or_else(|| format!("missing {name}"));
    Ok(ServeConfig {
        data_dir: get("--data-dir")?.into(),
        runtime_dir: get("--runtime-dir")?.into(),
        bind: get("--bind")?
            .to_str()
            .ok_or("bind must be numeric IP:port")?
            .parse()?,
        console_dir: flags.get("--console-dir").map(PathBuf::from),
        gateway_dir: flags.get("--gateway-dir").map(PathBuf::from),
        key_file: None,
        path_base: None,
        limits: ApiLimits::default(),
    })
}

fn server_runtime() -> io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
}

async fn serve(config: ServeConfig, options: StoreOptions, instance: Option<Id>) -> Result<()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let server = Server::bind_workspace(
        config.bind,
        &config.data_dir,
        &config.runtime_dir,
        config.console_dir.as_deref(),
        config.gateway_dir.as_deref(),
        options,
        instance,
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
