# RowVane

RowVane is a local SQL engine that keeps query results up to date as rows change. It supports projections, filters, inner and left joins, DISTINCT, and grouped SUM, COUNT, MIN, MAX and AVG. The console shows results at a specific commit. A journal keeps committed changes available after a restart.

RowVane owns the SQL binder, execution operators, incremental indexes, and recovery protocol. It uses sqlparser for parsing, SQLite for the delivery ledger, React for the console, and DuckDB for test comparisons.

## Run the sample

Use Rustup and Node 24.23 or newer. The Rust toolchain is pinned in `rust-toolchain.toml`.

```sh
scripts/dev cargo build --locked -p rowvane-daemon
scripts/dev npm --prefix console ci
scripts/dev npm --prefix console run build

mkdir -p .tools/demo
mkdir -m 700 .tools/demo/runtime
target/debug/rowvane-daemon demo-init --sample revenue --data-dir .tools/demo/data
target/debug/rowvane-daemon serve --data-dir .tools/demo/data \
  --runtime-dir .tools/demo/runtime --bind 127.0.0.1:0 --console-dir console/dist
```

Open the address printed by the daemon. Use the capability in `.tools/demo/runtime/session.json` to connect. In Workspace, enable writes, register the revenue query, then load sample batch S0. Use a fresh data directory to start over.

Open a paged snapshot in Workspace to inspect a larger result or export all rows at that commit.

Use the same running daemon to submit a batch from the command line. Create a private directory beside the runtime directory and keep it for later submissions.

```sh
mkdir -m 700 .tools/demo/client
target/debug/rowvane-daemon submit --runtime-dir .tools/demo/runtime \
  --client-dir .tools/demo/client --request batch.json
```

The JSON file contains `mutations`, an optional `expected_commit`, and optional `schema_versions`. Use the same typed values as the HTTP transaction API. Before the first guarded batch, run `register-client` with the same directory arguments and use its `published_commit` for the guard.

If the reply is lost, run `submit` without `--request` to resolve or retry the saved batch. If an uncertain request is rejected on retry, restart the same daemon and run `submit` without `--request` again so it can check the recovered cut. Keep the private client directory out of engine backups and source control. Pending rows there are plaintext, including for encrypted engine workspaces. Use a separate directory for each writer.

Use **Relationship completeness** in Workspace to count facts with a matching dimension and sample missing keys. The check reports its commit and scans up to 100,000 combined input rows within the configured work limit.

The query editor has revenue templates for the current customer segment and the segment captured at purchase. For the purchase report, define a TEXT `segment_at_purchase` column on `orders` and include the captured value in every order upsert. A deliberate correction to that order can change its captured segment.

Use **Decimal revenue by currency** with TEXT `orders.currency` and DECIMAL `orders.amount`. Enter amounts with the declared number of places, such as `12.50` for `decimal(12,2)`. The template totals each currency separately.

UTC timestamp columns use signed microseconds since the Unix epoch. CSV imports can also use timestamps with `Z` or an explicit offset, such as `2026-12-08T10:30:00+05:30`.

To group events from a registered source, use `TUMBLE_START(timestamp, width_us, origin_us, lateness_us, retention_us)` in SELECT and GROUP BY. Source watermarks close windows and expire their result rows.

Use `WHERE ROLLING_LAST(timestamp, horizon_us, future_us)` to keep rows from a source in the interval `(clock - horizon, clock]`. Set the clock before creating the view. Send `source_id`, `epoch`, `sequence`, and a typed UTC `time` to the authenticated `POST /api/v1/source-clocks` route. Start at sequence `"1"` and advance it for each new clock request.

To append a column, send `operation_id`, `table_id`, `expected_schema_version`, `column`, and an optional typed `default` to the authenticated `POST /api/v1/catalog/migrations` route. Start at schema version `"1"`. After migration, refresh the catalog before composing a new batch. The catalog lists the latest definitions of migrated tables under `tables`.

For durable browser delivery, create a separate directory with `mkdir -m 700 .tools/demo/gateway` and add `--gateway-dir .tools/demo/gateway` to the serve command.

To let queued direct transactions share a journal sync, set `limits.group_commit` to `true` in the JSON file passed to `serve --config PATH`. It is off by default.

Use **Manage client slots** in Workspace to retire a client after acknowledging its last result. You can then activate the slot’s next generation.

Stop RowVane before backing up the engine and gateway together. Run `rowvane-daemon backup-workspace --data-dir DATA --gateway-dir GATEWAY --package NEW_PATH`, then check it with `rowvane-daemon verify-workspace-backup --package NEW_PATH`.

To restore, run `rowvane-daemon restore-workspace --package PATH --workspace-dir NEW_WORKSPACE`. Start it with `--data-dir NEW_WORKSPACE/engine --gateway-dir NEW_WORKSPACE/gateway` and a separate runtime directory. The restored workspace opens for inspection with writes and delivery paused.

With the restored workspace stopped, run `rowvane-daemon inspect-workspace-recovery --workspace-dir NEW_WORKSPACE` to see its last retained client submissions. Add `--comparison-package PATH` to include a newer backup of the same workspace.

To record decisions, create a JSON file with `operation_id` (a new UUID), `report_sha256` and a `decisions` array. For each entry marked `requires_decision`, include its slot, generation, sequence, submission ID and request hash. Set `action` to `discard` or `reapply`. A reapply decision also needs the reviewed `new_request_sha256`.

Run `rowvane-daemon record-workspace-decisions --workspace-dir NEW_WORKSPACE --decisions FILE` with the same comparison package option used for the report. The decision receipt keeps the workspace guarded.

Use `rowvane-daemon inspect-workspace-decisions --workspace-dir NEW_WORKSPACE` to retrieve the recorded receipt.

With the workspace stopped, run `rowvane-daemon release-workspace --workspace-dir NEW_WORKSPACE --receipt-sha256 SHA256` using the receipt hash. Reconnect and enable writes in the console. To reapply a reviewed request, select it under **Submission intent** and submit the matching batch.

A later backup captures the active engine and delivery ledger. Keep the earlier restored workspace to inspect its archived ledger and decision receipt.

Run `target/debug/rowvane-daemon --help` for the other commands.

## Offline setup on Apple Silicon macOS

Install the pinned Rust dependencies and the console packages once using the source setup above. Create the ignored output directory with `mkdir -p output`. Build with `scripts/package-offline output/RowVane-macos-arm64.tar.gz`, then verify with `scripts/check-offline-install output/RowVane-macos-arm64.tar.gz`.

Extract the archive into an empty install directory. Use its `RowVane/rowvane-daemon` in the sample commands and point `--console-dir` at its `RowVane/console` directory. The extracted daemon and console run with the macOS system libraries.

Run `rowvane-daemon doctor` with your `serve` options or `--config config.json` to check the stopped workspace, assets, bind address, and disk reserve. A locked workspace needs its owning process stopped before a full preflight. For encrypted data, doctor checks routing metadata and key-file permissions. Normal startup authenticates the history when you unlock it.

## Disk-backed tables

For a new workspace, set `"disk_state": true` in the configuration's `limits` and run `rowvane-daemon init --config config.json`. The workspace remembers its storage mode. Set `"max_live_segment_bytes"` to a quoted byte count to cap the live segment files.

This mode keeps base rows on disk and keeps query results and indexes in memory. Writes may read the touched tables and compact their segments. Use the default memory mode for source imports and windows, relationship scans, additive schema changes, and group commit.

## Encrypted workspaces

For a new workspace, set `key_file` in the JSON config to a new file outside the data and gateway directories. Run `rowvane-daemon init --config config.json`, then `serve --config config.json`. RowVane prompts for the passphrase in the terminal. It encrypts journal records, checkpoints, disk-backed rows and delivery payloads. Group commit is disabled in this mode.

Keep the wrapped recovery file separately from each backup. With the workspace stopped, run `rotate-key --config config.json --new-key-file NEW_PATH` to replace the engine data key. Point `key_file` at the new file after rotation and keep the previous file for earlier backups. `rewrap-key` takes the same options and writes another copy of the current key under a new passphrase. The delivery ledger keeps its own key across engine rotations. To compare backups from different key generations during recovery, pass the newer backup's key file as `--comparison-key-file`.

Run `retention-report --config config.json` to see what is still stored. Add `--package`, `--workspace-package` or `--output` to inspect a selected backup or export. `compact-history --config config.json` verifies a replacement before removing old recovery files. It keeps the latest producer requests needed for retries. You manage copies and backups stored outside the workspace.

The console asks before exporting unencrypted result rows. Stopped CLI exports require `--confirm-plaintext yes`. An interrupted export can leave a partial file at the selected path. Use the completion manifest to verify a finished export.

## Import a file

Stop the daemon and create a private progress directory with `mkdir -m 700 import-progress`.

```sh
target/debug/rowvane-daemon ingest-file --data-dir DATA --manifest source.json \
  --input facts.csv --progress-dir import-progress
```

Set `format_version` and `epoch` to `"1"`. Give the source a new UUID in `source_id` and use the target table's `table_id`, `primary_key_column_id` and `columns` from the catalog. For one file, use `partitions: 1` and `partition: 0`. Set `format` to `"csv"` or `"ndjson"`, `mode` to `"versioned"` or `"arrival_order"`, and `file_sha256` to the hex SHA-256 of the input.

CSV starts with `op,revision` followed by the table's columns in order. Use `upsert` for a whole row and `delete` with only the key filled in. Unquoted `null` means SQL NULL. Quoted fields can contain commas and doubled quotes. Each record stays on one line. An NDJSON event looks like `{"revision":"3","change":{"op":"delete","key":{"type":"int64","value":"1"}}}`. For arrival order, leave the CSV revision empty or set the NDJSON revision to `null`.

Use `transaction_rows` to group records into transactions, for example `[2, 3]`. Without it, each record is a transaction. The importer accepts files up to 16 MiB and transactions up to 1 MiB and 1,000 records. Rerun with the same input, manifest and progress directory after an interruption.

A source claims an empty table for source writes. In versioned mode, older revisions leave the row unchanged, including after a delete. Each versioned source retains up to 100,000 keys and tombstones.

Set `"retention":"window_only"` on a versioned source to remove base rows after all its tumbling views expire them. The source keeps each retired key's revision and refuses new revisions for that key.

## Tests

The Rust tests use Python 3.12 with DuckDB as an independent reference.

```sh
python3.12 -m venv .tools/python
.tools/python/bin/python -m pip install -r requirements-oracle.txt
scripts/check
scripts/dev npm --prefix console test
```
