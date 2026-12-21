# Install and operate RowVane

RowVane runs on the machine that holds the workspace. Use separate directories for the engine, the runtime session, and the optional delivery gateway. Keep the runtime and gateway directories private with mode 0700. The browser and CLI authenticate with the current runtime session file.

The commands below assume `rowvane-daemon` is on your PATH. You can also use the path to the built or extracted executable.

## Install offline on Apple Silicon macOS

If you already have an archive, extract it into a new directory. Use the extracted `RowVane/rowvane-daemon` and point `--console-dir` to its `RowVane/console` directory. The archive includes the prebuilt console, third-party notices, and an optional Python helper for drafting SQL. [Sample startup commands](getting-started.md#build-and-start-the-sample) · [Draft a report](integrate.md#draft-sql-with-openai)

To make an archive from a source checkout, install the pinned build dependencies once, then package and verify the result.

```sh
mkdir -p output
scripts/package-offline output/RowVane-macos-arm64.tar.gz
scripts/check-offline-install output/RowVane-macos-arm64.tar.gz
```

## Build on ARM64 Linux

From a source checkout with Rustup and a native C compiler installed, build the daemon. Build the console with Node 24.23 or later if you want to use the browser interface.

```sh
scripts/dev cargo build --locked --release -p rowvane-daemon
scripts/dev npm --prefix console ci
scripts/dev npm --prefix console run build
```

Use `target/release/rowvane-daemon` with the [sample startup commands](getting-started.md#build-and-start-the-sample). Put the engine, runtime, and any configured gateway directory on the same writable local ext4 mount. Keep the entire workspace on that mount and keep `/proc` available so `doctor` can verify it. The Linux qualification exercised native process-crash recovery and paired workspace restore on Debian ARM64 with ext4.

## Install offline on ARM64 Linux

To make an archive, install the locked dependencies on an ARM64 Linux build machine while it has network access.

```sh
scripts/dev cargo fetch --locked
scripts/dev npm --prefix console ci
mkdir -p output
```

The packaging command builds from those local dependencies and includes the daemon, console and third-party notices.

```sh
scripts/package-offline output/RowVane-linux-arm64.tar.gz
```

Verify the archive as a regular user in a Linux environment with only loopback networking, such as a container started with `--network none`. Use a writable ext4 scratch directory for `TMPDIR`. On Debian, the verifier uses system Bash, `tar`, `file`, `curl` and Python 3.

```sh
TMPDIR=/path/on/ext4 scripts/check-offline-install output/RowVane-linux-arm64.tar.gz
```

Extract the verified archive and run its `RowVane/rowvane-daemon` with `--console-dir` pointing to `RowVane/console`. The tested build uses the AArch64 glibc loader at `/lib/ld-linux-aarch64.so.1` and references symbols through `GLIBC_2.34`. The install check used Debian 12.15 with glibc 2.36 and ext4. Build and verify on a Linux release compatible with the target machine. [Docker loopback-only networking](https://docs.docker.com/engine/network/drivers/none/)

## Export a result while RowVane is running

Use the same private runtime directory as the daemon and choose a new filename for each run. Use `list-views` to find the exact name or pass `--view VIEW_ID`.

```sh
rowvane-daemon list-views --runtime-dir ./runtime
rowvane-daemon export-live-results --runtime-dir ./runtime \
  --view-name 'Daily revenue' --name "revenue-$(date -u +%Y%m%dT%H%M%SZ).ndjson"
```

The command reads one published result while writes continue. It verifies the stream and writes the NDJSON data and a sibling `.manifest.json` file under `runtime/exports/`. Both files are owner-only. Existing files are kept, and the command prints the completion manifest on success.

Add `--include-lineage yes` when keeping report archives across backup and restore operations. This saves the pinned write lineage in the verified version 2 export and its completion manifest. Use the option for every export you intend to compare this way. API clients can check the `snapshot_export_lineage` capability and opt in with `include_lineage: true` when opening a single view snapshot handle. The default version 1 format remains available for existing consumers.

Pass `--expect-instance "$WORKSPACE_ID" --min-commit "$MINIMUM_COMMIT"` when a job must export from a particular workspace at or beyond a known commit. Take both values from the same status, backup, or completed write. The immediate export fails if the runtime points to another workspace or has yet to reach the requested commit. With either check enabled, RowVane also refuses publication if the daemon session changes while the export runs. Use the manifest's published commit to record the cut actually exported.

An encrypted workspace requires `--confirm-plaintext yes`. Consume an export only when both files exist and the data matches the manifest. A killed process can leave a partial file with no manifest. Copy completed pairs to private storage before clearing the runtime directory. Workspace backups do not include this directory. For Linux, use the [qualified ext4 workspace](#build-on-arm64-linux).

### Export after sources reach a cut

Pass a requirements file directly to an export job. The timeout covers the source wait. Once the requirements are met, RowVane checks the same history, source offsets and clocks before opening the snapshot and writing the export pair.

```sh
rowvane-daemon export-live-results --runtime-dir ./runtime \
  --view-name 'Daily revenue' --name revenue.ndjson \
  --wait-for feeds.json --timeout 60 --expect-generation "$REPORT_GENERATION"
```

Set `REPORT_GENERATION` from `list-views` when a job requires a specific report definition. If the view is replaced before the export pins the result, the job fails with `VIEW_GENERATION_CHANGED`. Review the new definition before updating the job's expected generation. The flag also works for an immediate export or an export using `--after`. When scheduling, choose a new destination path. The command refuses an existing report or completion manifest before waiting.

Use the successful output from `wait-source` to make the export check the workspace's write history, source bindings, epochs and offsets before it opens a snapshot. A proof stays valid across a restart of that history. The export runs at or after the checked commit and can include later corrections. The completion manifest reports the actual exported commit. [Prepare the source requirements](integrate.md#wait-for-several-source-partitions)

If the requirements include a watermark, the export also checks the effective source clock against the proof. The report still uses its own window retention at the exported commit. Choose a threshold and export schedule that leave the window visible. [Wait for event-time progress](integrate.md#wait-for-event-time-progress)

For a rolling report, use version 3 requirements so the job waits for its logical clock. If the source ends, you can still advance that clock to move the report. A job that reaches its timeout leaves no export. [Wait for a rolling report](integrate.md#wait-for-a-rolling-report)

```sh
rowvane-daemon wait-source --runtime-dir ./runtime --requirements feeds.json \
  --timeout 60 --output source-proof.json
rowvane-daemon export-live-results --runtime-dir ./runtime \
  --view-name 'Daily revenue' --name revenue.ndjson --after source-proof.json
```

When a report combines ordered-source data and an app write, give a single export both the source proof and a retained write proof with `--after-write write-proof.json`. Use a new destination and record the exact exported commit. [Export after both source delivery and an app write](integrate.md#export-a-report-after-an-app-write)

## Export a table for transfer

Use `export-table-csv` to save a memory-backed table as a typed CSV and schema. The command prefers a pinned stream with a 32 MiB estimated retained-row limit and a 64 MiB limit for the header and rows, followed by a short completion record. Writers can continue after the stream pins its commit. The command publishes both files in one new owner-only directory under `runtime/exports/` and prints the source workspace, commit, row count, and CSV digest. Add `--expect-instance` and `--min-commit` when a job needs a specific workspace and a minimum published commit. [Copy the table into another workspace](integrate.md#copy-a-table-from-another-rowvane-workspace)

## Verify a received export

Keep the NDJSON and its sibling `.manifest.json` together. Verification checks both files and prints the completion metadata. It runs offline and makes no new files.

```sh
rowvane-daemon verify-results --input revenue.ndjson
```

If a scheduler loses the command response after an export completes, verify the existing pair at its job-specific filename. Use the instance ID from `status`, the saved report's view ID and generation from `list-views`, and the minimum commit recorded for the job. The optional checks use the cut recorded in the export pair.

```sh
rowvane-daemon verify-results --input ./runtime/exports/stock-report.ndjson \
  --expect-instance "$WORKSPACE_ID" --expect-view "$REPORT_VIEW_ID" \
  --expect-generation "$REPORT_GENERATION" --min-commit "$MINIMUM_COMMIT" \
  --output ./verified-stock-report.json
```

With `--output`, verification writes the same completion metadata to a new owner-only file after the pair and all supplied expectations pass. Use `--sha256` if the job already recorded the expected digest.

Add `--sha256 DIGEST` if your export job or sender supplied the expected SHA-256 separately. This checks that the files are the exact export you expected. A failed check exits without printing completion metadata.

## Convert a verified export to CSV

In the console, open a paged snapshot and select **Prepare export**. Once the verified result is ready, select **Prepare CSV** and then **Download CSV**. The CSV uses the same pinned commit as the result rows and completion manifest. The browser limits CSV files to 64 MiB. To convert an existing export without the browser, use the command below.

The prepared export also supports **Inspect highest or lowest rows**. Choose a column and direction to scan the complete verified export locally. The result keeps exact typed values and multiplicities for up to 20 distinct tuples at its pinned commit. NULL rows are counted separately and ties use the original engine order. Closing or replacing the pinned export clears that inspection.

For a unique leading UTC timestamp, use **Inspect a time series overview** with a numeric measure and multiplicity one. It scans the verified file locally and plots up to 48 original observations, including both endpoints and the extremes in each occupied time bucket. Repeated timestamps or NULL timestamps and values are refused. The whole-result chart and the prepared download stay available.

Keep the NDJSON and its sibling `.manifest.json` file together. The converter checks both files and creates an owner-only CSV at a new path. Use exports from either the running daemon or the stopped export command.

```sh
rowvane-daemon convert-results --input revenue.ndjson --output revenue.csv
```

CSV columns follow the export order. The final column holds each row's exact multiplicity, and the command reports its name. Wide numbers, decimals, and UTC timestamps in microseconds keep their exact text. Import these columns as text if your reader would coerce them.

After parsing the CSV, read `\N` as NULL. A text value that starts with a backslash has one extra leading backslash in the CSV. Remove one from a field with two or more leading backslashes to recover the text. An empty field is empty text.

### Convert a verified result for import

Use a CSV snapshot to load a verified result into an empty RowVane table. Choose a non-null INT64 or TEXT column whose values are unique in the whole result. The other columns must fit source table types, and each exported row must have multiplicity one. A report with repeated rows or a result-only type such as INT128 needs a different query before it can become a source snapshot.

```sh
rowvane-daemon convert-results --input inventory.ndjson --output inventory.csv \
  --format csv_snapshot --primary-key sku
```

The CSV uses the exact result column names in order. It carries SQL NULL as unquoted `null` and text as quoted fields. Quoted line breaks, backslashes and the literal text `null` survive import. Each output uses the 16 MiB CSV snapshot limit and an owner-only file at a new path.

To create the destination table and import manifest together, give the new table and source their own UUIDs. This example requests batches of up to 200 rows. RowVane reduces a group when a CSV or encoded request would exceed its byte budget.

```sh
umask 077
table_id=$(python3 -c 'import uuid; print(uuid.uuid4())')
source_id=$(python3 -c 'import uuid; print(uuid.uuid4())')
rowvane-daemon convert-results --input inventory.ndjson --output inventory.csv \
  --format csv_snapshot --primary-key sku --table-id "$table_id" \
  --table-name inventory --source "$source_id" --batch-rows 200 > destination.json
jq -c '.catalog_manifest' destination.json > inventory-catalog.json
jq -c '.import_manifest' destination.json > inventory-import.json
```

Run these commands against the destination workspace. Keep the generated files for retries so the table columns, source ID and exact captured bytes stay together.

```sh
rowvane-daemon apply-catalog --runtime-dir ./runtime --manifest inventory-catalog.json
rowvane-daemon check-import --runtime-dir ./runtime --manifest inventory-import.json --input inventory.csv
rowvane-daemon ingest-live-file --runtime-dir ./runtime --manifest inventory-import.json --input inventory.csv
```

If the destination needs smaller batches, run `prepare-import` with its current limits before starting ingestion. Keep its saved manifest and CSV together after the first batch. For an existing compatible empty table, use the CSV and [prepare the snapshot](integrate.md#load-an-initial-snapshot-csv) with that table's ID.

## Compare two result exports

Keep each NDJSON file with its sibling completion manifest. Both exports must come from the same workspace, view generation and typed schema. The after cut must be at or after the before cut. Legacy version 1 stopped and live exports can be compared, but those archives do not establish write lineage. When both live exports use `--include-lineage yes`, RowVane additionally requires the same pinned write lineage and refuses comparisons across restored branches or between version 1 and version 2. The archive hash verifies content consistency; keep any trusted digest separately if you need to verify an archive received later.

```sh
rowvane-daemon compare-results --before before.ndjson --after after.ndjson --output changes.ndjson
```

The command verifies both pairs and creates a new owner-only NDJSON file. Its header records both commits. Each change contains the typed row and its exact before and after multiplicities. A zero count means the row was absent at that cut. The command reports added rows, removed rows and rows whose multiplicity changed.

For a spreadsheet or CSV reader, choose CSV output.

```sh
rowvane-daemon compare-results --before before.ndjson --after after.ndjson --format csv --output changes.csv
```

The CSV appends before and after multiplicity columns to each changed row. The command reports their names with both commits and the change counts. The CSV follows the same NULL and text escaping as [`convert-results`](#convert-a-verified-export-to-csv). Import fields as text to preserve exact values in a spreadsheet.

### Compare records by key

Use a key when a change to one record should appear as one update with its previous and current values. For example, base a stock report on `SELECT sku, quantity, location FROM inventory` and compare both verified exports with the exact first column name.

```sh
rowvane-daemon compare-results --before before.ndjson --after after.ndjson \
  --primary-key sku --output changes.ndjson
rowvane-daemon compare-results --before before.ndjson --after after.ndjson \
  --primary-key sku --format csv --output changes.csv
```

The first result column must be a non-null INT64 or TEXT. Each export must contain one row per key with multiplicity one. TEXT keys are exact, including case and whitespace. Use the default comparison for results containing repeated keys or counts greater than one.

The `rowvane-keyed-result-diff-v1` NDJSON header names the key, schema and both cuts. Each change has an `op` of `added`, `removed` or `updated`, a typed `key`, and full typed `before` and `after` row arrays. An absent side is JSON null. The summary reports `added_rows`, `removed_rows` and `updated_rows` as decimal strings.

The CSV starts with `change` and `key.<column>`. It puts the remaining columns in schema order under `before.` and repeats them under `after.`. Use the operation to identify an absent side. SQL NULL in a present row is `\N`. RowVane escapes literal text starting with a backslash. The Workspace can download the same comparison from its pinned result.

Add `--change updated` to save only corrections, or use `--change added` or `--change removed`. The command still verifies both complete inputs. The summary keeps the counts for all three kinds of change and reports `change` and `selected_rows` for the filtered file. A filtered NDJSON header also records the selected operation.

## Find registered sources

While the daemon is running, use its private runtime directory to list the ordered sources in your workspace.

```sh
rowvane-daemon list-sources --runtime-dir ./runtime
```

The JSON response shows the published commit, source and table IDs, schema version, mode, retention, and each partition's last committed offset and end status. Sources are sorted by ID and partitions by number. An unused partition starts at offset zero. Local integrations can read the same inventory with authenticated `GET /api/v1/sources`.

Add `--watermarks yes` to include each source's effective UTC watermark and completion flag at that same cut. In workspaces that support rolling-time requirements, `--rolling-clocks yes` includes the watermarks and the logical time and sequence for each source that keeps rows. The authenticated routes are `GET /api/v1/source-progress` and `GET /api/v1/source-progress?rolling=yes`. [Check a report’s source requirements](integrate.md#wait-for-event-time-progress)

In the console, open **Sources** and expand a source to see its partition offsets, control sequences and end states. Select **Clock details** to see which partitions are still waiting for a watermark, the effective watermark and the rolling evaluation time. Time values are UTC microseconds since the Unix epoch. Select **Refresh** to read the current published cut.

Use a source ID and partition number with `inspect-import` to check local file progress. An authenticated `GET /api/v1/sources/{source_id}/clocks` returns the clock details for one source when the daemon advertises `source_clock_details`. The latest receipt is available from `GET /api/v1/sources/{source_id}/partitions/{partition}`.

## Check a running workspace

```sh
rowvane-daemon status --runtime-dir ./runtime
```

The JSON reports the current run, workspace instance ID, published commit, checkpoint, any view operation in progress, and gateway health when configured. A successful live response reports `readable: true` once the daemon has a published cut. Add `--require-ready yes` in a script that needs a workspace accepting writes. A fault, pending reconciliation, or view operation that pauses writes makes that check fail.

Use `--wait-ready 30` to give a starting daemon up to 30 seconds to accept writes. Create the owner-only runtime directory before starting the daemon and the waiter. Waiting also covers view work that pauses writes. The command exits with `WORKSPACE_READY_TIMEOUT` if the deadline passes, or reports a fault or pending reconciliation as soon as it sees one.

Use `--wait-readable` for reporting jobs. It also succeeds while a restored workspace is guarded for reconciliation or the writer is paused, provided a published cut is available. Take the expected instance and minimum commit from the backup report or the last accepted result.

```sh
rowvane-daemon status --runtime-dir ./restored/runtime \
  --wait-readable 30 --expect-instance "$WORKSPACE_ID" --min-commit "$MINIMUM_COMMIT"
```

A different workspace returns `WORKSPACE_INSTANCE_MISMATCH`. If the minimum cut is still unavailable at the deadline, the read wait returns `WORKSPACE_READABLE_TIMEOUT`. For a single status check, passing the same minimum without a wait returns `WORKSPACE_COMMIT_BEFORE_MINIMUM` when the published cut is behind. Pass the same fences to the export command so it checks the runtime again when the report opens.

Use `status --data-dir ./data` to inspect a stopped workspace.

### Read workspace capacity

Open **Workspace capacity** in the console's Overview, or read the `usage` and `limits` objects from live status. The console shows the published commit, current WAL generation, and exact byte counters.

- Compare `usage.estimated_state_bytes` with `limits.max_state_bytes`. This estimate includes maintained data, views, durable metadata and checkpoint size accounting charged to the published state. In-flight work uses the separate staging budget. Process memory and older pinned results can use additional space.
- Compare `usage.active_wal_bytes` with `limits.max_wal_bytes`. This counts the header and synchronized journal prefix through the published commit in the current generation. When a checkpoint rotates the generation, the new WAL starts at its header again. Retained generations, checkpoint files and gateway storage use disk space outside this counter.

Scripts can check for the `workspace_capacity` capability and read the corresponding counters as decimal strings. Use [live doctor](#diagnose-a-running-workspace) to check free space on the engine volume before manual maintenance.

### Follow workspace status

```sh
rowvane-daemon watch-workspace --runtime-dir ./runtime \
  --wait-readable 30 --expect-instance "$WORKSPACE_ID" --interval-ms 1000
```

The watcher prints one compact status object per line and waits for an observation to change before printing again. A checkpoint can change the WAL generation and usage at the same published commit. Writer readiness and session changes can also produce a new line. The watcher can skip changes that happen between polls.

Add `--min-commit "$MINIMUM_COMMIT"` to require a known starting cut. Add `--count 3` for a command that exits after three observations. The default interval is one second and you can set it from 100 to 60,000 milliseconds. A restart in the same runtime can resume the stream. A different workspace or an earlier commit or journal cut makes the watcher exit. Press Ctrl+C or close the pipe to stop it.

## Checkpoint a running workspace

```sh
rowvane-daemon checkpoint --runtime-dir ./runtime
```

The response gives the checkpoint cut and WAL generation. If the reply is lost, check the cut and generation with `status --runtime-dir` before retrying. A later checkpoint can include writes that arrived after the first request. Use `checkpoint --data-dir ./data` for a stopped workspace.

## Diagnose startup

With the daemon stopped, run `doctor` with the same options you pass to `serve`.

```sh
rowvane-daemon doctor --data-dir ./data --runtime-dir ./runtime \
  --bind 127.0.0.1:0 --console-dir ./console
```

You can also run `rowvane-daemon doctor --config config.json`. It checks the bind address, assets, storage metadata, permissions, locks and available disk space. If the engine reports an occupied lock, stop its owning process before running a full preflight. A restarted daemon writes a new session capability. Reconnect with the current value from `session.json`.

On Linux, look at `checks.platform.details` when `doctor` returns `PLATFORM_UNTESTED`. It identifies the architecture and the affected workspace role when known. It reports the filesystem type and whether the mount and its backing filesystem allow writes when it can read those facts.

| Reason | What to check |
| --- | --- |
| `unsupported_architecture` | Use the qualified ARM64 Linux build or Apple Silicon macOS. |
| `directory_unavailable` | Make sure the named engine, runtime or gateway directory exists and is accessible to the account running RowVane. |
| `mount_table_unavailable`, `mount_id_unavailable`, `mount_record_unavailable` | Make `/proc/self/mountinfo` and `/proc/self/fdinfo` visible in the daemon's mount namespace. |
| `filesystem_not_ext4` | Move the workspace from overlay, tmpfs or another filesystem to a writable local ext4 mount. |
| `mount_read_only`, `filesystem_read_only` | Select an ext4 mount and backing filesystem that both allow writes. |
| `separate_mount` | Put the reported directory on the same ext4 mount as the engine. |
| `nested_mount` | Move mounts below the reported workspace directory outside the workspace tree. |

`reason: "qualified"` means the Linux platform and mounts passed. Check the other preflight results before starting the daemon.

## Diagnose a running workspace

```sh
rowvane-daemon doctor --runtime-dir ./runtime
```

Live doctor uses the owner-only daemon session. It reports the current run, workspace commit, checkpoint, gateway health and whether the daemon can serve reads and admit writes. A workspace can serve its published reports while reconciliation or an active view build blocks writes. While recovery is opening the engine, the report says `recovering` and omits the workspace cut.

The platform check describes the mounts selected by the running daemon. The disk check reports space currently available on its engine volume and the advisory reserve for the observed checkpoint size. Platform and disk results can be reported alongside a readable workspace. Use `status --require-ready yes` when a script needs to fail if the daemon can't admit writes. Use stopped `doctor` before startup to check the configured listener, recovery credentials and directory locks.

## Back up and restore

For an engine without a gateway, stop the daemon and use new paths for the backup and restored data.

```sh
rowvane-daemon backup --data-dir ./data --package ./engine-backup
rowvane-daemon verify-backup --package ./engine-backup
rowvane-daemon restore --package ./engine-backup --data-dir ./restored-engine
```

For a workspace with the optional delivery gateway, stop RowVane and back up the engine and gateway together.

```sh
rowvane-daemon backup-workspace --data-dir ./data --gateway-dir ./gateway --package ./backup
rowvane-daemon verify-workspace-backup --package ./backup
rowvane-daemon restore-workspace --package ./backup --workspace-dir ./restored --prepare-startup yes
rowvane-daemon serve --config ./restored/config.json
```

The prepared configuration starts on an assigned loopback port and uses a new private `restored/runtime` directory. Add `--console-dir PATH` to the restore command for the browser console. For protected backups, pass the input configuration with `--config PATH`. The generated file retains its storage limits and points to the external recovery key used for the restore. Reads are available while delivery and writes are paused for reconciliation.

For a manual startup, omit `--prepare-startup yes` and use the restored engine and gateway with a separate private runtime directory.

### Choose a backup before restoring

Inspect a package to see its instance, commit, saved report generations and source partition offsets. Use `--config PATH` if the package needs a recovery key. The checks run from the package on disk, before creating a restored workspace.

```sh
rowvane-daemon inspect-backup --package ./engine-backup
rowvane-daemon inspect-workspace-backup --package ./backup
rowvane-daemon inspect-workspace-backup --package ./backup --requirements ./report-requirements.json
```

The output includes the engine index fingerprint and, for a paired backup, the workspace completion fingerprint. Compare these together with the instance and commit when choosing a recovery point. The inventory contains report names and generations and source positions. It supports up to 256 saved reports and 1 MiB of JSON. Use `verify-backup` or `verify-workspace-backup` to check a package whose inventory exceeds the output limit.

Use a version 1 [source offset file](integrate.md#wait-for-several-source-partitions), version 2 [event-time requirements](integrate.md#wait-for-event-time-progress), or version 3 [rolling-time requirements](integrate.md#wait-for-a-rolling-report). The check reads offsets, watermarks and rolling clocks from the verified backup cut and checks its instance, write lineage and source epochs. A backup is `ready` when it covers every target. An unmet rolling time is `waiting` even if the source ended. An ended partition below its offset or an ended source below its watermark is `blocked`.

### Reconcile a restored workspace

Before enabling writes, stop the restored daemon. Inspect the submissions retained at the restored cut and prepare a private decision draft.

```sh
rowvane-daemon inspect-workspace-recovery --workspace-dir ./restored
rowvane-daemon prepare-workspace-decisions --workspace-dir ./restored --output ./decisions.json
```

If you have a newer verified backup of the same workspace, use `--comparison-package PATH` on inspection, preparation, checking, and recording. Add `--comparison-key-file PATH` if that backup uses a different key. Use the restored workspace's `--config PATH` for its key and storage settings.

Save the draft to a new file outside the restored workspace and comparison package. It contains the report hash and one `action: null` for each submission that needs a decision. Leave the report hash and submission identities as generated. Set `action` to `discard` to close a submission without another write. Set it to `reapply` to authorize an exact replacement request. A draft with an empty `decisions` array can be checked as-is.

For each `reapply`, save the reviewed batch using the same JSON fields as `submit --request`. Include `mutations` and any `expected_commit` or `schema_versions` that should apply to the replacement. Copy `request_sha256` from the following command into that entry's `new_request_sha256`.

```sh
rowvane-daemon fingerprint-request --request ./replacement.json
```

The fingerprint uses typed mutations in their original order. Whitespace and object key order can change independently of the fingerprint. Use the same typed batch when applying the reviewed request.

Check the edited draft while the workspace is stopped. A `valid` result confirms that the file matches the verified report and supplies a decision for every required submission. `already_recorded` identifies a matching receipt if you rerun the check before release. The workspace remains guarded until you explicitly use `release-workspace` with the recorded receipt hash.

```sh
rowvane-daemon check-workspace-decisions --workspace-dir ./restored --decisions ./decisions.json
rowvane-daemon record-workspace-decisions --workspace-dir ./restored --decisions ./decisions.json
rowvane-daemon inspect-workspace-decisions --workspace-dir ./restored
rowvane-daemon release-workspace --workspace-dir ./restored --receipt-sha256 SHA256
```

Replace `SHA256` with `receipt_sha256` from the decision receipt. Restart with the same configuration. In another terminal, list the reviews available in the released workspace.

```sh
rowvane-daemon list-workspace-reapplications --runtime-dir ./restored/runtime
```

The list includes the current write authority, the published commit, and each review's original submission ID and replacement fingerprint. `submitted: true` means the gateway accepted a replacement for that review. For its exact replacement identity and any retained receipt, use the review number from the list.

```sh
rowvane-daemon inspect-workspace-reapplication --runtime-dir ./restored/runtime --review 1
```

The command shows whether the review is awaiting a replacement, has a retained delivery, or has been superseded by a later sequence or slot generation. When a later delivery takes its place, the original replacement identity is still available. In the console, open **Review outcomes** to inspect the same information from a fresh browser. Keep the restored workspace and decision receipt while you verify that applications reconnect under the new write authority.

In the console, open **Submission intent** in the gateway editor and choose **Reapply** for the original submission ID. Under **Reviewed request file**, choose the same replacement JSON used for fingerprinting, then click **Check request file**. Confirm the operation count and checked commit before choosing **Submit reviewed request**. The check preserves mutation order, text values, and explicit schema guards from the file. If the reply is lost, use the **Browser writer** panel to check the existing delivery and acknowledge its engine receipt.

To apply an exact reviewed file from an integration, send an authenticated `POST /api/v1/clients/{slot}/reapply` with `X-RowVane-Write-Epoch` set to the released authority. Use the outer `review` number from the list. In `submission`, include the typed batch fields from the reviewed file, the fresh `submission_id`, the client slot's `generation`, its next `sequence`, and `sha256` set to the replacement fingerprint. Keep that submission identity and request if you need to retry or look up the receipt.

## Configure storage and delivery

`serve --config config.json` accepts `data_dir`, `runtime_dir`, `bind` and optional `console_dir` and `gateway_dir` paths. The daemon also accepts the corresponding command-line options. Relative paths in flags and older configuration files resolve from your current directory. Set `"path_base": "config_directory"` in JSON to resolve relative paths from the configuration file's actual directory, including when you open it through a symlink. This covers the engine, runtime, gateway, console and recovery key paths. Absolute paths keep their original locations.

- For durable browser delivery, pass `--gateway-dir` at startup. The delivery ledger can accept a request before the engine commits it. Inspect the receipt for the engine outcome. Use **Manage client slots** to retire a slot after acknowledging its last result.
- A new workspace can use disk-backed base tables with `limits.disk_state` set to `true`. Query results and indexes stay in memory. Use the default memory mode for ordered sources, windows, relationship scans, additive schema migration, and group commit.
- In a supported memory workspace, `limits.group_commit` can group queued direct transactions into one journal synchronization. It defaults to off.
- For an encrypted workspace, set `key_file` to a new path outside the engine and gateway directories before `init`. Keep the wrapped key apart from the backup. With the daemon stopped, use `rotate-key`, `rewrap-key`, `retention-report`, and `compact-history` to manage keys and retained files. Keep key files that are still needed for earlier backups.

Exporting from an encrypted workspace produces plaintext result rows. The console asks before preparing that export. The stopped `export-results` command requires `--confirm-plaintext yes`. Keep the completion manifest with the exported data and verify it before use.

### Move a stopped workspace

The configuration from `init-workspace` uses paths alongside the configuration file for the engine, runtime and optional gateway. Stop the daemon before moving the workspace directory as a unit, and keep the destination on a supported writable filesystem. The generated console path points to the original assets. Keep those assets in place or update their path in the moved configuration.

```sh
mv ./orders ./orders-moved
rowvane-daemon doctor --config ./orders-moved/config.json
rowvane-daemon serve --config ./orders-moved/config.json
```

The workspace keeps its instance and published data. Point the CLI at the moved runtime directory and reconnect the console to the current address and session capability.

### Prepare a Linux user service

On the qualified ARM64 Linux setup, you can prepare a unit for an existing workspace and review it before giving it to systemd. Use the installed daemon from its final location. The configuration must be owner-only and use a loopback address. Configurations produced by `init-workspace` already resolve their relative paths from the config directory. Older configurations can use absolute paths or set `path_base` to `config_directory`.

```sh
"$HOME/apps/RowVane/rowvane-daemon" doctor --service-config ./orders/config.json
"$HOME/apps/RowVane/rowvane-daemon" prepare-service --config ./orders/config.json \
  --format systemd-user --output ./rowvane-orders.service
systemd-analyze --user verify ./rowvane-orders.service
```

`prepare-service` prints the unit if you omit `--output`. The file option requires a new name. The unit uses the real executable and config paths, so prepare it again after moving either. The daemon rechecks the config's ownership, permissions and path rules at each service launch. Use an executable path without quotes or backslashes. [Debian service unit syntax](https://manpages.debian.org/bookworm/systemd/systemd.service.5.en.html)

Use `--expect-instance` with the UUID recorded when the workspace was initialized to bind the unit to that workspace. At startup, RowVane checks the selected engine's identity before recovering its journal. This catches a config or mount that points the service at a different workspace.

After reviewing the unit, install it under a distinct service name in your existing systemd user session.

```sh
mkdir -p "$HOME/.config/systemd/user"
install -m 600 ./rowvane-orders.service "$HOME/.config/systemd/user/rowvane-orders.service"
systemctl --user daemon-reload
systemctl --user enable --now rowvane-orders.service
```

Check readiness or watch a running report using the real private config file. `prepare-service` resolves a config symlink when it writes the unit. Launch and live commands take the resulting regular file path.

```sh
rowvane-daemon status --service-config ./orders/config.json --wait-readable 30
rowvane-daemon watch-workspace --service-config ./orders/config.json --wait-readable 30
rowvane-daemon watch-view --service-config ./orders/config.json --view-name 'Watched orders'
```

Use `--wait-readable` for dashboards or a guarded restore. Writers can use `--wait-ready` and `--expect-instance` with the workspace's recorded UUID. Reconnect clients with the session capability from the new run after a restart.

A scheduled job can use the config to wait for delivery and export at a verified cut. Save the source requirements and report pair request before running the job. The commands resolve those input files from the job's working directory.

```sh
rowvane-daemon check-source-progress --service-config ./orders/config.json --requirements required.json
rowvane-daemon wait-source --service-config ./orders/config.json --requirements required.json \
  --timeout 60 --output delivered.json
rowvane-daemon export-live-report-pair --service-config ./orders/config.json --request reports.json \
  --after delivered.json --name daily-reports
rowvane-daemon verify-report-pair --input ./orders/runtime/exports/daily-reports --expect-request reports.json
```

For a single view, `export-live-results` also supports `--service-config` with `--wait-for` and `--timeout`, or with a saved proof under `--after`. The same export consent applies to encrypted workspaces. A guarded workspace can publish verified read results while write readiness remains unavailable.

Use `systemctl --user stop rowvane-orders.service` for a clean stop and `journalctl --user -u rowvane-orders.service` to inspect startup. Whether the user manager runs after logout or starts at boot depends on the account's linger policy. [systemd user lingering](https://manpages.debian.org/bookworm/systemd/loginctl.1.en.html)

## Rehearse concurrent writes and recovery

Use the rehearsal from a source checkout or the offline archive to measure a release daemon on your machine. It creates a disposable workspace and generates synthetic data. It seeds one memory-backed table, starts independent writers, checks a pinned report through a checkpoint, restarts the daemon, and verifies the recovered result and each writer's latest receipt. Supply the path to your built or installed `rowvane-daemon`.

```sh
python3 examples/capacity_rehearsal.py --daemon ./target/release/rowvane-daemon \
  --rows 100000 --writers 4 --batches 64 --batch-size 16 > capacity.json
```

On qualified ARM64 Linux, set `TMPDIR` to a private directory on writable ext4. Add `--group-commit` to repeat the same workload with group synchronization. The report includes accepted write latency percentiles, refused and unattempted batches, checkpoint and restart times, native child peak RSS, and engine disk bytes. The command reports failed checks or refused workload batches with a nonzero exit. Compare runs on the same machine and filesystem.

Open **Evidence → Capacity rehearsal reports** in the console and select `capacity.json`. The browser checks counts and commit relationships locally. Load a second file to compare sync modes when both runs completed the same workload on the same reported OS and architecture. Use the same machine, filesystem and daemon build for a fair timing comparison. Add `--include-checkpoint-profile` to record writer-side phase timing in a v2 report. The default produces the original v1 format.

This profile uses one aggregate report over a memory-backed table, within the current 100,000-row table limit. Each writer changes the same small set of keys across batches. The checkpoint command includes process startup and time waiting for the writer. Restart to ready includes process startup and readiness checks. Native child peak RSS can include CLI processes. Run separate experiments for workloads with high-fanout joins, more report readers, or disk-backed storage.

For a fixed arrival schedule, add `--arrivals-per-second`. This is the target across all writers. Each writer keeps one request in flight and counts windows that elapsed before it could offer another. The v3 report separates missed windows, explicit refusals, and windows skipped after a refusal. It includes writer wait buckets and synchronization counts from the traffic interval. The verification write after that interval is accounted for separately.

```sh
python3 examples/capacity_rehearsal.py --daemon ./target/release/rowvane-daemon \
  --rows 100000 --writers 4 --batches 64 --arrivals-per-second 200 > paced.json
```

Open the file in **Capacity rehearsal reports**. A high missed-window count can coexist with a short p99 because latency covers accepted requests. Compare both measurements. The rate accepts 1–2,000 arrivals per second and a schedule of up to 60 seconds. Missed windows are included in completed results. Known refusals set a nonzero exit, and indeterminate outcomes produce an error without a report.

For several repeats, use **Evidence → Repeated capacity trials**. Select two to five files per sync mode. Match the report format, workload, arrival rate, and reported platform. Interleave runs of the two modes on the same daemon build, machine and filesystem. The console shows totals of accepted, offered and scheduled requests, plus the median and range for each timing. Its accepted p99 summary uses each run's reported p99. Expand either list to see the individual files and measurements.

### Collect an interleaved trial series

Run two to five trial pairs with one command. Use a new output directory. The runner copies one local daemon binary, alternates which sync mode runs first, and creates a fresh workspace for every trial.

```sh
python3 examples/run_capacity_trials.py --daemon ./rowvane-daemon --rows 100000 \
  --writers 4 --batches 64 --arrivals-per-second 400 --pairs 2 --output-dir ./capacity-trials
```

Open **Evidence → Interleaved trial series** and select `series.json` together with the available `trial-*.json` files. The manifest records the binary checksum and the order and outcome of each attempt. The console checks each selected report against its recorded checksum and settings. A refused trial retains its original report. Failed and interrupted attempts stay visible. An attempt marked as started has no recorded outcome yet. The runner completes the other planned trials after a refusal or recoverable local failure.

Open **Check recorded traffic targets** to enter a maximum accepted p99 in milliseconds, a minimum accepted share of scheduled arrivals, and optionally a maximum restart-ready time. The console checks each verified trial against those limits. It shows missed scheduled arrivals and refusals separately, and reports incomplete evidence when a required measurement is missing. These targets apply to the recorded fixture and workload.

### Choose the next experiment

In **Capacity rehearsal reports**, open **Choose a follow-up experiment** and download the summary. The summary includes workload settings and measurements. It leaves out source rows, SQL, filenames, platform and commit identifiers.

```sh
python3 examples/guide_capacity.py --summary rowvane-capacity-summary.json --focus recovery
```

The helper works offline and offers two next tests for recovery, write latency, or admission. To ask an OpenAI model to rank the eligible tests, add `--model "$OPENAI_MODEL" --show-request` and review the JSON. When ready, replace `--show-request` with `--send` and set `OPENAI_API_KEY` in that process's environment. Choose a model that supports Structured Outputs. Optionally pass `--reasoning-effort` when your model supports it. The helper validates the returned experiment choices and displays the observations from the local summary. You run the suggested checks yourself. [OpenAI reasoning guide](https://developers.openai.com/api/docs/guides/reasoning)

## Inspect live checkpoint timing

In a running workspace, open **Overview → Checkpoint profile**, or use the read-only command below. It reports the latest completed manual or automatic checkpoint in this daemon run. The profile starts empty on open and resets at restart. Checkpoint failures leave the most recent successful observation available for the run.

```sh
rowvane-daemon checkpoint-profile --service-config ./orders/config.json
rowvane-daemon checkpoint --runtime-dir ./orders/runtime --profile yes
```

The second command performs a checkpoint and includes that operation's exact profile in its receipt. The timers cover preparation, retained history verification, candidate write and verification, publication and retirement where applicable. Publication includes file synchronization and the authority switch. Total writer storage time includes phases and coordinator overhead. A blank phase means that operation did not run. For example, the coordinator can verify and adopt an existing candidate without writing it again. The checkpoint profile carries no source rows or SQL.

Local API clients can check for `checkpoint_profile` in the authenticated status capabilities, then use `GET /api/v1/admin/checkpoints`. The response contains the current checkpoint and the last completed `profile` or `null`, under one instance, run and published commit. A failed cleanup can leave the current checkpoint ahead of the last completed profile. An explicit `POST` to the same path with `{"include_profile":true}` returns that request's timing with the normal receipt. Times use decimal nanosecond strings. Skipped phases are `null`.

## Inspect writer pressure

Use **Overview → Writer pressure** or the read-only command below to see how many direct submissions waited and whether data writes shared a WAL synchronization. The observation can be read during a checkpoint. Counters start fresh each time the daemon opens.

```sh
rowvane-daemon writer-pressure --service-config ./orders/config.json
```

The direct queue counts accepted mailbox attempts, including slot submissions and retries. Wait time ends when the writer starts executing the request or its group. A full writer mailbox is counted separately from request limits, build guards and refusals after execution starts. The console shows the bucket containing the p95 wait of requests that reached the writer.

For ordered sources, expand **Ordered source batches** after reading writer pressure. You can also run `writer-pressure --service-config ./orders/config.json --sources yes` on a daemon advertising `source_writer_pressure`. Source counts include batch mailbox attempts, admissions, attempts that began execution, waiting, and mailbox-full refusals. Attempts include retries and full-mailbox refusals. Read-only checks and requests rejected before trying the mailbox are excluded. Source and producer observations are reported together at the same cut, with the producer WAL synchronization counters unchanged.

WAL widths count successful synchronizations for producer transactions, including slot and gateway writes. A width of three means three new producer frames shared one synchronization. Ordered source batches, receipt replays, failed or indeterminate synchronizations, catalog writes and checkpoint files are outside these counters. A synchronized group can still have members to publish at the reported cut.

To measure a burst of traffic in the console, choose **Read writer pressure**, then **Mark baseline**. Send your workload and read writer pressure again. The interval shows new admissions and mailbox refusals, attempts that started, waiting before and after, the interval p95 wait bucket, and producer frames and synchronizations during the measurement. Attempts already queued at the baseline can start during the interval. An exact retry can change the counters at the same published commit. Replace or clear the baseline to measure another workload. A reconnect starts a new measurement.

Expand **Ordered source burst** to isolate source-batch traffic during that interval. API clients can request the same additional counters using `GET /api/v1/admin/writer-pressure?sources=yes` and compare them across observations within one run.

For a script, the authenticated `GET /api/v1/admin/writer-pressure` response includes `direct_queue.waits` with each bucket's `upper_micros` and decimal `count`. The final bucket has a `null` upper bound. `wal_data_syncs_by_width[0]` counts single-frame synchronizations. For an interval, subtract the earlier counters from the later counters in the same instance and run. The `writer_pressure` status capability identifies support for this read.

An operations job can collect a bounded stream of observations without holding a browser open.

```sh
rowvane-daemon writer-pressure --runtime-dir ./runtime --sources yes \
  --interval-ms 1000 --count 20 > pressure.ndjson
```

The monitor writes an initial `baseline` and subsequent `interval` JSON lines with exact counter differences, wait buckets, waiting depths, source counts and measured elapsed milliseconds. A verified restart in the same workspace emits `reset` with a new baseline. Use 100–60,000 milliseconds and 1–3,600 emitted frames, including baselines and resets. A missing session, changed workspace or inconsistent response ends the command. Omit `--sources yes` when monitoring direct and slot traffic only.

Open `pressure.ndjson` under **Evidence** → **Recorded writer pressure**. The console checks the recorded frames, summarizes admissions and refusals by queue and daemon run, and calculates the p95 wait bucket using all recorded interval samples. Select the busiest interval to see its exact counts and commits. The file contains recorded observations, so an intact final line does not establish command completion.

## Measure source correction cost

From a source checkout, run the release benchmark for one-key corrections with 1,000, 10,000, and 99,000 retained source revisions. It reports elapsed time, charged work and estimated staged bytes for live-only and delete-heavy histories. Each timed correction includes WAL synchronization. Compare runs on the same filesystem and hardware.

```sh
scripts/dev cargo test --locked --release -p rowvane-core --test source_benchmark \
  measure_source_correction_release -- --ignored --exact --nocapture
```
