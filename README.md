# RowVane

RowVane is a local SQL engine that keeps query results up to date as rows change. It supports projections, filters, inner joins, and grouped SUM and COUNT. The console shows results at a specific commit. A journal keeps committed changes available after a restart.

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

For durable browser delivery, create a separate directory with `mkdir -m 700 .tools/demo/gateway` and add `--gateway-dir .tools/demo/gateway` to the serve command.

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

## Tests

The Rust tests use Python 3.12 with DuckDB as an independent reference.

```sh
python3.12 -m venv .tools/python
.tools/python/bin/python -m pip install -r requirements-oracle.txt
scripts/check
scripts/dev npm --prefix console test
```
