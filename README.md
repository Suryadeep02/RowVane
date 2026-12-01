# RowVane

RowVane is an incremental SQL engine under active local development. It owns its relational execution, staged state transitions and recovery implementation. The complete design target is stages A–E; current progress and evidence are recorded in [implementation status](IMPLEMENTATION_STATUS.md).

## Current development

The tested native platform is Apple Silicon macOS on APFS. Start with Rustup and its Cargo proxies on your path, Node 24.23.0 for the console, and Python 3.12 for the independent checks. The project wrapper keeps Rust tools and caches under ignored `.tools/`.

```sh
scripts/dev rustup toolchain install 1.100.0 --profile minimal --component rustfmt --component clippy
scripts/dev cargo fetch --locked
python3 -m venv .tools/python
.tools/python/bin/python -m pip install -r requirements-oracle.txt
npm_config_cache="$PWD/.tools/npm-cache" scripts/dev npm --prefix console ci --no-audit
```

The commands above populate the toolchain and dependency caches. With the pinned toolchain, Python environment and caches already installed, run the offline setup below. Native builds and tests use those installed dependencies.

```sh
scripts/dev cargo fetch --locked --offline
npm_config_cache="$PWD/.tools/npm-cache" scripts/dev npm --prefix console ci --offline --no-audit
```

```sh
scripts/check
```

This runs the workspace tests, formatting check and Clippy with warnings denied. The core library maintains predicates, projections, exact SUM/COUNT and indexed inner joins through atomic keyed batches. A single durable coordinator owns recovery and retry metadata. The loopback daemon exposes authenticated commands, complete bounded results and observational events. Durability evidence covers the documented persistence model and macOS process-crash tests. Linux and power-loss validation are pending. See the [local API guide](docs/api-v1.md) for startup and request examples.

The optional console validates supported SQL, previews typed batches and shows materialized results from the same daemon. See the [console guide](docs/console.md) to build it and run the synthetic revenue sample.

## Reproduce correction and recovery

Follow the commands below from the checkout. Leave the supervisor terminal open until you finish inspecting the recovered run.

```sh
scripts/dev cargo build --offline --locked -p rowvane-daemon
scripts/dev npm --prefix console run build
mkdir -m 700 .tools/readme-labs
target/debug/rowvane-daemon demo-trace --sample revenue > .tools/readme-labs/revenue-trace.json
.tools/python/bin/python -I -B testkit/recovery_lab.py --workspace .tools/readme-labs/revenue --keep-open
```

The owned lab checkpoints at commit 5, acknowledges the sample correction at commit 6, then kills and reopens its own daemon. In another terminal run the independent check.

```sh
.tools/python/bin/python -I -B testkit/check_recovery_cut.py \
  --recovery-report .tools/readme-labs/revenue/recovery.json \
  > .tools/readme-labs/revenue/comparison.json
```

Connect to the address in the lab’s private `runtime/session.json` using its capability. Workspace shows commit 6. Recovery lab opens `recovery.json`. Evidence opens `comparison.json` and downloads either the inspected cut metadata or the fixed synthetic comparison. In Trace, open `revenue-trace.json` and select S1. That recorded trace comes from a separate in-memory run with its own commit numbering. Press Enter in the supervisor terminal to stop its child. To repeat, choose a fresh lab path. [Console guide](docs/console.md), [owner walkthrough](docs/walkthrough.md)

## Stage A workload scope

Create tables and register their views before loading the referenced rows. Use typed Boolean, text and signed int64 inputs with explicit NULLs in nullable columns. Views support finite projections and predicates, one inner equijoin, GROUP BY, SUM and COUNT. Aggregates use exact decimal-string int128 results. Mutations use ordered atomic batches with bounded producer receipts.

Results describe the current RowVane commit using the current keyed source rows. A dimension correction can change the grouping of an older fact. Stage C owns event-time history, source revision ordering, late-data policy and fixed-scale financial types. Stage B owns post-load query registration and bounded result paging. The listener serves only numeric loopback and each authorized run uses a local capability.

Store a pre-attributed value such as `segment_at_sale` on a fact when the result should use its original attribution. For fixed-unit reporting, group integer minor units by currency. A cancellation can retain its source row and retract its contribution through a status filter. A separate signed refund row remains a counted fact.

## Verification

The test suite uses the independent Python oracle in the isolated environment installed above.

```sh
scripts/check-oracle
```

An existing environment can be selected with an absolute `ROWVANE_ORACLE_PYTHON`. The standard generated run uses 16 seeds and 64 batch steps per seed. Set `ROWVANE_ORACLE_SEEDS` and `ROWVANE_ORACLE_STEPS` for a larger deterministic run. Each accepted/rejected prefix checks an independent keyed base model and full DuckDB result bags. Synthetic failure replays are retained in ignored `target/oracle-failures/`.

The supplied blueprint is a preserved local design input. [Foundation decisions](docs/adr/0001-foundation.md), [dependency inventory](docs/dependencies.md) and the active packet plans describe the implementation boundary. Normal query execution uses owned operators; DuckDB is an independent test oracle only.

Run `scripts/check-crashes` for the explicit modeled persistence and owned-child process-kill profile. Test-only disposable directories and JSON reports remain in ignored `.tools/`; failed native cases are retained for reproduction. See [recovery evidence](docs/evidence/a5-a6-recovery.md) for checked boundaries, assumptions and exclusions.


Run `scripts/check-checkpoints` for checkpoint publication and retirement crashes, plus six fixed pause and startup samples. Run `scripts/check-backups` for protected cold packages, guarded restore, fault schedules and exact-predecessor compatibility. Native backup runtime tests cover Apple Silicon macOS. The Windows GNU check covers the portable library build. [Checkpoint evidence](docs/evidence/a7a-checkpoints.md), [backup review](docs/evidence/a7b-review.md)

Run `scripts/check-performance` with a fresh output directory for the in-memory and durable release profiles, including adverse workloads. The console refresh has a separate measurement command. [Performance reproduction](docs/performance.md)

## Setup errors

| Observation | Recovery |
|---|---|
| Cargo or the pinned toolchain is unavailable | Put the Rustup proxies on your path, install Rust 1.100.0 with the setup command, and check `scripts/dev cargo --version`. |
| The port is occupied | Use an available numeric loopback port or let the daemon select one with `--bind 127.0.0.1:0`. Read the new address and capability from that run’s session file. |
| The data directory is already locked | Connect to the daemon that owns it or stop that daemon cleanly before running an offline command. Keep its files in place. |
| The runtime directory is refused | Create a separate owner-only directory with mode 0700. On macOS, use a location without an inherited extended ACL. |
| Storage metadata or format is refused | Preserve the complete directory. Use the compatible release or verify a cold backup in a separate destination. |
| The console reports an incompatible API or appears stale | Rebuild the console with the pinned lockfile, restart the matching daemon and reconnect with its new capability. |
