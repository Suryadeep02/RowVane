# RowVane

RowVane is an incremental SQL engine under active local development. It owns its relational execution, staged state transitions and recovery implementation. The complete design target is stages A–E; current progress and evidence are recorded in [implementation status](IMPLEMENTATION_STATUS.md).

## Current development

Rust 1.100.0 is pinned. In this checkout the toolchain lives in ignored `.tools/` and is invoked through `scripts/dev`. On another machine, install the pinned toolchain with rustup and configure the local Cargo/Rustup homes or adapt the wrapper to the existing installation. Dependencies are pinned in Cargo.lock; they must be fetched once before offline checks.

```sh
scripts/check
```

This runs the workspace tests, formatting check and Clippy with warnings denied. The core library maintains predicates, projections, exact SUM/COUNT and indexed inner joins through atomic keyed batches. A single durable coordinator owns recovery and retry metadata. The loopback daemon exposes authenticated commands, complete bounded results and observational events. Durability evidence covers the documented persistence model and macOS process-crash tests. Linux and power-loss validation are pending. See the [local API guide](docs/api-v1.md) for startup and request examples.

The optional console validates supported SQL, previews typed batches and shows materialized results from the same daemon. See the [console guide](docs/console.md) to build it and run the synthetic revenue sample.

The test suite requires the independent Python oracle; missing setup fails explicitly. Create an isolated environment with Python 3.12 and install the pinned test dependency once:

```sh
python3 -m venv .tools/python
.tools/python/bin/python -m pip install -r requirements-oracle.txt
scripts/check-oracle
```

An existing environment can be selected with an absolute `ROWVANE_ORACLE_PYTHON`. The standard generated run uses 16 seeds and 64 batch steps per seed. Set `ROWVANE_ORACLE_SEEDS` and `ROWVANE_ORACLE_STEPS` for a larger deterministic run. Each accepted/rejected prefix checks an independent keyed base model and full DuckDB result bags. Synthetic failure replays are retained in ignored `target/oracle-failures/`.

The supplied blueprint is a preserved local design input. [Foundation decisions](docs/adr/0001-foundation.md), [dependency inventory](docs/dependencies.md) and the active packet plans describe the implementation boundary. Normal query execution uses owned operators; DuckDB is an independent test oracle only.

Run `scripts/check-crashes` for the explicit modeled persistence and owned-child process-kill profile. Test-only disposable directories and JSON reports remain in ignored `.tools/`; failed native cases are retained for reproduction. See [recovery evidence](docs/evidence/a5-a6-recovery.md) for checked boundaries, assumptions and exclusions.


Run `scripts/check-checkpoints` for checkpoint publication/retirement crashes and six fixed pause/startup samples. See [checkpoint evidence](docs/evidence/a7a-checkpoints.md) and the separate before/after review measurements; the earlier130–133s debug rebuild was corrected before A7b. Run `scripts/check-backups` for protected cold packages, guarded restore, modeled/native failures, owned process crashes and exact-predecessor compatibility. [A7b evidence](docs/evidence/a7b-cold-backup.md) and [review closure](docs/evidence/a7b-review.md) state actual limits and exclusions. Native backup APIs are Unix-only; a WindowsGNU pure-library build is checked separately without a Windows runtime claim. The owner requested a pause after A7b; the [handoff](docs/HANDOFF.md) records the next A8 packet.

The [local API guide](docs/api-v1.md) covers daemon startup, loopback authentication, typed requests, snapshots and the event cursor. The A8 review status is tracked in [implementation status](IMPLEMENTATION_STATUS.md).
