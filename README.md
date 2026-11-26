# RowVane

RowVane is an incremental SQL engine under active local development. It owns its relational execution, staged state transitions and recovery implementation. The complete design target is stages A–E; current progress and evidence are recorded in [implementation status](IMPLEMENTATION_STATUS.md).

## Current development

Rust 1.100.0 is pinned. In this checkout the toolchain lives in ignored `.tools/` and is invoked through `scripts/dev`. On another machine, install the pinned toolchain with rustup and configure the local Cargo/Rustup homes or adapt the wrapper to the existing installation. Dependencies are pinned in Cargo.lock; they must be fetched once before offline checks.

```sh
scripts/check
```

This runs the workspace tests, formatting check and Clippy with warnings denied. The core library now maintains predicates, projections, exact SUM/COUNT and indexed inner joins through atomic keyed batches. It also has a single durable coordinator with strict recovery and retry metadata. It does not yet provide a query daemon or console. Durability evidence is limited to the documented persistence model and macOS process-crash tests; Linux and power-loss validation remain pending.

The test suite requires the independent Python oracle; missing setup fails explicitly. Create an isolated environment with Python 3.12 and install the pinned test dependency once:

```sh
python3 -m venv .tools/python
.tools/python/bin/python -m pip install -r requirements-oracle.txt
scripts/check-oracle
```

An existing environment can be selected with an absolute `ROWVANE_ORACLE_PYTHON`. The standard generated run uses 16 seeds and 64 batch steps per seed. Set `ROWVANE_ORACLE_SEEDS` and `ROWVANE_ORACLE_STEPS` for a larger deterministic run. Each accepted/rejected prefix checks an independent keyed base model and full DuckDB result bags. Synthetic failure replays are retained in ignored `target/oracle-failures/`.

The supplied blueprint is a preserved local design input. [Foundation decisions](docs/adr/0001-foundation.md), [dependency inventory](docs/dependencies.md) and the active packet plans describe the implementation boundary. Normal query execution uses owned operators; DuckDB is an independent test oracle only.

Run `scripts/check-crashes` for the explicit modeled persistence and owned-child process-kill profile. Test-only disposable directories and JSON reports remain in ignored `.tools/`; failed native cases are retained for reproduction. See [recovery evidence](docs/evidence/a5-a6-recovery.md) for checked boundaries, assumptions and exclusions.


Run `scripts/check-checkpoints` for the checkpoint publication/retirement crash matrix and explicit synchronous-pause profile. It includes three samples at1,000 and10,000 fact rows plus their label tables. The current debug10,000-row rebuild takes130–133 seconds per sample, so the explicit profile takes several minutes; the ordinary workspace test uses a32-row smoke case. See [checkpoint evidence](docs/evidence/a7a-checkpoints.md) for bytes, pause/startup costs, current limits and independent-review status. A checkpoint is internal recovery state; cold backup/restore remains the next packet.
