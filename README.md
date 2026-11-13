# RowVane

RowVane is an incremental SQL engine under active local development. It owns its relational execution, staged state transitions and recovery implementation. The complete design target is stages A–E; current progress and evidence are recorded in [implementation status](IMPLEMENTATION_STATUS.md).

## Current development

Rust 1.100.0 is pinned. In this checkout the toolchain lives in ignored `.tools/` and is invoked through `scripts/dev`. On another machine, install the pinned toolchain with rustup and configure the local Cargo/Rustup homes or adapt the wrapper to the existing installation. Dependencies are pinned in Cargo.lock; they must be fetched once before offline checks.

```sh
scripts/check
```

This runs the workspace tests, formatting check and Clippy with warnings denied. The core library now maintains predicates, projections, exact SUM/COUNT and indexed inner joins through atomic keyed batches. It does not yet provide a query daemon, console or durability guarantee.

The test suite requires the independent Python oracle; missing setup fails explicitly. Create an isolated environment with Python 3.12 and install the pinned test dependency once:

```sh
python3 -m venv .tools/python
.tools/python/bin/python -m pip install -r requirements-oracle.txt
scripts/check-oracle
```

An existing environment can be selected with an absolute `ROWVANE_ORACLE_PYTHON`. The standard generated run uses 16 seeds and 64 batch steps per seed. Set `ROWVANE_ORACLE_SEEDS` and `ROWVANE_ORACLE_STEPS` for a larger deterministic run. Each accepted/rejected prefix checks an independent keyed base model and full DuckDB result bags. Synthetic failure replays are retained in ignored `target/oracle-failures/`.

The supplied blueprint is a preserved local design input. [Foundation decisions](docs/adr/0001-foundation.md), [dependency inventory](docs/dependencies.md) and the active packet plans describe the implementation boundary. Normal query execution uses owned operators; DuckDB is an independent test oracle only.
