# RowVane

RowVane is an incremental SQL engine under active local development. It owns its relational execution, staged state transitions and recovery implementation. The complete design target is stages A–E; current progress and evidence are recorded in [implementation status](IMPLEMENTATION_STATUS.md).

## Current development

Rust 1.100.0 is pinned. In this checkout the toolchain lives in ignored `.tools/` and is invoked through `scripts/dev`. On another machine, install the pinned toolchain with rustup and configure the local Cargo/Rustup homes or adapt the wrapper to the existing installation. Dependencies are pinned in Cargo.lock; they must be fetched once before offline checks.

```sh
scripts/check
```

This runs the workspace tests, formatting check and Clippy with warnings denied. The core library maintains predicates, projections, exact SUM/COUNT and indexed inner joins through atomic keyed batches. A single durable coordinator owns recovery and retry metadata. The loopback daemon exposes authenticated commands, complete bounded results and observational events. Durability evidence covers the documented persistence model and macOS process-crash tests. Linux and power-loss validation are pending. See the [local API guide](docs/api-v1.md) for startup and request examples.

The optional console validates supported SQL, previews typed batches and shows materialized results from the same daemon. See the [console guide](docs/console.md) to build it and run the synthetic revenue sample.

## Stage A workload scope

Create tables and register their views before loading the referenced rows. Use typed Boolean, text and signed int64 inputs with explicit NULLs in nullable columns. Views support finite projections and predicates, one inner equijoin, GROUP BY, SUM and COUNT. Aggregates use exact decimal-string int128 results. Mutations use ordered atomic batches with bounded producer receipts.

Results describe the current RowVane commit using the current keyed source rows. A dimension correction can change the grouping of an older fact. Stage C owns event-time history, source revision ordering, late-data policy and fixed-scale financial types. Stage B owns post-load query registration and bounded result paging. The listener serves only numeric loopback and each authorized run uses a local capability.

Store a pre-attributed value such as `segment_at_sale` on a fact when the result should use its original attribution. For fixed-unit reporting, group integer minor units by currency. A cancellation can retain its source row and retract its contribution through a status filter. A separate signed refund row remains a counted fact.

## Verification

The test suite requires the independent Python oracle; missing setup fails explicitly. Create an isolated environment with Python 3.12 and install the pinned test dependency once:

```sh
python3 -m venv .tools/python
.tools/python/bin/python -m pip install -r requirements-oracle.txt
scripts/check-oracle
```

An existing environment can be selected with an absolute `ROWVANE_ORACLE_PYTHON`. The standard generated run uses 16 seeds and 64 batch steps per seed. Set `ROWVANE_ORACLE_SEEDS` and `ROWVANE_ORACLE_STEPS` for a larger deterministic run. Each accepted/rejected prefix checks an independent keyed base model and full DuckDB result bags. Synthetic failure replays are retained in ignored `target/oracle-failures/`.

The supplied blueprint is a preserved local design input. [Foundation decisions](docs/adr/0001-foundation.md), [dependency inventory](docs/dependencies.md) and the active packet plans describe the implementation boundary. Normal query execution uses owned operators; DuckDB is an independent test oracle only.

Run `scripts/check-crashes` for the explicit modeled persistence and owned-child process-kill profile. Test-only disposable directories and JSON reports remain in ignored `.tools/`; failed native cases are retained for reproduction. See [recovery evidence](docs/evidence/a5-a6-recovery.md) for checked boundaries, assumptions and exclusions.


Run `scripts/check-checkpoints` for checkpoint publication and retirement crashes, plus six fixed pause and startup samples. Run `scripts/check-backups` for protected cold packages, guarded restore, fault schedules and exact-predecessor compatibility. Native backup runtime tests cover Apple Silicon macOS. The Windows GNU check covers the portable library build. [Checkpoint evidence](docs/evidence/a7a-checkpoints.md), [backup review](docs/evidence/a7b-review.md)

Run `scripts/check-performance` with a fresh output directory for the in-memory and durable release profiles, including adverse workloads. The console refresh has a separate measurement command. [Performance reproduction](docs/performance.md)
