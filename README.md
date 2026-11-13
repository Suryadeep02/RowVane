# RowVane

RowVane is an incremental SQL engine under active local development. It owns its relational execution, staged state transitions and recovery implementation. The complete design target is stages A–E; current progress and evidence are recorded in [implementation status](IMPLEMENTATION_STATUS.md).

## Current development

Rust 1.100.0 is pinned. In this checkout the toolchain lives in ignored `.tools/` and is invoked through `scripts/dev`. On another machine, install the pinned toolchain with rustup and configure the local Cargo/Rustup homes or adapt the wrapper to the existing installation. Dependencies are pinned in Cargo.lock; they must be fetched once before offline checks.

```sh
scripts/check
```

This runs the workspace tests, formatting check and Clippy with warnings denied. The core library currently establishes exact typed values, schema validation, canonical request/row identity checked signed-multiset operations and a finite SQL allowlist/binder. It does not yet provide a query daemon, console or durability guarantee.

The supplied blueprint is a preserved local design input. [Foundation decisions](docs/adr/0001-foundation.md), [dependency inventory](docs/dependencies.md) and the active packet plans describe the implementation boundary. Normal query execution will use owned operators; DuckDB will be an independent test oracle only.
