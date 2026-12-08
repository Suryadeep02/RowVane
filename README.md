# RowVane

RowVane is a local SQL engine for reports that need to stay current as data changes. Give it rows and a `SELECT`, then send inserts, corrections, or deletes. It keeps the result up to date and shows which commit the result came from.

For example, a small shop can keep a revenue report grouped by customer segment. When an order changes from 3,000 to 4,500 cents, the matching total changes by 1,500 cents. The console lets you inspect the change and export the result at that commit.

```mermaid
flowchart LR
    A[App or data file] --> B[RowVane tables]
    B --> C[Maintained SQL view]
    C --> D[Local console or API]
```

## Start here

- Run the revenue sample, correct an order, and export the result. [Getting started](docs/getting-started.md)
- Run a Python example against a temporary daemon, or connect your own app through the CLI and local API. [Integration guide](docs/integrate.md)
- Install offline, diagnose startup, and back up or restore a workspace. [Operations guide](docs/operate.md)

RowVane supports a subset of SQL with filters, projections, inner and left joins, DISTINCT, and grouped SUM, COUNT, MIN, MAX, and AVG. It also supports typed decimal and UTC timestamp values. The daemon runs as a single local process and listens on loopback.

## Development

The engine owns SQL binding, incremental execution, and recovery. It uses sqlparser for parsing, SQLite for the optional delivery ledger, React for the console, and DuckDB to check test results.

Run the Rust and console tests from the repository root. The Rust test oracle uses Python 3.12.

```sh
python3.12 -m venv .tools/python
.tools/python/bin/python -m pip install -r requirements-oracle.txt
scripts/check
scripts/dev npm --prefix console test
```
