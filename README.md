# RowVane

RowVane keeps SQL reports current on one machine. You define tables and save a `SELECT` as a view. When your application sends inserts, corrections, or deletes, RowVane updates the affected parts of the saved result. Every published result has a commit number, so you can see which version of the data a dashboard or export used.

It’s for developers building dashboards alongside an app, analysts who need repeatable reports, and small teams maintaining a local reporting workflow. It’s a good fit when the report stays mostly the same and the records behind it keep changing.

- **Sales and inventory reports.** When an order is corrected from 3,000 to 4,500 cents, the matching revenue total changes by 1,500 cents. You can inspect the change in the console and export the result at that commit.
- **Live dashboards.** Send changes from a PostgreSQL orders table or an app that submits batches, then follow a saved view as new results are published.
- **Repeatable imports.** Load CSV or JSON Lines exports, or replay an ordered series of Debezium changes into a local workspace and hand a fixed result to another tool.
- **Checked corrections.** Preview exact additions and removals in a saved report before committing a batch.

The daemon runs as a single local process and listens on loopback. The browser console, CLI, and local HTTP API share that workspace.

```mermaid
flowchart LR
    A[App or data file] --> B[RowVane tables]
    B --> C[Maintained SQL view]
    C --> D[Local console or API]
```

## Start here

- Run the revenue sample, correct an order, and export the result. [Getting started](docs/getting-started.md)
- Run a Python example, follow a live report, or send changes from PostgreSQL. [Integration guide](docs/integrate.md)
- Load a flat JSON Lines export from a file or a cloud warehouse. [JSON Lines import](docs/integrate.md#load-a-json-lines-snapshot)
- Rehearse late arrivals, cancellations, and duplicate delivery against a report with synthetic cases, or check that an allowed field edit preserves a metric. [Report rehearsal](docs/integrate.md#rehearse-a-report-with-synthetic-events) · [Metric invariants](docs/integrate.md#test-a-metric-invariant)
- Compare different interpretations of a business metric using optional AI drafts and locally executed synthetic examples, then save the chosen rule for future SQL regression checks. [Metric comparison](docs/integrate.md#compare-an-ambiguous-metric)
- Check whether an integer threshold includes the exact boundary, using a reviewed rule and a native synthetic test. [Threshold rehearsal](docs/integrate.md#test-a-threshold-rule)
- Try out-of-order source revisions, conflicts, and retries before connecting an upstream feed. [Source delivery rehearsal](docs/integrate.md#rehearse-revision-and-retry-behavior-for-a-source)
- Follow a built-in walkthrough to see when a delayed feed is ready to report. [Event-time walkthrough](docs/integrate.md#rehearse-when-a-time-based-report-is-ready)
- Find common answers and direct links to the right screen under **Help**. [Help guide](docs/getting-started.md#find-an-answer-in-help)
- Install offline, diagnose startup, and back up or restore a workspace. [Operations guide](docs/operate.md)

RowVane supports a subset of SQL with filters, projections, inner and left joins, DISTINCT, and grouped SUM, COUNT, MIN, MAX, and AVG. It also supports typed decimal and UTC timestamp values.

## Development

The engine owns SQL binding, incremental execution, and recovery. It uses sqlparser for parsing, SQLite for the optional delivery ledger, React for the console, and DuckDB to check test results.

Run the Rust and console tests from the repository root. The Rust test oracle uses Python 3.12.

```sh
python3.12 -m venv .tools/python
.tools/python/bin/python -m pip install -r requirements-oracle.txt
scripts/check
scripts/dev npm --prefix console test
```

## License

RowVane is licensed under the [Apache License 2.0](LICENSE). See the [copyright notice](NOTICE) and [third-party notices](THIRD_PARTY_NOTICES.txt).
