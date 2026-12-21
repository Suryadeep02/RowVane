# Integrate RowVane with your app

Run the daemon on the same machine as your app. Your app writes changes to RowVane and reads the result of a saved `SELECT`. Keep the system that creates the records as your source of truth. RowVane maintains the reports and other derived results you register.

| What you have | Where to start |
| --- | --- |
| A script that applies explicit row changes | Use `rowvane-daemon submit` for writes and the HTTP API for reads. |
| A changing upstream feed with a revision for each key | Use a versioned source and submit source batches. |
| A live PostgreSQL orders table | Run the [transactional outbox example](#connect-live-postgresql). |
| A CSV or NDJSON file of changes | [Import it with the daemon running or stopped](#import-a-file). |
| A dashboard or job that reads results | Fetch a snapshot or page through a pinned result. |

## Run the Python example

Build the daemon as shown in [Getting started](getting-started.md#build-and-start-the-sample). From the repository root, run the example with Python 3.

```sh
python3 examples/revenue_integration.py --daemon target/debug/rowvane-daemon
```

Use the extracted `RowVane/rowvane-daemon` path with an offline install. The script uses Python's standard library, starts its own temporary daemon, and removes the temporary workspace when it exits. It creates an orders table and a revenue view, submits two batches, reads each result with one row per page, verifies the pinned export, and checks the retained receipt.

```json
{
  "initial_commit": "4",
  "initial_totals_cents": {"east": 1300, "west": 800},
  "corrected_commit": "5",
  "corrected_totals_cents": {"east": 1600, "west": 800},
  "confirmed_sequence": "2",
  "receipt_reused": true,
  "export_verified": true
}
```

The order correction replaces the earlier amount for the same primary key. The second read reports the new total at commit 5. Checking the receipt leaves that commit unchanged. [Example source](../examples/revenue_integration.py)

## Set up your catalog with a manifest

Save your table and view definitions in a JSON file. Use UUIDv4 IDs you will keep for later writes and reads. This `catalog.json` creates a table and a report for inventory changes.

```json
{
  "format_version": "1",
  "tables": [
    {
      "table_id": "59a9b02d-b929-412b-98fc-94e6f07dab11",
      "definition": {
        "name": "inventory",
        "primary_key_column_id": "59a9b02d-b929-412b-98fc-94e6f07dab12",
        "columns": [
          {"column_id": "59a9b02d-b929-412b-98fc-94e6f07dab12", "name": "sku", "type": "int64", "nullable": false},
          {"column_id": "59a9b02d-b929-412b-98fc-94e6f07dab13", "name": "quantity", "type": "int64", "nullable": false}
        ]
      }
    }
  ],
  "views": [
    {
      "view_id": "59a9b02d-b929-412b-98fc-94e6f07dab14",
      "name": "stock_on_hand",
      "sql": "SELECT sku, quantity FROM inventory"
    }
  ]
}
```

Point the command at the private runtime directory of your running daemon.

```sh
rowvane-daemon check-catalog --runtime-dir ./runtime --manifest catalog.json
rowvane-daemon apply-catalog --runtime-dir ./runtime --manifest catalog.json
```

`check-catalog` reads the catalog and reports the checked commit, the number of new and unchanged definitions, and whether the daemon is ready for writes. It checks names, IDs and view SQL against current schemas and new tables in the manifest. New sources must have capacity and an unclaimed empty target with compatible retention. `apply-catalog` checks these conditions before creating definitions. The daemon checks again when each source registers.

`apply-catalog` creates tables before their initial views and prints the number of applied and unchanged definitions. Use it before loading data. Each definition commits separately. If setup is interrupted, run the same file again to continue. Definitions already applied with the same IDs and effective schema stay at their existing commits. A migrated table or a view built or replaced through the view lifecycle is reported as a conflict. Use the [write commands](#write-explicit-row-changes) to load data once setup succeeds.

### Build or replace a report on loaded tables

Save a SELECT query in a UTF-8 SQL file of up to 32 KiB. Use `prepare-view` to check it against the running workspace and save a guarded build request.

```sh
rowvane-daemon prepare-view --runtime-dir ./runtime --input report.sql \
  --new-name "Inventory total" --output build-view.json
rowvane-daemon build-view --runtime-dir ./runtime --request build-view.json
```

Preparation reads the query and catalog at one published commit. It generates the view and operation IDs and records the checked commit as `expected_commit`. The output is a new owner-only file. Omitting `--output` prints the request to standard output. Run the write against the same runtime. The write checks the current commit, write authority and build limits before publishing.

To edit an existing report, export its current SQL to a new file and make your changes there. Use `--view-name` with the exact registered name or `--view` with the ID from `list-views`. Add `--confirm-plaintext yes` to the export for an encrypted workspace.

```sh
rowvane-daemon export-view-sql --runtime-dir ./runtime --view-name "Inventory total" \
  --output changed-report.sql
# Edit changed-report.sql before preparing the replacement.
rowvane-daemon prepare-view --runtime-dir ./runtime --input changed-report.sql \
  --view-name "Inventory total" --output replace-view.json
rowvane-daemon replace-view --runtime-dir ./runtime --request replace-view.json
```

A replacement request records the current view generation. A successful replacement advances it. A reader that already pinned the former result can finish reading it. If the write reply is lost, retry the exact same request file to recover its retained receipt. If a write definitively refuses a stale cut, run preparation again to get a new request at the latest cut.

Use `validate-query --runtime-dir ./runtime --input report.sql` when you want the checked output columns, input row counts, candidate-row upper bound and build limits. Existing hand-written request files also work. They can specify an exact commit or use `null` for the current cut.

### Find tables and inspect their schemas

```sh
rowvane-daemon list-tables --runtime-dir ./runtime
rowvane-daemon table-schema --runtime-dir ./runtime --table-name inventory
```

The list shows each table's ID, name and current schema version at the reported commit. Use the exact name from the list, including its capitalization, or pass a UUID with `--table`. Schema inspection also shows the columns in write order and the primary key.

### Draft SQL with OpenAI

In **Workspace** open **Query editor** → **Draft SQL with AI**. Select the tables and columns needed for your report, then choose **Download table schemas**. Every chosen table includes its primary key. For a join, also select the columns that match rows between tables. The helper sends the selected metadata and your question, so review both before sending. The download and the request preview work offline.

Run the helper with Python 3 from the source checkout or the extracted `RowVane` directory. Write your question in a UTF-8 file, for example `question.txt` containing `What is the total stock by warehouse?`. Set `OPENAI_MODEL` to a model available to your API project that supports Structured Outputs. Review the exact request first.

```sh
python3 examples/draft_report.py --schema ./rowvane-report-schema.json \
  --question-file ./question.txt --model "$OPENAI_MODEL" --show-request
```

If the selected model supports a reasoning effort setting, you can include `--reasoning-effort` in the preview and send commands. [OpenAI reasoning guide](https://developers.openai.com/api/docs/guides/reasoning)

Load your API key from your local secret store into `OPENAI_API_KEY` for the helper process. Then send the reviewed request and validate the returned SQL against a running RowVane workspace. The helper requests `store: false` and saves the validated SQL to a new owner-only file. Each send may incur OpenAI API usage charges. [OpenAI API setup](https://developers.openai.com/api/docs/quickstart)

```sh
python3 examples/draft_report.py --schema ./rowvane-report-schema.json \
  --question-file ./question.txt --model "$OPENAI_MODEL" --send \
  --daemon ./target/release/rowvane-daemon --runtime-dir ./runtime --output ./report-draft.sql
```

From an extracted archive, use `--daemon ./rowvane-daemon` in the send command.

Use **Open SQL draft** to review the generated query against the current workspace. Check the referenced tables, columns, and filters, then use **Preview rows** to see what it returns locally. Save the report when the result answers your question.

### Rehearse a report with synthetic events

Check what happens when a customer arrives late, a return cancels an order, or the same transaction is delivered twice. A rehearsal runs your SQL and synthetic changes in a disposable RowVane workspace. Each case starts from its own seed, checks the complete result after each change, and stops at its first unexpected result.

Run the included example with Python 3.9 or newer. Set `DAEMON=./target/release/rowvane-daemon` for a source build or `DAEMON=./rowvane-daemon` in an extracted archive.

```sh
umask 077
sample=examples/report_rehearsal
python3 -B examples/rehearse_report.py run --daemon "$DAEMON" \
  --schema "$sample/schema.json" --sql "$sample/report.sql" \
  --suite "$sample/suite.json" --reviewed > rehearsal-result.json
```

Open **Evidence** → **Report rehearsal** in the console and select the result file. Expand a step to see which typed tuples were added or removed, including their multiplicities. In the example, two orders for the same missing customer appear as one tuple with multiplicity two. When the customer arrives, both orders move to their new segment. A retry after restart returns the same receipt and result.

To check your own report, use the table schema download from **Query editor**, select every column used by the report, and supply its SQL in a local file. If the SQL uses `SELECT *`, include every column from the affected tables. The rehearsal uses the exact schema you supply. Review the expected tuples and pass `--reviewed` to record that review in the result. Exit status 0 means the recorded expectations matched, 2 means at least one case differed, and 1 means the tool could not finish. Add `--counterexample-output ./failing-case.json` to save the first differing case through the failing step. Use that file as `--suite` when you retry with corrected SQL.

A suite supports up to four cases, four changes per case and 16 mutations per seed or change. Each expected bag is the complete result, capped at 128 distinct rows. Give each tuple once and use its multiplicity to represent identical rows. Give upsert values in table column order and expected tuple values in report column order. Integer, decimal, timestamp and multiplicity values are strings. Use UTC epoch microseconds for timestamps, JSON booleans for boolean values, and JSON null for SQL NULL. Each delete includes just the table's primary key.

For small supported queries, the helper also compares the maintained result with a fresh calculation at the same commit. Both computations use RowVane, so review the business expectation as a separate check. A transaction replay checks duplicate delivery of the exact request. To check a business event sent as a new transaction, write its effect as another step with its own expected result.

#### Draft synthetic cases with OpenAI

Write a plain-English rule with enough detail to calculate the expected results. For an order report, specify when to include a missing customer, where the segment comes from, and what to do with repeated rows. Preview the request with a Structured Outputs model. [OpenAI Structured Outputs guide](https://developers.openai.com/api/docs/guides/structured-outputs)

```sh
python3 -B examples/rehearse_report.py draft --daemon "$DAEMON" \
  --schema "$sample/schema.json" --sql "$sample/report.sql" \
  --rule-file "$sample/rule.txt" --model "$OPENAI_MODEL" --show-request
```

The preview starts a private local daemon to read the query's output shape. The request includes your written rule, the selected table schemas and the output column names, types and nullability. SQL, source rows and local paths stay on your machine. Choose names and a rule you are comfortable sharing. To send, load `OPENAI_API_KEY` into the helper's environment and replace `--show-request` with `--send --output ./proposed-suite.json`. The helper requests `store: false`, checks the returned fixture, and creates a new owner-only file. Review the values and expected results, then run it offline with `--suite ./proposed-suite.json`.

### Compare an ambiguous metric

A business question such as “How many customers placed an order?” can have different meanings when orders arrive late, repeat, or carry a missing customer ID. Use the metric comparison helper to draft two SQL interpretations and a shared synthetic history. Give it the schema and a local text file containing the question. Preview the provider request before sending it.

```sh
umask 077
python3 -B examples/compare_metric_choices.py draft --schema schema.json \
  --question-file question.txt --model "$OPENAI_MODEL" --show-request
python3 -B examples/compare_metric_choices.py draft --schema schema.json \
  --question-file question.txt --model "$OPENAI_MODEL" --send --daemon "$DAEMON" --output choices.json
```

The send step uses your configured OpenAI API key and supplies the schema and question. Use synthetic examples and avoid private business details in the question. The helper checks both SQL candidates against a disposable RowVane workspace before saving. Compare them locally using the same synthetic history.

```sh
python3 -B examples/compare_metric_choices.py compare --schema schema.json \
  --daemon "$DAEMON" --proposal choices.json --counterexample-output witness.json > comparison.json
python3 -B examples/compare_metric_choices.py choose --schema schema.json \
  --daemon "$DAEMON" --proposal choices.json --choice second --output selection.json
python3 -B examples/compare_metric_choices.py rehearse --schema schema.json \
  --daemon "$DAEMON" --selection selection.json --reviewed
```

Open the comparison under **Evidence** → **Report rehearsal** → **Open report evidence**. The first interpretation is the baseline and the second is the candidate. Exit code 2 from compare means a report or its output schema differed on the synthetic history. Exit code 0 means the observed histories matched. Choose `first` or `second` after reviewing the meaning and expected results. The selection contains native-observed expected bags. Review them before passing `--reviewed`. These commands leave your live workspace untouched.

To review a business choice directly in the console, save a decision file from an already validated proposal.

```sh
python3 -B examples/compare_metric_choices.py decision --schema schema.json \
  --daemon "$DAEMON" --proposal choices.json --output metric-decision.json
```

The helper reproduces the first actual difference under matching output schemas and saves the synthetic change, both business rules, SQL queries, and complete observed result bags. Open the file in **Report rehearsal** and choose either interpretation or reject both. Download the chosen SQL as a draft to validate in Workspace. Try **Try the metric decision example** in Evidence for a recorded shipment scenario without using a provider.

Choose **Download metric regression** to freeze the selected interpretation and its exact native expectation, or save it directly with the CLI. Keep the JSON private because it contains the proposal, both SQL queries, observed bags and synthetic history.

```sh
python3 -B examples/compare_metric_choices.py save-regression --daemon "$DAEMON" \
  --decision metric-decision.json --choice second --output metric-regression.json
python3 -B examples/compare_metric_choices.py regress --daemon "$DAEMON" \
  --regression metric-regression.json --candidate-sql revised.sql
```

The offline check reproduces the saved decision before running the candidate SQL at the recorded synthetic history. Exit code 0 means the candidate matches the chosen exact output schema and weighted rows. Exit code 2 means they differ. Exit code 1 means the check could not establish the comparison. No provider or live workspace is needed.

### Test a metric invariant

Some business rules require a result to remain unchanged after an edit. For example, a revenue report grouped by region should still show the same revenue when you edit an unrelated customer display label. Use a reviewed synthetic rehearsal suite with an exact expected result at its seed. Save allowed non-key field edits to a file such as `allowed.json`.

```json
{"format":"rowvane-metric-invariant-options-v1","case_index":"0","mutations":[{"seed_index":"0","column":"label","value":"another synthetic label"}]}
```

Case and seed indexes start at zero. The replacement value must fit the chosen synthetic field's type and differ from its original value. Choose an option explicitly, starting at 1.

```sh
umask 077
python3 -B examples/rehearse_metric_invariant.py select --schema schema.json \
  --sql report.sql --suite reviewed-suite.json --options allowed.json --choice 1 --output invariant.json
python3 -B examples/rehearse_metric_invariant.py check --schema schema.json \
  --sql report.sql --suite reviewed-suite.json --options allowed.json --proposal invariant.json \
  --daemon "$DAEMON" --reviewed --counterexample-output witness.json > invariant-evidence.json
```

Review the seed expectation and selected edit before running the check. RowVane reproduces the baseline and compares the result after the edit at a disposable native cut. Exit code 0 means equal, 2 means different, 3 means incomplete, and 1 means the request was refused. A difference can save a replayable witness to a new owner-only file. Open the JSON result under **Evidence** → **Report rehearsal**.

If you want AI to suggest one of the allowed edits, use `draft --model "$OPENAI_MODEL" --rule-file synthetic-rule.txt --show-request` in place of `select --choice 1 --output invariant.json`. Write only a share-approved synthetic rule in a separate text file. Review the synthetic field metadata and the verbatim rule text in the preview. Replace `--show-request` with `--send --output invariant.json` to ask OpenAI, then use the same offline check. The request excludes the selected SQL, fixture cell values and local paths.

### Reconcile a headline total with its breakdown

Check whether grouped totals add back to the headline metric as synthetic records change. For example, a shipment total should match the sum of its warehouse subtotals. Create a private options file containing explicit SQL pairings with a named grouped measure. Use a reviewed report-change history, scalar SUM without grouping, and a grouped SUM that exposes every grouping column.

```json
{"format":"rowvane-metric-reconciliation-options-v1","pairings":[{"label":"Shipment totals","scalar_sql":"SELECT SUM(quantity) AS total FROM shipments","grouped_sql":"SELECT warehouse,SUM(quantity) AS subtotal FROM shipments GROUP BY warehouse","measure_column":"subtotal"}]}
```

```sh
umask 077
python3 -B examples/reconcile_metric_totals.py select --schema schema.json \
  --suite history.json --options pairings.json --choice 1 --output pairing.json
python3 -B examples/reconcile_metric_totals.py check --schema schema.json \
  --suite history.json --options pairings.json --proposal pairing.json --daemon "$DAEMON" \
  --reviewed --counterexample-output witness.json > reconciliation.json
```

The check evaluates both reports at the same native synthetic cuts and compares the exact scalar and sum of non-NULL grouped measures. The groups must each contribute one row and the SUM types and scales must agree. Exit code 0 means equal, 2 means different, 3 means incomplete, and 1 means the input was refused. A saved witness contains the shortest observed history prefix through the first difference. Select a new proposal bound to that history before replaying it. Open the evidence JSON in **Report rehearsal**.

To let AI suggest one of your approved pairings, replace the select options with `draft --model "$OPENAI_MODEL" --rule-file synthetic-rule.txt --show-request`, review the exact preview, then send explicitly with `--send --output pairing.json`. The provider sees only share-approved synthetic labels and rule text plus option IDs. The candidate SQL and synthetic results stay local, and the native engine performs the reconciliation.

### Test a threshold rule

Check a boundary such as “at least ten items” in a one-table `COUNT(*)` report. Use a reviewed synthetic schema, choose a non-key INT64 column, and supply an example row in schema order. For the bundled shipment schema, save the options below as `threshold-options.json` and put the report SQL in `report.sql`.

```json
{"format":"rowvane-threshold-options-v1","table":"shipments","column":"quantity","pivot":"10","row":["1","east","0"]}
```

```sh
umask 077
sample=examples/report_change_review
python3 -B examples/rehearse_threshold.py select --schema "$sample/schema.json" \
  --sql report.sql --options threshold-options.json --operator '>=' --output threshold.json
python3 -B examples/rehearse_threshold.py check --schema "$sample/schema.json" \
  --sql report.sql --options threshold-options.json --proposal threshold.json --daemon "$DAEMON" \
  --reviewed --counterexample-output witness.json > threshold-evidence.json
```

The helper checks the native plan and runs synthetic values just below, at, and above the boundary, then corrections, deletion and NULL when the column allows it. A `WHERE quantity > 10` report disagrees with the selected inclusive rule at 10. Open `threshold-evidence.json` in **Evidence** → **Report rehearsal** to review the actual discrepancy. Exit 0 means matched, 2 different, 3 incomplete and 1 refused. A difference can save a native replay suite to a new file.

To ask OpenAI to interpret a share-approved synthetic rule, use `draft --model "$OPENAI_MODEL" --rule-file synthetic-rule.txt --show-request` on the first command in place of the selection options. Review the exact rule preview before using `--send --output threshold.json`. The local schema, SQL, pivot and row remain local; the provider suggests only a threshold operator for your review.

### Review a report change before replacing it

Use the same synthetic history to run the saved SQL and a candidate. The helper registers both reports in one disposable workspace and reads both results at the exact same commits. It reports changes to names, types and nullability separately from rows that appear more often on either side. A review that finds no differences covers the recorded cases.

```sh
umask 077
sample=examples/report_change_review
python3 -B examples/review_report_change.py --daemon "$DAEMON" \
  --schema "$sample/schema.json" --baseline-sql "$sample/baseline.sql" \
  --candidate-sql "$sample/candidate.sql" --suite "$sample/history.json" \
  --counterexample-output ./witness.json --minimize > change-review.json
```

This example exits 2. After a correction clears one shipment's quantity, the original report counts two shipments and the new query counts one. The reducer tries up to 12 simpler histories. It keeps a reduction only if the two queries reproduce the exact difference at the witnessing step. Each retained mutation in that step must still target an existing or missing key as it did in the original. Re-run the result with `--suite ./witness.json` to reproduce it. The saved witness records inputs and steps only.

If the reports agree on your supplied synthetic seed, use `--search` with a suite containing one seed-only case (`steps: []`). The helper tries up to eight independent, deterministic single-change variants, including clearing nullable values, deleting records and cloning a row with a fresh typed key. It keeps an actual reproduced difference when it finds one. Exit 0 means the bounded search finished without finding a difference, 2 means it found a difference, and 1 means a check could not finish. The result records the checked and refused variant counts. Use the same `--counterexample-output` and optional `--minimize` flags to keep a reproducible witness. The search runs locally on the supplied synthetic schema and rows.

Open `change-review.json` under **Evidence** → **Report rehearsal** → **Open report evidence**. Use the side-by-side column definitions for aliases and type changes. The row tables show each side's additional tuples or copies. Status 0 means the tested cases matched, 2 means a row or schema differed, and 1 means the tool couldn't finish.

You can pass an existing rehearsal suite, including a reviewed AI proposal, as `--suite`. Review uses the synthetic mutations from the suite and compares what both queries actually returned. For example, ask for cases where an upstream field is missing, corrected, or repeated. The review and witness reduction run locally. The optional drafting command uses the schema and rule you previewed.

### Rehearse revision and retry behavior for a source

Use a synthetic versioned source to try late changes, repeated deliveries and conflicting revisions before connecting an upstream feed. The helper starts its own local workspace, registers the selected source and report, and checks each batch against the published result.

```sh
umask 077
sample=examples/source_delivery_rehearsal
python3 -B examples/rehearse_source_delivery.py run --daemon "$DAEMON" \
  --schema "$sample/schema.json" --sql "$sample/report.sql" \
  --history "$sample/history.json" --reviewed > source-delivery.json
```

The example applies revision 2 before revision 1. Revision 1 consumes an offset and leaves the report unchanged. Retrying that same batch after restart returns its original receipt at the same commit. A different value at revision 2 is refused and leaves the next offset available. A newer deletion retracts the report row. A later revision restores it.

Open **Evidence** → **Report rehearsal** → **Open report evidence** and select `source-delivery.json`. Each step shows the attempted offset, the retained offset, event outcomes, and which rows changed. It also shows the retained revision and whether each event key is live, deleted or unseen at the end of the batch. A source can accept a batch with no result change. A revision conflict leaves both the position and the result unchanged.

To adapt the example, choose a table and one to four partitions. Write up to eight steps with one to 16 events per step. Use a whole-row upsert or a primary-key delete. Give each revision as an unsigned decimal string. The runner assigns the next offset for each partition. Give the complete expected report bag and the expected event outcomes in file order. For an expected `SOURCE_REVISION_CONFLICT`, give an empty outcome list and leave retry off. Exit 0 means the recorded expectations matched, 2 means a case differed, and 1 means the helper couldn't finish. Add `--counterexample-output ./source-witness.json` to save the first differing history prefix in a new owner-only file. Use that file as `--history` to repeat the case.

To check whether different cross-partition arrival orders change the result, run the reviewed history through the offline alternate-order rehearsal.

```sh
python3 -B examples/rehearse_source_delivery.py alternate-orders --daemon "$DAEMON" \
  --schema "$sample/schema.json" --sql "$sample/report.sql" --history "$sample/history.json" \
  --reviewed --output source-orders.json
```

The helper reproduces the original expectations before checking up to four deterministic orders. It preserves event order within each partition, reads the exact final report bags, retained key revisions and confirmed offsets, and records intermediate report differences separately. Exit 2 reports final divergence or a verified domain refusal or revision conflict. Exit 0 means the checked orders converged or only one order was possible, and exit 1 means the check could not complete. Open the saved file in **Evidence** → **Report rehearsal** to review **Delivery orders**. These results cover the supplied synthetic history.

You can ask OpenAI to draft an invented history from a schema and a written business rule. Review the outbound request first.

```sh
python3 -B examples/rehearse_source_delivery.py draft --daemon "$DAEMON" \
  --schema "$sample/schema.json" --sql "$sample/report.sql" --source-table deliveries \
  --rule-file "$sample/rule.txt" --model "$OPENAI_MODEL" --show-request
```

The request includes the selected schema, source table, partition count, rule and report column definitions. Keep SQL, real events, connection details and upstream positions in your local workspace. To send the reviewed request, load `OPENAI_API_KEY` for that process and replace `--show-request` with `--send --output ./source-proposal.json`. Check the proposed revisions, outcomes and expected tuples before using `--reviewed`. Running a saved history needs no provider access.

### Rehearse when a time-based report is ready

In **Overview**, select **Try a report walkthrough**. Use **Next step** to follow two partitions as they deliver data and reach their watermark target. The example uses recorded results from a synthetic RowVane workspace. Once both partitions catch up, the rolling report still waits for its clock. The clock advance removes one row and admits another at the same commit.

To run that example yourself, use the included scenario with the native helper.

```sh
umask 077
sample=examples/event_time_rehearsal
python3 -B examples/rehearse_event_time.py run --daemon "$DAEMON" \
  --schema "$sample/schema.json" --sql "$sample/report.sql" \
  --scenario "$sample/scenario.json" --reviewed > event-time-result.json
```

Open the result under **Evidence** → **Report rehearsal**. It shows partition offsets, the effective watermark, the report clock, and exact added and removed rows. Start a custom scenario with a rolling report over one versioned table. Set the starting clock, the target offset for each partition, the effective watermark target and the report clock target. Each of up to 12 steps can deliver synthetic events, advance a partition's watermark, or advance the report clock. Specify whether the report should be ready and the complete result you expect after each step. A delivery step can expect `WINDOW_EXPIRED`, `WINDOW_FUTURE_LIMIT` or `SOURCE_REVISION_CONFLICT`. The helper checks that a refused batch leaves the offset and rows unchanged. Add `--counterexample-output ./timing-witness.json` to save the scenario through the first difference.

To get an AI proposal, give the helper a written rule and an invented initial time. It binds the query locally and adds its timestamp column, horizon and future buffer to the selected schema and rule. The preview shows the exact request.

```sh
python3 -B examples/rehearse_event_time.py draft --daemon "$DAEMON" \
  --schema "$sample/schema.json" --sql "$sample/report.sql" \
  --source-table events --partitions 2 --initial-clock 20000000 \
  --rule-file "$sample/rule.txt" --model "$OPENAI_MODEL" --show-request
```

Load `OPENAI_API_KEY` only for the helper process. Replace `--show-request` with `--send --output ./timing-proposal.json > timing-evidence.json` to generate and run the proposal in a fresh local workspace. Open the evidence even if the command exits 2. That status means RowVane observed a different readiness decision or result. The saved proposal has unreviewed expectations. Update them if needed and rerun with `run --scenario ./timing-proposal.json`.

### Check table and report dependencies

Before changing an upstream table, list the saved reports that read it. Use the exact table name or pass `--table TABLE_ID`. The output also reports the table's current schema version and which ordered source owns it, when applicable.

```sh
rowvane-daemon describe-table --runtime-dir ./runtime --table-name orders
rowvane-daemon describe-view --runtime-dir ./runtime --view-name 'Daily revenue'
```

`describe-view` lists the bound input tables of the current view generation, including both inputs of a join. In the console, choose a table under **Source tables**, open **Report dependencies**, and select **Read dependencies**.

Each result describes one published commit. Adding a column can advance a table's schema version while preserving its reports. Replacing a view can change its input tables and increments its generation. If the workspace publishes a new commit during the request, refresh the dependency check.

For direct HTTP integration, check the `catalog_dependencies` capability in live status. Send an authenticated `POST /api/v1/catalog/dependencies` with the instance ID, run ID and commit from that status. For example, to describe a sample table at commit 25, send a body like this with the IDs and commit from your workspace.

```json
{
  "expected": {
    "instance_id": "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
    "run_id": "30be0679-429d-4008-871f-a04271274c28",
    "published_commit": "25"
  },
  "target": {"kind": "table", "selector": {"by": "name", "name": "orders"}}
}
```

Use `kind: "view"` for a saved report, or `selector: {"by":"id","id":"…"}` to select either object by ID. An HTTP 409 with `CATALOG_DEPENDENCIES_CUT_CHANGED` asks the caller to read a new status and start again. The endpoint returns metadata without reading results or accepting writes.

### Add a column to an existing table

In the console, open **Workspace → Add a column**, select the table, and choose a type. Provide a default for existing rows or allow NULL. **Check column addition** shows the proposed schema version, current row count, and dependent reports without writing. Enable writes before applying the request, and check again if the draft or workspace cut changes. If the write reply is lost, use **Retry exact column addition** in the same tab. Clear any row preview made against the previous schema before composing a new batch.

Read the current schema version with `table-schema` and use `describe-table` to see the saved reports that depend on the table. The example uses the inventory table from the manifest above.

Save a request such as `add-column.json`. Use a new operation UUID and column UUID, and set `expected_schema_version` to the version you read.

```json
{
  "operation_id": "ca8259f4-a9c7-4ae4-ab96-a7ea8c1ad02d",
  "table_id": "59a9b02d-b929-412b-98fc-94e6f07dab11",
  "expected_schema_version": "1",
  "column": {
    "column_id": "eb17358d-f1ac-43cb-aa6e-ac6894d24865",
    "name": "active",
    "type": "bool",
    "nullable": false
  },
  "default": {"type": "bool", "value": true}
}
```

```sh
rowvane-daemon check-add-column --runtime-dir ./runtime --request add-column.json
rowvane-daemon add-column --runtime-dir ./runtime --request add-column.json
```

The check stages the migration in memory within a smaller budget than the writer. `would_commit` reports the staged work and byte estimates at the checked cut. `already_committed` returns the retained receipt's commit and schema version, with row and report information from the current cut. The apply command still checks the current schema, write authority, and storage.

Existing rows receive the typed default. For a nullable column, omitting the default fills existing rows with typed NULL. If the command loses the reply, rerun the same request file to recover the receipt.

Send the full row with the appended column for new inserts and upserts. Use the original primary key for deletes. Every new write to the table uses the new version in `schema_versions` for transactions or `schema_version` for ordered source batches. The example PostgreSQL watcher expects its original RowVane target schema. See [the mapped capture setup](#map-a-different-postgresql-table) for changing a projection.

### Register sources in the same manifest

Use `"format_version": "2"` and add a `sources` array to register ordered sources between table creation and view creation. Each source needs its own stable UUID and an empty target table. The target can be in the same manifest or already in the workspace.

Add this `sources` member to the inventory manifest above and change its format version to `"2"`.

```json
{
  "sources": [
    {
      "source_id": "59a9b02d-b929-412b-98fc-94e6f07dab15",
      "definition": {
        "table_id": "59a9b02d-b929-412b-98fc-94e6f07dab11",
        "partitions": 1,
        "mode": "versioned",
        "retention": "keep_rows"
      }
    }
  ]
}
```

For a tumbling report, give the target table a non-null `timestamp_utc` column and use `TUMBLE_START` in the view's SELECT and GROUP BY. Choose `"window_only"` for a versioned source when base rows can retire after their windows expire. Run the same manifest again after an interruption. RowVane checks the source's table, mode, retention and partition count and keeps its existing offsets and watermarks.

### Advance a source watermark

Use the running daemon to prepare a request from the partition's current offset and next control sequence. Give the watermark as signed Unix microseconds or as a timestamp with an explicit offset.

```sh
rowvane-daemon prepare-source-control --runtime-dir ./runtime --source SOURCE_ID \
  --partition 0 --watermark 2024-01-01T00:00:00Z > control.json
rowvane-daemon source-control --runtime-dir ./runtime --request control.json
```

Preparation reads the current source position. Send the file to the same workspace. If the source offset changed and the daemon refused your request, inspect the new position before preparing another. After a lost reply, reconnect and rerun the original request file so the daemon can return its retained receipt.

To inspect the partition or compose a control file directly, read the current data offset, control sequence and watermark.

```sh
rowvane-daemon list-sources --runtime-dir ./runtime
rowvane-daemon source-status --runtime-dir ./runtime --source SOURCE_ID --partition 0
```

Save the control you want to apply in `control.json`. Use the registered source ID and epoch, the partition's next control sequence, and its current `high_water` as `expected_offset`. A UTC watermark uses microseconds.

```json
{
  "source_id": "59a9b02d-b929-412b-98fc-94e6f07dab15",
  "epoch": "1",
  "partition": 0,
  "sequence": "1",
  "expected_offset": "125",
  "action": {"op": "advance_watermark", "watermark": {"type": "timestamp_utc", "value": "1704067200000000"}}
}
```

```sh
rowvane-daemon source-control --runtime-dir ./runtime --request control.json
```

### End a partition

End a partition when its input is complete and you have applied the last data offset. Ending is permanent. The effective watermark can advance when a slower partition leaves the active set. If your source keeps only window rows, that change can also retire base rows whose windows expired.

In **Sources**, open **Partition controls**, select the source and partition, and choose **End partition** as the action. **Check end partition** shows the guarded offset, projected effective watermark, whether the source would complete, and the number of window rows that would retire. Review the checked position before choosing **End partition**. If the workspace publishes a new commit before the end takes effect, check the partition again. If the reply is lost, **Retry exact end request** recovers the retained result in the same tab.

```sh
rowvane-daemon prepare-source-control --runtime-dir ./runtime \
  --source 59a9b02d-b929-412b-98fc-94e6f07dab15 --partition 0 --end-partition yes > end.json
rowvane-daemon check-source-control --runtime-dir ./runtime --request end.json > end-check.json
rowvane-daemon source-control --runtime-dir ./runtime --request end.json --after-check end-check.json
```

The read-only check reports the result at a specific commit. `--after-check` binds a new end to that commit as well as the request's epoch, sequence and expected offset. Keep both original files to retry. A source's rolling clock remains separately controlled even after every partition ends.

For API clients, status advertises `source_control_check`. Send an authenticated `POST /api/v1/source-controls/check` with `expected` (instance ID, run ID and published commit) and the exact source control `request`. For an `{"op":"end_partition"}` action, send that envelope plus the returned `authority_epoch` to `POST /api/v1/source-controls/finalize`. Include JSON null for an original workspace. After a restart, an exact retry can confirm the receipt at the next commit in the same write authority. The check also accepts an advance-watermark request.

### Wait for several source partitions

For a scheduled report, record the source offsets the report needs. Read `list-sources` and copy its workspace instance ID, `lineage` object, and the target source IDs, epochs and partitions. Each source and partition pair can appear once in the requirements file.

In the console, open **Sources** and choose **Build report requirements**. Select partitions and enter their minimum offsets. You can also include an effective watermark for any selected source. **Download source requirements** saves a file for the commands below. Use **Open source requirements** to continue editing a file that matches the current workspace, lineage and source epochs.

Under **Which report inputs are covered?**, select a saved report and choose **Check report inputs**. The console reads its dependencies and the source inventory at the same commit, then shows missing partition offset targets, clock-only targets, directly written tables and requirements for other sources. Partial requirements remain usable. Set thresholds that reflect the data your report needs from each upstream feed, then check readiness.

Choose **Check readiness** to see the current status of every entered target at one published cut. For an integration, send the same requirements document as JSON to authenticated `POST /api/v1/source-progress/check`. Use the resulting observations to diagnose readiness. Export still uses a completed `wait-source` proof.

```json
{
  "format_version": "1",
  "instance_id": "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  "lineage": {"kind":"original"},
  "positions": [
    {"source_id":"59a9b02d-b929-412b-98fc-94e6f07dab15","epoch":"1","partition":0,"min_offset":"125"},
    {"source_id":"59a9b02d-b929-412b-98fc-94e6f07dab15","epoch":"1","partition":1,"min_offset":"90"}
  ]
}
```

```sh
rowvane-daemon wait-source --runtime-dir ./runtime --requirements feeds.json \
  --timeout 60 --output source-proof.json
```

The command checks every requested offset at one published commit and reads only source metadata. A restart of the same workspace can resume the wait within the original deadline. A restored workspace has a different lineage even if it keeps the same instance ID and reaches the same offsets. Update the requirements after checking the restored history. An ended partition below its target or an elapsed deadline causes an error. With `--output`, the command publishes an owner-only proof after the wait succeeds and keeps existing files intact. [Export after the checked cut](operate.md#export-after-sources-reach-a-cut)

### Wait for event-time progress

Use version 2 when your report also needs an effective source watermark. Run `list-sources --runtime-dir ./runtime --watermarks yes` to see the offsets, workspace lineage and effective clocks at the same cut.

```json
{
  "format_version": "2",
  "instance_id": "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  "lineage": {"kind":"original"},
  "positions": [
    {"source_id":"59a9b02d-b929-412b-98fc-94e6f07dab15","epoch":"1","partition":0,"min_offset":"125"}
  ],
  "watermarks": [
    {"source_id":"59a9b02d-b929-412b-98fc-94e6f07dab15","epoch":"1","min_watermark":{"type":"timestamp_utc","value":"1775433600000000"}}
  ]
}
```

Set `positions` to an empty array when only event time matters. Specify one watermark per source as signed UTC microseconds since the Unix epoch, using the typed value shown above. The effective watermark waits for all active partitions and uses their lowest reported time. Once a source is fully ended, the clock shows the highest retained partition watermark. A completed source that never reported a watermark or stopped below the threshold cannot meet the requirement.

Use the same `wait-source` command with this file. Its output records the requested and observed watermark alongside any offsets. The authenticated `GET /api/v1/source-progress` endpoint returns the underlying clock-aware inventory.

To see what is blocking a report immediately, run:

```sh
rowvane-daemon check-source-progress --runtime-dir ./runtime --requirements feeds.json
```

The report lists every requested offset and clock with its current value and state. `ready` means all requirements have reached their targets. `waiting` means at least one is still pending. `blocked` means a partition or source ended below its target. All three observations exit successfully. Use `wait-source` to save the proof that `export-live-results --after` accepts.

In **Sources**, choose **Explain what’s waiting** after setting your requirements. The console summarizes the partitions and report clocks below their targets. Expand **Show waiting requirements** for the exact values. Choose **Check progress again** to compare with the previous observation in this session. The comparison names values that changed or stayed the same between the checked commits.

API clients can check the `source_progress_details` capability and send the same requirements to `POST /api/v1/source-progress/check?details=yes`. The reply includes the usual readiness report and `partition_details` for each source named by a watermark target. Both observations come from the same published commit. Record the workspace instance, run, lineage and source epochs before comparing observations.

### Wait for a rolling report

Use version 3 to wait for the logical time used by `ROLLING_LAST`. A source can reach its effective watermark or finish every partition while its rolling clock remains behind. The job keeps waiting until a clock request advances it to the specified time. An unset clock also waits.

In **Sources**, open **Build report requirements**, choose a source that keeps rows, and select **Include rolling time**. Enter the minimum UTC microseconds or a UTC date such as `2026-01-01T12:00:00Z` and choose **Check readiness** or **Download source requirements**. The watermark field accepts the same UTC date format. A file can combine rolling time with offsets and effective watermarks, preserving signed microseconds as exact integer strings.

```json
{
  "format_version": "3",
  "instance_id": "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  "lineage": {"kind":"original"},
  "positions": [],
  "rolling_clocks": [
    {
      "source_id": "59a9b02d-b929-412b-98fc-94e6f07dab15",
      "epoch": "1",
      "min_rolling_time": {"type":"timestamp_utc","value":"1775433600000000"}
    }
  ]
}
```

Save the requirements as `rolling.json`. Use the saved view's generation when the export needs its current definition.

```sh
rowvane-daemon export-live-results --runtime-dir ./runtime \
  --view-name 'Recent deliveries' --name recent-deliveries.ndjson \
  --wait-for rolling.json --timeout 60 --expect-generation "$REPORT_GENERATION"
```

`check-source-progress` reports the observed time and sequence from one published cut. `wait-source` can save that observation as a proof for a separate export. Both commands use the same requirements file. API clients can check for `rolling_source_requirements` in status and read the clock positions from `GET /api/v1/source-progress?rolling=yes`.

### Inspect a source key

For a versioned source, save an exact typed primary key in a local JSON file.

```json
{"type":"int64","value":"9007199254740993"}
```

```sh
rowvane-daemon inspect-source-key --runtime-dir ./runtime \
  --source SOURCE_ID --key-file key.json
```

The result reports the checked commit, whether the key is unseen, live, deleted or retired, and the latest accepted revision when it exists. It includes the schema version of that revision, which can be earlier than the current table schema. A retired key also reports the commit, partition and control sequence that retired it. The response contains metadata without key or row values. Arrival-order sources do not retain these revisions.

Clients can check for `source_key_inspection` in status. Send an authenticated `POST /api/v1/sources/{source_id}/keys/inspect` with the typed `key` and an `expected` object containing `instance_id`, `run_id` and `published_commit`. If the cut changed, read status and check again. Use a TEXT key's exact JSON string, including escaped line breaks when needed.

For capacity monitoring, check for `source_key_capacity` in status. An authenticated `GET /api/v1/sources?key-capacity=yes` includes `key_capacity` with one entry per versioned source at the inventory's cut. `retained_keys`, `key_limit` and `remaining_keys` are decimal strings. The count includes tombstones and window-retired keys. Use it to plan growth before reaching the retained-key limit.

### Set the clock for a rolling report

In the console, open **Sources** and choose **Set the rolling clock**. Select a source that keeps rows, enter UTC microseconds or a UTC date ending in `Z`, and initialize its clock. Date input supports up to six fractional digits. In **Workspace**, open **Draft a report** and choose **Count rows in a rolling window**. Pick a required UTC timestamp column, set the horizon and future buffer in whole seconds, then use and validate the SQL draft before registering the view.

Advance the clock from Sources when the report should move to a new logical time. If a reply is lost, **Retry exact clock request** sends the saved sequence and time again. The current tab can recover the same request after reconnecting to the same workspace authority. The source retains only its latest clock receipt, so retry before another advance.

Before advancing an initialized clock, select a saved rolling report for that source and choose **Check report impact**. The result shows the net change in the report at the checked commit, counting duplicate rows. A count can stay the same when one row expires and another enters. The check is read-only. **Advance rolling clock** remains a separate action and uses the source's current epoch and next sequence.

Apply a catalog with the table, a source that keeps rows, and an empty `views` array. Save the starting clock in `clock.json` and send it before you register a rolling view.

```json
{
  "source_id": "59a9b02d-b929-412b-98fc-94e6f07dab15",
  "epoch": "1",
  "sequence": "1",
  "time": {"type": "timestamp_utc", "value": "1704067200000000"}
}
```

```sh
rowvane-daemon source-clock --runtime-dir ./runtime --request clock.json
```

Add the view to your manifest and rerun `apply-catalog`. For a ten-second rolling report with five seconds of future buffering, use `WHERE ROLLING_LAST(seen_at, 10000000, 5000000)` with a non-null UTC timestamp column. The clock comes from your request. As it advances, expired rows leave the result and eligible buffered rows enter it in the same commit. Use the `rolling_clock` field from `source-status` to read the current value and sequence. If a reply is lost, rerun the exact file before advancing again.

To plan a later advance, prepare the request from the source's current position and check it against a saved report. `--time` accepts signed Unix microseconds or an RFC 3339 timestamp with an explicit offset. Use the report ID and generation from the current catalog.

```sh
rowvane-daemon prepare-source-clock --runtime-dir ./runtime \
  --source 59a9b02d-b929-412b-98fc-94e6f07dab15 --time 2024-01-01T00:00:10Z > clock-next.json
rowvane-daemon check-source-clock --runtime-dir ./runtime --request clock-next.json \
  --report-view "$VIEW_ID" --report-generation "$VIEW_GENERATION"
rowvane-daemon source-clock --runtime-dir ./runtime --request clock-next.json
```

API clients can use `rolling_clock_check` in status and call `POST /api/v1/source-clocks/check` with `expected` (instance ID, run ID and published commit), the exact clock `request`, and `report_impact` (view ID and generation). If the cut moves, read status and check again. An exact request that already committed returns its original receipt commit.

### Copy a catalog to a fresh workspace

Export the current table schemas, source registrations and saved SQL to a new owner-only file.

```sh
rowvane-daemon export-catalog --runtime-dir ./runtime --output catalog.json
rowvane-daemon apply-catalog --runtime-dir ./new-runtime --manifest catalog.json
```

The manifest keeps definition IDs, including column IDs after migrations. A fresh workspace starts with empty tables, zero source offsets and new view generations. Catalog export requires portable view definitions and refuses rolling views that depend on an initialized source clock. Use a [workspace backup](operate.md#back-up-and-restore) to move data, receipts and recovery state.

For an encrypted workspace, use `--confirm-plaintext yes` after choosing a directory where you can keep the unencrypted catalog. Saved SQL can contain literal values. If the process is killed while publishing, the selected directory can contain an owner-only partial stage.

### Compare two catalog manifests

```sh
rowvane-daemon compare-catalog --before catalog.json --after proposed.json
```

The command runs offline. It prints JSON with added, removed and changed table, source and view IDs. For changed definitions it lists the fields that differ. Table changes include column IDs and flag when shared columns move relative to each other, since writes use positional rows. The comparison ignores the order of tables, sources and views in the files. It reports a change to saved SQL without printing the SQL or its literal values. Both matching and differing catalogs return success. To check whether a proposed manifest can be applied to a running workspace, use `check-catalog`.

## Connect to a running daemon

Use the numeric loopback address in `session.json` inside the daemon's private runtime directory. The Python examples accept IPv4 loopback and bracketed IPv6 loopback such as `[::1]:8080`. Issue an authenticated `GET /api/v1/status` and check `api_major`, `lifecycle` and `capabilities` before choosing an operation. A write client can proceed when the lifecycle is `ready`.

Use `Authorization: Bearer TOKEN` on API requests. Keep the token out of command arguments, URLs, source control, and logs. Read the session file again after a daemon restart for the fresh address, run ID, and capability. Use the exact address and port printed by the daemon. Browser requests with an Origin must match that loopback origin. Supply the status response's `authority_epoch` as `X-RowVane-Write-Epoch` on direct writes to a released workspace when that field is present.

### Create a table and a view

1. Send `POST /api/v1/catalog/tables` with a new UUIDv4 `table_id` and a `definition` containing the table name, primary-key column ID, and typed column definitions.
2. Send `POST /api/v1/catalog/views` with a new UUIDv4 `view_id`, name and supported SQL while the referenced tables are empty. For an existing loaded table, build a view with `POST /api/v1/catalog/view-builds`. The console also supports building over loaded data and replacing a saved view after validating its new SQL.
3. Read `GET /api/v1/catalog` for table, view and column IDs. Keep those IDs for the operations that refer to them. The published view generation changes when its query is replaced.

### Prepare changes from named rows

Use `prepare-transaction` when your app already has JSON records with field names. The command reads the current table definitions and produces the transaction file used by the native writer. It resolves table and column names, encodes values in catalog order, and includes the schema version for each table.

Save this example as `named-orders.json` for the revenue sample. It upserts order 117 and deletes order 116.

```json
{
  "format_version": "1",
  "mutations": [
    {
      "op": "upsert",
      "table": "orders",
      "row": {"amount_minor": "1250", "id": "117", "customer_id": "17"}
    },
    {"op": "delete", "table": "orders", "key": "116"}
  ]
}
```

```sh
rowvane-daemon prepare-transaction --runtime-dir ./runtime \
  --input named-orders.json --output batch.json
```

Use exact stored table and column names. For `insert` and `upsert`, supply every current column, using JSON `null` for a nullable field with no value. A `delete` needs only the primary key. Use decimal strings for INT64, fixed-scale DECIMAL, and UTC timestamps in microseconds. Use JSON strings for TEXT and JSON booleans for BOOL. For a column added by migration, include it in the named row even if its value is null.

The command checks the schema and source ownership at one published cut. Tables registered to a source use [ordered source delivery](#send-upstream-changes-with-a-source). Preparation saves a new owner-only file, prints its request digest, and leaves the workspace and producer state alone. Keep the original and prepared files private when they contain app data.

Each file can contain up to 1,000 changes, or fewer if the workspace sets a lower limit. Prepare large imports in several batches so each request fits the native transaction check. The check also applies workspace conditions such as the current cut and work budget.

Use the resulting `batch.json` with [the native writer](#write-explicit-row-changes) or open it in the console. For the console, enable writes in **Workspace** and choose the file under **Prepared transaction file**. **Check transaction file** shows the operation count and which commit was checked. **Submit checked file** sends it through the browser writer. If the reply is lost, use **Check outcome** to look up the producer's receipt.

For a batch built in Workspace, use **Check batch** and then **Download checked transaction** to save the typed request. Keep the file if the rows are hard to recreate. If the console still shows an unresolved batch after a reload, select the original file and choose **Attach original file**. The console checks the stored request fingerprint. Use **Retry exact batch** to send it.

With the delivery gateway enabled, open **Prepared transaction file** for a new batch. **Check transaction file** verifies the typed file, fingerprint, and current client slot. **Deliver checked file** sends it to the gateway. The engine can accept or reject the batch after the gateway stores it. Use **Check outcome** if the delivery reply is lost. For a reviewed replacement after restoring a workspace, follow the [gateway's reviewed request workflow](operate.md#back-up-and-restore).

After the engine commits, choose **Download gateway receipt** to pass the committed delivery to a script. Verify the file against the original workspace or the released authority that committed it.

```sh
rowvane-daemon check-gateway-receipt --runtime-dir ./runtime --receipt gateway-receipt-1-1-1.json
```

The check reads the retained delivery and reports its current state. An acknowledgment or daemon restart keeps the same receipt available. A newer delivery at that slot or retirement can remove the receipt from live lookup. The file contains metadata and the request fingerprint, and can be checked while the gateway still retains it.

To require that a write applies to a specific cut, enable the intended writer first and put the current `published_commit` from `status` in the input document's optional `expected_commit`. That guard still applies when you submit the prepared file from the console. If the catalog changes after preparation, read the new schema, prepare a new file, and check it before submitting.

### Write explicit row changes

Give each writer a private client directory outside the engine and runtime directories. For a guarded first write, register the client and use the returned `published_commit` as `expected_commit` in the request. For an unguarded first write, `submit` registers the client automatically. Use the path to your daemon if `rowvane-daemon` is outside your PATH.

```sh
mkdir -m 700 ./rowvane-client
rowvane-daemon register-client --runtime-dir ./runtime --client-dir ./rowvane-client
rowvane-daemon check-transaction --runtime-dir ./runtime --client-dir ./rowvane-client \
  --request batch.json
rowvane-daemon submit --runtime-dir ./runtime --client-dir ./rowvane-client \
  --request batch.json
```

You can use the file from `prepare-transaction` or build the request directly. The batch has a `mutations` array and an optional `expected_commit`. For an `upsert`, send the complete row in catalog column order. For a `delete`, send just its typed primary key. Use strings for wide numeric values and commits. For example an INT64 key is `{"type":"int64","value":"17"}`. Typed NULL uses the same type tag with a null value. Supply `schema_versions` with the current version for tables that require a schema guard after migration.

The optional `check-transaction` command stages a candidate against the current in-memory workspace and checks its batch, schema, key conflicts, source ownership, and bounded work. It reports the checked commit, canonical request fingerprint, operation count, and how many keys would change. The producer cursor advances only through `submit`. Use the current commit as `expected_commit` when the write should apply to the same state. In a direct-write browser workspace, **Check batch** runs the same check from the composer.

For a direct HTTP integration, check the `transaction_check` capability and send an authenticated `POST /api/v1/transactions/check`. Use `expected` with the current `instance_id`, `run_id` and `published_commit`. Put the normal transaction fields in `request`, including `producer_id`, `sequence`, and `mutations`. An exact retry at the current cut reports `already_committed` and `receipt_commit` when the producer still retains that receipt. A new candidate can contain up to 1,000 mutations within the request and evaluation limits.

Use `inspect-client --runtime-dir ./runtime --client-dir ./rowvane-client` to see the saved sequence, the daemon lifecycle, and any matching retained receipt. A `synchronized` client matches the current producer cursor. A `pending_unconfirmed` result means the outcome is still unknown. To resolve it, run `submit` with the same client directory and omit `--request`. It checks the retained receipt or retries the original batch. Keep the client directory between invocations. Pending payloads in it are plaintext and require private local storage. A direct HTTP writer that bypasses the CLI must persist its producer, sequence and exact request until it resolves the outcome.

### Check a saved report before writing

Use this when a correction could change a total or replace one report row with another. Get the saved view ID and generation from the current catalog or `describe-view`. Run the check with the same transaction file you plan to submit.

```sh
rowvane-daemon check-transaction --runtime-dir ./runtime --client-dir ./rowvane-client \
  --request batch.json --report-view "$VIEW_ID" --report-generation "$VIEW_GENERATION"
```

The result includes `report_impact` with the view ID, generation and these decimal string fields.

| Field | Meaning |
| --- | --- |
| `changed_distinct_rows` | Number of distinct result tuples whose multiplicity would change. |
| `added_multiplicity` | Sum of the increases in tuple multiplicity. |
| `removed_multiplicity` | Sum of the decreases in tuple multiplicity. |

If a correction changes one aggregate total, the old result tuple is removed and the new one is added. The impact is two distinct rows changed, one added and one removed. A change from two identical result rows to one shows one distinct row changed and one removed. All three counts are zero when the selected report would stay the same.

For HTTP, check for `transaction_report_impact` in `/api/v1/status` and add `"report_impact":{"view_id":"<uuid>","generation":"1"}` alongside `expected` and `request` in the preflight body. A successful `would_commit` check adds an object like this to the response.

```json
{
  "report_impact": {
    "view_id": "15b7f101-281d-43a5-a857-651d00000023",
    "generation": "1",
    "changed_distinct_rows": "2",
    "added_multiplicity": "1",
    "removed_multiplicity": "1"
  }
}
```

To require the write to apply at the checked cut, set `expected_commit` in the transaction before checking, then submit that request. An exact `already_committed` response returns the retained receipt commit. If a report was replaced, refresh its generation before checking again. Large proposals use the normal transaction check budget.

For HTTP clients with the `transaction_report_rows` capability, add `"include_report_rows":true` to the same preflight body. The fresh check returns `report_rows` with typed `columns`, `rows` containing `values` and a signed decimal-string `delta`, and `truncated`. A positive delta adds multiplicity and a negative delta removes it. The prefix is limited to 20 tuples and a bounded byte budget. Exact totals still cover the entire report change. In the **Batch composer**, select a report, enable **Preview changed report rows**, and choose **Check batch** for the same preview. A replay returns the retained receipt without row previews.

### Reuse a producer slot

Managed producer slots suit apps that periodically replace a local writer. Use `list-producer-slots` to see allocated slots and remaining capacity for new producers. An unallocated slot starts at generation 1. To start a managed client, choose a slot and generation and use a new private directory.

```sh
rowvane-daemon list-producer-slots --runtime-dir ./runtime
mkdir -m 700 ./managed-client
rowvane-daemon register-client --runtime-dir ./runtime --client-dir ./managed-client --slot 1 --generation 1
rowvane-daemon submit --runtime-dir ./runtime --client-dir ./managed-client --request batch.json
```

The client saves its slot, generation, and exact pending operations. If registration loses its reply, repeat it with the same directory and options. Use `check-transaction` and `inspect-client` with that directory as you would with a direct client. Existing direct client directories keep their original registration mode.

When you're done with a managed client, resolve its last pending transaction before retiring it. Repeat `retire-client` with the same directory if its reply is lost. The next generation uses the same reserved producer ID and starts again at sequence 1. Create a new private directory for that generation.

```sh
rowvane-daemon retire-client --runtime-dir ./runtime --client-dir ./managed-client
mkdir -m 700 ./next-client
rowvane-daemon register-client --runtime-dir ./runtime --client-dir ./next-client --slot 1 --generation 2
```

### Export a report after an app write

Use a write proof when a local app writes a batch and a separate job needs an export that includes that commit. This works with direct and managed native clients. Save a proof after `submit` confirms the batch, or after a lost reply if the daemon still retains the exact receipt for the pending request.

```sh
rowvane-daemon prepare-write-proof --runtime-dir ./runtime \
  --client-dir ./rowvane-client --output write-proof.json
rowvane-daemon check-write-proof --runtime-dir ./runtime --proof write-proof.json
rowvane-daemon list-views --runtime-dir ./runtime
rowvane-daemon export-live-results --runtime-dir ./runtime \
  --view-name 'Order totals' --expect-generation 1 \
  --after-write write-proof.json --name order-totals.ndjson
```

Save the proof to a new path outside the client and runtime directories. It's owner-only and contains workspace and receipt metadata. Keep it while the job is pending. It contains no transaction body or session token. Preparing it leaves the client and engine state as they were. `WRITE_PROOF_NO_RECEIPT` means the latest local write is still unconfirmed or the client hasn't submitted a batch. Use `inspect-client` and resolve the pending write before preparing a proof again.

The optional `check-write-proof` command reports the cut where the receipt is still `retained` without opening a snapshot. Use the report name and generation from `list-views` when exporting. Export checks the exact receipt again when it opens the snapshot. The result is from that published cut and can include later commits from other writers. `WRITE_PROOF_MISMATCH` means the workspace branch, producer identity or exact retained receipt no longer matches. A daemon restart preserves the proof while the receipt is retained. A restored branch, later write by the same producer, or retirement of its slot can make the proof unusable. Run the export before the producer submits its next batch if every batch needs its own report.

Use a new output filename under `runtime/exports`. Use `--confirm-plaintext yes` to save unencrypted rows from an encrypted workspace. For ordered source feeds, use [`--after` or `--wait-for`](#wait-for-several-source-partitions).

If a report includes both an app's retained write receipt and an ordered source such as hosted PostgreSQL, you can require both saved proofs in one single-report export on a daemon advertising `snapshot_export_dual_proof`.

```sh
rowvane-daemon export-live-results --runtime-dir ./runtime --view-name 'Daily revenue' \
  --after source-proof.json --after-write write-proof.json --name daily-revenue.ndjson \
  --expect-generation "$REPORT_GENERATION" --include-lineage yes
```

Obtain `source-proof.json` with `wait-source` and the write proof with `prepare-write-proof`. RowVane checks source positions and clocks and the exact retained write receipt at the same pinned report generation. The proofs must belong to the same workspace history. Later unrelated commits may be included, but a stale source proof, superseded write receipt, changed generation or changed session prevents publication. Keep the saved-proof workflow separate from `--wait-for`, which waits for source requirements alone.

### Export two reports together

Use `export-live-report-pair` when two reports must describe the same published commit, for example a sheet with order details and a separate sheet with order totals. Use `list-views` to get the two saved view IDs and their current generations. Save them as `reports.json`.

```json
{
  "format_version": "1",
  "views": [
    {"view_id": "554ecd7b-100a-4c05-b0f9-dcd485809eb9", "generation": "1"},
    {"view_id": "6425637e-2a37-4bcd-8ab9-9addffbc03ad", "generation": "2"}
  ]
}
```

```sh
rowvane-daemon export-live-report-pair --runtime-dir ./runtime \
  --request reports.json --name order-reports \
  --expect-instance "$WORKSPACE_ID" --min-commit "$MINIMUM_COMMIT"
```

The two views open together at one published commit. A write can arrive while the files download and both reports still show the pinned commit. The optional instance and commit checks protect a scheduled job against a different workspace or an older cut. With either check enabled, a daemon session change before publication makes the job fail. If the job starts alongside the daemon, [wait for the cut](operate.md#check-a-running-workspace) before opening the pair. To require a known app write or ordered-source position, add `--after-write write-proof.json` or `--after source-proof.json`. Use `--confirm-plaintext yes` when exporting unencrypted rows from an encrypted workspace.

Choose a new directory name under `runtime/exports`. RowVane publishes it after both files verify. The directory contains `<view_id>.ndjson` and its `.manifest.json` for each view, plus `complete.json` with the shared workspace and commit. If a view generation changed, inspect its saved query and update the request before retrying. The existing snapshot limits apply to both reports together. A process kill during export can leave an owner-only `.rowvane-export-*.partial` directory containing unfinished plaintext files.

### Verify or convert an archived report pair

Keep the five files together when copying the report directory. Verify both reports against their shared commit before loading them into another tool. Pass `--expect-request` if the job still has the original request with both saved view IDs and generations.

```sh
rowvane-daemon verify-report-pair --input ./runtime/exports/order-reports \
  --expect-request reports.json
rowvane-daemon convert-report-pair --input ./runtime/exports/order-reports \
  --expect-request reports.json --name order-csv
```

Both commands run offline. Verification checks both NDJSON files, both sidecar manifests and the common completion document. It checks the exact source bytes and expects both members to share the workspace, run and commit. A newer report with its own valid sidecar cannot be substituted for one of the members. Use regular files with their original names in the archive directory.

Conversion writes two CSVs and a `complete.json` beside the selected archive, in a new owner-only directory. The completion records the original report receipts and the byte digest of each CSV. The rows use the same [type, NULL and multiplicity encoding as a single export](operate.md#convert-a-verified-export-to-csv). A failed conversion leaves any existing directory intact.

### Inspect a source table

When status lists `table_inspection`, send an authenticated `POST /api/v1/tables/{table_id}/inspect`. Get the table ID from the catalog and the instance, run and published commit from status. Use the regular session bearer. The operation reads a single published cut and requires no write epoch.

```json
{
  "expected": {
    "instance_id": "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
    "run_id": "30be0679-429d-4008-871f-a04271274c28",
    "published_commit": "42"
  },
  "query": { "kind": "lookup", "key": { "type": "int64", "value": "9007199254740993" } }
}
```

Use `{"kind":"preview"}` to read the first 20 rows in primary-key order. The complete JSON response fits within 1 MiB, so a wide table may return a shorter prefix. The response includes the cut, `table_id`, current `definition`, decimal-string `schema_version` and `total_rows`, `storage`, typed `rows` in schema column order, and `truncated`. Check `truncated` to distinguish a prefix from a complete preview. An exact lookup with `storage: "memory"` returns one row or an empty array when the key is absent. Lookup keys use the table's INT64 or TEXT primary-key type and cannot be NULL.

For `storage: "disk"`, the row count and schema are available and the row array is empty. HTTP 409 `TABLE_CUT_CHANGED` means get the current status and try again at that cut. HTTP 413 `RESPONSE_LIMIT` means the schema or first requested row could not fit. Authenticated callers receive requested memory rows as plaintext over loopback, including for encrypted workspaces.

When status lists `table_paging`, use `{"kind":"page"}` to start browsing. If the response has `truncated: true`, get the primary-key cell from the last row using `definition.primary_key_column_id`. Send the same `expected` cut with `{"kind":"page","after": KEY_CELL}`. The next page starts strictly after that key, even if the key itself is absent. Each page keeps the row and byte limits. A continuation is valid only at its original cut. After a change or restart, read the first page again.

In the Workspace tab, select a source table and choose **Read first rows**. Choose **Next rows** to continue at that commit or **Start over** to read the latest first page. Enter a primary key to **Find row** or choose **Browse after key** to start a new page after it, even when the table has no row with that key.

```sh
umask 077
rowvane-daemon inspect-table --runtime-dir ./runtime --table TABLE_ID > page.json
jq -e '.next // empty' page.json > next.json && \
  rowvane-daemon inspect-table --runtime-dir ./runtime --table TABLE_ID --after next.json
```

The command returns `next: null` when there are no more rows. Use `--key-file` for an exact lookup or `--after-key-file` to start browsing after a key at the latest checked cut. Each option takes a file containing just the typed key cell. An encrypted in-memory workspace requires `--confirm-plaintext yes` for each command. The JSON can contain source data, including keys, and should stay in private local storage.

### Consume a result

- Read `GET /api/v1/views/{view_id}/snapshot` for a small complete result. It includes the instance, generation, published commit and event cursor.
- Use `POST /api/v1/views/{view_id}/snapshot-handles` with `{"page_size":"100"}` to open a pinned result. Follow each `next_cursor` at `/api/v1/snapshot-handles/{handle}/pages/{cursor}` and release the handle with `DELETE /api/v1/snapshot-handles/{handle}`. If the handle expires, open a fresh one.
- With `snapshot_lookup` in status, use an authenticated `POST /api/v1/snapshot-handles/{handle}/lookup` with `{"key":{"type":"int64","value":"205"}}` to find rows matching an exact non-null value in the leading INT64 or TEXT output column. The reply returns up to 20 ordered matching distinct tuples within its byte limit, their multiplicities, and `truncated`. Report totals describe the complete pinned result. The lookup leaves the paging cursor unchanged.
- Export the pinned result at `GET /api/v1/snapshot-handles/{handle}/export`. Verify the final `complete` record's byte count and SHA-256 against the preceding NDJSON records, including their line endings, before using the export. Encrypted workspaces require `X-RowVane-Plaintext-Export: yes` to confirm that the result will leave the engine as plaintext.
- Follow `/api/v1/events?run_id={run_id}&after={sequence}` from a snapshot's event cursor to trigger refreshes. The bounded stream gives commit invalidations and trace information. After restart, a cursor gap, or `resnapshot_required`, fetch a fresh snapshot and use its new cursor.

Result rows include a `multiplicity` string. When a query can return duplicates, keep that count or expand the row the stated number of times. Check the instance, generation and cut before presenting data as one coherent result.

### Check join multiplication

Before registering a report that joins a table of facts to a lookup table, check how many facts have multiple matching dimension rows. A non-unique lookup column can multiply sales or quantities even when every fact has a match. In Workspace, the **Relationship completeness** panel supports **Check join multiplication** when the daemon advertises `relationship_fanout`.

HTTP clients can send authenticated `POST /api/v1/relationships/check?fanout=yes` with `fact` and `dimension` objects containing each `table_id` and `column_id`. The response reports `total_facts`, `total_dimensions`, `matched_facts`, `unmatched_facts`, `multiply_matched_facts`, `inner_rows`, `left_rows` and `excess_copies` as decimal strings at one published cut. SQL NULL keys do not match one another. The bounded check covers up to 100,000 input rows combined within the workspace's work and memory limits. It returns counts only, without materializing joined pairs. Use `excess_copies` to see how many additional copies matching facts contribute before any report filters or aggregation.

When status advertises `write_receipt_export`, an authenticated snapshot-open request can include the version 1 write proof in `after_write`. The daemon checks it against the same published result cut before issuing a lease. Use the proof from `prepare-write-proof`, or build the same document from the exact stable transaction receipt and the checked producer status. The `lineage` field comes from `write_lineage` in authenticated status. Use the producer status response's `published_commit` after matching `instance_id`, `run_id`, `producer_id`, `high_water_sequence`, `latest_request_sha256` and `latest_receipt` to your write. For a managed producer, include its exact slot and generation in `key`.

```json
{
  "page_size": "100",
  "after_write": {
    "format_version": "1",
    "instance_id": "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
    "lineage": {"kind": "original"},
    "published_commit": "42",
    "producer_id": "573dc87e-4a71-4e43-99dd-8ec4318b0983",
    "sequence": "8",
    "request_sha256": "1e9c729a5984d7fed5de45f39f05fd3a082b4b4550269a7bc6717cfc458a69de",
    "receipt": {"commit": "41", "operation_count": "2", "changed_key_count": "1"}
  }
}
```

To check a proof before opening a snapshot, send the proof object by itself to authenticated `POST /api/v1/write-proofs/check`. Success returns the checked instance, run and published commit with `state: "retained"` and the validated `proof`. Both routes return HTTP 409 `WRITE_PROOF_MISMATCH` when the proof no longer matches. When the snapshot opens successfully, check the response's view generation and release the handle after use.

When status advertises `report_pair_export`, an authenticated `POST /api/v1/report-snapshots` opens two distinct view generations together. Send `views` with the two IDs and generations, and `minimum` with the current `instance_id`, `run_id`, and the lowest acceptable `published_commit`. Add `after_write` to check the exact direct receipt at that cut. The response contains the shared cut and two initial snapshot pages in request order. Export and release each handle through the ordinary snapshot routes.

### Preview an unsaved query

Use a UTF-8 SQL file of up to 32 KiB to preview existing in-memory rows before building a view.

```sh
rowvane-daemon preview-query --runtime-dir ./runtime --input draft.sql
```

An encrypted workspace requires `--confirm-plaintext yes` because the command prints rows to stdout. Keep that output private. The preview doesn't reserve a view name, create a snapshot lease, or advance the published commit.

Clients can check for `query_preview` in status and send an authenticated `POST /api/v1/queries/preview` with `sql` and an `expected` object containing the current `instance_id`, `run_id` and `published_commit`. The response includes the same cut, output columns, `total_rows`, `total_multiplicity`, and up to 20 typed result rows in engine order. Counts and multiplicities are decimal strings. Check `truncated` for a shorter prefix.

Preview evaluates ordinary SELECT queries, including filters, joins and aggregates. It supports up to 2,000 input rows and 10,000 candidate rows before filtering. The evaluation also has a work and memory budget and a 1 MiB response limit. Disk-backed tables and windowed or rolling reports can still use validation. If the preview returns `QUERY_CUT_CHANGED`, read the current status and send the request again for that cut.

### Follow a view in a live dashboard

The offline bundle includes a native watcher. It prints one JSON line per observed commit with the view ID, generation, distinct row count and total multiplicity. Add `--preview` for up to 100 typed rows, or `--count` to stop after a fixed number of lines.

```sh
rowvane-daemon list-views --runtime-dir ./runtime
rowvane-daemon watch-view --runtime-dir ./runtime --view-name 'Daily revenue' --preview 5
```

`list-views` prints the published commit and each view's ID, name and generation. Use the exact stored name or pass `--view VIEW_ID` instead. Quote names that contain spaces. The watcher follows the selected ID after a restart of the same workspace and may skip intermediate commits when writes arrive close together. Previewing rows from an encrypted workspace requires `--confirm-plaintext yes`. Press Ctrl+C to stop.

Use `--wait-readable 30` when the watcher starts alongside the daemon. Create the private runtime directory before starting both. Add `--expect-instance` to select the workspace and `--min-commit` to wait for a known published cut, such as the commit that created the view. The timeout covers finding that readable cut. The watcher then resolves the saved view and follows it, including while the workspace is guarded for reconciliation.

If your reader expects a particular report schema, pass its generation from `list-views`. A replacement changes the generation. The watcher stops with `VIEW_GENERATION_CHANGED` before printing a preview from the replacement.

```sh
rowvane-daemon watch-view --runtime-dir ./runtime --view "$REPORT_VIEW_ID" \
  --expect-instance "$WORKSPACE_ID" --expect-generation "$REPORT_GENERATION" \
  --after-commit "$LAST_ACCEPTED_COMMIT" --preview 5
```

Use `--after-commit` when resuming in the same workspace history and view after your app accepted a result. Keep the instance, view, generation and published commit from that result. The watcher skips that published commit and emits a newer live cut. If the workspace is behind the supplied commit, the watcher stops with `WATCH_CHECKPOINT_AHEAD`. With `--wait-readable` it waits up to the startup deadline to reach the checkpoint, then follows the view. On a first run, omit the checkpoint to receive the current result. The watcher can skip intermediate commits as writes arrive.

For a checkpoint that also identifies the workspace's write history after a restore, start with `--include-resume-token yes`. Each JSON frame includes a `resume_token` object binding its instance, write lineage, view, generation and published commit. Save that bare object in a private JSON file of at most 4 KiB after your application accepts the frame. Restart with `--resume-token ./resume.json` and the same view selection. Use the token in place of `--after-commit`. A different write lineage or report generation requires a fresh read, including when a restored branch reaches the old commit number. The watcher checks lineage during reconnects, and encrypted previews retain the existing plaintext confirmation requirement.

The Python example below fetches a complete verified result for each refresh.

Open a second terminal after registering the revenue view in the [console walkthrough](getting-started.md#correct-an-order). From the repository root, use the sample directory from startup in place of `SAMPLE_DIR`.

```sh
python3 examples/live_dashboard.py --runtime-dir SAMPLE_DIR/runtime \
  --view 33333333-3333-4333-8333-333333333333
```

Load the sample rows and correct order 102 in the console. The dashboard displays the view at the new commit, including its generation and row multiplicities. For your own workspace, use the view ID from `/api/v1/catalog`. Add `--json` to emit one complete result per line for your app to consume.

The Python example accepts the same instance, generation and checkpoint flags. It checks the generation and checkpoint on the pinned result before fetching the remaining pages. Use `--json --include-resume-token yes` or `--json --resume-token ./resume.json` for the same lineage-bound resume workflow.

The example opens a pinned read and checks the export against its pages before displaying the result. It keeps the last displayed result while it fetches a new snapshot after a connection loss, cursor gap, or daemon restart. Use an unencrypted workspace on numeric loopback and a view whose result fits the snapshot export limit. [Dashboard source](../examples/live_dashboard.py)

### Send upstream changes with a source

Register a source with `POST /api/v1/sources`. Send `source_id` and a `definition` with the ID of an empty target table, `partitions` and `mode`, such as `versioned`. The source owns writes to that table. Register your reporting view and then send changes to `POST /api/v1/source-batches`.

#### Check source registration

Use authenticated `POST /api/v1/sources/check-registration` to check an enrollment before writing. Pass `instance_id`, `run_id`, and `published_commit` from `GET /api/v1/status` as `expected`. Each entry uses the same `source_id` and `definition` as registration.

```json
{
  "expected": {
    "instance_id": "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
    "run_id": "6e19190c-090f-4457-a38a-f1ab310b07bc",
    "published_commit": "125"
  },
  "entries": [
    {
      "source_id": "59a9b02d-b929-412b-a960-a2e5d76709f6",
      "definition": {
        "table_id": "11111111-1111-4111-8111-111111111111",
        "mode": "versioned",
        "partitions": 1
      }
    }
  ]
}
```

The response lists `would_register` or `already_registered` for each source at the checked cut. A proposed catalog can set `planned_table: true` for a target it will create. An existing target marked as planned causes an error. The check reads metadata and leaves registration to the write command. If the cut moves, read the current status before checking again. Older daemons without the `source_enrollment_check` capability use the existing client checks and enforce enrollment at registration.

A versioned source batch has `source_id`, `epoch`, `partition`, `offset` and `events`. Epoch and offset are decimal strings. Start each partition's offset at `"1"` and advance it by one per batch. A versioned event has a decimal-string `revision` and a typed `change`, either a whole-row `upsert` or a `delete` by primary key. Track the upstream position separately and advance RowVane's offset by one even when the upstream position jumps.

Read `GET /api/v1/sources/{source_id}/partitions/{partition}` after an uncertain response. Preserve the exact batch until its receipt is known. Older revisions do not replace newer values or undo a newer delete. In arrival-order mode, each event uses a null revision. For event-time reports, send explicit partition watermarks through `/api/v1/source-controls`, or a source clock through `/api/v1/source-clocks` for rolling views.

#### Check a batch before sending it

Save the same JSON you would send to `/api/v1/source-batches`. Run this command against the workspace that owns the source.

```sh
rowvane-daemon check-source-batch --runtime-dir ./runtime --request batch.json
```

The check runs at one published commit. It shows `applied`, `duplicate` or `stale` for each event in file order, and the number of changed keys. Several applied events can affect the same key. A batch with state `would_apply` is a proposal. When you're ready to commit it, use the [CLI submission commands](#submit-a-saved-source-batch) or the normal submission route. If a newer commit changes the source or table, check again before sending. A batch with state `already_committed` matched the latest exact receipt for that partition, and `receipt_commit` identifies its durable commit.

In the console, open **Sources**, expand the source that owns the batch, and choose **Check a source batch**. Select the same file and choose **Check batch**. The result shows the checked commit and the event outcomes while the batch values stay in the file and the local request.

To commit from the console, enable writes in **Workspace**, check the file at the current commit, and choose **Submit checked batch**. The preview describes the checked cut. A concurrent source change can affect the result when the engine accepts the batch. The committed receipt shows the actual event outcomes and changed-key count. **Download batch receipt** saves the offset, commit and request fingerprint as JSON.

If the submission reply is interrupted, return to **Sources** and choose **Check batch receipt**. A matching retained receipt is recovered with reads alone. The tab keeps only the pending metadata through reloads on the same address and port. If the daemon restarts on another port, reselect and check the original file to find an exact retained result. If receipt evidence conflicts or has expired, reconcile the source before sending another batch.

From an integration, look for `source_batch_check` in status. Send an authenticated `POST /api/v1/source-batches/check` with two fields. `expected` contains `instance_id`, `run_id` and `published_commit` from status. `request` contains the original source batch. When status also advertises `checked_source_submission`, the check returns the canonical `request_sha256`. Use the regular session bearer. On `SOURCE_BATCH_CUT_CHANGED`, read status again and repeat the check against the new cut. Use the normal submission route and its durable receipt to confirm publication.

When status advertises `source_batch_report_impact`, include `"report_impact":{"view_id":"VIEW_UUID","generation":"1"}` alongside `expected` and `request` to see the net change in a saved report before applying a source batch. The fresh check returns the exact distinct changed rows and added/removed multiplicities. Revisions that apply and then cancel within the batch can leave these counts at zero. Exact retained replays return the original receipt. In the console, select **Report for this check** under **Check a source batch** before checking the file. The report selector stays outside the source request, preserving its fingerprint and receipt.

Checks support memory-backed sources, including encrypted workspaces. They use at most 1,000 events, 250,000 work units, 32 MiB of estimated staging, and a 1 MiB HTTP request that includes the outer JSON. Smaller configured work, staging or journal limits also apply. The event limit covers exact retained checks as well. Use source partition status to confirm a retained receipt for a larger batch. The check covers deterministic validation and journal sizing at the selected cut. Publication also depends on write admission, storage and any changes before submission.

#### Submit a saved source batch

For a local app feed, keep one pending batch per partition. Save the typed JSON to `batch.json` with the next RowVane offset. Bind it to the workspace before submitting it.

```sh
rowvane-daemon prepare-source-batch --runtime-dir ./runtime \
  --request batch.json --output batch-binding.json
rowvane-daemon submit-source-batch --runtime-dir ./runtime \
  --request batch.json --binding batch-binding.json
```

Preparation checks the partition position and saves a private binding with the workspace branch, offset and request fingerprint. Keep both files until submission succeeds. The response includes the committed offset, the durable commit, and each event's outcome. Advance your upstream position after recording that receipt.

If the response is interrupted, restart or reconnect if needed and run the same submit command with the two saved files. An exact retained receipt returns with `replayed_receipt: true`. If the partition has moved beyond that offset, only the newer receipt is retained. Reconcile the upstream position before generating another batch. A restored workspace needs to be released for writes before you prepare a binding there. Reconcile its source offsets against your upstream log before resuming.

### Extract a PostgreSQL table with read-only access

If your database is hosted and your role can only read data, extract a reviewed set of columns into a local CSV snapshot. Configure `psql` through your usual libpq service, TLS and authentication settings. The projection file identifies the table, column mapping and expected types.

```json
{
  "schema": "public",
  "table": "orders",
  "table_name": "orders_snapshot",
  "key": "id",
  "columns": [
    {"source": "id", "target": "id", "type": "int64", "nullable": false},
    {"source": "customer_uuid", "target": "customer", "type": "uuid", "nullable": true}
  ]
}
```

The key is the first projected source column and must be unique and non-null among the extracted rows. Use one to eight columns with lowercase RowVane target identifiers. Supported projections include PostgreSQL smallint, integer and bigint, text and varchar, UUID as RowVane text, boolean, timestamp with time zone and declared fixed-scale numeric values. Specify a new private destination directory.

```sh
python3 examples/postgres_outbox.py --extract-snapshot projection.json --output ./orders-extract
rowvane-daemon prepare-csv-snapshot --schema ./orders-extract/schema.json \
  --input ./orders-extract/snapshot.csv --output ./orders.plan.json
```

The extractor holds an ordinary relation read lock in a read-only transaction, then checks the schema and reads the projected rows in one PostgreSQL statement snapshot. It saves `snapshot.csv` and `schema.json` together after validation and supports up to 100,000 rows and 16 MiB of CSV. The extract represents rows visible to that role at that time. Use the [initial snapshot import steps](#load-an-initial-snapshot-csv) to load it into RowVane. For continuous capture, use an authorized outbox feed below.

### Connect live PostgreSQL

The live example captures changes to one PostgreSQL table in an outbox. The trigger writes the outbox in the same transaction as the source changes. The adapter reads it through `psql` and advances its saved position after RowVane confirms the receipt. The default walkthrough uses `public.orders`.

Use a dedicated, empty PostgreSQL test database and a fresh RowVane sample workspace. Start RowVane using [the revenue sample commands](getting-started.md#build-and-start-the-sample), leave its `orders` table empty, and register `SELECT id, customer_id, amount_minor FROM orders` as a view in the console. Configure `psql` to connect to the database as its owner, using a libpq service or password file for credentials. [PostgreSQL password-file documentation](https://www.postgresql.org/docs/current/libpq-pgpass.html)

```sh
psql -X --no-password --set=ON_ERROR_STOP=1 --file=examples/postgres_outbox.sql
python3 examples/postgres_outbox.py --runtime-dir SAMPLE_DIR/runtime \
  --table-id 11111111-1111-4111-8111-111111111111
```

Replace `SAMPLE_DIR` with the sample directory from startup. Leave the adapter running and use `psql` in another terminal to make changes in PostgreSQL.

```sql
INSERT INTO public.orders VALUES (101, 1, 12000), (102, 1, 3000);
UPDATE public.orders SET amount_minor = 4500 WHERE id = 102;
DELETE FROM public.orders WHERE id = 101;
```

The console view ends with order 102 at 4,500 cents. Run one adapter per database feed. It prints one progress record per confirmed transaction. The live adapter reconnects after temporary RowVane errors and resolves any pending receipt from its saved cursor. Use `--once` to process the available changes and exit, or to surface a temporary error to your caller. After stopping the adapter, rerun it with the same PostgreSQL database and RowVane workspace.

The example serializes writes to `public.orders` to assign positions in commit order. Its trigger captures inserts, updates, and deletes with a stable primary key. It rejects `TRUNCATE`, primary-key changes, and transactions touching more than 1,000 distinct orders. Use RowVane's default batch limits and keep PostgreSQL's `fsync` and `synchronous_commit` settings enabled for the writers and the adapter. Keep the outbox and its cursor together. [SQL setup](../examples/postgres_outbox.sql) · [Adapter source](../examples/postgres_outbox.py) · [PostgreSQL durability settings](https://www.postgresql.org/docs/current/runtime-config-wal.html#GUC-SYNCHRONOUS-COMMIT)

#### Attach to a populated orders table

Use an ordinary, permanent PostgreSQL `public.orders` table. Its three columns must be `id BIGINT` with a nondeferrable primary key, `customer_id BIGINT NOT NULL`, and nullable `amount_minor BIGINT`. Keep the matching RowVane table empty before starting the adapter. Run the installer once as the PostgreSQL table owner.

```sh
psql -X --no-password --set=ON_ERROR_STOP=1 --set=attach_existing=on \
  --file=examples/postgres_outbox.sql
```

The installer holds an exclusive table lock while it prepares the starting rows and installs capture. Transactions waiting on the lock enter the feed after those rows. RowVane publishes the starting rows in batches of up to 1,000. Use the same adapter command with `--once` to finish those batches before using the report, then run the live watcher.

The installer accepts up to 100,000 existing keys. Leave room for future inserts because RowVane retains source keys after deletes. Tables using inheritance, partitioning, row-level security, generated columns, or user-defined triggers require a different capture setup. [PostgreSQL table locks](https://www.postgresql.org/docs/current/sql-lock.html)

#### Map a different PostgreSQL table

Use a fresh outbox installation to follow an existing table such as `warehouse.stock`. Choose up to eight columns and put the nondeferrable integer primary key first. PostgreSQL `SMALLINT`, `INTEGER` and `BIGINT` map to RowVane `INT64`. Non-key `BOOLEAN` and `TIMESTAMPTZ` columns map to `BOOL` and `TIMESTAMP_UTC`. The projection can skip columns and rename fields. Use target names of up to 63 lowercase ASCII letters, digits or underscores, starting with a letter or underscore.

Timestamp capture requires PostgreSQL 14 or later. The adapter captures the instant as exact Unix microseconds regardless of the session time zone. It rejects timestamps without a time zone, infinities, and instants outside the signed 64-bit microsecond range. Changing a mapped timestamp's precision invalidates its capture mapping. [PostgreSQL timestamp conversion](https://www.postgresql.org/docs/14/functions-datetime.html#FUNCTIONS-DATETIME-EXTRACT)

A non-key PostgreSQL `NUMERIC(p,s)` maps to RowVane `DECIMAL(p,s)`. Use precision 1–28 and scale 0–9 with scale at most the precision. The adapter preserves trailing zeros and uses text to carry the exact value. It refuses unconstrained `NUMERIC` and non-finite values. Changing a mapped column's precision or scale invalidates its mapping. [PostgreSQL numeric types](https://www.postgresql.org/docs/18/datatype-numeric.html)

For labels such as status or region, map a non-key `VARCHAR(n)` to RowVane `TEXT`. For example, a `VARCHAR(16)` status and a `VARCHAR(16)` region fit in one mapping. Their declared widths can total up to 32 characters so a 1,000-row position fits the default request budget. The watcher preserves Unicode, whitespace and NULL. Changing a mapped width invalidates the projection. [PostgreSQL character types](https://www.postgresql.org/docs/18/datatype-character.html)

Mapped text requires a PostgreSQL database encoding that can convert to UTF-8. [PostgreSQL encoding conversions](https://www.postgresql.org/docs/18/multibyte.html#MULTIBYTE-AUTOMATIC-CONVERSION)

```sh
psql -X --no-password --set=ON_ERROR_STOP=1 --set=attach_existing=on \
  --set=capture_mapping='{"schema":"warehouse","table":"stock","key":"sku_id","columns":[{"source":"sku_id","target":"sku"},{"source":"quantity","target":"on_hand"},{"source":"active","target":"active"}]}' \
  --file=examples/postgres_outbox.sql
```

Generate the matching RowVane table manifest from the installed mapping. Keep the generated file for retries, since it contains the column IDs that RowVane uses to identify this table's schema.

```sh
ROWVANE_TABLE_ID=$(python3 -c 'import uuid; print(uuid.uuid4())')
python3 examples/postgres_outbox.py --mapped --table-id "$ROWVANE_TABLE_ID" \
  --prepare-catalog warehouse_stock > warehouse-stock.json
rowvane-daemon check-catalog --runtime-dir WORKSPACE/runtime --manifest warehouse-stock.json
rowvane-daemon apply-catalog --runtime-dir WORKSPACE/runtime --manifest warehouse-stock.json
```

Start the watcher with the same table ID. It registers the source and loads the starting rows into the empty table.

```sh
python3 examples/postgres_outbox.py --runtime-dir WORKSPACE/runtime \
  --table-id "$ROWVANE_TABLE_ID" --mapped --once
```

The same starting-copy, transaction and table restrictions apply. Replace `WORKSPACE` with your workspace location and omit `--once` to follow new transactions. Keep the projected PostgreSQL columns and capture triggers in place. Use ordinary row updates for corrections. For a schema change or table rewrite that bypasses row triggers, install a fresh feed and bootstrap a fresh target.

#### Follow multiple tables in one database

Give each mapping its own outbox schema. For example, use `inventory_feed` for stock and `supplier_feed` for availability from suppliers. Each schema has a separate feed ID, change history and cursor. A source table can have one capture installation. Choose an unused schema name of up to 63 lowercase ASCII letters, digits or underscores, beginning with a letter or underscore. With no schema option, the installer and watcher use `rowvane_orders`.

Use a fresh named feed for native PostgreSQL UUID keys or projected UUID columns. A UUID primary key uses PostgreSQL's built-in B-tree operator class, and the prepared RowVane table stores UUIDs as canonical lowercase TEXT. The projection can use up to 384 bytes of combined UUID and VARCHAR capacity per row. Count 36 bytes for each UUID and 12 bytes for each declared VARCHAR character, up to 32 VARCHAR characters in total. A UUID key and `VARCHAR(29)` fit that limit. [PostgreSQL UUID type](https://www.postgresql.org/docs/current/datatype-uuid.html)

In this example, `warehouse.stock` and `warehouse.supplier_stock` have a `sku VARCHAR(16) COLLATE pg_catalog."C" PRIMARY KEY` and a non-null integer `quantity`. Use a UTF-8 PostgreSQL database. RowVane will join the two tables by their TEXT `sku` columns. If your tables have integer keys, use the same setup with your key column in each mapping.

```sh
psql -X --no-password --set=ON_ERROR_STOP=1 --set=attach_existing=on \
  --set=outbox_schema=inventory_feed \
  --set=capture_mapping='{"schema":"warehouse","table":"stock","key":"sku","columns":[{"source":"sku","target":"sku"},{"source":"quantity","target":"on_hand"}]}' \
  --file=examples/postgres_outbox.sql

psql -X --no-password --set=ON_ERROR_STOP=1 --set=attach_existing=on \
  --set=outbox_schema=supplier_feed \
  --set=capture_mapping='{"schema":"warehouse","table":"supplier_stock","key":"sku","columns":[{"source":"sku","target":"sku"},{"source":"quantity","target":"available"}]}' \
  --file=examples/postgres_outbox.sql
```

A named mapping can have a nondeferrable, bounded `VARCHAR(n)` primary key with the built-in B-tree operator class and `pg_catalog."C"` on both the key column and its primary index. Declare `COLLATE pg_catalog."C"` on the column before creating a regular primary key. The key counts toward the same 32-character total for the projected `VARCHAR` columns. A 16-character SKU leaves up to 16 characters for labels. Text keys preserve case, spaces and Unicode exactly. For example, `SKU-1` and `sku-1` identify two distinct rows. Change the data for an existing key with `UPDATE` or represent a key change with `DELETE` followed by `INSERT`. [PostgreSQL collations](https://www.postgresql.org/docs/18/collation.html)

Use one grouped catalog to set up several named feeds in the same PostgreSQL database. Give each target an unused RowVane table ID and name. The generated catalog binds each PostgreSQL feed ID to its target table, so matching column layouts stay independent.

```sh
INVENTORY_TABLE_ID=$(python3 -c 'import uuid; print(uuid.uuid4())')
SUPPLIER_TABLE_ID=$(python3 -c 'import uuid; print(uuid.uuid4())')
cat > feed-plan.json <<JSON
{
  "format_version": "1",
  "feeds": [
    {"schema": "inventory_feed", "table_id": "$INVENTORY_TABLE_ID", "table_name": "inventory"},
    {"schema": "supplier_feed", "table_id": "$SUPPLIER_TABLE_ID", "table_name": "supplier_stock"}
  ]
}
JSON
python3 examples/postgres_outbox.py --prepare-catalog-group feed-plan.json --output feeds-catalog.json
rowvane-daemon check-catalog --runtime-dir WORKSPACE/runtime --manifest feeds-catalog.json
rowvane-daemon apply-catalog --runtime-dir WORKSPACE/runtime --manifest feeds-catalog.json
```

Reuse `feeds-catalog.json` for retries. A plan can list up to eight named feeds. Catalog preparation reads their installed PostgreSQL projections and writes the private manifest file. It does not require a running RowVane workspace.

Apply the catalog before starting delivery. For an initial catch-up, drain the plan once.

```sh
python3 examples/postgres_outbox.py --drain-group feed-plan.json --runtime-dir WORKSPACE/runtime
```

The command checks every feed before writing and processes each to the head captured during that check. It reports those targets and the latest observed positions. Changes arriving after the check can still be pending. If the command stops during delivery, rerun it with the same plan. Each feed recovers from its own retained RowVane receipt and PostgreSQL cursor.

For continuous delivery, run a separate watcher for each feed and pass its schema and table ID.

```sh
python3 examples/postgres_outbox.py --mapped --outbox-schema inventory_feed \
  --runtime-dir WORKSPACE/runtime --table-id "$INVENTORY_TABLE_ID"
python3 examples/postgres_outbox.py --mapped --outbox-schema supplier_feed \
  --runtime-dir WORKSPACE/runtime --table-id "$SUPPLIER_TABLE_ID"
```

Check all the named feeds together using the original plan.

```sh
python3 examples/postgres_outbox.py --inspect-group feed-plan.json --runtime-dir WORKSPACE/runtime
```

The check reads the PostgreSQL heads and cursors in one snapshot and reports every feed at the same checked RowVane commit. See [outbox delivery states](#check-outbox-delivery).

Save this view as `stock_report` in the console to see each SKU's quantities side by side.

```sql
SELECT i.sku, i.on_hand, s.available
FROM inventory i
LEFT JOIN supplier_stock s ON i.sku = s.sku
```

If one PostgreSQL transaction changes both captured tables, the watchers deliver the two feed positions independently. The view can briefly show one side's update before the other. For a scheduled export, capture the head of each named feed in the same PostgreSQL database, then wait for both offsets at one RowVane cut.

```sh
python3 examples/postgres_outbox.py --runtime-dir WORKSPACE/runtime \
  --prepare-requirements-group feed-plan.json --output feeds.json
rowvane-daemon export-live-results --runtime-dir WORKSPACE/runtime --view-name stock_report \
  --wait-for feeds.json --timeout 60 --name stock-report.ndjson
```

Use a ready workspace with its original write authority and choose new filenames for each scheduled run. The preparer supports one to eight named mapped feeds. It reads their heads and cursor data in one PostgreSQL snapshot and verifies their registered bindings and retained receipts at one RowVane cut. It leaves the watchers to deliver the changes. The export can include later changes if the watchers advance beyond the requested offsets. [Wait for several source partitions](#wait-for-several-source-partitions)

##### Use a separate PostgreSQL watcher role

Install the outbox as the table owner. If a service runs the watcher, grant its existing PostgreSQL role access to only the outbox it follows. For `inventory_feed`, run these grants as its owner and replace `inventory_watcher` with the service role.

```sql
GRANT USAGE ON SCHEMA inventory_feed TO inventory_watcher;
GRANT SELECT ON inventory_feed.feed, inventory_feed.change_log, inventory_feed.consumer
TO inventory_watcher;
GRANT EXECUTE ON FUNCTION inventory_feed.checked_projection(boolean) TO inventory_watcher;
GRANT INSERT (singleton, feed_id, instance_id, table_id),
      UPDATE (confirmed_position, rowvane_offset) ON inventory_feed.consumer TO inventory_watcher;
```

The first three grants are enough for `--prepare-catalog` and `--inspect`. For `--prepare-requirements`, give the reporting role those three grants for each selected feed. The final grant lets the watcher create and advance its cursor. The watcher can run without access to the source table or the other outbox schemas. Grant `DELETE ON inventory_feed.change_log` only to a role that performs cleanup. To use the role, set the PostgreSQL connection settings for the Python command, such as a libpq service with its own user. [PostgreSQL connection services](https://www.postgresql.org/docs/18/libpq-pgservice.html)

#### Compare a mapped feed with RowVane

Run a read-only audit after bootstrapping a named mapped feed or when checking a long-running capture. The audit verifies the outbox receipt and then compares the mapped PostgreSQL rows with the RowVane base table. Both readings are tied to the same delivered offset.

```sh
python3 examples/postgres_outbox.py --audit --mapped --outbox-schema inventory_feed \
  --runtime-dir ./runtime --table-id "$TABLE_UUID" --audit-max-rows 1000
```

The audit returns one JSON record with the feed position, RowVane cut and outcome. After comparing, it counts equal rows, keys with different values, and keys present only in PostgreSQL or only in RowVane. It never includes individual keys or row values.

Add `--audit-columns` to include the number of differing values per mapped column for keys present on both sides. A changed row can count toward more than one column. Save the report with `--output ./feed-audit.json`, then choose **Evidence** → **Open a PostgreSQL audit report**. The console displays the recorded commit and keeps the column counts under **Show changed columns**.

| State | Meaning |
| --- | --- |
| `matched` | Both sides contain exactly the same mapped rows. |
| `different` | A key or value differs. Equal row counts can still produce this result. |
| `delivery_pending` | The current feed position is still being delivered or the feed has yet to bind. |
| `limit_exceeded` | The audit refused a comparison above its row or byte limit. |

The audit handles up to 1,000 rows per side. It stops if the RowVane cut changes while reading pages. Rerun the complete audit to check a new cut. Use the watcher separately to deliver pending positions.

To audit one section of a larger table, save the typed primary keys in JSON files and pass `--audit-after-key lower.json` or `--audit-through-key upper.json`. For an integer key, use `{"type":"int64","value":"9007199254740993"}`. For a VARCHAR or a mapped UUID key, use a TEXT cell. The lower bound is exclusive and the upper bound is inclusive. The limits and counts apply to that range, and the report omits both keys.

To check adjacent ranges across a larger table, save a private split plan with one to 63 strictly increasing keys of the same type. For example, `{"format_version":"1","split_points":[{"type":"int64","value":"9007199254740993"}]}` splits the table into rows through that key and rows after it.

```sh
python3 examples/postgres_outbox.py --audit --mapped --outbox-schema inventory_feed \
  --runtime-dir ./runtime --table-id "$TABLE_UUID" --audit-split-points splits.json \
  --audit-max-rows 1000 --output range-audit.json
```

Each range has its own bounded comparison and recorded positions. The CLI reports `ranges_matched` when all ranges match at equal observed positions, `cuts_differ` when all match at different positions, or a discrepancy or incomplete state. The ranges use independent PostgreSQL snapshots, so even equal observed positions cannot establish a whole-table snapshot. The JSON includes counts and cut information for each range and omits the split keys. Open it in **Evidence** → **Open a PostgreSQL audit report**, then expand a range to inspect its own commit, delivery positions and comparison counts.

Use an existing [named feed plan](#follow-multiple-tables-in-one-database) to audit several feeds at one PostgreSQL snapshot and one RowVane cut.

```sh
python3 examples/postgres_outbox.py --audit-group ./feeds.json \
  --runtime-dir ./runtime --output ./feed-audit.json
```

The row and byte limits apply across the group. A feed waiting for delivery receives its own status without reading its RowVane table. If the cut or a source binding changes, the command stops without saving the report. An output path must be new.

A single-feed audit can use a pinned stream on supported unencrypted workspaces. Other tables can receive writes while the audit compares the rows. The pin checks the audited source's epoch, offset and schema before opening and the report records the commit that supplied the rows. For an explicit key range, RowVane seeks to the first key and retains only the selected rows. Grouped audits, encrypted workspaces and older daemons use guarded pages.

For a commissioning job, add `--audit-wait 60` to wait up to 60 seconds for the separate watchers to catch up. The time limit covers database and RowVane reads as well as retries. If a cut moves, the next check must keep the workspace and feed identities and advance from the last observed PostgreSQL positions. The job produces no output file if time runs out or a binding changes. `--output` saves the completed JSON in a new owner-only file for either audit mode.

For an audit-only PostgreSQL role, give it the outbox read and checked-projection privileges above. Also grant access to the installed mapping and to the mapped source columns. Timestamp and fixed numeric columns use the feed's typed conversion functions.

```sql
GRANT SELECT (singleton, specification) ON inventory_feed.capture_mapping TO inventory_auditor;
GRANT USAGE ON SCHEMA warehouse TO inventory_auditor;
GRANT SELECT (sku, quantity) ON warehouse.stock TO inventory_auditor;
GRANT EXECUTE ON FUNCTION inventory_feed.timestamp_micros(timestamptz),
    inventory_feed.fixed_decimal_text(numeric) TO inventory_auditor;
```

#### Clean up confirmed outbox history

By default, the adapter keeps the full captured history. Add `--prune-confirmed` to remove up to 1,000 older records each time the adapter catches up and confirms the latest receipt. The latest confirmed position and any pending positions stay available for retries. Repeat `--once --prune-confirmed` to clean up another batch of older records.

Treat the outbox and its saved cursor as delivery state. If a RowVane restore puts the engine behind that cursor, start a new feed with a fresh bootstrap for the restored setup.

For a named feed, include `--mapped --outbox-schema NAME`. Cleanup removes history from the selected schema only. Keep each feed's required position until its watcher confirms it.

#### Check outbox delivery

```sh
python3 examples/postgres_outbox.py --runtime-dir WORKSPACE/runtime \
  --table-id ROWVANE_TABLE_ID --inspect
```

Add `--mapped` for an explicitly mapped table. Inspection reads the PostgreSQL outbox head and saved cursor, then checks the RowVane source at a single published cut. A `one_ahead` result means RowVane committed one batch the PostgreSQL cursor has yet to confirm, and its retained receipt matches the captured batch. Rerun the normal adapter to resolve that delivery. `pending_positions` counts transactions after the saved PostgreSQL cursor, including a committed batch that still needs confirmation. The two systems are observed independently.

For a named feed, add `--outbox-schema NAME`. A `prepared` result means the manifest registered the expected source at offset zero and the watcher has yet to create a cursor. An `unbound` result means the source still needs enrollment. If the source or table does not match, inspect the manifest and select the schema and table ID recorded for that feed.

### Replay PostgreSQL changes from a recording

Start a fresh workspace using [the revenue sample startup commands](getting-started.md#build-and-start-the-sample). Keep its `orders` table empty for the replay. In the console, enable writes, set the view name to `orders_capture`, and validate and register `SELECT id, customer_id, amount_minor FROM orders`.

In a second terminal, use the sample directory in place of `SAMPLE_DIR`. Create the replay state directory and generate a source ID once.

```sh
mkdir -m 700 SAMPLE_DIR/replay-state
source_id=$(uuidgen | tr '[:upper:]' '[:lower:]')
python3 examples/debezium_replay.py --runtime-dir SAMPLE_DIR/runtime \
  --state-dir SAMPLE_DIR/replay-state --source-id "$source_id" \
  --table-id 11111111-1111-4111-8111-111111111111 \
  --collection public.orders --capture examples/debezium_orders.ndjson
```

The replay finishes at RowVane offset `3` and upstream log position `910`. The view shows order 101 at 4,700 cents and order 103 with a NULL amount. The capture deletes order 102. Refresh the console view if it is already open. Rerun the replay command with the same source ID, state directory, and unchanged file to recover an interrupted replay or check its completion.

The adapter reads an immutable NDJSON file of complete, ordered transactions for one table from one PostgreSQL connector and database. Each line contains Debezium's schema-less `END` metadata in `end` and its ordered change messages in `changes` as `key` and `value` pairs. Enable transaction metadata and preserve the full set of emitted changes. The adapter can detect multiple tables only when the recording and metadata include them. It validates the capture before writing, applies deletes from their change records, and skips the following Kafka tombstones. Use a capture up to 16 MiB and a fresh target with a single-column primary key and matching INT64, TEXT, or BOOL columns. For TEXT, keep Debezium's default unavailable-value placeholder so the adapter can detect omitted values. [Adapter source](../examples/debezium_replay.py) · [Recording](../examples/debezium_orders.ndjson) · [Debezium PostgreSQL format](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)

For recurring deliveries, keep the complete transactions in separate files, each up to 16 MiB. Place a manifest beside them with a numbered entry for every segment.

```json
{"format":1,"segments":[{"sequence":1,"file":"part-001.ndjson","sha256":"SHA256_OF_FIRST_FILE","previous_sha256":null},{"sequence":2,"file":"part-002.ndjson","sha256":"SHA256_OF_SECOND_FILE","previous_sha256":"SHA256_OF_FIRST_FILE"}]}
```

Replace the digest placeholders with the exact lowercase SHA-256 of each file. Run the same replay command with `--series-manifest ./series.json` in place of `--capture`. Preserve all accepted segments and append new numbered entries with their predecessor digest. The adapter preflights the declared series before sending, checks one connector, database and table with strictly increasing transaction END LSNs, and resumes from the checked durable offset. Keep the same private state directory, source, and target. Up to 4,096 entries are supported with one segment buffered at a time.

Add `--check-only` to the series command to validate a delivery before replay. The adapter reads the live schema and source position, checks every segment, and compares the retained receipt with the recording when applicable. The report separates the validated transaction count and ending LSN from the local confirmed offset and observed remote progress. An unregistered source is identified separately. The check creates no state directory or checkpoint and sends no writes. Remove `--check-only` when ready to replay.

## Import a file

For a first change file and an empty target table, prepare a manifest from the table's current schema. Use your target table UUID and a new source UUID. The preparation command validates the file and prints the manifest with its SHA-256 and one transaction per record. Run the live importer with that manifest to load the file while the daemon serves reports.

```sh
rowvane-daemon prepare-import --runtime-dir ./runtime \
  --table TABLE_UUID --source SOURCE_UUID --format csv --mode versioned \
  --input ./changes.csv --output ./source.json
rowvane-daemon ingest-live-file --runtime-dir ./runtime --manifest ./source.json --input ./changes.csv
```

On supported daemons, preparation checks the new source's eligibility before opening the input. Use `--output` to save the manifest to a new owner-only path. The command also prints the manifest on success. Add `--batch-rows 200` to group up to 200 consecutive rows in each transaction. Preparation can choose smaller groups to fit the daemon's row and byte limits. Each batch publishes its own commit, so reports can show part of the file while it loads.

To validate an exact file and manifest against a running workspace before submitting it, run the check below. It reads the current table, source and saved progress, verifies the file, and reports how many transactions and records remain to send. If the source is new, the check verifies at that cut that the table is unclaimed and empty and the workspace can register it. The check makes no new progress files and reports the commit it observed. Later writes can change the position.

```sh
rowvane-daemon check-import --runtime-dir ./runtime --manifest ./source.json --input ./changes.csv
```

If the check reports `committed_pending`, the daemon already holds a receipt for the pending batch. The remaining counts exclude that batch. A `complete` report shows that the supplied file has no remaining batches. Use the same manifest and input to apply or recover a checked import.

For a versioned source, add `--include-key-capacity yes` to check the retained key capacity at the observed cut. The report counts distinct keys in the remaining batches, including delete events, and checks which keys have no retained marker yet. Confirmed and recovered batches are excluded. `projected_retained_keys` shows the possible retained key count after the remaining import, and `first_exceeding_offset` identifies the first batch that would cross the limit, or `null` if the keys fit. Deleted and retired keys still consume capacity. The negotiated `source_key_capacity_projection` capability uses the native limit of 100,000 retained keys for new sources. This optional check reports counts and offsets without returning key values, and refuses a moving cut or a projection exceeding its check bounds. Capacity is a forecast if the remaining batches apply. Actual writes still check revision conflicts, resources and other admission rules.

Live progress is kept under `runtime/imports/SOURCE_ID-PARTITION/`. Keep that runtime directory between runs. After an interruption, rerun the same command with the same file and manifest. The command checks the pending batch and resumes from its durable receipt. A successful rerun keeps the existing source offset.

For a stopped daemon, use the same manifest and input with an existing owner-only progress directory. To resume an import started online, pass its existing `runtime/imports/SOURCE_ID-PARTITION/` directory as `--progress-dir`.

```sh
mkdir -m 700 ./import-progress
rowvane-daemon ingest-file --data-dir ./data --manifest ./source.json \
  --input ./changes.csv --progress-dir ./import-progress
```

The stopped importer checks the remaining records before publishing a new batch. If an earlier run committed a pending batch, the importer can record its exact retained receipt even when a later record is invalid.

The manifest supplies `format_version: "1"`, a UUIDv4 `source_id`, `epoch: "1"`, `partitions: 1`, `partition: 0`, the target `table_id`, `primary_key_column_id`, and `columns` from the catalog. Set `format` to `csv` or `ndjson`, `mode` to `versioned` or `arrival_order`, and `file_sha256` to the input's hex SHA-256. An optional `transaction_rows` array groups record counts into batches.

CSV starts with `op,revision` followed by the table columns in order. Use `upsert` for a whole row and `delete` with only the key filled in. Unquoted `null` means SQL NULL. For arrival order, leave the CSV revision empty or set the NDJSON `revision` to `null`. Each record stays on one line. This is an NDJSON delete in versioned mode.

```json
{"revision":"3","change":{"op":"delete","key":{"type":"int64","value":"1"}}}
```

The file limit is 16 MiB. Each transaction can contain up to 1,000 records and 1 MiB of input. Before registering the source, the live command checks each batch it still needs to send against the running daemon's request and batch limits. Keep the input, manifest and progress directory together when resuming.

CSV record errors give the starting line and byte offset. A typed field error names the column and its expected type or NULL rule. For a quoted multiline spreadsheet row, count physical lines in the original file.

### Load a JSON Lines snapshot

Convert a local `.jsonl` or `.jsonl.gz` snapshot with one flat object per line using a reviewed CSV snapshot schema. For these records:

```jsonl
{"id":1,"quantity":9007199254740993}
{"id":2,"quantity":null}
```

Save the corresponding schema as `stock.schema.json`.

```json
{"name":"stock","primary_key":"id","columns":[{"name":"id","type":"int64","nullable":false},{"name":"quantity","type":"int64","nullable":true}]}
```

```sh
python3 -B examples/jsonl_snapshot.py --schema stock.schema.json \
  --input stock.jsonl.gz --output stock-snapshot
rowvane-daemon prepare-csv-snapshot --schema stock-snapshot/schema.json \
  --input stock-snapshot/snapshot.csv --output stock.plan.json
```

The adapter checks each field and key, preserves exact JSON numeric tokens and writes an owner-only new directory. Numeric inputs must be JSON numbers with exact decimal scale; booleans and text use their JSON types. UTC timestamps accept exact integer microseconds or an explicit-offset timestamp string. Missing or extra fields, nested data, duplicate keys and damaged gzip are refused. Limits are 100,000 rows, 16 MiB of input and output CSV, 64 MiB after decompression and 1 MiB per line. Native preparation verifies the result. Continue with the live catalog and import checks in the CSV guide below.

### Load an initial snapshot CSV

To bring a spreadsheet into a fresh table, save it as a UTF-8 CSV with exact column names in the first row. Choose a column with a unique value for each row. For example, an inventory file can start with `sku,quantity` and a row such as `A-12,4`.

In the console, open **Workspace** → **Review a CSV import plan** → **Prepare a CSV import** for the guided workflow. Run the displayed profile command to save `inventory.profile.json`, open that profile, and choose the types and primary key. Re-profile the original CSV if you change the key. **Download schema** saves your reviewed choices. Follow the displayed prepare and bound-review commands, then select both original files to unlock the checked import instructions and first report draft. Files stay local and the native checks validate the actual CSV and plan.

Profile the file before preparing the import. The command reads the original CSV locally, shows its row count and suggested types, and counts NULL, empty and repeated values in the selected key. It prints column names and counts. Add `--schema-output` to save a new schema for review.

```sh
rowvane-daemon profile-csv-snapshot --input ./inventory.csv --table-name inventory \
  --primary-key sku --key-issues yes > inventory.profile.json
```

The optional `--key-issues yes` profile includes the first 20 records with a NULL, empty, or repeated key. It reports each record's physical starting line and zero-based byte offset, and the first occurrence for a duplicate. Open this profile in the wizard to locate the problem rows while keeping key values local. Older daemons use the same profiling command without `--key-issues`.

Review the suggestions and fix any key problems before preparing the import. Zero-padded identifiers and mixed representations stay TEXT. Decimal suggestions require one fixed scale in the input. To start with text columns from the header, use `draft-csv-schema` with `--output`. A reviewed inventory schema can look like this.

```json
{
  "name": "inventory",
  "primary_key": "sku",
  "columns": [
    {"name": "sku", "type": "text", "nullable": false},
    {"name": "quantity", "type": "int64", "nullable": false}
  ]
}
```

The primary key must be non-null INT64 or TEXT. Other column types include `bool`, `decimal(18,2)` and `timestamp_utc`. Use unquoted `null` for a NULL in a nullable column and quote `"null"` for that literal text.

Check the actual cells against the reviewed schema before preparing an import.

```sh
rowvane-daemon diagnose-csv-snapshot --schema ./inventory.schema.json \
  --input ./inventory.csv > inventory.diagnostics.json
```

Open **Diagnose cells against your chosen schema** in the CSV wizard. Select the diagnostic report and original CSV and schema files to confirm their fingerprints. The report shows invalid cells per column and the first 20 physical record locations with a safe explanation, without printing cell values. Repair the CSV or review the schema, then generate a new report. A clean diagnostic covers typed cell compatibility. Preparation also checks key uniqueness and transaction limits.

Prepare the table and import plan offline. The planner checks all rows and duplicate keys and binds the generated manifests to the original file's SHA-256. A CSV can contain up to 100,000 rows and 16 MiB. Without `--batch-rows`, each row is one transaction.

```sh
rowvane-daemon prepare-csv-snapshot --schema ./inventory.schema.json \
  --input ./inventory.csv --batch-rows 200 --output ./inventory.plan.json
```

To review the plan and original file offline, run the command below. Open its output under **Workspace** → **Review a CSV import plan** to see the target table, typed key, columns and batch counts. Select the original CSV to confirm it matches the reviewed bytes. The files stay in your browser. The review covers the local plan and CSV. The live catalog and import checks below check your destination.

```sh
rowvane-daemon review-csv-snapshot --plan ./inventory.plan.json \
  --input ./inventory.csv --bind-plan yes > inventory.review.json
```

Use the plan with a [running workspace](#connect-to-a-running-daemon). The catalog check previews the new table. The import check validates the original CSV and the destination before the import commits any changes.

```sh
rowvane-daemon check-catalog --runtime-dir ./runtime --plan ./inventory.plan.json
rowvane-daemon apply-catalog --runtime-dir ./runtime --plan ./inventory.plan.json
rowvane-daemon check-import --runtime-dir ./runtime --plan ./inventory.plan.json \
  --input ./inventory.csv
rowvane-daemon ingest-live-file --runtime-dir ./runtime --plan ./inventory.plan.json \
  --input ./inventory.csv
```

In the verified review, expand **Draft your first report** and choose a calculation. **Check live destination** verifies the prepared plan's table, source and column IDs and schema at one observed commit. The panel displays the source offset and planned batches. Run `check-import` with the original files to confirm completion. Choose **Open draft in Query editor** to load the SQL, and explicitly confirm replacement if the editor has unsaved text. A new workspace cut, an unsuccessful freshness check or a changed report choice clears a pending handoff. Validate and preview the draft before saving it.

If a CSV import stops, use the same prepared plan and original file to check what reached the daemon.

```sh
rowvane-daemon check-csv-import --runtime-dir ./runtime --plan ./inventory.plan.json \
  --input ./inventory.csv > inventory.check.json
```

Open the bound review under **Workspace** → **Review a CSV import plan** → **Resume an interrupted import**. Select the original prepared plan to verify it against the check. When the check reports `committed_pending`, the pending batch has already committed and the remaining counts exclude it. Use the same plan and CSV when you resume and let the importer check the latest progress again.

Keep the plan and exact CSV bytes together for retries. Preparing a new plan generates new table and source IDs. Both offline commands print JSON to standard output and can save to a new owner-only path with `--output`. With `--output`, the preparer prints the generated IDs, digest and row count.

Snapshot CSVs accept a UTF-8 byte order mark and either LF or CRLF line endings. Quote a field that contains a comma or a line break, and double any quote inside it. RowVane preserves the line breaks inside quoted text and counts each complete row toward the batch size.

#### Resolve a blocked import

`IMPORT_NEEDS_RECONCILIATION` means the importer needs a read-only check before it can continue.

| What the message says | What to check |
| --- | --- |
| The input file fingerprint differs | Compare the original file's SHA-256 with `file_sha256` in the plan or manifest. A standalone CSV review can do this offline. |
| Saved progress belongs to another plan | Find the exact plan or manifest used to create the saved progress. Preparing the same CSV again creates a different plan. |
| Saved progress belongs to a different workspace or write authority | Check the original workspace or data directory. For a running workspace, use `status` with its runtime directory. |
| The source advanced beyond the saved recoverable offset | Compare the current source position with the upstream delivery records. For a running workspace, use `source-status` with its source and partition. |

These messages keep the same error code for scripts. The checks leave the saved progress and source data as they found them.

#### Copy a table from another RowVane workspace

Use `list-tables` on the source workspace to find the table ID, then choose a new export directory name.

```sh
rowvane-daemon list-tables --runtime-dir ./source/runtime
rowvane-daemon export-table-csv --runtime-dir ./source/runtime \
  --table "$TABLE_ID" --name inventory-transfer

transfer=./source/runtime/exports/inventory-transfer
rowvane-daemon prepare-csv-snapshot --schema "$transfer/schema.json" \
  --input "$transfer/rows.csv" --output ./inventory.plan.json
rowvane-daemon apply-catalog --runtime-dir ./destination/runtime --plan ./inventory.plan.json
rowvane-daemon check-import --runtime-dir ./destination/runtime --plan ./inventory.plan.json \
  --input "$transfer/rows.csv"
rowvane-daemon ingest-live-file --runtime-dir ./destination/runtime --plan ./inventory.plan.json \
  --input "$transfer/rows.csv"
```

The export keeps the column types, primary key, and NULL values at the commit printed by the command. It supports memory-backed tables within 10,000 rows and 16 MiB of CSV. A pinned transfer can finish while writes continue. If the table exceeds the pinned memory or wire budget, or the daemon only provides live paging, the command reads up to 1,024 pages and requires one unchanged published commit. In that case, retry during a quieter period if the cut moves. For an encrypted source workspace, pass `--confirm-plaintext yes` to write the owner-only plaintext files. Keep both files together and retain the generated plan for import retries.

#### Use an existing empty table

If you have already created an empty table with no registered source, use its exact name and choose a source UUID. Put the column names in table order. You can also start from a verified result exported by another RowVane workspace. [Convert a verified result for import](operate.md#convert-a-verified-result-for-import)

```sh
rowvane-daemon prepare-import --runtime-dir ./runtime \
  --table-name inventory --source SOURCE_UUID --format csv_snapshot --mode versioned \
  --input ./inventory.csv --batch-rows 200 > ./snapshot.json
rowvane-daemon ingest-live-file --runtime-dir ./runtime \
  --manifest ./snapshot.json --input ./inventory.csv
```

Use `list-tables` to find the exact target name. The prepared manifest records the table's UUID and current schema layout. Keep the original file and manifest to resume.

Both workflows start each row at revision `1`. To send later corrections to the source, use its next offset and a higher revision for each changed key. [Ordered source example](#send-upstream-changes-with-a-source)

### Compare recurring CSV exports

When an upstream application provides a complete CSV download each day, compare two downloads using the same reviewed schema before deciding how to deliver corrections.

```sh
rowvane-daemon compare-csv-snapshots --schema ./inventory.schema.json \
  --before ./earlier.csv --after ./later.csv > inventory.comparison.json
```

The files may have different row order. Each must be a complete snapshot with a unique typed primary key. The comparison supports up to 16 MiB and 100,000 keys per file and has a separate memory bound for its key indexes. It returns exact added, changed, absent and unchanged counts, per-column difference counts for matched keys, and up to 20 physical record locations. A header-only file is valid when it represents an empty snapshot.

Open **Workspace** → **Prepare a CSV import** → **Compare recurring CSV exports** and select the comparison JSON, both original CSVs and the reviewed schema. The browser checks the exact file fingerprints, row counts and sampled record locations locally. The typed difference counts come from the native comparison. A key absent from the later download is simply missing from that file. The comparison makes no change to RowVane and does not establish that either file matches the live table.

### Import successive files

For a new source on an empty target, pass `--segment` and `--previous-offset` to `prepare-import`. This creates a version 2 manifest. You can start with a CSV or NDJSON change file, or load a spreadsheet snapshot as segment 1. To use a source registered outside a file series, prepare a standalone version 1 manifest.

```sh
rowvane-daemon prepare-import --runtime-dir ./runtime \
  --table-name inventory --source SOURCE_UUID --format csv_snapshot --mode versioned \
  --segment 1 --previous-offset 0 --input ./inventory.csv > ./inventory.json
rowvane-daemon check-import --runtime-dir ./runtime \
  --manifest ./inventory.json --input ./inventory.csv
rowvane-daemon ingest-live-file --runtime-dir ./runtime \
  --manifest ./inventory.json --input ./inventory.csv
```

Once the import finishes, use `--next-segment yes` for a CSV or NDJSON change file. It reads the saved boundary and checks it against the running daemon before printing the manifest. Snapshot keys start at revision `1`, so give a correction or delete for an original key a higher revision.

For example, if the snapshot included inventory keys `12` and `19`, save the following as `week-02.csv` to update the first and delete the second.

```csv
op,revision,sku,quantity
upsert,2,12,6
delete,2,19,
```

```sh
rowvane-daemon prepare-import --runtime-dir ./runtime \
  --table-name inventory --source SOURCE_UUID --format csv --mode versioned \
  --next-segment yes --input ./week-02.csv > ./week-02.json
rowvane-daemon ingest-live-file --runtime-dir ./runtime \
  --manifest ./week-02.json --input ./week-02.csv
```

If the last import is unfinished, rerun it with its original file and manifest before preparing the next one. You can also supply the boundary explicitly. Increase the segment number by one and pass the prior run's `high_water` as `--previous-offset`, or read both values from `inspect-import`.

Keep the source, target and schema the same across files. A header-only CSV or empty NDJSON segment finishes at the previous offset. In versioned mode, keep each key's revisions ordered across the series. If file order should determine which change wins, use arrival-order mode when starting the series.

New sources use `keep_rows` in prepared manifests. Preparing an explicit segment for a registered source on a daemon with enrollment checks preserves that source's retention. Keep the retention setting in manually maintained `window_only` manifests.

Keep the active file and its manifest unchanged until the import finishes. After an interruption, rerun that segment. An exact rerun of the latest completed segment adds no commits when no later file is active. The importer retains just the active and latest completed segments, and refuses gaps or older segments. Use the version 1 manifest for stopped imports.

### Check import progress

```sh
rowvane-daemon inspect-import --runtime-dir ./runtime --source SOURCE_ID --partition 0
```

The command compares progress under `runtime/imports/` with the running daemon without submitting anything. A `pending` batch is still unconfirmed. A `committed_pending` batch has a matching durable receipt that the next import can recover. A `synchronized` position agrees with the saved progress. For a file series, the report includes the active segment or the next segment and its previous offset. A locally staged first segment can report `not_registered` before the source is created.

Use `write_ready` to check the daemon's write lifecycle, source support and whether the partition is open. The command reports mismatched progress without changing it. If the importer is using that progress directory, inspection reports it as busy.
