# Getting started with RowVane

RowVane keeps the result of an SQL query current as your application changes the rows behind it. A **table** holds source rows. A **view** is the saved query and its current result. A **batch** groups changes that succeed together. A **commit** marks the state after a batch or a catalog change.

## Build and start the sample

Install Rustup and Node 24.23 or later to build from source. The repository pins the Rust toolchain. The browser walkthrough was tested on Apple Silicon macOS. If you have a native offline archive, use the extracted `rowvane-daemon` and `console/` in the startup commands. For ARM64 Linux, put the sample workspace on the qualified ext4 configuration. [macOS offline installation](operate.md#install-offline-on-apple-silicon-macos) · [ARM64 Linux offline installation](operate.md#install-offline-on-arm64-linux)

From the repository root, build the daemon and console.

```sh
scripts/dev cargo build --locked -p rowvane-daemon
scripts/dev npm --prefix console ci
scripts/dev npm --prefix console run build
```

Create an isolated workspace and start the daemon. Run these commands in the same shell so `sample_dir` is available for the rest of the walkthrough.

```sh
mkdir -p .tools
sample_parent=$(mktemp -d "$PWD/.tools/revenue.XXXXXX")
sample_dir="$sample_parent/workspace"
target/debug/rowvane-daemon init-workspace --workspace-dir "$sample_dir" \
  --sample revenue --console-dir console/dist
target/debug/rowvane-daemon serve --config "$sample_dir/config.json"
```

Open the address printed by the daemon. In a local editor, open `runtime/session.json` inside the sample directory and paste its `bearer_token` into **Session capability**. The capability is private and changes each time the daemon starts.

Start on **Overview** to see the engine state, the tables and reports available, and a suggested next action. Use **Workspace** to inspect tables, create reports or submit batches, and **Sources** to check the progress of an incoming feed. The **On this page** links in longer screens take you directly to the relevant tool. **Trace**, **Recovery lab**, and **Evidence** help you inspect changes and verify results.

## Find an answer in Help

Choose **Help** in the console. Select a popular topic, ask a question about your task, or browse common questions. Help finds the closest included answers on this device and links to the corresponding tool or guide. You can ask about a spreadsheet, a hosted PostgreSQL feed, a waiting report, or a restore.

For an optional OpenAI match, save a question in `question.txt`. Review the request with the included Python helper.

```sh
python3 -B examples/ask_rowvane.py --question-file ./question.txt \
  --model "$OPENAI_MODEL" --show-request
```

Load `OPENAI_API_KEY` into the helper's environment and replace `--show-request` with `--send > help-match.json` if you want OpenAI to choose a topic. The request uses your question and the public list of help topics. Open the result under **Help** → **Open an AI help match**. The console displays the maintained answer for that topic. Keep credentials and real data out of the question file.

## Start a workspace for your app

Use the built or installed daemon to create a new workspace. The command creates the engine, runtime and a reusable configuration. Add `--gateway yes` for browser delivery and `--console-dir` with the path to your built console when you want the browser workspace.

```sh
rowvane-daemon init-workspace --workspace-dir ./orders
rowvane-daemon doctor --config ./orders/config.json
rowvane-daemon serve --config ./orders/config.json
```

Choose a new directory in a parent controlled by your account or a sticky temporary directory such as `/tmp`. On qualified ARM64 Linux use a writable ext4 location. You can pass the configuration to `serve` from a different working directory, including after moving a stopped workspace. When the daemon starts it prints a loopback address and writes the session in `orders/runtime`. Use that runtime directory in your integration commands. [Connect to a running daemon](integrate.md#connect-to-a-running-daemon)

To create a fresh workspace with an existing catalog, pass a portable `export-catalog` file as `--catalog-manifest catalog.json`. RowVane installs all table, source and view definitions before publishing the directory. The workspace has its own identity, empty tables and new source positions. [Copy a catalog to a fresh workspace](integrate.md#copy-a-catalog-to-a-fresh-workspace)

Once your tables are in place, your app can turn JSON records with field names into a checked batch for the native writer. [Prepare changes from named rows](integrate.md#prepare-changes-from-named-rows)

## Correct an order

Open **Overview** for the next step in the sample. It takes you to the existing query or batch controls and shows the Retail total when it can verify the sample result at the current commit. In an empty workspace of your own, Overview takes you to table creation.

1. Open **Workspace** and select **Enable writes in this tab**.
2. Select **Use revenue query**, then **Validate SQL** and **Register view**. This query joins orders to customers and groups revenue by the customer's current segment.
3. Under **Revenue sample batch**, choose **S0. Load sample rows**, then **Preview sample batch** and **Submit batch**.
4. Choose **S1. Correct order 102**, then preview and submit it.

The Retail total moves from **20,000** to **21,500** cents. Business stays at **20,000** cents. The correction changes one order. The result shows the new published commit and the view generation.

To inspect a fixed result while newer writes arrive, choose **Open paged snapshot**. **Prepare export** offers result rows and a completion manifest for that same cut. Download both, then close the snapshot to release it.

Use **Compare with current** while a result is pinned to see added rows, removed rows and changes in multiplicity. The two results must use the same view generation. The console compares up to 1,000 distinct rows and 4 MiB per snapshot, and keeps the original page open. Choose **Prepare comparison CSV**, then **Download comparison CSV** to save those changes with the exact before and after counts. The file name includes both commits and the view generation. An encrypted workspace asks for separate permission to create the plaintext file.

If the first output column is INT64 or TEXT, open **Find rows in pinned snapshot** and enter an exact value. The console shows up to 20 matching distinct tuples with their multiplicities at the pinned commit, including matches outside the current page. Paging and export continue from the original snapshot.

To find the largest or smallest values across a whole paged report, prepare its verified export and open **Inspect highest or lowest rows**. Pick a typed output column and direction. The console scans the complete verified file locally and shows up to 20 distinct tuples, their multiplicities, and counts of skipped NULL values. Ties follow engine order and the inspection stays at the exported commit while newer writes arrive.

For a long report with a unique leading UTC timestamp and one observation per timestamp, open **Inspect a time series overview** after preparing the export. Pick a numeric column. The plot includes the first and last observations and exact minima and maxima across up to 23 time buckets, retaining at most 48 original rows. Inspect a point to see its exact timestamp and value at the pinned commit.

After a complete key lookup, choose **Compare this key with current** to see added and removed tuples for that value at the current commit. Both lookups must fit the row and byte limits and belong to the same report generation. The comparison leaves the original pinned page and prepared export available.

For a report with one row per record, put its non-null INT64 or TEXT key first in the query. After pinning the result, select **Match rows by** the key and then **Compare with current**. A correction to an existing key appears once, with its before and current values. Both results must have exactly one row per key. Clear the checkbox to compare whole rows again, or use the [keyed CLI comparison](operate.md#compare-records-by-key) for saved result pairs.

Use **Show changes** to focus on added, removed, or updated records. The totals still describe the full comparison. The CSV contains the selected changes and its name includes the filter.

## Create your own table

In **Workspace**, enable writes and open **Create a table**. Give the table a name, add its columns, and select a non-null INT64 or TEXT column as the primary key. For a name that includes spaces or uppercase letters, use double quotes around that name in SQL.

After creating the table, use the **Query editor** to validate and register a `SELECT`. Use the **Batch composer** to insert rows and correct them. If the table request loses its reply, keep the tab open and choose **Retry exact table creation** or **Check catalog**.

For a loaded table, validate your SQL and choose **Build view from loaded data**, or select an existing view and choose **Replace**. If the reply is lost, keep this tab open and reconnect to the original workspace. Choose **Retry exact view operation** to recover its receipt. If the change committed and the catalog could not refresh, choose **Refresh committed view**. Reloading or closing the tab clears the pending request.

If your data starts in a spreadsheet, choose **Import a CSV** in an empty Workspace, or open **Review a CSV import plan** → **Prepare a CSV import**. Follow the steps to profile the file, choose the data types, check the key, and prepare the exact import. After checking the prepared plan and CSV, use **Draft your first report** to start a count or sum report. Check the live destination and open the draft directly in Query editor. You decide whether to replace any SQL already there. [CSV import guide](integrate.md#load-an-initial-snapshot-csv)

If your source exports named JSON records as `.jsonl` or `.jsonl.gz`, convert them with the same reviewed snapshot schema before running the CSV import steps. [JSON Lines import guide](integrate.md#load-a-json-lines-snapshot)

Before submitting a batch in Workspace, select a report and turn on **Preview changed report rows**. **Check batch** shows the exact total additions and removals and up to 20 typed changed tuples. Use this to check a correction against your expected report result before writing it.

## Inspect loaded source rows

Open **Source tables** in **Workspace** and choose a table. Open **Table schema** to find the columns and primary key. **Read first rows** shows up to 20 rows in primary-key order and gives the total row count. Choose **Next rows** to continue at the displayed commit. When a newer commit arrives, choose **Start over** to browse from the current first page.

Open **Report dependencies** and select **Read dependencies** to see which saved reports read the table and whether an ordered source owns its writes. Check these links before changing a table or replacing a report. [Check dependencies from the CLI](integrate.md#check-table-and-report-dependencies)

Use **Find row** to look up an exact key. Use **Browse after key** to go directly to the rows following that key, even if the table has no matching row. For example, enter `1000` to start at the first inventory item with an ID greater than `1000`.

Enter INT64 keys as whole numbers. Plain TEXT input preserves spaces and uses LF line breaks. For a key with carriage returns or other escaped characters, select **Enter a JSON string** and paste its quoted representation from the result. Leave plain TEXT input empty to find an empty key.

After a correction, read the row again to check the new commit. If the cut changed while you were requesting rows, use **Refresh** before trying again. Disk-backed tables show the schema and row count. Encrypted workspaces decrypt requested rows for the current tab. [Source table API](integrate.md#inspect-a-source-table)

To check what a versioned source accepted for a key, open that source under **Sources** and choose **Inspect a source key**. **Check key** shows whether the key is unseen, live, deleted, or retired by window retention. The accepted revision can explain why a late update left a row unchanged. [Inspect a source revision from your integration](integrate.md#inspect-a-source-key)

The expanded versioned source also shows how many revision keys are retained and how many new keys it can still accept. Deleted and window-retired keys count toward this limit.

## Draft a report from a table

In the **Query editor**, open **Draft a report** and choose a table. Show selected columns, count rows or distinct values, or calculate a sum, average, minimum or maximum. For one result per category, choose a column under **Group by**. In a row report, **Show each combination once** keeps one result for each combination of the selected column values.

If you are unsure what a business metric should count, open **Evidence** → **Report rehearsal** → **Try the metric decision example**. The two SQL interpretations use the same synthetic shipment history and show different native results. Choose the rule that matches your intended report or reject both, then review the SQL draft in Workspace. Download a metric regression to keep that choice and check later SQL changes against it. [Run a saved metric regression](integrate.md#compare-an-ambiguous-metric)

Choose **Add filter** to keep rows that match a condition. Select the column, condition and value. When you add several filters, a row must match them all. Use **Is NULL** or **Is not NULL** to check a missing value. Enter integer values as whole numbers, including the sign when needed. Line breaks in the text field use LF.

To count events by time, choose **Count rows per time window**. The table needs a registered source and a required UTC timestamp column. Enter the width, allowed lateness and retention in whole seconds. For example, width `60`, lateness `5` and retention `3600` count events by UTC minute. The source watermark closes each minute to corrections five seconds after its end and removes it from the report an hour after its end. [Advance a source watermark](integrate.md#advance-a-source-watermark)

Choose **Sum a column per time window** to total a numeric measure such as revenue. Both window builders offer an optional **Group by** column for one breakdown per interval, such as region. A decimal measure needs fixed-decimal support in the connected daemon.

Choose **Use SQL draft** to put the query in the editor. Give the view a name and select **Validate SQL** to see its output names, types and NULL rules at the checked commit. Register the view on empty tables or build it over loaded data.

Choose **Preview rows** to check an unsaved filter, join or aggregate against loaded in-memory tables. The preview shows up to 20 distinct rows, their multiplicities and the checked commit. You can preview with writes disabled. After changing the SQL or refreshing to a new commit, run the preview again. Large queries can still be validated even when they exceed the preview limits. [Preview a draft from your integration](integrate.md#preview-an-unsaved-query)

Use **Open SQL draft** to load a UTF-8 SQL file up to 32 KiB, or **Load selected view SQL** to edit an existing report. Validate the draft against your current workspace before saving a view. **Download SQL draft** saves the editor text as a SQL file for editing later or [preparing a native build request](integrate.md#build-or-replace-a-report-on-loaded-tables).

If someone replaces the selected report while you edit its loaded SQL, reload the newer definition before replacing it. An encrypted workspace asks for consent before creating a plaintext draft download.

### Join two tables

Choose **Join two tables** in the report calculation. Select two different tables and matching columns of the same type. For example, join an orders customer ID to the customers table ID.

Before summing sales or quantities across a join, use **Relationship completeness** in Workspace. Select orders as the Fact table and customers as the Dimension table, then choose **Check join multiplication**. If several customer rows match one order, the counts show how many extra order copies would enter the join. This also shows unmatched facts and expected inner and left join row counts before filters and grouping.

- Choose **Only matching rows** to see orders that have a matching customer.
- Choose **All left-table rows** to keep all orders when orders is the left table. An unmatched order has NULL in the columns from customers.

Choose the columns to show, or select **Count joined rows** and optionally group by a column from either table. For a monetary or quantity report, choose **Sum a left-table column**, select the amount, and optionally group by a label from either table. Use **Check selected join** to see whether repeated matches could multiply the total and whether unmatched rows will be excluded or kept. The check uses the selected keys before filters. Each match contributes a row. When two selected columns share a name, the draft gives them distinct names so you can tell the results apart.

Filters apply to the joined rows. To find orders with no matching customer, keep all left-table rows and add an **Is NULL** filter on the right table's non-null customer ID.

To advance a partition watermark, enable the browser writer in **Workspace**, then open **Sources** and choose **Advance a watermark**. Choose the source and partition, check the displayed data offset, and enter the new time in UTC microseconds or as a UTC date such as `2026-01-01T12:00:00.000001Z`. Check the exact converted value before submitting. The same date entry works for rolling clocks and report watermark or rolling-time requirements. The effective watermark advances as the open partitions advance. If the reply is lost, keep the tab open, reconnect if needed, and choose **Retry exact watermark request**.

## See what changed

Choose **Follow updates** in Workspace to refresh the selected report as new commits arrive. This is active for the current view while Workspace is open. A paged snapshot and its downloads keep their pinned commit. If the trace loses its position, open **Trace** and choose **Restart trace at current commit** before following again.

When the complete report exceeds the snapshot limit, supported daemons provide a **Live report summary** in Workspace. It shows the exact distinct row count and total multiplicity at the checked commit, along with the first ten distinct rows in engine order when the preview fits its byte limit. Choose **Follow live summary** to update it as commits arrive. A paged snapshot remains available for inspecting more rows and preparing a complete export.

In a complete Workspace result, select a column header to sort ascending. Select it again for descending order, or a third time for the original order. The selected sort applies as new results arrive. Paged snapshots and their exports use the original order.

### Chart a saved report

Open **Chart result** under the selected view. For the revenue report, choose the customer category as the dimension and the revenue total as the metric. **Follow updates** refreshes the chart and table after a correction. Open a paged snapshot when you want the chart and table to keep the same commit while newer changes arrive. A pinned result can be charted when its first page contains the entire result.

Text and integer dimensions use category bars. A TIMESTAMP_UTC dimension plots points in elapsed time. Use **Inspect chart point** to read an exact value, including the UTC timestamp in microseconds. Charts require at most 48 rows, a multiplicity of one, and non-NULL dimensions and numeric values. The table remains available for every result.

Choose **Split by** when a report groups by two columns. For example, this query shows hourly revenue by region from a registered source table named `sales`. The window width and retention are in microseconds.

```sql
SELECT TUMBLE_START(seen_at, 3600000000, 0, 0, 86400000000) AS hour_start,
       region, SUM(amount) AS revenue
FROM sales
GROUP BY TUMBLE_START(seen_at, 3600000000, 0, 0, 86400000000), region;
```

Use `hour_start` as the dimension, `revenue` as the metric, and `region` under **Split by**. A split supports up to four text or integer series. Each dimension and series pair needs one row. Missing pairs leave empty space and the point selector can inspect values that share the same position.

With a complete snapshot pinned, use **Follow updates** or **Refresh** to read a newer result. Choose **Compare chart with current preview** to plot both commits already loaded in the tab on one scale. The chart matches the selected dimensions and series, shows the exact difference when both values exist, and marks added or removed values as missing on their other side. Both results must use the same report generation and fit within 48 distinct pairs and four series together. If the console reports that the pin expired, open a fresh snapshot to compare again.

Open **Trace** to follow the live commit list. Selecting a commit or pausing the display holds the visible timeline so you can inspect it. The engine can keep accepting writes. Resume the display to catch up.

The sample also has a recorded operator trace. Run this in a second terminal from the repository root and open the file under **Open recorded revenue trace**. Pick S1 to see the old contribution removed and the corrected one added.

```sh
target/debug/rowvane-daemon demo-trace --sample revenue > .tools/revenue-trace.json
```

Stop the sample daemon with `Ctrl+C`. Use a new sample directory to repeat the walkthrough from empty tables. To create your own tables and submit data from code, follow the [integration guide](integrate.md).
