import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import type { CsvReview } from "./csv-import-review.ts";
import type { CsvColumnChoice, CsvProfile } from "./csv-import-wizard.ts";
import { buildCsvSchema, csvReportMeasures, firstCsvReport, readCsvProfile, suggestedCsvColumns } from "./csv-import-wizard.ts";
import { downloadJson } from "./download-json.ts";
import { downloadDraftBlob, sqlDraftBlob } from "./sql-draft-file.ts";

const exampleCsv = "sku,category,quantity\r\n0012,A,4\r\n0013,A,7\r\n0014,null,3\r\n";
const profileCommand = "rowvane-daemon profile-csv-snapshot --input ./inventory.csv --table-name inventory --primary-key sku --key-issues yes > inventory.profile.json";
const prepareCommand = "rowvane-daemon prepare-csv-snapshot --schema ./inventory.schema.json --input ./inventory.csv --batch-rows 200 --output ./inventory.plan.json";
const reviewCommand = "rowvane-daemon review-csv-snapshot --plan ./inventory.plan.json --input ./inventory.csv --bind-plan yes > inventory.review.json";

export function useCsvImportWizard(review?: CsvReview) {
  const [profile, setProfile] = useState<CsvProfile>();
  const [key, setKey] = useState("");
  const [columns, setColumns] = useState<CsvColumnChoice[]>([]);
  const [reading, setReading] = useState(false);
  const [error, setError] = useState("");
  const generation = useRef(0);

  function reset() {
    generation.current += 1;
    setProfile(undefined);
    setKey("");
    setColumns([]);
    setReading(false);
    setError("");
  }

  async function openProfile(event: ChangeEvent<HTMLInputElement>) {
    const file = event.currentTarget.files?.item(0);
    event.currentTarget.value = "";
    if (!file) return;
    reset();
    const request = generation.current;
    setReading(true);
    try {
      const result = await readCsvProfile(file);
      if (generation.current === request) {
        setProfile(result);
        setKey(result.primary_key.column);
        setColumns(suggestedCsvColumns(result));
      }
    } catch (problem) {
      if (generation.current === request) setError(problem instanceof Error ? problem.message : "Could not read the CSV profile.");
    } finally {
      if (generation.current === request) setReading(false);
    }
  }

  function editColumn(index: number, choice: Partial<CsvColumnChoice>) {
    setColumns((current) => current.map((column, position) => position === index ? { ...column, ...choice } : column));
  }

  let schema: ReturnType<typeof buildCsvSchema> | undefined;
  let issue = "";
  if (profile) {
    try {
      schema = buildCsvSchema(profile, key, columns);
    } catch (problem) {
      issue = problem instanceof Error ? problem.message : "Check the schema choices.";
    }
  }

  const matchesReview = !reading && !error && (!profile || Boolean(schema && review &&
    profile.total_rows === review.total_rows && schema.name === review.table_name &&
    schema.primary_key === review.primary_key && schema.columns.length === review.columns.length &&
    schema.columns.every((column, index) => {
      const reviewed = review.columns[index];
      return reviewed?.name === column.name && reviewed.type === column.type && reviewed.nullable === column.nullable;
    })));
  return { profile, key, setKey, columns, reading, error, reset, openProfile, editColumn, schema, issue, matchesReview };
}

export function CsvImportWizard({ wizard }: { wizard: ReturnType<typeof useCsvImportWizard> }) {
  const { profile, key, setKey, columns, reading, error, reset, openProfile, editColumn, schema, issue } = wizard;
  const picker = useRef<HTMLInputElement>(null);
  return <details>
    <summary>Prepare a CSV import</summary>
    <p>Export your spreadsheet as UTF-8 CSV with column names in the first row. Give each row a unique identifier, such as an inventory SKU.</p>
    <button type="button" onClick={() => downloadDraftBlob(new Blob([exampleCsv], { type: "text/csv" }), "inventory.csv")}>Download example CSV</button>
    <h3>1. Profile your spreadsheet</h3>
    <p>Run this command in a terminal. Substitute your CSV filename, table name and key column. Use <code>./rowvane-daemon</code> if you are running the binary from the downloaded bundle.</p>
    <pre>{profileCommand}</pre>
    <p>The native profiler reads the original file and counts rows and key problems. It can locate the first 20 affected records. Open the generated JSON here to review the column names, counts and issue locations. It stays in your browser. If an older daemon does not recognize <code>--key-issues yes</code>, omit that option.</p>
    <div className="editor-actions">
      <label htmlFor="csv-profile-file">CSV profile file</label>
      <input id="csv-profile-file" ref={picker} type="file" accept=".json,application/json" onChange={(event) => void openProfile(event)} />
      {(profile || reading || error) && <button type="button" onClick={() => { reset(); picker.current?.focus(); }}>Clear CSV profile</button>}
    </div>
    {reading && <p role="status">Reading profile…</p>}
    {error && <p role="alert" className="error">{error}</p>}
    {profile && <section aria-label="CSV schema choices">
      <h3>2. Choose the key and column types</h3>
      <p>Table <bdi>{profile.table_name}</bdi> · {profile.total_rows} rows.</p>
      <label className="typed-field">Primary key column
        <select aria-label="Primary key column" value={key} onChange={(event) => setKey(event.currentTarget.value)}>
          {profile.columns.map((column) => <option value={column.name} key={column.name}>{column.name}</option>)}
        </select>
      </label>
      <p>Profiled key <bdi>{profile.primary_key.column}</bdi> · {profile.primary_key.null_rows} NULL, {profile.primary_key.empty_rows} empty, {profile.primary_key.duplicate_rows} duplicate rows.</p>
      {"key_issues" in profile && profile.key_issues.length > 0 && <>
        <p>Correct the key at each listed record in the original CSV and profile the file again. Line numbers include the header and physical lines inside quoted fields. Byte offsets start at zero.</p>
        <div className="table-scroll" role="region" aria-label="Key issue locations" tabIndex={0}>
          <table>
            <caption>{profile.key_issues_truncated ? "First 20 key issue locations" : "Key issue locations"}</caption>
            <thead><tr><th scope="col">Problem</th><th scope="col">Line</th><th scope="col">Byte offset</th><th scope="col">First occurrence</th></tr></thead>
            <tbody>{profile.key_issues.map((entry) => <tr key={entry.byte_offset}>
              <th scope="row">{{ null: "NULL key", empty: "Empty key", duplicate: "Repeated key", empty_duplicate: "Empty and repeated key" }[entry.kind]}</th>
              <td>{entry.line}</td><td>{entry.byte_offset}</td>
              <td>{"first_occurrence" in entry ? `Line ${entry.first_occurrence.line}, byte ${entry.first_occurrence.byte_offset}` : "—"}</td>
            </tr>)}</tbody>
          </table>
        </div>
        {profile.key_issues_truncated && <p>More affected records remain. Repair the listed records and profile again to locate additional issues.</p>}
      </>}
      <p>Choose text for identifiers with leading zeros. Decimal types use <code>decimal(precision,scale)</code>, for example <code>decimal(18,2)</code>. Unquoted <code>null</code> in the CSV denotes a missing value.</p>
      <datalist id="csv-profile-types">
        {["text", "int64", "bool", "timestamp_utc", "decimal(18,2)"].map((type) => <option value={type} key={type} />)}
      </datalist>
      <div className="table-scroll" role="region" aria-label="Editable CSV schema" tabIndex={0}>
        <table>
          <caption>Column suggestions and schema</caption>
          <thead><tr><th scope="col">Column</th><th scope="col">Suggested</th><th scope="col">Type</th><th scope="col">NULLs / empty</th><th scope="col">Allow NULL</th></tr></thead>
          <tbody>{profile.columns.map((original, index) => <tr key={original.name}>
            <th scope="row"><bdi>{original.name}</bdi></th>
            <td>{original.suggested_type}</td>
            <td><input aria-label={`Type for ${original.name}`} value={columns[index]?.type ?? original.suggested_type} list="csv-profile-types" onChange={(event) => editColumn(index, { type: event.currentTarget.value })} /></td>
            <td>{original.null_rows} / {original.empty_rows}</td>
            <td><input aria-label={`Allow NULL for ${original.name}`} type="checkbox" checked={columns[index]?.nullable ?? original.nullable}
              disabled={original.name === profile.primary_key.column} onChange={(event) => editColumn(index, { nullable: event.currentTarget.checked })} /></td>
          </tr>)}</tbody>
        </table>
      </div>
      {issue && <p role="status" className="error">{issue}</p>}
      <button type="button" disabled={!schema} onClick={() => schema && downloadJson("inventory.schema.json", schema)}>Download schema</button>
      <h3>3. Prepare the exact file</h3>
      <p>The profile is a type suggestion. Preparing a snapshot checks the full original CSV using your schema and binds the plan to the file's SHA-256 fingerprint. Save the downloaded schema beside the CSV, adjusting the paths below to match.</p>
      <pre>{prepareCommand}</pre>
      <p>Check the plan against the original CSV and produce a bound review.</p>
      <pre>{reviewCommand}</pre>
      <p>Open the review below, then verify your original CSV and prepared plan.</p>
    </section>}
  </details>;
}

export function CheckedCsvImport({ review }: { review: CsvReview }) {
  const [group, setGroup] = useState("");
  const [measure, setMeasure] = useState("");
  const sql = firstCsvReport(review, group, measure);
  return <>
    <details>
      <summary>Run your checked import</summary>
      <p>The selected files match the review. Run the following commands against your running workspace. Adjust the paths and stop if any command reports an error.</p>
      <ol>
        <li>Check the catalog before creating the table.<pre>rowvane-daemon check-catalog --runtime-dir ./runtime --plan ./inventory.plan.json</pre></li>
        <li>Apply the catalog to create the reviewed table.<pre>rowvane-daemon apply-catalog --runtime-dir ./runtime --plan ./inventory.plan.json</pre></li>
        <li>Check the original CSV and destination before loading records.<pre>rowvane-daemon check-import --runtime-dir ./runtime --plan ./inventory.plan.json --input ./inventory.csv</pre></li>
        <li>Start the import after the checks succeed.<pre>rowvane-daemon ingest-live-file --runtime-dir ./runtime --plan ./inventory.plan.json --input ./inventory.csv</pre></li>
      </ol>
      <p>Keep the plan and CSV together. If the import stops, open the recovery tools below before deciding whether to retry.</p>
    </details>
    <details>
      <summary>Draft your first report</summary>
      <p>Choose a row count or a total for a numeric column. This draft uses the reviewed table and is ready for validation after you complete the import.</p>
      <label className="typed-field">Group rows by
        <select aria-label="Group rows by" value={group} onChange={(event) => setGroup(event.currentTarget.value)}>
          <option value="">Overall total</option>
          {review.columns.map((column) => <option value={column.name} key={column.name}>{column.name}</option>)}
        </select>
      </label>
      <label className="typed-field">Measure
        <select aria-label="Measure" value={measure} onChange={(event) => setMeasure(event.currentTarget.value)}>
          <option value="">Count rows</option>
          {csvReportMeasures(review).map((column) => <option value={column.name} key={column.name}>Sum {column.name}</option>)}
        </select>
      </label>
      {sql ? <pre>{sql}</pre> : <p role="status">Choose a smaller report to fit the SQL draft limit.</p>}
      <button type="button" disabled={!sql} onClick={() => sql && downloadDraftBlob(sqlDraftBlob(sql), "rowvane-first-report.sql")}>Download SQL draft</button>
      <p>After the import finishes, select Refresh in Workspace. To save a report, enable writes in this tab if needed. Go to Query editor, choose Open SQL draft and select the downloaded file.</p>
      <p>Enter a view name and select Validate SQL. Use Preview rows when available, then Build view from loaded data to keep the result updated as data changes.</p>
    </details>
  </>;
}
