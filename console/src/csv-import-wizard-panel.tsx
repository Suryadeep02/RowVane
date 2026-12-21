import { useEffect, useLayoutEffect, useRef, useState } from "react";
import type { ChangeEvent } from "react";
import { checkedCsvDestination, csvDestinationCurrent } from "./csv-import-review.ts";
import type { CsvReview, CsvDestination, CsvDraftOffer, CsvPlanBinding } from "./csv-import-review.ts";
import type { Cut, LocalClient } from "./client.ts";
import type { CsvColumnChoice, CsvProfile } from "./csv-import-wizard.ts";
import { buildCsvSchema, csvReportMeasures, firstCsvReport, readCsvProfile, suggestedCsvColumns } from "./csv-import-wizard.ts";
import { checkCsvDiagnosticFiles, readCsvDiagnostics } from "./csv-import-diagnostics.ts";
import type { CsvDiagnostics } from "./csv-import-diagnostics.ts";
import { checkCsvComparisonFiles, readCsvComparison } from "./csv-snapshot-comparison.ts";
import type { CsvComparison } from "./csv-snapshot-comparison.ts";
import { downloadJson } from "./download-json.ts";
import { downloadDraftBlob, sqlDraftBlob } from "./sql-draft-file.ts";

const exampleCsv = "sku,category,quantity\r\n0012,A,4\r\n0013,A,7\r\n0014,null,3\r\n";
const profileCommand = "rowvane-daemon profile-csv-snapshot --input ./inventory.csv --table-name inventory --primary-key sku --key-issues yes > inventory.profile.json";
const prepareCommand = "rowvane-daemon prepare-csv-snapshot --schema ./inventory.schema.json --input ./inventory.csv --batch-rows 200 --output ./inventory.plan.json";
const reviewCommand = "rowvane-daemon review-csv-snapshot --plan ./inventory.plan.json --input ./inventory.csv --bind-plan yes > inventory.review.json";
const diagnosticsCommand = "rowvane-daemon diagnose-csv-snapshot --schema ./inventory.schema.json --input ./inventory.csv > inventory.diagnostics.json";
const comparisonCommand = "rowvane-daemon compare-csv-snapshots --schema ./inventory.schema.json --before ./earlier.csv --after ./later.csv > inventory.comparison.json";

function CsvDiagnosticsPanel({ wizard }: { wizard: ReturnType<typeof useCsvImportWizard> }) {
  const [files, setFiles] = useState<{ report?: File; csv?: File; schema?: File }>({});
  const [verified, setVerified] = useState<{ report: CsvDiagnostics; profile?: CsvProfile }>();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const generation = useRef(0);
  const form = useRef<HTMLFormElement>(null);
  // Profiles have no CSV digest. A replacement needs a fresh check even if the schema still matches.
  const report = verified && (!wizard.profile || verified.profile === wizard.profile) && wizard.matchesDraft(verified.report)
    ? verified.report : undefined;

  function invalidate() {
    generation.current += 1;
    setVerified(undefined);
    setError("");
    setPending(false);
  }

  function choose(kind: keyof typeof files, event: ChangeEvent<HTMLInputElement>) {
    const selected = event.currentTarget.files?.item(0) ?? undefined;
    invalidate();
    setFiles((prior) => ({ ...prior, [kind]: selected }));
  }

  async function check() {
    if (!files.report || !files.csv || !files.schema) return;
    invalidate();
    const request = generation.current;
    setPending(true);
    try {
      const document = await readCsvDiagnostics(files.report);
      const matches = await checkCsvDiagnosticFiles(document, files.csv, files.schema);
      if (request !== generation.current) return;
      if (matches) setVerified({ report: document, profile: wizard.profile });
      else setError("The selected CSV or schema files do not match the diagnostic.");
    } catch (problem) {
      if (request === generation.current) setError(problem instanceof Error ? problem.message : "Could not verify the diagnosis.");
    } finally {
      if (request === generation.current) setPending(false);
    }
  }

  return <details>
    <summary>Diagnose cells against your chosen schema</summary>
    <section aria-label="CSV cell diagnostics">
      <p>If preparation fails because a cell does not fit your chosen type, run this read-only scan against the saved schema and original CSV. It counts incompatible cells and locates up to 20 without revealing their values.</p>
      <pre>{diagnosticsCommand}</pre>
      <form ref={form} onSubmit={(event) => { event.preventDefault(); void check(); }}>
        <div className="typed-field">
          <label htmlFor="csv-diagnostic-report">CSV diagnostic report</label>
          <input id="csv-diagnostic-report" type="file" accept=".json,application/json" onChange={(event) => choose("report", event)} />
          <label htmlFor="csv-diagnostic-csv">Diagnostic CSV to verify</label>
          <input id="csv-diagnostic-csv" type="file" accept=".csv,text/csv" onChange={(event) => choose("csv", event)} />
          <label htmlFor="csv-diagnostic-schema">Chosen schema to verify</label>
          <input id="csv-diagnostic-schema" type="file" accept=".json,application/json" onChange={(event) => choose("schema", event)} />
        </div>
        <div className="editor-actions">
          <button type="submit" disabled={pending || !files.report || !files.csv || !files.schema}>Verify diagnostic files</button>
          <button type="button" disabled={!files.report && !files.csv && !files.schema} onClick={() => {
            invalidate();
            setFiles({});
            form.current?.reset();
          }}>Clear diagnostics</button>
        </div>
      </form>
      {pending && <p role="status">Checking original file and schema fingerprints…</p>}
      {error && <p role="alert" className="error">{error}</p>}
      {verified && !report && !wizard.reading && <p role="status">Verify diagnostic files that match the current CSV profile and schema choices. Clear the profile to check a saved schema separately.</p>}
      {report && <>
        <p role="status">Both files match the diagnostic for <bdi>{report.table_name}</bdi>. {report.invalid_cells} invalid cells in {report.invalid_rows} of {report.total_rows} data records.</p>
        {report.invalid_cells === "0" ? <p>All scanned cells are compatible with the selected types. Prepare the snapshot plan to check key uniqueness and transaction limits.</p> : <>
          <p>Use the physical starting line and byte offset to locate each record in your original CSV. Lines are one-based and include the header and multiline fields. Byte offsets are zero-based. Correct the cells or revise the schema, then run the scan again.</p>
          <div className="table-scroll" role="region" aria-label="Affected columns" tabIndex={0}>
            <table>
              <caption>Affected columns</caption>
              <thead><tr><th scope="col">Column</th><th scope="col">Type</th><th scope="col">Invalid cells</th></tr></thead>
              <tbody>{report.columns.filter((column) => column.invalid_cells !== "0").map((column) => <tr key={column.name}>
                <th scope="row"><bdi>{column.name}</bdi></th><td>{column.type}</td><td>{column.invalid_cells}</td>
              </tr>)}</tbody>
            </table>
          </div>
          <div className="table-scroll" role="region" aria-label="Invalid cell locations" tabIndex={0}>
            <table>
              <caption>{report.issues_truncated ? "First 20 invalid cell locations" : "Invalid cell locations"}</caption>
              <thead><tr><th scope="col">Column</th><th scope="col">Line</th><th scope="col">Byte offset</th><th scope="col">Problem</th></tr></thead>
              <tbody>{report.issues.map((entry) => <tr key={`${entry.line}:${entry.column}`}>
                <th scope="row"><bdi>{entry.column}</bdi></th><td>{entry.line}</td><td>{entry.byte_offset}</td>
                <td>{entry.kind === "null_not_allowed" ? "NULL not allowed" : entry.kind === "value_limit" ? "Value exceeds its type limit"
                  : `Invalid ${report.columns.find((column) => column.name === entry.column)?.type} value`}</td>
              </tr>)}</tbody>
            </table>
          </div>
          {report.issues_truncated && <p>More invalid cells remain. Correct the listed records and scan again to locate additional issues.</p>}
        </>}
      </>}
    </section>
  </details>;
}

function CsvComparisonFiles({ wizard }: { wizard: ReturnType<typeof useCsvImportWizard> }) {
  const [files, setFiles] = useState<{ report?: File; before?: File; after?: File; schema?: File }>({});
  const [report, setReport] = useState<CsvComparison>();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const generation = useRef(0);
  const form = useRef<HTMLFormElement>(null);
  useEffect(() => () => { generation.current += 1; }, []);

  function invalidate() {
    generation.current += 1;
    setReport(undefined);
    setError("");
    setPending(false);
  }

  function choose(kind: keyof typeof files, event: ChangeEvent<HTMLInputElement>) {
    const selected = event.currentTarget.files?.item(0) ?? undefined;
    invalidate();
    setFiles((prior) => ({ ...prior, [kind]: selected }));
  }

  const available = !wizard.reading && !wizard.error && (!wizard.profile || Boolean(wizard.schema));
  async function verify() {
    if (!available || !files.report || !files.before || !files.after || !files.schema) return;
    invalidate();
    const request = generation.current;
    setPending(true);
    try {
      const document = await readCsvComparison(files.report);
      const matches = await checkCsvComparisonFiles(document, files.before, files.after, files.schema);
      if (request !== generation.current) return;
      if (!matches) {
        setError("The selected CSV or schema files do not match the comparison.");
        return;
      }
      const draft = wizard.schema;
      if (wizard.profile && (!draft || draft.name !== document.table_name || draft.primary_key !== document.primary_key ||
        draft.columns.length !== document.columns.length || draft.columns.some((column, index) => {
          const checked = document.columns[index];
          return checked?.name !== column.name || checked.type !== column.type || checked.nullable !== column.nullable;
        }))) {
        setError("The reviewed schema differs from your current CSV schema choices.");
        return;
      }
      setReport(document);
    } catch (problem) {
      if (request === generation.current) setError(problem instanceof Error ? problem.message : "Could not verify the comparison.");
    } finally {
      if (request === generation.current) setPending(false);
    }
  }

  return <section aria-label="CSV snapshot comparison">
    <p>Choose two complete exports using the same reviewed schema. This read-only comparison is between the selected files. Absent keys are missing from the later CSV; a comparison never submits deletes to your workspace.</p>
    <pre>{comparisonCommand}</pre>
    <form ref={form} onSubmit={(event) => { event.preventDefault(); void verify(); }}>
      <div className="typed-field">
        <label htmlFor="csv-compare-report">CSV comparison report</label>
        <input id="csv-compare-report" type="file" accept=".json,application/json" onChange={(event) => choose("report", event)} />
        <label htmlFor="csv-compare-before">Earlier complete CSV</label>
        <input id="csv-compare-before" type="file" accept=".csv,text/csv" onChange={(event) => choose("before", event)} />
        <label htmlFor="csv-compare-after">Later complete CSV</label>
        <input id="csv-compare-after" type="file" accept=".csv,text/csv" onChange={(event) => choose("after", event)} />
        <label htmlFor="csv-compare-schema">Reviewed schema to verify</label>
        <input id="csv-compare-schema" type="file" accept=".json,application/json" onChange={(event) => choose("schema", event)} />
      </div>
      <div className="editor-actions">
        <button type="submit" disabled={!available || pending || !files.report || !files.before || !files.after || !files.schema}>Verify comparison files</button>
        <button type="button" disabled={!files.report && !files.before && !files.after && !files.schema} onClick={() => {
          invalidate();
          setFiles({});
          form.current?.reset();
        }}>Clear comparison</button>
      </div>
    </form>
    {!available && <p>Choose a valid CSV schema above or clear the current profile to review a saved schema separately.</p>}
    {pending && <p role="status">Checking both export fingerprints and the reviewed schema…</p>}
    {error && <p role="alert" className="error">{error}</p>}
    {report && <>
      <p role="status">All three files match the comparison for <bdi>{report.table_name}</bdi>. Record counts and sampled locations agree with the CSV structure.</p>
      <p>Native reported counts. Earlier rows: {report.before_rows} · Later rows: {report.after_rows} · Added: {report.added_rows} · Changed: {report.changed_rows} · Absent: {report.absent_rows} · Unchanged: {report.unchanged_rows}</p>
      <div className="table-scroll" role="region" aria-label="CSV comparison column counts" tabIndex={0}>
        <table>
          <caption>Changed values for keys in both exports</caption>
          <thead><tr><th scope="col">Column</th><th scope="col">Changed rows</th></tr></thead>
          <tbody>{report.columns.map((column) => <tr key={column.name}><th scope="row"><bdi>{column.name}</bdi></th>
            <td>{column.changed_rows}</td></tr>)}</tbody>
        </table>
      </div>
      {report.changes.length > 0 && <div className="table-scroll" role="region" aria-label="CSV comparison locations" tabIndex={0}>
        <table>
          <caption>{report.changes_truncated ? "First 20 change locations in typed key order" : "Change locations in typed key order"}</caption>
          <thead><tr><th scope="col">Change</th><th scope="col">Earlier CSV</th><th scope="col">Later CSV</th></tr></thead>
          <tbody>{report.changes.map((change) => <tr key={change.before ? `before:${change.before.byte_offset}` : `after:${change.after?.byte_offset}`}>
            <th scope="row">{{ added: "Added", absent: "Absent", changed: "Changed" }[change.kind]}</th>
            <td>{change.before ? `Line ${change.before.line}, byte ${change.before.byte_offset}` : "—"}</td>
            <td>{change.after ? `Line ${change.after.line}, byte ${change.after.byte_offset}` : "—"}</td>
          </tr>)}</tbody>
        </table>
      </div>}
      {report.changes_truncated && <p>The counts cover every record in both exports. Locations are limited to 20 changed keys.</p>}
    </>}
  </section>;
}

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

  function matchesDraft(document?: CsvReview | CsvDiagnostics) {
    return !reading && !error && (!profile || Boolean(schema && document &&
      profile.total_rows === document.total_rows && schema.name === document.table_name &&
      schema.primary_key === document.primary_key && schema.columns.length === document.columns.length &&
      schema.columns.every((column, index) => {
        const checked = document.columns[index];
        return checked?.name === column.name && checked.type === column.type && checked.nullable === column.nullable;
      })));
  }
  return { profile, profileRevision: generation.current, key, setKey, columns, reading, error, reset, openProfile, editColumn, schema, issue,
    matchesDraft, matchesReview: matchesDraft(review) };
}

export function CsvImportWizard({ wizard }: { wizard: ReturnType<typeof useCsvImportWizard> }) {
  const { profile, key, setKey, columns, reading, error, reset, openProfile, editColumn, schema, issue } = wizard;
  const picker = useRef<HTMLInputElement>(null);
  return <details id="workspace-csv-wizard">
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
    <CsvDiagnosticsPanel wizard={wizard} />
    <details>
      <summary>Compare recurring CSV exports</summary>
      <CsvComparisonFiles key={JSON.stringify([wizard.profileRevision, key, columns, reading])} wizard={wizard} />
    </details>
  </details>;
}

export type CsvDraftHandoff = { client: LocalClient; scope: Cut; open: (offer: CsvDraftOffer) => void; revoke: () => void };

export function CheckedCsvImport({ review, handoff, binding }: { review: CsvReview; handoff?: CsvDraftHandoff; binding?: CsvPlanBinding }) {
  const [group, setGroup] = useState("");
  const [measure, setMeasure] = useState("");
  const [destination, setDestination] = useState<CsvDestination>();
  const [checking, setChecking] = useState(false);
  const [problem, setProblem] = useState("");
  const active = useRef<AbortController | undefined>(undefined);
  const latest = useRef(handoff);
  latest.current = handoff;
  const sql = firstCsvReport(review, group, measure);
  const current = destination && handoff && csvDestinationCurrent(destination, handoff.scope) ? destination : undefined;

  useLayoutEffect(() => {
    handoff?.revoke();
    setDestination(undefined);
    setChecking(false);
    setProblem("");
    return () => {
      active.current?.abort();
      active.current = undefined;
    };
  }, [review, binding, handoff?.client, handoff?.scope.instance_id, handoff?.scope.run_id]);
  useLayoutEffect(() => {
    if (destination && !current) handoff?.revoke();
  }, [destination, current, handoff?.revoke]);

  async function checkDestination() {
    if (!handoff || !binding || active.current) return;
    handoff.revoke();
    const { client, scope } = handoff;
    const controller = new AbortController();
    active.current = controller;
    setDestination(undefined);
    setChecking(true);
    setProblem("");
    try {
      const [catalog, inventory] = await Promise.all([
        client.catalog(scope, controller.signal), client.sourceInventory(scope, controller.signal),
      ]);
      if (active.current !== controller) return;
      const checked = checkedCsvDestination(review, binding, scope, catalog, inventory);
      const currentHandoff = latest.current;
      if (!currentHandoff || currentHandoff.client !== client || !csvDestinationCurrent(checked, currentHandoff.scope)) {
        setProblem("The workspace moved during the destination check. Check again.");
        return;
      }
      setDestination(checked);
    } catch (error) {
      if (active.current === controller) {
        setProblem(error instanceof Error ? error.message : "Could not check the live destination.");
      }
    } finally {
      if (active.current === controller) {
        active.current = undefined;
        setChecking(false);
      }
    }
  }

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
        <select aria-label="Group rows by" value={group} onChange={(event) => { handoff?.revoke(); setGroup(event.currentTarget.value); }}>
          <option value="">Overall total</option>
          {review.columns.map((column) => <option value={column.name} key={column.name}>{column.name}</option>)}
        </select>
      </label>
      <label className="typed-field">Measure
        <select aria-label="Measure" value={measure} onChange={(event) => { handoff?.revoke(); setMeasure(event.currentTarget.value); }}>
          <option value="">Count rows</option>
          {csvReportMeasures(review).map((column) => <option value={column.name} key={column.name}>Sum {column.name}</option>)}
        </select>
      </label>
      {sql ? <pre>{sql}</pre> : <p role="status">Choose a smaller report to fit the SQL draft limit.</p>}
      <button type="button" disabled={!sql} onClick={() => sql && downloadDraftBlob(sqlDraftBlob(sql), "rowvane-first-report.sql")}>Download SQL draft</button>
      {handoff ? <section aria-label="CSV report destination">
        <button type="button" disabled={checking} onClick={() => void checkDestination()}>{checking ? "Checking destination…" : "Check live destination"}</button>
        {problem && <p role="alert" className="error">{problem}</p>}
        {destination && !current && <p role="status">The workspace advanced. Check the live destination again.</p>}
        {current && <p role="status">The reviewed table and source match at commit {current.cut.published_commit}. Source offset {current.source_offset}; planned batches {current.planned_offset}.
          {current.partition_ended && " The source partition has ended."} Use check-import with the original files to confirm completion before relying on a report.</p>}
        <button type="button" disabled={!sql || !current || checking} onClick={() => {
          if (sql && current) handoff.open({ destination: current, sql });
        }}>Open draft in Query editor</button>
      </section> : <p>After the import finishes, select Refresh in Workspace. Go to Query editor, choose Open SQL draft and select the downloaded file.</p>}
      <p>To save a report, enable writes in this tab if needed.</p>
      <p>Enter a view name and select Validate SQL. Use Preview rows when available, then Build view from loaded data to keep the result updated as data changes.</p>
    </details>
  </>;
}
