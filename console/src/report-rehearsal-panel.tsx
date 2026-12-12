import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import { CellValue } from "./cell-value.tsx";
import { readReportRehearsal } from "./report-rehearsal.ts";
import type { RehearsalCase, RehearsalCheck, RehearsalReport } from "./report-rehearsal.ts";

function Rows({ label, columns, rows }: {
  label: string; columns: RehearsalCase["columns"]; rows: RehearsalCheck["missing"];
}) {
  if (rows.length === 0) return null;
  return <div className="table-scroll query-preview" tabIndex={0} role="region" aria-label={label}>
    <table>
      <caption>{label}</caption>
      <thead><tr>
        {columns.map((column, index) => <th key={index} scope="col">
          {column.name}<span>{column.type.toUpperCase()}</span>
        </th>)}
        <th scope="col">Multiplicity</th>
      </tr></thead>
      <tbody>{rows.map((row) => <tr key={JSON.stringify(row.values)}>
        {row.values.map((value, index) => <td key={index}><CellValue cell={{ type: columns[index]!.type, value }} /></td>)}
        <td className="numeric">{row.multiplicity}</td>
      </tr>)}</tbody>
    </table>
  </div>;
}

function CaseCheck({ check, columns }: { check: RehearsalCheck; columns: RehearsalCase["columns"] }) {
  const differed = !!(check.missing.length || check.unexpected.length);
  const fresh = check.fresh_calculation === "matched"
    ? "Fresh calculation matched."
    : check.fresh_calculation === "result_above_preview_limit"
      ? "Result exceeded the fresh calculation preview limit."
      : "Fresh calculation was unavailable.";
  return <details open={differed}>
    <summary>{check.name} · Commit {check.commit} · {differed ? "Result differed" : "Matched"}</summary>
    <p>{fresh}{check.retry_after_restart === "receipt_and_result_matched"
      && " Retry after restart returned the same receipt and result."}</p>
    <Rows label="Missing from observed result" columns={columns} rows={check.missing} />
    <Rows label="Unexpected in observed result" columns={columns} rows={check.unexpected} />
    {check.delta && <>
      {check.delta.added.length + check.delta.removed.length === 0 && <p>The report rows stayed the same.</p>}
      <Rows label="Added by this change" columns={columns} rows={check.delta.added} />
      <Rows label="Removed by this change" columns={columns} rows={check.delta.removed} />
    </>}
  </details>;
}

function Results({ report }: { report: RehearsalReport }) {
  const failures = report.cases.filter(({ outcome }) => outcome === "counterexample").length;
  return <>
    <p role="status">{failures === 0 ? "All recorded cases matched." : `${failures} of ${report.cases.length} cases had a different result.`}
      {" "}{report.expectations === "reviewed" ? "Expectations marked reviewed." : "Expectations marked unreviewed."}</p>
    {report.cases.map((entry) => <div key={entry.name}>
      <h3>{entry.name}</h3>
      {entry.checks.map((check, index) => <CaseCheck key={index} check={check} columns={entry.columns} />)}
    </div>)}
    <details><summary>Rehearsal identifiers</summary>
      <p className="result-instance">SQL SHA-256 <code>{report.sql_sha256}</code></p>
      <p className="result-instance">Schema SHA-256 <code>{report.schema_sha256}</code></p>
      <p className="result-instance">Suite SHA-256 <code>{report.suite_sha256}</code></p>
    </details>
  </>;
}

export function ReportRehearsalPanel() {
  const picker = useRef<HTMLInputElement>(null);
  const revision = useRef(0);
  const [report, setReport] = useState<RehearsalReport>();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");

  function clear() {
    revision.current += 1;
    setReport(undefined);
    setPending(false);
    setError("");
  }

  async function select(event: ChangeEvent<HTMLInputElement>) {
    const input = event.currentTarget;
    const file = input.files?.item(0);
    input.value = "";
    if (!file) return;
    clear();
    const selected = revision.current;
    setPending(true);
    try {
      const result = await readReportRehearsal(file);
      if (selected === revision.current) setReport(result);
    } catch (caught) {
      if (selected === revision.current) setError(caught instanceof Error ? caught.message : "Could not read the rehearsal result.");
    } finally {
      if (selected === revision.current) setPending(false);
    }
  }

  return <section className="panel editor">
    <h2>Report rehearsal</h2>
    <p>Inspect a local result from <code>rehearse_report.py</code> to see which synthetic changes affected the report.</p>
    <label htmlFor="report-rehearsal">Open rehearsal result</label>
    <input id="report-rehearsal" ref={picker} type="file" accept=".json,application/json" onChange={(event) => void select(event)} />
    {pending && <p role="status">Reading the rehearsal result…</p>}
    {error && <p className="error" role="alert">{error}</p>}
    {(report || pending || error) && <button type="button" onClick={() => { clear(); picker.current?.focus(); }}>Clear rehearsal</button>}
    {report && <Results report={report} />}
  </section>;
}
