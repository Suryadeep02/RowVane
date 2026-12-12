import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import { CellValue } from "./cell-value.tsx";
import { readReportEvidence } from "./report-rehearsal.ts";
import type {
  RehearsalCase, RehearsalCheck, RehearsalReport, ReportChangeCase, ReportChangeReview, ReportEvidence,
  SourceDeliveryRehearsal,
} from "./report-rehearsal.ts";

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

function ColumnDescription({ column }: { column: RehearsalCase["columns"][number] | null }) {
  return column ? <>{column.name} <code>{column.type.toUpperCase()}</code>{!column.nullable && " NOT NULL"}</> : <span>Absent</span>;
}

function ColumnChanges({ changes }: { changes: ReportChangeCase["schema_changes"] }) {
  if (!changes.length) return null;
  return <div className="table-scroll" tabIndex={0} role="region" aria-label="Output column changes">
    <table>
      <caption>Output column changes</caption>
      <thead><tr><th scope="col">Position</th><th scope="col">Baseline</th><th scope="col">Candidate</th></tr></thead>
      <tbody>{changes.map(({ position, baseline, candidate }) => <tr key={position}>
        <th scope="row">{position}</th>
        <td><ColumnDescription column={baseline} /></td>
        <td><ColumnDescription column={candidate} /></td>
      </tr>)}</tbody>
    </table>
  </div>;
}

function ChangeResults({ report }: { report: ReportChangeReview }) {
  const labels = { matched: "Rows matched", different: "Rows differed", incompatible: "Output types or widths differ" };
  const reduced = report.minimization;
  return <>
    <p role="status">{report.outcome === "matched" ? "No row or column differences in the recorded cases." : "The two reports differed in the recorded cases."}</p>
    {reduced && <p>
      Checked {reduced.attempts} witness reductions. Kept {reduced.accepted} that preserved the exact row difference.
      {reduced.refused > 0 && ` ${reduced.refused} could not be evaluated.`}
      {!reduced.completed && " Reached the reduction limit."}
    </p>}
    {report.cases.map((entry) => <div key={entry.name}>
      <h3>{entry.name}</h3>
      <ColumnChanges changes={entry.schema_changes} />
      {entry.checks.map((check, index) => <details key={index} open={check.outcome === "different"}>
        <summary>{check.name} · Commit {check.commit} · {labels[check.outcome]}</summary>
        {check.outcome === "incompatible" && <p>Compare the column definitions to review this change.</p>}
        {check.outcome === "matched" && <p>Both reports returned the same tuples and multiplicities.</p>}
        {check.retry_after_restart === "receipt_and_both_results_matched" && <p>Retry after restart preserved both results and the receipt.</p>}
        <Rows label="Extra tuples or copies in baseline" columns={entry.baseline_columns} rows={check.baseline_only} />
        <Rows label="Extra tuples or copies in candidate" columns={entry.candidate_columns} rows={check.candidate_only} />
      </details>)}
    </div>)}
    <details><summary>Review identifiers</summary>
      <p className="result-instance">Baseline SQL SHA-256 <code>{report.baseline_sql_sha256}</code></p>
      <p className="result-instance">Candidate SQL SHA-256 <code>{report.candidate_sql_sha256}</code></p>
      <p className="result-instance">Schema SHA-256 <code>{report.schema_sha256}</code></p>
      <p className="result-instance">Suite SHA-256 <code>{report.suite_sha256}</code></p>
    </details>
  </>;
}

function SourceResults({ report }: { report: SourceDeliveryRehearsal }) {
  return <>
    <h3>Source delivery</h3>
    <p role="status">{report.outcome === "matched" ? "All recorded deliveries matched." : "A recorded delivery differed."}
      {" "}{report.expectations === "reviewed" ? "Expectations marked reviewed." : "Expectations marked unreviewed."}</p>
    <p>Source table <code>{report.source_table}</code> · {report.partitions} {report.partitions === 1 ? "partition" : "partitions"}</p>
    {report.steps.map((step) => {
      const outcomeChanged = step.expected_rejection !== step.rejection ||
        step.outcomes.some((outcome, index) => outcome !== step.expected_outcomes[index]);
      const failed = outcomeChanged || step.missing.length > 0 || step.unexpected.length > 0;
      return <details key={step.name} open={failed}>
        <summary>{step.name} · Offset {step.offset} · Commit {step.commit}{failed && " · Result differed"}</summary>
        <p>Partition {step.partition} retained offset {step.high_water}.</p>
        {step.rejection && <p>Rejected with <code>{step.rejection}</code>. The offset stayed available.</p>}
        {outcomeChanged && step.expected_rejection && <p>Expected <code>{step.expected_rejection}</code>.</p>}
        {outcomeChanged && step.expected_rejection && step.rejection === null && <p>The check accepted the proposed batch.</p>}
        {step.outcomes.length > 0 && <p>Event outcomes {step.outcomes.join(", ")}. Changed keys {step.changed_key_count}.</p>}
        {outcomeChanged && step.expected_outcomes.length > 0 && <p>Expected outcomes {step.expected_outcomes.join(", ")}.</p>}
        <ul aria-label="Retained revision markers">
          {step.key_states.map(({ revision, state }, index) => <li key={index}>
            Event {index + 1} key · {revision === null ? "Unseen" : `Revision ${revision} · ${state}`}
          </li>)}
        </ul>
        {step.retry_after_restart === "receipt_and_result_matched" && <p>Retry after restart preserved the receipt and report at the same commit.</p>}
        {step.delta.added.length + step.delta.removed.length === 0 && <p>The report rows stayed the same.</p>}
        <Rows label="Missing from observed result" columns={report.columns} rows={step.missing} />
        <Rows label="Unexpected in observed result" columns={report.columns} rows={step.unexpected} />
        <Rows label="Added by this delivery" columns={report.columns} rows={step.delta.added} />
        <Rows label="Removed by this delivery" columns={report.columns} rows={step.delta.removed} />
      </details>;
    })}
    <details><summary>Source rehearsal identifiers</summary>
      <p className="result-instance">SQL SHA-256 <code>{report.sql_sha256}</code></p>
      <p className="result-instance">Schema SHA-256 <code>{report.schema_sha256}</code></p>
      <p className="result-instance">History SHA-256 <code>{report.history_sha256}</code></p>
    </details>
  </>;
}

function ReportResults({ report }: { report: ReportEvidence }) {
  switch (report.format) {
    case "rowvane-report-rehearsal-result-v1": return <Results report={report} />;
    case "rowvane-report-change-review-v1": return <ChangeResults report={report} />;
    case "rowvane-source-delivery-rehearsal-result-v1": return <SourceResults report={report} />;
  }
}

export function ReportRehearsalPanel() {
  const picker = useRef<HTMLInputElement>(null);
  const revision = useRef(0);
  const [report, setReport] = useState<ReportEvidence>();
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
      const result = await readReportEvidence(file);
      if (selected === revision.current) setReport(result);
    } catch (caught) {
      if (selected === revision.current) setError(caught instanceof Error ? caught.message : "Could not read report evidence.");
    } finally {
      if (selected === revision.current) setPending(false);
    }
  }

  return <section className="panel editor">
    <h2>Report rehearsal</h2>
    <p>Open report, source delivery, or report change evidence to inspect how synthetic events affected the results.</p>
    <label htmlFor="report-rehearsal">Open report evidence</label>
    <input id="report-rehearsal" ref={picker} type="file" accept=".json,application/json" onChange={(event) => void select(event)} />
    {pending && <p role="status">Reading report evidence…</p>}
    {error && <p className="error" role="alert">{error}</p>}
    {(report || pending || error) && <button type="button" onClick={() => { clear(); picker.current?.focus(); }}>Clear report evidence</button>}
    {report && <ReportResults report={report} />}
  </section>;
}
