import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import { CellValue } from "./cell-value.tsx";
import sampleEvidence from "./event-time-example.json" with { type: "json" };
import metricExample from "./metric-decision-example.json" with { type: "json" };
import { metricRegressionBlob, parseEventTimeRehearsal, parseMetricDecision, readReportEvidence } from "./report-rehearsal.ts";
import { downloadDraftBlob, sqlDraftBlob } from "./sql-draft-file.ts";
import type {
  EventTimeRehearsal, MetricDecision, MetricInvariant, MetricReconciliation, RehearsalCase, RehearsalCheck, RehearsalReport, ReportChangeCase, ReportChangeReview, ReportEvidence,
  SourceDeliveryOrders, SourceDeliveryRehearsal, ThresholdRehearsal,
} from "./report-rehearsal.ts";

const timeExample = parseEventTimeRehearsal(sampleEvidence);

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
  const search = report.search;
  const searchLabels = {
    incomplete: "Search incomplete. Some variants could not be evaluated.",
    exhausted: "No difference found in the seed or the variants checked. Other inputs may differ.",
    witness: "The reports returned different rows or multiplicities.",
    schema_difference: "The report columns differ at the seed.",
  };
  return <>
    <p role="status">{search ? searchLabels[search.status] :
      report.outcome === "matched" ? "No row or column differences in the recorded cases." : "The two reports differed in the recorded cases."}</p>
    {search && <p>
      Checked {search.checked} of {search.attempts} attempted variants · {search.refused} refused · limit {search.limit}.
      {search.checked > 1 && " The details show the seed and the last evaluated variant."}
    </p>}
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
      {search && <p className="result-instance">Seed suite SHA-256 <code>{search.seed_suite_sha256}</code></p>}
      <p className="result-instance">{search ? "Observed history" : "Suite"} SHA-256 <code>{report.suite_sha256}</code></p>
      {reduced?.witness_sha256 && <p className="result-instance">Reduced witness SHA-256 <code>{reduced.witness_sha256}</code></p>}
    </details>
  </>;
}

function MetricDecisionResults({ report }: { report: MetricDecision }) {
  const [choice, setChoice] = useState<"first" | "second" | "reject">();
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const { case_index, step_count, first, second, commit } = report.observation;
  const history = report.proposal.history.cases[case_index]!;
  const change = step_count ? history.steps[step_count - 1]! : undefined;
  const observation = report.review.cases[case_index]!;
  const selected = choice === "first" || choice === "second" ? report.proposal.choices[choice] : undefined;
  const events = change?.mutations ?? history.seed;
  async function downloadRegression() {
    if ((choice !== "first" && choice !== "second") || saving) return;
    setSaving(true);
    setError("");
    try {
      downloadDraftBlob(await metricRegressionBlob(report, choice), "rowvane-metric-regression.json");
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : "Could not save the metric regression.");
    } finally {
      setSaving(false);
    }
  }
  return <section className="editor ai-report-draft" aria-labelledby="metric-decision-title">
    <h3 id="metric-decision-title" tabIndex={-1}>Which interpretation should the report use?</h3>
    <p>The same synthetic history produced different results for these two business rules. Review the change at commit {commit} before choosing SQL.</p>
    <div className="rehearsal-status">
      <p>{history.name}</p>
      <strong>{change?.name ?? "Seed"}</strong>
      {events.map((entry, index) => {
        const table = report.schema.tables.find((candidate) => candidate.name === entry.table)!;
        const columns = entry.op === "delete" ? table.columns.filter((column) => column.name === table.primary_key) : table.columns;
        return <div key={index} className="table-scroll" role="region" tabIndex={0} aria-label={`Synthetic ${entry.op} ${index + 1} of ${events.length}`}>
          <table>
            <caption>{entry.op} {table.name}</caption>
            <thead><tr>{columns.map((column) => <th key={column.name} scope="col">{column.name}</th>)}</tr></thead>
            <tbody><tr>{entry.values.map((value, column) => <td key={column}><CellValue cell={{ type: columns[column]!.type, value }} /></td>)}</tr></tbody>
          </table>
        </div>;
      })}
      <details><summary>Full synthetic history through this change</summary><pre>{JSON.stringify({ seed: history.seed, steps: history.steps.slice(0, step_count) }, null, 2)}</pre></details>
    </div>
    {(["first", "second"] as const).map((option) => {
      const interpretation = report.proposal.choices[option];
      const rows = option === "first" ? first : second;
      return <div key={option}>
        <h4>{interpretation.label}</h4>
        <p>{interpretation.rule}</p>
        {rows.length ? <Rows label={`Result for ${interpretation.label}`} columns={observation.baseline_columns} rows={rows} /> : <p>No result rows.</p>}
        <details><summary>Review SQL for {interpretation.label}</summary><pre>{interpretation.sql}</pre></details>
      </div>;
    })}
    <fieldset disabled={saving}>
      <legend>Choose a business rule</legend>
      {(["first", "second", "reject"] as const).map((option) => <label key={option}>
        <input type="radio" name="metric-interpretation" checked={choice === option} onChange={() => { setChoice(option); setError(""); }} />{" "}
        {option === "reject" ? "Neither interpretation" : `${option === "first" ? "First" : "Second"}: ${report.proposal.choices[option].label}`}
      </label>)}
    </fieldset>
    {choice && <p role="status">{choice === "reject" ? "Neither interpretation selected." : `Selected the ${choice} interpretation (${selected?.label}). Review the SQL before saving any report.`}</p>}
    <button type="button" disabled={!selected} onClick={() => {
      if (selected) downloadDraftBlob(sqlDraftBlob(selected.sql), "rowvane-metric-draft.sql");
    }}>Download selected SQL draft</button>
    <p>Open the downloaded SQL draft in the Query editor, validate it against your workspace, and decide whether to save the report.</p>
    <button type="button" disabled={!selected || saving} onClick={() => void downloadRegression()}>Download metric regression</button>
    <p>Keep this file private. It includes both SQL queries, both observed results, the synthetic proposal and your selected expectation. The CLI replays the native evidence before checking future SQL changes.</p>
    {error && <p role="alert">{error}</p>}
  </section>;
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

function DeliveryOrderResults({ report }: { report: SourceDeliveryOrders }) {
  const summary = {
    single_order: "Only one delivery order was possible.",
    converged: "The recorded orders reached the same final state.",
    divergent: "The recorded orders reached different final states.",
    conflict: report.schedules.length === 1 ? "The only recorded order had revision conflicts."
      : "The final state matched, but revision conflicts prevented some deliveries.",
    refused: "The final state matched, but the engine refused some deliveries.",
  };
  const comparison = report.comparison;
  return <>
    <h3>Delivery orders</h3>
    <p role="status">{summary[report.outcome]}</p>
    <p className="result-instance">Source <code>{report.source_table}</code> · {report.schedules.length} recorded {report.schedules.length === 1 ? "order" : "orders"}.
      {" "}Only the original order used reviewed expectations.</p>
    {report.schedules.length > 1 && <>
      <dl className="rehearsal-requirements">
        <div><dt>Final report rows and copies</dt><dd>{comparison.report_equal ? "Matched" : "Differed"}</dd></div>
        <div><dt>Retained key revisions</dt><dd>{comparison.retained_keys_equal ? "Matched" : "Differed"}</dd></div>
        <div><dt>Partition offsets</dt><dd>{comparison.confirmed_offsets_equal ? "Matched" : "Differed"}</dd></div>
      </dl>
      {comparison.intermediate_reports_differ && <p>Intermediate report rows differed between orders.</p>}
      {comparison.outcomes_differ && <p>At least one delivery had different outcomes across orders.</p>}
    </>}
    {(comparison.revision_conflicts > 0 || comparison.numeric_overflows > 0) &&
      <p>Revision conflicts {comparison.revision_conflicts} · Numeric overflows {comparison.numeric_overflows}. Refused batches kept their offsets available.</p>}
    {report.schedules.map(({ steps, order, final }, index) => {
      const title = index ? `Alternate ${index}` : "Original";
      return <details className="result-instance" key={index} open={index === 0}>
        <summary>{title} · {order.join(" → ")}</summary>
        <ol>{steps.map((step) => <li key={step.step} value={step.step}>
          <strong>{step.name}</strong> · Partition {step.partition}, offset {step.offset} · {step.rejection
            ? <>Refused with <code>{step.rejection}</code></> : step.outcomes.join(", ")}
          {step.retry_after_restart === "receipt_and_result_matched" && " · Retry matched after restart"}
          {step.retry_after_restart === "not_applicable_refused" && " · No receipt to retry"}
        </li>)}</ol>
        <p>{final.confirmed_offsets.map((offset, partition) => `Partition ${partition} at offset ${offset}`).join(" · ")}</p>
        {final.rows.length > 0 ? <Rows label={`${title} final rows`} columns={report.columns} rows={final.rows} /> : <p>No final report rows.</p>}
        <details><summary>Retained key revisions</summary>
          <ul>{final.retained_keys.map(({ key, revision, state }) => <li key={key.value}>
            <CellValue cell={key} /> · {revision === null ? "Unseen" : `Revision ${revision} · ${state}`}
          </li>)}</ul>
        </details>
      </details>;
    })}
  </>;
}

function TimeResults({ report, example = false }: { report: EventTimeRehearsal; example?: boolean }) {
  const [selected, select] = useState(report.outcome === "counterexample" ? report.steps.length - 1 : 0);
  const step = report.steps[selected]!;
  const required = report.requirements;
  const missedPartitions = step.positions.filter((position) => position.status === "waiting");
  const waiting = missedPartitions.length > 0
    ? `Waiting for data from partition ${missedPartitions.map(({ partition }) => partition).join(", ")}.`
    : step.watermark.status === "waiting"
      ? "Waiting for the slowest partition to reach the watermark target."
      : "The watermark target is met. Waiting for the rolling report clock.";
  const time = (value: string | null) => {
    if (value === null) return "Not set";
    if (example && BigInt(value) % 1_000_000n === 0n) return `${BigInt(value) / 1_000_000n} s`;
    return `${BigInt(value).toLocaleString()} µs UTC`;
  };
  const added = step.delta.added.reduce((total, row) => total + BigInt(row.multiplicity), 0n);
  const removed = step.delta.removed.reduce((total, row) => total + BigInt(row.multiplicity), 0n);
  return <section className="event-time-replay" aria-labelledby="event-time-replay-title">
    <h3 id="event-time-replay-title" tabIndex={-1}>{example ? "Why is the report waiting?" : "Event-time rehearsal"}</h3>
    {example && <p>Follow a recorded example from a synthetic workspace. Two partitions deliver rows to a rolling report. Watch the data, the watermark and the report clock to see when it becomes ready.</p>}
    {!example && <p>{report.outcome === "matched" ? "All recorded steps matched." : "A recorded step differed from its expectation."}
      {" "}{report.expectations === "reviewed" ? "Expectations marked reviewed." : "Expectations marked unreviewed."}</p>}
    <div className="editor-actions" aria-label="Rehearsal navigation">
      <button type="button" onClick={() => select(selected - 1)} disabled={selected === 0}>Previous step</button>
      <button type="button" className="primary" onClick={() => select(selected + 1)}
        disabled={selected + 1 === report.steps.length}>Next step</button>
      <span>Step {selected + 1} of {report.steps.length}</span>
    </div>
    <div className="rehearsal-status" role="status">
      <strong>{step.name}</strong>
      <p>{step.readiness === "ready" ? "The report is ready. All three requirements are met." : waiting}</p>
      {step.expected_readiness !== step.readiness && <p>Expected readiness was {step.expected_readiness}.</p>}
      {step.rejection && <p>Delivery refused with <code>{step.rejection}</code>. The source offset did not advance.</p>}
      {step.expected_rejection && step.expected_rejection !== step.rejection && <p>Expected <code>{step.expected_rejection}</code>.</p>}
      {step.expected_rejection && step.rejection === null && <p>The check accepted the proposed batch. The batch stayed unsubmitted.</p>}
    </div>
    {step.kind === "watermark" && <p>Partition {step.request.partition} reported a watermark of {time(step.request.time ?? null)}.</p>}
    <dl className="rehearsal-requirements">
      <div><dt>Data received</dt><dd>{step.positions.length - missedPartitions.length} of {step.positions.length} partitions at target</dd></div>
      <div><dt>Watermark</dt><dd>{time(step.watermark.observed)} · target {time(required.watermark)}</dd></div>
      <div><dt>Rolling report clock</dt><dd>{time(step.rolling_clock.observed)} · target {time(required.rolling_time)}</dd></div>
    </dl>
    {example && <details><summary>What do these checks mean?</summary>
      <p>Each partition must deliver the required batches. A watermark records how far a partition says it has processed in event time. The slowest partition sets the source watermark. The rolling report clock decides which rows are in the current time window.</p>
    </details>}
    {added === 0n && removed === 0n && <p>The report rows stayed the same.</p>}
    {added > 0n && added === removed && <p>{example ? "The row count stayed the same as rows entered and expired."
      : "The result changed while its total row count stayed the same."}</p>}
    {step.retry_after_restart === "receipt_and_result_matched" && <p>Retry after restart preserved the receipt and result at commit {step.commit}.</p>}
    <Rows label="Rows that entered the report" columns={report.columns} rows={step.delta.added} />
    <Rows label="Rows that left the report" columns={report.columns} rows={step.delta.removed} />
    <Rows label="Missing from observed result" columns={report.columns} rows={step.missing} />
    <Rows label="Unexpected in observed result" columns={report.columns} rows={step.unexpected} />
    <details><summary>Partition offsets and commit</summary>
      <p>Published commit {step.commit}</p>
      <ul>{step.positions.map(({ partition, offset }) => <li key={partition}>
        Partition {partition} · offset {offset} of {required.offsets[partition]}
      </li>)}</ul>
    </details>
  </section>;
}

function MetricInvariantResults({ report }: { report: MetricInvariant }) {
  const message = report.outcome === "equal" ? "The selected synthetic edit preserved the exact report result."
    : report.outcome === "different" ? "The selected synthetic edit changed the report result."
    : report.reason === "baseline_mismatch" ? "The reviewed seed expectation did not match. The edit was not tested."
    : "The check did not complete with verified evidence. No equality conclusion is available.";
  return <>
    <h3>Metric invariant</h3>
    <p role="status">{message}</p>
    <p className="result-instance">Option {report.choice} · <bdi>{report.target.table}</bdi> · <bdi>{report.target.column}</bdi></p>
    {report.rehearsal?.cases.map((entry) => <div key={entry.name}>
      <h4>{entry.name}</h4>
      {entry.checks.map((check, index) => <CaseCheck key={index} check={check} columns={entry.columns} />)}
    </div>)}
    <details><summary>Invariant identifier</summary>
      <p className="result-instance">Proposal SHA-256 <code>{report.proposal_sha256}</code></p>
    </details>
  </>;
}

function MetricReconciliationResults({ report }: { report: MetricReconciliation }) {
  const message = report.outcome === "equal" ? "The headline total reconciled with the grouped total at every reviewed cut."
    : report.outcome === "different" ? "The headline and grouped totals differ."
    : report.reason === "incompatible_reports" ? "The reports did not have a compatible scalar and unique-group measure shape."
    : "The reconciliation did not complete with verified evidence.";
  return <>
    <h3>Metric reconciliation</h3>
    <p role="status">{message}</p>
    <p className="result-instance">Option {report.choice} · <bdi>{report.label}</bdi> · <bdi>{report.measure_column}</bdi></p>
    {report.cases.map((entry) => <div key={entry.name}>
      <h4>{entry.name}</h4>
      {entry.checks.map((check) => <details key={check.commit} open={check.outcome === "different"}>
        <summary>{check.name} · Commit {check.commit} · {check.outcome === "different" ? "Different totals" : "Reconciled"}</summary>
        <dl>
          <div><dt>Headline SUM</dt><dd className="result-instance"><bdi>{check.scalar_total ?? "NULL"}</bdi></dd></div>
          <div><dt>Sum of group measures</dt><dd className="result-instance"><bdi>{check.grouped_total ?? "NULL"}</bdi></dd></div>
          <div><dt>Groups</dt><dd>{check.grouped_rows.length}</dd></div>
        </dl>
        {check.retry_after_restart === "receipt_and_both_results_matched" && <p>The restart retry preserved both results and the receipt.</p>}
        <Rows label="Grouped measures" columns={entry.grouped_columns} rows={check.grouped_rows} />
      </details>)}
    </div>)}
    <details><summary>Pairing identifier</summary>
      <p className="result-instance">Proposal SHA-256 <code>{report.proposal_sha256}</code></p>
    </details>
  </>;
}

function ThresholdResults({ report }: { report: ThresholdRehearsal }) {
  const message = report.outcome === "matched" ? "The native report matched every reviewed threshold boundary."
    : report.outcome === "different" ? "The native report differed at the first recorded threshold failure."
    : report.reason === "incompatible_report" ? "The native report must be one ungrouped COUNT(*) with the reviewed integer threshold."
    : "The threshold check did not complete with verified evidence.";
  return <>
    <h3>Threshold rehearsal</h3>
    <p role="status">{message}</p>
    <dl>
      <div><dt>Reviewed rule</dt><dd className="result-instance"><bdi>{report.target.table}.{report.target.column}</bdi> {report.operator} <bdi>{report.pivot}</bdi></dd></div>
      {report.native_operator !== null && <div><dt>Bound native operator</dt><dd>{report.native_operator}</dd></div>}
    </dl>
    {report.rehearsal?.cases.map((entry) => <div key={entry.name}>
      <h4>{entry.name}</h4>
      {entry.checks.map((check, index) => <CaseCheck key={index} check={check} columns={entry.columns} />)}
    </div>)}
    <details><summary>Threshold identifiers</summary>
      <p className="result-instance">Proposal SHA-256 <code>{report.proposal_sha256}</code></p>
      {report.witness_sha256 && <p className="result-instance">Replay suite SHA-256 <code>{report.witness_sha256}</code></p>}
    </details>
  </>;
}

function ReportResults({ report }: { report: ReportEvidence }) {
  switch (report.format) {
    case "rowvane-report-rehearsal-result-v1": return <Results report={report} />;
    case "rowvane-report-change-review-v1": return <ChangeResults report={report} />;
    case "rowvane-source-delivery-rehearsal-result-v1": return <SourceResults report={report} />;
    case "rowvane-source-delivery-orders-v1": return <DeliveryOrderResults report={report} />;
    case "rowvane-event-time-rehearsal-result-v1": return <TimeResults report={report} />;
    case "rowvane-metric-decision-v1": return <MetricDecisionResults key={report.binding_sha256} report={report} />;
    case "rowvane-metric-invariant-result-v1": return <MetricInvariantResults report={report} />;
    case "rowvane-threshold-result-v1": return <ThresholdResults report={report} />;
    case "rowvane-metric-reconciliation-result-v1": return <MetricReconciliationResults report={report} />;
  }
}

export function ReportRehearsalPanel({ showExample, setShowExample }: { showExample: boolean; setShowExample: (show: boolean) => void }) {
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
    setShowExample(false);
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

  async function openMetricExample() {
    clear();
    const selected = revision.current;
    setPending(true);
    try {
      const result = await parseMetricDecision(metricExample);
      if (selected === revision.current) {
        setReport(result);
        requestAnimationFrame(() => document.getElementById("metric-decision-title")?.focus());
      }
    } catch (caught) {
      if (selected === revision.current) setError(caught instanceof Error ? caught.message : "Could not read the metric decision.");
    } finally {
      if (selected === revision.current) setPending(false);
    }
  }

  return <section className="panel editor">
    <h2>Report rehearsal</h2>
    {!showExample && <button type="button" onClick={() => {
      clear();
      setShowExample(true);
      requestAnimationFrame(() => document.getElementById("event-time-replay-title")?.focus());
    }}>Try the event-time example</button>}
    <button type="button" onClick={() => void openMetricExample()}>Try the metric decision example</button>
    <p>Open a rehearsal result to inspect which changes affected the report.</p>
    <label htmlFor="report-rehearsal">Open report evidence</label>
    <input id="report-rehearsal" ref={picker} type="file" accept=".json,application/json" onChange={(event) => void select(event)} />
    {pending && <p role="status">Reading report evidence…</p>}
    {error && <p className="error" role="alert">{error}</p>}
    {(showExample || report || pending || error) && <button type="button" onClick={() => { clear(); picker.current?.focus(); }}>Clear report evidence</button>}
    {showExample ? <TimeResults report={timeExample} example /> : report && <ReportResults report={report} />}
  </section>;
}
