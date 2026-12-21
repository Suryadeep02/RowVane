import { useEffect, useRef, useState } from "react";
import type { ChangeEvent } from "react";
import { readPostgresAudit } from "./postgres-audit-report.ts";
import type { AdjacentAudit, AuditFeed, AuditState, PostgresAudit } from "./postgres-audit-report.ts";

const labels: Record<AuditState, string> = {
  matched: "Rows matched",
  different: "Differences found",
  delivery_pending: "Waiting for delivery",
  limit_exceeded: "Audit limit reached",
};
const rangeLabels: Record<AdjacentAudit["state"], string> = {
  ranges_matched: "Range checks matched",
  cuts_differ: "Ranges matched at different positions",
  different: labels.different,
  delivery_pending: labels.delivery_pending,
  limit_exceeded: labels.limit_exceeded,
};

function FeedComparison({ feed }: { feed: AuditFeed }) {
  if (!("rows" in feed)) return <p>{feed.state === "delivery_pending"
    ? "Check source delivery and run the audit again after the feed catches up."
    : "Choose a smaller key range for a single-feed audit."}</p>;
  return <>
    <dl className="metrics">
      <div><dt>Equal</dt><dd>{feed.rows.equal}</dd></div>
      <div><dt>Changed</dt><dd>{feed.rows.changed}</dd></div>
      <div><dt>PostgreSQL only</dt><dd>{feed.rows.postgres_only}</dd></div>
      <div><dt>RowVane only</dt><dd>{feed.rows.rowvane_only}</dd></div>
    </dl>
    {feed.column_differences && feed.column_differences.length > 0 && <details>
      <summary>Show changed columns</summary>
      <p>Counts cover keys present on both sides. A row can differ in more than one column.</p>
      <div className="table-scroll" role="region" aria-label="Changed column counts" tabIndex={0}>
        <table>
          <caption>Differences by column</caption>
          <thead><tr><th scope="col">Column</th><th scope="col">Rows with a difference</th></tr></thead>
          <tbody>{feed.column_differences.map(({ column, changed_rows }) => <tr key={column}>
            <th scope="row">{column}</th><td className="numeric">{changed_rows}</td>
          </tr>)}</tbody>
        </table>
      </div>
    </details>}
    {feed.rows.changed !== "0" && feed.column_differences === undefined &&
      <p>Run the audit with <code>--audit-columns</code> to see which mapped columns differed.</p>}
  </>;
}

export function PostgresAuditPanel() {
  const [report, setReport] = useState<PostgresAudit>();
  const [reading, setReading] = useState(false);
  const [error, setError] = useState("");
  const picker = useRef<HTMLInputElement>(null);
  const heading = useRef<HTMLHeadingElement>(null);
  const revision = useRef(0);

  useEffect(() => { if (report) heading.current?.focus(); }, [report]);

  async function open(event: ChangeEvent<HTMLInputElement>) {
    const file = event.currentTarget.files?.item(0);
    event.currentTarget.value = "";
    if (!file) return;
    const request = ++revision.current;
    setReport(undefined);
    setError("");
    setReading(true);
    try {
      const result = await readPostgresAudit(file);
      if (revision.current === request) setReport(result);
    } catch (problem) {
      if (revision.current === request) setError(problem instanceof Error ? problem.message : "Could not read the audit report.");
    } finally {
      if (revision.current === request) setReading(false);
    }
  }

  function clear() {
    revision.current += 1;
    picker.current?.focus();
    setReport(undefined);
    setError("");
    setReading(false);
  }

  return <details id="postgres-audit" className="panel postgres-audit">
    <summary>Open a PostgreSQL audit report</summary>
    <p>Review a saved comparison. The file stays in this browser.</p>
    <div className="editor-actions">
      <label htmlFor="postgres-audit-file">PostgreSQL audit report file</label>
      <input id="postgres-audit-file" ref={picker} type="file" accept=".json,application/json" onChange={(event) => void open(event)} />
      {(report || reading || error) && <button type="button" onClick={clear}>Clear audit report</button>}
    </div>
    {reading && <p role="status">Reading audit report…</p>}
    {error && <p role="alert" className="error">{error}</p>}
    {report && "ranges" in report ? <>
      <h2 tabIndex={-1} ref={heading}>{rangeLabels[report.state]}</h2>
      <p><bdi>{report.ranges[0]?.schema}</bdi> · {report.completed_ranges} of {report.range_count} range comparisons completed.</p>
      <p>Each range was read at its own PostgreSQL snapshot. {report.same_observed_positions
        ? "All completed ranges recorded the same positions." : "Open individual ranges to review their observed positions."}</p>
      {report.ranges.map((range) => <details key={range.range_number} className="audit-feed">
        <summary>Range {range.range_number} · {labels[range.state]}</summary>
        <p>{range.open_start ? "From start" : range.open_end ? "Through end" : "Between split points"}</p>
        <dl className="metrics">
          <div><dt>Recorded commit</dt><dd className="numeric">{range.published_commit}</dd></div>
          <div><dt>Outbox head</dt><dd className="numeric">{range.outbox_head}</dd></div>
          <div><dt>Confirmed</dt><dd className="numeric">{range.confirmed_position ?? "Not bound"}</dd></div>
          <div><dt>Source offset</dt><dd className="numeric">{range.rowvane_offset ?? "Not bound"}</dd></div>
        </dl>
        <FeedComparison feed={range} />
      </details>)}
    </> : report && <>
      <h2 tabIndex={-1} ref={heading}>{labels[report.state]}</h2>
      <p>Recorded at commit <span className="numeric">{report.published_commit}</span>.</p>
      {report.feeds.map((feed) => <section key={feed.feed_id} className="audit-feed" aria-label={feed.schema}>
        <h3><bdi>{feed.schema}</bdi></h3>
        {report.feeds.length > 1 && <p>{labels[feed.state]}.</p>}
        {feed.scope === "key_range" && <p>Selected key range</p>}
        <FeedComparison feed={feed} />
      </section>)}
    </>}
  </details>;
}
