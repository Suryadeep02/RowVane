import { useEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, ViewSummary } from "./client.ts";
import { CellValue } from "./cell-value.tsx";

const counts = new Intl.NumberFormat("en-US");
const SUMMARY_TIMEOUT_MS = 10_000;

export function LiveReportSummary({ client, viewId, generation, target, canFollow, traceUncertain, workspaceStale, busy, openTrace }: {
  client: LocalClient;
  viewId: string;
  generation: string;
  target: Cut;
  canFollow: boolean;
  traceUncertain: boolean;
  workspaceStale: boolean;
  busy: boolean;
  openTrace: () => void;
}) {
  const [summary, setSummary] = useState<ViewSummary>();
  const [enabled, setEnabled] = useState(false);
  const [reading, setReading] = useState(false);
  const [error, setError] = useState("");
  const [refresh, setRefresh] = useState(0);
  const lastRequestedRefresh = useRef(-1);
  const request = useRef<{ controller: AbortController; manual: boolean } | undefined>(undefined);
  const following = canFollow && enabled;
  const paused = traceUncertain || workspaceStale;
  const { instance_id, run_id, published_commit: wanted } = target;

  useEffect(() => () => {
    request.current?.controller.abort();
    request.current = undefined;
  }, []);

  useEffect(() => {
    if (request.current && !request.current.manual && (!following || paused || busy)) {
      request.current.controller.abort();
    }
  }, [following, paused, busy]);

  useEffect(() => {
    if (busy || reading || request.current) return;
    const manual = lastRequestedRefresh.current !== refresh;
    if (!manual && (!following || paused || error || !summary ||
        BigInt(wanted) <= BigInt(summary.published_commit))) return;
    const operation = { controller: new AbortController(), manual };
    request.current = operation;
    lastRequestedRefresh.current = refresh;
    setReading(true);
    setError("");
    const published_commit = summary && BigInt(summary.published_commit) > BigInt(wanted) ? summary.published_commit : wanted;
    const expected = { instance_id, run_id, published_commit };
    const signal = AbortSignal.any([operation.controller.signal, AbortSignal.timeout(SUMMARY_TIMEOUT_MS)]);
    void client.viewSummary(viewId, generation, expected, { signal, countsOnly: !manual && summary?.preview === null }).then((reply) => {
      if (request.current !== operation || operation.controller.signal.aborted) return;
      signal.throwIfAborted();
      if (summary && (BigInt(reply.event_cursor.sequence) < BigInt(summary.event_cursor.sequence) ||
          (reply.published_commit === summary.published_commit &&
            (reply.total_rows !== summary.total_rows || reply.total_multiplicity !== summary.total_multiplicity)))) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      setSummary(reply);
    }).catch((problem: unknown) => {
      if (request.current !== operation || operation.controller.signal.aborted) return;
      setError(problem instanceof ApiFailure && problem.code === "UNAUTHORIZED"
        ? "Reconnect with the current session capability."
        : "Could not verify the live summary. Refresh the summary to try again.");
    }).finally(() => {
      if (request.current !== operation) return;
      request.current = undefined;
      setReading(false);
    });
  }, [client, viewId, generation, instance_id, run_id, wanted, busy, reading, following, paused, error, summary, refresh]);

  return <section className="panel editor live-report-summary" aria-labelledby="live-summary-title" aria-busy={reading}>
    <div className="summary-heading">
      <div>
        <h2 id="live-summary-title">Live report summary</h2>
        <p>Inspect verified counts and a bounded preview while the complete result exceeds the snapshot limit.</p>
      </div>
      <div className="editor-actions">
        <button type="button" disabled={busy || reading} onClick={() => setRefresh((revision) => revision + 1)}>Refresh summary</button>
        {canFollow && <button type="button" aria-pressed={following} disabled={!summary || busy}
          onClick={() => setEnabled(!enabled)}>Follow live summary</button>}
      </div>
    </div>
    {following && workspaceStale && <p role="status">Live summary following is paused. Refresh the workspace before continuing.</p>}
    {following && !workspaceStale && traceUncertain && <div className="editor-actions">
      <p role="status">Live summary updates need a checked trace restart.</p>
      <button type="button" onClick={openTrace}>Review trace</button>
    </div>}
    {reading && <p role="status">Reading report summary…</p>}
    {error && <p className="error" role="alert">{error}{summary && " Showing the last verified summary."}</p>}
    {summary && <>
      <p>Commit {summary.published_commit} · Generation {summary.generation}</p>
      <dl className="metrics summary-metrics">
        <div><dt>Distinct rows</dt><dd className="numeric">{counts.format(BigInt(summary.total_rows))}</dd></div>
        <div><dt>Total multiplicity</dt><dd className="numeric">{counts.format(BigInt(summary.total_multiplicity))}</dd></div>
      </dl>
      {!following && BigInt(wanted) > BigInt(summary.published_commit) &&
        <p>A newer workspace commit is available. Refresh the summary to inspect it.</p>}
      {summary.preview === null ? <>
        <p>Row preview exceeded its response limit. Totals are available; open a paged snapshot for rows.</p>
        <p>Refresh summary to try the preview again.</p>
      </>
        : summary.preview.rows.length === 0 ? <p>This report has no result rows.</p>
          : <div className="table-scroll" tabIndex={0} role="region" aria-label="Bounded row preview">
            <table>
              <caption>First {summary.preview.rows.length} distinct {summary.preview.rows.length === 1 ? "row" : "rows"} in engine order</caption>
              <thead><tr>{summary.preview.columns.map((column) => <th key={column.name} scope="col">
                {column.name}<span>{column.data_type}</span>
              </th>)}<th scope="col">Multiplicity</th></tr></thead>
              <tbody>{summary.preview.rows.map((row, index) => <tr key={index}>
                {row.values.map((cell, cellIndex) => <td key={cellIndex}><CellValue cell={cell} /></td>)}
                <td className="numeric">{row.multiplicity}</td>
              </tr>)}</tbody>
            </table>
          </div>}
      {summary.preview && BigInt(summary.preview.rows.length) < BigInt(summary.total_rows) &&
        <p>Open a paged snapshot to inspect more rows or prepare a complete export.</p>}
    </>}
  </section>;
}
