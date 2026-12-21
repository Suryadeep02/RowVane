import { useLayoutEffect, useRef, useState } from "react";
import { chartAxes } from "./result-chart.ts";
import { inspectSnapshotTimeSeries } from "./snapshot-export.ts";
import type { collectSnapshotExport } from "./snapshot-export.ts";
import { TimePlot } from "./workspace-chart.tsx";

type VerifiedExport = Awaited<ReturnType<typeof collectSnapshotExport>>;
type Overview = Awaited<ReturnType<typeof inspectSnapshotTimeSeries>>;
const errors = {
  axes: "Choose a numeric metric and a leading UTC timestamp.", empty: "No result rows to inspect.",
  multiplicity: "The overview requires one observation per timestamp and a multiplicity of one.",
  dimension: "The overview requires a non-NULL timestamp on every row.", metric: "The selected metric contains NULL. Choose a complete numeric series.",
  duplicate: "The timestamps repeat. Choose a report with one observation per timestamp.",
};

export function SnapshotTimeSeries({ verified }: { verified: VerifiedExport }) {
  const metrics = chartAxes(verified.columns).metrics;
  const [column, setColumn] = useState(metrics[0] ?? -1);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string>();
  const [result, setResult] = useState<{ verified: VerifiedExport; column: number; value: Overview }>();
  const [selectedPoint, setSelectedPoint] = useState<string>();
  const request = useRef<AbortController | undefined>(undefined);

  function clear() {
    request.current?.abort();
    request.current = undefined;
    setPending(false);
    setError(undefined);
    setResult(undefined);
    setSelectedPoint(undefined);
  }

  useLayoutEffect(() => {
    clear();
    setColumn(chartAxes(verified.columns).metrics[0] ?? -1);
    return () => { request.current?.abort(); request.current = undefined; };
  }, [verified]);

  async function inspect() {
    if (request.current || !metrics.includes(column)) return;
    clear();
    const active = new AbortController();
    request.current = active;
    setPending(true);
    try {
      const value = await inspectSnapshotTimeSeries(verified, column, active.signal);
      if (request.current === active && !active.signal.aborted) setResult({ verified, column, value });
    } catch {
      if (request.current === active && !active.signal.aborted) setError("Could not inspect the prepared export.");
    } finally {
      if (request.current === active) { request.current = undefined; setPending(false); }
    }
  }

  if (verified.columns[0]?.data_type !== "timestamp_utc") return null;
  if (metrics.length === 0) return <details>
    <summary>Inspect a time series overview</summary>
    <section className="editor" aria-label="Inspect prepared time series">
      <p>This report needs a separate numeric column for a time series overview.</p>
    </section>
  </details>;
  const shown = result?.verified === verified && result.column === column ? result.value : undefined;
  const chart = shown && "chart" in shown ? shown.chart : undefined;
  const selected = chart?.points.find((point) => point.id === selectedPoint) ?? chart?.points[0];
  return <details>
    <summary>Inspect a time series overview</summary>
    <section className="editor result-chart" aria-label="Inspect prepared time series">
      <p>See the first and last observations and the lowest and highest values in up to 23 equal-duration time buckets. This overview uses at most 48 original observations.</p>
      <div className="editor-actions">
        <label htmlFor="snapshot-time-metric">Time series metric</label>
        <select id="snapshot-time-metric" value={column} onChange={(event) => { clear(); setColumn(Number(event.target.value)); }}>
          {metrics.map((index) => <option key={index} value={index}>{verified.columns[index]!.name} ({verified.columns[index]!.data_type})</option>)}
        </select>
        <button type="button" aria-disabled={pending} onClick={() => void inspect()}>Build complete export overview</button>
      </div>
      {pending && <p role="status">Scanning the complete prepared export…</p>}
      {error && <p role="alert">{error}</p>}
      {shown && "error" in shown && <p role="status">{errors[shown.error as keyof typeof errors] ?? "This report cannot be charted as a time series."}</p>}
      {shown && "chart" in shown && chart && selected && <>
        <figure className="chart-figure">
          <figcaption>Sampled UTC time series · {chart.points.length} of {shown.scannedRows} original observations</figcaption>
          <p className="chart-cut">Pinned commit {String(verified.manifest.published_commit)} · Generation {String(verified.manifest.generation)}</p>
          <TimePlot chart={chart} palette={[]} selected={selected} />
        </figure>
        <div className="chart-fields chart-inspect">
          <label>Inspect overview point<select value={selected.id} onChange={(event) => setSelectedPoint(event.currentTarget.value)}>
            {chart.points.map((point) => <option key={point.id} value={point.id}>{point.label}</option>)}
          </select></label>
          <output className="numeric"><span>{selected.label} · {selected.value}</span><small>{selected.dimension} µs since Unix epoch</small></output>
        </div>
      </>}
    </section>
  </details>;
}
