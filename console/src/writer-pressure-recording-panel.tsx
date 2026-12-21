import { useEffect, useRef, useState } from "react";
import { readWriterPressureRecording } from "./writer-pressure-recording.ts";
import type { WriterPressureRecording } from "./writer-pressure-recording.ts";
import { waitLabel } from "./writer-pressure.tsx";

type Run = WriterPressureRecording["runs"][number];
type Queue = Run["direct"];
type Interval = Run["intervals"][number];
const integer = new Intl.NumberFormat();
const count = (value: string) => integer.format(BigInt(value));

function QueueTotals({ title, queue, select }: { title: string; queue: Queue; select: (index: number) => void }) {
  return <section aria-label={title}>
    <h3>{title}</h3>
    <dl className="metrics">
      <div><dt>Admissions</dt><dd>{count(queue.admitted)}</dd></div>
      <div><dt>Mailbox refusals</dt><dd>{count(queue.refused)}</dd></div>
      <div><dt>Attempts started</dt><dd>{count(queue.started)}</dd></div>
      <div><dt>Waiting first / last</dt><dd>{count(queue.waitingBefore)} / {count(queue.waitingAfter)}</dd></div>
      <div><dt>Recorded p95 wait bucket</dt><dd>{waitLabel(queue.p95)}</dd></div>
    </dl>
    <div className="editor-actions">
      {queue.worstRefusals !== undefined && <button type="button" onClick={() => select(queue.worstRefusals!)}>Inspect most refusals</button>}
      {queue.worstWait !== undefined && <button type="button" onClick={() => select(queue.worstWait!)}>Inspect highest p95 wait bucket</button>}
    </div>
  </section>;
}

function IntervalDetails({ interval }: { interval: Interval }) {
  const queues = [{ label: "Producer", queue: interval.direct }, ...(interval.sources ? [{ label: "Ordered source", queue: interval.sources }] : [])];
  const syncs = interval.widths.reduce((total, value) => total + BigInt(value), 0n);
  return <section aria-label="Recorded interval">
    <p>Commits {interval.fromCommit}–{interval.toCommit} · {count(interval.elapsedMillis)} ms · {integer.format(syncs)} producer WAL synchronizations</p>
    <div className="table-scroll" role="region" aria-label="Recorded queue interval" tabIndex={0}>
      <table>
        <thead><tr><th scope="col">Queue</th><th scope="col">Admissions</th><th scope="col">Refusals</th><th scope="col">Started</th>
          <th scope="col">Waiting before / after</th><th scope="col">p95 wait bucket</th></tr></thead>
        <tbody>{queues.map(({ label, queue }) => <tr key={label}>
          <th scope="row">{label}</th><td>{count(queue.admitted)}</td><td>{count(queue.refused_full)}</td><td>{count(queue.started)}</td>
          <td>{count(queue.waiting_before)} / {count(queue.waiting_after)}</td><td>{waitLabel(queue.p95)}</td>
        </tr>)}</tbody>
      </table>
    </div>
  </section>;
}

export function WriterPressureRecordingPanel() {
  const [recording, setRecording] = useState<WriterPressureRecording>();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string>();
  const [runIndex, setRunIndex] = useState(0);
  const [intervalIndex, setIntervalIndex] = useState(0);
  const active = useRef<AbortController | undefined>(undefined);
  useEffect(() => () => active.current?.abort(), []);

  async function open(file?: File) {
    active.current?.abort();
    active.current = undefined;
    setRecording(undefined);
    setError(undefined);
    setPending(false);
    setRunIndex(0);
    setIntervalIndex(0);
    if (!file) return;
    const request = new AbortController();
    active.current = request;
    setPending(true);
    try {
      const value = await readWriterPressureRecording(file, request.signal);
      if (active.current === request && !request.signal.aborted) setRecording(value);
    } catch {
      if (active.current === request && !request.signal.aborted) setError("Could not read the recording. Choose a consistent writer-pressure NDJSON file with complete lines.");
    } finally {
      if (active.current === request && !request.signal.aborted) { setPending(false); active.current = undefined; }
    }
  }

  const run = recording?.runs[runIndex];
  const interval = run?.intervals[intervalIndex];
  return <section className="panel editor">
    <h2>Recorded writer pressure</h2>
    <p>Inspect a recorded traffic burst locally. Each daemon run has its own observations and wait distribution.</p>
    <details><summary>Record writer pressure</summary>
      <pre>rowvane-daemon writer-pressure --runtime-dir /path/to/runtime --sources yes --interval-ms 1000 --count 60 &gt; pressure.ndjson</pre>
      <p>The recording contains observed intervals. A completed final line does not establish that the command finished.</p>
    </details>
    <label htmlFor="writer-pressure-recording">Writer pressure NDJSON</label>
    <input id="writer-pressure-recording" type="file" accept=".ndjson,.jsonl,application/x-ndjson" onChange={(event) => void open(event.target.files?.[0])} />
    {pending && <p role="status">Reading recording…</p>}
    {error && <p role="alert">{error}</p>}
    {recording && run && <>
      <p role="status">{recording.frameCount} recorded frames across {recording.runs.length} {recording.runs.length === 1 ? "daemon run" : "daemon runs"}.</p>
      {recording.runs.length > 1 && <div className="editor-actions">
        <label htmlFor="pressure-recorded-run">Daemon run</label>
        <select id="pressure-recorded-run" value={runIndex} onChange={(event) => { setRunIndex(Number(event.target.value)); setIntervalIndex(0); }}>
          {recording.runs.map((item, index) => <option key={item.runId} value={index}>Run {index + 1} · commits {item.fromCommit}–{item.toCommit}</option>)}
        </select>
      </div>}
      <p>{run.intervals.length} intervals · commits {run.fromCommit}–{run.toCommit} · {count(run.elapsedMillis)} ms observed in this run.</p>
      {run.intervals.length > 0 ? <>
        <QueueTotals title="Producer queue" queue={run.direct} select={setIntervalIndex} />
        {run.sources && <QueueTotals title="Ordered source queue" queue={run.sources} select={setIntervalIndex} />}
        <div className="editor-actions"><label htmlFor="pressure-recorded-interval">Inspect interval</label>
          <select id="pressure-recorded-interval" value={intervalIndex} onChange={(event) => setIntervalIndex(Number(event.target.value))}>
            {run.intervals.map((item, index) => <option key={index} value={index}>{index + 1} · commits {item.fromCommit}–{item.toCommit}</option>)}
          </select>
        </div>
        {interval && <IntervalDetails interval={interval} />}
      </> : <p>Only a baseline was recorded for this run. No interval totals are available.</p>}
      <p>Wait buckets use attempts that reached the writer, including retries. Counts exclude activity before each run's recorded baseline.</p>
    </>}
  </section>;
}
