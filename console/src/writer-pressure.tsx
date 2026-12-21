import { useEffect, useRef, useState } from "react";
import type { Cut, LocalClient, WriterPressure } from "./client.ts";
import { compareWriterPressure, writerWaitP95 } from "./writer-wait.ts";

type Read = { kind: "loading" } | { kind: "error"; message: string } | { kind: "sample"; value: WriterPressure };
const integers = new Intl.NumberFormat();
const millis = new Intl.NumberFormat(undefined, { maximumFractionDigits: 3 });

export function waitLabel(boundary: number | null | undefined) {
  return boundary === undefined ? "—" : boundary === null ? ">2,000 ms" : `≤${millis.format(boundary / 1_000)} ms`;
}

function synchronizationWidths(counts: string[]) {
  const widths = counts.map((count, index) => ({ count: BigInt(count), frames: index + 1 }))
    .filter(({ count }) => count > 0n);
  const syncs = widths.reduce((total, { count }) => total + count, 0n);
  const frames = widths.reduce((total, { count, frames }) => total + count * BigInt(frames), 0n);
  return { widths, syncs, frames };
}

function SynchronizationDetails({ widths, interval = false }: { widths: ReturnType<typeof synchronizationWidths>["widths"]; interval?: boolean }) {
  if (widths.length === 0) return null;
  return <details>
    <summary>{interval ? "Interval frames per synchronization" : "Frames per synchronization"}</summary>
    <div className="table-scroll" tabIndex={0} role="region" aria-label={interval ? "Interval data WAL synchronization widths" : "Data WAL synchronization widths"}>
      <table>
        <thead><tr><th scope="col">Frames</th><th scope="col">Successful synchronizations</th></tr></thead>
        <tbody>{widths.map(({ count, frames }) => <tr key={frames}>
          <th scope="row">{frames}</th><td>{integers.format(count)}</td>
        </tr>)}</tbody>
      </table>
    </div>
  </details>;
}

function WaitAndSync({ value }: { value: WriterPressure }) {
  const queue = value.direct_queue;
  const sources = value.source_queue;
  const { widths, frames, syncs } = synchronizationWidths(value.wal_data_syncs_by_width);

  return <>
    <p role="status">Read during this daemon run at published commit {value.published_commit}.</p>
    <dl className="metrics">
      <div><dt>Waiting to execute</dt><dd>{integers.format(BigInt(queue.waiting))}</dd></div>
      <div><dt>Peak waiting</dt><dd>{integers.format(BigInt(queue.peak_waiting))}</dd></div>
      <div><dt>Admitted attempts</dt><dd>{integers.format(BigInt(queue.admitted))}</dd></div>
      <div><dt>Mailbox refusals</dt><dd>{integers.format(BigInt(queue.refused_full))}</dd></div>
      <div><dt>p95 wait bucket</dt><dd>{waitLabel(writerWaitP95(queue.waits))}</dd></div>
      <div><dt>Producer frames synchronized</dt><dd>{integers.format(frames)}</dd></div>
      <div><dt>Successful producer synchronizations</dt><dd>{integers.format(syncs)}</dd></div>
    </dl>
    <SynchronizationDetails widths={widths} />
    <p>Wait samples cover direct and slot submissions that reached the writer, including retries. Synchronization counts cover new producer transactions, including slot and gateway writes.</p>
    {sources && <details>
      <summary>Ordered source batches</summary>
      <dl className="metrics">
        <div><dt>Source mailbox attempts</dt><dd>{integers.format(BigInt(sources.attempted))}</dd></div>
        <div><dt>Source admissions</dt><dd>{integers.format(BigInt(sources.admitted))}</dd></div>
        <div><dt>Source attempts started</dt><dd>{integers.format(BigInt(sources.began))}</dd></div>
        <div><dt>Source mailbox refusals</dt><dd>{integers.format(BigInt(sources.refused_full))}</dd></div>
        <div><dt>Source waiting / peak</dt><dd>{integers.format(BigInt(sources.waiting))} / {integers.format(BigInt(sources.peak_waiting))}</dd></div>
        <div><dt>Source p95 wait bucket</dt><dd>{waitLabel(writerWaitP95(sources.waits))}</dd></div>
      </dl>
      <p>These counts cover ordered source batches that try the mailbox, including retries and full-mailbox refusals. Read-only checks and requests rejected before trying the mailbox are excluded.</p>
    </details>}
  </>;
}

function IntervalMetrics({ value }: { value: ReturnType<typeof compareWriterPressure> }) {
  const { widths, frames, syncs } = synchronizationWidths(value.wal_data_syncs_by_width);
  const sources = value.source_queue;
  return <>
    <p role="status">Measured between reads at commits {value.from_commit} and {value.to_commit}.</p>
    <dl className="metrics">
      <div><dt>New admissions</dt><dd>{integers.format(BigInt(value.admitted))}</dd></div>
      <div><dt>Mailbox refusals during interval</dt><dd>{integers.format(BigInt(value.refused_full))}</dd></div>
      <div><dt>Attempts started</dt><dd>{integers.format(BigInt(value.started))}</dd></div>
      <div><dt>Waiting before / after</dt><dd>{integers.format(BigInt(value.waiting_before))} / {integers.format(BigInt(value.waiting_after))}</dd></div>
      <div><dt>Interval p95 wait bucket</dt><dd>{waitLabel(writerWaitP95(value.waits))}</dd></div>
      <div><dt>Producer frames synchronized during interval</dt><dd>{integers.format(frames)}</dd></div>
      <div><dt>Producer synchronizations during interval</dt><dd>{integers.format(syncs)}</dd></div>
    </dl>
    <details>
      <summary>Interval wait distribution</summary>
      <div className="table-scroll" tabIndex={0} role="region" aria-label="Interval wait distribution">
        <table>
          <thead><tr><th scope="col">Bucket</th><th scope="col">Attempts</th></tr></thead>
          <tbody>{value.waits.map((bucket) => <tr key={bucket.upper_micros ?? "long"}>
            <th scope="row">{waitLabel(bucket.upper_micros)}</th><td>{integers.format(BigInt(bucket.count))}</td>
          </tr>)}</tbody>
        </table>
      </div>
    </details>
    <SynchronizationDetails widths={widths} interval />
    <p>Started attempts can include requests already waiting at the baseline. Commit numbers can stay unchanged while the writer processes retries and queued work.</p>
    {sources && <details>
      <summary>Ordered source burst</summary>
      <dl className="metrics">
        <div><dt>New source mailbox attempts</dt><dd>{integers.format(BigInt(sources.attempted))}</dd></div>
        <div><dt>New source admissions</dt><dd>{integers.format(BigInt(sources.admitted))}</dd></div>
        <div><dt>Source attempts started during interval</dt><dd>{integers.format(BigInt(sources.started))}</dd></div>
        <div><dt>Source mailbox refusals during interval</dt><dd>{integers.format(BigInt(sources.refused_full))}</dd></div>
        <div><dt>Source waiting before / after</dt><dd>{integers.format(BigInt(sources.waiting_before))} / {integers.format(BigInt(sources.waiting_after))}</dd></div>
        <div><dt>Source interval p95 wait bucket</dt><dd>{waitLabel(writerWaitP95(sources.waits))}</dd></div>
      </dl>
    </details>}
  </>;
}

export function WriterPressurePanel({ client, cut, includeSources = false }: { client: LocalClient; cut: Cut; includeSources?: boolean }) {
  const [read, setRead] = useState<Read>();
  const [baseline, setBaseline] = useState<WriterPressure>();
  const active = useRef<AbortController | null>(null);
  const latest = useRef<WriterPressure | undefined>(undefined);
  useEffect(() => {
    latest.current = undefined;
    setRead(undefined);
    setBaseline(undefined);
    return () => active.current?.abort();
  }, [client, cut.instance_id, cut.run_id, includeSources]);

  async function inspect() {
    active.current?.abort();
    const attempt = new AbortController();
    active.current = attempt;
    setRead({ kind: "loading" });
    try {
      const previous = latest.current;
      const expected = previous && BigInt(previous.published_commit) > BigInt(cut.published_commit) ? previous : cut;
      const value = await client.writerPressure(expected, attempt.signal, includeSources);
      if (!attempt.signal.aborted) {
        if (previous) compareWriterPressure(previous, value);
        latest.current = value;
        setRead({ kind: "sample", value });
      }
    } catch (problem) {
      if (!attempt.signal.aborted) setRead({ kind: "error", message: problem instanceof Error &&
        problem.message.startsWith("Writer pressure observations") ? problem.message : "Writer pressure could not be read for this connection." });
    }
  }

  const sample = read?.kind === "sample" ? read.value : undefined;
  const interval = baseline && sample && baseline !== sample ? compareWriterPressure(baseline, sample) : undefined;

  return <section className="panel editor">
    <h2>Writer pressure</h2>
    <p>Check how long transactions wait for the writer and whether they share a WAL synchronization.</p>
    <button type="button" disabled={read?.kind === "loading"} onClick={() => void inspect()}>Read writer pressure</button>
    {read?.kind === "loading" && <p role="status">Reading writer pressure…</p>}
    {read?.kind === "error" && <p role="alert" className="error">{read.message}</p>}
    {sample && <WaitAndSync value={sample} />}
    {(sample || baseline) && <section aria-label="Writer pressure interval">
      <h3>Measure a traffic burst</h3>
      <p>Mark a baseline, run your workload, then read writer pressure again to see what changed.</p>
      <div className="editor-actions">
        {sample && <button type="button" disabled={baseline === sample} onClick={() => setBaseline(sample)}>{baseline ? "Replace baseline" : "Mark baseline"}</button>}
        {baseline && <button type="button" onClick={() => setBaseline(undefined)}>Clear baseline</button>}
      </div>
      {baseline && !interval && <p role="status">Baseline at commit {baseline.published_commit}. Read again after the workload.</p>}
      {interval && <IntervalMetrics value={interval} />}
    </section>}
  </section>;
}
