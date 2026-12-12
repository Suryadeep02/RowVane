import { useEffect, useRef, useState } from "react";
import type { Cut, LocalClient, WriterPressure } from "./client.ts";

type Read = { kind: "loading" | "error" } | { kind: "sample"; value: WriterPressure };
const integers = new Intl.NumberFormat();
const millis = new Intl.NumberFormat(undefined, { maximumFractionDigits: 3 });

function WaitAndSync({ value }: { value: WriterPressure }) {
  const queue = value.direct_queue;
  const started = BigInt(queue.admitted) - BigInt(queue.waiting);
  const p95 = (started * 95n + 99n) / 100n;
  let accumulated = 0n;
  const boundary = started > 0n ? queue.waits.find(({ count }) => (accumulated += BigInt(count)) >= p95)?.upper_micros : undefined;
  const p95Label = boundary === undefined ? "—" : boundary === null ? ">2,000 ms" : `≤${millis.format(boundary / 1_000)} ms`;
  const widths = value.wal_data_syncs_by_width.map((count, index) => ({ count: BigInt(count), frames: index + 1 }))
    .filter(({ count }) => count > 0n);
  const syncs = widths.reduce((total, { count }) => total + count, 0n);
  const frames = widths.reduce((total, { count, frames }) => total + count * BigInt(frames), 0n);

  return <>
    <p role="status">Read during this daemon run at published commit {value.published_commit}.</p>
    <dl className="metrics">
      <div><dt>Waiting to execute</dt><dd>{integers.format(BigInt(queue.waiting))}</dd></div>
      <div><dt>Peak waiting</dt><dd>{integers.format(BigInt(queue.peak_waiting))}</dd></div>
      <div><dt>Admitted attempts</dt><dd>{integers.format(BigInt(queue.admitted))}</dd></div>
      <div><dt>Mailbox refusals</dt><dd>{integers.format(BigInt(queue.refused_full))}</dd></div>
      <div><dt>p95 wait bucket</dt><dd>{p95Label}</dd></div>
      <div><dt>Producer frames synchronized</dt><dd>{integers.format(frames)}</dd></div>
      <div><dt>Successful producer synchronizations</dt><dd>{integers.format(syncs)}</dd></div>
    </dl>
    {widths.length > 0 && <details>
      <summary>Frames per synchronization</summary>
      <div className="table-scroll" tabIndex={0} role="region" aria-label="Data WAL synchronization widths">
        <table>
          <thead><tr><th scope="col">Frames</th><th scope="col">Successful synchronizations</th></tr></thead>
          <tbody>{widths.map(({ count, frames }) => <tr key={frames}>
            <th scope="row">{frames}</th><td>{integers.format(count)}</td>
          </tr>)}</tbody>
        </table>
      </div>
    </details>}
    <p>Wait samples cover direct and slot submissions that reached the writer, including retries. Synchronization counts cover new producer transactions, including slot and gateway writes.</p>
  </>;
}

export function WriterPressurePanel({ client, cut }: { client: LocalClient; cut: Cut }) {
  const [read, setRead] = useState<Read>();
  const active = useRef<AbortController | null>(null);
  useEffect(() => () => active.current?.abort(), []);

  async function inspect() {
    active.current?.abort();
    const attempt = new AbortController();
    active.current = attempt;
    setRead({ kind: "loading" });
    try {
      const value = await client.writerPressure(cut, attempt.signal);
      if (!attempt.signal.aborted) setRead({ kind: "sample", value });
    } catch {
      if (!attempt.signal.aborted) setRead({ kind: "error" });
    }
  }

  return <section className="panel editor">
    <h2>Writer pressure</h2>
    <p>Check how long transactions wait for the writer and whether they share a WAL synchronization.</p>
    <button type="button" disabled={read?.kind === "loading"} onClick={() => void inspect()}>Read writer pressure</button>
    {read?.kind === "loading" && <p role="status">Reading writer pressure…</p>}
    {read?.kind === "error" && <p role="alert" className="error">Writer pressure could not be read for this connection.</p>}
    {read?.kind === "sample" && <WaitAndSync value={read.value} />}
  </section>;
}
