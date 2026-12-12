import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import { readInterleavedTrials } from "./interleaved-trials.ts";
import type { InterleavedSeries, TrialFile } from "./interleaved-trials.ts";

const formatter = new Intl.NumberFormat(undefined, { maximumFractionDigits: 3 });
const signed = new Intl.NumberFormat(undefined, { maximumFractionDigits: 3, signDisplay: "exceptZero" });
const millis = (value: number) => `${formatter.format(value)} ms`;
const failures = {
  no_report: "No report was returned.",
  report_too_large: "The report exceeded its size limit.",
  invalid_report: "The report was unreadable.",
  report_mismatch: "The report had different workload settings.",
  exit_mismatch: "The exit status differed from the report.",
  timeout: "The trial timed out.",
  local_io: "The runner could not complete local file or process work.",
  interrupted: "The run was interrupted.",
};

function TrialResult({ entry }: { entry: TrialFile }) {
  if (entry.trial.status === "failed") return <span>{failures[entry.trial.failure]}</span>;
  if (entry.trial.status === "planned") return <span>Planned</span>;
  if (entry.trial.status === "running") return <span>Started. Outcome unavailable.</span>;
  if (entry.availability === "missing") return <span>Report file missing.</span>;
  if (entry.availability !== "verified") return <span>Report checksum or settings did not match.</span>;
  const { traffic, pacing } = entry.report;
  return <>
    <div>{traffic.accepted} of {traffic.offered} offered accepted</div>
    <div>{traffic.scheduled} scheduled{pacing && ` · ${pacing.missed_windows} missed`}</div>
    {traffic.refused > 0 && <div>{traffic.refused} refused</div>}
    <div>Accepted p99 {traffic.accepted_latency_ms ? millis(traffic.accepted_latency_ms.p99) : "—"}</div>
  </>;
}

function Difference({ single, grouped }: { single: TrialFile; grouped: TrialFile }) {
  if (single.availability !== "verified" || grouped.availability !== "verified") return <span>—</span>;
  const a = single.report;
  const b = grouped.report;
  if (a.platform.system !== b.platform.system || a.platform.architecture !== b.platform.architecture) {
    return <span>Different recorded platforms</span>;
  }
  if (!a.traffic.accepted_latency_ms || !b.traffic.accepted_latency_ms) return <span>—</span>;
  return <span>{signed.format(b.traffic.accepted_latency_ms.p99 - a.traffic.accepted_latency_ms.p99)} ms</span>;
}

function Results({ selected }: { selected: InterleavedSeries }) {
  const { workload, daemon_sha256, series_id } = selected.manifest;
  const pairs = Array.from({ length: selected.trials.length / 2 }, (_, index) => {
    const first = selected.trials[2 * index]!;
    const second = selected.trials[2 * index + 1]!;
    return first.trial.mode === "single" ? { single: first, grouped: second } : { single: second, grouped: first };
  });
  const verified = selected.trials.filter(({ availability }) => availability === "verified").length;
  return <>
    <p role="status">Verified {verified} of {selected.trials.length} trial reports against the manifest.</p>
    <p>{formatter.format(workload.rows)} seed rows, {workload.writers} writers, {workload.batches_per_writer} batches per writer and {workload.changes_per_batch} changes per batch.
      {workload.arrivals_per_second !== null && ` Target ${formatter.format(workload.arrivals_per_second)} arrivals per second.`}</p>
    <div className="table-scroll" tabIndex={0} role="region" aria-label="Interleaved trial results">
      <table>
        <caption>Paired admission and run-level p99</caption>
        <thead><tr><th scope="col">Pair</th><th scope="col">Single sync</th><th scope="col">Group sync</th>
          <th scope="col">p99 difference (group minus single)</th></tr></thead>
        <tbody>{pairs.map(({ single, grouped }) => <tr key={single.trial.pair}>
          <th scope="row">{single.trial.pair}</th><td><TrialResult entry={single} /></td><td><TrialResult entry={grouped} /></td>
          <td><Difference single={single} grouped={grouped} /></td>
        </tr>)}</tbody>
      </table>
    </div>
    <p>Read each p99 difference alongside the offered, accepted and missed counts for the pair.</p>
    <details><summary>Trial identifiers</summary>
      <p className="result-instance">Series ID <code>{series_id}</code></p>
      <p className="result-instance">Recorded daemon SHA-256 <code>{daemon_sha256}</code></p>
    </details>
  </>;
}

export function InterleavedTrialsPanel() {
  const [selected, setSelected] = useState<InterleavedSeries>();
  const [pending, setPending] = useState(false);
  const [problem, setProblem] = useState("");
  const sequence = useRef(0);
  const picker = useRef<HTMLInputElement>(null);

  function clear() {
    sequence.current += 1;
    setSelected(undefined);
    setPending(false);
    setProblem("");
  }

  async function select(event: ChangeEvent<HTMLInputElement>) {
    const input = event.currentTarget;
    const files = Array.from(input.files ?? []);
    input.value = "";
    if (!files.length) return;
    clear();
    const attempt = sequence.current;
    setPending(true);
    try {
      const result = await readInterleavedTrials(files);
      if (attempt === sequence.current) setSelected(result);
    } catch (error) {
      if (attempt === sequence.current) setProblem(error instanceof Error ? error.message : "Unable to read the trial series.");
    } finally {
      if (attempt === sequence.current) setPending(false);
    }
  }

  return <section className="panel editor">
    <h2>Interleaved trial series</h2>
    <p>Open the manifest and original reports from <code>run_capacity_trials.py</code>.</p>
    <label htmlFor="interleaved-trials">Open series.json and trial reports</label>
    <input ref={picker} id="interleaved-trials" type="file" accept=".json,application/json" multiple onChange={(event) => void select(event)} />
    {pending && <p role="status">Checking trial files…</p>}
    {problem && <p role="alert" className="error">{problem}</p>}
    {(selected || pending) && <button type="button" onClick={() => { clear(); picker.current?.focus(); }}>Clear trial series</button>}
    {selected && <Results selected={selected} />}
  </section>;
}
