import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import { capacityComparison, readCapacityReport } from "./capacity-report.ts";
import type { CapacityReport } from "./capacity-report.ts";
import { buildCapacityGuidance } from "./capacity-guidance.ts";
import { checkpointMillis, checkpointTimes } from "./checkpoint-profile.ts";
import { downloadJson } from "./download-json.ts";
import { writerWaitP95 } from "./writer-wait.ts";

type LoadedReport = { report: CapacityReport; name: string };
type Metric = { label: string; value: (report: CapacityReport) => string };
type ReportList = [CapacityReport] | [CapacityReport, CapacityReport];

const formatNumber = new Intl.NumberFormat(undefined, { maximumFractionDigits: 3 });
const count = (value: number) => formatNumber.format(value);
const milliseconds = (value: number | undefined) => value === undefined ? "—" : `${count(value)} ms`;
const bytes = (value: number) => `${count(value)} B`;
const mode = (report: CapacityReport) => report.profile.group_commit ? "Group sync" : "Single sync";

const workloads: Metric[] = [
  { label: "Seed rows", value: (report) => count(report.profile.rows) },
  { label: "Independent writers", value: (report) => count(report.profile.writers) },
  { label: "Batches per writer", value: (report) => count(report.profile.batches_per_writer) },
  { label: "Changes per batch", value: (report) => count(report.profile.changes_per_batch) },
];
const scheduledWorkload: Metric[] = [
  ...workloads,
  { label: "Target arrivals per second", value: (report) => report.pacing ? count(report.profile.arrivals_per_second) : "—" },
];
const traffic: Metric[] = [
  { label: "Scheduled batches", value: (report) => count(report.traffic.scheduled) },
  { label: "Offered batches", value: (report) => count(report.traffic.offered) },
  { label: "Accepted batches", value: (report) => count(report.traffic.accepted) },
  { label: "Refused batches", value: (report) => count(report.traffic.refused) },
  { label: "Unattempted batches", value: (report) => count(report.traffic.unattempted) },
  { label: "Accepted latency p50", value: (report) => milliseconds(report.traffic.accepted_latency_ms?.p50) },
  { label: "Accepted latency p95", value: (report) => milliseconds(report.traffic.accepted_latency_ms?.p95) },
  { label: "Accepted latency p99", value: (report) => milliseconds(report.traffic.accepted_latency_ms?.p99) },
  { label: "Seed time", value: (report) => milliseconds(report.milliseconds.seed) },
  { label: "Traffic, reader and checkpoint", value: (report) => milliseconds(report.milliseconds.traffic_with_reader_and_checkpoint) },
  { label: "Checkpoint command", value: (report) => milliseconds(report.milliseconds.checkpoint) },
  { label: "Restart to ready", value: (report) => milliseconds(report.milliseconds.restart_ready) },
];
const writerTiming: Metric[] = [
  ...checkpointTimes.map(({ label, nanos }) => ({ label, value: (report: CapacityReport) =>
    checkpointMillis(report.checkpoint_profile ? nanos(report.checkpoint_profile) : null) })),
  { label: "Candidate verification", value: (report) => {
    const profile = report.checkpoint_profile;
    if (!profile) return "—";
    if (profile.already_current) return "Already current";
    return profile.phases.candidate?.verification === "digest" ? "Digest" : "Reconstructed";
  } },
];
const arrivalTiming: Metric[] = [
  { label: "Missed arrival windows", value: (report) => report.pacing ? count(report.pacing.missed_windows) : "—" },
  { label: "Windows skipped after refusal", value: (report) => report.pacing ? count(report.pacing.unattempted_after_refusal) : "—" },
  { label: "Maximum late offer", value: (report) => milliseconds(report.pacing?.max_offer_lateness_ns == null ? undefined : report.pacing.max_offer_lateness_ns / 1e6) },
  { label: "Mailbox attempts admitted", value: (report) => report.pacing ? count(report.pacing.writer_pressure.admitted) : "—" },
  { label: "Mailbox refusals", value: (report) => report.pacing ? count(report.pacing.writer_pressure.refused_full) : "—" },
  { label: "p95 wait bucket", value: (report) => {
    const boundary = report.pacing && writerWaitP95(report.pacing.writer_pressure.waits);
    return boundary === null ? ">2,000 ms" : boundary === undefined ? "—" : `≤${milliseconds(boundary / 1_000)}`;
  } },
  { label: "Successful producer synchronizations", value: (report) => report.pacing
    ? count(report.pacing.writer_pressure.wal_data_syncs_by_width.reduce((sum, n) => sum + n, 0)) : "—" },
];
const recovery: Metric[] = [
  { label: "Pinned commit", value: (report) => report.cuts.pinned },
  { label: "Checkpoint commit", value: (report) => report.cuts.checkpoint },
  { label: "Final commit", value: (report) => report.cuts.final },
  { label: "Recovered commit", value: (report) => report.cuts.recovered },
  { label: "Seed result groups", value: (report) => count(report.verified.seed_groups) },
  { label: "Final result groups", value: (report) => count(report.verified.final_groups) },
  { label: "Replayed WAL frames", value: (report) => count(report.verified.replayed_frames) },
  { label: "Recovered writer receipts", value: (report) => count(report.verified.recovered_receipts) },
  { label: "Old read lease retired", value: () => "Yes" },
  { label: "Native child peak RSS", value: (report) => bytes(report.native_child_peak_rss_bytes) },
  { label: "Active WAL at pinned cut", value: (report) => bytes(report.storage.pinned_active_wal_bytes) },
  { label: "Active WAL at final cut", value: (report) => bytes(report.storage.final_active_wal_bytes) },
  { label: "Engine files after recovery", value: (report) => bytes(report.storage.engine_bytes) },
];

const mismatch = {
  incomplete: "Compare sync modes after both runs accept every scheduled batch.",
  workload: "These runs recorded different workloads. Inspect each result below.",
  platform: "These runs recorded different operating systems or architectures. Inspect each result below.",
  same_mode: "Choose one single-sync run and one group-sync run to compare modes.",
};

function ReportInput({ slot, value, onChange }: {
  slot: "first" | "second"; value: LoadedReport | undefined; onChange: (value?: LoadedReport) => void;
}) {
  const [problem, setProblem] = useState("");
  const [pending, setPending] = useState(false);
  const attempt = useRef(0);
  const input = useRef<HTMLInputElement>(null);
  const id = `capacity-${slot}`;
  const label = slot === "first" ? "Open a capacity report" : "Open a second capacity report";

  function clear() {
    attempt.current += 1;
    onChange(undefined);
    setProblem("");
    setPending(false);
  }

  async function load(event: ChangeEvent<HTMLInputElement>) {
    const input = event.currentTarget;
    const file = input.files?.[0];
    input.value = "";
    if (!file) return;
    clear();
    const selection = attempt.current;
    setPending(true);
    try {
      const report = await readCapacityReport(file);
      if (selection === attempt.current) onChange({ report, name: file.name });
    } catch (error) {
      if (selection === attempt.current) {
        setProblem(error instanceof Error ? error.message : "The capacity rehearsal report could not be opened.");
      }
    } finally {
      if (selection === attempt.current) setPending(false);
    }
  }

  return <div className="editor">
    <label htmlFor={id}>{label}</label>
    <input ref={input} id={id} type="file" accept=".json,application/json" onChange={(event) => void load(event)} />
    {pending && <p role="status">Reading report…</p>}
    {problem && <p className="error" role="alert">{problem}</p>}
    {value && <p className="result-instance" role="status">{mode(value.report)} report loaded from {value.name}.</p>}
    {(value || pending) && <button type="button" onClick={() => {
      clear();
      input.current?.focus();
    }}>Clear {slot} report</button>}
  </div>;
}

function MetricsTable({ title, metrics, reports }: { title: string; metrics: Metric[]; reports: CapacityReport[] }) {
  return <div className="table-scroll" tabIndex={0} role="region" aria-label={title}>
    <table>
      <caption>{title}</caption>
      <thead><tr><th scope="col">Observation</th>{reports.map((report) => <th key={mode(report)} scope="col">{mode(report)}</th>)}</tr></thead>
      <tbody>{metrics.map(({ label, value }) => <tr key={label}>
        <th scope="row">{label}</th>{reports.map((report) => <td key={mode(report)} className="numeric">{value(report)}</td>)}
      </tr>)}</tbody>
    </table>
  </div>;
}

function ReportDetails({ title, reports }: { title: string; reports: ReportList }) {
  const { platform, traffic: { refusals, accepted } } = reports[0];
  const paced = reports[0].pacing !== undefined;
  return <section className="editor" aria-label={title}>
    <h3>{title}</h3>
    <p>Recorded on {platform.system === "Darwin" ? "macOS" : platform.system} {platform.architecture}.</p>
    <MetricsTable title="Synthetic workload" metrics={paced ? scheduledWorkload : workloads} reports={reports} />
    <MetricsTable title="Write admission and timing" metrics={traffic} reports={reports} />
    {paced && <>
      <MetricsTable title="Scheduled arrivals and writer pressure" metrics={arrivalTiming} reports={reports} />
      <p>The paced fields cover scheduled traffic. A separate write after that interval proved recovery of the WAL suffix.</p>
    </>}
    {reports.some((report) => report.checkpoint_profile) && <details>
      <summary>Writer checkpoint timings</summary>
      <MetricsTable title="Writer checkpoint phases" metrics={writerTiming} reports={reports} />
    </details>}
    {refusals.length > 0 && <>
      <p>{accepted === 0 && "No accepted latency was recorded. "}Each refused writer stopped offering batches after its first refusal.</p>
      <ul>{refusals.map(({ code, http_status }, index) => <li key={index}><code>{code}</code> (HTTP {http_status})</li>)}</ul>
    </>}
    <details>
      <summary>Recovery and storage details</summary>
      <MetricsTable title="Recovery and storage" metrics={recovery} reports={reports} />
    </details>
    <details>
      <summary>Choose a follow-up experiment</summary>
      <p>Download the workload and selected numbers, then run the local helper. The summary leaves out filenames, platform, commit identifiers and rows.</p>
      <button type="button" onClick={() => downloadJson("rowvane-capacity-summary.json", buildCapacityGuidance(reports[0], reports[1]))}>
        Download capacity summary
      </button>
      <pre>python3 examples/guide_capacity.py --summary rowvane-capacity-summary.json</pre>
    </details>
  </section>;
}

export function CapacityEvidence() {
  const [first, setFirst] = useState<LoadedReport>();
  const [second, setSecond] = useState<LoadedReport>();
  const pair = first && second ? [first.report, second.report] as const : undefined;
  const comparison = pair && capacityComparison(...pair);

  return <section className="panel editor">
    <h2>Capacity rehearsal reports</h2>
    <p>Open a JSON report from <code>capacity_rehearsal.py</code> to inspect the synthetic workload, accepted write latency and recorded recovery. The browser reads the file locally.</p>
    <details>
      <summary>Run the rehearsal</summary>
      <pre>python3 examples/capacity_rehearsal.py --daemon /path/to/rowvane-daemon &gt; capacity.json</pre>
      <p>Repeat with <code>--group-commit</code> to compare sync modes. Keep the daemon build, machine and filesystem the same. These reports record a single synthetic run, with no production throughput estimate.</p>
      <p>Add <code>--include-checkpoint-profile</code> to record the writer's checkpoint phases separately from the full command time.</p>
      <p>Add <code>--arrivals-per-second</code> to set a target aggregate arrival rate and see missed request windows across a run that checkpoints.</p>
    </details>
    <ReportInput slot="first" value={first} onChange={setFirst} />
    <ReportInput slot="second" value={second} onChange={setSecond} />
    {pair && comparison === "comparable" ? <>
      <p role="status">{pair[0].pacing ? "Both runs recorded the same target arrival schedule, workload, operating system and architecture. Compare missed windows alongside accepted latency." :
        "Both runs accepted all scheduled batches and recorded the same workload, operating system and architecture."} Use the same machine, daemon build and filesystem to judge timing differences.</p>
      <ReportDetails title="Sync mode comparison" reports={pair[0].profile.group_commit ? [pair[1], pair[0]] : [...pair]} />
    </> : <>
      {comparison && comparison !== "comparable" && <p role="status">{mismatch[comparison]}</p>}
      {first && <ReportDetails title="First report" reports={[first.report]} />}
      {second && <ReportDetails title="Second report" reports={[second.report]} />}
    </>}
  </section>;
}
