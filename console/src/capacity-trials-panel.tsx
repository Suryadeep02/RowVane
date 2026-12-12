import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import { compareTrialSeries, readTrialSeries, summarizeTrials, trialMismatchMessages } from "./capacity-trials.ts";
import type { CapacityTrialSeries, TrialSummary } from "./capacity-trials.ts";

type Selection = { names: string[]; reports: CapacityTrialSeries };
const format = new Intl.NumberFormat(undefined, { maximumFractionDigits: 3 });
const number = (value: number) => format.format(value);
const millis = (value: number) => `${number(value)} ms`;
const mode = (selection: Selection) => selection.reports[0].profile.group_commit ? "Group sync" : "Single sync";

function SelectTrials({ grouped, value, onChange }: { grouped: boolean; value?: Selection; onChange: (selection?: Selection) => void }) {
  const input = useRef<HTMLInputElement>(null);
  const generation = useRef(0);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const name = grouped ? "group-sync" : "single-sync";
  const id = `trials-${name}`;

  function clear() {
    generation.current += 1;
    onChange(undefined);
    setPending(false);
    setError("");
  }

  async function select(event: ChangeEvent<HTMLInputElement>) {
    const control = event.currentTarget;
    const files = Array.from(control.files ?? []);
    control.value = "";
    if (!files.length) return;
    clear();
    const attempt = generation.current;
    setPending(true);
    try {
      const reports = await readTrialSeries(files, grouped);
      if (attempt === generation.current) onChange({ names: files.map((file) => file.name), reports });
    } catch (problem) {
      if (attempt === generation.current) setError(problem instanceof Error ? problem.message : "The reports could not be opened.");
    } finally {
      if (attempt === generation.current) setPending(false);
    }
  }

  return <div className="editor">
    <label htmlFor={id}>Open {name} runs</label>
    <input id={id} ref={input} type="file" accept=".json,application/json" multiple onChange={(event) => void select(event)} />
    {pending && <p role="status">Reading {name} reports…</p>}
    {error && <p role="alert" className="error">{error}</p>}
    {value && <p role="status">Loaded {value.reports.length} {name} runs.</p>}
    {(value || pending) && <button type="button" onClick={() => { clear(); input.current?.focus(); }}>Clear {name} runs</button>}
  </div>;
}

function timing(value: TrialSummary["p99"], runs: number) {
  if (!value) return "—";
  const text = `${millis(value.median)} (${number(value.min)}–${millis(value.max)})`;
  return value.n === runs ? text : `${text}, ${value.n} of ${runs} runs measured`;
}

function TrialSummaryTable({ selections }: { selections: Selection[] }) {
  const cohorts = selections.map((selection) => ({ name: mode(selection), summary: summarizeTrials(selection.reports) }));
  const hasPaced = cohorts.some(({ summary }) => summary.admission.missed !== null);
  const hasProfile = cohorts.some(({ summary }) => summary.writerCheckpoint !== null);
  const rows: { label: string; value: (summary: TrialSummary) => string }[] = [
    { label: "Recorded runs", value: (summary) => number(summary.n) },
    { label: "Accepted / offered", value: ({ admission }) => `${number(admission.accepted)} / ${number(admission.offered)}` },
    { label: "Accepted / scheduled", value: ({ admission }) => `${number(admission.accepted)} / ${number(admission.scheduled)}` },
    { label: "Refused requests", value: ({ admission }) => number(admission.refused) },
    ...(hasPaced ? [{ label: "Missed arrival windows", value: ({ admission }: TrialSummary) =>
      admission.missed === null ? "—" : number(admission.missed) }] : []),
    { label: "Run-level accepted p99", value: (summary) => timing(summary.p99, summary.n) },
    { label: "Checkpoint command", value: (summary) => timing(summary.checkpoint, summary.n) },
    ...(hasProfile ? [{ label: "Writer checkpoint", value: (summary: TrialSummary) => timing(summary.writerCheckpoint, summary.n) }] : []),
    { label: "Restart to ready", value: (summary) => timing(summary.restart, summary.n) },
  ];
  if (hasPaced) rows.push({ label: "Frames per producer synchronization", value: ({ producerSyncs }) => {
    const width = producerSyncs?.framesPerSync;
    return producerSyncs && width != null ? `${number(width)} (${number(producerSyncs.frames)} frames / ${number(producerSyncs.syncs)} syncs)` : "—";
  } });
  return <div className="table-scroll" tabIndex={0} role="region" aria-label="Repeated trial measurements">
    <table>
      <caption>Totals and run-level medians with range</caption>
      <thead><tr><th scope="col">Measurement</th>{cohorts.map(({ name }) => <th scope="col" key={name}>{name}</th>)}</tr></thead>
      <tbody>{rows.map(({ label, value }) => <tr key={label}>
        <th scope="row">{label}</th>{cohorts.map(({ name, summary }) => <td className="numeric" key={name}>{value(summary)}</td>)}
      </tr>)}</tbody>
    </table>
  </div>;
}

function RawTrials({ selection }: { selection: Selection }) {
  const paced = selection.reports[0].pacing !== undefined;
  const label = `${mode(selection)} reports`;
  return <details>
    <summary>{label}</summary>
    <div className="table-scroll" tabIndex={0} role="region" aria-label={label}>
      <table>
        <thead><tr><th scope="col">File</th><th scope="col">Offered</th><th scope="col">Accepted</th><th scope="col">Refused</th>
          {paced && <th scope="col">Missed windows</th>}<th scope="col">Accepted p99</th>
          <th scope="col">Checkpoint command</th><th scope="col">Restart to ready</th></tr></thead>
        <tbody>{selection.reports.map((run, index) => <tr key={index}>
          <th scope="row" className="result-instance">{selection.names[index]}</th>
          <td>{number(run.traffic.offered)}</td><td>{number(run.traffic.accepted)}</td><td>{number(run.traffic.refused)}</td>
          {paced && <td>{run.pacing ? number(run.pacing.missed_windows) : "—"}</td>}
          <td>{run.traffic.accepted_latency_ms ? millis(run.traffic.accepted_latency_ms.p99) : "—"}</td>
          <td>{millis(run.milliseconds.checkpoint)}</td><td>{millis(run.milliseconds.restart_ready)}</td>
        </tr>)}</tbody>
      </table>
    </div>
  </details>;
}

export function CapacityTrialsPanel() {
  const [single, setSingle] = useState<Selection>();
  const [grouped, setGrouped] = useState<Selection>();
  const mismatch = single && grouped && compareTrialSeries(single.reports, grouped.reports);
  return <section className="panel editor">
    <h2>Repeated capacity trials</h2>
    <p>Select two to five files per sync mode. Use the same daemon build, machine and filesystem when collecting the reports.</p>
    <SelectTrials grouped={false} value={single} onChange={setSingle} />
    <SelectTrials grouped value={grouped} onChange={setGrouped} />
    {mismatch && <p role="status">{trialMismatchMessages[mismatch]} Each selection is shown on its own.</p>}
    {single && grouped && !mismatch ? <TrialSummaryTable selections={[single, grouped]} /> : <>
      {single && <TrialSummaryTable selections={[single]} />}
      {grouped && <TrialSummaryTable selections={[grouped]} />}
    </>}
    {(single || grouped) && <p>Each latency median uses the p99 values reported for individual runs. Read it alongside the admission totals.</p>}
    {single && <RawTrials selection={single} />}
    {grouped && <RawTrials selection={grouped} />}
  </section>;
}
