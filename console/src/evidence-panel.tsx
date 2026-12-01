import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import type { Cut, Snapshot } from "./client.ts";
import { evidenceState, INDEPENDENT_REPORT_BYTES, liveEvidence, parseIndependentReport } from "./evidence.ts";
import type { EvidenceState, IndependentReport } from "./evidence.ts";

const stateText: Record<EvidenceState, string> = {
  unavailable: "Select a materialized view to inspect its published cut.",
  unchecked: "This snapshot is unchecked.",
  stale: "Comparison stale for the current workspace. Check the run, commit and view generation.",
  unverified: "The recorded rows differ from the authenticated snapshot for this cut.",
  matched: "The recorded DuckDB result matches this snapshot’s exact typed rows.",
  mismatch: "The independent comparison disagreed with this snapshot.",
  checker_failed: "DuckDB did not complete the check for this snapshot.",
};

function downloadJson(filename: string, value: unknown) {
  const link = document.createElement("a");
  const url = URL.createObjectURL(new Blob([JSON.stringify(value, null, 2) + "\n"], { type: "application/json" }));
  link.href = url;
  link.download = filename;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1_000);
}

export function EvidencePanel({ snapshot, latest, connected, traceUncertain }: {
  snapshot?: Snapshot; latest: Cut; connected: boolean; traceUncertain: boolean;
}) {
  const [report, setReport] = useState<IndependentReport | null>(null);
  const [problem, setProblem] = useState("");
  const selection = useRef(0);
  const state = evidenceState(snapshot, latest, connected, report);

  async function loadReport(event: ChangeEvent<HTMLInputElement>) {
    const input = event.currentTarget;
    const file = input.files?.[0];
    input.value = "";
    if (!file) return;
    const attempt = ++selection.current;
    setProblem("");
    try {
      if (file.size > INDEPENDENT_REPORT_BYTES) throw new Error("The comparison report exceeds 32 KiB.");
      const checked = await parseIndependentReport(await file.text());
      if (attempt === selection.current) setReport(checked);
    } catch (error) {
      if (attempt === selection.current) {
        setProblem(error instanceof Error ? error.message : "The comparison report could not be opened.");
      }
    }
  }

  return <>
    <section className="panel">
      <h2>Inspected snapshot</h2>
      <p role="status">{stateText[state]}</p>
      {traceUncertain && <p>Restart the live trace to resume current-cut checks.</p>}
      {snapshot && <>
        <dl className="metrics">
          <div><dt>Snapshot commit</dt><dd>{snapshot.published_commit}</dd></div>
          <div><dt>Latest observed commit</dt><dd>{latest.published_commit}</dd></div>
          <div><dt>View generation</dt><dd>{snapshot.generation}</dd></div>
        </dl>
        <p className="result-instance">Engine instance <span className="numeric">{snapshot.instance_id}</span></p>
        <p className="result-instance">Run <span className="numeric">{snapshot.run_id}</span></p>
        <p className="result-instance">View <span className="numeric">{snapshot.view_id}</span></p>
        <button type="button" onClick={() => downloadJson("rowvane-snapshot-metadata.json", liveEvidence(snapshot, state))}>
          Download snapshot metadata
        </button>
      </>}
    </section>
    <section className="panel editor">
      <h2>Recorded independent comparison</h2>
      <label htmlFor="independent-report">Open recorded DuckDB comparison</label>
      <input id="independent-report" type="file" accept=".json,application/json"
        onChange={(event) => void loadReport(event)} />
      {problem && <p className="error" role="alert">{problem}</p>}
      {report && <>
        <p role="status">
          Recorded DuckDB comparison {report.comparison.status.replaceAll("_", " ")} at commit {report.cut.published_commit},
          {" "}generation {report.cut.generation}.
        </p>
        <p className="result-instance">Recorded instance <span className="numeric">{report.cut.instance_id}</span></p>
        <p className="result-instance">Recorded run <span className="numeric">{report.cut.run_id}</span></p>
        <p>Recovery and checker provenance comes from the selected local file.</p>
        {report.comparison.status === "checker_failed" ? <p className="numeric">{report.comparison.code}</p> :
          <details><summary>Recorded typed results</summary>
            <h3>DuckDB {report.comparison.checker_version}</h3>
            <pre>{JSON.stringify(report.comparison.expected_rows, null, 2)}</pre>
            <h3>Recovered engine</h3>
            <pre>{JSON.stringify(report.comparison.observed_rows, null, 2)}</pre>
          </details>}
        <button type="button" onClick={() => downloadJson("rowvane-recorded-revenue-comparison.json", report)}>
          Download recorded synthetic evidence
        </button>
      </>}
    </section>
  </>;
}
