import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import { parseRecordedTrace, RECORDED_TRACE_BYTES } from "./recorded-trace.ts";
import type { RecordedTrace } from "./recorded-trace.ts";

const arrangements = {
  old_left: "Previous left arrangement",
  old_right: "Previous right arrangement",
  delta_right: "Right input delta",
};

export function RecordedInspector() {
  const [report, setReport] = useState<RecordedTrace | null>(null);
  const [position, setPosition] = useState(0);
  const [error, setError] = useState("");
  const selectedFile = useRef(0);
  const selected = report?.steps[position];

  async function open(event: ChangeEvent<HTMLInputElement>) {
    const input = event.currentTarget;
    const file = input.files?.[0];
    input.value = "";
    if (!file) return;
    const attempt = ++selectedFile.current;
    setError("");
    try {
      if (file.size > RECORDED_TRACE_BYTES) throw new Error("The recorded trace exceeds 512 KiB.");
      const parsed = parseRecordedTrace(await file.text());
      if (attempt === selectedFile.current) {
        setReport(parsed);
        setPosition(0);
      }
    } catch (problem) {
      if (attempt === selectedFile.current) {
        setError(problem instanceof Error ? problem.message : "The recorded trace could not be opened.");
      }
    }
  }

  return (
    <section className="panel editor">
      <h2>Recorded synthetic operator trace</h2>
      <p>Load an execution of the built-in revenue example in memory. Recorded cuts belong to this replay.</p>
      <details>
        <summary>Generate the revenue trace</summary>
        <pre>target/debug/rowvane-daemon demo-trace --sample revenue &gt; revenue-trace.json</pre>
      </details>
      <label htmlFor="recorded-trace-file">Open recorded revenue trace</label>
      <input id="recorded-trace-file" type="file" accept=".json,application/json" onChange={(event) => void open(event)} />
      {error && <p role="alert" className="error">{error}</p>}
      {report && selected && <>
        <label htmlFor="recorded-step">Recorded step</label>
        <select id="recorded-step" value={position} onChange={(event) => setPosition(Number(event.target.value))}>
          {report.steps.map((step, index) => <option key={step.commit} value={index}>{step.label}</option>)}
        </select>
        <p>Recorded commit {selected.commit} · View generation {report.view_generation} · {selected.work_units} charged work units</p>
        {selected.observation.omitted_records !== "0" &&
          <p>{selected.observation.omitted_records} records omitted by the capture bound.</p>}
        <ol className="recorded-list">
          {selected.observation.records.map((item, index) => (
            <li key={index}>
              {item.phase === "source_change" ? <>
                <strong>Source change in {report.tables.find((table) => table.table_id === item.table_id)?.name}</strong>
                <p>Key <code>{JSON.stringify(item.key)}</code></p>
                <p>Before <code>{JSON.stringify(item.before)}</code></p>
                <p>After <code>{JSON.stringify(item.after)}</code></p>
              </> : item.phase === "join_probe" ? <>
                <strong>Join probe</strong>
                <p>{arrangements[item.arrangement]} · {item.matched_distinct_rows} distinct matching rows</p>
                <p>Key <code>{JSON.stringify(item.key)}</code></p>
              </> : <>
                <strong>{item.operator} delta · {item.weight.startsWith("-") ? item.weight : "+" + item.weight}</strong>
                <p><code>{JSON.stringify(item.row)}</code></p>
              </>}
            </li>
          ))}
        </ol>
        <details><summary>Recorded result at commit {selected.commit}</summary>
          <pre>{JSON.stringify(selected.result_rows, null, 2)}</pre>
        </details>
        <p className="result-instance">Fixture SHA-256 <span className="numeric">{report.fixture_sha256}</span></p>
        {report.daemon_sha256 && <p className="result-instance">Executable SHA-256 <span className="numeric">{report.daemon_sha256}</span></p>}
      </>}
    </section>
  );
}
