import { useLayoutEffect, useRef, useState } from "react";
import { ApiFailure, sourceReadinessContinues, validInt64 } from "./client.ts";
import type { Cut, LocalClient, SourceProgressInventory, SourceReadiness, SourceReadinessDetails, SourceSummary } from "./client.ts";
import { diagnoseReadiness } from "./readiness-diagnosis.ts";
import type { Diagnosis } from "./readiness-diagnosis.ts";
import { ReadinessDiagnosisPanel } from "./readiness-diagnosis-panel.tsx";
import {
  draftFromSourceRequirements, makeSourceRequirements, readSourceRequirementsFile, requirementsBindingMatches, validSourceOffset,
} from "./source-requirements.ts";
import type { RequirementsDraft } from "./source-requirements.ts";

const emptyDraft: RequirementsDraft = { offsets: [], watermarks: [] };

function sameSession(left: Cut, right: Cut): boolean {
  return left.instance_id === right.instance_id && left.run_id === right.run_id;
}

export function SourceRequirementsPanel({ client, cut, names, readinessAvailable, diagnosisAvailable, rollingAvailable }: {
  client: LocalClient;
  cut: Cut;
  names: ReadonlyMap<string, string>;
  readinessAvailable: boolean;
  diagnosisAvailable: boolean;
  rollingAvailable: boolean;
}) {
  const [open, setOpen] = useState(false);
  const [inventory, setInventory] = useState<SourceProgressInventory>();
  const [sourceId, setSourceId] = useState("");
  const [draft, setDraft] = useState<RequirementsDraft>(emptyDraft);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  const [readiness, setReadiness] = useState<SourceReadiness>();
  const [diagnosis, setDiagnosis] = useState<{ observed: SourceReadiness; result: Diagnosis }>();
  const [bindingMoved, setBindingMoved] = useState(false);
  const selected = inventory?.sources.find((source) => source.source_id === sourceId);
  const clock = inventory?.clocks.find((entry) => entry.source_id === sourceId)?.clock;
  const rolling = rollingAvailable ? inventory?.rolling_clocks?.find((entry) => entry.source_id === sourceId) : undefined;
  const request = useRef<AbortController | undefined>(undefined);
  const latestAccepted = useRef<Cut | undefined>(undefined);
  const lastReadiness = useRef<SourceReadiness | undefined>(undefined);
  const lastDiagnosis = useRef<SourceReadinessDetails | undefined>(undefined);
  const fileInput = useRef<HTMLInputElement>(null);
  const current = useRef({ client, cut });
  current.current = { client, cut };
  const stale = bindingMoved || (inventory !== undefined && !sameSession(inventory, cut));
  const rollingTargets = draft.rolling ?? [];
  const count = draft.offsets.length + draft.watermarks.length + rollingTargets.length;
  const valid = count > 0 && draft.offsets.every((target) => validSourceOffset(target.minimum)) &&
    draft.watermarks.every((target) => validInt64(target.minimum)) &&
    (!rollingTargets.length || rollingAvailable && rollingTargets.every((target) => validInt64(target.minimum)));
  const shownReadiness = readiness && sameSession(readiness, cut) &&
    BigInt(readiness.published_commit) >= BigInt(cut.published_commit) ? readiness : undefined;
  const shownDiagnosis = diagnosis && sameSession(diagnosis.observed, cut) && !stale ? diagnosis.result : undefined;

  useLayoutEffect(() => {
    setPending(false);
    return () => {
      request.current?.abort();
      request.current = undefined;
    };
  }, [client, cut.instance_id, cut.run_id]);

  async function read(action: "start" | "download" | "open" | "check" | "diagnose", file?: File) {
    if (request.current || ((action === "download" || action === "check" || action === "diagnose") && (!inventory || stale || !valid))) return;
    const controller = new AbortController();
    request.current = controller;
    setPending(true);
    setError("");
    setMessage("");
    setReadiness(undefined);
    setDiagnosis(undefined);
    const expected = inventory && sameSession(inventory, cut) &&
      BigInt(inventory.published_commit) > BigInt(cut.published_commit) ? inventory : cut;
    const accept = (observed: Cut) => {
      if (controller.signal.aborted || current.current.client !== client || !sameSession(observed, current.current.cut)) return false;
      const previous = latestAccepted.current;
      if (BigInt(observed.published_commit) < BigInt(current.current.cut.published_commit) ||
          (previous && sameSession(previous, observed) && BigInt(observed.published_commit) < BigInt(previous.published_commit))) {
        throw new ApiFailure("SOURCE_REQUIREMENTS_STALE");
      }
      return true;
    };
    try {
      if (action === "diagnose" && inventory) {
        const observed = await client.diagnoseSourceRequirements(makeSourceRequirements(inventory, draft), inventory, controller.signal);
        if (accept(observed.report)) {
          const result = diagnoseReadiness(observed, lastDiagnosis.current);
          latestAccepted.current = observed.report;
          lastDiagnosis.current = observed;
          setDiagnosis({ observed: observed.report, result });
        }
        return;
      }
      if (action === "check" && inventory) {
        const report = await client.checkSourceRequirements(makeSourceRequirements(inventory, draft), inventory, controller.signal);
        if (accept(report)) {
          const previous = lastReadiness.current;
          if (previous && sameSession(previous, report) && !sourceReadinessContinues(previous, report)) {
            throw new ApiFailure("SOURCE_READINESS_MISMATCH");
          }
          latestAccepted.current = report;
          lastReadiness.current = report;
          setReadiness(report);
        }
        return;
      }
      const imported = file && await readSourceRequirementsFile(file);
      controller.signal.throwIfAborted();
      const checked = await client.sourceProgress(expected, controller.signal, rollingAvailable);
      if (!accept(checked)) return;
      latestAccepted.current = checked;
      if (action !== "download") {
        const reopened = action === "open" ? draftFromSourceRequirements(checked, imported) : emptyDraft;
        if (reopened.rolling?.length && !rollingAvailable) throw new ApiFailure("SOURCE_WAIT_ROLLING_UNAVAILABLE");
        setInventory(checked);
        setSourceId(reopened.offsets[0]?.sourceId ?? reopened.watermarks[0]?.sourceId ??
          reopened.rolling?.[0]?.sourceId ?? checked.sources[0]?.source_id ?? "");
        setDraft(reopened);
        setBindingMoved(false);
        lastReadiness.current = undefined;
        lastDiagnosis.current = undefined;
        if (action === "open") setMessage("Opened source requirements.");
        return;
      }
      if (!inventory || !requirementsBindingMatches(inventory, checked, draft)) {
        setBindingMoved(true);
        return;
      }
      const saved = makeSourceRequirements(inventory, draft);
      const url = URL.createObjectURL(new Blob([JSON.stringify(saved, null, 2) + "\n"], { type: "application/json" }));
      const link = document.createElement("a");
      link.href = url;
      link.download = "rowvane-source-requirements.json";
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 1_000);
      setMessage("Downloaded source requirements.");
    } catch (problem) {
      if (!controller.signal.aborted) {
        const code = problem instanceof ApiFailure ? problem.code : "";
        if ((action === "check" || action === "diagnose") && ["SOURCE_WAIT_LINEAGE_CHANGED", "SOURCE_WAIT_EPOCH_CHANGED", "WORKSPACE_CHANGED",
          "UNKNOWN_SOURCE", "SOURCE_PARTITION"].includes(code)) {
          setBindingMoved(true);
          return;
        }
        const errors: Record<string, string> = {
          SOURCE_REQUIREMENTS_STALE: "This result is older than the latest checked cut. Try again.",
          SOURCE_REQUIREMENTS_INPUT: "Choose a valid RowVane source requirements JSON file within 256 KiB.",
          SOURCE_REQUIREMENTS_BINDING_CHANGED: "This file's workspace, lineage or source binding differs from the current inventory.",
          SOURCE_READINESS_MISMATCH: "The observed source values disagree with the last readiness check.",
          SOURCE_DIAGNOSIS_MISMATCH: "The source values disagree with the previous observation. Reopen the requirements to start again.",
          SOURCE_WAIT_ROLLING_UNAVAILABLE: "This workspace does not provide rolling-time readiness.",
        };
        setError(errors[code] ?? "Could not check the current source requirements.");
      }
    } finally {
      if (request.current === controller) {
        request.current = undefined;
        setPending(false);
      }
    }
  }

  function setOffset(source: SourceSummary, partition: number, minimum: string | undefined) {
    const received = draft.offsets.filter((target) => target.sourceId !== source.source_id || target.partition !== partition);
    if (minimum !== undefined) received.push({ sourceId: source.source_id, partition, minimum });
    setDraft({ ...draft, offsets: received });
    setMessage("");
    setError("");
    setReadiness(undefined);
    setDiagnosis(undefined);
    lastDiagnosis.current = undefined;
  }

  function setClockTarget(kind: "watermarks" | "rolling", source: SourceSummary, minimum: string | undefined) {
    const received = (draft[kind] ?? []).filter((target) => target.sourceId !== source.source_id);
    if (minimum !== undefined) received.push({ sourceId: source.source_id, minimum });
    setDraft({ ...draft, [kind]: received });
    setMessage("");
    setError("");
    setReadiness(undefined);
    setDiagnosis(undefined);
    lastDiagnosis.current = undefined;
  }

  const watermark = draft.watermarks.find((target) => target.sourceId === sourceId);
  const rollingTarget = rollingTargets.find((target) => target.sourceId === sourceId);
  return <section className="panel source-requirements" aria-label="Report requirements">
    <button type="button" aria-expanded={open} onClick={() => {
      if (open) {
        request.current?.abort();
        request.current = undefined;
        setPending(false);
        setReadiness(undefined);
      } else if (!inventory) {
        void read("start");
      }
      setOpen(!open);
    }}>{open ? "Hide report requirements" : "Build report requirements"}</button>
    {open && <>
      {inventory && <p>Source inventory at commit <span className="numeric">{inventory.published_commit}</span>.</p>}
      {pending && <p role="status">Checking sources…</p>}
      {error && <p role="alert" className="error">{error}</p>}
      {message && <p role="status">{message}</p>}
      {stale && <p role="alert">The workspace or a selected source changed. Start new requirements from the current inventory.</p>}
      <div className="editor-actions">
        <input ref={fileInput} type="file" accept=".json,application/json" hidden
          onChange={(event) => {
            const file = event.currentTarget.files?.[0];
            event.currentTarget.value = "";
            if (file) void read("open", file);
          }} />
        <button type="button" disabled={pending} onClick={() => fileInput.current?.click()}>Open source requirements</button>
        {(!inventory || stale) && !pending && <button type="button" onClick={() => void read("start")}>
          {stale ? "Start new requirements" : "Read current sources"}
        </button>}
      </div>
      {inventory?.sources.length === 0 && <p>No sources registered.</p>}
      {inventory && selected && !stale && <form onSubmit={(event) => {
        event.preventDefault();
        void read("download");
      }}>
        <fieldset disabled={pending}>
          <label htmlFor="source-requirements-source">Source for requirements</label>
          <select id="source-requirements-source" value={sourceId} onChange={(event) => {
            setSourceId(event.currentTarget.value);
            setError("");
            setMessage("");
          }}>
            {inventory.sources.map((source) => <option key={source.source_id} value={source.source_id}>
              {names.get(source.table_id) ?? source.source_id}
            </option>)}
          </select>
          <fieldset>
            <legend>Partition offsets</legend>
            {selected.partitions.map((partition) => {
              const target = draft.offsets.find((item) => item.sourceId === selected.source_id && item.partition === partition.partition);
              return <div key={partition.partition} className="source-requirements-row">
                <label><input type="checkbox" checked={target !== undefined} onChange={(event) =>
                  setOffset(selected, partition.partition, event.currentTarget.checked ? partition.high_water : undefined)} />
                  Include partition {partition.partition}</label>
                <p>Current offset <span className="numeric">{partition.high_water}</span>{partition.partition_ended && " · Ended"}</p>
                {target && <label>Minimum offset for partition {partition.partition}
                  <input inputMode="numeric" value={target.minimum} maxLength={40}
                    aria-invalid={!validSourceOffset(target.minimum)} onChange={(event) =>
                      setOffset(selected, partition.partition, event.currentTarget.value)} />
                </label>}
              </div>;
            })}
          </fieldset>
          <fieldset>
            <legend>Effective watermark</legend>
            <label><input type="checkbox" checked={watermark !== undefined} onChange={(event) =>
              setClockTarget("watermarks", selected, event.currentTarget.checked ? clock?.watermark?.value ?? "" : undefined)} />
              Include watermark</label>
            <p>Current UTC microseconds <span className="numeric">{clock?.watermark?.value ?? "Not reported"}</span>
              {clock?.complete && " · Ended"}</p>
            {watermark && <label>Minimum watermark (UTC microseconds)
              <input value={watermark.minimum} maxLength={40} aria-invalid={!validInt64(watermark.minimum)}
                onChange={(event) => setClockTarget("watermarks", selected, event.currentTarget.value)} />
            </label>}
          </fieldset>
          {rolling && <fieldset>
            <legend>Rolling time</legend>
            <label><input type="checkbox" checked={rollingTarget !== undefined} onChange={(event) =>
              setClockTarget("rolling", selected, event.currentTarget.checked ? rolling.rolling_clock?.time.value ?? "" : undefined)} />
              Include rolling time</label>
            <p>Current UTC microseconds <span className="numeric">{rolling.rolling_clock?.time.value ?? "Not set"}</span></p>
            {rollingTarget && <label>Minimum rolling time (UTC microseconds)
              <input inputMode="numeric" value={rollingTarget.minimum} maxLength={40} aria-invalid={!validInt64(rollingTarget.minimum)}
                onChange={(event) => setClockTarget("rolling", selected, event.currentTarget.value)} />
            </label>}
          </fieldset>}
          <p role="status">{draft.offsets.length} offset targets · {draft.watermarks.length} watermark targets
            {rollingTargets.length > 0 && ` · ${rollingTargets.length} rolling-time targets`}</p>
          {count > 0 && !valid && <p>Enter a whole offset or UTC microsecond value for each selected target.</p>}
          <div className="editor-actions">
            {readinessAvailable && <button type="button" disabled={!valid} onClick={() => void read("check")}>Check readiness</button>}
            {diagnosisAvailable && <button type="button" disabled={!valid} onClick={() => void read("diagnose")}>
              {shownDiagnosis ? "Check progress again" : "Explain what’s waiting"}
            </button>}
            <button type="submit" disabled={!valid}>Download source requirements</button>
          </div>
        </fieldset>
      </form>}
      {shownReadiness && <ReadinessTable report={shownReadiness} names={names} />}
      {shownDiagnosis && <ReadinessDiagnosisPanel diagnosis={shownDiagnosis} names={names} />}
    </>}
  </section>;
}

function ReadinessTable({ report, names }: { report: SourceReadiness; names: ReadonlyMap<string, string> }) {
  const stateLabels = { reached: "Reached", waiting: "Waiting", ended_below_threshold: "Ended below target" };
  const status = { ready: "Ready", waiting: "Waiting", blocked: "Blocked" }[report.status];
  return <div className="table-scroll" role="region" aria-label="Checked source readiness" tabIndex={0}>
    <table>
      <caption>{status} at commit {report.published_commit}</caption>
      <thead><tr><th scope="col">Requirement</th><th scope="col">Minimum</th><th scope="col">Observed</th><th scope="col">State</th></tr></thead>
      <tbody>
        {report.positions.map((item) => <tr key={item.source_id + ":" + item.partition}>
          <th scope="row">{names.get(item.table_id) ?? item.source_id} partition {item.partition}</th>
          <td className="numeric">{item.min_offset}</td><td className="numeric">{item.high_water}</td><td>{stateLabels[item.state]}</td>
        </tr>)}
        {report.watermarks?.map((item) => <tr key={item.source_id + ":watermark"}>
          <th scope="row">{names.get(item.table_id) ?? item.source_id} watermark (UTC µs)</th>
          <td className="numeric">{item.min_watermark.value}</td><td className="numeric">{item.observed_watermark?.value ?? "Not reported"}</td>
          <td>{stateLabels[item.state]}</td>
        </tr>)}
        {report.rolling_clocks?.map((item) => <tr key={item.source_id + ":rolling"}>
          <th scope="row">{names.get(item.table_id) ?? item.source_id} rolling time (UTC µs)</th>
          <td className="numeric">{item.min_rolling_time.value}</td><td className="numeric">{item.observed_clock?.time.value ?? "Not set"}</td>
          <td>{stateLabels[item.state]}</td>
        </tr>)}
      </tbody>
    </table>
  </div>;
}
