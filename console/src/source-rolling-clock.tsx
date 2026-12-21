import { useEffect, useLayoutEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { ApiFailure } from "./client.ts";
import type { CatalogView, Cut, LocalClient, RollingClockAdvance, RollingClockCheck, SourceSummary } from "./client.ts";
import type { SourceWriteAccess } from "./source-watermark.tsx";
import { TransactionReportImpact, TransactionReportPicker } from "./transaction-report-impact.tsx";
import { useSourceClock } from "./use-source-clock.ts";
import { utcInputHint, utcMicroseconds } from "./utc-time.ts";

const lastSequence = (1n << 64n) - 1n;

export type PendingRollingClock = { request: RollingClockAdvance; label: string; instance: string; authority?: string };
export type RollingClockSession = {
  pending: PendingRollingClock | null;
  active: boolean;
  claim: () => (() => void) | null;
  remember: (attempt: PendingRollingClock, retain: boolean) => void;
};

const clockErrors: Record<string, string> = {
  ROLLING_CLOCK_CHANGED: "The clock advanced while you were editing. Review the current time and try again.",
  ROLLING_CLOCK_SEQUENCE: "The source is using another clock sequence. Review the current time and try again.",
  ROLLING_CLOCK_CONFLICT: "That sequence belongs to a different clock request. Review the current time.",
  ROLLING_CLOCK_REGRESSION: "Enter a time at or after the current rolling time.",
  SOURCE_EPOCH_STALE: "The source epoch changed. Review the refreshed source.",
  WINDOW_ONLY_SOURCE: "Rolling clocks require a source that keeps rows.",
};

const impactErrors: Record<string, string> = {
  ROLLING_CLOCK_CHECK_BUSY: "Another check is running. Try again shortly.",
  ROLLING_CLOCK_CHECK_CUT_CHANGED: "The published commit changed. Check the impact again.",
  ROLLING_CLOCK_CHECK_LIMIT: "The clock change exceeds the impact check budget. Try a smaller advance.",
  ROLLING_CLOCK_CHECK_UNSUPPORTED: "This workspace cannot check rolling report impact.",
  ROLLING_REPORT_MISMATCH: "Choose a saved rolling report that uses this source.",
  UNAUTHORIZED: "Reconnect using the current session capability.",
  VIEW_BUILDING: "A report build is running. Try again when it finishes.",
  VIEW_GENERATION_STALE: "The report changed. Refresh Sources and check again.",
};

export function SourceRollingClock({ client, cut, authority, sources, names, access, reports, session, onChanged }: {
  client: LocalClient;
  cut: Cut;
  authority?: string;
  sources?: SourceSummary[];
  names: ReadonlyMap<string, string>;
  access?: SourceWriteAccess;
  reports?: CatalogView[];
  session: RollingClockSession;
  onChanged: (cut?: Cut) => void;
}) {
  const { pending, active, claim, remember } = session;
  const [sourceId, setSourceId] = useState("");
  const [time, setTime] = useState("");
  const [problem, setProblem] = useState("");
  const [notice, setNotice] = useState("");
  const [reportId, setReportId] = useState("");
  const [impact, setImpact] = useState<RollingClockCheck>();
  const [checking, setChecking] = useState(false);
  const panel = useRef<HTMLDetailsElement>(null);
  const waiting = useRef<AbortController | null>(null);
  const evaluating = useRef<AbortController | null>(null);
  const eligible = sources?.filter((item) => item.retention === "keep_rows");
  const source = eligible?.find((item) => item.source_id === sourceId);
  const check = useSourceClock(client, cut, pending ? undefined : source);
  const observed = check.clocks;
  const currentClock = observed?.rolling_clock;
  const sequence = observed && BigInt(currentClock?.sequence ?? "0") < lastSequence
    ? (BigInt(currentClock?.sequence ?? "0") + 1n).toString() : undefined;
  const micros = utcMicroseconds(time);
  const validTime = micros !== undefined && (!currentClock || BigInt(micros) >= BigInt(currentClock.time.value));
  const available = access?.ready && !access.busy && !active;
  const sameWorkspace = !pending || (pending.instance === cut.instance_id && pending.authority === authority);
  const request: RollingClockAdvance | undefined = source && sequence && validTime ? {
    source_id: source.source_id, epoch: source.epoch, sequence, time: { type: "timestamp_utc", value: micros },
  } : undefined;
  const choices = source && currentClock && reports?.filter((view) =>
    !view.bound_table_ids || view.bound_table_ids.length === 1 && view.bound_table_ids[0] === source.table_id);
  const report = choices?.find((view) => view.view_id === reportId);
  const scope = available && request && report && observed ? [
    cut.instance_id, cut.run_id, authority, cut.published_commit, observed.published_commit,
    request.source_id, request.epoch, request.sequence, request.time.value, source?.schema_version, report.view_id, report.generation,
  ].join(":") : undefined;

  useEffect(() => {
    if (pending && panel.current) panel.current.open = true;
  }, [pending]);
  useLayoutEffect(() => () => waiting.current?.abort(), [client, cut.instance_id, cut.run_id, authority]);
  useLayoutEffect(() => {
    setImpact(undefined);
    setChecking(false);
    return () => {
      evaluating.current?.abort();
      evaluating.current = null;
    };
  }, [client, scope]);

  async function checkImpact() {
    if (!scope || !request || !report || !observed || evaluating.current) return;
    const controller = new AbortController();
    evaluating.current = controller;
    setImpact(undefined);
    setProblem("");
    setNotice("");
    setChecking(true);
    try {
      const result = await client.checkRollingClock(request, observed, report, controller.signal);
      if (evaluating.current === controller) setImpact(result);
    } catch (error) {
      if (evaluating.current !== controller) return;
      const code = error instanceof ApiFailure ? error.code : "";
      setProblem(impactErrors[code] ?? clockErrors[code] ?? "Could not check the rolling report impact.");
      if (code === "ROLLING_CLOCK_CHECK_CUT_CHANGED") check.refresh();
    } finally {
      if (evaluating.current === controller) {
        evaluating.current = null;
        setChecking(false);
      }
    }
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!access || !available || !sameWorkspace || evaluating.current) return;
    const attempt: PendingRollingClock | null = pending ?? (source && request ? {
      instance: cut.instance_id, authority, label: names.get(source.table_id) ?? source.source_id,
      request,
    } : null);
    if (!attempt) return;
    const release = claim();
    if (!release) return;
    const controller = new AbortController();
    waiting.current = controller;
    setImpact(undefined);
    setProblem("");
    setNotice("");
    access.onWriting(true);
    let sent = false;
    try {
      const authorized = await access.authorize();
      controller.signal.throwIfAborted();
      if (authorized.instance_id !== attempt.instance || authorized.run_id !== cut.run_id ||
          BigInt(authorized.published_commit) < BigInt(cut.published_commit)) throw new ApiFailure("WRITER_NOT_READY");
      let expected = authorized;
      if (!pending && source && observed) {
        const latest = await client.sourceClocks(authorized, source, controller.signal);
        if (BigInt(latest.published_commit) < BigInt(observed.published_commit) ||
            latest.rolling_clock?.sequence !== currentClock?.sequence ||
            latest.rolling_clock?.time.value !== currentClock?.time.value) throw new ApiFailure("ROLLING_CLOCK_CHANGED");
        expected = latest;
      }
      controller.signal.throwIfAborted();
      remember(attempt, true);
      sent = true;
      const result = await client.advanceRollingClock(attempt.request, { ...expected, authority_epoch: attempt.authority }, controller.signal);
      controller.signal.throwIfAborted();
      remember(attempt, false);
      setTime("");
      setNotice(`Rolling clock confirmed at commit ${result.commit_id}.`);
      onChanged(result);
    } catch (error) {
      const failure = error instanceof ApiFailure ? error : undefined;
      const authorityChanged = failure?.code === "UNAUTHORIZED" || failure?.code === "WRITE_EPOCH_REQUIRED";
      const refusal = authorityChanged || (failure?.serverStatus !== undefined && failure.code !== "OUTCOME_UNKNOWN");
      const position = pending && failure?.code === "ROLLING_CLOCK_SEQUENCE"
        ? "The source has moved past the saved sequence. Its earlier outcome can no longer be confirmed."
        : failure && clockErrors[failure.code];
      if ((!pending && (!sent || refusal)) || position) remember(attempt, false);
      if (position) { check.refresh(); onChanged(); }
      if (!controller.signal.aborted) setProblem(position || (authorityChanged ? "Reconnect using the current session capability."
        : sent && !refusal ? "The clock outcome is unknown. Reconnect if needed, then retry the exact request."
        : "The workspace could not complete the rolling clock request."));
    } finally {
      if (waiting.current === controller) waiting.current = null;
      release();
      access.onWriting(false);
    }
  }

  return <details ref={panel} className="panel source-watermark">
    <summary>Set the rolling clock</summary>
    <form className="editor" noValidate onSubmit={(event) => void submit(event)}>
      {!access?.ready && <p>Enable or resume writes in Workspace to set a rolling clock.</p>}
      {pending ? <p role="status">Saved clock request for {pending.label}, sequence {pending.request.sequence},
        UTC microseconds {pending.request.time.value}.</p> : <fieldset className="editable-grid" disabled={!available || !eligible?.length}>
        <div className="typed-field">
          <label htmlFor="rolling-source">Rolling clock source</label>
          <select id="rolling-source" value={sourceId} onChange={(event) => {
            setSourceId(event.target.value);
            setTime("");
            setProblem("");
            setNotice("");
          }}>
            <option value="">Choose a source</option>
            {sourceId && !source && <option value={sourceId} disabled>Source unavailable</option>}
            {eligible?.map((item) => <option key={item.source_id} value={item.source_id}>{names.get(item.table_id) ?? item.source_id}</option>)}
          </select>
        </div>
        <div className="typed-field">
          <label htmlFor="rolling-clock-time">Rolling time (UTC microseconds)</label>
          <input id="rolling-clock-time" value={time} disabled={!sequence} aria-describedby="rolling-clock-time-help"
            onChange={(event) => { setTime(event.target.value); setProblem(""); }} aria-invalid={time !== "" && !validTime || undefined} />
          <small id="rolling-clock-time-help">{utcInputHint(time)}</small>
        </div>
      </fieldset>}
      {!pending && source && !observed && !check.error && <p role="status">Checking the current rolling clock…</p>}
      {!pending && check.error && <><p role="alert" className="error">{check.error}</p>
        <button type="button" onClick={check.refresh}>Retry clock check</button></>}
      {!pending && observed && <p>Current time: {currentClock?.time.value ?? "Not set"}. {sequence
        ? `Next sequence ${sequence}.` : "Clock sequence exhausted."}</p>}
      {!pending && !!choices?.length && <>
        <TransactionReportPicker reports={choices} selected={report} disabled={!available} onSelect={(id) => {
          setReportId(id);
          setProblem("");
        }} />
        {report && <button type="button" disabled={!scope || checking} onClick={() => void checkImpact()}>
          {checking ? "Checking report impact…" : "Check report impact"}
        </button>}
      </>}
      {scope && impact && <>
        <p role="status">{impact.state === "already_committed" ? `This clock request committed at ${impact.receipt_commit}.`
          : `Checked at commit ${impact.published_commit}. Advance the clock separately to apply the change.`}</p>
        <TransactionReportImpact report={report} impact={impact.report_impact} />
      </>}
      <button type="submit" disabled={!available || !sameWorkspace || checking || (!pending && !request)}>
        {pending ? "Retry exact clock request" : currentClock ? "Advance rolling clock" : "Initialize rolling clock"}
      </button>
      {waiting.current && <button type="button" onClick={() => waiting.current?.abort()}>Stop waiting for clock</button>}
      {problem && <p role="alert" className="error">{problem}</p>}
      {notice && <p role="status">{notice}</p>}
    </form>
  </details>;
}
