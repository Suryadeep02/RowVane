import { useEffect, useLayoutEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, SourceControlCheck, SourceControlFence, SourceControlRequest, SourceSummary } from "./client.ts";
import { utcInputHint, utcMicroseconds } from "./utc-time.ts";

const lastSequence = (1n << 64n) - 1n;

export type PendingWatermark = {
  request: SourceControlRequest; label: string; instance: string; authority?: string; checked?: SourceControlFence;
};
export type WatermarkSession = {
  pending: PendingWatermark | null;
  active: boolean;
  claim: () => (() => void) | null;
  remember: (attempt: PendingWatermark, retain: boolean) => void;
};
export type SourceWriteAccess = {
  ready: boolean;
  busy: boolean;
  authorize: () => Promise<Cut>;
  onWriting: (value: boolean) => void;
};

const positionErrors: Record<string, string> = {
  SOURCE_OFFSET_CONFLICT: "The source offset changed. Review the refreshed partition before sending another control.",
  SOURCE_CONTROL_GAP: "The partition’s control sequence changed. Review the refreshed partition.",
  SOURCE_CONTROL_CONFLICT: "That control sequence belongs to a different request. Review the refreshed partition.",
  SOURCE_CONTROL_EXPIRED: "The daemon has a newer control and no longer retains this receipt. Review the refreshed partition.",
  SOURCE_EPOCH_STALE: "The source epoch changed. Review the refreshed source.",
  SOURCE_PARTITION_ENDED: "This partition has ended.",
  WATERMARK_REGRESSION: "Enter a time at or after the current partition watermark.",
  SOURCE_CONTROL_CHECK_CUT_CHANGED: "The workspace changed after the check. Check the partition again.",
  SOURCE_CONTROL_CHECK_AUTHORITY_CHANGED: "The write authority changed. Reconnect and check the partition again.",
};

const previewErrors: Record<string, string> = {
  SOURCE_CONTROL_CHECK_BUSY: "Another check is running. Try again shortly.",
  SOURCE_CONTROL_CHECK_LIMIT: "The partition change exceeds the check budget.",
  SOURCE_CONTROL_CHECK_UNSUPPORTED: "This workspace cannot check partition controls.",
  VIEW_BUILDING: "A report build is running. Try again when it finishes.",
  UNAUTHORIZED: "Reconnect using the current session capability.",
};

export function SourceWatermark({ client, cut, authority, sources, names, access, session, checkAvailable, onChanged }: {
  client: LocalClient;
  cut: Cut;
  authority?: string;
  sources?: SourceSummary[];
  names: ReadonlyMap<string, string>;
  access?: SourceWriteAccess;
  session: WatermarkSession;
  checkAvailable: boolean;
  onChanged: (cut?: Cut) => void;
}) {
  const { pending, active, claim, remember } = session;
  const [sourceId, setSourceId] = useState("");
  const [partitionId, setPartitionId] = useState("");
  const [time, setTime] = useState("");
  const [ending, setEnding] = useState(false);
  const [preview, setPreview] = useState<SourceControlCheck>();
  const [checking, setChecking] = useState(false);
  const [problem, setProblem] = useState("");
  const [notice, setNotice] = useState("");
  const panel = useRef<HTMLDetailsElement>(null);
  const waiting = useRef<AbortController | null>(null);
  const evaluating = useRef<AbortController | null>(null);
  const source = sources?.find((value) => value.source_id === sourceId);
  const partition = source?.partitions.find((value) => String(value.partition) === partitionId);
  const nextSequence = partition && BigInt(partition.control_sequence) < lastSequence
    ? (BigInt(partition.control_sequence) + 1n).toString() : undefined;
  const micros = utcMicroseconds(time);
  const valid = source && partition && !partition.partition_ended && nextSequence && (ending ? checkAvailable : micros !== undefined);
  const available = access?.ready && !access.busy && !active;
  const sameWorkspace = !pending || (pending.instance === cut.instance_id && pending.authority === authority);
  const action: SourceControlRequest["action"] | undefined = ending ? { op: "end_partition" } : micros !== undefined ?
    { op: "advance_watermark", watermark: { type: "timestamp_utc", value: micros } } : undefined;
  const request: SourceControlRequest | undefined = valid && action ? {
    source_id: source.source_id, epoch: source.epoch, partition: partition.partition,
    sequence: nextSequence, expected_offset: partition.high_water, action,
  } : undefined;
  const checkScope = ending && !pending && available && request ?
    [cut.instance_id, cut.run_id, cut.published_commit, authority, request.source_id,
      request.epoch, request.partition, request.sequence, request.expected_offset].join(":") : undefined;
  const confirmed = checkScope && preview?.state === "would_commit" && preview.projection;

  useEffect(() => {
    if (pending && panel.current) panel.current.open = true;
  }, [pending]);
  useLayoutEffect(() => () => waiting.current?.abort(), [client, cut.instance_id, cut.run_id, authority]);
  useLayoutEffect(() => {
    setPreview(undefined);
    setChecking(false);
    return () => {
      evaluating.current?.abort();
      evaluating.current = null;
    };
  }, [client, checkScope]);

  async function checkEnd() {
    if (!checkScope || !request || evaluating.current) return;
    const controller = new AbortController();
    evaluating.current = controller;
    setPreview(undefined);
    setChecking(true);
    setProblem("");
    setNotice("");
    try {
      const result = await client.checkSourceControl(request, { ...cut, authority_epoch: authority }, controller.signal);
      if (evaluating.current === controller) setPreview(result);
    } catch (error) {
      if (evaluating.current !== controller) return;
      const code = error instanceof ApiFailure ? error.code : "";
      setProblem(positionErrors[code] ?? previewErrors[code] ?? "Could not check the partition control.");
      if (positionErrors[code]) onChanged();
    } finally {
      if (evaluating.current === controller) {
        evaluating.current = null;
        setChecking(false);
      }
    }
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!access || !available || !sameWorkspace || evaluating.current || (!pending && ending && !confirmed)) return;
    const attempt: PendingWatermark | null = pending ?? (request && source ? {
      instance: cut.instance_id, authority, label: names.get(source.table_id) ?? source.source_id,
      request, checked: ending ? preview : undefined,
    } : null);
    if (!attempt) return;
    const release = claim();
    if (!release) return;
    const controller = new AbortController();
    waiting.current = controller;
    setProblem("");
    setNotice("");
    setPreview(undefined);
    access.onWriting(true);
    const ended = attempt.request.action.op === "end_partition";
    let sent = false;
    try {
      const current = await access.authorize();
      controller.signal.throwIfAborted();
      if (current.instance_id !== attempt.instance || current.run_id !== cut.run_id ||
          BigInt(current.published_commit) < BigInt(cut.published_commit)) {
        throw new ApiFailure("WRITER_NOT_READY");
      }
      if (ended && !pending && current.published_commit !== preview?.published_commit) {
        throw new ApiFailure("SOURCE_CONTROL_CHECK_CUT_CHANGED");
      }
      remember(attempt, true);
      sent = true;
      const result = await client.applySourceControl(
        attempt.request, { ...current, authority_epoch: attempt.authority }, controller.signal, attempt.checked,
      );
      controller.signal.throwIfAborted();
      remember(attempt, false);
      setTime("");
      setNotice(ended ? `Partition ${attempt.request.partition} ended at commit ${result.commit_id}.`
        : `Partition ${attempt.request.partition} watermark confirmed at commit ${result.commit_id}.`);
      onChanged(result);
    } catch (error) {
      const failure = error instanceof ApiFailure ? error : undefined;
      const refused = failure?.serverStatus !== undefined && failure.code !== "OUTCOME_UNKNOWN";
      const positionError = failure ? positionErrors[failure.code] : undefined;
      if ((!pending && (!sent || refused)) || positionError) remember(attempt, false);
      if (positionError) onChanged();
      if (!controller.signal.aborted) setProblem(positionError ?? (sent && !refused
        ? `The ${ended ? "partition control" : "watermark"} outcome is unknown. Reconnect if needed, then retry the exact request.`
        : failure?.code === "UNAUTHORIZED" || failure?.code === "WRITE_EPOCH_REQUIRED"
          ? "Reconnect using the current session capability."
          : "The workspace could not complete the partition control."));
    } finally {
      if (waiting.current === controller) waiting.current = null;
      release();
      access.onWriting(false);
    }
  }

  const pendingEnds = pending?.request.action.op === "end_partition";
  return <details ref={panel} className="panel source-watermark source-partition-control">
    <summary>{checkAvailable ? "Partition controls" : "Advance a watermark"}</summary>
    <form className="editor" noValidate onSubmit={(event) => void submit(event)}>
      {!access?.ready && <p>Enable or resume writes in Workspace to manage partitions.</p>}
      {pending ? <p role="status">
        Saved request for {pending.label}, partition {pending.request.partition}, offset {pending.request.expected_offset},
        control {pending.request.sequence}, {pending.request.action.op === "end_partition" ? "end partition"
          : `UTC microseconds ${pending.request.action.watermark.value}`}.
      </p> : <fieldset className="editable-grid" disabled={!available || !sources?.length}>
        <div className="typed-field">
          <label htmlFor="watermark-source">Source</label>
          <select id="watermark-source" value={sourceId} onChange={(event) => {
            setSourceId(event.target.value);
            setPartitionId("");
          }}>
            <option value="">Choose a source</option>
            {sourceId && !source && <option value={sourceId} disabled>Source unavailable</option>}
            {sources?.map((item) => <option key={item.source_id} value={item.source_id}>
              {names.get(item.table_id) ?? item.source_id}
            </option>)}
          </select>
        </div>
        <div className="typed-field">
          <label htmlFor="watermark-partition">Partition</label>
          <select id="watermark-partition" value={partitionId} disabled={!source} onChange={(event) => setPartitionId(event.target.value)}>
            <option value="">Choose a partition</option>
            {source?.partitions.map((item) => <option key={item.partition} value={String(item.partition)} disabled={item.partition_ended}>
              {item.partition}{item.partition_ended && " (ended)"}
            </option>)}
          </select>
        </div>
        {checkAvailable && <div className="typed-field">
          <label htmlFor="partition-control-action">Partition action</label>
          <select id="partition-control-action" value={ending ? "end" : "watermark"} onChange={(event) => {
            setEnding(event.target.value === "end");
            setProblem("");
            setNotice("");
          }}>
            <option value="watermark">Advance watermark</option>
            <option value="end">End partition</option>
          </select>
        </div>}
        {!ending && <div className="typed-field">
          <label htmlFor="watermark-time">Watermark (UTC microseconds)</label>
          <input id="watermark-time" value={time} onChange={(event) => setTime(event.target.value)}
            aria-invalid={time !== "" && micros === undefined || undefined} aria-describedby="watermark-time-help" />
          <small id="watermark-time-help">{utcInputHint(time)}</small>
        </div>}
      </fieldset>}
      {!pending && partition && <p>Data offset {partition.high_water}. {nextSequence
        ? "Next control sequence " + nextSequence + "." : "Control sequence exhausted."}</p>}
      {!pending && ending && <>
        <p>Ending a partition is permanent. The source will refuse new batches for that partition.</p>
        <button type="button" disabled={!checkScope || checking} onClick={() => void checkEnd()}>
          {checking ? "Checking partition…" : "Check end partition"}
        </button>
        {checkScope && preview?.state === "already_committed" &&
          <p role="status">This control committed at {preview.receipt_commit}. Refresh the source position.</p>}
        {confirmed && preview && <div role="status">
          <p>{names.get(source?.table_id ?? "") ?? source?.source_id}, partition {preview.partition}, offset {preview.expected_offset}.
            Checked at commit {preview.published_commit}.</p>
          <p>Effective watermark (UTC µs) {confirmed.clock.watermark?.value ?? "Not reported"}.
            {confirmed.clock.complete ? " The source would finish." : " Other partitions would remain open."}</p>
          <p>Window rows retired {confirmed.retired_rows}.</p>
        </div>}
      </>}
      <button type="submit" disabled={!available || !sameWorkspace || checking || (!pending && (!valid || (ending && !confirmed)))}>
        {pending ? (pendingEnds ? "Retry exact end request" : "Retry exact watermark request")
          : ending ? "End partition" : "Advance watermark"}
      </button>
      {waiting.current && <button type="button" onClick={() => waiting.current?.abort()}>
        {pendingEnds || ending ? "Stop waiting for partition control" : "Stop waiting for watermark"}
      </button>}
      {problem && <p role="alert" className="error">{problem}</p>}
      {pending && !active && !problem && <p role="alert" className="error">
        The {pendingEnds ? "partition control" : "watermark"} outcome is unknown. Retry the exact saved request.
      </p>}
      {notice && <p role="status">{notice}</p>}
    </form>
  </details>;
}
