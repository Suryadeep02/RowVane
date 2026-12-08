import { useEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, Status } from "./client.ts";
import { TraceDecoder } from "./trace-stream.ts";
import type { TraceCursor, TraceEvent } from "./trace-stream.ts";

const HISTORY_LIMIT = 128;
const kindLabel: Record<TraceEvent["kind"], string> = {
  data_committed: "Data batch committed",
  table_created: "Source table created",
  view_registered: "View registered",
  view_built: "View built",
  generation_changed: "View generation changed",
  schema_migrated: "Table schema changed",
  producer_registered: "Producer registered",
  producer_slot_changed: "Producer slot changed",
};
const phaseLabel = {
  connecting: "Connecting to the live trace",
  live: "Receiving live commits",
  gap: "The trace cursor expired or skipped an event.",
  generation: "Refreshing after a view generation change.",
  unavailable: "The live trace is unavailable.",
  unauthorized: "Reconnect the session to follow this trace.",
  incompatible: "The engine returned an incompatible trace.",
};
type Phase = keyof typeof phaseLabel;

function statusCursor(status: Status): TraceCursor | null {
  if (!status.capabilities.includes("live_commit_trace") || !status.event_cursor) return null;
  return {
    instance_id: status.instance_id,
    run_id: status.run_id,
    published_commit: status.published_commit,
    sequence: status.event_cursor.sequence,
  };
}

export function TraceTimeline({ client, session, onCommit, onLive, onUncertain, onResnapshot }: {
  client: LocalClient; session: Status; onCommit: (cut: Cut) => void; onLive: () => void; onUncertain: () => void;
  onResnapshot: (commit: string) => Promise<TraceCursor | null>;
}) {
  const [history, setHistory] = useState<{ events: TraceEvent[]; removed: number }>({ events: [], removed: 0 });
  const [phase, setPhase] = useState<Phase>("connecting");
  const [selected, setSelected] = useState<TraceEvent | null>(null);
  const [paused, setPaused] = useState<{ through: string; events: TraceEvent[] } | null>(null);
  const [rebasing, setRebasing] = useState(false);
  const [restart, setRestart] = useState<TraceCursor | null>(null);
  const cursor = useRef<TraceCursor | null>(null);
  const usedRestart = useRef<TraceCursor | null>(null);
  const restartRequest = useRef<AbortController | null>(null);

  useEffect(() => {
    setRebasing(false);
    return () => restartRequest.current?.abort();
  }, [client, session]);

  useEffect(() => {
    const base = statusCursor(session);
    if (!base) return;
    const controller = new AbortController();
    const signal = controller.signal;
    const explicit = restart?.run_id === base.run_id && restart !== usedRestart.current;
    if (cursor.current?.run_id !== base.run_id || explicit) {
      cursor.current = explicit ? restart : base;
      usedRestart.current = restart;
      setHistory({ events: [], removed: 0 });
      setSelected(null);
      setPaused(null);
    }
    const position = cursor.current ?? base;
    setPhase("connecting");

    async function follow() {
      const decoder = new TraceDecoder(position);
      try {
        while (!signal.aborted) {
          const stream = await client.streamEvents(decoder.cursor, signal);
          signal.throwIfAborted();
          const reader = stream.getReader();
          setPhase("live");
          onLive();
          try {
            for (;;) {
              const { done, value } = await reader.read();
              signal.throwIfAborted();
              if (done) break;
              const updates: TraceEvent[] = [];
              let removed = 0;
              try {
                for (const event of decoder.push(value)) {
                  if (updates.length === HISTORY_LIMIT) {
                    updates.shift();
                    removed++;
                  }
                  updates.push(event);
                  cursor.current = decoder.cursor;
                  if (event.kind === "view_built" || event.kind === "schema_migrated") void onResnapshot(event.commit_id);
                  if (event.kind === "generation_changed") {
                    onUncertain();
                    setPhase("generation");
                    const fresh = await onResnapshot(event.commit_id);
                    if (signal.aborted) return;
                    if (fresh && BigInt(fresh.published_commit) >= BigInt(event.commit_id)) setRestart(fresh);
                    else setPhase("gap");
                    return;
                  }
                }
              } finally {
                const latest = updates.at(-1);
                if (latest) {
                  onCommit({ instance_id: latest.instance_id, run_id: latest.run_id, published_commit: latest.commit_id });
                  setHistory((old) => {
                    const combined = [...old.events, ...updates];
                    const overflow = Math.max(0, combined.length - HISTORY_LIMIT);
                    return { events: combined.slice(overflow), removed: old.removed + removed + overflow };
                  });
                }
              }
            }
          } finally {
            await reader.cancel().catch(() => undefined);
            reader.releaseLock();
          }
          decoder.finish();
          await new Promise<void>((done) => setTimeout(done, 150));
        }
      } catch (error) {
        if (signal.aborted) return;
        onUncertain();
        const code = error instanceof ApiFailure ? error.code : "";
        setPhase(code === "RESNAPSHOT_REQUIRED" ? "gap" : code === "UNAUTHORIZED" ? "unauthorized" :
          code === "PROTOCOL_ERROR" || code === "INCOMPATIBLE_API" ? "incompatible" : "unavailable");
      }
    }
    void follow();
    return () => controller.abort();
  }, [client, session, restart, onCommit, onLive, onUncertain, onResnapshot]);

  async function reconnectTrace() {
    restartRequest.current?.abort();
    const request = new AbortController();
    restartRequest.current = request;
    setRebasing(true);
    try {
      const latest = await client.status(request.signal);
      if (request.signal.aborted) return;
      const base = statusCursor(latest);
      if (!base || latest.instance_id !== session.instance_id || latest.run_id !== session.run_id) {
        setPhase("unauthorized");
        return;
      }
      onCommit(latest);
      setRestart(base);
    } catch (error) {
      if (!request.signal.aborted) {
        setPhase(error instanceof ApiFailure && error.code === "UNAUTHORIZED" ? "unauthorized" : "unavailable");
      }
    } finally {
      if (!request.signal.aborted) setRebasing(false);
    }
  }

  if (!statusCursor(session)) return <section className="panel"><h2>Live trace</h2><p>This daemon has no live trace capability.</p></section>;

  const received = history.events.at(-1);
  const visible = paused?.events ?? history.events;
  const newer = paused && received && BigInt(received.event_sequence) > BigInt(paused.through);
  const freeze = () => setPaused({
    events: history.events,
    through: received?.event_sequence ?? cursor.current?.sequence ?? "0",
  });
  return (
    <section className="panel editor">
      <h2>Live commit timeline</h2>
      <p role="status">{phaseLabel[phase]}</p>
      <div className="editor-actions">
        <button type="button" onClick={() => { if (paused) setPaused(null); else freeze(); }}>
          {!paused ? "Pause live display" : newer ? "Show new commits" : "Resume live display"}
        </button>
        {phase !== "live" && phase !== "connecting" && phase !== "unauthorized" &&
          <button type="button" disabled={rebasing} onClick={() => void reconnectTrace()}>Restart trace at current commit</button>}
      </div>
      {paused && <p>Display paused. The daemon continues processing.</p>}
      {history.removed > 0 && <p>{history.removed} older live observations expired in this tab.</p>}
      {visible.length === 0 ? <p>No commits observed in this display window.</p> : (
        <ol className="trace-list">
          {visible.map((event) => (
            <li key={event.event_sequence}>
              <button type="button" aria-pressed={selected?.event_sequence === event.event_sequence} onClick={() => {
                setSelected(event);
                if (!paused) freeze();
              }}>Commit {event.commit_id} · {kindLabel[event.kind]}</button>
            </li>
          ))}
        </ol>
      )}
      {selected && <section className="trace-detail" aria-label="Selected commit">
        <h3>Commit {selected.commit_id}</h3>
        <p>{kindLabel[selected.kind]} · Event {selected.event_sequence} · Event generation {selected.view_generation}</p>
        <p className="result-instance">Engine instance <span className="numeric">{selected.instance_id}</span></p>
        <p className="result-instance">Run <span className="numeric">{selected.run_id}</span></p>
        {selected.trace ? <>
          <dl className="metrics">
            <div><dt>Request</dt><dd>{selected.trace.request_id}</dd></div>
            <div><dt>Charged work units</dt><dd>{selected.trace.work_units}</dd></div>
            <div><dt>Estimated staged bytes</dt><dd>{selected.trace.staged_bytes_estimate}</dd></div>
            {selected.trace.operation_count !== undefined &&
              <div><dt>Input operations</dt><dd>{selected.trace.operation_count}</dd></div>}
            {selected.trace.changed_key_count !== undefined &&
              <div><dt>Changed source keys</dt><dd>{selected.trace.changed_key_count}</dd></div>}
            <div><dt>Synchronized</dt><dd>{selected.trace.synchronized_elapsed_us} µs</dd></div>
            <div><dt>Published</dt><dd>{selected.trace.published_elapsed_us} µs</dd></div>
          </dl>
          <p>Times start after candidate preparation. Summary schema {selected.trace.schema_version} · Daemon version {selected.trace.build_version}.</p>
          {selected.trace.build_sha256 && <p className="result-instance">Executable SHA-256 <span className="numeric">{selected.trace.build_sha256}</span></p>}
        </> : <p>No instrumentation was captured for this observation.</p>}
      </section>}
    </section>
  );
}
