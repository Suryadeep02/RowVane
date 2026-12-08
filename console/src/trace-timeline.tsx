import { useCallback, useEffect, useRef, useState } from "react";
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

function canRestart(phase: Phase): boolean {
  return phase === "gap" || phase === "unavailable" || phase === "incompatible";
}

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
  const [anchorCommit, setAnchorCommit] = useState(session.published_commit);
  const [phase, renderPhase] = useState<Phase>("connecting");
  const currentPhase = useRef<Phase>("connecting");
  const [selected, setSelected] = useState<TraceEvent | null>(null);
  const [focused, setFocused] = useState<TraceEvent | null>(null);
  const [paused, setPaused] = useState<{ commit: string; events: TraceEvent[]; removed: number } | null>(null);
  const [rebasing, setRebasing] = useState(false);
  const [restart, setRestart] = useState<TraceCursor | null>(null);
  const cursor = useRef<TraceCursor | null>(null);
  const usedRestart = useRef<TraceCursor | null>(null);
  const restartRequest = useRef<AbortController | null>(null);
  const displayButton = useRef<HTMLButtonElement | null>(null);
  const restartButton = useRef<HTMLButtonElement | null>(null);
  const focusDisplayFromRestart = useCallback(() => {
    if (restartButton.current?.matches(":focus")) displayButton.current?.focus();
  }, []);
  const setPhase = useCallback((next: Phase) => {
    if (!canRestart(next)) focusDisplayFromRestart();
    currentPhase.current = next;
    renderPhase(next);
  }, [focusDisplayFromRestart]);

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
    const changedRun = cursor.current?.run_id !== base.run_id;
    if (changedRun || explicit) {
      cursor.current = explicit ? restart : base;
      usedRestart.current = restart;
      setHistory({ events: [], removed: 0 });
      setAnchorCommit((cursor.current ?? base).published_commit);
    }
    if (changedRun) {
      setSelected(null);
      setFocused(null);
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
  }, [client, session, restart, onCommit, onLive, onUncertain, onResnapshot, setPhase]);

  async function reconnectTrace(resume: boolean) {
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
      const fresh = await onResnapshot(base.published_commit);
      if (request.signal.aborted) return;
      if (!fresh || fresh.instance_id !== base.instance_id || fresh.run_id !== base.run_id ||
          BigInt(fresh.published_commit) < BigInt(base.published_commit)) {
        setPhase("gap");
        return;
      }
      focusDisplayFromRestart();
      onCommit(fresh);
      // A live reader can advance while the snapshot is in flight. Keep it
      // attached when resuming a paused display, and rebase a stopped trace.
      if (!resume || currentPhase.current !== "live") setRestart(fresh);
      if (resume) setPaused(null);
    } catch (error) {
      if (!request.signal.aborted) {
        setPhase(error instanceof ApiFailure && error.code === "UNAUTHORIZED" ? "unauthorized" : "unavailable");
      }
    } finally {
      if (!request.signal.aborted) setRebasing(false);
    }
  }

  if (!statusCursor(session)) return <section className="panel"><h2>Live trace</h2><p>This daemon has no live trace capability.</p></section>;

  const events = paused?.events ?? history.events;
  // The one event being read stays mounted while the live window advances.
  const visible = focused && !events.some((event) => event.event_sequence === focused.event_sequence)
    ? [focused, ...events] : events;
  const removed = paused?.removed ?? history.removed;
  const freeze = () => setPaused({
    events: visible,
    commit: history.events.at(-1)?.commit_id ?? anchorCommit,
    removed: history.removed,
  });
  return (
    <section className="panel editor">
      <h2>Live commit timeline</h2>
      <p role="status">{phaseLabel[phase]}</p>
      <div className="editor-actions">
        <button type="button" ref={displayButton} aria-disabled={rebasing} onClick={() => {
          if (rebasing) return;
          if (paused) void reconnectTrace(true);
          else freeze();
        }}>
          {paused ? "Resume live display" : "Pause live display"}
        </button>
        {canRestart(phase) &&
          <button type="button" ref={restartButton} aria-disabled={rebasing}
            onClick={() => { if (!rebasing) void reconnectTrace(false); }}>Restart trace at current commit</button>}
      </div>
      {paused && <p>Display paused at commit {paused.commit}. <span>The daemon continues processing.</span></p>}
      {removed > 0 && <p>{removed} older live observations expired in this tab.</p>}
      {visible.length === 0 ? <p>No commits observed in this display window.</p> : (
        <ol className="trace-list" onBlur={(event) => {
          if (!event.currentTarget.contains(event.relatedTarget)) setFocused(null);
        }}>
          {visible.map((event) => (
            <li key={event.event_sequence}>
              <button type="button" aria-pressed={selected?.event_sequence === event.event_sequence} onFocus={() => setFocused(event)} onClick={() => {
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
