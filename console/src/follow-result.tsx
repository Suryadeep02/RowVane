import { useEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, Snapshot } from "./client.ts";

const FOLLOW_TIMEOUT_MS = 10_000;

export function FollowResult({ client, snapshot, target, traceUncertain, busy, wholeLimit, onSnapshot, onLimit, openTrace }: {
  client: LocalClient;
  snapshot: Snapshot;
  target: Cut;
  traceUncertain: boolean;
  busy: boolean;
  wholeLimit: boolean;
  onSnapshot: (snapshot: Snapshot) => void;
  onLimit: (viewId: string, generation: string, cut: Cut) => void;
  openTrace: () => void;
}) {
  const [enabled, setEnabled] = useState(false);
  const [reading, setReading] = useState(false);
  const [failedAt, setFailedAt] = useState<string>();
  const request = useRef<AbortController | null>(null);
  const failed = failedAt !== undefined && BigInt(snapshot.published_commit) < BigInt(failedAt);
  const canRead = enabled && !traceUncertain && !busy && !wholeLimit && !failed;
  const active = useRef(canRead);
  active.current = canRead;
  const { view_id, generation, published_commit: displayed } = snapshot;
  const { instance_id, run_id, published_commit: wanted } = target;

  useEffect(() => () => {
    const pending = request.current;
    request.current = null;
    pending?.abort();
  }, []);

  useEffect(() => {
    if (!canRead) request.current?.abort();
  }, [canRead]);

  useEffect(() => {
    if (!canRead || reading || request.current || BigInt(wanted) <= BigInt(displayed)) return;
    const operation = new AbortController();
    request.current = operation;
    const expected = { instance_id, run_id, published_commit: wanted };
    const signal = AbortSignal.any([operation.signal, AbortSignal.timeout(FOLLOW_TIMEOUT_MS)]);
    setReading(true);
    void client.snapshot(view_id, expected, signal).then((reply) => {
      if (!active.current || operation.signal.aborted) return;
      signal.throwIfAborted();
      if (reply.generation !== generation) throw new ApiFailure("VIEW_GENERATION_STALE");
      onSnapshot(reply);
    }).catch((error: unknown) => {
      if (!active.current || operation.signal.aborted) return;
      if (error instanceof ApiFailure && (error.code === "SNAPSHOT_LIMIT" || error.code === "RESPONSE_LIMIT")) {
        onLimit(view_id, generation, expected);
      } else {
        setFailedAt(wanted);
      }
    }).finally(() => {
      if (request.current !== operation) return;
      request.current = null;
      setReading(false);
    });
  }, [client, canRead, reading, displayed, wanted, instance_id, run_id, view_id, generation, onSnapshot, onLimit]);

  return <div className="editor-actions" aria-busy={reading}>
    <button type="button" aria-pressed={enabled} onClick={() => {
      if (enabled) request.current?.abort();
      setEnabled(!enabled);
    }}>Follow updates</button>
    {enabled && traceUncertain ? <>
      <p role="status">Live updates need a checked restart.</p>
      <button type="button" onClick={openTrace}>Open Trace</button>
    </> : enabled && failed && <p role="alert" className="error">Could not refresh this report. Refresh to continue following.</p>}
  </div>;
}
