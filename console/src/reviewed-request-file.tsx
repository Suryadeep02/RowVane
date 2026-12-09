import { useLayoutEffect, useRef, useState } from "react";
import { ApiFailure, gatewaySubmissionBody, hasAvailableReview, MAX_TRANSACTION_BYTES } from "./client.ts";
import type { Cut, GatewayIdentity, LocalClient, ReviewedReapplication, Status, TransactionBatch } from "./client.ts";
import { writerMessage } from "./workspace-writes.tsx";

function checkError(error: unknown): string {
  if (error instanceof ApiFailure) {
    switch (error.code) {
      case "INVALID_BODY": case "REQUEST_FILE_INPUT":
        return "Choose a UTF-8 JSON file containing one typed transaction batch.";
      case "BODY_LIMIT": case "REQUEST_FILE_LIMIT":
        return "The request file exceeds the gateway size limit.";
    }
  }
  return writerMessage(error);
}

type ReviewCheck = { request: TransactionBatch; checkedCommit: string };

export function ReviewedRequestFile({ client, session, cut, review, slot, sequence, ready, submit }: {
  client: LocalClient;
  session: Status;
  cut: Cut;
  review: ReviewedReapplication;
  slot?: Pick<GatewayIdentity, "slot" | "generation">;
  sequence?: string;
  ready: boolean;
  submit: (request: TransactionBatch) => Promise<void>;
}) {
  const [file, setFile] = useState<File>();
  const [checked, setChecked] = useState<ReviewCheck>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const active = useRef<AbortController | undefined>(undefined);
  const latest = useRef(cut);
  latest.current = cut;
  const producer = session.delivery_gateway?.producer_id;

  useLayoutEffect(() => {
    setChecked(undefined);
    setBusy(false);
    setError("");
    return () => {
      active.current?.abort();
      active.current = undefined;
    };
  }, [client, session.instance_id, session.run_id, session.authority_epoch, producer, review.review,
    review.new_request_sha256, slot?.slot, slot?.generation, sequence]);

  function choose(next: File | undefined) {
    active.current?.abort();
    active.current = undefined;
    setFile(next);
    setChecked(undefined);
    setBusy(false);
    setError("");
  }

  async function check() {
    if (!file || !ready || active.current || !sequence || !producer || !slot) return;
    const operation = new AbortController();
    active.current = operation;
    setChecked(undefined);
    setError("");
    setBusy(true);
    try {
      if (file.size > MAX_TRANSACTION_BYTES) throw new ApiFailure("REQUEST_FILE_LIMIT");
      const bytes = await file.arrayBuffer();
      operation.signal.throwIfAborted();
      if (bytes.byteLength > MAX_TRANSACTION_BYTES) throw new ApiFailure("REQUEST_FILE_LIMIT");
      let text: string;
      try {
        text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
      } catch {
        throw new ApiFailure("REQUEST_FILE_INPUT");
      }
      const live = await client.status(operation.signal);
      if (live.instance_id !== session.instance_id || live.run_id !== session.run_id ||
          live.authority_epoch !== session.authority_epoch || live.delivery_gateway?.producer_id !== producer ||
          live.lifecycle !== "ready" || live.delivery_gateway.health !== "ready" ||
          BigInt(live.published_commit) < BigInt(latest.current.published_commit)) {
        throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
      }
      const reviews = await client.gatewayReapplications(live, operation.signal);
      operation.signal.throwIfAborted();
      if (!hasAvailableReview(reviews, review)) throw new ApiFailure("REAPPLICATION_UNAVAILABLE");
      const result = await client.fingerprintRequestFile(text, producer, sequence, live, operation.signal);
      if (active.current !== operation) return;
      if (result.request_sha256 !== review.new_request_sha256) throw new ApiFailure("REAPPLICATION_MISMATCH");
      if (result.request.expected_commit !== null && result.published_commit !== result.request.expected_commit) {
        throw new ApiFailure("STALE_PREVIEW");
      }
      // The replacement UUID has the same encoded width as the archived UUID.
      gatewaySubmissionBody({ ...slot, sequence, sha256: result.request_sha256, submission_id: review.submission_id },
        result.request, review.review);
      setChecked({ request: result.request, checkedCommit: result.published_commit });
    } catch (problem) {
      if (active.current === operation) setError(checkError(problem));
    } finally {
      if (active.current === operation) {
        active.current = undefined;
        setBusy(false);
      }
    }
  }

  const guard = checked?.request.expected_commit;
  const changed = guard !== undefined && guard !== null && guard !== cut.published_commit;
  return <section className="panel editor reviewed-request-file" aria-label="Reviewed request file">
    <h2>Reviewed request file</h2>
    <label className="typed-field">Replacement JSON file
      <input type="file" accept=".json,application/json" onChange={(event) => choose(event.target.files?.[0])} />
    </label>
    <div className="editor-actions">
      <button type="button" disabled={!file || busy || !ready || !sequence} onClick={() => void check()}>Check request file</button>
      <button type="button" disabled={!checked || busy || changed || !ready}
        onClick={() => { if (checked && ready && !changed) void submit(checked.request); }}>Submit reviewed request</button>
    </div>
    {busy && <p role="status">Checking the replacement file…</p>}
    {error && <p role="alert" className="error">{error}</p>}
    {checked && <p role="status">File matches the review. {checked.request.mutations.length} {checked.request.mutations.length === 1 ? "operation" : "operations"} checked at commit {checked.checkedCommit}.
      {guard && ` Expected commit ${guard}.`}{changed && " The current commit differs from the reviewed guard."}
    </p>}
  </section>;
}
