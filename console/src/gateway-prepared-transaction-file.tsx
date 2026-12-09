import { useLayoutEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, Status } from "./client.ts";
import type { GatewayFileCheck, GatewayFileScope, GatewayWriter } from "./gateway-writer.ts";
import { readTransactionFile } from "./transaction-file.ts";
import { writerMessage } from "./workspace-writes.tsx";

function isCurrent(report: GatewayFileCheck, cut: Cut) {
  return report.instance_id === cut.instance_id && report.run_id === cut.run_id &&
    BigInt(report.published_commit) >= BigInt(cut.published_commit);
}

function fileProblem(error: unknown) {
  if (error instanceof ApiFailure) {
    if (error.code === "INVALID_BODY" || error.code === "REQUEST_FILE_INPUT") {
      return "Choose a UTF-8 JSON file containing one typed transaction batch.";
    }
    if (error.code === "REQUEST_FILE_LIMIT" || error.code === "BODY_LIMIT") {
      return "This transaction file exceeds the gateway request size limit.";
    }
  }
  return writerMessage(error);
}

export function GatewayPreparedTransactionFile({ client, cut, session, writer, canCheck, ready, busy, review, deliver }: {
  client: LocalClient;
  cut: Cut;
  session: Status;
  writer: GatewayWriter | null;
  canCheck: boolean;
  ready: boolean;
  busy: boolean;
  review: (contents: string, signal: AbortSignal) => Promise<GatewayFileCheck>;
  deliver: (report: GatewayFileCheck, scope: GatewayFileScope) => Promise<void>;
}) {
  const [file, setFile] = useState<File>();
  const [proof, setProof] = useState<GatewayFileCheck>();
  const [checking, setChecking] = useState(false);
  const [problem, setProblem] = useState("");
  const active = useRef<AbortController | undefined>(undefined);
  const latest = useRef(cut);
  const fresh = proof && isCurrent(proof, cut);

  useLayoutEffect(() => { latest.current = cut; }, [cut]);
  useLayoutEffect(() => {
    setProof(undefined);
    setProblem("");
    setChecking(false);
    return () => {
      active.current?.abort();
      active.current = undefined;
    };
  }, [client, session.instance_id, session.run_id, session.authority_epoch, session.delivery_gateway?.producer_id,
    writer, writer?.client?.slot, writer?.client?.generation, writer?.nextSequence]);

  function choose(next: File | undefined) {
    active.current?.abort();
    active.current = undefined;
    setFile(next);
    setChecking(false);
    setProof(undefined);
    setProblem("");
  }

  async function check() {
    if (!file || !canCheck || busy || active.current) return;
    const operation = new AbortController();
    active.current = operation;
    setProof(undefined);
    setProblem("");
    setChecking(true);
    try {
      const contents = await readTransactionFile(file, operation.signal);
      const result = await review(contents, operation.signal);
      if (active.current !== operation) return;
      if (!isCurrent(result, latest.current)) throw new ApiFailure("STALE_PREVIEW");
      setProof(result);
    } catch (error) {
      if (active.current === operation) setProblem(fileProblem(error));
    } finally {
      if (active.current === operation) {
        active.current = undefined;
        setChecking(false);
      }
    }
  }

  async function send() {
    if (!proof || !fresh || !ready || busy || active.current) return;
    const operation = new AbortController();
    active.current = operation;
    setProof(undefined);
    try {
      await deliver(proof, { signal: operation.signal, latest: () => latest.current });
    } finally {
      if (active.current === operation) active.current = undefined;
    }
  }

  return <section className="panel editor" aria-labelledby="gateway-prepared-transaction-heading">
    <h2 id="gateway-prepared-transaction-heading">Prepared transaction file</h2>
    <label className="typed-field">Transaction JSON file
      <input type="file" accept=".json,application/json" disabled={busy} onChange={(event) => choose(event.target.files?.[0])} />
    </label>
    <div className="editor-actions">
      <button type="button" disabled={!file || !canCheck || busy || checking} onClick={() => void check()}>Check transaction file</button>
      <button type="button" disabled={!fresh || !ready || busy || checking} onClick={() => void send()}>Deliver checked file</button>
    </div>
    {checking && <p role="status">Checking the transaction file…</p>}
    {problem && <p role="alert" className="error">{problem}</p>}
    {fresh && <p role="status">File verified at commit {proof.published_commit}. {proof.operation_count} {proof.operation_count === "1" ? "operation" : "operations"}
      {` for slot ${proof.slot}, generation ${proof.generation}, sequence ${proof.sequence}.`}</p>}
    {proof && !fresh && <p role="status">The published commit changed. Check the file again.</p>}
  </section>;
}
