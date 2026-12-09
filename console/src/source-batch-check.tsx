import { useLayoutEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, SourceBatchCheck, SourceSummary } from "./client.ts";

const outcomes = { applied: "Applied", duplicate: "Duplicate", stale: "Stale" } as const;

function failure(error: unknown): string {
  if (error instanceof ApiFailure) {
    switch (error.code) {
      case "SOURCE_BATCH_CHECK_INPUT": case "INVALID_BODY": return "Choose a UTF-8 JSON file containing one source batch.";
      case "SOURCE_BATCH_CHECK_SCOPE": return "The file names a different source.";
      case "SOURCE_BATCH_CHECK_LIMIT": case "FRAME_LIMIT": return "The batch exceeds the check or journal size limit.";
      case "SOURCE_BATCH_CUT_CHANGED": return "The workspace advanced. Check this file again at the current commit.";
      case "SOURCE_BATCH_CHECK_BUSY": case "VIEW_BUILDING": return "The engine is busy. Check the file again when it is ready.";
      case "SOURCE_OFFSET_GAP": return "The offset must follow the last accepted offset for this partition.";
      case "SOURCE_OFFSET_CONFLICT": return "This offset already has a different accepted batch.";
      case "SOURCE_OFFSET_EXPIRED": return "A newer offset has taken the place of this batch's receipt.";
      case "SOURCE_REVISION_CONFLICT": return "An accepted revision already has different values.";
      case "SOURCE_EPOCH_STALE": case "SCHEMA_VERSION_STALE": return "Use the source epoch and schema shown in the current inventory.";
      case "SOURCE_PARTITION_ENDED": return "This partition has ended.";
      case "WINDOW_FINAL": case "WINDOW_EXPIRED": return "This change would modify a finalized window.";
      case "RESTORE_RECONCILIATION_REQUIRED": return "Reconcile the restored workspace before checking delivery.";
      case "UNAUTHORIZED": return "Reconnect using the current session capability.";
    }
  }
  return "Could not check this source batch.";
}

export function SourceBatchChecker({ client, source, cut }: { client: LocalClient; source: SourceSummary; cut: Cut }) {
  const [file, setFile] = useState<File>();
  const [pending, setPending] = useState(false);
  const [problem, setProblem] = useState("");
  const [report, setReport] = useState<SourceBatchCheck>();
  const active = useRef<AbortController | undefined>(undefined);
  const latest = useRef(cut);
  latest.current = cut;
  useLayoutEffect(() => {
    setReport(undefined);
    setPending(false);
    setProblem("");
    return () => {
      active.current?.abort();
      active.current = undefined;
    };
  }, [client, source.source_id, source.epoch, cut.instance_id, cut.run_id]);

  function selectFile(next: File | undefined) {
    active.current?.abort();
    active.current = undefined;
    setFile(next);
    setPending(false);
    setReport(undefined);
    setProblem("");
  }

  async function check() {
    if (!file || active.current) return;
    const request = new AbortController();
    active.current = request;
    setReport(undefined);
    setProblem("");
    setPending(true);
    try {
      if (file.size > 1_048_576) throw new ApiFailure("SOURCE_BATCH_CHECK_LIMIT");
      const bytes = await file.arrayBuffer();
      if (active.current !== request) return;
      let data: string;
      try {
        data = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
      } catch {
        throw new ApiFailure("SOURCE_BATCH_CHECK_INPUT");
      }
      const expected = await client.status(request.signal);
      if (active.current !== request) return;
      if (expected.instance_id !== cut.instance_id || expected.run_id !== cut.run_id) {
        throw new ApiFailure("SOURCE_BATCH_CUT_CHANGED");
      }
      const checked = await client.checkSourceBatch(source.source_id, data, expected, request.signal);
      if (active.current === request) {
        if (BigInt(checked.published_commit) < BigInt(latest.current.published_commit)) {
          throw new ApiFailure("SOURCE_BATCH_CUT_CHANGED");
        }
        setReport(checked);
      }
    } catch (error) {
      if (active.current === request) setProblem(failure(error));
    } finally {
      if (active.current === request) {
        active.current = undefined;
        setPending(false);
      }
    }
  }

  return <section className="source-key-inspector" aria-label="Check a source batch">
    <label className="typed-field">Batch JSON file
      <input type="file" accept=".json,application/json" onChange={(event) => selectFile(event.target.files?.[0])} />
    </label>
    <div className="editor-actions">
      <button type="button" aria-disabled={!file || pending} onClick={() => void check()}>Check batch</button>
    </div>
    {pending && <p role="status">Checking the batch…</p>}
    {problem && <p role="alert" className="error">{problem}</p>}
    {report && <>
      <div role="status">
        <p>{report.state === "would_apply" ? "Proposed batch" : `Already committed at ${report.receipt_commit}`} · Checked commit {report.published_commit}</p>
        <p>Partition {report.partition} · Offset {report.offset} · Changed keys {report.changed_key_count}</p>
        {BigInt(report.published_commit) < BigInt(cut.published_commit) && <p>A newer commit is available.</p>}
      </div>
      <div className="table-scroll source-batch-outcomes" tabIndex={0} role="region" aria-label="Event outcomes">
        <table>
          <caption>Outcomes in file order</caption>
          <thead><tr><th scope="col">Event</th><th scope="col">Outcome</th></tr></thead>
          <tbody>{report.outcomes.map((outcome, index) => <tr key={index}>
            <th scope="row" className="numeric">{index + 1}</th><td>{outcomes[outcome]}</td>
          </tr>)}</tbody>
        </table>
      </div>
    </>}
  </section>;
}
