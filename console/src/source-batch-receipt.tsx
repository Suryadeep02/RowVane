import { useLayoutEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, SourceBatchCommit, SourceBatchIntent, SourceBatchOutcome } from "./client.ts";
import type { SourceBatchDelivery } from "./source-batch-tracking.ts";
import { downloadJson } from "./download-json.ts";

const outcomes = { applied: "Applied", duplicate: "Duplicate", stale: "Stale" } as const;

export function sourceBatchProblem(error: unknown, fallback = "Could not check this source batch."): string {
  if (error instanceof ApiFailure) {
    switch (error.code) {
      case "SOURCE_BATCH_CHECK_INPUT": case "INVALID_BODY": return "Choose a UTF-8 JSON file containing one source batch.";
      case "SOURCE_BATCH_CHECK_SCOPE": return "The file names a different source.";
      case "SOURCE_BATCH_CHECK_LIMIT": case "FRAME_LIMIT": return "The batch exceeds the check or journal size limit.";
      case "SOURCE_BATCH_CUT_CHANGED": case "SOURCE_BATCH_CHECK_CUT_CHANGED":
        return "The workspace advanced. Check this file again at the current commit.";
      case "VIEW_GENERATION_STALE": case "UNKNOWN_VIEW": return "Refresh the saved report and check the source batch again.";
      case "SOURCE_BATCH_WORKSPACE_CHANGED": return "Reconnect to the workspace branch that submitted the batch.";
      case "SOURCE_BATCH_FILE_CHANGED": return "Check the batch file you originally submitted.";
      case "SOURCE_BATCH_TRACKING_UNAVAILABLE": return "The tab could not save receipt tracking. Enable session storage before submitting.";
      case "SOURCE_BATCH_TRACKING_INVALID": return "The tab's saved receipt tracking could not be read.";
      case "SOURCE_BATCH_TRACKING_CONFLICT": return "This tab is already tracking another source batch.";
      case "WRITER_NOT_READY": return "Enable or resume writes in Workspace.";
      case "SOURCE_BATCH_CHECK_BUSY": case "VIEW_BUILDING": return "The engine is busy. Check the file again when it is ready.";
      case "SOURCE_OFFSET_GAP": return "The offset must follow the last accepted offset for this partition.";
      case "SOURCE_OFFSET_CONFLICT": return "This offset already has a different accepted batch.";
      case "SOURCE_OFFSET_EXPIRED": return "A newer offset has taken the place of this batch's receipt.";
      case "SOURCE_REVISION_CONFLICT": return "An accepted revision already has different values.";
      case "SOURCE_EPOCH_STALE": case "SCHEMA_VERSION_STALE": return "Use the source epoch and schema shown in the current inventory.";
      case "SOURCE_PARTITION_ENDED": return "This partition has ended.";
      case "UNKNOWN_SOURCE": case "SOURCE_PARTITION": return "The workspace does not have this source partition.";
      case "WINDOW_FINAL": case "WINDOW_EXPIRED": return "This change would modify a finalized window.";
      case "RESTORE_RECONCILIATION_REQUIRED": return "Reconcile the restored workspace before checking delivery.";
      case "UNAUTHORIZED": return "Reconnect using the current session capability.";
    }
  }
  return fallback;
}

export function SourceBatchOutcomes({ events, label }: { events: readonly SourceBatchOutcome[]; label: string }) {
  return <div className="table-scroll source-batch-outcomes" tabIndex={0} role="region" aria-label={label}>
    <table>
      <caption>Outcomes in file order</caption>
      <thead><tr><th scope="col">Event</th><th scope="col">Outcome</th></tr></thead>
      <tbody>{events.map((outcome, index) => <tr key={index}>
        <th scope="row" className="numeric">{index + 1}</th><td>{outcomes[outcome]}</td>
      </tr>)}</tbody>
    </table>
  </div>;
}

export function sourceReceiptDocument(intent: SourceBatchIntent, commit: SourceBatchCommit) {
  return {
    instance_id: commit.instance_id, run_id: commit.run_id, published_commit: commit.published_commit,
    source_id: intent.source_id, epoch: intent.epoch, partition: intent.partition, request_sha256: intent.request_sha256,
    outcome: "committed", commit_id: commit.receipt.commit, replayed_receipt: commit.replayed_receipt,
    receipt: commit.receipt,
  };
}

export function SourceBatchReceiptDisplay({ document }: { document: ReturnType<typeof sourceReceiptDocument> }) {
  const { commit, offset, changed_key_count } = document.receipt;
  return <>
    <div role="status">
      <p>{document.replayed_receipt ? `Batch offset ${offset} confirmed at commit ${commit}.`
        : `Batch offset ${offset} committed at ${commit}.`}</p>
      <p>Partition {document.partition} · Changed keys {changed_key_count}</p>
    </div>
    <SourceBatchOutcomes label="Committed event outcomes" events={document.receipt.outcomes} />
    <button type="button" onClick={() => downloadJson(
      `source-receipt-${document.source_id}-${document.partition}-${offset}.json`, document,
    )}>Download batch receipt</button>
  </>;
}

export function PendingSourceBatch({ client, cut, delivery }: {
  client: LocalClient;
  cut: Cut;
  delivery: SourceBatchDelivery;
}) {
  const pending = delivery.session.pending;
  const [problem, setProblem] = useState("");
  const [notice, setNotice] = useState("");
  const [dismissible, setDismissible] = useState(false);
  const [reading, setReading] = useState(false);
  const [settled, setSettled] = useState<ReturnType<typeof sourceReceiptDocument>>();
  const active = useRef<AbortController | undefined>(undefined);
  const latest = useRef(cut);
  latest.current = cut;
  const receipt = settled?.instance_id === cut.instance_id && settled.run_id === cut.run_id ? settled : undefined;

  useLayoutEffect(() => {
    setProblem("");
    setNotice("");
    setReading(false);
    setDismissible(false);
    if (pending) setSettled(undefined);
    return () => {
      active.current?.abort();
      active.current = undefined;
    };
  }, [client, cut.instance_id, cut.run_id, pending]);

  async function inspectReceipt() {
    if (!pending || delivery.session.active || active.current) return;
    const request = new AbortController();
    active.current = request;
    setReading(true);
    setProblem("");
    setNotice("");
    setSettled(undefined);
    setDismissible(false);
    try {
      const current = await client.status(request.signal);
      if (current.instance_id !== cut.instance_id || current.run_id !== cut.run_id ||
          BigInt(current.published_commit) < BigInt(latest.current.published_commit)) {
        throw new ApiFailure("SOURCE_BATCH_WORKSPACE_CHANGED");
      }
      const result = await client.inspectSourceBatchReceipt(pending, current, request.signal);
      if (active.current !== request) return;
      if (result.state === "retained") {
        delivery.session.remember(pending, false);
        setSettled(sourceReceiptDocument(pending, { ...result, replayed_receipt: true }));
        delivery.onChanged(result);
      } else {
        setNotice("The batch is still unconfirmed. Check the original file to retry it, or reconcile the source before dismissing tracking.");
        setDismissible(true);
      }
    } catch (error) {
      if (active.current === request) {
        setProblem(sourceBatchProblem(error, "Could not confirm this source batch receipt."));
        setDismissible(error instanceof ApiFailure && [
          "SOURCE_BATCH_WORKSPACE_CHANGED", "SOURCE_OFFSET_CONFLICT", "SOURCE_OFFSET_EXPIRED",
          "SOURCE_EPOCH_STALE", "SCHEMA_VERSION_STALE", "SOURCE_PARTITION_ENDED", "UNKNOWN_SOURCE", "SOURCE_PARTITION",
        ].includes(error.code));
      }
    } finally {
      if (active.current === request) {
        active.current = undefined;
        setReading(false);
      }
    }
  }

  if (!pending && !receipt) return null;
  return <section className="panel source-key-inspector" aria-label="Pending source batch">
    {pending && <>
      <p>Pending batch for partition {pending.partition} at offset {pending.offset}.</p>
      <p className="numeric">Source {pending.source_id}</p>
      <div className="editor-actions">
        <button type="button" disabled={reading || delivery.session.active} onClick={() => void inspectReceipt()}>
          Check batch receipt
        </button>
        {dismissible && <button type="button" disabled={reading || delivery.session.active} onClick={() => {
          delivery.session.remember(pending, false);
          setDismissible(false);
          setProblem("");
        }}>Dismiss pending receipt</button>}
      </div>
    </>}
    {reading && <p role="status">Checking the batch receipt…</p>}
    {problem && <p role="alert" className="error">{problem}</p>}
    {notice && <p role="status">{notice}</p>}
    {!pending && receipt && <SourceBatchReceiptDisplay document={receipt} />}
  </section>;
}
