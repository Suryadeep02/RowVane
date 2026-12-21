import { useLayoutEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { CatalogView, Cut, LocalClient, SourceBatchCheck, SourceBatchIntent, SourceSummary } from "./client.ts";
import { SourceBatchOutcomes, SourceBatchReceiptDisplay, sourceBatchProblem, sourceReceiptDocument } from "./source-batch-receipt.tsx";
import type { SourceBatchDelivery } from "./source-batch-tracking.ts";
import { TransactionReportImpact, TransactionReportPicker } from "./transaction-report-impact.tsx";

function sameBatch(pending: SourceBatchIntent, report: SourceBatchCheck) {
  return pending.instance_id === report.instance_id && pending.source_id === report.source_id &&
    pending.epoch === report.epoch && pending.partition === report.partition && pending.offset === report.offset &&
    pending.request_sha256 === report.request_sha256 && pending.event_count === report.outcomes.length;
}

export function SourceBatchChecker({ client, source, cut, delivery, reports = [] }: {
  client: LocalClient;
  source: SourceSummary;
  cut: Cut;
  delivery?: SourceBatchDelivery;
  reports?: CatalogView[];
}) {
  const [file, setFile] = useState<File>();
  const [pending, setPending] = useState(false);
  const [problem, setProblem] = useState("");
  const [report, setReport] = useState<SourceBatchCheck>();
  const [reportId, setReportId] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [settled, setSettled] = useState<ReturnType<typeof sourceReceiptDocument>>();
  const active = useRef<AbortController | undefined>(undefined);
  const latest = useRef(cut);
  latest.current = cut;
  const tracked = delivery?.session.pending;
  const outstanding = tracked?.source_id === source.source_id ? tracked : undefined;
  const selectedReport = reports.find((item) => item.view_id === reportId);
  const matchingReport = !report || report.state === "already_committed" || (selectedReport
    ? report.report_impact?.view_id === selectedReport.view_id && report.report_impact.generation === selectedReport.generation
    : report.report_impact === undefined);
  const visible = matchingReport ? report : undefined;
  const submitReady = delivery?.access?.ready && !delivery.access.busy && !delivery.session.active &&
    !pending && !submitting && matchingReport && report?.state === "would_apply" && !!report.request_sha256 &&
    BigInt(report.published_commit) >= BigInt(cut.published_commit) && (!tracked || sameBatch(tracked, report));

  useLayoutEffect(() => {
    setReport(undefined);
    setPending(false);
    setProblem("");
    setSettled(undefined);
    setSubmitting(false);
    return () => {
      active.current?.abort();
      active.current = undefined;
    };
  }, [client, source.source_id, source.epoch, cut.instance_id, cut.run_id]);

  useLayoutEffect(() => {
    if (submitting) return;
    active.current?.abort();
    active.current = undefined;
    setPending(false);
    setReport(undefined);
    setProblem("");
  }, [selectedReport?.view_id, selectedReport?.generation]);

  function selectFile(next: File | undefined) {
    if (submitting) return;
    active.current?.abort();
    active.current = undefined;
    setFile(next);
    setPending(false);
    setReport(undefined);
    setProblem("");
    setSettled(undefined);
  }

  async function check() {
    if (!file || active.current) return;
    const request = new AbortController();
    active.current = request;
    setReport(undefined);
    setProblem("");
    setSettled(undefined);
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
      const checked = await client.checkSourceBatch(source.source_id, data, expected, request.signal, selectedReport);
      if (active.current === request) {
        if (BigInt(checked.published_commit) < BigInt(latest.current.published_commit)) {
          throw new ApiFailure("SOURCE_BATCH_CUT_CHANGED");
        }
        setReport(checked);
      }
    } catch (error) {
      if (active.current === request) setProblem(sourceBatchProblem(error));
    } finally {
      if (active.current === request) {
        active.current = undefined;
        setPending(false);
      }
    }
  }

  async function submit() {
    const access = delivery?.access;
    if (!delivery || !access || !report || !submitReady || active.current) return;
    const release = delivery.session.claim();
    if (!release) return;
    const request = new AbortController();
    active.current = request;
    setSubmitting(true);
    setProblem("");
    setSettled(undefined);
    access.onWriting(true);
    let sent: SourceBatchIntent | undefined;
    try {
      const authorized = await access.authorize();
      request.signal.throwIfAborted();
      const current = await client.status(request.signal);
      if (current.instance_id !== authorized.instance_id || current.run_id !== authorized.run_id ||
          BigInt(current.published_commit) < BigInt(authorized.published_commit) ||
          BigInt(current.published_commit) < BigInt(latest.current.published_commit)) {
        throw new ApiFailure("SOURCE_BATCH_CHECK_CUT_CHANGED");
      }
      const intent = client.checkedSourceIntent(report, current);
      if (tracked) {
        if (tracked.authority_epoch !== intent.authority_epoch) throw new ApiFailure("SOURCE_BATCH_WORKSPACE_CHANGED");
        if (!sameBatch(tracked, report)) throw new ApiFailure("SOURCE_BATCH_FILE_CHANGED");
      }
      const attempt = tracked ?? intent;
      delivery.session.remember(attempt, true);
      sent = attempt;
      const result = await client.submitCheckedSourceBatch(report, current, request.signal);
      delivery.session.remember(sent, false);
      if (active.current === request) {
        setReport(undefined);
        setSettled(sourceReceiptDocument(sent, result));
        delivery.onChanged(result);
      }
    } catch (error) {
      const refused = error instanceof ApiFailure && error.serverStatus !== undefined && error.code !== "OUTCOME_UNKNOWN";
      if (sent && refused && !tracked) delivery.session.remember(sent, false);
      if (active.current === request) {
        if (sent || (error instanceof ApiFailure && error.code === "SOURCE_BATCH_CHECK_CUT_CHANGED")) setReport(undefined);
        setProblem(sent && !refused
          ? "The batch outcome is unknown. Check its receipt before trying again."
          : sourceBatchProblem(error, "The workspace could not submit this source batch."));
      }
    } finally {
      if (active.current === request) {
        active.current = undefined;
        setSubmitting(false);
      }
      access.onWriting(false);
      release();
    }
  }

  return <section className="source-key-inspector" aria-label="Check a source batch">
    <label className="typed-field">Batch JSON file
      <input type="file" accept=".json,application/json" disabled={submitting} onChange={(event) => selectFile(event.target.files?.[0])} />
    </label>
    <TransactionReportPicker reports={reports} selected={selectedReport} onSelect={setReportId} disabled={submitting} />
    <div className="editor-actions">
      <button type="button" aria-disabled={!file || pending || submitting} onClick={() => void check()}>Check batch</button>
      {delivery && visible?.request_sha256 && visible.state === "would_apply" && <button type="button"
        disabled={!submitReady} onClick={() => void submit()}>{tracked ? "Retry checked batch" : "Submit checked batch"}</button>}
    </div>
    {pending && <p role="status">Checking the batch…</p>}
    {submitting && <p role="status">Submitting the checked batch…</p>}
    {delivery && visible?.state === "would_apply" && !delivery.access?.ready && <p>Enable or resume writes in Workspace to submit the batch.</p>}
    {outstanding && visible?.state === "would_apply" && !sameBatch(outstanding, visible) && <p>Check the original saved file before retrying.</p>}
    {settled && <SourceBatchReceiptDisplay document={settled} />}
    {problem && <p role="alert" className="error">{problem}</p>}
    {visible && <>
      <div role="status">
        <p>{visible.state === "would_apply" ? "Proposed batch" : `Already committed at ${visible.receipt_commit}`} · Checked commit {visible.published_commit}</p>
        <p>Partition {visible.partition} · Offset {visible.offset} · Changed keys {visible.changed_key_count}</p>
        {BigInt(visible.published_commit) < BigInt(cut.published_commit) && <p>A newer commit is available.</p>}
      </div>
      <SourceBatchOutcomes label="Event outcomes" events={visible.outcomes} />
      <TransactionReportImpact report={selectedReport} impact={BigInt(visible.published_commit) >= BigInt(cut.published_commit) ? visible.report_impact : undefined} />
    </>}
  </section>;
}
