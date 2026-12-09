import { useLayoutEffect, useRef, useState } from "react";
import type { BrowserWriter, PreparedFileScope } from "./browser-writer.ts";
import { ApiFailure } from "./client.ts";
import type { CatalogView, Cut, LocalClient, ReportImpactTarget, TransactionCheck } from "./client.ts";
import { TransactionReportImpact, TransactionReportPicker } from "./transaction-report-impact.tsx";
import { readTransactionFile } from "./transaction-file.ts";
import { writerMessage } from "./workspace-writes.tsx";

function atCurrentCut(report: TransactionCheck, latest: Cut) {
  return report.instance_id === latest.instance_id && report.run_id === latest.run_id &&
    BigInt(report.published_commit) >= BigInt(latest.published_commit);
}

function checkProblem(error: unknown) {
  if (!(error instanceof ApiFailure)) return "The transaction file could not be read.";
  switch (error.code) {
    case "INVALID_BODY": case "REQUEST_FILE_INPUT": return "Choose a UTF-8 JSON file containing one typed transaction batch.";
    case "BODY_LIMIT": case "REQUEST_FILE_LIMIT": return "The transaction file exceeds the request size limit.";
    case "TRANSACTION_CHECK_LIMIT": return "The transaction exceeds the check budget. Prepare a smaller batch.";
    case "TRANSACTION_CHECK_BUSY": return "Another check is running. Try again shortly.";
    case "TRANSACTION_CHECK_CUT_CHANGED": return "The published commit changed. Check the file again.";
    case "VIEW_GENERATION_STALE": return "Refresh the saved report and check the file again.";
    default: return writerMessage(error);
  }
}

export function PreparedTransactionFile({ client, cut, authority, writer, reports, ready, busy, canAttach, review, attach, submit }: {
  client: LocalClient;
  cut: Cut;
  authority?: string;
  writer: BrowserWriter | null;
  reports: CatalogView[];
  ready: boolean;
  busy: boolean;
  canAttach: boolean;
  review: (contents: string, signal: AbortSignal, report?: ReportImpactTarget) => Promise<TransactionCheck>;
  attach: (contents: string, signal: AbortSignal) => Promise<"attached" | "committed">;
  submit: (report: TransactionCheck, scope: PreparedFileScope) => Promise<void>;
}) {
  const [file, setFile] = useState<File>();
  const [reportId, setReportId] = useState("");
  const [checked, setChecked] = useState<TransactionCheck>();
  const [checking, setChecking] = useState(false);
  const [problem, setProblem] = useState("");
  const [notice, setNotice] = useState("");
  const active = useRef<AbortController | undefined>(undefined);
  const latest = useRef(cut);
  const selectedReport = reports.find((report) => report.view_id === reportId);
  const fresh = checked && atCurrentCut(checked, cut);

  useLayoutEffect(() => { latest.current = cut; }, [cut]);
  useLayoutEffect(() => {
    setChecking(false);
    setChecked(undefined);
    setProblem("");
    setNotice("");
    return () => {
      active.current?.abort();
      active.current = undefined;
    };
  }, [client, writer, cut.instance_id, cut.run_id, authority, selectedReport?.view_id, selectedReport?.generation]);

  function choose(next: File | undefined) {
    active.current?.abort();
    active.current = undefined;
    setFile(next);
    setChecked(undefined);
    setChecking(false);
    setProblem("");
    setNotice("");
  }

  async function read(mode: "check" | "attach") {
    if (!file || !writer || busy || active.current || (mode === "check" ? !ready : !canAttach)) return;
    const operation = new AbortController();
    active.current = operation;
    setChecked(undefined);
    setProblem("");
    setNotice("");
    setChecking(true);
    try {
      const contents = await readTransactionFile(file, operation.signal);
      if (mode === "attach") {
        const outcome = await attach(contents, operation.signal);
        if (active.current === operation) setNotice(outcome === "attached"
          ? "Original file attached. Use Retry exact batch to send it." : "The original request already committed.");
        return;
      }
      const result = await review(contents, operation.signal, selectedReport);
      if (active.current !== operation) return;
      if (!atCurrentCut(result, latest.current)) throw new ApiFailure("STALE_PREVIEW");
      setChecked(result);
    } catch (error) {
      if (active.current === operation) setProblem(checkProblem(error));
    } finally {
      if (active.current === operation) {
        active.current = undefined;
        setChecking(false);
      }
    }
  }

  async function send() {
    if (!checked || !fresh || !ready || busy || active.current) return;
    const operation = new AbortController();
    active.current = operation;
    setChecked(undefined);
    try {
      await submit(checked, { signal: operation.signal, latest: () => latest.current });
    } finally {
      if (active.current === operation) active.current = undefined;
    }
  }

  return <section className="panel editor" aria-labelledby="prepared-transaction-heading">
    <h2 id="prepared-transaction-heading">Prepared transaction file</h2>
    <label className="typed-field">Transaction JSON file
      <input type="file" accept=".json,application/json" disabled={busy} onChange={(event) => choose(event.target.files?.[0])} />
    </label>
    <TransactionReportPicker reports={reports} selected={selectedReport} onSelect={setReportId} disabled={busy} />
    <div className="editor-actions">
      {canAttach && <button type="button" disabled={!file || busy || checking}
        onClick={() => void read("attach")}>Attach original file</button>}
      <button type="button" disabled={!file || !ready || busy || checking} onClick={() => void read("check")}>Check transaction file</button>
      <button type="button" disabled={!fresh || !ready || busy || checking} onClick={() => void send()}>Submit checked file</button>
    </div>
    {checking && <p role="status">Checking the transaction file…</p>}
    {notice && <p role="status">{notice}</p>}
    {problem && <p role="alert" className="error">{problem}</p>}
    {fresh && <p role="status">Checked at commit {checked.published_commit}. {checked.operation_count} {checked.operation_count === "1" ? "operation" : "operations"}
      {` would change ${checked.changed_key_count} ${checked.changed_key_count === "1" ? "key" : "keys"}.`}</p>}
    {fresh && <TransactionReportImpact report={selectedReport} impact={checked.report_impact} />}
    {checked && !fresh && <p role="status">The published commit changed. Check the file again.</p>}
  </section>;
}
