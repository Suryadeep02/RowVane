import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import type { Cut } from "./client.ts";
import { matchesCheckedPlan, readCsvImportCheck } from "./csv-import-recovery.ts";
import type { CsvImportCheck } from "./csv-import-recovery.ts";
import type { CsvReview } from "./csv-import-review.ts";

const statusLabel = {
  not_registered: "Ready for the first batch",
  pending: "One batch needs a retry",
  committed_pending: "The pending batch already committed",
  synchronized: "The saved progress matches the source",
  complete: "All batches are complete",
};
const resumeCommand = "rowvane-daemon ingest-live-file --runtime-dir RUNTIME --plan PLAN --input CSV";

export function CsvImportRecoveryPanel({ review, scope }: {
  review: CsvReview; scope: Cut;
}) {
  const [check, setCheck] = useState<CsvImportCheck>();
  const [planState, setPlanState] = useState<"checking" | "match" | "mismatch">();
  const [message, setMessage] = useState("");
  const generation = useRef(0);

  async function openCheck(event: ChangeEvent<HTMLInputElement>) {
    const file = event.currentTarget.files?.item(0);
    event.currentTarget.value = "";
    if (!file) return;
    const request = ++generation.current;
    setCheck(undefined);
    setPlanState(undefined);
    setMessage("");
    try {
      const artifact = await readCsvImportCheck(file, review, scope);
      if (generation.current === request) setCheck(artifact);
    } catch (problem) {
      if (generation.current === request) {
        setMessage(problem instanceof Error ? problem.message : "Could not open the CSV import check.");
      }
    }
  }

  async function comparePlan(event: ChangeEvent<HTMLInputElement>) {
    const file = event.currentTarget.files?.item(0);
    event.currentTarget.value = "";
    if (!file || !check) return;
    const request = ++generation.current;
    setPlanState("checking");
    setMessage("");
    try {
      const match = await matchesCheckedPlan(check, file);
      if (generation.current === request) setPlanState(match ? "match" : "mismatch");
    } catch {
      if (generation.current === request) {
        setPlanState(undefined);
        setMessage("Could not read the prepared plan. Choose the file again.");
      }
    }
  }

  const progress = check?.progress;
  return <details>
    <summary>Resume an interrupted import</summary>
    {review.plan_sha256 ? <>
      <p>Run <code>rowvane-daemon check-csv-import --runtime-dir RUNTIME --plan PLAN --input CSV</code> and save its output as JSON.</p>
      <div className="editor-actions">
        <label htmlFor="csv-import-check">CSV import check file</label>
        <input id="csv-import-check" type="file" accept=".json,application/json" onChange={(event) => void openCheck(event)} />
      </div>
    </> : <p>Generate a review with <code>--bind-plan yes</code> to verify progress for this plan.</p>}
    {message && <p className="error" role="alert">{message}</p>}
    {check && progress && <section aria-label="Checked import progress">
      <p role="status"><strong>{statusLabel[progress.state]}.</strong> Checked at commit {progress.published_commit}.</p>
      <dl className="metrics">
        <div><dt>Rows still to send</dt><dd>{progress.remaining_records}</dd></div>
        <div><dt>Batches still to send</dt><dd>{progress.remaining_transactions}</dd></div>
      </dl>
      {check.retained_receipt && <p>Batch {check.retained_receipt.offset} committed at {check.retained_receipt.commit}.</p>}
      <div className="editor-actions">
        <label htmlFor="csv-recovery-plan">Prepared plan to verify</label>
        <input id="csv-recovery-plan" type="file" accept=".json,application/json" onChange={(event) => void comparePlan(event)} />
      </div>
      {planState && <p role="status">{planState === "match" ? "The prepared plan matches this check." :
        planState === "checking" ? "Checking the prepared plan…" : "The prepared plan differs from this check. Choose the plan used by check-csv-import."}</p>}
      {planState === "match" && (progress.state === "complete" ? <p>You can leave the import as it is.</p>
        : <p>Use the same plan and CSV with <code>{resumeCommand}</code>. The daemon checks the current progress again before sending.</p>)}
    </section>}
  </details>;
}
