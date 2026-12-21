import { useLayoutEffect, useRef, useState } from "react";
import type { ChangeEvent } from "react";
import type { Cut } from "./client.ts";
import { matchesReviewedCsv, readCsvReview, verifyCsvHandoffPlan } from "./csv-import-review.ts";
import type { CsvPlanBinding, CsvReview } from "./csv-import-review.ts";
import { CsvImportRecoveryPanel } from "./csv-import-recovery-panel.tsx";
import { CheckedCsvImport, CsvImportWizard, useCsvImportWizard } from "./csv-import-wizard-panel.tsx";
import type { CsvDraftHandoff } from "./csv-import-wizard-panel.tsx";

type Check = "pending" | "match" | "mismatch" | "unreadable";

const checkMessages: Record<Check, string> = {
  pending: "Checking the selected file…",
  match: "The selected CSV matches the reviewed file.",
  mismatch: "This CSV differs from the reviewed file. Choose the original CSV or prepare a new plan.",
  unreadable: "Could not read the selected CSV. Choose the file again.",
};

const planMessages: Record<Check, string> = {
  pending: "Checking the prepared plan…",
  match: "The prepared plan matches this review.",
  mismatch: "The prepared plan differs from this review. Choose the original prepared plan.",
  unreadable: "Could not read the prepared plan. Choose the file again.",
};

export function CsvImportReviewPanel({ scope, handoff, clearHandoff }: {
  scope: Cut; handoff?: CsvDraftHandoff; clearHandoff?: () => void;
}) {
  const [review, setReview] = useState<CsvReview>();
  const wizard = useCsvImportWizard(review);
  const [reading, setReading] = useState(false);
  const [check, setCheck] = useState<Check>();
  const [planCheck, setPlanCheck] = useState<Check>();
  const [planBinding, setPlanBinding] = useState<CsvPlanBinding>();
  const [error, setError] = useState("");
  const sequence = useRef(0);
  const planSequence = useRef(0);
  const picker = useRef<HTMLInputElement>(null);
  const ready = check === "match" && planCheck === "match" && !wizard.reading && wizard.matchesReview;
  useLayoutEffect(() => {
    if (!ready || !handoff || !planBinding) clearHandoff?.();
  }, [ready, Boolean(handoff), planBinding, clearHandoff]);

  async function openReview(event: ChangeEvent<HTMLInputElement>) {
    const file = event.currentTarget.files?.item(0);
    event.currentTarget.value = "";
    if (!file) return;
    clearHandoff?.();
    const request = ++sequence.current;
    planSequence.current += 1;
    setReview(undefined);
    setCheck(undefined);
    setPlanCheck(undefined);
    setPlanBinding(undefined);
    setError("");
    setReading(true);
    try {
      const result = await readCsvReview(file);
      if (sequence.current === request) setReview(result);
    } catch (problem) {
      if (sequence.current === request) setError(problem instanceof Error ? problem.message : "Could not read the review.");
    } finally {
      if (sequence.current === request) setReading(false);
    }
  }

  async function verifyCsv(event: ChangeEvent<HTMLInputElement>) {
    const file = event.currentTarget.files?.item(0);
    event.currentTarget.value = "";
    if (!review || !file) return;
    clearHandoff?.();
    const request = ++sequence.current;
    setCheck("pending");
    try {
      const match = await matchesReviewedCsv(review, file);
      if (sequence.current === request) setCheck(match ? "match" : "mismatch");
    } catch {
      if (sequence.current === request) setCheck("unreadable");
    }
  }

  async function verifyPlan(event: ChangeEvent<HTMLInputElement>) {
    const file = event.currentTarget.files?.item(0);
    event.currentTarget.value = "";
    if (!review?.plan_sha256 || !file) return;
    clearHandoff?.();
    const request = ++planSequence.current;
    setPlanCheck("pending");
    setPlanBinding(undefined);
    try {
      const result = await verifyCsvHandoffPlan(review, file);
      if (planSequence.current === request) {
        setPlanCheck(result.matches ? "match" : "mismatch");
        setPlanBinding(result.binding);
      }
    } catch {
      if (planSequence.current === request) setPlanCheck("unreadable");
    }
  }

  function clear() {
    clearHandoff?.();
    sequence.current += 1;
    planSequence.current += 1;
    picker.current?.focus();
    setReview(undefined);
    setCheck(undefined);
    setPlanCheck(undefined);
    setPlanBinding(undefined);
    setError("");
    setReading(false);
  }

  const key = review?.columns.find((column) => column.name === review.primary_key);
  return <details id="workspace-csv-review" className="panel csv-review">
    <summary>Review a CSV import plan</summary>
    <CsvImportWizard wizard={wizard} />
    <p>Run <code>rowvane-daemon review-csv-snapshot --plan PLAN --input CSV --bind-plan yes</code> and save its output as JSON.</p>
    <div className="editor-actions">
      <label htmlFor="csv-review-file">CSV review file</label>
      <input id="csv-review-file" ref={picker} type="file" accept=".json,application/json" onChange={(event) => void openReview(event)} />
      {(review || reading || error) && <button type="button" onClick={clear}>Clear CSV review</button>}
    </div>
    {reading && <p role="status">Reading review…</p>}
    {error && <p role="alert" className="error">{error}</p>}
    {review && <section aria-labelledby="csv-review-title">
      <h2 id="csv-review-title">Import into <bdi>{review.table_name}</bdi></h2>
      <dl className="metrics">
        <div><dt>Rows</dt><dd>{review.total_rows}</dd></div>
        <div><dt>Batches</dt><dd>{review.transactions}</dd></div>
        <div><dt>Primary key</dt><dd><bdi>{review.primary_key}</bdi> ({key?.type})</dd></div>
      </dl>
      <div className="editor-actions">
        <label htmlFor="csv-review-original">Original CSV to verify</label>
        <input id="csv-review-original" type="file" accept=".csv,text/csv" onChange={(event) => void verifyCsv(event)} />
      </div>
      <p role="status">{check ? checkMessages[check] : "Select the original CSV to verify its fingerprint in this browser."}</p>
      {review.plan_sha256 ? <>
        <div className="editor-actions">
          <label htmlFor="csv-review-plan">Prepared CSV plan to verify</label>
          <input id="csv-review-plan" type="file" accept=".json,application/json" onChange={(event) => void verifyPlan(event)} />
        </div>
        <p role="status">{planCheck ? planMessages[planCheck] : "Select the prepared plan to verify it against this review."}</p>
        {planCheck === "match" && handoff && !planBinding && <p>The file matches the review fingerprint. Use a native prepared snapshot plan with matching table, source and column IDs for direct handoff.</p>}
      </> : <p>Generate a review with <code>--bind-plan yes</code> to verify the prepared plan.</p>}
      <p>Before starting the import, run <code>check-catalog</code> to check the plan against your workspace.</p>
      {check === "match" && planCheck === "match" && !wizard.reading && (wizard.matchesReview
        ? <CheckedCsvImport review={review} handoff={planBinding ? handoff : undefined} binding={planBinding} />
        : <p role="status" className="error">This review does not match the current CSV profile and schema choices. Prepare and review the selected schema again, or clear the CSV profile to use this review on its own.</p>)}
      <CsvImportRecoveryPanel key={scope.instance_id + ":" + scope.run_id} review={review} scope={scope} />
      <details>
        <summary>Show columns and plan details</summary>
        <div className="table-scroll" role="region" aria-label="CSV column types" tabIndex={0}>
          <table>
            <caption>Reviewed column types</caption>
            <thead><tr><th scope="col">Column</th><th scope="col">Type</th><th scope="col">Accepts NULL</th></tr></thead>
            <tbody>{review.columns.map((column) => <tr key={column.name}>
              <th scope="row"><bdi>{column.name}</bdi></th><td>{column.type}</td><td>{column.nullable ? "Yes" : "No"}</td>
            </tr>)}</tbody>
          </table>
        </div>
        <dl>
          <dt>Largest batch</dt><dd>{review.largest_transaction_rows} rows</dd>
          <dt>Original file SHA-256</dt><dd><code>{review.file_sha256}</code></dd>
          <dt>Table ID</dt><dd><code>{review.table_id}</code></dd>
          <dt>Source ID</dt><dd><code>{review.source_id}</code></dd>
        </dl>
      </details>
    </section>}
  </details>;
}
