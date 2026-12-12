import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import type { Cut } from "./client.ts";
import { matchesReviewedCsv, readCsvReview } from "./csv-import-review.ts";
import type { CsvReview } from "./csv-import-review.ts";
import { CsvImportRecoveryPanel } from "./csv-import-recovery-panel.tsx";

type Check = "pending" | "match" | "mismatch" | "unreadable";

const checkMessages: Record<Check, string> = {
  pending: "Checking the selected file…",
  match: "The selected CSV matches the reviewed file.",
  mismatch: "This CSV differs from the reviewed file. Choose the original CSV or prepare a new plan.",
  unreadable: "Could not read the selected CSV. Choose the file again.",
};

export function CsvImportReviewPanel({ scope }: { scope: Cut }) {
  const [review, setReview] = useState<CsvReview>();
  const [reading, setReading] = useState(false);
  const [check, setCheck] = useState<Check>();
  const [error, setError] = useState("");
  const sequence = useRef(0);
  const picker = useRef<HTMLInputElement>(null);

  async function openReview(event: ChangeEvent<HTMLInputElement>) {
    const file = event.currentTarget.files?.item(0);
    event.currentTarget.value = "";
    if (!file) return;
    const request = ++sequence.current;
    setReview(undefined);
    setCheck(undefined);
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
    const request = ++sequence.current;
    setCheck("pending");
    try {
      const match = await matchesReviewedCsv(review, file);
      if (sequence.current === request) setCheck(match ? "match" : "mismatch");
    } catch {
      if (sequence.current === request) setCheck("unreadable");
    }
  }

  function clear() {
    sequence.current += 1;
    picker.current?.focus();
    setReview(undefined);
    setCheck(undefined);
    setError("");
    setReading(false);
  }

  const key = review?.columns.find((column) => column.name === review.primary_key);
  return <details id="workspace-csv-review" className="panel csv-review">
    <summary>Review a CSV import plan</summary>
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
      <p>Before starting the import, run <code>check-catalog</code> to check the plan against your workspace.</p>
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
