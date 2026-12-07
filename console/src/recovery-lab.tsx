import { useRef, useState } from "react";
import type { ChangeEvent } from "react";
import type { Status } from "./client.ts";
import { parseRecoveryReport, RECOVERY_REPORT_BYTES } from "./recovery-report.ts";
import type { RecoveryFailure, RecoveryReport } from "./recovery-report.ts";

export function RecoveryLab({ status }: { status: Status }) {
  const [report, setReport] = useState<RecoveryReport | RecoveryFailure | null>(null);
  const [problem, setProblem] = useState("");
  const selection = useRef(0);
  const gateway = status.delivery_gateway?.restore_position;

  async function loadReport(event: ChangeEvent<HTMLInputElement>) {
    const input = event.currentTarget;
    const file = input.files?.[0];
    input.value = "";
    if (!file) return;
    const attempt = ++selection.current;
    setProblem("");
    try {
      if (file.size > RECOVERY_REPORT_BYTES) throw new Error("The recovery report exceeds 32 KiB.");
      const checked = parseRecoveryReport(await file.text());
      if (attempt === selection.current) setReport(checked);
    } catch (error) {
      if (attempt === selection.current) {
        setProblem(error instanceof Error ? error.message : "The recovery report could not be opened.");
      }
    }
  }

  return (
    <>
      <section className="panel">
        <h2>Live engine recovery status</h2>
        <dl className="metrics">
          <div><dt>Engine state</dt><dd>{status.lifecycle.replaceAll("_", " ")}</dd></div>
          <div><dt>Published commit</dt><dd>{status.published_commit}</dd></div>
          <div><dt>Replayed records</dt><dd>{status.replayed_frames ?? "—"}</dd></div>
        </dl>
        <p className="result-instance">Engine instance <span className="numeric">{status.instance_id}</span></p>
      </section>
      {status.restore_base_commit !== undefined && <section className="panel">
        <h2>Restored workspace</h2>
        <p>Writes and queued delivery are paused for reconciliation.</p>
        <dl className="metrics">
          <div><dt>Restore point</dt><dd>{status.restore_base_commit}</dd></div>
          {gateway && <>
            <div><dt>Gateway registered at commit</dt><dd>{gateway.registration_commit}</dd></div>
            <div><dt>Gateway sequence in engine</dt><dd>{gateway.engine_high_water}</dd></div>
            <div><dt>Gateway sequence in ledger</dt><dd>{gateway.ledger_high_water}</dd></div>
            <div><dt>Last gateway receipt commit</dt><dd>{gateway.ledger_receipt_commit ?? "None"}</dd></div>
          </>}
        </dl>
        {gateway && <p>Open Workspace to inspect each client’s last submission.</p>}
      </section>}
      <section className="panel editor">
        <h2>Recorded native recovery experiment</h2>
        <details>
          <summary>Run a fresh revenue recovery lab</summary>
          <p>The supervisor starts a disposable daemon, checkpoints the sample at commit 5 and waits for acknowledgment of commit 6. It kills that owned process and reopens the same marked workspace. The expected recovered cut is commit 6 with its original submission receipt.</p>
          <pre>python3 -I -B testkit/recovery_lab.py --workspace NEW_PATH</pre>
          <p>The experiment measures process-kill recovery on this host. Power-loss validation requires a separate test.</p>
        </details>
        <label htmlFor="recovery-report">Open recorded recovery.json</label>
        <input id="recovery-report" type="file" accept=".json,application/json" onChange={(event) => void loadReport(event)} />
        {problem && <p className="error" role="alert">{problem}</p>}
        {report?.mode === "recorded_recovery_failure" && <>
          <p role="status">Recorded experiment failed during {report.phase.replaceAll("_", " ")}.</p>
          <p className="numeric">{report.code}</p>
          {report.child_exit_status === -9 && <p>The owned process exited with SIGKILL before the failure was recorded.</p>}
        </>}
        {report?.mode === "native_process_kill" && <>
          <p role="status">Recorded result matched the exact revenue fixture at recovered commit {report.after.recovered_commit}.</p>
          <p className="result-instance">Recorded engine instance <span className="numeric">{report.instance_id}</span></p>
          <dl className="metrics">
            <div><dt>Process exit</dt><dd>{report.child_exit_status} (SIGKILL)</dd></div>
            <div><dt>Last checkpoint</dt><dd>{report.before.checkpoint_cut}</dd></div>
            <div><dt>Acknowledged commit</dt><dd>{report.before.acknowledged_commit}</dd></div>
            <div><dt>Recovered commit</dt><dd>{report.after.recovered_commit}</dd></div>
            <div><dt>Records replayed</dt><dd>{report.after.replayed_frames}</dd></div>
            <div><dt>Incomplete tail bytes repaired</dt><dd>{report.after.repaired_tail_bytes}</dd></div>
          </dl>
          <p>The exact retry replayed its durable receipt. The daemon issued a new capability.</p>
          <p className="result-instance">Daemon SHA-256 <span className="numeric">{report.daemon_sha256}</span></p>
          <p>Recorded on {report.platform.os} {report.platform.machine} with filesystem {report.platform.filesystem}.</p>
          <details><summary>Recovered typed result</summary>
            <pre>{JSON.stringify(report.comparison.observed_rows, null, 2)}</pre>
          </details>
        </>}
      </section>
    </>
  );
}
