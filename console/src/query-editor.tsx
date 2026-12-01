import { useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, ViewRegistration } from "./client.ts";
import { revenueSample } from "./sample.ts";

function sqlProblem(error: unknown, sql: string) {
  if (!(error instanceof ApiFailure)) return "The SQL request is unavailable.";
  const messages: Record<string, string> = {
    UNSUPPORTED_SQL: "This construct is outside the supported SELECT subset.",
    UNKNOWN_COLUMN: "A referenced column does not exist in this catalog.",
    UNKNOWN_TABLE: "A referenced table does not exist in this catalog.",
    OUTCOME_UNKNOWN: "Registration outcome is unknown. Retry the same definition.",
    UNAVAILABLE: "The local engine is unavailable.",
  };
  let message = error.code + ". " + (messages[error.code] ?? "The engine did not complete this SQL request.");
  if (error.span) {
    const bytes = new TextEncoder().encode(sql);
    const { start, end } = error.span;
    if (end <= bytes.length) {
      const fragment = new TextDecoder().decode(bytes.subarray(start, Math.min(end, start + 160)));
      message += " SQL bytes " + start + "–" + end + ". " + fragment;
    }
  }
  return message;
}

export function QueryEditor({ client, cut, canWrite, otherWrite, sample, registering, onRegistering, onRegistered }: {
  client: LocalClient;
  cut: Cut;
  canWrite: boolean;
  otherWrite: boolean;
  sample: boolean;
  registering: boolean;
  onRegistering: (value: boolean) => void;
  onRegistered: (viewId: string) => void;
}) {
  const [sql, setSql] = useState("");
  const [name, setName] = useState("");
  const [validated, setValidated] = useState<{ sql: string; plan: Record<string, unknown>; commit: string }>();
  const [notice, setNotice] = useState("");
  const [problem, setProblem] = useState("");
  const [pending, setPending] = useState<ViewRegistration | null>(null);
  const [validating, setValidating] = useState(false);
  const [sampleId, setSampleId] = useState("");
  const requestActive = useRef(false);

  function loadSample() {
    setSql(revenueSample.view.sql);
    setName(revenueSample.view.name);
    setSampleId(revenueSample.view.view_id);
    setValidated(undefined);
    setProblem("");
    setNotice("");
  }

  async function validate() {
    if (requestActive.current || !sql.trim()) return;
    requestActive.current = true;
    setValidating(true);
    setProblem("");
    setNotice("");
    try {
      const preview = await client.validateSql(sql, cut);
      setValidated({ sql, plan: preview.plan, commit: preview.published_commit });
    } catch (error) {
      setValidated(undefined);
      setProblem(sqlProblem(error, sql));
    } finally {
      requestActive.current = false;
      setValidating(false);
    }
  }

  async function register() {
    if (!canWrite || otherWrite || requestActive.current) return;
    const retrying = pending !== null;
    if (!retrying && (!name.trim() || validated?.sql !== sql)) return;
    const input = pending ?? { view_id: sampleId || crypto.randomUUID(), name: name.trim(), sql };
    setPending(input);
    requestActive.current = true;
    onRegistering(true);
    setProblem("");
    setNotice("");
    try {
      const result = await client.registerView(input, cut);
      setNotice("View registered at commit " + result.commit_id + ".");
      setPending(null);
      onRegistered(input.view_id);
    } catch (error) {
      if (!retrying && error instanceof ApiFailure &&
          error.serverStatus !== undefined && error.code !== "OUTCOME_UNKNOWN") {
        setPending(null);
      }
      setProblem(sqlProblem(error, input.sql));
    } finally {
      requestActive.current = false;
      onRegistering(false);
    }
  }

  return (
    <section className="panel editor">
      <h2>Query editor</h2>
      {sample && <button type="button" disabled={pending !== null || validating || registering} onClick={loadSample}>
        Use revenue query
      </button>}
      <label htmlFor="query-name">View name</label>
      <input id="query-name" value={name} disabled={pending !== null || registering}
        onChange={(event) => { setName(event.target.value); setSampleId(""); }} />
      <label htmlFor="query-draft">SQL draft</label>
      <textarea id="query-draft" rows={6} value={sql} spellCheck={false} disabled={pending !== null || registering}
        onChange={(event) => { setSql(event.target.value); setSampleId(""); setProblem(""); }} />
      <details>
        <summary>Supported SELECT syntax</summary>
        <p>Start with a projection, optional WHERE, INNER JOIN on matching columns and GROUP BY with SUM or COUNT. Register while the referenced tables are empty.</p>
      </details>
      <div className="editor-actions">
        <button type="button" onClick={() => void validate()} disabled={pending !== null || validating || registering || !sql.trim()}>
          {validating ? "Validating…" : "Validate SQL"}
        </button>
        <button type="button" className="primary" onClick={() => void register()}
          disabled={!canWrite || otherWrite || registering || validating || (!pending && (!name.trim() || validated?.sql !== sql))}>
          {registering ? "Registering…" : pending ? "Retry exact registration" : "Register view"}
        </button>
      </div>
      {notice && <p role="status">{notice}</p>}
      {problem && <p className="error" role="alert">{problem}</p>}
      {pending && !registering && <p>Pending view <span className="numeric">{pending.view_id}</span>. Keep this draft to retry the same definition.</p>}
      {validated?.sql === sql && <details open>
        <summary>Bound plan at commit {validated.commit}</summary>
        <pre>{JSON.stringify(validated.plan, null, 2)}</pre>
      </details>}
    </section>
  );
}
