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
    AGGREGATE_ALIAS_REQUIRED: "Give each aggregate a unique output alias.",
    VIEW_REQUIRES_EMPTY_INPUT: "Register this query in a fresh workspace with empty source tables.",
    CATALOG_CONFLICT: "This view ID or name conflicts with the durable catalog.",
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

export function QueryEditor({ client, cut, canWrite, otherWrite, sample, registering, onRegistering, onRegistered, authorizeRegistration }: {
  client: LocalClient;
  cut: Cut;
  canWrite: boolean;
  otherWrite: boolean;
  sample: boolean;
  registering: boolean;
  onRegistering: (value: boolean) => void;
  onRegistered: (viewId: string) => void;
  authorizeRegistration: () => Promise<Cut>;
}) {
  const [sql, setSql] = useState("");
  const [name, setName] = useState("");
  const [validated, setValidated] = useState<{ sql: string; plan: Record<string, unknown>; commit: string }>();
  const [notice, setNotice] = useState("");
  const [problem, setProblem] = useState("");
  const [pending, setPending] = useState<ViewRegistration | null>(null);
  const [released, setReleased] = useState<ViewRegistration | null>(null);
  const [validating, setValidating] = useState(false);
  const [sampleId, setSampleId] = useState("");
  const requestActive = useRef(false);
  const releasedMatch = released?.name === name.trim() && released.sql === sql ? released : null;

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
    const retrying = pending !== null || releasedMatch !== null;
    if (!pending && (!name.trim() || validated?.sql !== sql)) return;
    const input = pending ?? releasedMatch ?? { view_id: sampleId || crypto.randomUUID(), name: name.trim(), sql };
    setPending(input);
    requestActive.current = true;
    onRegistering(true);
    setProblem("");
    setNotice("");
    let sent = false;
    try {
      const current = await authorizeRegistration();
      sent = true;
      const result = await client.registerView(input, current);
      setNotice("View registered at commit " + result.commit_id + ".");
      setPending(null);
      if (released?.view_id === input.view_id) setReleased(null);
      onRegistered(input.view_id);
    } catch (error) {
      if (!retrying && (!sent || (error instanceof ApiFailure &&
          error.serverStatus !== undefined && error.code !== "OUTCOME_UNKNOWN"))) {
        setPending(null);
      }
      setProblem(sqlProblem(error, input.sql));
    } finally {
      requestActive.current = false;
      onRegistering(false);
    }
  }

  async function checkRegistration() {
    if (!pending || requestActive.current) return;
    requestActive.current = true;
    setValidating(true);
    setNotice("");
    setProblem("");
    try {
      const catalog = await client.catalog(cut);
      const view = catalog.operations.find((entry) => entry.catalog_id === pending.view_id);
      if (!view) {
        setNotice("The current catalog has no matching registration. Its outcome remains unresolved.");
      } else if (view.operation !== "register_view" ||
          view.definition.name !== pending.name || view.definition.sql !== pending.sql) {
        setProblem("This catalog ID belongs to a different definition.");
      } else {
        setPending(null);
        if (released?.view_id === pending.view_id) setReleased(null);
        setNotice("Registration confirmed in the catalog at commit " + catalog.published_commit + ".");
        onRegistered(pending.view_id);
      }
    } catch (error) {
      setProblem(sqlProblem(error, pending.sql));
    } finally {
      requestActive.current = false;
      setValidating(false);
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
        <p>Start with a projection, optional WHERE, INNER JOIN on matching columns and GROUP BY with SUM or COUNT. Give aggregates unique aliases. Register while the referenced tables are empty.</p>
      </details>
      <div className="editor-actions">
        <button type="button" onClick={() => void validate()} disabled={pending !== null || validating || registering || !sql.trim()}>
          {validating ? "Validating…" : "Validate SQL"}
        </button>
        <button type="button" className="primary" onClick={() => void register()}
          disabled={!canWrite || otherWrite || registering || validating || (!pending && (!name.trim() || validated?.sql !== sql))}>
          {registering ? "Registering…" : pending ? "Retry exact registration" :
            releasedMatch ? "Retry released registration" : "Register view"}
        </button>
      </div>
      {notice && <p role="status">{notice}</p>}
      {problem && <p className="error" role="alert">{problem}</p>}
      {pending && !registering && <div className="pending">
        <p className="result-instance">Pending view <span className="numeric">{pending.view_id}</span>.</p>
        <p>Releasing the editor lets you work on another draft. The engine may still finish this registration.</p>
        <div className="editor-actions">
          <button type="button" disabled={validating} onClick={() => void checkRegistration()}>Check registration</button>
          <button type="button" disabled={validating} onClick={() => {
            setReleased(pending);
            setPending(null);
            setNotice("Editor released. This draft still has its original registration ID.");
          }}>Release pending registration</button>
        </div>
      </div>}
      {validated?.sql === sql && <details open>
        <summary>Bound plan at commit {validated.commit}</summary>
        <pre>{JSON.stringify(validated.plan, null, 2)}</pre>
      </details>}
    </section>
  );
}
