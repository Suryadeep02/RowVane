import { useEffect, useLayoutEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { ApiFailure, catalogTables } from "./client.ts";
import type { CatalogTable, ColumnMigration, ColumnMigrationCheck, Cut, LocalClient } from "./client.ts";
import { composeCell } from "./compose.ts";
import { columnDefinition, kinds, newColumn } from "./table-editor.tsx";

export type PendingColumnMigration = { request: ColumnMigration; tableName: string; instance: string; authority?: string };
export type ColumnMigrationSession = {
  pending: PendingColumnMigration | null;
  active: boolean;
  claim: () => (() => void) | null;
  remember: (attempt: PendingColumnMigration, retain: boolean) => void;
};

type CheckedColumn = { attempt: PendingColumnMigration; report: ColumnMigrationCheck };
const staleCheck = "The published cut changed. Check the column addition again.";

function sameCut(left: Cut, right: Cut) {
  return left.instance_id === right.instance_id && left.run_id === right.run_id &&
    left.published_commit === right.published_commit;
}

function migrationProblem(error: unknown) {
  if (!(error instanceof ApiFailure)) return "The column request was interrupted.";
  const messages: Record<string, string> = {
    CATALOG_CONFLICT: "This column name or identifier is already in use.",
    DUPLICATE_COLUMN: "This column name is already in use.",
    MIGRATION_CONFLICT: "This operation ID belongs to a different column request.",
    SCHEMA_MIGRATION_CHECK_BUSY: "Another check is running. Try again shortly.",
    SCHEMA_MIGRATION_CHECK_CUT_CHANGED: staleCheck,
    SCHEMA_MIGRATION_CHECK_LIMIT: "This column addition exceeds the preview budget.",
    SCHEMA_VERSION_STALE: "The table schema changed. Review the current columns before retrying.",
    UNAUTHORIZED: "Reconnect using the current session capability.",
    VIEW_BUILDING: "Wait for the current catalog change to finish.",
    WRITE_EPOCH_REQUIRED: "Reconnect to the current write authority.",
    WRITER_NOT_READY: "Enable writes for this workspace before adding a column.",
  };
  return messages[error.code] ?? error.code + ". The engine did not complete the column request.";
}

export function ColumnEditor({ client, cut, authority, tables, canWrite, canCheck, busy, authorize, onWriting, onChanged, session }: {
  client: LocalClient;
  cut: Cut;
  authority?: string;
  tables: CatalogTable[];
  canWrite: boolean;
  canCheck: boolean;
  busy: boolean;
  authorize: () => Promise<Cut>;
  onWriting: (value: boolean) => void;
  onChanged: (cut: Cut) => Promise<boolean>;
  session: ColumnMigrationSession;
}) {
  const { pending, active, claim, remember } = session;
  const [selected, setSelected] = useState("");
  const [draft, setDraft] = useState(() => newColumn());
  const [hasDefault, setHasDefault] = useState(false);
  const [defaultText, setDefaultText] = useState("");
  const [problem, setProblem] = useState("");
  const [notice, setNotice] = useState("");
  const [checked, setChecked] = useState<CheckedColumn>();
  const [checking, setChecking] = useState(false);
  const [requireCheck, setRequireCheck] = useState(false);
  const request = useRef<AbortController | undefined>(undefined);
  const applying = useRef<AbortController | undefined>(undefined);
  const latestCut = useRef(cut);
  const panel = useRef<HTMLDetailsElement>(null);
  const table = tables.find((candidate) => candidate.catalog_id === selected);
  const sameWorkspace = !pending || (pending.instance === cut.instance_id && pending.authority === authority);
  const needsDefault = !draft.nullable || hasDefault;
  const preview = checked && canCheck && sameCut(checked.report, cut) && checked.attempt.authority === authority
    ? checked : undefined;

  useEffect(() => {
    if (pending && panel.current) panel.current.open = true;
  }, [pending]);

  useLayoutEffect(() => {
    latestCut.current = cut;
    setChecked(undefined);
    setChecking(false);
    return () => {
      request.current?.abort();
      request.current = undefined;
    };
  }, [client, cut.instance_id, cut.run_id, cut.published_commit, authority, canCheck]);

  useLayoutEffect(() => () => applying.current?.abort(), [client, cut.instance_id, cut.run_id, authority, canWrite]);

  function editDraft() {
    request.current?.abort();
    request.current = undefined;
    setChecking(false);
    setChecked(undefined);
    setRequireCheck(false);
    setNotice("");
    setProblem("");
  }

  function newAttempt(): PendingColumnMigration | undefined {
    if (!table) {
      setProblem("Choose a table.");
      return;
    }
    const column = columnDefinition(draft);
    if (typeof column === "string") {
      setProblem(column);
      return;
    }
    if (table.definition.columns.some((existing) => existing.name === column.name)) {
      setProblem("This column name is already in use.");
      return;
    }
    try {
      const request: ColumnMigration = {
        operation_id: crypto.randomUUID(), table_id: table.catalog_id,
        expected_schema_version: table.schema_version ?? "1", column,
        ...(needsDefault ? { default: composeCell(column, defaultText, false) } : {}),
      };
      return { request, tableName: table.definition.name, instance: cut.instance_id, authority };
    } catch (error) {
      setProblem(error instanceof Error ? error.message : "Enter a typed default value.");
    }
  }

  async function check() {
    if (!canCheck || active || busy || pending || request.current) return;
    setProblem("");
    setNotice("");
    const attempt = preview?.attempt ?? newAttempt();
    if (!attempt) return;
    const controller = new AbortController();
    request.current = controller;
    setChecking(true);
    setChecked(undefined);
    try {
      const report = await client.checkColumnAddition(attempt.request, cut, controller.signal);
      if (request.current === controller) {
        setChecked({ attempt, report });
        setRequireCheck(true);
      }
    } catch (error) {
      if (request.current === controller) setProblem(migrationProblem(error));
    } finally {
      if (request.current === controller) {
        request.current = undefined;
        setChecking(false);
      }
    }
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!canWrite || busy || active || !sameWorkspace || (!pending && (checking || (requireCheck && !preview)))) return;
    setProblem("");
    setNotice("");
    const attempt = pending ?? preview?.attempt ?? newAttempt();
    if (!attempt) return;
    const release = claim();
    if (!release) return;
    const controller = new AbortController();
    const { signal } = controller;
    applying.current = controller;
    onWriting(true);
    let sent = false;
    let checkedCut = cut;
    try {
      const current = await authorize();
      signal.throwIfAborted();
      if (current.instance_id !== attempt.instance || current.run_id !== cut.run_id) throw new ApiFailure("WRITER_NOT_READY");
      if (!pending && preview && !sameCut(current, preview.report)) throw new ApiFailure("SCHEMA_MIGRATION_CHECK_CUT_CHANGED");
      checkedCut = current;
      if (!pending) {
        const catalog = await client.catalog(current, signal);
        signal.throwIfAborted();
        checkedCut = catalog;
        if (preview && (!sameCut(catalog, preview.report) || !sameCut(latestCut.current, preview.report))) {
          throw new ApiFailure("SCHEMA_MIGRATION_CHECK_CUT_CHANGED");
        }
        const found = catalogTables(catalog).find((item) => item.catalog_id === attempt.request.table_id);
        if (!found || (found.schema_version ?? "1") !== attempt.request.expected_schema_version) {
          await onChanged(catalog);
          signal.throwIfAborted();
          setProblem("The table schema changed. Review the current columns before trying again.");
          return;
        }
      }
      remember(attempt, true);
      sent = true;
      const result = await client.addColumn(attempt.request, checkedCut, signal);
      signal.throwIfAborted();
      const refreshed = await onChanged(result);
      signal.throwIfAborted();
      if (!refreshed) {
        setProblem("The column was committed. Retry the exact request to refresh the table schema.");
        return;
      }
      remember(attempt, false);
      setDraft(newColumn());
      setDefaultText("");
      setHasDefault(false);
      setChecked(undefined);
      setRequireCheck(false);
      setNotice(`Column added at commit ${result.commit_id}. Schema version ${result.receipt.schema_version}.`);
    } catch (error) {
      if (signal.aborted) return;
      if (error instanceof ApiFailure && error.code === "SCHEMA_MIGRATION_CHECK_CUT_CHANGED") setChecked(undefined);
      const refused = error instanceof ApiFailure && error.serverStatus !== undefined && error.code !== "OUTCOME_UNKNOWN";
      if (sent && refused && error.code === "SCHEMA_VERSION_STALE") {
        const catalog = await client.catalog(checkedCut, signal).catch(() => undefined);
        if (catalog && await onChanged(catalog) && !signal.aborted) remember(attempt, false);
      } else if (sent && refused && (!pending || error.code === "MIGRATION_CONFLICT")) {
        remember(attempt, false);
      }
      if (!signal.aborted) setProblem(sent && !refused ? "Column addition outcome is unknown. Retry the exact request." : migrationProblem(error));
    } finally {
      applying.current = undefined;
      release();
      onWriting(false);
    }
  }

  return <details ref={panel} className="panel table-creation">
    <summary>Add a column</summary>
    <form className="editor" noValidate onSubmit={(event) => void submit(event)}>
      {pending ? <p role="status">Column {pending.request.column.name} for {pending.tableName}, schema version {pending.request.expected_schema_version}.</p> :
        <fieldset className="table-fields" onChange={editDraft} disabled={(!canWrite && !canCheck) || busy || active}>
          <label>Target table<select value={table?.catalog_id ?? ""} onChange={(event) => setSelected(event.target.value)}>
            <option value="">Choose a table</option>
            {tables.map((candidate) => <option key={candidate.catalog_id} value={candidate.catalog_id}>{candidate.definition.name}</option>)}
          </select></label>
          {table && <p>Schema version {table.schema_version ?? "1"}</p>}
          <label>Column name<input value={draft.name} onChange={(event) => setDraft({ ...draft, name: event.target.value })} /></label>
          <label>Column type<select value={draft.kind} onChange={(event) => {
            const kind = kinds.find(([value]) => value === event.target.value)?.[0];
            if (kind) { setDraft({ ...draft, kind }); setDefaultText(""); }
          }}>
            {kinds.map(([kind, label]) => <option key={kind} value={kind}>{label}</option>)}
          </select></label>
          {draft.kind === "decimal" && <>
            <label>Precision<input inputMode="numeric" value={draft.precision} onChange={(event) => setDraft({ ...draft, precision: event.target.value })} /></label>
            <label>Scale<input inputMode="numeric" value={draft.scale} onChange={(event) => setDraft({ ...draft, scale: event.target.value })} /></label>
          </>}
          <label className="table-nullable"><input type="checkbox" checked={draft.nullable}
            onChange={(event) => setDraft({ ...draft, nullable: event.target.checked })} />Allow NULL</label>
          {draft.nullable && <label className="table-nullable"><input type="checkbox" checked={hasDefault}
            onChange={(event) => setHasDefault(event.target.checked)} />Set a default value</label>}
          {needsDefault && <label>Default value{draft.kind === "bool" ?
            <select value={defaultText} onChange={(event) => setDefaultText(event.target.value)}>
              <option value="">Choose true or false</option><option value="true">true</option><option value="false">false</option>
            </select> :
            <input value={defaultText} onChange={(event) => setDefaultText(event.target.value)}
              placeholder={draft.kind === "timestamp_utc" ? "Unix microseconds" : undefined} />}</label>}
        </fieldset>}
      <div className="editor-actions">
        {canCheck && !pending && <button type="button" disabled={!table || busy || active || checking}
          onClick={() => void check()}>Check column addition</button>}
        <button className="primary" type="submit" disabled={!canWrite || busy || active || !sameWorkspace ||
          (!pending && (!table || checking || (requireCheck && !preview)))}>
          {pending ? "Retry exact column addition" : "Add column to table"}
        </button>
      </div>
      {!pending && checking && <p role="status">Checking column addition…</p>}
      {!pending && !checking && requireCheck && !preview && !problem && <p role="status">{staleCheck}</p>}
      {!pending && preview && <div role="status">
        <p>Checked at commit {preview.report.published_commit}. Schema version {preview.report.proposed_schema_version}.
          {preview.report.state === "already_committed" && ` Exact request committed at ${preview.report.receipt_commit}.`}</p>
        <p>Rows in target at checked cut: {preview.report.row_count}.</p>
        {preview.report.views.length > 0 && <ul aria-label="Dependent reports">
          {preview.report.views.map(({ view_id, name, generation }) => <li key={view_id}>{name} (generation {generation})</li>)}
        </ul>}
      </div>}
      {!sameWorkspace && <p role="status">Reconnect to the write authority used for this request.</p>}
      {problem && <p role="alert" className="error">{problem}</p>}
      {notice && <p role="status">{notice}</p>}
    </form>
  </details>;
}
