import { useEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { ApiFailure, catalogTables } from "./client.ts";
import type { CatalogTable, ColumnMigration, Cut, LocalClient } from "./client.ts";
import { composeCell } from "./compose.ts";
import { columnDefinition, kinds, newColumn } from "./table-editor.tsx";

export type PendingColumnMigration = { request: ColumnMigration; tableName: string; instance: string; authority?: string };
export type ColumnMigrationSession = {
  pending: PendingColumnMigration | null;
  active: boolean;
  claim: () => (() => void) | null;
  remember: (attempt: PendingColumnMigration, retain: boolean) => void;
};

function migrationProblem(error: unknown) {
  if (!(error instanceof ApiFailure)) return "The column request was interrupted.";
  const messages: Record<string, string> = {
    CATALOG_CONFLICT: "This column name or identifier is already in use.",
    MIGRATION_CONFLICT: "This operation ID belongs to a different column request.",
    SCHEMA_VERSION_STALE: "The table schema changed. Review the current columns before retrying.",
    UNAUTHORIZED: "Reconnect using the current session capability.",
    VIEW_BUILDING: "Wait for the current catalog change to finish.",
    WRITE_EPOCH_REQUIRED: "Reconnect to the current write authority.",
    WRITER_NOT_READY: "Enable writes for this workspace before adding a column.",
  };
  return messages[error.code] ?? error.code + ". The engine did not complete the column request.";
}

export function ColumnEditor({ client, cut, authority, tables, canWrite, busy, authorize, onWriting, onChanged, session }: {
  client: LocalClient;
  cut: Cut;
  authority?: string;
  tables: CatalogTable[];
  canWrite: boolean;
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
  const panel = useRef<HTMLDetailsElement>(null);
  const table = tables.find((candidate) => candidate.catalog_id === selected);
  const sameWorkspace = !pending || (pending.instance === cut.instance_id && pending.authority === authority);
  const needsDefault = !draft.nullable || hasDefault;

  useEffect(() => {
    if (pending && panel.current) panel.current.open = true;
  }, [pending]);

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

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!canWrite || busy || active || !sameWorkspace) return;
    setProblem("");
    setNotice("");
    const attempt = pending ?? newAttempt();
    if (!attempt) return;
    const release = claim();
    if (!release) return;
    remember(attempt, true);
    onWriting(true);
    let sent = false;
    let checkedCut = cut;
    try {
      const current = await authorize();
      if (current.instance_id !== attempt.instance || current.run_id !== cut.run_id) throw new ApiFailure("WRITER_NOT_READY");
      checkedCut = current;
      if (!pending) {
        const catalog = await client.catalog(current);
        checkedCut = catalog;
        const found = catalogTables(catalog).find((item) => item.catalog_id === attempt.request.table_id);
        if (!found || (found.schema_version ?? "1") !== attempt.request.expected_schema_version) {
          const refreshed = await onChanged(catalog);
          if (refreshed) remember(attempt, false);
          setProblem("The table schema changed. Review the current columns before trying again.");
          return;
        }
      }
      sent = true;
      const result = await client.addColumn(attempt.request, checkedCut);
      if (!await onChanged(result)) {
        setProblem("The column was committed. Retry the exact request to refresh the table schema.");
        return;
      }
      remember(attempt, false);
      setDraft(newColumn());
      setDefaultText("");
      setHasDefault(false);
      setNotice(`Column added at commit ${result.commit_id}. Schema version ${result.receipt.schema_version}.`);
    } catch (error) {
      const refused = error instanceof ApiFailure && error.serverStatus !== undefined && error.code !== "OUTCOME_UNKNOWN";
      if (sent && refused && error.code === "SCHEMA_VERSION_STALE") {
        const catalog = await client.catalog(checkedCut).catch(() => undefined);
        if (catalog && await onChanged(catalog)) remember(attempt, false);
      } else if ((!pending && (!sent || refused)) || (sent && refused && error.code === "MIGRATION_CONFLICT")) {
        remember(attempt, false);
      }
      setProblem(sent && !refused ? "Column addition outcome is unknown. Retry the exact request." : migrationProblem(error));
    } finally {
      release();
      onWriting(false);
    }
  }

  return <details ref={panel} className="panel table-creation">
    <summary>Add a column</summary>
    <form className="editor" noValidate onSubmit={(event) => void submit(event)}>
      {pending ? <p role="status">Column {pending.request.column.name} for {pending.tableName}, schema version {pending.request.expected_schema_version}.</p> :
        <fieldset className="table-fields" disabled={!canWrite || busy || active}>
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
        <button className="primary" type="submit" disabled={!canWrite || busy || active || !sameWorkspace || (!pending && !table)}>
          {pending ? "Retry exact column addition" : "Add column to table"}
        </button>
      </div>
      {!sameWorkspace && <p role="status">Reconnect to the write authority used for this request.</p>}
      {problem && <p role="alert" className="error">{problem}</p>}
      {notice && <p role="status">{notice}</p>}
    </form>
  </details>;
}
