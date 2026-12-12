import { useRef, useState } from "react";
import type { FormEvent } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, InputColumn, LocalClient, TableCreation, TableDefinition } from "./client.ts";

export const kinds = [
  ["int64", "INT64"], ["text", "TEXT"], ["bool", "BOOL"], ["timestamp_utc", "TIMESTAMP_UTC"],
  ["decimal", "DECIMAL"],
] as const;
export type ColumnDraft = {
  id: string;
  name: string;
  kind: typeof kinds[number][0];
  nullable: boolean;
  precision: string;
  scale: string;
};
type Draft = { name: string; columns: ColumnDraft[]; key: string };
export type PendingTableCreation = { request: TableCreation; draft: Draft; instance: string; authority?: string };
export type TableCreationSession = {
  pending: PendingTableCreation | null;
  active: boolean;
  claim: () => (() => void) | null;
  remember: (attempt: PendingTableCreation, retain: boolean) => void;
};

export function newColumn(name = ""): ColumnDraft {
  return { id: crypto.randomUUID(), name, kind: "int64", nullable: false, precision: "12", scale: "2" };
}

function newDraft(): Draft {
  const column = newColumn("id");
  return { name: "", columns: [column], key: column.id };
}

function canBeKey(column: ColumnDraft) {
  return !column.nullable && (column.kind === "int64" || column.kind === "text");
}

export function columnDefinition(column: ColumnDraft): InputColumn | string {
  if (!column.name.trim() || column.name.includes("\0")) return "Enter a name for every column.";
  const definition = { column_id: column.id, name: column.name, nullable: column.nullable };
  if (column.kind !== "decimal") return { ...definition, type: column.kind };
  const precision = Number(column.precision);
  const scale = Number(column.scale);
  if (!/^\d+$/.test(column.precision) || !/^\d+$/.test(column.scale) ||
      precision < 1 || precision > 28 || scale > 9 || scale > precision) {
    return "DECIMAL precision must be 1 through 28. Scale must be 0 through 9 and at most the precision.";
  }
  return { ...definition, type: `decimal(${precision},${scale})` };
}

function tableDefinition(draft: Draft): TableDefinition | string {
  const name = draft.name;
  if (!name.trim() || name.includes("\0")) return "Enter a table name.";
  if (!draft.columns.some((column) => column.id === draft.key && canBeKey(column))) {
    return "Choose a non-null INT64 or TEXT primary key.";
  }
  const names = new Set<string>();
  const columns: InputColumn[] = [];
  for (const column of draft.columns) {
    if (names.has(column.name)) return "Column names must be unique.";
    const definition = columnDefinition(column);
    if (typeof definition === "string") return definition;
    names.add(definition.name);
    columns.push(definition);
  }
  return { name, primary_key_column_id: draft.key, columns };
}

function sameDefinition(left: TableDefinition, right: TableDefinition) {
  return left.name === right.name && left.primary_key_column_id === right.primary_key_column_id &&
    left.columns.length === right.columns.length && left.columns.every((column, index) => {
      const other = right.columns[index];
      return other?.column_id === column.column_id && other.name === column.name &&
        other.type === column.type && other.nullable === column.nullable;
    });
}

function tableProblem(error: unknown) {
  if (!(error instanceof ApiFailure)) return "The table request was interrupted.";
  const messages: Record<string, string> = {
    CATALOG_CONFLICT: "This table name or identifier is already in use.",
    CATALOG_LIMIT: "The workspace has reached its table limit.",
    UNAUTHORIZED: "Reconnect using the current session capability.",
    WRITER_NOT_READY: "Enable writes before creating a table.",
    VIEW_BUILDING: "Wait for the view operation to finish.",
    WRITE_EPOCH_REQUIRED: "Reconnect to the current write authority.",
  };
  return messages[error.code] ?? error.code + ". The engine did not complete the table request.";
}

export function TableEditor({ client, cut, authority, canWrite, busy, authorize, onWriting, onCreated, session }: {
  client: LocalClient;
  cut: Cut;
  authority?: string;
  canWrite: boolean;
  busy: boolean;
  authorize: () => Promise<Cut>;
  onWriting: (writing: boolean) => void;
  onCreated: (commit: string) => void;
  session: TableCreationSession;
}) {
  const { pending, active, claim, remember } = session;
  const [editing, setDraft] = useState(() => pending?.draft ?? newDraft());
  const draft = pending?.draft ?? editing;
  const [problem, setProblem] = useState("");
  const [notice, setNotice] = useState("");
  const focusColumn = useRef<string | null>(null);
  const sameWorkspace = !pending || (pending.instance === cut.instance_id && pending.authority === authority);
  const supportedKeys = draft.columns.filter(canBeKey);
  const key = supportedKeys.some((column) => column.id === draft.key) ? draft.key : "";

  function editColumn(id: string, change: Partial<ColumnDraft>) {
    setDraft((current) => ({
      ...current, columns: current.columns.map((column) => column.id === id ? { ...column, ...change } : column),
    }));
  }

  function addColumn() {
    const column = newColumn();
    focusColumn.current = column.id;
    setDraft((current) => ({ ...current, columns: [...current.columns, column] }));
  }

  function removeColumn(index: number) {
    const columns = draft.columns.filter((_, position) => position !== index);
    focusColumn.current = columns[Math.min(index, columns.length - 1)]?.id ?? null;
    setDraft({ ...draft, columns });
  }

  function confirm(attempt: PendingTableCreation, commit: string, message: string) {
    remember(attempt, false);
    setDraft(newDraft());
    setNotice(message);
    onCreated(commit);
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!canWrite || busy || active || !sameWorkspace) return;
    setNotice("");
    setProblem("");
    let attempt = pending;
    if (!attempt) {
      const definition = tableDefinition(draft);
      if (typeof definition === "string") {
        setProblem(definition);
        return;
      }
      attempt = { request: { table_id: crypto.randomUUID(), definition }, draft, instance: cut.instance_id, authority };
    }
    const release = claim();
    if (!release) return;
    remember(attempt, true);
    onWriting(true);
    let sent = false;
    try {
      const current = await authorize();
      if (current.instance_id !== attempt.instance) throw new ApiFailure("WRITER_NOT_READY");
      sent = true;
      const result = await client.createTable(attempt.request, current);
      confirm(attempt, result.published_commit, "Table created at commit " + result.commit_id + ".");
    } catch (error) {
      const refusal = error instanceof ApiFailure && error.serverStatus !== undefined && error.code !== "OUTCOME_UNKNOWN";
      if ((!pending && (!sent || refusal)) || (sent && refusal && error.code === "CATALOG_CONFLICT")) {
        remember(attempt, false);
      }
      setProblem(sent && !refusal ? "Table creation outcome is unknown. Retry the exact request or check the catalog." : tableProblem(error));
    } finally {
      release();
      onWriting(false);
    }
  }

  async function checkCatalog() {
    if (!pending || busy || active || !sameWorkspace) return;
    const release = claim();
    if (!release) return;
    setNotice("");
    setProblem("");
    try {
      const catalog = await client.catalog(cut);
      const found = catalog.operations.find((entry) => entry.catalog_id === pending.request.table_id);
      if (!found) {
        setNotice("Table creation is still unresolved. Retry the exact request.");
      } else if (found.operation !== "create_table" || !sameDefinition(found.definition, pending.request.definition)) {
        remember(pending, false);
        setProblem("This catalog ID belongs to another definition.");
      } else {
        confirm(pending, catalog.published_commit, "Table confirmed in the catalog at commit " + catalog.published_commit + ".");
      }
    } catch (error) {
      setProblem(tableProblem(error));
    } finally {
      release();
    }
  }

  return <details id="workspace-table-create" className="panel table-creation">
    <summary>Create a table</summary>
    <form className="editor" noValidate onSubmit={(event) => void submit(event)}>
      <fieldset className="table-fields" disabled={busy || active || !!pending}>
        <label>Table name<input required value={draft.name} onChange={(event) =>
          setDraft({ ...draft, name: event.target.value })} /></label>
        {draft.columns.map((column, index) => <fieldset className="table-column" key={column.id}>
          <legend>Column {index + 1}</legend>
          <label>Name<input required value={column.name} onChange={(event) =>
            editColumn(column.id, { name: event.target.value })} ref={(input) => {
              if (input && focusColumn.current === column.id) {
                focusColumn.current = null;
                input.focus();
              }
            }} /></label>
          <label>Type<select value={column.kind} onChange={(event) => {
            const selected = kinds.find(([kind]) => kind === event.target.value);
            if (selected) editColumn(column.id, { kind: selected[0] });
          }}>
            {kinds.map(([kind, label]) => <option key={kind} value={kind}>{label}</option>)}
          </select></label>
          {column.kind === "decimal" && <>
            <label>Precision<input value={column.precision} inputMode="numeric" onChange={(event) =>
              editColumn(column.id, { precision: event.target.value })} /></label>
            <label>Scale<input value={column.scale} inputMode="numeric" onChange={(event) =>
              editColumn(column.id, { scale: event.target.value })} /></label>
          </>}
          <label className="table-nullable"><input type="checkbox" checked={column.nullable} onChange={(event) =>
            editColumn(column.id, { nullable: event.target.checked })} />Allow NULL</label>
          {draft.columns.length > 1 && <button type="button" onClick={() => removeColumn(index)}
            aria-label={`Remove column ${index + 1}`}>Remove</button>}
        </fieldset>)}
        <button type="button" onClick={addColumn}>Add column</button>
        <label>Primary key<select required value={key} onChange={(event) => setDraft({ ...draft, key: event.target.value })}>
          <option value="">Choose a non-null INT64 or TEXT column</option>
          {supportedKeys.map((column) => <option key={column.id} value={column.id}>
            {column.name.trim() ? column.name : `Column ${draft.columns.indexOf(column) + 1}`}
          </option>)}
        </select></label>
      </fieldset>
      <div className="editor-actions">
        <button className="primary" type="submit" disabled={!canWrite || busy || active || !sameWorkspace}>
          {pending ? "Retry exact table creation" : "Create table"}
        </button>
        {pending && <button type="button" disabled={busy || active || !sameWorkspace}
          onClick={() => void checkCatalog()}>Check catalog</button>}
      </div>
      {!sameWorkspace && <p role="status">Reconnect to the workspace and write authority used for this request.</p>}
      {problem && <p role="alert" className="error">{problem}</p>}
      {notice && <p role="status">{notice}</p>}
    </form>
  </details>;
}
