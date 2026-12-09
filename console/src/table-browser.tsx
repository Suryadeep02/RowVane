import { useLayoutEffect, useRef, useState } from "react";
import { ApiFailure, validInt64, validText } from "./client.ts";
import type { CatalogTable, Cut, LocalClient, TableInspection, TableQuery } from "./client.ts";
import { CellValue } from "./cell-value.tsx";

type BrowserProps = {
  client: LocalClient;
  cut: Cut;
  tables: CatalogTable[];
  encrypted: boolean;
  disk: boolean;
};

export function TableBrowser({ tables, ...connection }: BrowserProps) {
  const [selected, select] = useState("");
  const table = tables.find((entry) => entry.catalog_id === selected);

  return <section className="panel editor source-tables" aria-labelledby="source-tables-title">
    <h2 id="source-tables-title">Source tables</h2>
    {tables.length === 0 ? <p>No source tables are registered.</p> : <>
      <div className="typed-field">
        <label htmlFor="browse-source-table">Browse table</label>
        <select id="browse-source-table" value={table?.catalog_id ?? ""} onChange={(event) => select(event.target.value)}>
          <option value="">Select a table</option>
          {tables.map((entry) => <option key={entry.catalog_id} value={entry.catalog_id}>{entry.definition.name}</option>)}
        </select>
      </div>
      {table && <TableInspectionPanel key={table.catalog_id + ":" + (table.schema_version ?? "1")}
        {...connection} table={table} />}
    </>}
  </section>;
}

type Read = { kind: TableQuery["kind"]; result: TableInspection };

function textKey(input: string, json: boolean): string | undefined {
  if (!json) return validText(input) ? input : undefined;
  try {
    const value: unknown = JSON.parse(input);
    return typeof value === "string" && validText(value) ? value : undefined;
  } catch {
    return undefined;
  }
}

function TableInspectionPanel({ client, cut, table, encrypted, disk }: Omit<BrowserProps, "tables"> & { table: CatalogTable }) {
  const [input, setInput] = useState("");
  const [jsonKey, setJsonKey] = useState(false);
  const [read, setRead] = useState<Read>();
  const [pending, setPending] = useState(false);
  const [problem, setProblem] = useState("");
  const active = useRef<AbortController | undefined>(undefined);

  useLayoutEffect(() => () => {
    active.current?.abort();
    active.current = undefined;
  }, [client]);

  const { definition } = table;
  const primary = definition.columns.find((column) => column.column_id === definition.primary_key_column_id);
  const keyType = primary?.type;
  const value = keyType === "int64" ? (validInt64(input) ? input : undefined)
    : keyType === "text" ? textKey(input, jsonKey) : undefined;

  function changeKey(value: string) {
    active.current?.abort();
    active.current = undefined;
    setPending(false);
    setProblem("");
    setRead((current) => current?.kind === "preview" ? current : undefined);
    setInput(value);
  }

  async function inspect(query: TableQuery) {
    if (active.current) return;
    const request = new AbortController();
    active.current = request;
    setPending(true);
    setRead(undefined);
    setProblem("");
    try {
      const result = await client.inspectTable(table.catalog_id, query, cut, request.signal);
      if (active.current === request) setRead({ kind: query.kind, result });
    } catch (error) {
      if (active.current === request) setProblem(inspectionError(error));
    } finally {
      if (active.current === request) {
        active.current = undefined;
        setPending(false);
      }
    }
  }

  function lookup() {
    if (value !== undefined && (keyType === "int64" || keyType === "text")) {
      void inspect({ kind: "lookup", key: { type: keyType, value } });
    }
  }

  return <>
    <details className="source-details">
      <summary>Table schema</summary>
      <ul>
        {(read?.result.definition ?? definition).columns.map((column) =>
          <li key={column.column_id}>{column.name} <code>{column.type.toUpperCase()}</code>
            {column.column_id === definition.primary_key_column_id ? " · Primary key" : column.nullable ? " · Nullable" : ""}
          </li>)}
      </ul>
    </details>
    {disk && <p>Disk-backed tables provide a row count and schema.</p>}
    {!disk && encrypted && <p>Requesting rows decrypts them for this local tab.</p>}
    <button type="button" disabled={pending} onClick={() => void inspect({ kind: "preview" })}>
      {disk ? "Read row count" : "Read first rows"}
    </button>
    {!disk && <form className="source-key-form" onSubmit={(event) => {
      event.preventDefault();
      lookup();
    }}>
      <div className="typed-field">
        <label htmlFor="source-primary-key">Exact primary key</label>
        {keyType === "text"
          ? <textarea id="source-primary-key" autoComplete="off" spellCheck={false} rows={2}
              value={input} onChange={(event) => changeKey(event.target.value)} />
          : <input id="source-primary-key" autoComplete="off" spellCheck={false} type="text"
              value={input} onChange={(event) => changeKey(event.target.value)} />}
      </div>
      {keyType === "text" && <label className="editor-actions">
        <input type="checkbox" checked={jsonKey} onChange={(event) => {
          setJsonKey(event.target.checked);
          changeKey("");
        }} />
        Enter a JSON string
      </label>}
      <div className="editor-actions">
        <button type="submit" disabled={pending || value === undefined}>Find row</button>
        {value === undefined && input !== "" && <span>{keyType === "int64"
          ? "Enter an exact signed 64-bit integer."
          : jsonKey ? "Enter a quoted JSON string with up to 16 KiB of UTF-8 text."
          : "A text key can use up to 16 KiB of UTF-8."}</span>}
      </div>
    </form>}
    {pending && <p role="status">Reading source table…</p>}
    {problem && <p role="alert">{problem}</p>}
    {read && <InspectedRows read={read} latest={cut} />}
  </>;
}

function inspectionError(error: unknown): string {
  if (error instanceof ApiFailure) {
    switch (error.code) {
      case "TABLE_CUT_CHANGED": return "The published cut changed. Refresh the workspace and try again.";
      case "RESPONSE_LIMIT": return "The table schema or a row exceeds the inspection size limit.";
      case "UNAUTHORIZED": return "Reconnect with the current workspace capability.";
    }
  }
  return "Could not inspect this source table.";
}

function InspectedRows({ read, latest }: { read: Read; latest: Cut }) {
  const { result, kind } = read;
  const { rows, total_rows: total, truncated, definition } = result;
  const label = result.storage === "disk" ? `${total} rows in disk-backed storage.`
    : kind === "lookup" ? (rows.length ? `Found 1 row in a table of ${total}.` : "No row has that primary key.")
    : truncated ? `Showing the first ${rows.length} of ${total} rows by primary key.`
    : total === "0" ? "This table has no rows." : `Showing all ${total} rows by primary key.`;
  const newer = BigInt(latest.published_commit) > BigInt(result.published_commit);
  return <>
    <div role="status">
      <p>Commit {result.published_commit} · Schema version {result.schema_version}</p>
      <p>{label}</p>
      {newer && <p>A newer commit is available.</p>}
    </div>
    {rows.length > 0 && <div className="table-scroll" tabIndex={0} role="region" aria-label="Source table rows">
      <table>
        <caption>{definition.name}</caption>
        <thead><tr>{definition.columns.map((column) => <th key={column.column_id} scope="col">
          {column.name}<span>{column.type.toUpperCase()}</span>
        </th>)}</tr></thead>
        <tbody>{rows.map((row, index) => <tr key={index}>
          {row.map((cell, column) => <td key={definition.columns[column]!.column_id}><CellValue cell={cell} /></td>)}
        </tr>)}</tbody>
      </table>
    </div>}
  </>;
}
