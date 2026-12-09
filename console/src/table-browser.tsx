import { useLayoutEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { CatalogTable, Cut, LocalClient, TableDependencies, TableInspection, TableQuery } from "./client.ts";
import { CellValue } from "./cell-value.tsx";
import { ExactKeyForm } from "./exact-key-form.tsx";

type BrowserProps = {
  client: LocalClient;
  cut: Cut;
  tables: CatalogTable[];
  paging: boolean;
  dependencies: boolean;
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

type Read = { query: TableQuery; result: TableInspection };
type ActiveRead = { controller: AbortController; from?: TableInspection };
const changedCut = "The published cut changed. Read the first rows at the current cut.";

function sameRun(left: Cut, right: Cut) {
  return left.instance_id === right.instance_id && left.run_id === right.run_id;
}

function isOlder(candidate: Cut, latest: Cut) {
  return !sameRun(candidate, latest) || BigInt(candidate.published_commit) < BigInt(latest.published_commit);
}

function TableInspectionPanel({ client, cut, table, paging, dependencies, encrypted, disk }: Omit<BrowserProps, "tables"> & { table: CatalogTable }) {
  const [read, setRead] = useState<Read>();
  const [pending, setPending] = useState(false);
  const [problem, setProblem] = useState("");
  const [refusedCommit, setRefusedCommit] = useState<string>();
  const active = useRef<ActiveRead | undefined>(undefined);

  useLayoutEffect(() => () => {
    active.current?.controller.abort();
    active.current = undefined;
  }, [client]);

  useLayoutEffect(() => {
    const request = active.current;
    if (request?.from && isOlder(request.from, cut)) {
      active.current = undefined;
      request.controller.abort();
      setPending(false);
      setProblem(changedCut);
    }
  }, [cut]);

  const { definition } = table;
  const primary = definition.columns.find((column) => column.column_id === definition.primary_key_column_id);
  const keyType = primary?.type;

  function changeKey() {
    active.current?.controller.abort();
    active.current = undefined;
    setPending(false);
    setProblem("");
    setRead((current) => current?.query.kind === "lookup" ? undefined : current);
  }

  async function inspect(query: TableQuery, from?: TableInspection) {
    if (active.current) return;
    const request: ActiveRead = { controller: new AbortController(), from };
    active.current = request;
    setPending(true);
    if (query.kind !== "page") setRead(undefined);
    setProblem("");
    try {
      const { signal } = request.controller;
      const expected = from ?? (paging && !disk ? await client.status(signal) : cut);
      if (active.current !== request) return;
      if (isOlder(expected, cut)) throw new ApiFailure("TABLE_CUT_CHANGED");
      const result = await client.inspectTable(table.catalog_id, query, expected, signal);
      if (active.current !== request) return;
      if (from && (from.schema_version !== result.schema_version || from.total_rows !== result.total_rows ||
          from.storage !== result.storage)) throw new ApiFailure("PROTOCOL_ERROR");
      setRefusedCommit(undefined);
      setRead({ query, result });
    } catch (error) {
      if (active.current === request) {
        if (from && error instanceof ApiFailure && error.code === "TABLE_CUT_CHANGED") {
          setRefusedCommit(from.published_commit);
        }
        setProblem(inspectionError(error));
      }
    } finally {
      if (active.current === request) {
        active.current = undefined;
        setPending(false);
      }
    }
  }

  const page = read?.query.kind === "page" ? read.result : undefined;
  const lastKey = page?.rows.at(-1)?.[page.definition.columns.findIndex((column) =>
    column.column_id === page.definition.primary_key_column_id)];
  const nextKey = lastKey && (lastKey.type === "int64" || lastKey.type === "text") && typeof lastKey.value === "string"
    ? { type: lastKey.type, value: lastKey.value } : undefined;
  const canContinue = !!page && page.truncated && !pending && !isOlder(page, cut) && page.published_commit !== refusedCommit;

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
    {dependencies && <TableDependencyPanel client={client} cut={cut} table={table} />}
    {disk && <p>Disk-backed tables provide a row count and schema.</p>}
    {!disk && encrypted && <p>Requesting rows decrypts them for this local tab.</p>}
    <button type="button" aria-disabled={pending} onClick={() => void inspect({ kind: paging && !disk ? "page" : "preview" })}>
      {disk ? "Read row count" : page ? "Start over" : "Read first rows"}
    </button>
    {page && <button type="button" aria-disabled={!canContinue || !nextKey}
      onClick={() => canContinue && nextKey && void inspect({ kind: "page", after: nextKey }, page)}>Next rows</button>}
    {!disk && (keyType === "int64" || keyType === "text") &&
      <ExactKeyForm type={keyType} pending={pending} action="Find row" onEdit={changeKey}
        onAfter={paging ? (after) => void inspect({ kind: "page", after }) : undefined}
        onKey={(key) => void inspect({ kind: "lookup", key })} />}
    {pending && <p role="status">Reading source table…</p>}
    {problem && <p role="alert">{problem}</p>}
    {read && <InspectedRows read={read} latest={cut} />}
  </>;
}

type DependencyRequest = { controller: AbortController; expected?: Cut };

function TableDependencyPanel({ client, cut, table }: { client: LocalClient; cut: Cut; table: CatalogTable }) {
  const [report, setReport] = useState<TableDependencies>();
  const [pending, setPending] = useState(false);
  const [message, setMessage] = useState("");
  const active = useRef<DependencyRequest | undefined>(undefined);
  const latest = useRef(cut);
  const refresh = "The catalog changed. Read the table dependencies again.";

  useLayoutEffect(() => () => {
    active.current?.controller.abort();
    active.current = undefined;
  }, [client]);

  useLayoutEffect(() => {
    latest.current = cut;
    const request = active.current;
    if (request?.expected && isOlder(request.expected, cut)) {
      active.current = undefined;
      request.controller.abort();
      setPending(false);
      setMessage(refresh);
    }
  }, [cut]);

  async function inspect() {
    if (active.current) return;
    const request: DependencyRequest = { controller: new AbortController() };
    const { signal } = request.controller;
    active.current = request;
    setPending(true);
    setReport(undefined);
    setMessage("");
    try {
      const expected = await client.status(signal);
      if (active.current !== request) return;
      if (isOlder(expected, latest.current)) throw new ApiFailure("CATALOG_DEPENDENCIES_CUT_CHANGED");
      request.expected = expected;
      const read = await client.describeTable(table.catalog_id, expected, signal);
      if (active.current !== request) return;
      if (isOlder(read, latest.current)) throw new ApiFailure("CATALOG_DEPENDENCIES_CUT_CHANGED");
      if (read.table.name !== table.definition.name ||
          BigInt(read.table.schema_version) < BigInt(table.schema_version ?? "1")) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      setReport(read);
    } catch (error) {
      if (active.current === request) {
        setMessage(error instanceof ApiFailure && error.code === "CATALOG_DEPENDENCIES_CUT_CHANGED" ? refresh
          : error instanceof ApiFailure && error.code === "UNAUTHORIZED" ? "Reconnect with the current workspace capability."
          : "Could not read table dependencies.");
      }
    } finally {
      if (active.current === request) {
        active.current = undefined;
        setPending(false);
      }
    }
  }

  const stale = report !== undefined && isOlder(report, cut);
  const source = report?.table.source;
  return <details className="source-details dependency-details">
    <summary>Report dependencies</summary>
    <button type="button" aria-disabled={pending} onClick={() => void inspect()}>Read dependencies</button>
    {pending && <p role="status">Reading table dependencies…</p>}
    {message && <p role="alert">{message}</p>}
    {stale && <p role="status">{refresh}</p>}
    {report && !stale && <>
      <p role="status">Commit {report.published_commit} · Schema version {report.table.schema_version}</p>
      {source
        ? <p>{source.mode === "versioned" ? "Versioned source" : "Arrival-order source"} <code>{source.source_id}</code> · {source.partitions} {source.partitions === 1 ? "partition" : "partitions"}</p>
        : <p>App writes</p>}
      {report.views.length > 0
        ? <ul aria-label="Reports using this table">
          {report.views.map((view) => <li key={view.view_id}>{view.name} · Generation {view.generation}</li>)}
        </ul>
        : <p>No saved reports use this table at this commit.</p>}
    </>}
  </details>;
}

function inspectionError(error: unknown): string {
  if (error instanceof ApiFailure) {
    switch (error.code) {
      case "TABLE_CUT_CHANGED": return changedCut;
      case "RESPONSE_LIMIT": return "The table schema or a row exceeds the inspection size limit.";
      case "UNAUTHORIZED": return "Reconnect with the current workspace capability.";
    }
  }
  return "Could not inspect this source table.";
}

function InspectedRows({ read, latest }: { read: Read; latest: Cut }) {
  const { result, query } = read;
  const { rows, total_rows: total, truncated, definition } = result;
  const label = result.storage === "disk" ? `${total} rows in disk-backed storage.`
    : query.kind === "lookup" ? (rows.length ? `Found 1 row in a table of ${total}.` : "No row has that primary key.")
    : query.kind === "page" && query.after ? (rows.length
      ? `${rows.length} rows on this page. ${total} rows in the table.` : "No rows follow that key.")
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
