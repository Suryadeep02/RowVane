import { useState } from "react";
import type { CatalogTable, Cut, LocalClient } from "./client.ts";
import { isReportMeasure, reportSql } from "./report-query.ts";
import type { ReportQuery } from "./report-query.ts";
import { WindowReportBuilder } from "./window-report-builder.tsx";

export function ReportBuilder({ tables, disabled, onDraft, windows }: {
  tables: CatalogTable[];
  disabled: boolean;
  onDraft: (sql: string) => void;
  windows?: { client: LocalClient; cut: Cut };
}) {
  const [open, setOpen] = useState(false);
  const [tableId, setTableId] = useState("");
  const [kind, setKind] = useState<ReportQuery["kind"]>("rows");
  const [columns, setColumns] = useState<string[] | null>(null);
  const [measureId, setMeasureId] = useState("");
  const [groupId, setGroupId] = useState("");
  if (!tables.length) return null;
  const windowReport = kind === "window_count" ? windows : undefined;
  const table = tableId ? tables.find((item) => item.catalog_id === tableId) : tables[0];

  const available = table?.definition.columns ?? [];
  const projected = columns ?? available.map((column) => column.column_id);
  const currentProjection = projected.filter((id) => available.some((column) => column.column_id === id));
  const numeric = available.filter(isReportMeasure);
  const measure = measureId || numeric[0]?.column_id || "";
  const group = groupId || undefined;
  let query: ReportQuery = { kind: "rows", columns: projected };
  if (kind === "count") query = { kind, group };
  if (kind === "sum") query = { kind, column: measure, group };
  const sql = table && reportSql(table, query);

  return <details className="report-builder" open={open} onToggle={(event) => setOpen(event.currentTarget.open)}>
    <summary>Draft a report</summary>
    <fieldset className="report-fields editor" disabled={disabled} aria-label="Report draft">
      <div className="editable-grid">
        {!windowReport && <div className="typed-field">
          <label htmlFor="report-table">Report table</label>
          <select id="report-table" value={table?.catalog_id ?? tableId} onChange={(event) => {
            setTableId(event.target.value);
            setColumns(null);
            setGroupId("");
            setMeasureId("");
          }}>
            {!table && <option value={tableId} disabled>Table unavailable</option>}
            {tables.map((item) => <option value={item.catalog_id} key={item.catalog_id}>{item.definition.name}</option>)}
          </select>
        </div>}
        <div className="typed-field">
          <label htmlFor="report-kind">Report calculation</label>
          <select id="report-kind" value={kind === "window_count" && !windows ? "rows" : kind} onChange={(event) =>
            setKind(event.target.value as ReportQuery["kind"])}>
            <option value="rows">Show rows</option>
            <option value="count">Count rows</option>
            <option value="sum">Sum a column</option>
            {windows && <option value="window_count">Count rows per time window</option>}
          </select>
        </div>
      </div>
      {windowReport ? <WindowReportBuilder tables={tables} open={open} onDraft={onDraft} {...windowReport} />
        : <>{query.kind === "rows" ? <fieldset className="report-columns">
        <legend>Columns to show</legend>
        {available.map((column) => <label className="checkbox" key={column.column_id}>
          <input type="checkbox" checked={projected.includes(column.column_id)} onChange={(event) =>
            setColumns(event.target.checked ? [...currentProjection, column.column_id]
              : currentProjection.filter((id) => id !== column.column_id))} />
          {column.name}
        </label>)}
        {projected.length !== currentProjection.length && <button type="button" onClick={() => setColumns(null)}>Select current columns</button>}
      </fieldset> : <div className="editable-grid">
        {kind === "sum" && <div className="typed-field">
          <label htmlFor="report-measure">Sum column</label>
          <select id="report-measure" value={measure} disabled={!numeric.length}
            onChange={(event) => setMeasureId(event.target.value)}>
            {!measure && <option value="">No numeric columns</option>}
            {measureId && !numeric.some((column) => column.column_id === measureId) &&
              <option value={measureId} disabled>Column unavailable</option>}
            {numeric.map((column) => <option key={column.column_id} value={column.column_id}>{column.name}</option>)}
          </select>
        </div>}
        <div className="typed-field">
          <label htmlFor="report-group">Group by</label>
          <select id="report-group" value={groupId} onChange={(event) => setGroupId(event.target.value)}>
            <option value="">All rows together</option>
            {groupId && !available.some((column) => column.column_id === groupId) &&
              <option value={groupId} disabled>Column unavailable</option>}
            {available.map((column) => <option key={column.column_id} value={column.column_id}>{column.name}</option>)}
          </select>
        </div>
      </div>}
      <button type="button" disabled={!sql} onClick={() => { if (sql) onDraft(sql); }}>Use SQL draft</button></>}
    </fieldset>
  </details>;
}
