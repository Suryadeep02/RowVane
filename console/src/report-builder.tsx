import { useState } from "react";
import type { CatalogTable, Cut, LocalClient } from "./client.ts";
import { isReportMeasure, REPORT_AGGREGATES, reportSql } from "./report-query.ts";
import type { ReportAggregateKind, ReportQuery } from "./report-query.ts";
import { ReportFilters } from "./report-filters.tsx";
import type { DraftReportFilter } from "./report-filters.tsx";
import { JoinReportBuilder } from "./join-report-builder.tsx";
import { WindowReportBuilder } from "./window-report-builder.tsx";

type ReportKind = ReportQuery["kind"] | "join";

export function ReportBuilder({ tables, disabled, onDraft, windows, rolling, leftJoin, countedAggregates, fixedDecimal, joinFanout }: {
  tables: CatalogTable[];
  disabled: boolean;
  onDraft: (sql: string) => void;
  windows?: { client: LocalClient; cut: Cut };
  rolling?: { client: LocalClient; cut: Cut };
  leftJoin: boolean;
  countedAggregates: boolean;
  fixedDecimal: boolean;
  joinFanout?: { client: LocalClient; cut: Cut };
}) {
  const [open, setOpen] = useState(false);
  const [tableId, setTableId] = useState("");
  const [kind, setKind] = useState<ReportKind>("rows");
  const [columns, setColumns] = useState<string[] | null>(null);
  const [distinct, setDistinct] = useState(false);
  const [measureId, setMeasureId] = useState("");
  const [groupId, setGroupId] = useState("");
  const [filters, setFilters] = useState<DraftReportFilter[]>([]);
  if (!tables.length) return null;
  const tumbling = kind === "window_count" || kind === "window_sum";
  const windowReport = tumbling ? windows : kind === "rolling_count" ? rolling : undefined;
  const table = tableId ? tables.find((item) => item.catalog_id === tableId) : tables[0];

  const available = table?.definition.columns ?? [];
  const projected = columns ?? available.map((column) => column.column_id);
  const currentProjection = projected.filter((id) => available.some((column) => column.column_id === id));
  const aggregateKind = Object.hasOwn(REPORT_AGGREGATES, kind) ? kind as ReportAggregateKind : undefined;
  const aggregate = aggregateKind && REPORT_AGGREGATES[aggregateKind];
  const offeredAggregates = (Object.keys(REPORT_AGGREGATES) as ReportAggregateKind[]).filter((kind) => {
    const capability = REPORT_AGGREGATES[kind].capability;
    return capability === "base" || (capability === "counted" ? countedAggregates : fixedDecimal);
  });
  const unavailable = !!aggregateKind && !offeredAggregates.includes(aggregateKind);
  const measures = aggregate?.numeric ? available.filter(isReportMeasure) : available;
  const measure = measureId || measures[0]?.column_id || "";
  const group = groupId || undefined;
  let query: ReportQuery = { kind: "rows", columns: projected, distinct };
  if (kind === "count") query = { kind, group };
  if (aggregateKind) query = { kind: aggregateKind, column: measure, group };
  const sql = table && !unavailable && (query.kind !== "rows" || !distinct || countedAggregates) &&
    reportSql(table, query, filters);

  return <details className="report-builder" open={open} onToggle={(event) => setOpen(event.currentTarget.open)}>
    <summary>Draft a report</summary>
    <fieldset className="report-fields editor" disabled={disabled} aria-label="Report draft">
      <div className="editable-grid">
        {!windowReport && kind !== "join" && <div className="typed-field">
          <label htmlFor="report-table">Report table</label>
          <select id="report-table" value={table?.catalog_id ?? tableId} onChange={(event) => {
            setTableId(event.target.value);
            setColumns(null);
            setGroupId("");
            setMeasureId("");
            setFilters([]);
          }}>
            {!table && <option value={tableId} disabled>Table unavailable</option>}
            {tables.map((item) => <option value={item.catalog_id} key={item.catalog_id}>{item.definition.name}</option>)}
          </select>
        </div>}
        <div className="typed-field">
          <label htmlFor="report-kind">Report calculation</label>
          <select id="report-kind" value={(tumbling || kind === "rolling_count") && !windowReport ? "rows" : kind} onChange={(event) => {
            setKind(event.target.value as ReportKind);
            setMeasureId("");
          }}>
            <option value="rows">Show rows</option>
            <option value="count">Count rows</option>
            {offeredAggregates.map((choice) => <option value={choice} key={choice}>{REPORT_AGGREGATES[choice].label}</option>)}
            {unavailable && <option value={kind} disabled>{aggregate?.label} unavailable</option>}
            {windows && <option value="window_count">Count rows per time window</option>}
            {windows && <option value="window_sum">Sum a column per time window</option>}
            {rolling && <option value="rolling_count">Count rows in a rolling window</option>}
            {(tables.length >= 2 || kind === "join") && <option value="join">Join two tables</option>}
          </select>
        </div>
      </div>
      {kind === "join" ? <JoinReportBuilder tables={tables} leftJoin={leftJoin} fixedDecimal={fixedDecimal} fanout={joinFanout} onDraft={onDraft} />
        : windowReport ? <WindowReportBuilder key={kind} tables={tables} open={open} onDraft={onDraft}
          rolling={kind === "rolling_count"} sum={kind === "window_sum"} fixedDecimal={fixedDecimal} {...windowReport} />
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
        {aggregate && <div className="typed-field">
          <label htmlFor="report-measure">{aggregate.field}</label>
          <select id="report-measure" value={measure} disabled={!measures.length}
            onChange={(event) => setMeasureId(event.target.value)}>
            {!measure && <option value="">No compatible columns</option>}
            {measureId && !measures.some((column) => column.column_id === measureId) &&
              <option value={measureId} disabled>Column unavailable</option>}
            {measures.map((column) => <option key={column.column_id} value={column.column_id}>{column.name}</option>)}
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
      {query.kind === "rows" && (countedAggregates || distinct) && <label className="checkbox">
        <input type="checkbox" checked={distinct} onChange={(event) => setDistinct(event.target.checked)} />
        {countedAggregates ? "Show each combination once" : "Distinct rows are unavailable. Clear this option to use the draft."}
      </label>}
      <ReportFilters columns={available} filters={filters} onChange={setFilters} />
      <button type="button" disabled={!sql} onClick={() => { if (sql) onDraft(sql); }}>Use SQL draft</button></>}
    </fieldset>
  </details>;
}
