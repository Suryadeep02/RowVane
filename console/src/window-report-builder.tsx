import { useEffect, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { CatalogTable, Cut, LocalClient, SourceInventory } from "./client.ts";
import { isReportMeasure, isWindowTimestamp, reportSql, windowReportTables } from "./report-query.ts";
import { useSourceClock } from "./use-source-clock.ts";

type InventoryRead = {
  client: LocalClient;
  cut: Cut;
  result: { inventory: SourceInventory } | { error: string };
};

export function WindowReportBuilder({ tables, client, cut, open, onDraft, fixedDecimal, rolling = false, sum = false }: {
  tables: CatalogTable[];
  client: LocalClient;
  cut: Cut;
  open: boolean;
  onDraft: (sql: string) => void;
  fixedDecimal: boolean;
  rolling?: boolean;
  sum?: boolean;
}) {
  const [read, setRead] = useState<InventoryRead>();
  const [retry, setRetry] = useState(0);
  const [tableId, setTableId] = useState("");
  const [columnId, setColumnId] = useState("");
  const [measureId, setMeasureId] = useState("");
  const [groupId, setGroupId] = useState("");
  const [width, setWidth] = useState("60");
  const [lateness, setLateness] = useState("0");
  const [retention, setRetention] = useState("3600");
  const [future, setFuture] = useState("0");
  const { instance_id, run_id, published_commit } = cut;

  useEffect(() => {
    if (!open) {
      setRead(undefined);
      return;
    }
    const controller = new AbortController();
    const requested = { instance_id, run_id, published_commit };
    void client.sourceInventory(requested, controller.signal).then((inventory) => {
      if (!controller.signal.aborted) setRead({ client, cut: requested, result: { inventory } });
    }).catch((error: unknown) => {
      if (!controller.signal.aborted) setRead({ client, cut: requested, result: {
        error: error instanceof ApiFailure && error.code === "UNAUTHORIZED"
          ? "Reconnect using the current session capability." : "Could not check registered sources.",
      } });
    });
    return () => controller.abort();
  }, [client, instance_id, run_id, published_commit, open, retry]);

  const current = read?.client === client && read.cut.instance_id === instance_id &&
    read.cut.run_id === run_id && read.cut.published_commit === published_commit ? read.result : undefined;
  const inventory = current && "inventory" in current ? current.inventory : undefined;
  const sources = inventory?.sources.filter((source) => !rolling || source.retention === "keep_rows") ?? [];
  const eligible = windowReportTables(tables, sources);
  const table = tableId ? eligible.find((item) => item.catalog_id === tableId) : eligible[0];
  const rollingSource = rolling && open ? sources.find((source) => source.table_id === table?.catalog_id) : undefined;
  const clock = useSourceClock(client, inventory ?? cut, rollingSource);

  if (!open) return null;
  const refresh = () => {
    setRead(undefined);
    setRetry((previous) => previous + 1);
  };
  if (!current) return <p role="status">Checking registered sources…</p>;
  if ("error" in current) return <>
    <p className="error" role="alert">{current.error}</p>
    <button type="button" onClick={refresh}>Retry source check</button>
  </>;

  if (!eligible.length) return <>
    <p>{rolling ? "A rolling report needs a source that keeps rows and has a required UTC timestamp column."
      : "A window report needs a registered source with a required UTC timestamp column."}</p>
    <button type="button" onClick={refresh}>Refresh sources</button>
  </>;

  const columns = table?.definition.columns ?? [];
  const timestamps = columns.filter(isWindowTimestamp);
  const measures = columns.filter((item) => isReportMeasure(item) && (fixedDecimal || item.type === "int64"));
  const categories = columns.filter((item) => fixedDecimal || !item.type.startsWith("decimal("));
  const column = columnId || timestamps[0]?.column_id || "";
  const measure = measureId || measures[0]?.column_id || "";
  const group = groupId || undefined;
  const validMeasure = !sum || measures.some((item) => item.column_id === measure);
  const validGroup = rolling || !group || categories.some((item) => item.column_id === group);
  const sql = table && validMeasure && validGroup && reportSql(table,
    rolling ? { kind: "rolling_count", column, horizon: width, future }
    : sum ? { kind: "window_sum", column, measure, group, width, lateness, retention }
    : { kind: "window_count", column, group, width, lateness, retention });
  const clockConfirmed = !rolling || !!clock.clocks?.rolling_clock;
  const validColumn = timestamps.some((item) => item.column_id === column);
  return <>
    <div className="editable-grid">
      <div className="typed-field">
        <label htmlFor="report-table">Report table</label>
        <select id="report-table" value={table?.catalog_id ?? tableId} onChange={(event) => {
          setTableId(event.target.value);
          setColumnId("");
          setMeasureId("");
          setGroupId("");
        }}>
          {!table && <option value={tableId} disabled>Table unavailable</option>}
          {eligible.map((item) => <option value={item.catalog_id} key={item.catalog_id}>{item.definition.name}</option>)}
        </select>
      </div>
      {sum && <div className="typed-field">
        <label htmlFor="report-window-measure">Sum column</label>
        <select id="report-window-measure" value={measure} disabled={!measures.length}
          onChange={(event) => setMeasureId(event.target.value)}>
          {!validMeasure && <option value={measure} disabled>{measure ? "Column unavailable" : "No numeric columns"}</option>}
          {measures.map((item) => <option value={item.column_id} key={item.column_id}>{item.name}</option>)}
        </select>
      </div>}
      {!rolling && <div className="typed-field">
        <label htmlFor="report-window-group">Group by</label>
        <select id="report-window-group" value={groupId} disabled={!table} onChange={(event) => setGroupId(event.target.value)}>
          <option value="">All rows in each window</option>
          {!validGroup && <option value={groupId} disabled>Column unavailable</option>}
          {categories.map((item) => <option value={item.column_id} key={item.column_id}>{item.name}</option>)}
        </select>
      </div>}
      <div className="typed-field">
        <label htmlFor="report-timestamp">UTC timestamp column</label>
        <select id="report-timestamp" value={column} disabled={!table} onChange={(event) => setColumnId(event.target.value)}>
          {!validColumn && <option value={column} disabled>Column unavailable</option>}
          {timestamps.map((item) => <option value={item.column_id} key={item.column_id}>{item.name}</option>)}
        </select>
      </div>
      <div className="typed-field">
        <label htmlFor="report-window-width">{rolling ? "Rolling horizon (seconds)" : "Window width (seconds)"}</label>
        <input id="report-window-width" inputMode="numeric" value={width} onChange={(event) => setWidth(event.target.value)} />
      </div>
      {rolling ? <div className="typed-field">
        <label htmlFor="report-rolling-future">Future buffer (seconds)</label>
        <input id="report-rolling-future" inputMode="numeric" value={future} onChange={(event) => setFuture(event.target.value)} />
      </div> : <>
        <div className="typed-field">
          <label htmlFor="report-window-lateness">Allowed lateness (seconds)</label>
          <input id="report-window-lateness" inputMode="numeric" value={lateness} onChange={(event) => setLateness(event.target.value)} />
        </div>
        <div className="typed-field">
          <label htmlFor="report-window-retention">Retention (seconds)</label>
          <input id="report-window-retention" inputMode="numeric" value={retention} onChange={(event) => setRetention(event.target.value)} />
        </div>
      </>}
    </div>
    {rolling ? <>
      {clock.error && <><p className="error" role="alert">{clock.error}</p><button type="button" onClick={clock.refresh}>Retry clock check</button></>}
      {rollingSource && !clock.clocks && !clock.error && <p role="status">Checking the rolling clock…</p>}
      {clock.clocks && !clockConfirmed && <p>Set the rolling clock for this source in Sources.</p>}
      {clock.clocks?.rolling_clock && <p>Rolling time: {clock.clocks.rolling_clock.time.value} UTC microseconds.</p>}
    </> : <p>Windows align to the Unix epoch. Lateness and retention run from each window’s end as the source watermark advances.</p>}
    {table && validColumn && validMeasure && validGroup && !sql && <p className="error" role="status">
      {rolling ? "Enter whole seconds within the supported range. The rolling horizon must be positive."
        : "Enter whole seconds within the supported range. Width must be positive and retention must cover allowed lateness."}
    </p>}
    <button type="button" disabled={!sql || !clockConfirmed} onClick={() => { if (sql && clockConfirmed) onDraft(sql); }}>Use SQL draft</button>
  </>;
}
