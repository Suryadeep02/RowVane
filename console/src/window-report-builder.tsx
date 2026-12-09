import { useEffect, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { CatalogTable, Cut, LocalClient, SourceInventory } from "./client.ts";
import { isWindowTimestamp, reportSql, windowReportTables } from "./report-query.ts";

type InventoryRead = {
  client: LocalClient;
  cut: Cut;
  result: { inventory: SourceInventory } | { error: string };
};

export function WindowReportBuilder({ tables, client, cut, open, onDraft }: {
  tables: CatalogTable[];
  client: LocalClient;
  cut: Cut;
  open: boolean;
  onDraft: (sql: string) => void;
}) {
  const [read, setRead] = useState<InventoryRead>();
  const [retry, setRetry] = useState(0);
  const [tableId, setTableId] = useState("");
  const [columnId, setColumnId] = useState("");
  const [width, setWidth] = useState("60");
  const [lateness, setLateness] = useState("0");
  const [retention, setRetention] = useState("3600");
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

  if (!open) return null;
  const current = read?.client === client && read.cut.instance_id === instance_id &&
    read.cut.run_id === run_id && read.cut.published_commit === published_commit ? read.result : undefined;
  const refresh = () => {
    setRead(undefined);
    setRetry((previous) => previous + 1);
  };
  if (!current) return <p role="status">Checking registered sources…</p>;
  if ("error" in current) return <>
    <p className="error" role="alert">{current.error}</p>
    <button type="button" onClick={refresh}>Retry source check</button>
  </>;

  const eligible = windowReportTables(tables, current.inventory.sources);
  if (!eligible.length) return <>
    <p>A window report needs a registered source with a required UTC timestamp column.</p>
    <button type="button" onClick={refresh}>Refresh sources</button>
  </>;

  const table = tableId ? eligible.find((item) => item.catalog_id === tableId) : eligible[0];
  const timestamps = table?.definition.columns.filter(isWindowTimestamp) ?? [];
  const column = columnId || timestamps[0]?.column_id || "";
  const sql = table && reportSql(table, { kind: "window_count", column, width, lateness, retention });
  const validColumn = timestamps.some((item) => item.column_id === column);
  return <>
    <div className="editable-grid">
      <div className="typed-field">
        <label htmlFor="report-table">Report table</label>
        <select id="report-table" value={table?.catalog_id ?? tableId} onChange={(event) => {
          setTableId(event.target.value);
          setColumnId("");
        }}>
          {!table && <option value={tableId} disabled>Table unavailable</option>}
          {eligible.map((item) => <option value={item.catalog_id} key={item.catalog_id}>{item.definition.name}</option>)}
        </select>
      </div>
      <div className="typed-field">
        <label htmlFor="report-timestamp">UTC timestamp column</label>
        <select id="report-timestamp" value={column} disabled={!table} onChange={(event) => setColumnId(event.target.value)}>
          {!validColumn && <option value={column} disabled>Column unavailable</option>}
          {timestamps.map((item) => <option value={item.column_id} key={item.column_id}>{item.name}</option>)}
        </select>
      </div>
      <div className="typed-field">
        <label htmlFor="report-window-width">Window width (seconds)</label>
        <input id="report-window-width" inputMode="numeric" value={width} onChange={(event) => setWidth(event.target.value)} />
      </div>
      <div className="typed-field">
        <label htmlFor="report-window-lateness">Allowed lateness (seconds)</label>
        <input id="report-window-lateness" inputMode="numeric" value={lateness} onChange={(event) => setLateness(event.target.value)} />
      </div>
      <div className="typed-field">
        <label htmlFor="report-window-retention">Retention (seconds)</label>
        <input id="report-window-retention" inputMode="numeric" value={retention} onChange={(event) => setRetention(event.target.value)} />
      </div>
    </div>
    <p>Windows align to the Unix epoch. Lateness and retention run from each window’s end as the source watermark advances.</p>
    {table && validColumn && !sql && <p className="error" role="status">
      Enter whole seconds within the supported range. Width must be positive and retention must cover allowed lateness.
    </p>}
    <button type="button" disabled={!sql} onClick={() => { if (sql) onDraft(sql); }}>Use SQL draft</button>
  </>;
}
