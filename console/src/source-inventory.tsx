import { useEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { CatalogTable, CatalogView, Cut, LocalClient, SourceClocks, SourceInventory, SourceKeyCapacity, SourceSummary, TableKey } from "./client.ts";
import { SourceBatchChecker } from "./source-batch-check.tsx";
import { PendingSourceBatch } from "./source-batch-receipt.tsx";
import type { SourceBatchDelivery } from "./source-batch-tracking.ts";
import { SourceKeyInspector } from "./source-key-inspector.tsx";
import { SourceRequirementsPanel } from "./source-requirements-panel.tsx";
import { SourceWatermark } from "./source-watermark.tsx";
import type { SourceWriteAccess, WatermarkSession } from "./source-watermark.tsx";
import { SourceRollingClock } from "./source-rolling-clock.tsx";
import type { RollingClockSession } from "./source-rolling-clock.tsx";

function clocksMatch(details: SourceClocks | undefined, cut: Cut, source: SourceSummary): details is SourceClocks {
  return details?.instance_id === cut.instance_id && details.run_id === cut.run_id &&
    details.source_id === source.source_id && details.table_id === source.table_id && details.epoch === source.epoch;
}

function ClockDetails({ client, source, cut, refresh, label }: {
  client: LocalClient;
  source: SourceSummary;
  cut: Cut;
  refresh: number;
  label: string;
}) {
  const [details, setDetails] = useState<SourceClocks>();
  const [pending, setPending] = useState(true);
  const [error, setError] = useState("");
  const current = useRef({ cut, source });
  const lastRead = useRef<SourceClocks | undefined>(undefined);
  current.current = { cut, source };
  const { instance_id, run_id } = cut;
  const { source_id, table_id, epoch } = source;

  useEffect(() => {
    const controller = new AbortController();
    setPending(true);
    setError("");
    const { cut: requested, source: selected } = current.current;
    const previous = lastRead.current;
    const expected = clocksMatch(previous, requested, selected) &&
      BigInt(previous.published_commit) > BigInt(requested.published_commit) ? previous : requested;
    void client.sourceClocks(expected, selected, controller.signal).then((reply) => {
      if (controller.signal.aborted) return;
      const latest = current.current;
      // Inventory may observe a later commit while this independent read is in flight.
      if (!clocksMatch(reply, latest.cut, latest.source)) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      lastRead.current = reply;
      setDetails(reply);
    }).catch((problem: unknown) => {
      if (!controller.signal.aborted) {
        setError(problem instanceof ApiFailure && problem.code === "UNAUTHORIZED"
          ? "Reconnect using the current session capability." : "Could not read the source clock details.");
      }
    }).finally(() => {
      if (!controller.signal.aborted) setPending(false);
    });
    return () => controller.abort();
  }, [client, instance_id, run_id, source_id, table_id, epoch, refresh]);

  const visible = clocksMatch(details, cut, source) ? details : undefined;
  return <section aria-label={label + " clock details"}>
    {visible && <p role="status">Source clocks at commit <span className="numeric">{visible.published_commit}</span>.</p>}
    {pending && <p role="status">{visible ? "Refreshing source clocks…" : "Loading source clocks…"}</p>}
    {error && <p role="alert" className="error">{error}{visible && " Showing the last checked clocks."}</p>}
    {visible && <>
      <dl className="metrics">
        <div><dt>Effective watermark (UTC µs)</dt><dd className="numeric">{visible.clock.watermark?.value ?? (
          visible.clock.complete ? "No final watermark" : "Waiting for open partitions"
        )}</dd></div>
        {visible.clock.complete && <div><dt>Event-time status</dt><dd>All partitions ended</dd></div>}
        {source.retention === "keep_rows" && <div>
          <dt>Rolling evaluation time (UTC µs)</dt><dd className="numeric">{visible.rolling_clock?.time.value ?? "Not set"}</dd>
        </div>}
        {visible.rolling_clock && <div><dt>Rolling sequence</dt><dd className="numeric">{visible.rolling_clock.sequence}</dd></div>}
      </dl>
      <div className="table-scroll" tabIndex={0} role="region" aria-label={label + " partition watermarks"}>
        <table>
          <caption>Partition watermarks</caption>
          <thead><tr><th scope="col">Partition</th><th scope="col">Watermark (UTC µs)</th><th scope="col">State</th></tr></thead>
          <tbody>{visible.partitions.map((part) => <tr key={part.partition}>
            <th scope="row" className="numeric">{part.partition}</th>
            <td className="numeric">{part.watermark?.value ?? "—"}</td>
            <td>{part.ended ? "Ended" : part.watermark ? "Open" : "Waiting for watermark"}</td>
          </tr>)}</tbody>
        </table>
      </div>
    </>}
  </section>;
}

function SourceDetails({ source, name, client, cut, refresh, clockDetails, keyType, batchCheck, batchReports, batchDelivery, capacity }: {
  source: SourceSummary;
  name?: string;
  client: LocalClient;
  cut: Cut;
  refresh: number;
  clockDetails: boolean;
  keyType?: TableKey["type"];
  batchCheck: boolean;
  batchReports?: CatalogView[];
  batchDelivery?: SourceBatchDelivery;
  capacity?: SourceKeyCapacity;
}) {
  const label = name ?? "Source " + source.source_id;
  const [showClocks, setShowClocks] = useState(false);
  const [showKey, setShowKey] = useState(false);
  const [showBatch, setShowBatch] = useState(false);
  return <details className="panel source-details" onToggle={(event) => {
    if (!event.currentTarget.open) {
      setShowClocks(false);
      setShowKey(false);
      setShowBatch(false);
    }
  }}>
    <summary>{label}</summary>
    <dl className="metrics">
      <div><dt>Source ID</dt><dd className="numeric">{source.source_id}</dd></div>
      <div><dt>Table ID</dt><dd className="numeric">{source.table_id}</dd></div>
      <div><dt>Schema version</dt><dd className="numeric">{source.schema_version}</dd></div>
      <div><dt>Epoch</dt><dd className="numeric">{source.epoch}</dd></div>
      <div><dt>Mode</dt><dd>{source.mode === "arrival_order" ? "Arrival order" : "Versioned"}</dd></div>
      <div><dt>Retention</dt><dd>{source.retention === "keep_rows" ? "Keep rows" : "Window only"}</dd></div>
    </dl>
    {capacity && <section aria-label="Source key capacity">
      <dl className="metrics">
        <div><dt>Retained source keys</dt><dd className="numeric">{BigInt(capacity.retained_keys).toLocaleString("en-US")} / {BigInt(capacity.key_limit).toLocaleString("en-US")}</dd></div>
        <div><dt>Remaining source keys</dt><dd className="numeric">{BigInt(capacity.remaining_keys).toLocaleString("en-US")}</dd></div>
      </dl>
      <p>Retained keys include deleted and window-retired keys. Reaching the limit prevents new keys from being accepted.</p>
    </section>}
    <div className="table-scroll" tabIndex={0} role="region" aria-label={label + " partitions"}>
      <table>
        <caption>Partitions</caption>
        <thead><tr>
          <th scope="col">Partition</th><th scope="col">Offset</th><th scope="col">Control sequence</th><th scope="col">State</th>
        </tr></thead>
        <tbody>{source.partitions.map((partition) => <tr key={partition.partition}>
          <th scope="row" className="numeric">{partition.partition}</th>
          <td className="numeric">{partition.high_water}</td>
          <td className="numeric">{partition.control_sequence}</td>
          <td>{partition.partition_ended ? "Ended" : "Open"}</td>
        </tr>)}</tbody>
      </table>
    </div>
    {clockDetails && <>
      <button className="source-clock-toggle" type="button" aria-expanded={showClocks} onClick={() => setShowClocks(!showClocks)}>
        {showClocks ? "Hide clock details" : "Clock details"}
      </button>
      {showClocks && <ClockDetails client={client} source={source} cut={cut} refresh={refresh} label={label} />}
    </>}
    {keyType && <>
      <button className="source-key-toggle" type="button" aria-expanded={showKey} onClick={() => setShowKey(!showKey)}>
        {showKey ? "Hide key inspection" : "Inspect a source key"}
      </button>
      {showKey && <SourceKeyInspector client={client} cut={cut} source={source} keyType={keyType} />}
    </>}
    {batchCheck && <>
      <button className="source-key-toggle" type="button" aria-expanded={showBatch} onClick={() => setShowBatch(!showBatch)}>
        {showBatch ? "Hide batch check" : "Check a source batch"}
      </button>
      {showBatch && <SourceBatchChecker key={cut.run_id} client={client} source={source} cut={cut} delivery={batchDelivery} reports={batchReports} />}
    </>}
  </details>;
}

export function SourcesPanel({ client, cut, tables, refresh, clockDetails, keyInspection, keyCapacity, batchCheck, batchReports, batchDelivery, reportRequirements, reportsForCoverage, readinessAvailable, diagnosisAvailable, rollingReadiness, watermark, rollingClock, openHelp }: {
  client: LocalClient;
  cut: Cut;
  tables: CatalogTable[];
  refresh: number;
  clockDetails: boolean;
  keyInspection: boolean;
  keyCapacity: boolean;
  batchCheck: boolean;
  batchReports?: CatalogView[];
  batchDelivery?: SourceBatchDelivery;
  reportRequirements: boolean;
  reportsForCoverage?: CatalogView[];
  readinessAvailable: boolean;
  diagnosisAvailable: boolean;
  rollingReadiness: boolean;
  openHelp: () => void;
  watermark?: {
    authority?: string;
    access?: SourceWriteAccess;
    session: WatermarkSession;
    checkAvailable: boolean;
    onChanged: (cut?: Cut) => void;
  };
  rollingClock?: {
    authority?: string;
    access?: SourceWriteAccess;
    reports?: CatalogView[];
    session: RollingClockSession;
    onChanged: (cut?: Cut) => void;
  };
}) {
  const [read, setRead] = useState<{ inventory: SourceInventory; client: LocalClient; refresh: number }>();
  const [pending, setPending] = useState(true);
  const [error, setError] = useState("");
  const latestCut = useRef(cut);
  const latestInventory = useRef<SourceInventory | undefined>(undefined);
  latestCut.current = cut;

  useEffect(() => {
    const controller = new AbortController();
    setPending(true);
    setError("");
    const current = latestCut.current;
    const previous = latestInventory.current;
    const expected = previous?.run_id === current.run_id && previous.instance_id === current.instance_id &&
      BigInt(previous.published_commit) > BigInt(current.published_commit) ? previous : current;
    void client.sourceInventory(expected, controller.signal, keyCapacity).then((reply) => {
      if (!controller.signal.aborted) {
        latestInventory.current = reply;
        setRead({ inventory: reply, client, refresh });
      }
    }).catch((problem: unknown) => {
      if (!controller.signal.aborted) {
        setError(problem instanceof ApiFailure && problem.code === "UNAUTHORIZED"
          ? "Reconnect using the current session capability." : "Could not read the source inventory.");
      }
    }).finally(() => {
      if (!controller.signal.aborted) setPending(false);
    });
    return () => controller.abort();
  }, [client, cut.instance_id, cut.run_id, refresh, keyCapacity]);

  const inventory = read?.inventory;
  const visible = inventory?.instance_id === cut.instance_id && inventory.run_id === cut.run_id ? inventory : undefined;
  const writableSources = !pending && !error && read?.client === client && read.refresh === refresh
    ? visible?.sources : undefined;
  const detailsCut = visible && BigInt(visible.published_commit) > BigInt(cut.published_commit) ? visible : cut;
  const names = new Map(tables.map((table) => [table.catalog_id, table.definition.name]));
  const definitions = new Map(tables.map((table) => [table.catalog_id, table.definition]));
  return <>
    <section className="panel source-inventory" aria-label="Source inventory">
      <h2>Source inventory</h2>
      {visible && <p role="status">Source inventory at commit <span className="numeric">{visible.published_commit}</span>.</p>}
      {pending && <p role="status">{visible ? "Refreshing source inventory…" : "Loading source inventory…"}</p>}
      {error && <p role="alert" className="error">{error}{visible && " Showing the last checked inventory."}</p>}
      {visible?.sources.length === 0 && <div className="empty-source">
        <p>No sources registered.</p>
        <p>A source feed delivers changes from an application or database into a RowVane table. Open Help to find setup instructions for your data.</p>
        <button type="button" onClick={openHelp}>Find a connection guide</button>
      </div>}
    </section>
    {batchDelivery && <PendingSourceBatch client={client} cut={detailsCut} delivery={batchDelivery} />}
    {reportRequirements && <SourceRequirementsPanel client={client} cut={detailsCut} names={names}
      readinessAvailable={readinessAvailable} diagnosisAvailable={diagnosisAvailable} rollingAvailable={rollingReadiness} reports={reportsForCoverage} />}
    {watermark && <SourceWatermark client={client} cut={detailsCut} sources={writableSources}
      names={names} {...watermark} />}
    {rollingClock && <SourceRollingClock client={client} cut={detailsCut} sources={writableSources}
      names={names} {...rollingClock} />}
    {visible?.sources.map((source) => {
      const definition = definitions.get(source.table_id);
      const kind = definition?.columns.find((column) => column.column_id === definition.primary_key_column_id)?.type;
      const keyType = keyInspection && source.mode === "versioned" && (kind === "int64" || kind === "text") ? kind : undefined;
      return <SourceDetails key={source.source_id + ":" + source.epoch} source={source} name={names.get(source.table_id)}
        client={client} cut={detailsCut} refresh={refresh} clockDetails={clockDetails} keyType={keyType}
        capacity={keyCapacity ? visible.key_capacity?.find((entry) => entry.source_id === source.source_id) : undefined}
        batchCheck={batchCheck} batchDelivery={batchDelivery}
        batchReports={batchReports?.filter((report) => !report.bound_table_ids || report.bound_table_ids.includes(source.table_id))} />;
    })}
  </>;
}
