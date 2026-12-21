import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { FormEvent, Ref } from "react";
import { createRoot } from "react-dom/client";
import { ApiFailure, catalogTables, catalogViews, LocalClient } from "./client.ts";
import type { Catalog, Cut, MaterializedResult, Snapshot, SnapshotLookup, SnapshotPage, SourceBatchIntent, Status, TableKey } from "./client.ts";
import { ExactKeyForm } from "./exact-key-form.tsx";
import { chartResult } from "./result-chart.ts";
import { compareChartCuts } from "./result-chart-comparison.ts";
import { WorkspaceChart } from "./workspace-chart.tsx";
import { CellValue } from "./cell-value.tsx";
import { WorkspaceWrites } from "./workspace-writes.tsx";
import { WorkspaceCapacity } from "./workspace-capacity.tsx";
import { CheckpointProfilePanel } from "./checkpoint-profile-panel.tsx";
import { WriterPressurePanel } from "./writer-pressure.tsx";
import { WorkspaceStartCard } from "./workspace-start-card.tsx";
import { workspaceStart } from "./workspace-start.ts";
import type { WorkspaceStart } from "./workspace-start.ts";
import { revenueSample } from "./sample.ts";
import type { ColumnMigrationSession, PendingColumnMigration } from "./column-editor.tsx";
import { GatewayWorkspace, GuardedGatewayWorkspace } from "./gateway-workspace.tsx";
import { hasGatewayHistory } from "./gateway-writer.ts";
import { TraceTimeline } from "./trace-timeline.tsx";
import type { TraceCursor } from "./trace-stream.ts";
import { RecoveryLab } from "./recovery-lab.tsx";
import { RecordedInspector } from "./recorded-inspector.tsx";
import { EvidencePanel } from "./evidence-panel.tsx";
import { CapacityEvidence } from "./capacity-evidence.tsx";
import { WriterPressureRecordingPanel } from "./writer-pressure-recording-panel.tsx";
import { CapacityTrialsPanel } from "./capacity-trials-panel.tsx";
import { InterleavedTrialsPanel } from "./interleaved-trials-panel.tsx";
import { ReportRehearsalPanel } from "./report-rehearsal-panel.tsx";
import { RelationshipPanel } from "./relationship-completeness.tsx";
import { collectSnapshotExport, createComparisonCsv, createSnapshotCsv } from "./snapshot-export.ts";
import { SnapshotExtremes } from "./snapshot-extremes.tsx";
import { SnapshotTimeSeries } from "./snapshot-time-series.tsx";
import { cellSortKey, compareCellKeys } from "./cell-order.ts";
import { comparePinnedKey, comparePinnedSnapshot, comparisonKey } from "./snapshot-comparison.ts";
import type { ComparisonRows, KeyedChange, PinnedKeyComparison, SnapshotComparison } from "./snapshot-comparison.ts";
import { SourcesPanel } from "./source-inventory.tsx";
import type { SourceBatchSession } from "./source-batch-tracking.ts";
import { clearSourceBatchTracking, readSourceBatchTracking, saveSourceBatchTracking, tabSourceBatchStorage } from "./source-batch-tracking.ts";
import { TableBrowser } from "./table-browser.tsx";
import { FollowResult } from "./follow-result.tsx";
import { LiveReportSummary } from "./live-report-summary.tsx";
import { HelpPanel } from "./help-panel.tsx";
import { CsvImportReviewPanel } from "./csv-import-review-panel.tsx";
import type { CsvDraftOffer } from "./csv-import-review.ts";
import { PostgresAuditPanel } from "./postgres-audit-panel.tsx";
import { Brand, pages, pageDescriptions, SectionLinks, WorkspaceNavigation } from "./console-navigation.tsx";
import type { Page, SectionLink } from "./console-navigation.tsx";
import type { PendingWatermark, SourceWriteAccess, WatermarkSession } from "./source-watermark.tsx";
import type { PendingRollingClock, RollingClockSession } from "./source-rolling-clock.tsx";
import type { PendingTableCreation, TableCreationSession } from "./table-editor.tsx";
import type { PendingViewOperation, ViewOperationSession } from "./query-editor.tsx";
import "./style.css";

const startTargets: Partial<Record<WorkspaceStart["kind"], string>> = {
  "create-table": "#workspace-table-create",
  "draft-report": "#query-draft",
  "sample-query": "#workspace-revenue-query",
  "sample-load": "#sample-step",
  "sample-correct": "#sample-step",
  "sample-report": "#view",
  "sample-result": "#view",
};

function errorText(error: unknown): string {
  if (!(error instanceof ApiFailure)) return "The request could not be completed.";
  switch (error.code) {
    case "INVALID_CAPABILITY": return "Enter the capability shown in the daemon’s session file.";
    case "UNAUTHORIZED": return "This session expired. Connect using the current capability.";
    case "UNAVAILABLE": return "The local engine is unavailable. Check that the daemon is running.";
    case "ENGINE_INSTANCE_CHANGED": return "This capability belongs to a different engine. Disconnect to open that workspace.";
    case "INCOMPATIBLE_API": return "This console needs API v1 with typed values and whole snapshots.";
    case "SNAPSHOT_LIMIT":
    case "RESPONSE_LIMIT": return "This result exceeds the whole snapshot limit.";
    case "SNAPSHOT_LEASE_LIMIT": return "The snapshot lease limit is full. Release a paged result or wait for it to expire.";
    case "SNAPSHOT_EXPIRED":
    case "PINNED_SNAPSHOT_EXPIRED": return "This snapshot expired. Open a fresh result to continue.";
    case "COMPARE_INCOMPATIBLE": return "The view generation or columns changed. Open a new snapshot to compare that result.";
    case "COMPARE_LIMIT": return "Comparison supports up to 1,000 distinct rows and 4 MiB per snapshot.";
    case "COMPARE_KEY_SCHEMA": return "Match rows using the first column, which must be non-null INT64 or TEXT.";
    case "COMPARE_KEY_ROWS": return "Key matching needs one row per key in both results. Clear key matching to compare whole rows.";
    case "COMPARE_CUT_MISMATCH": return "These snapshots disagree at the same published commit. Open a fresh snapshot.";
    case "EXPORT_LIMIT": return "Export incomplete. The data exceeds the export byte limit.";
    case "EXPORT_INCOMPLETE": return "Export incomplete. The data and checksum could not be verified.";
    case "PROTOCOL_ERROR": return "The engine response did not match this console’s expected format.";
    default: return error.code.replaceAll("_", " ").toLowerCase();
  }
}

function catalogScope(instance: string, authority?: string) {
  return `${instance}:${authority ?? ""}`;
}

function App() {
  const [session, setSession] = useState<{ client: LocalClient; status: Status; connection: number } | null>(null);
  const [connectionError, setConnectionError] = useState<string>();
  const [connecting, setConnecting] = useState(false);
  const [reconnecting, setReconnecting] = useState(false);
  const [pendingTables, setPendingTables] = useState(() => new Map<string, PendingTableCreation>());
  const [pendingColumns, setPendingColumns] = useState(() => new Map<string, PendingColumnMigration>());
  const [pendingViews, setPendingViews] = useState(() => new Map<string, PendingViewOperation>());
  const [pendingWatermarks, setPendingWatermarks] = useState(() => new Map<string, PendingWatermark>());
  const [pendingRollingClocks, setPendingRollingClocks] = useState(() => new Map<string, PendingRollingClock>());
  const sourceBatchTracking = useRef(new Map<string, SourceBatchIntent>());
  const [pendingSourceBatches, setPendingSourceBatches] = useState(sourceBatchTracking.current);
  const catalogFlights = useRef(new Set<string>());
  const [activeCatalog, setActiveCatalog] = useState(catalogFlights.current);
  const attempt = useRef<AbortController | null>(null);
  const reconnectButton = useRef<HTMLButtonElement | null>(null);

  useEffect(() => () => attempt.current?.abort(), []);

  function rememberTable(table: PendingTableCreation, retain: boolean) {
    setPendingTables((current) => {
      const previous = current.get(table.instance);
      if (previous && previous.request.table_id !== table.request.table_id) return current;
      if ((!retain && !previous) || (retain && previous === table)) return current;
      const next = new Map(current);
      if (retain) next.set(table.instance, table);
      else next.delete(table.instance);
      return next;
    });
  }

  function rememberColumn(column: PendingColumnMigration, retain: boolean) {
    const scope = catalogScope(column.instance, column.authority);
    setPendingColumns((current) => {
      const previous = current.get(scope);
      if (previous && previous.request.operation_id !== column.request.operation_id) return current;
      if ((!retain && !previous) || (retain && previous === column)) return current;
      const next = new Map(current);
      if (retain) next.set(scope, column);
      else next.delete(scope);
      return next;
    });
  }

  function rememberView(scope: string, view: PendingViewOperation, retain: boolean) {
    setPendingViews((current) => {
      const previous = current.get(scope);
      if (previous && previous.body.operation_id !== view.body.operation_id) return current;
      if ((!retain && !previous) || (retain && previous === view)) return current;
      const next = new Map(current);
      if (retain) next.set(scope, view);
      else next.delete(scope);
      return next;
    });
  }

  function rememberWatermark(attempt: PendingWatermark, retain: boolean) {
    const scope = catalogScope(attempt.instance, attempt.authority);
    setPendingWatermarks((current) => {
      const existing = current.get(scope);
      if ((existing && existing !== attempt) || retain === Boolean(existing)) return current;
      const next = new Map(current);
      if (retain) next.set(scope, attempt);
      else next.delete(scope);
      return next;
    });
  }

  function rememberRollingClock(attempt: PendingRollingClock, retain: boolean) {
    const scope = catalogScope(attempt.instance, attempt.authority);
    setPendingRollingClocks((current) => {
      const existing = current.get(scope);
      if ((existing && existing !== attempt) || retain === Boolean(existing)) return current;
      const next = new Map(current);
      if (retain) next.set(scope, attempt);
      else next.delete(scope);
      return next;
    });
  }

  function rememberSourceBatch(attempt: SourceBatchIntent, retain: boolean) {
    const current = sourceBatchTracking.current;
    const existing = current.get(attempt.instance_id);
    if ((existing && existing !== attempt) || retain === Boolean(existing)) return;
    const next = new Map(current);
    const storage = tabSourceBatchStorage();
    if (retain) {
      saveSourceBatchTracking(storage, attempt);
      next.set(attempt.instance_id, attempt);
    } else {
      clearSourceBatchTracking(storage, attempt);
      next.delete(attempt.instance_id);
    }
    sourceBatchTracking.current = next;
    setPendingSourceBatches(next);
  }

  function restoreSourceBatchTracking(instance: string) {
    if (sourceBatchTracking.current.has(instance)) return;
    // A storage fault blocks new tracked batches at submission and still permits reads.
    let saved: SourceBatchIntent | null;
    try {
      saved = readSourceBatchTracking(tabSourceBatchStorage(), instance);
    } catch {
      return;
    }
    if (!saved) return;
    const next = new Map(sourceBatchTracking.current).set(instance, saved);
    sourceBatchTracking.current = next;
    setPendingSourceBatches(next);
  }

  function claimCatalog(instance: string) {
    if (catalogFlights.current.has(instance)) return null;
    catalogFlights.current = new Set(catalogFlights.current).add(instance);
    setActiveCatalog(catalogFlights.current);
    return () => {
      const remaining = new Set(catalogFlights.current);
      remaining.delete(instance);
      catalogFlights.current = remaining;
      setActiveCatalog(remaining);
    };
  }

  async function connect(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const form = event.currentTarget;
    const input = new FormData(form).get("capability");
    form.reset();
    const current = new AbortController();
    attempt.current?.abort();
    attempt.current = current;
    setConnectionError(undefined);
    setConnecting(true);
    try {
      const client = new LocalClient(String(input ?? "").trim());
      const status = await client.status(current.signal);
      if (session && status.instance_id !== session.status.instance_id) {
        throw new ApiFailure("ENGINE_INSTANCE_CHANGED");
      }
      if (!current.signal.aborted) {
        restoreSourceBatchTracking(status.instance_id);
        setSession((prior) => ({ client, status, connection: (prior?.connection ?? 0) + 1 }));
        if (reconnecting) reconnectButton.current?.focus();
        setReconnecting(false);
      }
    } catch (error) {
      if (!current.signal.aborted) setConnectionError(errorText(error));
    } finally {
      if (!current.signal.aborted) setConnecting(false);
    }
  }

  function cancelReconnect() {
    attempt.current?.abort();
    setConnecting(false);
    setConnectionError(undefined);
    if (reconnecting) reconnectButton.current?.focus();
    setReconnecting(false);
  }

  const connectionForm = (
    <form onSubmit={connect}>
      <label htmlFor="capability">Session capability</label>
      <input id="capability" name="capability" type="password" autoComplete="off"
        autoFocus={reconnecting} spellCheck={false} required
        aria-describedby={connectionError ? "connection-instructions connection-error" : "connection-instructions"} />
      {connectionError && <p id="connection-error" role="alert" className="error">{connectionError}</p>}
      <div className="editor-actions">
        <button className="primary" type="submit" disabled={connecting}>
          {connecting ? "Connecting…" : "Connect"}
        </button>
        {reconnecting && <button type="button" onClick={cancelReconnect}>Cancel reconnect</button>}
      </div>
    </form>
  );

  if (session) {
    const instance = session.status.instance_id;
    const scope = catalogScope(instance, session.status.authority_epoch);
    const active = activeCatalog.has(instance);
    const claim = () => claimCatalog(instance);
    const tableCreation: TableCreationSession = {
      pending: pendingTables.get(instance) ?? null,
      active,
      claim,
      remember: rememberTable,
    };
    const columnMigration: ColumnMigrationSession = {
      pending: pendingColumns.get(scope) ?? null,
      active,
      claim,
      remember: rememberColumn,
    };
    const viewOperation: ViewOperationSession = {
      pending: pendingViews.get(scope) ?? null,
      active,
      claim,
      remember: (view, retain) => rememberView(scope, view, retain),
    };
    const watermarkSession: WatermarkSession = {
      pending: pendingWatermarks.get(scope) ?? null, active, claim, remember: rememberWatermark,
    };
    const rollingClockSession: RollingClockSession = {
      pending: pendingRollingClocks.get(scope) ?? null, active, claim, remember: rememberRollingClock,
    };
    const sourceBatchSession: SourceBatchSession = {
      pending: pendingSourceBatches.get(instance) ?? null, active, claim, remember: rememberSourceBatch,
    };
    return <>
      {reconnecting && <section className="reconnect panel" aria-labelledby="reconnect-title">
        <h2 id="reconnect-title">Reconnect to this engine</h2>
        <p id="connection-instructions">Open <code>session.json</code> in the daemon’s runtime directory and enter its current <code>bearer_token</code>.</p>
        {connectionForm}
      </section>}
      <WorkspaceApp {...session} tableCreation={tableCreation} columnMigration={columnMigration} viewOperation={viewOperation}
        watermarkSession={watermarkSession} rollingClockSession={rollingClockSession} sourceBatchSession={sourceBatchSession}
        reconnectButton={reconnectButton} reconnect={() => setReconnecting(true)} disconnect={() => {
      attempt.current?.abort();
      setSession(null);
      cancelReconnect();
      }} />
    </>;
  }
  return (
    <main className="connect">
      <div className="connect-layout">
        <div className="connect-card">
          <h1>Connect to your local engine</h1>
          <p id="connection-instructions">Open <code>session.json</code> in the daemon’s runtime directory and paste its <code>bearer_token</code> value.</p>
          {connectionForm}
          <p className="connection-note">The capability is used to authenticate this browser session with the local daemon.</p>
        </div>
        <section className="connect-intro" aria-labelledby="connect-intro-title">
          <Brand />
          <h2 id="connect-intro-title">Live reports, built on your data.</h2>
          <p>RowVane maintains saved SQL results as rows arrive, change or disappear. Inspect the current result and follow committed changes in Trace.</p>
          <ol className="connect-flow">
            <li><strong>Bring your data</strong><span>Use source tables and feeds to supply changes.</span></li>
            <li><strong>Define a report</strong><span>Write and validate a SQL query in your workspace.</span></li>
            <li><strong>Follow the result</strong><span>Review updates, verify exports and rehearse corrections.</span></li>
          </ol>
        </section>
      </div>
    </main>
  );
}

type Inspection = {
  status: Status;
  catalog?: Catalog;
  snapshot?: Snapshot;
  wholeLimit?: boolean;
  selected: string;
};
type WorkspaceRefresh = TraceCursor & { catalogCommit: string };

function WorkspaceApp({ client, status, connection, reconnectButton, reconnect, disconnect, tableCreation, columnMigration, viewOperation, watermarkSession, rollingClockSession, sourceBatchSession }: {
  client: LocalClient;
  status: Status;
  connection: number;
  reconnectButton: Ref<HTMLButtonElement>;
  reconnect: () => void;
  disconnect: () => void;
  tableCreation: TableCreationSession;
  columnMigration: ColumnMigrationSession;
  viewOperation: ViewOperationSession;
  watermarkSession: WatermarkSession;
  rollingClockSession: RollingClockSession;
  sourceBatchSession: SourceBatchSession;
}) {
  const [page, setPage] = useState<Page>("Overview");
  const [showEventExample, setShowEventExample] = useState(false);
  const [inspection, setInspection] = useState<Inspection>({ status, selected: "" });
  const [busy, setBusy] = useState(false);
  const [refreshError, setRefreshError] = useState<string>();
  const [observed, setObserved] = useState<Cut>();
  const [csvDraftOffer, setCsvDraftOffer] = useState<CsvDraftOffer>();
  const clearCsvDraft = useCallback((offer?: CsvDraftOffer) => {
    setCsvDraftOffer((current) => !offer || current === offer ? undefined : current);
  }, []);
  const [traceUncertain, setTraceUncertain] = useState(false);
  const [sourcesRefresh, setSourcesRefresh] = useState(0);
  const active = useRef<AbortController | null>(null);
  const content = useRef<HTMLElement | null>(null);
  const helpFocus = useRef<{ selector?: string } | undefined>(undefined);
  useLayoutEffect(() => {
    const focus = helpFocus.current;
    if (!focus) return;
    helpFocus.current = undefined;
    const target = focus.selector ? content.current?.querySelector<HTMLElement>(focus.selector) : undefined;
    if (target instanceof HTMLDetailsElement) {
      target.open = true;
      (target.querySelector("summary") ?? content.current)?.focus();
    } else if (target) {
      target.focus();
    } else {
      content.current?.focus({ preventScroll: true });
      content.current?.scrollIntoView({ block: "start" });
    }
  }, [page]);
  const observeCommit = useCallback((candidate: Cut) => {
    setObserved((old) => old?.run_id === candidate.run_id &&
      BigInt(old.published_commit) >= BigInt(candidate.published_commit) ? old : candidate);
  }, []);
  const markTraceUncertain = useCallback(() => setTraceUncertain(true), []);
  const markTraceLive = useCallback(() => setTraceUncertain(false), []);
  const acceptFollowSnapshot = useCallback((reply: Snapshot) => {
    setInspection((current) => {
      const before = current.snapshot;
      if (!before || current.selected !== reply.view_id ||
          before.view_id !== reply.view_id || before.instance_id !== reply.instance_id ||
          before.run_id !== reply.run_id || before.generation !== reply.generation ||
          BigInt(before.published_commit) >= BigInt(reply.published_commit)) return current;
      return { ...current, snapshot: reply, wholeLimit: false };
    });
  }, []);
  const followWholeLimit = useCallback((viewId: string, generation: string, expected: Cut) => {
    setInspection((current) => {
      const before = current.snapshot;
      if (!before || current.selected !== viewId || before.view_id !== viewId || before.generation !== generation ||
          before.instance_id !== expected.instance_id || before.run_id !== expected.run_id ||
          BigInt(before.published_commit) >= BigInt(expected.published_commit)) return current;
      return { ...current, wholeLimit: true };
    });
  }, []);

  const preferredView = useRef("");
  const refreshFlight = useRef<{ client: LocalClient; viewId: string; result: Promise<WorkspaceRefresh | null> } | null>(null);

  function refresh(viewId?: string): Promise<WorkspaceRefresh | null> {
    if (viewId !== undefined) preferredView.current = viewId;
    const selected = preferredView.current;
    const pending = refreshFlight.current;
    if (pending?.client === client && pending.viewId === selected) return pending.result;
    const result = readWorkspace(viewId);
    const flight = { client, viewId: selected, result };
    refreshFlight.current = flight;
    void result.then(() => { if (refreshFlight.current === flight) refreshFlight.current = null; });
    return result;
  }

  async function readWorkspace(viewId?: string): Promise<WorkspaceRefresh | null> {
    const controller = new AbortController();
    active.current?.abort();
    active.current = controller;
    setBusy(true);
    setRefreshError(undefined);
    if (viewId !== undefined) {
      setInspection((old) => ({
        ...old,
        selected: viewId,
        snapshot: old.snapshot?.view_id === viewId ? old.snapshot : undefined,
        wholeLimit: old.selected === viewId && old.wholeLimit,
      }));
    }
    try {
      const freshStatus = await client.status(controller.signal);
      if (freshStatus.instance_id !== status.instance_id || freshStatus.run_id !== status.run_id) {
        throw new ApiFailure("UNAUTHORIZED");
      }
      if (controller.signal.aborted) return null;
      const catalog = await client.catalog(freshStatus, controller.signal);
      const catalogCommit = catalog.published_commit;
      const views = catalogViews(catalog);
      const selected = preferredView.current;
      const target = views.find((view) => view.view_id === selected) ?? views[0];
      if (controller.signal.aborted) return null;
      if (!target) {
        preferredView.current = "";
        setInspection({ status: freshStatus, catalog, selected: "" });
        return freshStatus.event_cursor ? { ...freshStatus, sequence: freshStatus.event_cursor.sequence, catalogCommit } : null;
      }
      try {
        const snapshot = await client.snapshot(target.view_id, catalog, controller.signal);
        if (controller.signal.aborted) return null;
        if (snapshot.generation !== target.generation) throw new ApiFailure("VIEW_GENERATION_STALE");
        preferredView.current = target.view_id;
        setInspection({ status: freshStatus, catalog, selected: target.view_id, snapshot });
        return { ...snapshot, sequence: snapshot.event_cursor.sequence, catalogCommit };
      } catch (error) {
        if (!controller.signal.aborted && error instanceof ApiFailure &&
            (error.code === "SNAPSHOT_LIMIT" || error.code === "RESPONSE_LIMIT")) {
          preferredView.current = target.view_id;
          setInspection((old) => ({
            status: freshStatus, catalog, selected: target.view_id,
            wholeLimit: true,
            snapshot: old.snapshot?.view_id === target.view_id && old.snapshot.generation === target.generation
              ? old.snapshot : undefined,
          }));
          return freshStatus.event_cursor ? { ...freshStatus, sequence: freshStatus.event_cursor.sequence, catalogCommit } : null;
        }
        throw error;
      }
    } catch (error) {
      if (!controller.signal.aborted) setRefreshError(errorText(error));
      return null;
    } finally {
      if (!controller.signal.aborted) setBusy(false);
    }
  }
  const currentRefresh = useRef(refresh);
  currentRefresh.current = refresh;
  const resnapshot = useCallback(async (commit: string, verifyCatalog = false, viewId?: string, signal?: AbortSignal) => {
    if (signal?.aborted) return null;
    const first = await currentRefresh.current(viewId);
    if (first && BigInt(verifyCatalog ? first.catalogCommit : first.published_commit) >= BigInt(commit)) return first;
    // An in-flight refresh may have started before this commit or been
    // superseded by an explicit selection. Read the current selection again.
    return signal?.aborted ? null : currentRefresh.current(viewId);
  }, []);
  const tableCreated = (commit: string) => { void resnapshot(commit, true); };
  const refreshCatalog = async (expected: Cut, viewId?: string, signal?: AbortSignal) => {
    const refreshed = await resnapshot(expected.published_commit, true, viewId, signal);
    return !!refreshed && refreshed.instance_id === expected.instance_id && refreshed.run_id === expected.run_id &&
      BigInt(refreshed.catalogCommit) >= BigInt(expected.published_commit);
  };

  useEffect(() => {
    void refresh();
    return () => active.current?.abort();
  }, [client]);

  const { snapshot, catalog } = inspection;
  const writerStatus = inspection.status.run_id === status.run_id ? inspection.status : status;
  const cut = [inspection.status, catalog, snapshot].reduce<Cut>((latest, candidate) =>
    candidate?.instance_id === status.instance_id && candidate.run_id === status.run_id &&
    BigInt(candidate.published_commit) > BigInt(latest.published_commit)
      ? candidate : latest, status);
  const visibleCommit = snapshot?.published_commit ?? catalog?.published_commit ?? inspection.status.published_commit;
  const evidenceLatest = observed?.instance_id === cut.instance_id && observed.run_id === cut.run_id &&
    BigInt(observed.published_commit) > BigInt(cut.published_commit) ? observed : cut;
  const views = catalogViews(catalog);
  const tables = catalogTables(catalog);
  const selected = views.find((entry) => entry.view_id === inspection.selected);
  const summaryMode = Boolean(inspection.wholeLimit) && writerStatus.capabilities.includes("view_summary");
  const lifecycle = inspection.status.lifecycle.replaceAll("_", " ");
  const connectionLabel = refreshError ? "Stale" : traceUncertain ? "Live updates unconfirmed" : busy ? "Refreshing" : "Connected";
  const connectionAnnouncement = refreshError ? "The workspace may be stale." : traceUncertain
    ? "Live updates are unconfirmed." : "Connected to the local engine.";
  const start = page === "Overview" ? workspaceStart({ latest: evidenceLatest, lifecycle: writerStatus.lifecycle,
    catalog, snapshot, stale: busy || Boolean(refreshError) || traceUncertain }) : undefined;
  const showTables = writerStatus.capabilities.includes("table_inspection") &&
    catalog?.instance_id === cut.instance_id && catalog.run_id === cut.run_id;
  const gateway = writerStatus.capabilities.includes("delivery_gateway");
  const retainedGateway = !gateway && hasGatewayHistory(status.instance_id);
  const writerTools = gateway ? writerStatus.lifecycle !== "reconciliation_required" : !retainedGateway;
  const csvHandoffAvailable = writerTools && writerStatus.capabilities.includes("source_inventory") && !busy && !refreshError && !traceUncertain;
  const sectionLinks: SectionLink[] = page === "Workspace" ? [
    ...(showTables ? [{ label: "Source tables", id: "workspace-tables" }] : []),
    ...(views.length ? [{ label: "Saved results", id: "workspace-results" }] : []),
    { label: "CSV import", id: "workspace-csv-review" },
    { label: "Build and write", id: "workspace-actions" },
    ...(writerTools ? [
      { label: "Create table", id: "workspace-table-create" },
      { label: "Query editor", id: "workspace-query-editor" },
      { label: "Batch composer", id: "workspace-batch-composer" },
    ] : []),
  ] : page === "Trace" ? [
    { label: "Live timeline", id: "trace-live" }, { label: "Recorded activity", id: "trace-recorded" },
  ] : page === "Evidence" ? [
    { label: "Report rehearsal", id: "evidence-rehearsal" },
    { label: "Verification", id: "evidence-verification" },
    { label: "PostgreSQL audit", id: "postgres-audit" },
    { label: "Capacity", id: "evidence-capacity" },
  ] : [];

  function openStart(step: WorkspaceStart) {
    setPage(step.kind === "recovery" ? "Recovery lab" : "Workspace");
    if ((step.kind === "sample-report" || step.kind === "sample-result") && inspection.selected !== revenueSample.view.view_id) {
      void refresh(revenueSample.view.view_id);
    }
    requestAnimationFrame(() => {
      const selector = startTargets[step.kind];
      const target = selector ? content.current?.querySelector<HTMLElement>(selector) : undefined;
      if (target instanceof HTMLDetailsElement) {
        target.open = true;
        (target.querySelector("summary") ?? content.current)?.focus();
      } else {
        (target ?? content.current)?.focus();
      }
    });
  }

  function openPage(target: (typeof pages)[number]) {
    if (page === target) {
      content.current?.focus({ preventScroll: true });
      content.current?.scrollIntoView({ block: "start" });
      return;
    }
    helpFocus.current ??= {};
    setPage(target);
    if (target === "Evidence" || target === "Sources") void refresh();
  }

  function startCsvImport() {
    const review = content.current?.querySelector<HTMLDetailsElement>("#workspace-csv-review");
    if (!review) return;
    review.open = true;
    const wizard = review.querySelector<HTMLDetailsElement>("#workspace-csv-wizard");
    if (wizard) {
      wizard.open = true;
      wizard.querySelector("summary")?.focus();
    } else review.querySelector("summary")?.focus();
  }

  function openHelpDestination(destination: string) {
    if (destination === "walkthrough") {
      helpFocus.current = { selector: "#event-time-replay-title" };
      setShowEventExample(true);
      openPage("Evidence");
      return;
    }
    if (destination === "csv-plan" || destination === "postgres-audit") {
      const csv = destination === "csv-plan";
      helpFocus.current = { selector: csv ? "#workspace-csv-review" : "#postgres-audit" };
      openPage(csv ? "Workspace" : "Evidence");
      return;
    }
    const target = pages.find((candidate) => candidate === destination);
    if (target) {
      helpFocus.current = {};
      openPage(target);
    }
  }

  function renderSources(access?: SourceWriteAccess) {
    if (page !== "Sources") return null;
    if (!writerStatus.capabilities.includes("source_inventory")) return <p className="panel">This daemon does not provide source inventory.</p>;
    function onSourceChanged(confirmed?: Cut) {
      if (confirmed) {
        observeCommit(confirmed);
        void resnapshot(confirmed.published_commit);
      }
      setSourcesRefresh((revision) => revision + 1);
    }
    return <SourcesPanel client={client} cut={evidenceLatest} refresh={sourcesRefresh} openHelp={() => openPage("Help")}
      clockDetails={writerStatus.capabilities.includes("source_clock_details")}
      keyInspection={writerStatus.capabilities.includes("source_key_inspection")}
      keyCapacity={writerStatus.capabilities.includes("source_key_capacity")}
      batchCheck={writerStatus.capabilities.includes("source_batch_check")}
      batchReports={writerStatus.capabilities.includes("source_batch_report_impact") &&
        catalog?.run_id === cut.run_id && catalog.instance_id === cut.instance_id ? views : undefined}
      reportRequirements={writerStatus.capabilities.includes("source_progress")}
      reportsForCoverage={writerStatus.capabilities.includes("catalog_dependencies") &&
        catalog?.run_id === cut.run_id && catalog.instance_id === cut.instance_id ? views : undefined}
      readinessAvailable={writerStatus.capabilities.includes("source_progress_check")}
      diagnosisAvailable={writerStatus.capabilities.includes("source_progress_details")}
      rollingReadiness={writerStatus.capabilities.includes("rolling_source_requirements")}
      tables={catalog?.run_id === cut.run_id && catalog.instance_id === cut.instance_id ? tables : []}
      batchDelivery={writerStatus.capabilities.includes("checked_source_submission") ? {
        access, session: sourceBatchSession, onChanged: onSourceChanged,
      } : undefined}
      watermark={writerStatus.capabilities.includes("source_watermarks") ? {
        authority: status.authority_epoch, access: rollingClockSession.pending ? undefined : access, session: watermarkSession,
        checkAvailable: writerStatus.capabilities.includes("source_control_check"),
        onChanged: onSourceChanged,
      } : undefined}
      rollingClock={writerStatus.capabilities.includes("rolling_windows") && writerStatus.capabilities.includes("source_clock_details") ? {
        authority: writerStatus.authority_epoch, access: watermarkSession.pending ? undefined : access, session: rollingClockSession,
        reports: writerStatus.capabilities.includes("rolling_clock_check") &&
          catalog?.run_id === cut.run_id && catalog.instance_id === cut.instance_id ? views : undefined,
        onChanged: onSourceChanged,
      } : undefined} />;
  }

  return (
    <div className="application">
      <a className="skip-link" href="#content">Skip to content</a>
      <header className="bar">
        <Brand />
        <p className="connection">
          <span className={refreshError || traceUncertain ? "state warning" : "state"}>{connectionLabel}</span>
          <span>Commit <strong className="numeric">{visibleCommit}</strong></span>
        </p>
        <span className="visually-hidden" role="status">{connectionAnnouncement}</span>
        <button type="button" ref={reconnectButton} onClick={reconnect}>Reconnect session</button>
        <button className="disconnect" type="button" onClick={disconnect}>Disconnect</button>
      </header>
      <div className="layout">
        <WorkspaceNavigation page={page} open={openPage} />
        <main id="content" ref={content} tabIndex={-1} aria-labelledby="page-title">
          <div className="page-header">
            <div>
              <h1 id="page-title">{page}</h1>
              <p className="page-description">{pageDescriptions[page]}</p>
            </div>
            {page !== "Help" && <button type="button" aria-disabled={page !== "Sources" && busy} onClick={() => {
              if (page === "Sources") setSourcesRefresh((revision) => revision + 1);
              else if (!busy) void refresh();
            }}>Refresh</button>}
          </div>
          <SectionLinks links={sectionLinks} />
          {refreshError && (
            <p role="alert" className="error">
              {refreshError} {snapshot ? "Showing the last complete snapshot." : ""}
            </p>
          )}

          {page === "Overview" && (
            <>
              <div className={start ? "overview-grid with-guide" : "overview-grid"}>
                <section className="panel overview-summary">
                  <h2>Your workspace</h2>
                  <p>RowVane updates saved reports as your source data arrives or changes.</p>
                  <dl className="metrics">
                    <div><dt>Write state</dt><dd>{lifecycle}</dd></div>
                    <div><dt>Source tables</dt><dd>{catalog ? tables.length : "—"}</dd></div>
                    <div><dt>Saved reports</dt><dd>{catalog ? views.length : "—"}</dd></div>
                  </dl>
                  <div className="editor-actions">
                    <button type="button" className={start ? undefined : "primary"} onClick={() => {
                      setPage("Workspace");
                      requestAnimationFrame(() => content.current?.focus());
                    }}>Open workspace</button>
                    <button type="button" onClick={() => openHelpDestination("walkthrough")}>Try a report walkthrough</button>
                  </div>
                </section>
                {start && <WorkspaceStartCard step={start} onOpen={() => openStart(start)}>
                  <details>
                    <summary>See an unmatched order example</summary>
                    <p>In this fixture, order 101 references customer 7. The order stays in the source table while an inner join omits it whenever the customer is missing.</p>
                    <div className="table-scroll" tabIndex={0} role="region" aria-label="Unmatched order fixture counts">
                      <table>
                        <caption>Fixture counts as customer 7 changes</caption>
                        <thead><tr><th scope="col">Customer state</th><th scope="col">Base orders</th><th scope="col">Joined orders</th></tr></thead>
                        <tbody>
                          <tr><th scope="row">Missing</th><td>1</td><td>0</td></tr>
                          <tr><th scope="row">Added</th><td>1</td><td>1</td></tr>
                          <tr><th scope="row">Deleted</th><td>1</td><td>0</td></tr>
                        </tbody>
                      </table>
                    </div>
                  </details>
                </WorkspaceStartCard>}
              </div>
              <section className="panel overview-tools">
                <h2>Explore your workspace</h2>
                <div className="overview-actions">
                  <button type="button" onClick={() => openPage("Sources")}><strong>Source feeds</strong><span>Check delivery, offsets and report readiness.</span></button>
                  <button type="button" onClick={() => openPage("Evidence")}><strong>Verification evidence</strong><span>Review rehearsals, exports and audits.</span></button>
                  <button type="button" onClick={() => openPage("Help")}><strong>Integration and help</strong><span>Find answers for CSV, PostgreSQL and SQL reports.</span></button>
                </div>
              </section>
              {["workspace_capacity", "checkpoint_profile", "writer_pressure"].some((capability) =>
                writerStatus.capabilities.includes(capability)) && <h2 className="section-heading">Engine health</h2>}
              <WorkspaceCapacity status={writerStatus} />
              {writerStatus.capabilities.includes("checkpoint_profile") &&
                <CheckpointProfilePanel key={"checkpoint:" + connection + ":" + writerStatus.run_id} client={client} status={writerStatus} />}
            </>
          )}
          {writerStatus.capabilities.includes("writer_pressure") && <div hidden={page !== "Overview"}>
            <WriterPressurePanel key={"pressure:" + connection + ":" + writerStatus.run_id} client={client} cut={evidenceLatest}
              includeSources={writerStatus.capabilities.includes("source_writer_pressure")} />
          </div>}

          {page === "Workspace" && (
            <>
              <div className={showTables && tables.length === 0 && views.length === 0 ? "workspace-read-grid empty-workspace" : "workspace-read-grid"}>
                {showTables && <div id="workspace-tables" tabIndex={-1} className="section-target">
                  <TableBrowser key={connection + ":" + cut.run_id} client={client} cut={evidenceLatest} tables={tables}
                    paging={writerStatus.capabilities.includes("table_paging")}
                    dependencies={writerStatus.capabilities.includes("catalog_dependencies")}
                    disk={writerStatus.capabilities.includes("disk_backed_base")}
                    encrypted={writerStatus.capabilities.includes("encrypted_storage")} />
                </div>}
                <div id="workspace-results" tabIndex={-1} className="section-target">
                  {catalog && views.length === 0 && <section className="panel">
                    <h2>Saved reports</h2>
                    <p>No materialized query yet.</p>
                    <p className="empty-report-note">{writerTools ? "Use the query editor to validate SQL and save your first report."
                      : writerStatus.lifecycle === "reconciliation_required" ? "Review recovery status before resuming writes."
                      : "Reconnect with the original delivery gateway to edit reports."}</p>
                    {writerTools && tables.length === 0 && <button type="button" onClick={startCsvImport}>Import a CSV</button>}
                  </section>}
                  {views.length > 0 && (
                    <div className="panel result-toolbar">
                      <div className="view-picker">
                        <label htmlFor="view">Materialized view</label>
                        <select id="view" value={inspection.selected} onChange={(event) => void refresh(event.target.value)}>
                          {views.map((entry) => <option key={entry.view_id} value={entry.view_id}>{entry.name}</option>)}
                        </select>
                      </div>
                      {writerStatus.capabilities.includes("live_commit_trace") && selected && snapshot &&
                        snapshot.instance_id === cut.instance_id && snapshot.run_id === cut.run_id &&
                        snapshot.view_id === selected.view_id && snapshot.generation === selected.generation &&
                        <div className="follow-controls" hidden={summaryMode}>
                          <FollowResult key={connection + ":" + cut.run_id + ":" + selected.view_id + ":" + selected.generation}
                            client={client} snapshot={snapshot} target={evidenceLatest} traceUncertain={traceUncertain}
                            busy={busy} wholeLimit={!!inspection.wholeLimit} onSnapshot={acceptFollowSnapshot}
                            onLimit={followWholeLimit} openTrace={() => {
                              setPage("Trace");
                              requestAnimationFrame(() => content.current?.focus());
                            }} />
                        </div>}
                    </div>
                  )}
                  {selected && summaryMode &&
                    <LiveReportSummary key={`${connection}:${cut.run_id}:${selected.view_id}:${selected.generation}`}
                      client={client} viewId={selected.view_id} generation={selected.generation} target={evidenceLatest}
                      canFollow={writerStatus.capabilities.includes("live_commit_trace")}
                      traceUncertain={traceUncertain} workspaceStale={Boolean(refreshError)} busy={busy} openTrace={() => openPage("Trace")} />}
                  {selected && <WorkspaceResults key={`${connection}:${status.run_id}:${selected.view_id}`} client={client}
                    viewId={selected.view_id} cut={cut} snapshot={snapshot} wholeLimit={inspection.wholeLimit}
                    paging={inspection.status.capabilities.includes("snapshot_paging")}
                    lookupAvailable={inspection.status.capabilities.includes("snapshot_lookup")}
                    exporting={inspection.status.capabilities.includes("snapshot_export")} />}
                  {selected && (
                    <details className="panel registered-sql" key={selected.view_id}>
                      <summary>Registered SQL</summary>
                      <pre><code>{selected.sql}</code></pre>
                    </details>
                  )}
                </div>
              </div>
              <CsvImportReviewPanel scope={evidenceLatest} clearHandoff={clearCsvDraft}
                handoff={csvHandoffAvailable ?
                  { client, scope: evidenceLatest, open: setCsvDraftOffer, revoke: clearCsvDraft } : undefined} />
              {tables.length > 1 && writerStatus.capabilities.includes("relationship_completeness") &&
                <RelationshipPanel key={status.run_id} client={client} cut={evidenceLatest} tables={tables}
                  traceUncertain={traceUncertain} fanoutAvailable={writerStatus.capabilities.includes("relationship_fanout")} />}
            </>
          )}

          <div id="workspace-actions" tabIndex={-1} className="section-target">
            {gateway
                ? writerStatus.lifecycle === "reconciliation_required"
                  ? <><div hidden={page !== "Workspace"}><GuardedGatewayWorkspace key={status.run_id} client={client} status={writerStatus} /></div>
                      {renderSources()}</>
                  : <GatewayWorkspace key={writerStatus.authority_epoch ?? status.instance_id}
                    client={client} session={status} status={writerStatus} catalog={catalog} cut={cut} selected={selected}
                    tableCreation={tableCreation} onTableCreated={tableCreated}
                    columnMigration={columnMigration} observedCut={evidenceLatest} onColumnMigrated={refreshCatalog}
                    viewOperation={viewOperation} onViewChanged={refreshCatalog}
                    csvDraftOffer={csvHandoffAvailable ? csvDraftOffer : undefined} clearCsvDraft={clearCsvDraft}
                    hidden={page !== "Workspace"} sourceControlPending={!!(watermarkSession.pending || rollingClockSession.pending)} sourceActions={renderSources}
                    onChanged={(id) => { void refresh(id); }} onCommitted={(commit) => { void resnapshot(commit); }} />
                : retainedGateway
                  ? <><section hidden={page !== "Workspace"} className="panel" aria-label="Browser writer">
                      <h2>Browser writer</h2>
                      <p role="status">Reconnect with the original delivery gateway to resume writes for this client.</p>
                    </section>{renderSources()}</>
                  : <WorkspaceWrites client={client} session={status} status={inspection.status} catalog={catalog} cut={cut} selected={selected}
                    tableCreation={tableCreation} onTableCreated={tableCreated}
                    columnMigration={columnMigration} observedCut={evidenceLatest} onColumnMigrated={refreshCatalog}
                    viewOperation={viewOperation} onViewChanged={refreshCatalog}
                    csvDraftOffer={csvHandoffAvailable ? csvDraftOffer : undefined} clearCsvDraft={clearCsvDraft}
                    hidden={page !== "Workspace"} sourceControlPending={!!(watermarkSession.pending || rollingClockSession.pending)} sourceActions={renderSources}
                    onChanged={(id) => { void refresh(id); }} />}
          </div>

          <div hidden={page !== "Trace"}>
            <div id="trace-live" tabIndex={-1} className="section-target">
              <TraceTimeline key={status.instance_id + ":" + status.run_id} client={client} session={status}
                onCommit={observeCommit} onLive={markTraceLive} onUncertain={markTraceUncertain} onResnapshot={resnapshot} />
            </div>
            <div id="trace-recorded" tabIndex={-1} className="section-target"><RecordedInspector /></div>
          </div>

          <div hidden={page !== "Recovery lab"}>
            <RecoveryLab status={inspection.status} />
          </div>

          <div hidden={page !== "Evidence"}>
            <div id="evidence-rehearsal" tabIndex={-1} className="section-target">
              <ReportRehearsalPanel showExample={showEventExample} setShowExample={setShowEventExample} />
            </div>
            <div id="evidence-verification" tabIndex={-1} className="section-target">
              <EvidencePanel snapshot={snapshot} latest={evidenceLatest} connected={!busy && !refreshError && !traceUncertain}
                traceUncertain={traceUncertain} />
            </div>
            <PostgresAuditPanel />
            <div id="evidence-capacity" tabIndex={-1} className="section-target">
              <CapacityEvidence />
              <WriterPressureRecordingPanel />
              <CapacityTrialsPanel />
              <InterleavedTrialsPanel />
            </div>
          </div>
          {page === "Help" && <HelpPanel open={openHelpDestination} />}
        </main>
      </div>
    </div>
  );
}

function WorkspaceResults({ client, viewId, cut, snapshot, wholeLimit, paging, exporting, lookupAvailable }: {
  client: LocalClient; viewId: string; cut: Cut; snapshot?: Snapshot; wholeLimit?: boolean; paging: boolean; exporting: boolean; lookupAvailable: boolean;
}) {
  const [display, setDisplay] = useState<SnapshotPage>();
  const [sorting, setSorting] = useState<ResultSort & { generation: string }>();
  const sort = sorting?.generation === snapshot?.generation ? sorting : undefined;
  const [pending, setPending] = useState(false);
  const [expired, setExpired] = useState(false);
  const chartCuts = useMemo(() => compareChartCuts(display, snapshot, wholeLimit, expired), [display, snapshot, wholeLimit, expired]);
  const [message, setMessage] = useState<string>();
  const [download, setDownload] = useState<VerifiedDownload>();
  const [comparison, setComparison] = useState<SnapshotComparison>();
  const [lookupSelection, setLookupSelection] = useState<{ key: TableKey; result: SnapshotLookup }>();
  const lookup = lookupSelection?.result;
  const [keyComparison, setKeyComparison] = useState<PinnedKeyComparison>();
  const [lookupError, setLookupError] = useState<string>();
  const lookupRevision = useRef(0);
  const [matchKey, setMatchKey] = useState(false);
  const keyName = display && comparisonKey(display.columns);
  const mounted = useRef(true);
  const busy = useRef(false);
  const held = useRef<SnapshotPage | undefined>(undefined);
  const streamRequest = useRef<AbortController | undefined>(undefined);

  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
      streamRequest.current?.abort();
      if (held.current) void client.releaseSnapshot(held.current).catch(() => {});
    };
  }, [client]);

  function clearLookup() {
    lookupRevision.current += 1;
    setLookupSelection(undefined);
    setKeyComparison(undefined);
    setLookupError(undefined);
  }

  async function interact(action: "open" | "next" | "release" | "export" | "compare" | "lookup" | "compare-key", key?: TableKey) {
    if (busy.current || (action === "next" && !held.current?.next_cursor) ||
        ((action === "export" || action === "compare" || action === "lookup" || action === "compare-key") && !held.current) ||
        (action === "lookup" && !key) || (action === "compare-key" && (!lookupSelection || lookupSelection.result.truncated))) return;
    busy.current = true;
    setPending(true);
    setMessage(undefined);
    if (action !== "next" && action !== "compare" && action !== "lookup" && action !== "compare-key") setDownload(undefined);
    if (action === "open" || action === "release" || action === "compare") setComparison(undefined);
    if (action === "open" || action === "release") setMatchKey(false);
    if (action === "open" || action === "release" || action === "lookup") clearLookup();
    if (action === "compare-key") {
      setKeyComparison(undefined);
      setLookupError(undefined);
    }
    const revision = lookupRevision.current;
    try {
      if (action === "lookup" && key) {
        const controller = new AbortController();
        streamRequest.current = controller;
        const result = await client.snapshotLookup(held.current!, key, controller.signal);
        if (mounted.current && revision === lookupRevision.current) setLookupSelection({ key, result });
        return;
      }
      if (action === "compare-key" && lookupSelection) {
        const controller = new AbortController();
        streamRequest.current = controller;
        const result = await comparePinnedKey(client, held.current!, cut, lookupSelection.key,
          controller.signal, lookupSelection.result.rows);
        if (mounted.current && revision === lookupRevision.current) setKeyComparison(result);
        return;
      }
      if (action === "compare") {
        const controller = new AbortController();
        streamRequest.current = controller;
        const result = await comparePinnedSnapshot(client, held.current!, cut,
          () => mounted.current && window.confirm("Compare these results as plaintext in this tab?"),
          controller.signal, matchKey ? keyName : undefined);
        if (mounted.current) setComparison(result);
        return;
      }
      if (action === "export") {
        const page = held.current!;
        const controller = new AbortController();
        streamRequest.current = controller;
        const stream = await client.snapshotExportStream(page, controller.signal).catch((error: unknown) => {
          if (!(error instanceof ApiFailure) || error.code !== "PLAINTEXT_EXPORT_CONFIRMATION") throw error;
          if (!mounted.current || !window.confirm("Export these results as an unencrypted file?")) return undefined;
          return client.snapshotExportStream(page, controller.signal, true);
        });
        if (!stream) return;
        const result = await collectSnapshotExport(stream, page);
        if (mounted.current) setDownload({ ...result, name: `rowvane-results-${page.published_commit}-g${page.generation}.ndjson` });
        return;
      }
      if (action !== "next" && held.current) {
        try {
          await client.releaseSnapshot(held.current);
        } catch (error) {
          if (!(error instanceof ApiFailure && error.code === "SNAPSHOT_EXPIRED")) throw error;
        }
        held.current = undefined;
      }
      if (!mounted.current) return;
      if (action === "release") {
        setDisplay(undefined);
        setExpired(false);
        return;
      }
      const page = action === "next" && held.current
        ? await client.snapshotPage(held.current) : await client.openSnapshot(viewId, cut, 100);
      if (!mounted.current) {
        void client.releaseSnapshot(page).catch(() => {});
        return;
      }
      held.current = page;
      setDisplay(page);
      setExpired(false);
    } catch (error) {
      if (!mounted.current) return;
      const leaseExpired = error instanceof ApiFailure && (error.code === "PINNED_SNAPSHOT_EXPIRED" ||
          (action !== "compare" && action !== "compare-key" && error.code === "SNAPSHOT_EXPIRED"));
      if (leaseExpired) {
        held.current = undefined;
        setExpired(true);
        clearLookup();
      } else if (!held.current && display) {
        setExpired(true);
      }
      if ((action === "lookup" || action === "compare-key") && !leaseExpired) {
        if (revision === lookupRevision.current) {
          const code = error instanceof ApiFailure ? error.code : undefined;
          switch (code) {
            case "RESPONSE_LIMIT": setLookupError("A matching row or its schema exceeds the lookup byte limit."); break;
            case "COMPARE_KEY_LIMIT": setLookupError("Both sets of matching rows must fit within the lookup limit to compare this key."); break;
            case "SNAPSHOT_EXPIRED": setLookupError("The temporary current snapshot expired. Compare this key again."); break;
            default: setLookupError(errorText(error));
          }
        }
        return;
      }
      if (action === "export" && !(error instanceof ApiFailure && error.code.startsWith("EXPORT_"))) {
        setMessage(`Export incomplete. ${errorText(error)}`);
      } else {
        setMessage(error instanceof ApiFailure && error.code === "RESPONSE_LIMIT" ? "A result row or its schema exceeds the page byte limit." : errorText(error));
      }
    } finally {
      streamRequest.current = undefined;
      busy.current = false;
      if (mounted.current) setPending(false);
    }
  }

  const caption = display && (display.rows.length === 0 ? "0 distinct result rows" :
    `Rows ${BigInt(display.offset) + 1n}–${BigInt(display.offset) + BigInt(display.rows.length)} of ${display.total_rows} distinct rows · Total multiplicity ${display.total_multiplicity}`);
  const shown = display ?? snapshot;
  return <>
    {(paging || wholeLimit) && <section className="panel snapshot-tools" aria-label="Snapshot paging">
      <h2>Snapshot tools</h2>
      {wholeLimit && <p>This result exceeds the whole snapshot limit.</p>}
      {wholeLimit && snapshot && !display && <p>Last complete result at commit {snapshot.published_commit}, generation {snapshot.generation}.</p>}
      {paging && <div className="editor-actions">
        <button type="button" aria-disabled={pending} onClick={() => { void interact("open"); }}>
          {display ? "Open fresh snapshot" : "Open paged snapshot"}
        </button>
        {display && <>
          <button type="button" aria-disabled={pending || expired || !display.next_cursor}
            onClick={() => { void interact("next"); }}>Next page</button>
          {exporting && <button type="button" aria-disabled={pending || expired}
            onClick={() => { void interact("export"); }}>Prepare export</button>}
          {exporting && <button type="button" aria-disabled={pending || expired}
            onClick={() => { void interact("compare"); }}>Compare with current</button>}
          <button type="button" aria-disabled={pending} onClick={() => { void interact("release"); }}>Close snapshot</button>
        </>}
      </div>}
      {exporting && display && keyName !== undefined && <label>
        <input type="checkbox" checked={matchKey} disabled={pending || expired} onChange={(event) => {
          if (busy.current || expired) return;
          setMatchKey(event.currentTarget.checked);
          setComparison(undefined);
          setMessage(undefined);
        }} /> Match rows by {keyName}
      </label>}
      {display && <p role="status">{expired ? "Last complete page" : "Pinned snapshot"} at commit {display.published_commit}, generation {display.generation}.</p>}
      {message && <p role="alert">{message}</p>}
      {download && <ExportDownloads key={download.name} download={download} />}
      {lookupAvailable && display && !expired && (display.columns[0]?.data_type === "int64" || display.columns[0]?.data_type === "text") &&
        <details key={display.handle}>
          <summary>Find rows in pinned snapshot</summary>
          <p>Match the first output column, {display.columns[0].name}. Up to 20 distinct rows are returned at this pinned commit.</p>
          <ExactKeyForm type={display.columns[0].data_type} label={`Exact ${display.columns[0].name} value`} action="Find matching rows" pending={pending}
            onEdit={clearLookup} onKey={(key) => { void interact("lookup", key); }} />
          {lookupError && <p role="alert">{lookupError}</p>}
          {lookup && <>
            <p role="status">{lookup.rows.length ? `Found ${lookup.rows.length} distinct matching ${lookup.rows.length === 1 ? "row" : "rows"}${lookup.truncated ? " (more match)" : ""}.` : "No matching rows."}</p>
            {lookup.rows.length > 0 && <div className="table-scroll" tabIndex={0} role="region" aria-label="Pinned result lookup matches">
              <table>
                <caption>Rows matched at commit {lookup.published_commit}, generation {lookup.generation}</caption>
                <thead><tr>{lookup.columns.map((column, index) => <th key={index} scope="col">{column.name}<span>{column.data_type}</span></th>)}
                  <th scope="col">Multiplicity</th></tr></thead>
                <tbody>{lookup.rows.map((row, index) => <tr key={index}>
                  {row.values.map((cell, cellIndex) => <td key={cellIndex}><CellValue cell={cell} /></td>)}
                  <td className="numeric">{row.multiplicity}</td>
                </tr>)}</tbody>
              </table>
            </div>}
            <div className="editor-actions">
              <button type="button" disabled={pending || lookup.truncated} onClick={() => { void interact("compare-key"); }}>
                Compare this key with current
              </button>
              <button type="button" onClick={clearLookup}>Clear matches</button>
            </div>
            {lookup.truncated && <p>Both sets of matching rows must be complete to compare this key.</p>}
            {keyComparison && <PinnedKeyComparisonView comparison={keyComparison} />}
          </>}
        </details>}
    </section>}
    <WorkspaceChart key={`${cut.instance_id}:${cut.run_id}:${viewId}:${shown?.generation ?? ""}`}
      selection={chartResult(snapshot, display, wholeLimit)} expired={expired} pin={display?.handle} cuts={chartCuts} />
    {display ? <ResultTable snapshot={display} caption={caption} /> : snapshot && <ResultTable snapshot={snapshot}
      sort={sort} onSort={(column) => {
        if (sort?.column === column && sort.direction === "descending") {
          setSorting(undefined);
        } else {
          setSorting({ column, generation: snapshot.generation,
            direction: sort?.column === column ? "descending" : "ascending" });
        }
      }} />}
    {comparison && <ResultComparison comparison={comparison} />}
  </>;
}

function PinnedKeyComparisonView({ comparison }: { comparison: PinnedKeyComparison }) {
  const added = comparison.rows.filter((row) => row.before === "0").length;
  const removed = comparison.rows.filter((row) => row.after === "0").length;
  return <section aria-label="Changes for selected key">
    <h3>Changes for selected key</h3>
    <p>Exact {comparison.columns[0]!.name} value <CellValue cell={comparison.key} /></p>
    <p className="result-meta" role="status">
      Pinned commit {comparison.beforeCommit} · Current commit {comparison.afterCommit} · Generation {comparison.generation}
    </p>
    {comparison.rows.length ? <>
      <p>{added} added · {removed} removed · {comparison.rows.length - added - removed} multiplicity changes</p>
      <div className="table-scroll" tabIndex={0} role="region" aria-label="Changed matching rows">
        <table>
          <thead><tr>
            {comparison.columns.map((column, index) => <th key={index} scope="col">{column.name}<span>{column.data_type}</span></th>)}
            <th scope="col">Change</th><th scope="col">Before multiplicity</th><th scope="col">Current multiplicity</th>
          </tr></thead>
          <tbody>{comparison.rows.map((row, index) => <tr key={index}>
            {row.values.map((cell, column) => <td key={column}><CellValue cell={cell} /></td>)}
            <td>{row.before === "0" ? "Added" : row.after === "0" ? "Removed" : "Multiplicity changed"}</td>
            <td className="numeric">{row.before}</td><td className="numeric">{row.after}</td>
          </tr>)}</tbody>
        </table>
      </div>
    </> : <p>No matching row changes at these commits.</p>}
  </section>;
}

type VerifiedDownload = Awaited<ReturnType<typeof collectSnapshotExport>> & { name: string };

function ExportDownloads({ download }: { download: VerifiedDownload }) {
  const [links, setLinks] = useState<{ data: string; manifest: string }>();
  const [csv, setCsv] = useState<{ href?: string; pending?: boolean; error?: string; takeFocus?: boolean }>({});
  const csvRequest = useRef<AbortController | undefined>(undefined);
  const csvUrl = useRef<string | undefined>(undefined);
  const csvButton = useRef<HTMLButtonElement>(null);
  const csvDownload = useRef<HTMLAnchorElement>(null);
  useEffect(() => {
    const data = URL.createObjectURL(download.data);
    const manifest = URL.createObjectURL(new Blob(
      [JSON.stringify(download.manifest, null, 2) + "\n"], { type: "application/json" },
    ));
    setLinks({ data, manifest });
    return () => {
      csvRequest.current?.abort();
      csvRequest.current = undefined;
      if (csvUrl.current) URL.revokeObjectURL(csvUrl.current);
      csvUrl.current = undefined;
      URL.revokeObjectURL(data);
      URL.revokeObjectURL(manifest);
    };
  }, [download]);
  useEffect(() => {
    if (csv.href && csv.takeFocus && document.activeElement === document.body) csvDownload.current?.focus();
  }, [csv.href, csv.takeFocus]);

  async function prepareCsv() {
    if (csvRequest.current || csvUrl.current) return;
    const request = new AbortController();
    csvRequest.current = request;
    setCsv({ pending: true });
    try {
      const blob = await createSnapshotCsv(download, request.signal);
      if (!request.signal.aborted) {
        csvUrl.current = URL.createObjectURL(blob);
        setCsv({ href: csvUrl.current, takeFocus: document.activeElement === csvButton.current });
      }
    } catch (error) {
      if (!request.signal.aborted) setCsv({ error: error instanceof ApiFailure && error.code === "CSV_LIMIT"
        ? "CSV exceeds the browser download limit." : "Could not prepare CSV from this export." });
    } finally {
      if (csvRequest.current === request) csvRequest.current = undefined;
    }
  }

  return links && <>
    <div className="editor-actions">
      <a href={links.data} download={download.name}>Download result rows</a>
      <a href={links.manifest} download={`${download.name}.manifest.json`}>Download completion manifest</a>
      {csv.href ? <a ref={csvDownload} href={csv.href} download={download.name.replace(/\.ndjson$/, ".csv")}>Download CSV</a>
        : <button ref={csvButton} type="button" aria-disabled={csv.pending} onClick={() => { void prepareCsv(); }}>
          {csv.pending ? "Preparing CSV…" : "Prepare CSV"}
        </button>}
    </div>
    {csv.error && <p role="alert">{csv.error}</p>}
    <SnapshotExtremes verified={download} />
    <SnapshotTimeSeries verified={download} />
  </>;
}

type ResultSort = { column: number; direction: "ascending" | "descending" };

function ResultTable({ snapshot, caption, sort, onSort }: {
  snapshot: MaterializedResult; caption?: string; sort?: ResultSort; onSort?: (column: number) => void;
}) {
  const rows = useMemo(() => {
    if (!sort) return snapshot.rows;
    const encoder = new TextEncoder();
    const factor = sort.direction === "ascending" ? 1 : -1;
    const useMultiplicity = sort.column === snapshot.columns.length;
    return snapshot.rows.map((row) => ({
      row, key: useMultiplicity ? BigInt(row.multiplicity) : cellSortKey(row.values[sort.column]!, encoder),
    })).sort((a, b) => factor * compareCellKeys(a.key, b.key)).map(({ row }) => row);
  }, [snapshot.rows, snapshot.columns.length, sort]);

  function heading(name: string, index: number, type?: string) {
    const direction = sort?.column === index ? sort.direction : undefined;
    return <th key={index} scope="col" aria-sort={direction}>
      {onSort ? <button type="button" className="result-sort"
        aria-label={index === snapshot.columns.length ? "Sort by row multiplicity" : undefined}
        onClick={() => onSort(index)}>
        {name}<span aria-hidden="true">{direction === "ascending" ? "▲" : direction === "descending" ? "▼" : "↕"}</span>
      </button> : name}
      {type && <span>{type}</span>}
    </th>;
  }

  return (
    <section className="panel result">
      <h2>Materialized result</h2>
      <p className="result-meta">
        Commit <span className="numeric">{snapshot.published_commit}</span> · Generation <span className="numeric">{snapshot.generation}</span>
      </p>
      <p className="result-meta result-instance">
        Engine instance <span className="numeric">{snapshot.instance_id}</span>
      </p>
      <div className="table-scroll" tabIndex={0} role="region" aria-label="Materialized result table">
        <table>
          <caption>{caption ?? `${rows.length} distinct result ${rows.length === 1 ? "row" : "rows"}`}
            {onSort && <span className="visually-hidden">. Use a column button to cycle through ascending,
              descending and original order.</span>}
          </caption>
          <thead><tr>
            {snapshot.columns.map((column, index) => heading(column.name, index, column.data_type))}
            {heading("Multiplicity", snapshot.columns.length)}
          </tr></thead>
          <tbody>
            {rows.map((row, index) => (
              <tr key={index}>
                {row.values.map((cell, column) => <td key={column}><CellValue cell={cell} /></td>)}
                <td className="numeric">{row.multiplicity}</td>
              </tr>
            ))}
            {rows.length === 0 && <tr><td colSpan={snapshot.columns.length + 1}>No rows.</td></tr>}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function ResultComparison({ comparison }: { comparison: SnapshotComparison }) {
  return <section className="panel result">
    <h2>Result changes</h2>
    <p className="result-meta" role="status">
      Pinned commit {comparison.beforeCommit} · Current commit {comparison.afterCommit} · Generation {comparison.generation}
    </p>
    {comparison.primaryKey !== undefined ? <KeyedComparisonResult comparison={comparison} /> : <>
      <ComparisonDownload comparison={comparison} />
      {comparison.rows.length ? <div className="table-scroll" tabIndex={0} role="region" aria-label="Changed result rows">
        <table>
          <caption>{comparison.rows.length} changed result {comparison.rows.length === 1 ? "row" : "rows"}</caption>
          <thead><tr>
            {comparison.columns.map((column, index) => <th key={index} scope="col">{column.name}<span>{column.data_type}</span></th>)}
            <th scope="col">Change</th>
            <th scope="col">Before multiplicity</th>
            <th scope="col">Current multiplicity</th>
          </tr></thead>
          <tbody>{comparison.rows.map((row, index) => <tr key={index}>
            {row.values.map((cell, column) => <td key={column}><CellValue cell={cell} /></td>)}
            <td>{row.before === "0" ? "Added" : row.after === "0" ? "Removed" : "Multiplicity changed"}</td>
            <td className="numeric">{row.before}</td>
            <td className="numeric">{row.after}</td>
          </tr>)}</tbody>
        </table>
      </div> : <p>No result changes at these commits.</p>}
    </>}
  </section>;
}

const comparisonChangeOptions = [
  ["all", "All changes"], ["added", "Added"], ["removed", "Removed"], ["updated", "Updated"],
] as const;

function KeyedComparisonResult({ comparison }: {
  comparison: Extract<ComparisonRows, { primaryKey: string }> & SnapshotComparison;
}) {
  const [change, setChange] = useState<(typeof comparisonChangeOptions)[number][0]>("all");
  const filter = change === "all" ? undefined : change;
  const rows = filter ? comparison.rows.filter((row) => row.op === filter) : comparison.rows;
  const columns = comparison.columns.slice(1);
  const labels = { added: "Added", removed: "Removed", updated: "Updated" };
  const totals = { added: 0, removed: 0, updated: 0 };
  for (const row of comparison.rows) totals[row.op]++;
  return <>
    <p className="result-meta">{totals.added} added · {totals.removed} removed · {totals.updated} updated</p>
    {comparison.rows.length > 0 && <div className="editor-actions">
      <label htmlFor="result-change-filter">Show changes</label>
      <select id="result-change-filter" value={change} onChange={(event) => {
        const value = event.currentTarget.value;
        setChange(comparisonChangeOptions.find(([option]) => option === value)?.[0] ?? "all");
      }}>
        {comparisonChangeOptions.map(([value, title]) => <option key={value} value={value}>{title}</option>)}
      </select>
    </div>}
    <ComparisonDownload key={change} comparison={{ ...comparison, rows }} change={filter} />
    {rows.length ? <div className="table-scroll" tabIndex={0} role="region" aria-label="Changed result rows">
      <table>
        <caption>Showing {rows.length} of {comparison.rows.length} changed result rows</caption>
        <thead><tr>
          <th scope="col">{comparison.primaryKey}<span>{comparison.columns[0]!.data_type}</span></th>
          <th scope="col">Change</th>
          {columns.map((column) => <th key={`before.${column.name}`} scope="col">Before {column.name}<span>{column.data_type}</span></th>)}
          {columns.map((column) => <th key={`after.${column.name}`} scope="col">Current {column.name}<span>{column.data_type}</span></th>)}
        </tr></thead>
        <tbody>{rows.map((row, index) => <tr key={index}>
          <th scope="row"><CellValue cell={row.key} /></th>
          <td>{labels[row.op]}</td>
          {[row.before, row.after].flatMap((side, sideIndex) => columns.map((column, columnIndex) =>
            <td key={`${sideIndex}.${column.name}`}>{side ? <CellValue cell={side[columnIndex + 1]!} /> : "—"}</td>))}
        </tr>)}</tbody>
      </table>
    </div> : <p role="status">{filter ? `No ${filter} rows at these commits.` : "No result changes at these commits."}</p>}
  </>;
}

function ComparisonDownload({ comparison, change }: { comparison: SnapshotComparison; change?: KeyedChange["op"] }) {
  const [href, setHref] = useState<string>();
  const [error, setError] = useState<string>();
  const url = useRef<string | undefined>(undefined);
  const prepare = useRef<HTMLButtonElement>(null);
  const link = useRef<HTMLAnchorElement>(null);
  const takeFocus = useRef(false);

  useEffect(() => () => { if (url.current) URL.revokeObjectURL(url.current); }, []);
  useEffect(() => {
    if (href && takeFocus.current && document.activeElement === document.body) link.current?.focus();
  }, [href]);

  function prepareCsv() {
    if (url.current) return;
    if (comparison.requiresPlaintextDownloadConsent &&
        !window.confirm("Download this comparison as an unencrypted CSV file?")) return;
    setError(undefined);
    try {
      takeFocus.current = document.activeElement === prepare.current;
      url.current = URL.createObjectURL(createComparisonCsv(comparison));
      setHref(url.current);
    } catch (error) {
      setError(error instanceof ApiFailure && error.code === "CSV_LIMIT"
        ? "CSV exceeds the browser download limit." : "Could not prepare the comparison CSV.");
    }
  }

  return <>
    <div className="editor-actions">
      {href ? <a ref={link} href={href}
        download={`rowvane-comparison-${comparison.beforeCommit}-${comparison.afterCommit}-g${comparison.generation}${change ? `-${change}` : ""}.csv`}>
        Download comparison CSV
      </a> : <button ref={prepare} type="button" onClick={prepareCsv}>Prepare comparison CSV</button>}
    </div>
    {error && <p role="alert">{error}</p>}
  </>;
}

const root = document.getElementById("root");
if (root) createRoot(root).render(<App />);
