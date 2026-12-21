import { useEffect, useRef, useState } from "react";
import type { ReactNode } from "react";
import { BrowserWriter } from "./browser-writer.ts";
import { ApiFailure, catalogTables, catalogViews } from "./client.ts";
import type { Catalog, CatalogView, Cut, LocalClient, Status } from "./client.ts";
import type { CsvDraftOffer } from "./csv-import-review.ts";
import { MutationComposer } from "./mutation-composer.tsx";
import { PreparedTransactionFile } from "./prepared-transaction-file.tsx";
import { QueryEditor } from "./query-editor.tsx";
import type { ViewOperationSession } from "./query-editor.tsx";
import { matchesRevenueSample, revenueSample } from "./sample.ts";
import { TableEditor } from "./table-editor.tsx";
import type { TableCreationSession } from "./table-editor.tsx";
import { ColumnEditor } from "./column-editor.tsx";
import type { ColumnMigrationSession } from "./column-editor.tsx";
import type { SourceWriteAccess } from "./source-watermark.tsx";

const writerMessages: Record<string, string> = {
  WRITER_IN_ANOTHER_TAB: "Another tab holds this writer. This tab can still inspect the engine.",
  WRITER_LOCK_UNAVAILABLE: "This browser cannot acquire an exclusive writer lock.",
  WRITER_STORAGE_UNAVAILABLE: "This browser could not save the producer metadata.",
  WRITER_METADATA_INVALID: "The stored producer metadata needs manual reconciliation.",
  STALE_PREVIEW: "The published commit changed. Refresh and review the batch again.",
  SCHEMA_VERSION_STALE: "The table schema changed. Review the preview against the current columns.",
  REQUEST_FILE_CHECK_REQUIRED: "Check the transaction file before submitting it.",
  REQUEST_FILE_MISMATCH: "The transaction fingerprint changed. Check the file again.",
  PENDING_FILE_MISMATCH: "That file does not match the pending batch. Choose the original request file.",
  WRITER_AUTHORITY_CHANGED: "Prepared transaction files require the original workspace write authority.",
  UNAUTHORIZED: "The local session expired. Reconnect using the current capability.",
  UNAVAILABLE: "The local engine is unavailable.",
  BODY_LIMIT: "The gateway request exceeds its size limit.",
  CONFLICT: "The engine refused this batch because the published state changed.",
  VIEW_BUILDING: "A view operation has paused writes. Try again when it finishes.",
  GATEWAY_HISTORY_CHANGED: "This client no longer matches the gateway’s retained history. Reconcile before writing.",
  CLIENT_SLOT_VACANT: "This client has been retired. Use Manage client slots to inspect or activate its next generation.",
  CLIENT_GENERATION_STALE: "The client generation changed. Use Manage client slots to inspect the current generation.",
  CLIENT_RECEIPT_CHANGED: "The client received newer work. Refresh client slots before retiring it.",
  GATEWAY_RECOVERY_REQUIRED: "Open the saved gateway client to inspect its pending work.",
  REAPPLICATION_MISMATCH: "The current batch must match the reviewed request.",
  REAPPLICATION_CONFLICT: "This reviewed request already has a new submission.",
  REAPPLICATION_UNAVAILABLE: "This review is no longer available. Check the current review list.",
  WRITE_EPOCH_REQUIRED: "Reconnect to the current workspace before submitting.",
  GATEWAY_FAULTED: "The gateway needs recovery before it can deliver more submissions.",
  GATEWAY_RECEIPT_UNAVAILABLE: "The gateway does not retain a committed receipt for this delivery.",
  OUTCOME_UNKNOWN: "The submission outcome is unknown. Check the gateway before sending another batch.",
};

export function writerMessage(error: unknown) {
  if (error instanceof ApiFailure) {
    return writerMessages[error.code] ?? error.code.replaceAll("_", " ").toLowerCase() + ".";
  }
  return "The engine request was interrupted.";
}

export type WorkspaceWriteProps = {
  client: LocalClient;
  session: Cut;
  status: Status;
  catalog?: Catalog;
  cut: Cut;
  observedCut: Cut;
  selected?: CatalogView;
  onChanged: (viewId?: string) => void;
  onTableCreated: (commit: string) => void;
  tableCreation: TableCreationSession;
  onColumnMigrated: (cut: Cut) => Promise<boolean>;
  columnMigration: ColumnMigrationSession;
  onViewChanged: (cut: Cut, viewId: string, signal: AbortSignal) => Promise<boolean>;
  viewOperation: ViewOperationSession;
  csvDraftOffer?: CsvDraftOffer;
  clearCsvDraft: (offer?: CsvDraftOffer) => void;
  hidden?: boolean;
  sourceControlPending?: boolean;
  sourceActions?: (access: SourceWriteAccess) => ReactNode;
};

export function WorkspaceWrites({
  client, session, status, catalog, cut, observedCut, selected, onChanged, onTableCreated, tableCreation, onColumnMigrated, columnMigration, onViewChanged, viewOperation,
  csvDraftOffer, clearCsvDraft, hidden, sourceControlPending, sourceActions,
}: WorkspaceWriteProps) {
  const [view, setView] = useState<{ writer: BrowserWriter | null; busy: string; error: string }>({
    writer: null, busy: "", error: "",
  });
  const [registering, setRegistering] = useState(false);
  const [fileBusy, setFileBusy] = useState(false);
  const catalogPending = viewOperation.pending !== null || sourceControlPending;
  const writerRef = useRef<BrowserWriter | null>(null);
  const attachedClient = useRef<LocalClient | null>(null);
  const active = useRef(false);
  const alive = useRef(false);
  const supported = status.capabilities.includes("request_fingerprint") && status.capabilities.includes("durable_receipts");

  async function enable(create: boolean) {
    if (!supported || active.current) return;
    attachedClient.current = client;
    active.current = true;
    setView({ writer: writerRef.current, busy: "Checking writer", error: "" });
    let failure = "";
    try {
      await writerRef.current?.close();
      writerRef.current = null;
      const candidate = await BrowserWriter.open(client, session, window.localStorage, navigator.locks, create);
      if (alive.current) {
        writerRef.current = candidate;
        if (create && candidate?.metadata.registered) onChanged();
      } else {
        await candidate?.close();
      }
    } catch (error) {
      failure = writerMessage(error);
    } finally {
      if (alive.current) setView({ writer: writerRef.current, busy: "", error: failure });
      active.current = false;
    }
  }

  useEffect(() => {
    alive.current = true;
    return () => {
      alive.current = false;
      void writerRef.current?.close();
    };
  }, []);

  useEffect(() => {
    if (!supported || attachedClient.current === client) return;
    if (active.current || registering) {
      writerRef.current?.stopWaiting();
      return;
    }
    attachedClient.current = client;
    if (writerRef.current) {
      void action("Checking writer", (writer) => writer.reconnect(client, session), true);
    } else {
      void enable(false);
    }
  }, [client, supported, view.busy, registering, fileBusy]);

  async function action(label: string, perform: (writer: BrowserWriter) => Promise<unknown>, allowPendingView = false) {
    const writer = writerRef.current;
    if (!writer || active.current || registering || (catalogPending && !allowPendingView)) return;
    active.current = true;
    setView({ writer, busy: label, error: "" });
    const oldReceipt = writer.receipt?.commit;
    let failure = "";
    try {
      await perform(writer);
      if (writer.state === "committed" && writer.receipt?.commit !== oldReceipt && alive.current) {
        onChanged();
      }
    } catch (error) {
      if (error instanceof ApiFailure && error.code === "SCHEMA_VERSION_STALE" && alive.current) onChanged();
      failure = writerMessage(error);
    } finally {
      if (alive.current) setView({ writer, busy: "", error: failure });
      active.current = false;
    }
  }

  async function readPrepared<T>(read: (writer: BrowserWriter) => Promise<T>) {
    const writer = writerRef.current;
    if (!writer || active.current || registering || attachedClient.current !== client) throw new ApiFailure("WRITER_NOT_READY");
    active.current = true;
    setFileBusy(true);
    const previous = writer.receipt?.commit;
    try {
      return await read(writer);
    } finally {
      active.current = false;
      if (alive.current) {
        setFileBusy(false);
        if (writer.receipt && writer.receipt.commit !== previous) onChanged();
      }
    }
  }

  const { writer, busy, error } = view;
  const tables = catalogTables(catalog);
  const reports = status.capabilities.includes("transaction_report_impact") &&
    catalog?.instance_id === observedCut.instance_id && catalog.run_id === observedCut.run_id ? catalogViews(catalog) : [];
  const sample = matchesRevenueSample(tables);
  const sampleViewRegistered = catalogViews(catalog).some((entry) =>
    entry.view_id === revenueSample.view.view_id && entry.name === revenueSample.view.name && entry.sql === revenueSample.view.sql);
  const ready = supported && attachedClient.current === client && status.lifecycle === "ready" &&
    (writer?.state === "ready" || writer?.state === "committed");
  const pending = writer?.metadata.pending;
  const columnBusy = !!columnMigration.pending || columnMigration.active;
  const needsSetup = !writer || writer.state === "registration_required";
  const otherWork = !!busy || registering || fileBusy;
  function authorizeRegistration() {
    const writer = writerRef.current;
    if (!writer || !ready) throw new ApiFailure("WRITER_NOT_READY");
    return writer.authorizeCatalogWrite();
  }

  return (
    <><div hidden={hidden}>
      <section className="panel editor writer-panel">
        <h2>Browser writer</h2>
        {status.usage && status.limits && <p>{status.usage.registered_producers} of {status.limits.producer_slots} producer slots in use.</p>}
        {!supported ? <p>Local writes require a daemon with durable receipts and request fingerprints.</p> : (
          <>
            {needsSetup && <button type="button" disabled={otherWork || status.lifecycle !== "ready"}
              onClick={() => void enable(true)}>Enable writes in this tab</button>}
            {writer && <>
              <p className="result-instance">Producer <span className="numeric">{writer.metadata.producer_id}</span></p>
              <p>Confirmed sequence <span className="numeric">{writer.metadata.high_water_sequence}</span>.</p>
            </>}
            {busy && <p role="status">{busy}…</p>}
            {writer && (busy === "Submitting batch" || busy === "Retrying exact batch") && (
              <div className="editor-actions">
                <button type="button" onClick={() => writer.stopWaiting()}>Stop waiting</button>
                <p>The engine may finish an accepted write.</p>
              </div>
            )}
            {pending && <div className="pending">
              <p role="status">{pending.definitively_rejected
                ? `The engine refused sequence ${pending.sequence}. Confirm the producer status before continuing.`
                : `Outcome unknown for sequence ${pending.sequence}. Check the producer status before sending any other batch.`}</p>
              <p>Closing this tab can lose the payload needed for an exact retry.</p>
              <div className="editor-actions">
                <button type="button" disabled={otherWork} onClick={() => void action("Checking outcome", (writer) => writer.inspect())}>Check outcome</button>
                {writer?.canRetry && <button type="button" disabled={otherWork}
                  onClick={() => void action("Retrying exact batch", (writer) => writer.retry())}>Retry exact batch</button>}
              </div>
            </div>}
            {writer?.state === "history_regressed" && <p role="alert" className="error">Engine history is behind this producer’s recorded cut. Writes require reconciliation.</p>}
            {writer?.state === "producer_changed" && <p role="alert" className="error">This producer no longer matches the local metadata. Writes require reconciliation.</p>}
            {writer?.state === "digest_conflict" && <p role="alert" className="error">The engine reports a different request at this sequence.</p>}
            {writer?.state === "receipt_unavailable" && <p role="alert" className="error">The retained history cannot prove the pending outcome.</p>}
            {writer?.state === "engine_unavailable" && <p>The engine is accepting reads only.</p>}
            {writer?.state === "storage_unavailable" && <p role="alert" className="error">The browser cannot verify saved writer metadata. The workspace remains available for reads.</p>}
            {writer?.receipt && <p role="status">Last confirmed write committed at {writer.receipt.commit} and changed {writer.receipt.changed_key_count} source keys.</p>}
            {error && <p role="alert" className="error">{error}</p>}
          </>
        )}
      </section>
      <TableEditor client={client} cut={cut} authority={status.authority_epoch}
        canWrite={ready && !pending && !catalogPending && !columnBusy} busy={otherWork}
        authorize={authorizeRegistration} onWriting={setRegistering} onCreated={onTableCreated} session={tableCreation} />
      {(status.capabilities.includes("additive_schema_migration") || columnMigration.pending) &&
        <ColumnEditor client={client} cut={observedCut} authority={status.authority_epoch}
          tables={catalog?.run_id === cut.run_id && catalog.instance_id === cut.instance_id ? tables : []}
          canWrite={ready && !pending && !catalogPending && !tableCreation.pending && status.capabilities.includes("additive_schema_migration")}
          canCheck={status.lifecycle === "ready" && status.capabilities.includes("schema_migration_check")}
          busy={otherWork} authorize={authorizeRegistration} onWriting={setRegistering}
          onChanged={onColumnMigrated} session={columnMigration} />}
      <QueryEditor client={client} cut={cut}
        csvDraftOffer={csvDraftOffer} csvDraftScope={observedCut} onCsvDraftHandled={clearCsvDraft}
        tables={catalog?.run_id === cut.run_id && catalog.instance_id === cut.instance_id ? tables : []}
        sample={sample} canWrite={ready && !pending && !columnBusy && !sourceControlPending}
        previewRows={!hidden && status.capabilities.includes("query_preview")}
        encrypted={status.capabilities.includes("encrypted_storage")}
        otherWrite={!!busy || fileBusy} registering={registering} onRegistering={setRegistering}
        lifecycle={status.capabilities.includes("view_lifecycle")} leftJoin={status.capabilities.includes("left_join")}
        countedAggregates={status.capabilities.includes("counted_aggregates")}
        fixedDecimal={status.capabilities.includes("fixed_decimal")}
        joinFanoutCut={status.capabilities.includes("relationship_fanout") ? observedCut : undefined}
        tumblingWindows={status.capabilities.includes("tumbling_windows")}
        rollingWindows={status.capabilities.includes("rolling_windows") && status.capabilities.includes("source_clock_details")}
        windowSourceCut={status.capabilities.includes("source_inventory") ? catalog : undefined}
        selected={selected} viewOperation={viewOperation} onViewChanged={onViewChanged}
        authorizeRegistration={authorizeRegistration}
        onRegistered={onChanged} />
      <MutationComposer tables={tables} reports={reports} commit={cut.published_commit} sample={sample} sampleViewRegistered={sampleViewRegistered}
        sequence={writer && ready ? (BigInt(writer.metadata.high_water_sequence) + 1n).toString() : undefined}
        confirmedSequence={writer?.metadata.high_water_sequence}
        canSubmit={ready && !pending && !catalogPending && !columnBusy} busy={otherWork || !!pending || !!catalogPending || columnBusy}
        checkScope={writer && ready && status.capabilities.includes("transaction_check")
          ? { client, cut: observedCut, producer: writer.metadata.producer_id, authority: status.authority_epoch,
            encrypted: status.capabilities.includes("encrypted_storage"), reportRows: status.capabilities.includes("transaction_report_rows") } : undefined}
        submit={(batch, expected, versions) =>
          action("Submitting batch", (writer) => writer.submit(batch, expected, versions))} />
      {status.authority_epoch === undefined && status.capabilities.includes("transaction_check") && <PreparedTransactionFile
        client={client} cut={observedCut} authority={status.authority_epoch} writer={writer} reports={reports}
        ready={ready && !pending && !catalogPending && !columnBusy}
        busy={!!busy || registering}
        canAttach={attachedClient.current === client && status.lifecycle === "ready" && !!pending &&
          writer?.state === "pending_unconfirmed" && !writer.canRetry && !catalogPending && !columnBusy}
        review={(contents, signal, report) => readPrepared((writer) => writer.checkRequestFile(contents, signal, report))}
        attach={(contents, signal) => readPrepared((writer) => writer.attachPendingFile(contents, signal))}
        submit={(proof, scope) => action("Submitting batch", (writer) => writer.submitCheckedFile(proof, scope))} />}
      </div>
      {sourceActions?.({
        ready: ready && !pending && !viewOperation.pending && !tableCreation.pending && !columnBusy,
        busy: otherWork, authorize: authorizeRegistration, onWriting: setRegistering,
      })}
    </>
  );
}
