import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { ApiFailure, catalogTables, catalogViews } from "./client.ts";
import type { GatewayClientSlot, GatewayClientStatus, GatewayDelivery, LocalClient, ReviewedReapplication, Status, TransactionBatch } from "./client.ts";
import { GatewayWriter, hasGatewayHistory } from "./gateway-writer.ts";
import type { GatewayChoice } from "./gateway-writer.ts";
import { MutationComposer } from "./mutation-composer.tsx";
import { GatewayPreparedTransactionFile } from "./gateway-prepared-transaction-file.tsx";
import { downloadJson } from "./download-json.ts";
import { QueryEditor } from "./query-editor.tsx";
import { ReviewOutcomes } from "./review-outcomes.tsx";
import { ReviewedRequestFile } from "./reviewed-request-file.tsx";
import { matchesRevenueSample, revenueSample } from "./sample.ts";
import { TableEditor } from "./table-editor.tsx";
import { ColumnEditor } from "./column-editor.tsx";
import { writerMessage } from "./workspace-writes.tsx";
import type { WorkspaceWriteProps } from "./workspace-writes.tsx";

function description(delivery: GatewayDelivery | undefined, pending: string | undefined): string | undefined {
  switch (delivery?.state) {
    case "accepted": return `Gateway accepted submission ${delivery.sequence}. Awaiting the engine receipt.`;
    case "assigned": return `Submission ${delivery.sequence} is assigned to the engine. Awaiting its receipt.`;
    case "engine_committed":
    case "acknowledged":
      if (delivery.receipt?.outcome === "committed") return `Submission ${delivery.sequence} committed at ${delivery.receipt.commit}.`;
      return `The engine rejected submission ${delivery.sequence}.`;
    case "engine_rejected": {
      const reason = delivery.receipt?.outcome === "rejected" ? writerMessage(new ApiFailure(delivery.receipt.code)) : "";
      return `The engine rejected submission ${delivery.sequence}. ${reason} Acknowledge the result before sending another.`;
    }
    case "not_accepted_fenced": return `Submission ${delivery.sequence} was fenced before acceptance.`;
    case "not_found_at_read": return `The gateway had no record of submission ${delivery.sequence} when checked. It could still arrive.`;
    default: return pending ? `The outcome of submission ${pending} is unknown.` : undefined;
  }
}

export function GuardedGatewayWorkspace({ client, status }: { client: LocalClient; status: Status }) {
  const [slots, setSlots] = useState<GatewayClientSlot[]>();
  const [error, setError] = useState("");
  useEffect(() => {
    const pending = new AbortController();
    void client.gatewaySlots(status, pending.signal).then((observed) => {
      if (!pending.signal.aborted) setSlots(observed);
    }).catch((problem: unknown) => {
      if (!pending.signal.aborted) setError(writerMessage(problem));
    });
    return () => pending.abort();
  }, [client, status]);

  return <section className="panel">
    <h2>Gateway clients</h2>
    <p>Delivery is paused for reconciliation.</p>
    {error && <p role="alert" className="error">{error}</p>}
    {slots?.length === 0 && <p>No client slots have been registered.</p>}
    {!!slots?.length && <ul>{slots.map((slot) => <li key={slot.slot}>
      <p>{slot.label} · Slot {slot.slot} · Generation {slot.generation} · {slot.active ? "Active" : "Retired"}</p>
      {slot.latest && <p>{description(slot.latest, undefined)}</p>}
    </li>)}</ul>}
  </section>;
}

export function GatewayWorkspace({ client, session, status, catalog, cut, observedCut, selected, onChanged, onCommitted, onTableCreated, tableCreation, onColumnMigrated, columnMigration, onViewChanged, viewOperation,
  csvDraftOffer, clearCsvDraft, hidden, sourceControlPending, sourceActions }:
  WorkspaceWriteProps & { session: Status; onCommitted: (commit: string) => void }) {
  const [view, setView] = useState<{ writer: GatewayWriter | null; busy: string; error: string }>({ writer: null, busy: "", error: "" });
  const [inventory, setInventory] = useState<GatewayClientStatus[]>([]);
  const [slots, setSlots] = useState<GatewayClientSlot[]>([]);
  const [slotsLoaded, setSlotsLoaded] = useState(false);
  const [selectedSlot, setSelectedSlot] = useState<string>();
  const [reviews, setReviews] = useState<ReviewedReapplication[]>([]);
  const [selectedReview, setSelectedReview] = useState("");
  const [registering, setRegistering] = useState(false);
  const [checkingFile, setCheckingFile] = useState(false);
  const catalogPending = viewOperation.pending !== null || sourceControlPending;
  const [paused, setPaused] = useState(false);
  const active = useRef(false);
  const alive = useRef(false);
  const writerRef = useRef<GatewayWriter | null>(null);
  const opening = useRef<AbortController | null>(null);
  const attached = useRef<LocalClient | null>(null);
  const receiptRead = useRef<AbortController | undefined>(undefined);
  const retirement = useRef<{ identity: string; operation: string } | null>(null);

  async function run(label: string, work: () => Promise<void>, allowPendingView = false) {
    if (active.current || registering || (catalogPending && !allowPendingView)) return;
    active.current = true;
    setView({ writer: writerRef.current, busy: label, error: "" });
    const previous = writerRef.current?.delivery?.receipt;
    let error = "";
    try {
      await work();
      const receipt = writerRef.current?.delivery?.receipt;
      if (alive.current && receipt?.outcome === "committed" &&
          (previous?.outcome !== "committed" || previous.commit !== receipt.commit)) onCommitted(receipt.commit);
      if (alive.current && receipt?.outcome === "rejected" && receipt.code === "SCHEMA_VERSION_STALE" &&
          (previous?.outcome !== "rejected" || previous.code !== receipt.code)) onChanged();
    } catch (problem) {
      if (problem instanceof Error && problem.name === "AbortError") {
        if (alive.current) setPaused(true);
      } else {
        error = writerMessage(problem);
        if (alive.current) setPaused(true);
      }
    } finally {
      active.current = false;
      if (alive.current) setView({ writer: writerRef.current, busy: "", error });
    }
  }

  async function open(choice?: GatewayChoice) {
    const writer = writerRef.current;
    if (writer && !choice) {
      await writer.reconnect(client, session);
      return;
    }
    if (writer) {
      const chosenSlot = typeof choice === "object" ? ("reuse" in choice ? choice.reuse.slot : choice.slot) : undefined;
      if (chosenSlot && writer.client?.slot !== chosenSlot) throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
      await writer.close();
      writerRef.current = null;
    }
    const attempt = new AbortController();
    opening.current = attempt;
    try {
      const candidate = await GatewayWriter.open(client, session, window.localStorage, navigator.locks, choice, attempt.signal);
      if (!alive.current || attempt.signal.aborted) {
        await candidate?.close();
        return;
      }
      writerRef.current = candidate;
      if (!candidate) {
        const known = await client.gatewayClients(session, attempt.signal);
        if (alive.current && !attempt.signal.aborted) setInventory(known);
      }
    } finally {
      if (opening.current === attempt) opening.current = null;
    }
  }

  async function refreshSlots(signal?: AbortSignal) {
    const inventory = await client.gatewaySlots(session, signal);
    if (alive.current && !signal?.aborted) {
      setSlots(inventory);
      setSlotsLoaded(true);
    }
  }

  async function retire(slot: GatewayClientSlot) {
    const identity = `${slot.slot}:${slot.generation}:${slot.high_water}:${slot.latest?.sha256 ?? ""}`;
    if (retirement.current?.identity !== identity) retirement.current = { identity, operation: crypto.randomUUID() };
    const attempt = new AbortController();
    opening.current = attempt;
    try {
      await client.retireGatewayClient(slot, retirement.current.operation, session, attempt.signal);
      attempt.signal.throwIfAborted();
      const writer = writerRef.current;
      if (writer?.client?.slot === slot.slot && writer.client.generation === slot.generation) {
        await writer.close();
        writerRef.current = null;
      }
      setInventory((prior) => prior.filter((client) => client.slot !== slot.slot));
      await refreshSlots(attempt.signal);
    } finally {
      if (opening.current === attempt) opening.current = null;
    }
  }

  useEffect(() => {
    alive.current = true;
    return () => {
      alive.current = false;
      opening.current?.abort();
      void writerRef.current?.close();
    };
  }, []);

  useEffect(() => {
    if (attached.current === client) return;
    if (active.current || registering) {
      opening.current?.abort();
      writerRef.current?.stopWaiting();
      return;
    }
    attached.current = client;
    setPaused(false);
    setSlotsLoaded(false);
    setSlots([]);
    void run("Checking delivery gateway", () => open(), true);
  }, [client, view.busy, registering, checkingFile]);

  const acknowledged = view.writer?.delivery?.state === "acknowledged" ? view.writer.delivery.sequence : undefined;
  useEffect(() => {
    if (!session.capabilities.includes("reviewed_reapplication")) return;
    const pending = new AbortController();
    void client.gatewayReapplications(session, pending.signal).then((choices) => {
      if (!pending.signal.aborted) setReviews(choices);
    }).catch((problem: unknown) => {
      if (!pending.signal.aborted) setView((current) => ({ ...current, error: writerMessage(problem) }));
    });
    return () => pending.abort();
  }, [client, session, acknowledged]);

  const { writer, error } = view;
  const busy = view.busy || (checkingFile ? "Checking transaction file" : "");
  const pending = writer?.pending;
  const columnBusy = !!columnMigration.pending || columnMigration.active;
  const delivery = writer?.delivery;
  const delivering = delivery?.state === "accepted" || delivery?.state === "assigned";

  useLayoutEffect(() => () => receiptRead.current?.abort(), [client, session.instance_id, session.run_id, session.authority_epoch, writer]);

  useEffect(() => {
    if (!writer || !pending || !delivering || paused || busy || attached.current !== client) return;
    const timer = setTimeout(() => void run("Checking outcome", async () => { await writer.inspect(); }, true), 400);
    return () => clearTimeout(timer);
  }, [writer, pending, delivering, paused, busy, client]);

  const clientSlot = selectedSlot ?? inventory[0]?.slot;
  const ready = !!writer?.ready && status.delivery_gateway?.health === "ready" && attached.current === client;
  function authorizeRegistration() {
    if (!writer || !ready) throw new ApiFailure("WRITER_NOT_READY");
    return writer.authorizeCatalogWrite();
  }
  const tables = catalogTables(catalog);
  const sample = matchesRevenueSample(tables);
  const sampleViewRegistered = catalogViews(catalog).some((entry) =>
    entry.view_id === revenueSample.view.view_id && entry.name === revenueSample.view.name && entry.sql === revenueSample.view.sql);
  const statusText = description(delivery, pending?.sequence);
  const availableReviews = reviews.filter((review) => !review.submitted);
  const currentReview = availableReviews.find((review) => String(review.review) === selectedReview);
  const reviewUnavailable = selectedReview !== "" && !currentReview;
  const batchReady = ready && !catalogPending && !reviewUnavailable && !columnBusy;
  const fileCheckReady = !!writer?.client && !writer.recoveryOnly && !pending && attached.current === client &&
    status.lifecycle === "ready" && status.delivery_gateway?.health === "ready" && !catalogPending && !columnBusy;

  async function reviewFile(contents: string, signal: AbortSignal) {
    const writer = writerRef.current;
    if (!writer || active.current || registering || selectedReview || !fileCheckReady) {
      throw new ApiFailure("WRITER_NOT_READY");
    }
    active.current = true;
    setCheckingFile(true);
    try {
      return await writer.checkRequestFile(contents, signal);
    } finally {
      active.current = false;
      if (alive.current) setCheckingFile(false);
    }
  }

  function downloadReceipt() {
    if (!writer || attached.current !== client || delivery?.receipt?.outcome !== "committed") return;
    return run("Checking gateway receipt", async () => {
      const read = new AbortController();
      receiptRead.current = read;
      try {
        const file = await writer.prepareReceiptFile(read.signal);
        read.signal.throwIfAborted();
        downloadJson(`gateway-receipt-${file.slot}-${file.generation}-${file.sequence}.json`, file);
      } finally {
        if (receiptRead.current === read) receiptRead.current = undefined;
      }
    }, true);
  }

  function submitBatch(request: TransactionBatch) {
    setPaused(false);
    return run("Submitting batch", async () => {
      if (selectedReview && !currentReview) throw new ApiFailure("REAPPLICATION_MISMATCH");
      try {
        await writer?.submit(request.mutations, request.expected_commit, currentReview, request.schema_versions);
      } catch (problem) {
        if (problem instanceof ApiFailure && (problem.code === "REAPPLICATION_CONFLICT" || problem.code === "REAPPLICATION_UNAVAILABLE")) {
          const observed = await client.gatewayReapplications(session).catch(() => undefined);
          if (alive.current && observed) setReviews(observed);
        }
        throw problem;
      }
      if (currentReview && alive.current) {
        setSelectedReview("");
        setReviews((current) => current.map((item) => item.review === currentReview.review ? { ...item, submitted: true } : item));
      }
    });
  }

  return <><div hidden={hidden}>
    <section className="panel editor writer-panel" aria-label="Browser writer">
      <h2>Browser writer</h2>
      {writer?.client && <p>Client {writer.client.label} · Slot {writer.client.slot} · Confirmed sequence {writer.confirmedSequence}</p>}
      {!writer && <div className="editor-actions">
        {inventory.length > 0 && <>
          <label htmlFor="gateway-client">Saved gateway client</label>
          <select id="gateway-client" value={clientSlot} onChange={(event) => setSelectedSlot(event.target.value)}>
            {inventory.map((entry) => <option key={entry.slot} value={entry.slot}>{entry.label} · Slot {entry.slot}</option>)}
          </select>
          <button type="button" disabled={!!busy || !clientSlot} onClick={() => {
            if (clientSlot) void run("Connecting gateway client", () => open({ slot: clientSlot }), true);
          }}>Connect gateway client</button>
        </>}
        {!inventory.length && !slots.length && <button type="button" disabled={!!busy || status.delivery_gateway?.health !== "ready"}
          onClick={() => void run("Registering gateway client", () => open("new"), true)}>Enable writes in this tab</button>}
      </div>}
      {status.delivery_gateway?.health !== "ready" && <p>The gateway is available for inspection only.</p>}
      {writer?.recoveryOnly && <p>This browser lost its submission history. The client is available for inspection until its history can be reconciled.</p>}
      {!pending && (writer || hasGatewayHistory(session.instance_id)) && <button type="button" disabled={!!busy} onClick={() =>
        void run("Checking writer", async () => {
          if (writer) await writer.inspect();
          else await open();
        }, true)}>Check writer</button>}
      {view.busy && <p role="status">{view.busy}…</p>}
      {statusText && <p role="status">{statusText}</p>}
      {writer && attached.current === client && delivery?.receipt?.outcome === "committed" &&
        <button type="button" disabled={!!busy || registering} onClick={() => void downloadReceipt()}>Download gateway receipt</button>}
      {writer && pending && <div className="editor-actions">
        {(busy || (delivering && !paused)) && <button type="button" onClick={() => {
          setPaused(true);
          writer.stopWaiting();
        }}>Stop waiting</button>}
        <button type="button" disabled={!!busy} onClick={() => {
          setPaused(false);
          void run("Checking outcome", async () => { await writer.inspect(); }, true);
        }}>Check outcome</button>
        {(!delivery || delivery.state === "not_found_at_read") && <button type="button" disabled={!!busy}
          onClick={() => void run("Resolving submission", () => writer.resolveOrFence())}>Resolve or fence submission</button>}
        {(delivery?.state === "engine_committed" || delivery?.state === "engine_rejected") && <button type="button" disabled={!!busy}
          onClick={() => void run("Acknowledging result", () => writer.acknowledge())}>Acknowledge result</button>}
      </div>}
      {error && <p role="alert" className="error">{error}</p>}
      {status.capabilities.includes("client_slots") && <details onToggle={(event) => {
        if (event.currentTarget.open && !slotsLoaded && !busy) void run("Checking client slots", () => refreshSlots(), true);
      }}>
        <summary>Manage client slots</summary>
        <button type="button" disabled={!!busy} onClick={() => void run("Checking client slots", () => refreshSlots(), true)}>
          Refresh client slots
        </button>
        {slotsLoaded && !slots.length && <p>No client slots have been registered.</p>}
        <ul>{slots.map((slot) => {
          const own = writer?.client;
          const attached = own?.slot === slot.slot && own.generation === slot.generation;
          const canAttach = !own || own.slot === slot.slot;
          const safeToRetire = !slot.latest || slot.latest.state === "acknowledged" || slot.latest.state === "not_accepted_fenced";
          const writable = !busy && status.delivery_gateway?.health === "ready";
          return <li key={slot.slot}>
            <p>{slot.label} · Slot {slot.slot} · Generation {slot.generation} · {slot.active ? "Active" : "Retired"}</p>
            {slot.latest && <p>Submission {slot.latest.sequence} · {slot.latest.state.replaceAll("_", " ")}</p>}
            <div className="editor-actions">
              {slot.active && !attached && <button type="button" disabled={!!busy || !canAttach} onClick={() =>
                void run("Inspecting client generation", () => open({ slot: slot.slot, generation: slot.generation }), true)}>
                Inspect generation
              </button>}
              {slot.active && <button type="button" disabled={!writable || !safeToRetire || catalogPending || columnBusy}
                onClick={() => void run("Retiring client", () => retire(slot))}>Retire client</button>}
              {!slot.active && <button type="button" disabled={!writable || !canAttach || (columnBusy || catalogPending) && ready || slot.generation === "18446744073709551615"}
                onClick={() => void run("Activating next generation", async () => {
                  await open({ reuse: { slot: slot.slot, generation: slot.generation } });
                  await refreshSlots();
                }, !ready)}>Activate next generation</button>}
            </div>
          </li>;
        })}</ul>
      </details>}
    </section>
    <TableEditor client={client} cut={cut} authority={status.authority_epoch}
      canWrite={ready && !pending && !catalogPending && !columnBusy} busy={!!busy || registering}
      authorize={authorizeRegistration} onWriting={setRegistering} onCreated={onTableCreated} session={tableCreation} />
    {(status.capabilities.includes("additive_schema_migration") || columnMigration.pending) &&
      <ColumnEditor client={client} cut={observedCut} authority={status.authority_epoch}
        tables={catalog?.run_id === cut.run_id && catalog.instance_id === cut.instance_id ? tables : []}
        canWrite={ready && !pending && !catalogPending && !tableCreation.pending && status.capabilities.includes("additive_schema_migration")}
        canCheck={status.lifecycle === "ready" && status.capabilities.includes("schema_migration_check")}
        busy={!!busy || registering} authorize={authorizeRegistration} onWriting={setRegistering}
        onChanged={onColumnMigrated} session={columnMigration} />}
    <QueryEditor client={client} cut={cut}
      csvDraftOffer={csvDraftOffer} csvDraftScope={observedCut} onCsvDraftHandled={clearCsvDraft}
      tables={catalog?.run_id === cut.run_id && catalog.instance_id === cut.instance_id ? tables : []}
      sample={sample} canWrite={ready && !columnBusy && !sourceControlPending}
      previewRows={!hidden && status.capabilities.includes("query_preview")}
      encrypted={status.capabilities.includes("encrypted_storage")}
      otherWrite={!!busy} registering={registering} onRegistering={setRegistering}
      lifecycle={status.capabilities.includes("view_lifecycle")} leftJoin={status.capabilities.includes("left_join")}
      countedAggregates={status.capabilities.includes("counted_aggregates")}
      fixedDecimal={status.capabilities.includes("fixed_decimal")}
      joinFanoutCut={status.capabilities.includes("relationship_fanout") ? observedCut : undefined}
      tumblingWindows={status.capabilities.includes("tumbling_windows")}
      rollingWindows={status.capabilities.includes("rolling_windows") && status.capabilities.includes("source_clock_details")}
      windowSourceCut={status.capabilities.includes("source_inventory") ? catalog : undefined}
      selected={selected} viewOperation={viewOperation} onViewChanged={onViewChanged}
      authorizeRegistration={authorizeRegistration} onRegistered={onChanged} />
    {status.capabilities.includes("reviewed_reapplication_outcomes") && reviews.length > 0 &&
      <ReviewOutcomes client={client} session={session} cut={cut} reviews={reviews} />}
    {(availableReviews.length > 0 || selectedReview) && <section className="panel editor review-intent">
      <label htmlFor="reviewed-reapplication">Submission intent</label>
      <select id="reviewed-reapplication" value={selectedReview} disabled={(!ready && !checkingFile) || !!view.busy}
        onChange={(event) => setSelectedReview(event.target.value)}>
        <option value="">New batch</option>
        {reviewUnavailable && <option value={selectedReview} disabled>Selected review is unavailable</option>}
        {availableReviews.map((review) => <option key={review.review} value={review.review}>
          Reapply {review.submission_id}
        </option>)}
      </select>
    </section>}
    {currentReview && <ReviewedRequestFile client={client} session={session} cut={cut} review={currentReview}
      key={`${session.run_id}:${currentReview.review}:${currentReview.new_request_sha256}:${writer?.client?.slot}:${writer?.client?.generation}`}
      slot={writer?.client} sequence={writer?.nextSequence} ready={batchReady && !busy && !registering && !pending} submit={submitBatch} />}
    <MutationComposer tables={tables} commit={cut.published_commit} sample={sample} sampleViewRegistered={sampleViewRegistered}
      sequence={ready ? writer?.nextSequence : undefined}
      confirmedSequence={delivery?.state === "acknowledged" && delivery.receipt?.outcome === "committed" ? delivery.sequence : undefined}
      canSubmit={batchReady} busy={!!busy || registering || !!pending || !!catalogPending || columnBusy}
      submit={(mutations, expected_commit, schema_versions) => submitBatch({ mutations, expected_commit, schema_versions })} />
    {!selectedReview && status.capabilities.includes("request_fingerprint") && <GatewayPreparedTransactionFile
      client={client} cut={observedCut} session={session} writer={writer} ready={batchReady && !pending}
      canCheck={fileCheckReady && !checkingFile} busy={!!view.busy || registering} review={reviewFile}
      deliver={(proof, scope) => {
        setPaused(false);
        return run("Submitting transaction file", async () => {
          if (!writer || selectedReview) throw new ApiFailure("WRITER_NOT_READY");
          await writer.submitCheckedFile(proof, scope);
        });
      }} />}
    </div>
    {sourceActions?.({
      ready: ready && status.lifecycle === "ready" && !pending && !viewOperation.pending && !tableCreation.pending && !columnBusy,
      busy: !!busy || registering, authorize: authorizeRegistration, onWriting: setRegistering,
    })}
  </>;
}
