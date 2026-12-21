import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { AiReportDraft } from "./ai-report-draft.tsx";
import { ApiFailure } from "./client.ts";
import type { BuildPreview, CatalogTable, CatalogView, Cut, LocalClient, MaterializedResult, QueryPreview, Status, ViewBuild, ViewRegistration, ViewReplacement } from "./client.ts";
import { csvDestinationCurrent } from "./csv-import-review.ts";
import type { CsvDraftOffer } from "./csv-import-review.ts";
import { DraftRows } from "./query-preview.tsx";
import { ReportBuilder } from "./report-builder.tsx";
import { downloadDraftBlob, readSqlDraft, sqlDraftBlob } from "./sql-draft-file.ts";
import { revenueSample } from "./sample.ts";
import revenueTemplates from "../../fixtures/revenue-templates.json" with { type: "json" };
import currencyTotals from "../../fixtures/currency-totals.json" with { type: "json" };

type QueryProblem = { message: string; editSql?: boolean };
type SavedDraft = Pick<CatalogView, "view_id" | "generation">;
type ViewConfirmation = { commit_id: string; generation: string };
export type PendingViewOperation = (
  { kind: "build"; body: ViewBuild } | { kind: "replace"; body: ViewReplacement }
) & { confirmation?: ViewConfirmation; replacementUnconfirmed?: boolean };
export type ViewOperationSession = {
  pending: PendingViewOperation | null;
  active: boolean;
  claim: () => (() => void) | null;
  remember: (operation: PendingViewOperation, retain: boolean) => void;
};

function sqlProblem(error: unknown, sql: string): QueryProblem {
  if (!(error instanceof ApiFailure)) return { message: "The SQL request is unavailable." };
  const messages: Record<string, string> = {
    UNSUPPORTED_SQL: "This construct is outside the supported SELECT subset.",
    UNKNOWN_COLUMN: "A referenced column does not exist in this catalog.",
    UNKNOWN_TABLE: "A referenced table does not exist in this catalog.",
    AGGREGATE_ALIAS_REQUIRED: "Give each aggregate a unique output alias.",
    EXPRESSION_ALIAS_REQUIRED: "Give the decimal expression a unique output alias.",
    VIEW_REQUIRES_EMPTY_INPUT: "Register this query in a fresh workspace with empty source tables.",
    CATALOG_CONFLICT: "This view ID or name conflicts with the durable catalog.",
    OUTCOME_UNKNOWN: "Registration outcome is unknown. Retry the same definition.",
    VIEW_BUILDING: "A view operation has paused writes. Try again when it finishes.",
    VIEW_GENERATION_STALE: "The selected view changed. Refresh and validate your draft again.",
    CONFLICT: "The published commit changed. Refresh and validate your draft again.",
    VIEW_BUILD_TIMEOUT: "The view operation reached its deadline before it could commit.",
    QUERY_CUT_CHANGED: "The published cut changed. Refresh and preview this draft again.",
    QUERY_PREVIEW_UNSUPPORTED: "Preview supports ordinary SELECT queries over in-memory tables.",
    QUERY_PREVIEW_LIMIT: "This query exceeds the preview limit. You can still validate its plan.",
    QUERY_PREVIEW_BUSY: "Another preview is running. Try again when it finishes.",
    RESPONSE_LIMIT: "The preview schema or a row exceeds the reply size limit.",
    UNAVAILABLE: "The local engine is unavailable.",
  };
  let message = error.code + ". " + (messages[error.code] ?? "The engine did not complete this SQL request.");
  if (error.span) {
    const bytes = new TextEncoder().encode(sql);
    const { start, end } = error.span;
    if (end <= bytes.length) {
      const fragment = new TextDecoder().decode(bytes.subarray(start, Math.min(end, start + 160)));
      message += " SQL bytes " + start + "–" + end + ". " + fragment;
    }
  }
  const editSql = Boolean(error.span) || [
    "UNSUPPORTED_SQL", "UNKNOWN_COLUMN", "UNKNOWN_TABLE", "AGGREGATE_ALIAS_REQUIRED", "EXPRESSION_ALIAS_REQUIRED",
  ].includes(error.code);
  return { message, editSql };
}

export function QueryEditor({ client, cut, csvDraftOffer, csvDraftScope, onCsvDraftHandled, tables, canWrite, otherWrite, sample, registering, onRegistering, onRegistered, authorizeRegistration, lifecycle, leftJoin, countedAggregates, fixedDecimal, joinFanoutCut, tumblingWindows, rollingWindows, windowSourceCut, selected, viewOperation, onViewChanged, previewRows, encrypted }: {
  client: LocalClient;
  cut: Cut;
  csvDraftOffer?: CsvDraftOffer;
  csvDraftScope: Cut;
  onCsvDraftHandled: (offer: CsvDraftOffer) => void;
  tables: CatalogTable[];
  canWrite: boolean;
  otherWrite: boolean;
  sample: boolean;
  registering: boolean;
  onRegistering: (value: boolean) => void;
  onRegistered: (viewId: string) => void;
  authorizeRegistration: () => Promise<Cut>;
  lifecycle: boolean;
  leftJoin: boolean;
  countedAggregates: boolean;
  fixedDecimal: boolean;
  joinFanoutCut?: Cut;
  tumblingWindows: boolean;
  rollingWindows: boolean;
  windowSourceCut?: Cut;
  selected?: CatalogView;
  viewOperation: ViewOperationSession;
  onViewChanged: (cut: Cut, viewId: string, signal: AbortSignal) => Promise<boolean>;
  previewRows: boolean;
  encrypted: boolean;
}) {
  const { pending: operation, active, claim, remember } = viewOperation;
  const [sql, setSql] = useState("");
  const [name, setName] = useState("");
  const [savedDraft, setSavedDraft] = useState<SavedDraft>();
  const [evaluated, setEvaluated] = useState<QueryPreview>();
  const [previewError, setPreviewError] = useState("");
  const [previewing, setPreviewing] = useState(false);
  const previewRequest = useRef<AbortController | null>(null);
  const [validated, setValidated] = useState<{
    sql: string; plan: Record<string, unknown>; cut: Cut; buildPreview?: BuildPreview;
    outputColumns?: MaterializedResult["columns"];
  }>();
  const [notice, setNotice] = useState("");
  const [problem, setProblem] = useState<QueryProblem>();
  const [pending, setPending] = useState<ViewRegistration | null>(null);
  const [released, setReleased] = useState<ViewRegistration | null>(null);
  const [validating, setValidating] = useState(false);
  const [sampleId, setSampleId] = useState("");
  const [progress, setProgress] = useState<Status["view_build"]>(null);
  const waiting = useRef<AbortController | null>(null);
  const validationRequest = useRef<AbortController | null>(null);
  const draftInput = useRef<HTMLTextAreaElement | null>(null);
  const csvOfferPanel = useRef<HTMLElement | null>(null);
  const fileInput = useRef<HTMLInputElement>(null);
  const draftRevision = useRef(0);
  const fileRevision = useRef(0);
  const requestActive = useRef(false);
  const draftLocked = pending !== null || operation !== null || registering || active;
  const staleSavedDraft = savedDraft && selected?.view_id === savedDraft.view_id && selected.generation !== savedDraft.generation;
  const releasedMatch = released?.name === name.trim() && released.sql === sql ? released : null;
  const idle = !otherWrite && !registering && !validating && !pending && !active;
  const canOperate = canWrite && idle;
  const checkedDraft = validated?.sql === sql && validated.cut.instance_id === cut.instance_id &&
    validated.cut.run_id === cut.run_id ? validated : undefined;
  const freshDraft = checkedDraft?.cut.published_commit === cut.published_commit;
  const csvOfferCurrent = csvDraftOffer && csvDestinationCurrent(csvDraftOffer.destination, csvDraftScope);
  const canOpenCsvOffer = !!csvOfferCurrent && !draftLocked && !otherWrite && !validating;

  useEffect(() => () => waiting.current?.abort(), [client]);
  useLayoutEffect(() => () => validationRequest.current?.abort(), [client, cut.instance_id, cut.run_id]);
  useLayoutEffect(() => () => { fileRevision.current++; }, [client, cut.instance_id, cut.run_id, draftLocked]);
  useLayoutEffect(() => {
    resetPreview();
    return () => {
      previewRequest.current?.abort();
      previewRequest.current = null;
    };
  }, [client, cut.instance_id, cut.run_id, cut.published_commit, previewRows, sql]);
  useEffect(() => {
    if (!operation || operation.confirmation || !registering) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function observe() {
      try {
        const status = await client.status(controller.signal);
        if (status.instance_id === cut.instance_id && status.view_build?.operation_id === operation?.body.operation_id) {
          setProgress(status.view_build);
        }
      } catch { /* The operation response resolves the request. */ }
      if (!controller.signal.aborted) timer = setTimeout(() => void observe(), 300);
    }
    void observe();
    return () => { controller.abort(); clearTimeout(timer); };
  }, [client, cut.instance_id, operation, registering]);

  function loadSample() {
    loadDraft(revenueSample.view.sql);
    setName(revenueSample.view.name);
    setSampleId(revenueSample.view.view_id);
  }

  function resetPreview() {
    setEvaluated(undefined);
    setPreviewError("");
    setPreviewing(false);
  }

  function loadDraft(draft: string, origin?: SavedDraft) {
    draftRevision.current++;
    validationRequest.current?.abort();
    previewRequest.current?.abort();
    previewRequest.current = null;
    resetPreview();
    setSql(draft);
    setSavedDraft(origin);
    setSampleId("");
    setValidated(undefined);
    setProblem(undefined);
    setNotice("");
  }

  function openCsvOffer() {
    if (!csvDraftOffer || !canOpenCsvOffer) return;
    loadDraft(csvDraftOffer.sql);
    onCsvDraftHandled(csvDraftOffer);
    draftInput.current?.focus();
  }

  useLayoutEffect(() => {
    if (!csvDraftOffer) return;
    if (canOpenCsvOffer && !sql.trim() && !name.trim()) openCsvOffer();
    else csvOfferPanel.current?.focus();
  }, [csvDraftOffer]);

  async function openDraftFile(file: File) {
    if (draftLocked) return;
    const pick = ++fileRevision.current;
    const revision = draftRevision.current;
    const latest = () => fileRevision.current === pick && draftRevision.current === revision;
    try {
      const draft = await readSqlDraft(file);
      if (!latest()) return;
      loadDraft(draft);
      setNotice("Opened SQL draft.");
      draftInput.current?.focus();
    } catch {
      if (latest()) setProblem({ message: "Choose a readable UTF-8 SQL file within 32 KiB." });
    }
  }

  function downloadDraftFile() {
    if (draftLocked || !sql) return;
    if (encrypted && !window.confirm("Download this SQL draft as an unencrypted file?")) return;
    try {
      downloadDraftBlob(sqlDraftBlob(sql), "rowvane-draft.sql");
    } catch {
      setProblem({ message: "The SQL draft must fit in a 32 KiB UTF-8 file." });
    }
  }

  function loadTemplate(template: (typeof revenueTemplates)[number]) {
    loadDraft(template.sql);
    setName(template.name);
  }

  async function validate() {
    if (requestActive.current || !sql.trim()) return;
    requestActive.current = true;
    setValidating(true);
    setProblem(undefined);
    setNotice("");
    const revision = draftRevision.current;
    const request = new AbortController();
    validationRequest.current = request;
    try {
      const preview = await client.validateSql(sql, cut, request.signal);
      if (request.signal.aborted || revision !== draftRevision.current) return;
      setValidated({
        sql, plan: preview.plan, buildPreview: preview.buildPreview, outputColumns: preview.outputColumns,
        cut: { instance_id: preview.instance_id, run_id: preview.run_id, published_commit: preview.published_commit },
      });
    } catch (error) {
      if (request.signal.aborted || revision !== draftRevision.current) return;
      setValidated(undefined);
      setProblem(sqlProblem(error, sql));
    } finally {
      validationRequest.current = null;
      requestActive.current = false;
      setValidating(false);
    }
  }

  async function evaluate() {
    if (!previewRows || previewRequest.current || !sql.trim()) return;
    const request = new AbortController();
    previewRequest.current = request;
    setEvaluated(undefined);
    setPreviewError("");
    setPreviewing(true);
    try {
      const checked = await client.previewQuery(sql, cut, request.signal);
      if (previewRequest.current === request) setEvaluated(checked);
    } catch (error) {
      if (previewRequest.current === request) setPreviewError(sqlProblem(error, sql).message);
    } finally {
      if (previewRequest.current === request) {
        previewRequest.current = null;
        setPreviewing(false);
      }
    }
  }

  async function changeView(kind: "build" | "replace") {
    if (requestActive.current || (operation?.confirmation ? !idle : !lifecycle || !canOperate)) return;
    if (!operation && (!freshDraft || (kind === "build" ? !name.trim() : !selected || staleSavedDraft))) return;
    let next = operation;
    if (!next) {
      const identity = { operation_id: crypto.randomUUID(), sql, expected_commit: checkedDraft?.cut.published_commit ?? null };
      next = kind === "replace" && selected
        ? { kind: "replace", body: { ...identity, view_id: selected.view_id, expected_generation: selected.generation } }
        : { kind: "build", body: { ...identity, view_id: crypto.randomUUID(), name: name.trim() } };
    }
    const release = claim();
    if (!release) return;
    fileRevision.current++;
    const controller = new AbortController();
    waiting.current = controller;
    requestActive.current = true;
    remember(next, true);
    onRegistering(true);
    setProgress(null);
    setNotice("");
    setProblem(undefined);
    let sent = false;
    let confirmation = next.confirmation;
    try {
      let expected = cut;
      if (!confirmation) {
        const current = await authorizeRegistration();
        controller.signal.throwIfAborted();
        if (current.instance_id !== cut.instance_id || current.run_id !== cut.run_id) throw new ApiFailure("WRITER_NOT_READY");
        sent = true;
        const receipt = next.kind === "build" ? await client.buildView(next.body, current, controller.signal)
          : await client.replaceView(next.body, current, controller.signal);
        confirmation = { commit_id: receipt.commit_id, generation: receipt.generation };
        expected = receipt;
        remember({ ...next, confirmation, replacementUnconfirmed: false }, true);
      } else if (BigInt(expected.published_commit) < BigInt(confirmation.commit_id)) {
        expected = { ...expected, published_commit: confirmation.commit_id };
      }
      controller.signal.throwIfAborted();
      if (!await onViewChanged(expected, next.body.view_id, controller.signal)) {
        setProblem({ message: "The view change committed. Refresh the catalog to continue." });
        return;
      }
      controller.signal.throwIfAborted();
      remember(next, false);
      if (savedDraft?.view_id === next.body.view_id) {
        setSavedDraft({ view_id: savedDraft.view_id, generation: confirmation.generation });
      }
      setNotice("Generation " + confirmation.generation + " committed at " + confirmation.commit_id + ".");
    } catch (error) {
      const refused = error instanceof ApiFailure && error.serverStatus !== undefined && error.code !== "OUTCOME_UNKNOWN";
      const conflict = refused && (error.code === "CONFLICT" || error.code === "CATALOG_CONFLICT" || error.code === "VIEW_GENERATION_STALE");
      // A successful build retains its creation receipt permanently. A stale
      // replacement may have a receipt that was superseded by a later change.
      if (!confirmation && ((!operation && (!sent || refused)) || (operation && next.kind === "build" && sent && conflict))) {
        remember(next, false);
      }
      if (!confirmation && operation && next.kind === "replace" && sent && conflict) {
        remember({ ...next, replacementUnconfirmed: true }, true);
      }
      if (confirmation) setProblem({ message: "The view change committed. Refresh the catalog to continue." });
      else if (controller.signal.aborted) setNotice(sent || operation ? "Stopped waiting. Retry the exact operation to resolve its outcome." : "Stopped before sending the view operation.");
      else if (sent && !refused) setProblem({ message: "View operation outcome is unknown. Retry the exact request." });
      else setProblem(sqlProblem(error, next.body.sql));
    } finally {
      waiting.current = null;
      requestActive.current = false;
      release();
      onRegistering(false);
    }
  }

  async function register() {
    if (!canWrite || otherWrite || active || operation || requestActive.current) return;
    const retrying = pending !== null || releasedMatch !== null;
    if (!pending && (!name.trim() || !checkedDraft)) return;
    const input = pending ?? releasedMatch ?? { view_id: sampleId || crypto.randomUUID(), name: name.trim(), sql };
    fileRevision.current++;
    setPending(input);
    requestActive.current = true;
    onRegistering(true);
    setProblem(undefined);
    setNotice("");
    let sent = false;
    try {
      const current = await authorizeRegistration();
      sent = true;
      const result = await client.registerView(input, current);
      setNotice("View registered at commit " + result.commit_id + ".");
      setPending(null);
      if (released?.view_id === input.view_id) setReleased(null);
      onRegistered(input.view_id);
    } catch (error) {
      if (!retrying && (!sent || (error instanceof ApiFailure &&
          error.serverStatus !== undefined && error.code !== "OUTCOME_UNKNOWN"))) {
        setPending(null);
      }
      setProblem(sqlProblem(error, input.sql));
    } finally {
      requestActive.current = false;
      onRegistering(false);
    }
  }

  async function checkRegistration() {
    if (!pending || requestActive.current) return;
    requestActive.current = true;
    setValidating(true);
    setNotice("");
    setProblem(undefined);
    try {
      const catalog = await client.catalog(cut);
      const view = catalog.operations.find((entry) => entry.catalog_id === pending.view_id);
      if (!view) {
        setNotice("The current catalog has no matching registration. Its outcome remains unresolved.");
      } else if (view.operation !== "register_view" ||
          view.definition.name !== pending.name || view.definition.sql !== pending.sql) {
        setProblem({ message: "This catalog ID belongs to a different definition." });
      } else {
        setPending(null);
        if (released?.view_id === pending.view_id) setReleased(null);
        setNotice("Registration confirmed in the catalog at commit " + catalog.published_commit + ".");
        onRegistered(pending.view_id);
      }
    } catch (error) {
      setProblem(sqlProblem(error, pending.sql));
    } finally {
      requestActive.current = false;
      setValidating(false);
    }
  }

  return (
    <section id="workspace-query-editor" tabIndex={-1} className="panel editor section-target">
      <h2>Query editor</h2>
      {csvDraftOffer && <section ref={csvOfferPanel} tabIndex={-1} aria-label="CSV report draft" className="csv-draft-offer">
        <h3>CSV report draft</h3>
        <p>Prepared for <bdi>{csvDraftOffer.destination.table_name}</bdi> at commit {csvDraftOffer.destination.cut.published_commit}.</p>
        {!csvOfferCurrent ? <p role="status">The workspace advanced. Recheck the live CSV destination.</p> :
          !canOpenCsvOffer ? <p role="status">Finish the active operation before opening this draft.</p> :
          sql.trim() ? <p>Replace the current SQL only when you are ready to use the CSV report.</p> : null}
        <div className="editor-actions">
          <button type="button" disabled={!canOpenCsvOffer} onClick={openCsvOffer}>{sql.trim() ? "Replace current SQL draft" : "Open CSV report draft"}</button>
          <button type="button" onClick={() => onCsvDraftHandled(csvDraftOffer)}>Dismiss CSV draft</button>
        </div>
      </section>}
      {sample && <button id="workspace-revenue-query" type="button" disabled={pending !== null || operation !== null || validating || registering} onClick={loadSample}>
        Use revenue query
      </button>}
      <ReportBuilder tables={tables} disabled={!!pending || !!operation || validating || registering || otherWrite}
        leftJoin={leftJoin} countedAggregates={countedAggregates} fixedDecimal={fixedDecimal}
        joinFanout={joinFanoutCut ? { client, cut: joinFanoutCut } : undefined}
        windows={tumblingWindows && windowSourceCut ? { client, cut: windowSourceCut } : undefined}
        rolling={rollingWindows && windowSourceCut ? { client, cut: windowSourceCut } : undefined}
        onDraft={(draft) => { loadDraft(draft); draftInput.current?.focus(); }} />
      <AiReportDraft key={`${cut.instance_id}:${cut.run_id}`} tables={tables} encrypted={encrypted} />
      {(leftJoin || fixedDecimal) && <details>
        <summary>Revenue templates</summary>
        {leftJoin && <p>The current report uses each customer’s latest segment. The purchase report uses the segment captured in <code>orders.segment_at_purchase</code>.</p>}
        {fixedDecimal && <p>Currency revenue uses <code>orders.currency</code> and a decimal <code>orders.amount</code>.</p>}
        <div className="editor-actions">
          {[...(leftJoin ? revenueTemplates : []), ...(fixedDecimal ? [currencyTotals] : [])].map((template) => (
            <button type="button" key={template.name}
              disabled={pending !== null || operation !== null || validating || registering}
              onClick={() => loadTemplate(template)}>{template.label}</button>
          ))}
        </div>
      </details>}
      <label htmlFor="query-name">View name</label>
      <input id="query-name" value={operation?.kind === "build" ? operation.body.name : name} disabled={pending !== null || operation !== null || registering}
        onChange={(event) => { setName(event.target.value); setSampleId(""); }} />
      <label htmlFor="query-draft">SQL draft</label>
      <textarea id="query-draft" ref={draftInput} rows={6} value={operation?.body.sql ?? sql} spellCheck={false} disabled={pending !== null || operation !== null || registering}
        aria-invalid={problem?.editSql || undefined} aria-describedby={problem?.editSql ? "sql-draft-error" : undefined}
        onChange={(event) => {
          draftRevision.current++;
          setSql(event.target.value);
          setSampleId("");
          setProblem(undefined);
        }} />
      <div className="editor-actions">
        <input ref={fileInput} type="file" accept=".sql,.txt,text/plain,application/sql" hidden
          onChange={(event) => {
            const file = event.currentTarget.files?.[0];
            event.currentTarget.value = "";
            if (file) void openDraftFile(file);
          }} />
        <button type="button" disabled={draftLocked} onClick={() => fileInput.current?.click()}>Open SQL draft</button>
        <button type="button" disabled={draftLocked || !sql} onClick={downloadDraftFile}>Download SQL draft</button>
        {selected && <button type="button" disabled={draftLocked} onClick={() => {
          loadDraft(selected.sql, { view_id: selected.view_id, generation: selected.generation });
          setName(selected.name);
          draftInput.current?.focus();
        }}>Load selected view SQL</button>}
      </div>
      <details>
        <summary>Supported SELECT syntax</summary>
        <p>Start with a projection, optional WHERE, {leftJoin ? "INNER or LEFT JOIN" : "INNER JOIN"} on matching columns and GROUP BY with {countedAggregates ? "SUM, COUNT, COUNT(DISTINCT column), MIN or MAX" : "SUM or COUNT"}. Give aggregates unique aliases. Register while the referenced tables are empty.</p>
        {countedAggregates && <p>Use SELECT DISTINCT to return one row per projected tuple.</p>}
        {fixedDecimal && <p>Use AVG on an integer or decimal column. Decimal addition and subtraction require operands with the same precision and scale.</p>}
        {tumblingWindows && <p>Use <code>TUMBLE_START(timestamp, width_us, origin_us, lateness_us, retention_us)</code> in SELECT and GROUP BY on a registered source with a non-null UTC timestamp column.</p>}
      </details>
      <div className="editor-actions">
        <button type="button" onClick={() => void validate()} disabled={pending !== null || operation !== null || validating || registering || !sql.trim()}>
          {validating ? "Validating…" : "Validate SQL"}
        </button>
        {previewRows && <button type="button" onClick={() => void evaluate()}
          disabled={pending !== null || operation !== null || registering || previewing || !sql.trim()}>
          Preview rows
        </button>}
        <button type="button" className="primary" onClick={() => void register()}
          disabled={!canWrite || otherWrite || registering || validating || active || !!operation || (!pending && (!name.trim() || !checkedDraft))}>
          {registering ? "Registering…" : pending ? "Retry exact registration" :
            releasedMatch ? "Retry released registration" : "Register view"}
        </button>
        {lifecycle && !operation && <>
          <button type="button" disabled={!canOperate || !freshDraft || !name.trim()} onClick={() => void changeView("build")}>Build view from loaded data</button>
          {selected && <button type="button" disabled={!canOperate || !freshDraft || staleSavedDraft} onClick={() => void changeView("replace")}>
            Replace {selected.name} generation {selected.generation}
          </button>}
        </>}
      </div>
      {staleSavedDraft && !operation && <p role="status">The saved generation changed. Reload the selected view SQL before replacing it.</p>}
      {operation && <div className="pending">
        <p className="result-instance">View operation <span className="numeric">{operation.body.operation_id}</span>.</p>
        {registering ? <>
          <p role="status">{operation.confirmation ? "Refreshing the catalog…" : progress?.phase === "queued" ? "Waiting for earlier writes…" : progress?.phase === "building"
            ? "Building the view…" : progress?.phase === "committing" ? "Committing the view…" : "Waiting for the engine…"}</p>
          {!operation.confirmation && <>
            <button type="button" onClick={() => waiting.current?.abort()}>Stop waiting</button>
            <p>The engine may finish an accepted operation.</p>
          </>}
        </> : <>
          <button type="button" disabled={operation.confirmation ? !idle : !lifecycle || !canOperate} onClick={() => void changeView(operation.kind)}>
            {operation.confirmation ? "Refresh committed view" : "Retry exact view operation"}
          </button>
          {operation.replacementUnconfirmed && !operation.confirmation && <>
            <p>The current view cannot prove whether this replacement committed. Releasing the request lets you edit again.</p>
            <button type="button" disabled={active} onClick={() => {
              remember(operation, false);
              loadDraft(operation.body.sql, operation.kind === "replace"
                ? { view_id: operation.body.view_id, generation: operation.body.expected_generation }
                : undefined);
              setNotice("Pending replacement released. Its earlier outcome is unconfirmed.");
            }}>Release pending replacement</button>
          </>}
        </>}
      </div>}
      {notice && <p role="status">{notice}</p>}
      {problem && <p className="error" role="alert"><span id="sql-draft-error">{problem.message}</span>
        {problem.editSql && pending === null && operation === null && !registering && <> <a href="#query-draft" onClick={(event) => {
          event.preventDefault();
          draftInput.current?.focus();
        }}>Go to the SQL draft</a></>}
      </p>}
      {pending && !registering && <div className="pending">
        <p className="result-instance">Pending view <span className="numeric">{pending.view_id}</span>.</p>
        <p>Releasing the editor lets you work on another draft. The engine may still finish this registration.</p>
        <div className="editor-actions">
          <button type="button" disabled={validating} onClick={() => void checkRegistration()}>Check registration</button>
          <button type="button" disabled={validating} onClick={() => {
            setReleased(pending);
            setPending(null);
            setNotice("Editor released. This draft still has its original registration ID.");
          }}>Release pending registration</button>
        </div>
      </div>}
      {previewRows && previewing && <p role="status">Reading draft rows…</p>}
      {previewRows && previewError && <p role="alert">{previewError}</p>}
      {previewRows && evaluated && <DraftRows result={evaluated} />}
      {checkedDraft?.outputColumns && <div className="table-scroll" tabIndex={0}
        role="region" aria-label="Validated output columns">
        <table>
          <caption>Output columns at commit {checkedDraft.cut.published_commit}</caption>
          <thead><tr><th scope="col">Column</th><th scope="col">Type</th><th scope="col">Nullable</th></tr></thead>
          <tbody>{checkedDraft.outputColumns.map((column) => <tr key={column.name}>
            <th scope="row">{column.name}</th><td>{column.data_type}</td><td>{column.nullable ? "Yes" : "No"}</td>
          </tr>)}</tbody>
        </table>
      </div>}
      {checkedDraft && <details open>
        <summary>Bound plan at commit {checkedDraft.cut.published_commit}</summary>
        {lifecycle && checkedDraft.buildPreview && <p>
          Input rows {checkedDraft.buildPreview.inputs.map((input) => input.rows).join(" × ")}. Upper bound before filters {checkedDraft.buildPreview.candidate_rows_upper_bound}.
          Build limits {checkedDraft.buildPreview.max_work} work units and {checkedDraft.buildPreview.max_staged_bytes} staging bytes.
        </p>}
        <pre>{JSON.stringify(checkedDraft.plan, null, 2)}</pre>
      </details>}
    </section>
  );
}
