import { useEffect, useRef, useState } from "react";
import type { CatalogTable, Mutation, SchemaVersions } from "./client.ts";
import { ComposeFieldError, composeMutation } from "./compose.ts";
import { revenueSample } from "./sample.ts";

export function MutationComposer({ tables, commit, sequence, confirmedSequence, sample, sampleViewRegistered, canSubmit, busy, submit }: {
  tables: CatalogTable[];
  commit: string;
  sequence?: string;
  confirmedSequence?: string;
  sample: boolean;
  sampleViewRegistered: boolean;
  canSubmit: boolean;
  busy: boolean;
  submit: (batch: Mutation[], expected: string | null, versions?: SchemaVersions) => Promise<unknown>;
}) {
  const [tableId, setTableId] = useState("");
  const [op, setOp] = useState<Mutation["op"]>("insert");
  const [fields, setFields] = useState<Record<string, string>>({});
  const [nulls, setNulls] = useState<string[]>([]);
  const [batch, setBatch] = useState<Mutation[]>([]);
  const [draftVersions, setDraftVersions] = useState<SchemaVersions>({});
  const [previewCommit, setPreviewCommit] = useState(commit);
  const [useGuard, setUseGuard] = useState(true);
  const [sampleStep, setSampleStep] = useState("0");
  const [samplePreview, setSamplePreview] = useState(false);
  const [error, setError] = useState<Error>();
  const submittedSequence = useRef<string | undefined>(undefined);
  const table = tables.find((item) => item.catalog_id === tableId) ?? tables[0];
  const columns = table?.definition.columns.filter((column) =>
    op !== "delete" || column.column_id === table.definition.primary_key_column_id,
  ) ?? [];
  const invalidColumn = error instanceof ComposeFieldError ? columns.find((column) => column.column_id === error.columnId) : undefined;
  const schemaVersion = (id: string) => tables.find((item) => item.catalog_id === id)?.schema_version ?? "1";
  const staleSchema = batch.some((operation) => draftVersions[operation.table_id] !== schemaVersion(operation.table_id));

  useEffect(() => {
    if (submittedSequence.current !== undefined && submittedSequence.current === confirmedSequence) {
      submittedSequence.current = undefined;
      setBatch([]);
      setDraftVersions({});
      setSamplePreview(false);
    }
  }, [confirmedSequence]);

  function add() {
    if (!table) return;
    setError(undefined);
    try {
      if (staleSchema) throw new Error("Clear the old preview before adding more operations.");
      const change = composeMutation(table, op, fields, nulls);
      if (!batch.length) setPreviewCommit(commit);
      setBatch((previous) => [...previous, change]);
      setDraftVersions((previous) => ({ ...previous, [table.catalog_id]: schemaVersion(table.catalog_id) }));
    } catch (problem) {
      setError(problem instanceof Error ? problem : new Error("Enter valid typed values."));
    }
  }

  function previewSample() {
    const step = revenueSample.batches[Number(sampleStep)];
    if (!step || batch.length) return;
    setBatch(step.mutations);
    setDraftVersions(Object.fromEntries(step.mutations.map(({ table_id }) => [table_id, schemaVersion(table_id)])));
    setSamplePreview(true);
    setPreviewCommit(commit);
    setError(undefined);
  }

  const keys = new Set(batch.map((change) => {
    const definition = tables.find((item) => item.catalog_id === change.table_id)?.definition;
    const index = definition?.columns.findIndex((column) => column.column_id === definition.primary_key_column_id);
    return JSON.stringify([change.table_id, change.op === "delete" ? change.key : change.row[index ?? -1]]);
  }));

  return (
    <section className="panel editor">
      <h2>Batch composer</h2>
      {sample && <div className="editor">
        <label htmlFor="sample-step">Revenue sample batch</label>
        <select id="sample-step" value={sampleStep} onChange={(event) => setSampleStep(event.target.value)}>
          {revenueSample.batches.map((item, index) => <option value={index} key={item.label}>{item.label}</option>)}
        </select>
        <button type="button" disabled={busy || batch.length > 0} onClick={previewSample}>Preview sample batch</button>
      </div>}
      {table ? (
        <>
          {table.schema_version !== undefined && <p>Schema version {table.schema_version}</p>}
          <div className="editable-grid">
            <label>Source table
              <select value={table.catalog_id} onChange={(event) => {
                setTableId(event.target.value);
                setFields({});
                setNulls([]);
                setError(undefined);
              }}>
                {tables.map((item) => <option value={item.catalog_id} key={item.catalog_id}>{item.definition.name}</option>)}
              </select>
            </label>
            <label>Operation
              <select value={op} onChange={(event) => {
                setOp(event.target.value as Mutation["op"]);
                setError(undefined);
              }}>
                <option value="insert">Insert</option>
                <option value="upsert">Upsert full row</option>
                <option value="delete">Delete by key</option>
              </select>
            </label>
          </div>
          <div className="editable-grid">
            {columns.map((column) => {
              const id = "field-" + column.column_id;
              const input = fields[column.column_id] ?? "";
              const isNull = nulls.includes(column.column_id);
              const invalid = column === invalidColumn;
              const field = {
                id, value: input, disabled: isNull,
                "aria-invalid": invalid || undefined,
                "aria-describedby": invalid ? "mutation-draft-error" : undefined,
              };
              const setValue = (value: string) => {
                setFields({ ...fields, [column.column_id]: value });
                if (invalid) setError(undefined);
              };
              return <div className="typed-field" key={column.column_id}>
                <label htmlFor={id}>{column.name} <span className="cell-type">{column.type}</span></label>
                {column.type === "bool" ? (
                  <select {...field} onChange={(event) => setValue(event.target.value)}>
                    <option value="">Choose value</option>
                    <option value="true">true</option>
                    <option value="false">false</option>
                  </select>
                ) : column.type === "text" ? (
                  <textarea {...field} rows={2} spellCheck={false}
                    onChange={(event) => setValue(event.target.value)} />
                ) : (
                  <input {...field} type="text" autoComplete="off" spellCheck={false}
                    onChange={(event) => setValue(event.target.value)} />
                )}
                {column.nullable && <label className="checkbox">
                  <input type="checkbox" checked={isNull} onChange={(event) => {
                    setNulls((previous) => event.target.checked
                      ? [...previous, column.column_id] : previous.filter((key) => key !== column.column_id));
                    if (invalid) setError(undefined);
                  }} />
                  Set {column.name} to NULL
                </label>}
              </div>;
            })}
          </div>
          <button type="button" onClick={add} disabled={busy}>Add operation to preview</button>
        </>
      ) : <p>There are no source tables in the catalog.</p>}
      {error && <p className="error" role="alert"><span id="mutation-draft-error">{error.message}</span>
        {invalidColumn && <> <a href={`#field-${invalidColumn.column_id}`} onClick={(event) => {
          event.preventDefault();
          document.getElementById(`field-${invalidColumn.column_id}`)?.focus();
        }}>Go to {invalidColumn.name}</a></>}
      </p>}
      {batch.length > 0 && (
        <div className="batch-preview">
          <h3>Batch preview</h3>
          {samplePreview && <p>Fixture preview. Sample rows are uncommitted.</p>}
          {samplePreview && !sampleViewRegistered && <p>Register the revenue view before submitting sample rows.</p>}
          {staleSchema && <p role="alert">A table schema changed. Review this preview, then clear it and compose the batch with the current columns.</p>}
          <p>{batch.length} operations · {keys.size} source keys. Submit to publish the batch.</p>
          <ol>
            {batch.map((change, index) => <li key={index}>
              <strong>{change.op.toUpperCase()}</strong>{" "}
              {tables.find((item) => item.catalog_id === change.table_id)?.definition.name ?? change.table_id}{" "}
              <code>{JSON.stringify(change.op === "delete" ? change.key : change.row)}</code>
            </li>)}
          </ol>
          <label className="checkbox">
            <input type="checkbox" checked={useGuard} disabled={busy} onChange={(event) => setUseGuard(event.target.checked)} />
            Require expected commit {previewCommit}
          </label>
          {useGuard && previewCommit !== commit && (
            <button type="button" disabled={busy} onClick={() => setPreviewCommit(commit)}>Use current commit {commit}</button>
          )}
          {sequence && <p>Producer sequence <span className="numeric">{sequence}</span></p>}
          <div className="editor-actions">
            <button type="button" className="primary"
              disabled={!canSubmit || busy || staleSchema || (samplePreview && !sampleViewRegistered) ||
                (useGuard && previewCommit !== commit)}
              onClick={() => {
                submittedSequence.current = sequence;
                const versions = Object.fromEntries(Object.entries(draftVersions).filter(([, version]) => version !== "1"));
                void submit(batch, useGuard ? previewCommit : null, Object.keys(versions).length ? versions : undefined);
              }}>Submit batch</button>
            <button type="button" disabled={busy} onClick={() => {
              submittedSequence.current = undefined;
              setBatch([]);
              setDraftVersions({});
              setSamplePreview(false);
            }}>Clear preview</button>
          </div>
        </div>
      )}
    </section>
  );
}
