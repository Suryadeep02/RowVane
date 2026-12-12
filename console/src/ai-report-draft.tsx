import { useState } from "react";
import { AI_SCHEMA_MAX_TABLES, aiReportSchemaBlob } from "./ai-report-schema.ts";
import type { CatalogTable } from "./client.ts";
import { downloadDraftBlob } from "./sql-draft-file.ts";

export function AiReportDraft({ tables, encrypted }: { tables: CatalogTable[]; encrypted: boolean }) {
  const [selection, setSelection] = useState(new Map<string, string[]>());
  const [message, setMessage] = useState("");
  const selected = tables.filter(({ catalog_id }) => selection.has(catalog_id));
  if (!tables.length) return null;

  function selectTable(id: string, checked: boolean) {
    const updated = new Map(selection);
    if (checked) updated.set(id, []);
    else updated.delete(id);
    setSelection(updated);
    setMessage("");
  }

  function selectColumn(table: string, column: string, checked: boolean) {
    const included = selection.get(table) ?? [];
    setSelection(new Map(selection).set(table, checked ? [...included, column] : included.filter((id) => id !== column)));
    setMessage("");
  }

  function download() {
    if (encrypted && !window.confirm("Download the selected table schemas as an unencrypted file?")) return;
    try {
      downloadDraftBlob(aiReportSchemaBlob(tables, selection), "rowvane-report-schema.json");
      setMessage("Downloaded the selected table schemas.");
    } catch (error) {
      setMessage(error instanceof Error ? error.message : "Could not download the table schemas.");
    }
  }

  return <details className="ai-report-draft">
    <summary>Draft SQL with AI</summary>
    <p>Choose the tables and columns your report needs. Each selected table includes its primary key.</p>
    <fieldset>
      <legend>Tables for the draft</legend>
      {tables.map(({ catalog_id, definition }) => {
        const checked = selection.has(catalog_id);
        return <label key={catalog_id} className="checkbox">
          <input type="checkbox" checked={checked} disabled={!checked && selected.length >= AI_SCHEMA_MAX_TABLES}
            onChange={(event) => selectTable(catalog_id, event.target.checked)} /> {definition.name}
        </label>;
      })}
    </fieldset>
    {selected.map(({ catalog_id, definition }) => <fieldset key={catalog_id}>
      <legend>Columns in {definition.name}</legend>
      {definition.columns.map(({ column_id, name }) => {
        const primary = column_id === definition.primary_key_column_id;
        return <label className="checkbox" key={column_id}>
          <input type="checkbox" checked={primary || selection.get(catalog_id)?.includes(column_id) === true}
            disabled={primary} onChange={(event) => selectColumn(catalog_id, column_id, event.target.checked)} />
          {primary ? `${name} (primary key)` : name}
        </label>;
      })}
    </fieldset>)}
    <div className="editor-actions">
      <button type="button" disabled={!selected.length} onClick={download}>Download table schemas</button>
    </div>
    {message && <p role="status">{message}</p>}
    <p>Use <code>examples/draft_report.py</code> with this file and your question. Open the returned draft below to review and preview it.</p>
  </details>;
}
