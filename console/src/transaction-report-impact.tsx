import type { CatalogView, ReportImpact, ReportRowsPreview } from "./client.ts";
import { CellValue } from "./cell-value.tsx";

export function TransactionReportPicker({ reports, selected, onSelect, disabled }: {
  reports: CatalogView[];
  selected?: CatalogView;
  onSelect: (viewId: string) => void;
  disabled: boolean;
}) {
  if (!reports.length) return null;
  return <label className="typed-field">Report for this check
    <select value={selected?.view_id ?? ""} onChange={(event) => onSelect(event.target.value)} disabled={disabled}>
      <option value="">No report</option>
      {reports.map((view) => <option key={view.view_id} value={view.view_id}>{view.name}</option>)}
    </select>
  </label>;
}

export function TransactionReportImpact({ report, impact, preview }: { report?: CatalogView; impact?: ReportImpact; preview?: ReportRowsPreview }) {
  if (!report || !impact || report.view_id !== impact.view_id || report.generation !== impact.generation) return null;
  const { changed_distinct_rows: changed, added_multiplicity: added, removed_multiplicity: removed } = impact;
  const rows = (count: string) => `${count} ${count === "1" ? "row" : "rows"}`;
  return <div>
    <div role="status">
    <strong>{report.name}</strong>
    <p>{changed === "0" ? "The report would stay the same."
      : `${changed} distinct result ${changed === "1" ? "row" : "rows"} changed. ${rows(added)} added and ${rows(removed)} removed, counting duplicates.`}</p>
    </div>
    {preview && preview.rows.length > 0 && <div className="table-scroll" tabIndex={0} role="region" aria-label="Proposed report row changes">
      <table>
        <caption>Proposed report row changes</caption>
        <thead><tr><th scope="col">Change</th><th scope="col">Multiplicity</th>
          {preview.columns.map((column) => <th scope="col" key={column.name}>{column.name}</th>)}
        </tr></thead>
        <tbody>{preview.rows.map((row, index) => <tr key={index}>
          <th scope="row">{row.delta.startsWith("-") ? "Removed" : "Added"}</th>
          <td className="numeric">{row.delta.startsWith("-") ? row.delta.slice(1) : row.delta}</td>
          {row.values.map((cell, cellIndex) => <td key={cellIndex}><CellValue cell={cell} /></td>)}
        </tr>)}</tbody>
      </table>
    </div>}
    {preview?.truncated && <p>Showing {preview.rows.length} of {changed} changed rows within the preview limit. The totals above cover every change.</p>}
  </div>;
}
