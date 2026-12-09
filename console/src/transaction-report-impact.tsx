import type { CatalogView, ReportImpact } from "./client.ts";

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

export function TransactionReportImpact({ report, impact }: { report?: CatalogView; impact?: ReportImpact }) {
  if (!report || !impact || report.view_id !== impact.view_id || report.generation !== impact.generation) return null;
  const { changed_distinct_rows: changed, added_multiplicity: added, removed_multiplicity: removed } = impact;
  const rows = (count: string) => `${count} ${count === "1" ? "row" : "rows"}`;
  return <div role="status">
    <strong>{report.name}</strong>
    <p>{changed === "0" ? "The report would stay the same."
      : `${changed} distinct result ${changed === "1" ? "row" : "rows"} changed. ${rows(added)} added and ${rows(removed)} removed, counting duplicates.`}</p>
  </div>;
}
