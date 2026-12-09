import type { CatalogTable, InputColumn } from "./client.ts";

export type ReportQuery =
  | { kind: "rows"; columns: string[] }
  | { kind: "count"; group?: string }
  | { kind: "sum"; column: string; group?: string };

function quoteIdentifier(name: string) {
  return '"' + name.replaceAll('"', '""') + '"';
}

export function isReportMeasure(column: InputColumn) {
  return column.type === "int64" || column.type.startsWith("decimal(");
}

export function reportSql(table: CatalogTable, query: ReportQuery): string | undefined {
  const { name, columns } = table.definition;
  const from = " FROM " + quoteIdentifier(name);
  if (query.kind === "rows") {
    const selected = new Set(query.columns);
    const projected = columns.filter((column) => selected.has(column.column_id));
    if (!selected.size || selected.size !== query.columns.length || selected.size !== projected.length) return;
    return "SELECT " + projected.map((column) => quoteIdentifier(column.name)).join(", ") + from;
  }

  const group = columns.find((column) => column.column_id === query.group);
  if (query.group !== undefined && !group) return;
  let expression = "COUNT(*)";
  let alias = "row_count";
  if (query.kind === "sum") {
    const measure = columns.find((column) => column.column_id === query.column);
    if (!measure || !isReportMeasure(measure)) return;
    expression = "SUM(" + quoteIdentifier(measure.name) + ")";
    alias = "total";
  }
  if (group?.name === alias) alias += "_value";
  const aggregate = expression + " AS " + quoteIdentifier(alias);
  if (!group) return "SELECT " + aggregate + from;
  const dimension = quoteIdentifier(group.name);
  return "SELECT " + dimension + ", " + aggregate + from + " GROUP BY " + dimension;
}
