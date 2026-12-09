import type { CatalogTable, InputColumn, SourceSummary } from "./client.ts";

export type ReportQuery =
  | { kind: "rows"; columns: string[] }
  | { kind: "count"; group?: string }
  | { kind: "sum"; column: string; group?: string }
  | { kind: "window_count"; column: string; width: string; lateness: string; retention: string };

function quoteIdentifier(name: string) {
  return '"' + name.replaceAll('"', '""') + '"';
}

export function isReportMeasure(column: InputColumn) {
  return column.type === "int64" || column.type.startsWith("decimal(");
}

export function isWindowTimestamp(column: InputColumn) {
  return column.type === "timestamp_utc" && !column.nullable;
}

export function windowReportTables(
  tables: CatalogTable[],
  sources: Pick<SourceSummary, "table_id" | "schema_version">[],
) {
  const versions = new Map(sources.map((source) => [source.table_id, source.schema_version]));
  return tables.filter((table) => versions.get(table.catalog_id) === (table.schema_version ?? "1")
    && table.definition.columns.some(isWindowTimestamp));
}

function secondsToMicros(seconds: string) {
  if (!/^(?:0|[1-9][0-9]{0,13})$/.test(seconds)) return;
  const micros = BigInt(seconds) * 1_000_000n;
  if (micros <= 18_446_744_073_709_551_615n) return micros;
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

  if (query.kind === "window_count") {
    const timestamp = columns.find((column) => column.column_id === query.column);
    if (!timestamp || !isWindowTimestamp(timestamp)) return;
    const width = secondsToMicros(query.width);
    const lateness = secondsToMicros(query.lateness);
    const retention = secondsToMicros(query.retention);
    if (width === undefined || width === 0n || width > 9_223_372_036_854_775_807n ||
        lateness === undefined || retention === undefined || retention < lateness) return;
    const key = "TUMBLE_START(" + quoteIdentifier(timestamp.name) + ", " + width + ", 0, " + lateness + ", " + retention + ")";
    return 'SELECT ' + key + ' AS "window_start", COUNT(*) AS "row_count"' + from + " GROUP BY " + key;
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
