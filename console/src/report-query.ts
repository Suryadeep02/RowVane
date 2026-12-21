import { validInt64, validText } from "./client.ts";
import type { CatalogTable, InputColumn, SourceSummary } from "./client.ts";

export type ReportQuery =
  | { kind: "rows"; columns: string[]; distinct?: boolean }
  | { kind: "count"; group?: string }
  | { kind: ReportAggregateKind; column: string; group?: string }
  | { kind: "rolling_count"; column: string; horizon: string; future: string }
  | ({ column: string; width: string; lateness: string; retention: string; group?: string } & (
    { kind: "window_count" } | { kind: "window_sum"; measure: string }));

const FILTER_OPERATORS = {
  eq: { label: "Equals", sql: "=", takesValue: true },
  ne: { label: "Does not equal", sql: "<>", takesValue: true },
  lt: { label: "Less than", sql: "<", takesValue: true },
  le: { label: "At most", sql: "<=", takesValue: true },
  gt: { label: "Greater than", sql: ">", takesValue: true },
  ge: { label: "At least", sql: ">=", takesValue: true },
  is_null: { label: "Is NULL", sql: "IS NULL", takesValue: false },
  is_not_null: { label: "Is not NULL", sql: "IS NOT NULL", takesValue: false },
} as const;

export const REPORT_AGGREGATES = {
  sum: { label: "Sum a column", field: "Sum column", name: "SUM", alias: "total", numeric: true, capability: "base" },
  avg: { label: "Average a column", field: "Average column", name: "AVG", alias: "average", numeric: true, capability: "decimal" },
  count_distinct: { label: "Count distinct values", field: "Count distinct column", name: "COUNT", alias: "distinct_count", numeric: false, capability: "counted" },
  min: { label: "Find the minimum", field: "Minimum column", name: "MIN", alias: "minimum", numeric: false, capability: "counted" },
  max: { label: "Find the maximum", field: "Maximum column", name: "MAX", alias: "maximum", numeric: false, capability: "counted" },
} as const;

export type ReportAggregateKind = keyof typeof REPORT_AGGREGATES;
export const MAX_REPORT_FILTERS = 4;
const MAX_DRAFT_BYTES = 32 * 1024;
type FilterOperator = keyof typeof FILTER_OPERATORS;

export type ReportFilter = {
  column: string;
  operator: FilterOperator;
  value?: string;
};

export type ReportSide = "left" | "right";
export type JoinField = { side: ReportSide; id: string };
export type ReportRelationship = { join: "inner" | "left"; leftKey: string; rightKey: string };
export type JoinedReportQuery =
  | { kind: "rows"; columns: JoinField[] }
  | { kind: "count"; group?: JoinField }
  | { kind: "sum"; column: string; group?: JoinField };

export function reportFilterOptions(column: InputColumn) {
  const operators: FilterOperator[] = [];
  if (column.type === "int64" || column.type === "text" || column.type === "bool") operators.push("eq", "ne");
  if (column.type === "int64") operators.push("lt", "le", "gt", "ge");
  if (column.nullable) operators.push("is_null", "is_not_null");
  return operators.map((operator) => ({ operator, ...FILTER_OPERATORS[operator] }));
}

function quoteIdentifier(name: string) {
  return '"' + name.replaceAll('"', '""') + '"';
}

export function reportFilterSql(column: InputColumn, filter: ReportFilter, field = quoteIdentifier(column.name)): string | undefined {
  const choice = reportFilterOptions(column).find((option) => option.operator === filter.operator);
  if (!choice) return;
  if (!choice.takesValue) return field + " " + choice.sql;
  const value = filter.value;
  if (value === undefined) return;
  let literal: string;
  if (column.type === "int64" && validInt64(value)) {
    literal = value;
  } else if (column.type === "bool" && (value === "true" || value === "false")) {
    literal = value.toUpperCase();
  } else if (column.type === "text" && !value.includes("\0") && validText(value)) {
    literal = "'" + value.replaceAll("'", "''") + "'";
  } else {
    return;
  }
  return field + " " + choice.sql + " " + literal;
}

function reportWhere(filters: readonly ReportFilter[], resolve: (id: string) => { column: InputColumn; field?: string } | undefined) {
  if (filters.length > MAX_REPORT_FILTERS) return;
  const predicates: string[] = [];
  for (const filter of filters) {
    const resolved = resolve(filter.column);
    const predicate = resolved && reportFilterSql(resolved.column, filter, resolved.field);
    if (!predicate) return;
    predicates.push(predicate);
  }
  return predicates.length ? " WHERE " + predicates.join(" AND ") : "";
}

function draftWithinLimit(sql: string): string | undefined {
  if (new TextEncoder().encode(sql).byteLength <= MAX_DRAFT_BYTES) return sql;
}

const tableAliases = { left: "left_table", right: "right_table" };
const joinSides = ["left", "right"] as const;
const fieldKey = ({ side, id }: JoinField) => side + ":" + id;

export function joinedFilterColumn(column: InputColumn, side: ReportSide, join: ReportRelationship["join"]): InputColumn {
  return { ...column, column_id: fieldKey({ side, id: column.column_id }),
    nullable: column.nullable || (join === "left" && side === "right") };
}

function qualified(side: ReportSide, name: string): string {
  return tableAliases[side] + "." + quoteIdentifier(name);
}

export function joinedReportSql(
  left: CatalogTable, right: CatalogTable, relationship: ReportRelationship, query: JoinedReportQuery,
  filters: readonly ReportFilter[] = [],
): string | undefined {
  if (left.catalog_id === right.catalog_id || (relationship.join !== "inner" && relationship.join !== "left")) return;
  const leftKey = left.definition.columns.find((column) => column.column_id === relationship.leftKey);
  const rightKey = right.definition.columns.find((column) => column.column_id === relationship.rightKey);
  if (!leftKey || !rightKey || leftKey.type !== rightKey.type) return;
  const inputs = { left, right };
  const fields = joinSides.flatMap((side) => inputs[side].definition.columns.map((column) => ({ side, column })));
  const where = reportWhere(filters, (id) => {
    const match = fields.find(({ side, column }) => fieldKey({ side, id: column.column_id }) === id);
    if (match) return { column: joinedFilterColumn(match.column, match.side, relationship.join),
      field: qualified(match.side, match.column.name) };
  });
  if (where === undefined) return;
  const from = " FROM " + quoteIdentifier(left.definition.name) + " AS " + tableAliases.left
    + (relationship.join === "inner" ? " INNER JOIN " : " LEFT JOIN ")
    + quoteIdentifier(right.definition.name) + " AS " + tableAliases.right
    + " ON " + qualified("left", leftKey.name) + " = " + qualified("right", rightKey.name) + where;
  if (query.kind !== "rows") {
    const measure = query.kind === "sum" && left.definition.columns.find((column) => column.column_id === query.column);
    if (query.kind === "sum" && (!measure || !isReportMeasure(measure))) return;
    const expression = measure ? "SUM(" + qualified("left", measure.name) + ")" : "COUNT(*)";
    const outputName = measure ? "total" : "row_count";
    if (!query.group) return draftWithinLimit("SELECT " + expression + " AS " + quoteIdentifier(outputName) + from);
    const { side, id } = query.group;
    const group = fields.find((field) => field.side === side && field.column.column_id === id)?.column;
    if (!group) return;
    const dimension = qualified(side, group.name);
    const alias = group.name === outputName ? outputName + "_value" : outputName;
    return draftWithinLimit("SELECT " + dimension + " AS " + quoteIdentifier(group.name)
      + ", " + expression + " AS " + quoteIdentifier(alias) + from + " GROUP BY " + dimension);
  }

  const selected = new Set(query.columns.map(fieldKey));
  const projected = fields.filter(({ side, column }) => selected.has(fieldKey({ side, id: column.column_id })));
  if (!selected.size || selected.size !== query.columns.length || projected.length !== selected.size) return;
  const counts = new Map<string, number>();
  for (const { column } of projected) counts.set(column.name, (counts.get(column.name) ?? 0) + 1);
  const names = new Set(projected.filter(({ column }) => counts.get(column.name) === 1).map(({ column }) => column.name));
  const projection = projected.map(({ side, column }) => {
    let name = column.name;
    if (counts.get(name)! > 1) {
      name = side + "_" + name;
      while (names.has(name)) name += "_";
      names.add(name);
    }
    return qualified(side, column.name) + " AS " + quoteIdentifier(name);
  });
  return draftWithinLimit("SELECT " + projection.join(", ") + from);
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
  if (/^(?:0|[1-9][0-9]{0,13})$/.exec(seconds)?.[0] !== seconds) return;
  const micros = BigInt(seconds) * 1_000_000n;
  if (micros <= 18_446_744_073_709_551_615n) return micros;
}

export function reportSql(table: CatalogTable, query: ReportQuery, filters: readonly ReportFilter[] = []): string | undefined {
  const { name, columns } = table.definition;
  if ((query.kind === "window_count" || query.kind === "window_sum") && filters.length) return;
  const where = reportWhere(filters, (id) => {
    const column = columns.find((candidate) => candidate.column_id === id);
    if (column) return { column };
  });
  if (where === undefined) return;
  const from = " FROM " + quoteIdentifier(name) + where;
  if (query.kind === "rows") {
    const selected = new Set(query.columns);
    const projected = columns.filter((column) => selected.has(column.column_id));
    if (!selected.size || selected.size !== query.columns.length || selected.size !== projected.length) return;
    return draftWithinLimit((query.distinct ? "SELECT DISTINCT " : "SELECT ")
      + projected.map((column) => quoteIdentifier(column.name)).join(", ") + from);
  }

  if (query.kind === "window_count" || query.kind === "window_sum" || query.kind === "rolling_count") {
    const timestamp = columns.find((column) => column.column_id === query.column);
    if (!timestamp || !isWindowTimestamp(timestamp)) return;
    if (query.kind === "rolling_count") {
      const horizon = secondsToMicros(query.horizon);
      const future = secondsToMicros(query.future);
      if (horizon === undefined || horizon === 0n || future === undefined) return;
      const predicate = "ROLLING_LAST(" + quoteIdentifier(timestamp.name) + ", " + horizon + ", " + future + ")";
      return draftWithinLimit('SELECT COUNT(*) AS "row_count"' + from + (where ? " AND " : " WHERE ") + predicate);
    }
    const width = secondsToMicros(query.width);
    const lateness = secondsToMicros(query.lateness);
    const retention = secondsToMicros(query.retention);
    if (width === undefined || width === 0n || width > 9_223_372_036_854_775_807n ||
        lateness === undefined || retention === undefined || retention < lateness) return;
    const key = "TUMBLE_START(" + quoteIdentifier(timestamp.name) + ", " + width + ", 0, " + lateness + ", " + retention + ")";
    const group = columns.find((column) => column.column_id === query.group);
    if (query.group !== undefined && !group) return;
    let expression = "COUNT(*)";
    let alias = "row_count";
    if (query.kind === "window_sum") {
      const measure = columns.find((column) => column.column_id === query.measure);
      if (!measure || !isReportMeasure(measure)) return;
      expression = "SUM(" + quoteIdentifier(measure.name) + ")";
      alias = "total";
    }
    const windowAlias = group?.name === "window_start" ? "window_start_value" : "window_start";
    if (group?.name === alias) alias += "_value";
    const dimension = group ? ", " + quoteIdentifier(group.name) : "";
    return draftWithinLimit("SELECT " + key + " AS " + quoteIdentifier(windowAlias) + dimension
      + ", " + expression + " AS " + quoteIdentifier(alias) + from + " GROUP BY " + key + dimension);
  }

  const group = columns.find((column) => column.column_id === query.group);
  if (query.group !== undefined && !group) return;
  let expression = "COUNT(*)";
  let alias = "row_count";
  if (query.kind !== "count") {
    const aggregate = REPORT_AGGREGATES[query.kind];
    const measure = columns.find((column) => column.column_id === query.column);
    if (!measure || (aggregate.numeric && !isReportMeasure(measure))) return;
    const argument = (query.kind === "count_distinct" ? "DISTINCT " : "") + quoteIdentifier(measure.name);
    expression = aggregate.name + "(" + argument + ")";
    alias = aggregate.alias;
  }
  if (group?.name === alias) alias += "_value";
  const aggregate = expression + " AS " + quoteIdentifier(alias);
  if (!group) return draftWithinLimit("SELECT " + aggregate + from);
  const dimension = quoteIdentifier(group.name);
  return draftWithinLimit("SELECT " + dimension + ", " + aggregate + from + " GROUP BY " + dimension);
}
