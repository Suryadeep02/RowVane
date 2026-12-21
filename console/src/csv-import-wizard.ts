import { validIdentifier, validInputType } from "./client.ts";
import type { CatalogTable, InputColumn } from "./client.ts";
import type { CsvReview } from "./csv-import-review.ts";
import { isReportMeasure, reportSql } from "./report-query.ts";

const PROFILE_KIND = "rowvane-csv-snapshot-profile-v1";
const PROFILE_BYTES = 256 * 1024;
const SCHEMA_BYTES = 64 * 1024;
const MAX_ROWS = 100_000;

type ProfileColumn = {
  name: string;
  suggested_type: InputColumn["type"];
  nullable: boolean;
  null_rows: string;
  empty_rows: string;
};

export type CsvProfile = {
  kind: typeof PROFILE_KIND;
  total_rows: string;
  table_name: string;
  primary_key: { column: string; null_rows: string; empty_rows: string; duplicate_rows: string };
  columns: ProfileColumn[];
};

export type CsvColumnChoice = { name: string; type: string; nullable: boolean };

function invalidProfile() {
  return new Error("Choose a valid RowVane CSV profile created by profile-csv-snapshot.");
}

function fields(value: unknown, keys: readonly string[]): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value) ||
      Object.keys(value).length !== keys.length || !keys.every((key) => Object.hasOwn(value, key))) throw invalidProfile();
  return value as Record<string, unknown>;
}

function count(value: unknown, limit: number): string {
  if (typeof value !== "string" || value.length > 6 ||
      /^(?:0|[1-9][0-9]*)$/.exec(value)?.[0] !== value || Number(value) > limit) throw invalidProfile();
  return value;
}

export async function readCsvProfile(file: Pick<Blob, "size" | "arrayBuffer">): Promise<CsvProfile> {
  if (!file.size || file.size > PROFILE_BYTES) throw new Error("Choose a CSV profile file between 1 byte and 256 KiB.");
  const bytes = await file.arrayBuffer();
  if (bytes.byteLength !== file.size) throw invalidProfile();
  let document: unknown;
  try {
    document = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch {
    throw invalidProfile();
  }
  const result = fields(document, ["kind", "total_rows", "table_name", "primary_key", "columns"]);
  const { kind, table_name } = result;
  if (kind !== PROFILE_KIND || !validIdentifier(table_name) || !Array.isArray(result.columns)) throw invalidProfile();
  const total_rows = count(result.total_rows, MAX_ROWS);
  const rows = Number(total_rows);
  const key = fields(result.primary_key, ["column", "null_rows", "empty_rows", "duplicate_rows"]);
  if (!validIdentifier(key.column)) throw invalidProfile();
  const keyNulls = count(key.null_rows, rows);
  const keyEmpty = count(key.empty_rows, rows);
  const duplicate_rows = count(key.duplicate_rows, Math.max(0, rows - Number(keyNulls) - 1));

  const columns = result.columns.map((value: unknown): ProfileColumn => {
    const { name, suggested_type, nullable, null_rows: nulls, empty_rows: empty } = fields(value,
      ["name", "suggested_type", "nullable", "null_rows", "empty_rows"]);
    if (!validIdentifier(name) || !validInputType(suggested_type) || typeof nullable !== "boolean") throw invalidProfile();
    const null_rows = count(nulls, rows);
    const empty_rows = count(empty, rows);
    const isKey = name === key.column;
    if (Number(null_rows) + Number(empty_rows) > rows || nullable !== (!isKey && (null_rows !== "0" || rows === 0))) throw invalidProfile();
    if (isKey && (null_rows !== keyNulls || empty_rows !== keyEmpty ||
        (suggested_type !== "int64" && suggested_type !== "text"))) throw invalidProfile();
    return { name, suggested_type, nullable, null_rows, empty_rows };
  });
  const names = new Set(columns.map((column) => column.name));
  if (!names.has(key.column) || names.size !== columns.length) throw invalidProfile();
  return { kind, total_rows, table_name,
    primary_key: { column: key.column, null_rows: keyNulls, empty_rows: keyEmpty, duplicate_rows }, columns };
}

export function suggestedCsvColumns(profile: CsvProfile): CsvColumnChoice[] {
  return profile.columns.map(({ name, suggested_type, nullable }) => ({ name, type: suggested_type, nullable }));
}

export function buildCsvSchema(profile: CsvProfile, primary_key: string, columns: readonly CsvColumnChoice[]) {
  if (primary_key !== profile.primary_key.column) throw new Error("Run profile-csv-snapshot again for the selected key.");
  const { null_rows, empty_rows, duplicate_rows } = profile.primary_key;
  if (null_rows !== "0" || empty_rows !== "0" || duplicate_rows !== "0") {
    throw new Error("Fix the primary key problems in your CSV, then profile it again.");
  }
  if (columns.length !== profile.columns.length) throw new Error("Keep all CSV columns in their original order.");
  const schemaColumns = columns.map(({ name, type, nullable }, index) => {
    const original = profile.columns[index];
    if (!original || name !== original.name) throw new Error("Keep all CSV columns in their original order.");
    if (!validInputType(type)) throw new Error("Choose a supported column type for " + name + ".");
    if (name === primary_key && (nullable || (type !== "text" && type !== "int64"))) {
      throw new Error("The primary key must be non-null text or int64.");
    }
    if (!nullable && original.null_rows !== "0") throw new Error(name + " contains NULL values. Allow NULL or correct and re-profile the CSV.");
    return { name, type, nullable };
  });
  const schema = { name: profile.table_name, primary_key, columns: schemaColumns };
  if (new TextEncoder().encode(JSON.stringify(schema, null, 2) + "\n").byteLength > SCHEMA_BYTES) {
    throw new Error("The schema exceeds RowVane's 64 KiB schema limit.");
  }
  return schema;
}

export function firstCsvReport(review: Pick<CsvReview, "table_id" | "table_name" | "primary_key" | "columns">, group: string, measure: string) {
  const table: CatalogTable = { operation: "create_table", catalog_id: review.table_id, definition: {
    name: review.table_name, primary_key_column_id: review.primary_key,
    columns: review.columns.map((column) => ({ ...column, column_id: column.name })),
  } };
  return reportSql(table, measure ? { kind: "sum", column: measure, group: group || undefined } : { kind: "count", group: group || undefined });
}

export function csvReportMeasures(review: CsvReview) {
  return review.columns.filter((column) => isReportMeasure({ ...column, column_id: column.name }));
}
