import { validIdentifier, validInputType } from "./client.ts";
import type { CatalogTable, InputColumn } from "./client.ts";
import type { CsvReview } from "./csv-import-review.ts";
import { isReportMeasure, reportSql } from "./report-query.ts";

const PROFILE_KIND = "rowvane-csv-snapshot-profile-v1";
const PROFILE_ISSUES_KIND = "rowvane-csv-snapshot-profile-v2";
const PROFILE_BYTES = 256 * 1024;
const SCHEMA_BYTES = 64 * 1024;
const MAX_ROWS = 100_000;
const MAX_CSV_BYTES = 16 * 1024 * 1024;
const MAX_KEY_ISSUES = 20;

type ProfileColumn = {
  name: string;
  suggested_type: InputColumn["type"];
  nullable: boolean;
  null_rows: string;
  empty_rows: string;
};

type KeyPosition = { line: string; byte_offset: string };
type KeyIssue = KeyPosition & (
  { kind: "null" | "empty" } | { kind: "duplicate" | "empty_duplicate"; first_occurrence: KeyPosition }
);
type ProfileKey = { column: string; null_rows: string; empty_rows: string; duplicate_rows: string };

export type CsvProfile = {
  total_rows: string;
  table_name: string;
  primary_key: ProfileKey;
  columns: ProfileColumn[];
} & ({ kind: typeof PROFILE_KIND } | {
  kind: typeof PROFILE_ISSUES_KIND; key_issues: KeyIssue[]; key_issues_truncated: boolean;
});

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
  if (typeof value !== "string" || value.length > String(limit).length ||
      /^(?:0|[1-9][0-9]*)$/.exec(value)?.[0] !== value || Number(value) > limit) throw invalidProfile();
  return value;
}

function position(value: Record<string, unknown>): KeyPosition {
  const line = count(value.line, MAX_CSV_BYTES);
  const byte_offset = count(value.byte_offset, MAX_CSV_BYTES - 1);
  // The header has at least one byte and each preceding physical line has an LF.
  if (Number(line) < 2 || Number(line) > Number(byte_offset)) throw invalidProfile();
  return { line, byte_offset };
}

function before(first: KeyPosition, second: KeyPosition) {
  const lines = Number(second.line) - Number(first.line);
  return lines > 0 && Number(second.byte_offset) - Number(first.byte_offset) >= lines;
}

function readKeyIssues(raw: unknown, truncated: unknown, key: ProfileKey, rows: number): KeyIssue[] {
  const empty = Number(key.empty_rows);
  const repeatedEmpty = Math.max(0, empty - 1);
  const expected = { null: Number(key.null_rows), empty: Number(empty > 0),
    duplicate: Number(key.duplicate_rows) - repeatedEmpty, empty_duplicate: repeatedEmpty };
  const total = Object.values(expected).reduce((sum, value) => sum + value, 0);
  const distinctNonempty = rows - total;
  if (expected.duplicate < 0 || distinctNonempty < Number(expected.duplicate > 0) ||
      !Array.isArray(raw) || raw.length !== Math.min(total, MAX_KEY_ISSUES) ||
      truncated !== (total > MAX_KEY_ISSUES)) throw invalidProfile();
  const issues: KeyIssue[] = [];
  const originals = new Map<string, KeyPosition>();
  let firstEmpty: KeyPosition | undefined;
  for (const item of raw) {
    const kind: unknown = item?.kind;
    if (kind !== "null" && kind !== "empty" && kind !== "duplicate" && kind !== "empty_duplicate") throw invalidProfile();
    if (--expected[kind] < 0) throw invalidProfile();
    const repeated = kind === "duplicate" || kind === "empty_duplicate";
    const value = fields(item, repeated ? ["kind", "line", "byte_offset", "first_occurrence"] : ["kind", "line", "byte_offset"]);
    const location = position(value);
    const latest = issues.at(-1);
    if (latest && !before(latest, location)) throw invalidProfile();
    if (kind === "duplicate" || kind === "empty_duplicate") {
      const first = position(fields(value.first_occurrence, ["line", "byte_offset"]));
      if (!before(first, location)) throw invalidProfile();
      if (kind === "empty_duplicate") {
        if (!firstEmpty || first.line !== firstEmpty.line || first.byte_offset !== firstEmpty.byte_offset) throw invalidProfile();
      } else {
        originals.set(`${first.line}:${first.byte_offset}`, first);
      }
      issues.push({ kind, ...location, first_occurrence: first });
    } else {
      if (kind === "empty") firstEmpty = location;
      issues.push({ kind, ...location });
    }
  }
  // Several duplicates may refer to one original, but originals and affected rows are disjoint.
  if (originals.size > distinctNonempty) throw invalidProfile();
  const records = [...issues, ...originals.values()].sort((a, b) => Number(a.line) - Number(b.line));
  for (const [index, record] of records.entries()) {
    const previous = records[index - 1];
    if (previous && !before(previous, record)) throw invalidProfile();
  }
  return issues;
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
  const hasIssues = document && typeof document === "object" && "kind" in document && document.kind === PROFILE_ISSUES_KIND;
  const baseFields = ["kind", "total_rows", "table_name", "primary_key", "columns"];
  const result = fields(document, hasIssues ? [...baseFields, "key_issues", "key_issues_truncated"] : baseFields);
  const { kind, table_name } = result;
  if ((kind !== PROFILE_KIND && kind !== PROFILE_ISSUES_KIND) || !validIdentifier(table_name) || !Array.isArray(result.columns)) throw invalidProfile();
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
  const primary_key = { column: key.column, null_rows: keyNulls, empty_rows: keyEmpty, duplicate_rows };
  const base = { total_rows, table_name, primary_key, columns };
  if (kind === PROFILE_KIND) return { kind, ...base };
  const key_issues = readKeyIssues(result.key_issues, result.key_issues_truncated, primary_key, rows);
  return { kind, ...base, key_issues, key_issues_truncated: result.key_issues_truncated === true };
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
