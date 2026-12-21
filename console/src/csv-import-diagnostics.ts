import { validDigest, validIdentifier, validInputType } from "./client.ts";
import type { InputColumn } from "./client.ts";
import { matchesFileDigest } from "./csv-import-review.ts";

const KIND = "rowvane-csv-snapshot-diagnostics-v1";
const CSV_BYTES = 16 * 1024 * 1024;
const SCHEMA_BYTES = 64 * 1024;
const REPORT_BYTES = 256 * 1024;
const ROWS_LIMIT = 100_000;
const ISSUE_LIMIT = 20;

type LocalFile = Pick<Blob, "size" | "arrayBuffer">;
type DiagnosticColumn = Omit<InputColumn, "column_id"> & { invalid_cells: string };
type IssueKind = "invalid_type" | "null_not_allowed" | "value_limit";
type CellIssue = { kind: IssueKind; column: string; line: string; byte_offset: string };

export type CsvDiagnostics = {
  kind: typeof KIND;
  file_sha256: string;
  file_bytes: string;
  schema_sha256: string;
  schema_bytes: string;
  table_name: string;
  primary_key: string;
  columns: DiagnosticColumn[];
  total_rows: string;
  invalid_rows: string;
  invalid_cells: string;
  issues: CellIssue[];
  issues_truncated: boolean;
};

function invalid(): Error {
  return new Error("Choose a valid RowVane CSV diagnostic created by diagnose-csv-snapshot.");
}

function fields(value: unknown, keys: readonly string[]): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value) || Object.keys(value).length !== keys.length ||
      !keys.every((key) => Object.hasOwn(value, key))) throw invalid();
  return value as Record<string, unknown>;
}

function count(value: unknown, maximum: number): string {
  if (typeof value !== "string" || value.length > String(maximum).length ||
      /^(?:0|[1-9][0-9]*)$/.exec(value)?.[0] !== value || Number(value) > maximum) throw invalid();
  return value;
}

function parseJson(bytes: ArrayBuffer): { document: unknown; fieldCount: number } {
  try {
    const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
    const document: unknown = JSON.parse(text);
    // Count all properties before JSON.parse's collapse of repeated names. Both
    // formats have a fixed shape after validation, including every nested field.
    let fieldCount = 0;
    for (const token of text.matchAll(/"(?:[^"\\]|\\.)*"[ \t\r\n]*(:)?/gs)) if (token[1]) fieldCount++;
    return { document, fieldCount };
  } catch {
    throw invalid();
  }
}

export async function readCsvDiagnostics(file: LocalFile): Promise<CsvDiagnostics> {
  if (!file.size || file.size > REPORT_BYTES) throw new Error("Choose a CSV diagnostic between 1 byte and 256 KiB.");
  const bytes = await file.arrayBuffer();
  if (bytes.byteLength !== file.size) throw invalid();
  const { document, fieldCount } = parseJson(bytes);
  const keys = ["kind", "file_sha256", "file_bytes", "schema_sha256", "schema_bytes", "table_name", "primary_key",
    "columns", "total_rows", "invalid_rows", "invalid_cells", "issues", "issues_truncated"];
  const value = fields(document, keys);
  const { kind, file_sha256, schema_sha256, table_name, primary_key, issues_truncated } = value;
  if (kind !== KIND || !validDigest(file_sha256) || !validDigest(schema_sha256) || !validIdentifier(table_name) ||
      !validIdentifier(primary_key) || !Array.isArray(value.columns) || !Array.isArray(value.issues)) throw invalid();

  const file_bytes = count(value.file_bytes, CSV_BYTES);
  const schema_bytes = count(value.schema_bytes, SCHEMA_BYTES);
  if (file_bytes === "0" || schema_bytes === "0") throw invalid();
  const total_rows = count(value.total_rows, Math.min(ROWS_LIMIT, Number(file_bytes) - 1));
  const rows = Number(total_rows);
  const invalid_rows = count(value.invalid_rows, rows);
  const columns = value.columns.map((raw): DiagnosticColumn => {
    const { name, type, nullable, invalid_cells } = fields(raw, ["name", "type", "nullable", "invalid_cells"]);
    if (!validIdentifier(name) || !validInputType(type) || typeof nullable !== "boolean") throw invalid();
    return { name, type, nullable, invalid_cells: count(invalid_cells, Number(invalid_rows)) };
  });
  const columnPositions = new Map(columns.map((column, index) => [column.name, index]));
  const key = columns.find((column) => column.name === primary_key);
  if (!key || key.nullable || (key.type !== "text" && key.type !== "int64") || columnPositions.size !== columns.length) throw invalid();
  const invalid_cells = count(value.invalid_cells, rows * columns.length);
  const total = Number(invalid_cells);
  if (total !== columns.reduce((sum, column) => sum + Number(column.invalid_cells), 0) || Number(invalid_rows) > total ||
      value.issues.length !== Math.min(total, ISSUE_LIMIT) || issues_truncated !== (total > ISSUE_LIMIT) ||
      fieldCount !== keys.length + 4 * (columns.length + value.issues.length)) throw invalid();

  const sampled = new Map<string, number>();
  let lastLine = 0, lastByte = 0, lastColumn = -1, sampledRows = 0;
  const issues = value.issues.map((raw): CellIssue => {
    const { kind, column, line: lineText, byte_offset: offsetText } = fields(raw, ["kind", "column", "line", "byte_offset"]);
    const line = count(lineText, Number(file_bytes));
    const byte_offset = count(offsetText, Number(file_bytes) - 1);
    const index = typeof column === "string" ? columnPositions.get(column) : undefined;
    const selected = index === undefined ? undefined : columns[index];
    if (!selected || index === undefined || typeof column !== "string" ||
        (kind !== "invalid_type" && kind !== "null_not_allowed" && kind !== "value_limit") ||
        (kind === "null_not_allowed" && selected.nullable) || (kind === "invalid_type" && selected.type === "text") ||
        (kind === "value_limit" && selected.type !== "text")) throw invalid();
    const recordLine = Number(line), recordByte = Number(byte_offset);
    if (recordLine < 2 || recordByte < recordLine) throw invalid();
    if (recordLine === lastLine) {
      if (recordByte !== lastByte || index <= lastColumn) throw invalid();
    } else {
      if (recordLine <= lastLine || recordByte - lastByte < recordLine - lastLine) throw invalid();
      sampledRows++;
    }
    const columnSample = (sampled.get(column) ?? 0) + 1;
    if (columnSample > Number(selected.invalid_cells)) throw invalid();
    sampled.set(column, columnSample);
    lastLine = recordLine;
    lastByte = recordByte;
    lastColumn = index;
    return { kind, column, line, byte_offset };
  });
  const unseenRows = Number(invalid_rows) - sampledRows;
  if (unseenRows < 0 || unseenRows > total - issues.length || columns.some((column, index) =>
    // The last sampled record may have more invalid cells after the last sampled column.
    Number(column.invalid_cells) - (sampled.get(column.name) ?? 0) > unseenRows + Number(sampledRows > 0 && index > lastColumn))) throw invalid();
  return { kind, file_sha256, file_bytes, schema_sha256, schema_bytes, table_name, primary_key, columns, total_rows,
    invalid_rows, invalid_cells, issues, issues_truncated };
}

export async function checkCsvDiagnosticFiles(report: CsvDiagnostics, csv: LocalFile, schema: LocalFile): Promise<boolean> {
  if (csv.size > CSV_BYTES || csv.size !== Number(report.file_bytes) || schema.size > SCHEMA_BYTES ||
      schema.size !== Number(report.schema_bytes) || !await matchesFileDigest(csv, report.file_sha256)) return false;
  try {
    const bytes = await schema.arrayBuffer();
    if (bytes.byteLength !== schema.size || !await matchesFileDigest(new Blob([bytes]), report.schema_sha256)) return false;
    const { document, fieldCount } = parseJson(bytes);
    const { name, primary_key, columns } = fields(document, ["name", "primary_key", "columns"]);
    return name === report.table_name && primary_key === report.primary_key && Array.isArray(columns) &&
      columns.length === report.columns.length && fieldCount === 3 + columns.length * 3 && columns.every((raw, index) => {
        const column = fields(raw, ["name", "type", "nullable"]);
        const inspected = report.columns[index];
        return inspected !== undefined && inspected.name === column.name && inspected.type === column.type && inspected.nullable === column.nullable;
      });
  } catch {
    return false;
  }
}
