import { validDigest, validIdentifier, validInputType } from "./client.ts";
import type { InputColumn } from "./client.ts";
import { matchesBytesDigest } from "./csv-import-review.ts";

const KIND = "rowvane-csv-snapshot-comparison-v1";
const CSV_BYTES = 16 * 1024 * 1024;
const SCHEMA_BYTES = 64 * 1024;
const REPORT_BYTES = 256 * 1024;
const ROWS_LIMIT = 100_000;
const LOCATION_LIMIT = 20;

type LocalFile = Pick<Blob, "size" | "arrayBuffer">;
type ComparisonColumn = Omit<InputColumn, "column_id"> & { changed_rows: string };
type Position = { line: string; byte_offset: string };
type ComparisonChange = { kind: "added" | "absent" | "changed"; before: Position | null; after: Position | null };

export type CsvComparison = {
  kind: typeof KIND;
  table_name: string;
  primary_key: string;
  columns: ComparisonColumn[];
  schema_sha256: string;
  schema_bytes: string;
  before_sha256: string;
  before_bytes: string;
  before_rows: string;
  after_sha256: string;
  after_bytes: string;
  after_rows: string;
  added_rows: string;
  absent_rows: string;
  changed_rows: string;
  unchanged_rows: string;
  changes: ComparisonChange[];
  changes_truncated: boolean;
};

function invalid(): Error {
  return new Error("Choose a valid RowVane CSV comparison created by compare-csv-snapshots.");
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
    // Count repeated property names that JSON.parse would otherwise collapse.
    let fieldCount = 0;
    for (const token of text.matchAll(/"(?:[^"\\]|\\.)*"[ \t\r\n]*(:)?/gs)) if (token[1]) fieldCount++;
    return { document, fieldCount };
  } catch {
    throw invalid();
  }
}

function position(raw: unknown, bytes: string): Position | null {
  if (raw === null) return null;
  const entry = fields(raw, ["line", "byte_offset"]);
  const line = count(entry.line, Number(bytes));
  const byte_offset = count(entry.byte_offset, Number(bytes) - 1);
  if (Number(line) < 2 || Number(byte_offset) < Number(line)) throw invalid();
  return { line, byte_offset };
}

function validateLocations(positions: Position[]) {
  positions.sort((a, b) => Number(a.line) - Number(b.line));
  let line = 0, byte = 0;
  for (const entry of positions) {
    const nextLine = Number(entry.line), nextByte = Number(entry.byte_offset);
    if (nextLine <= line || nextByte - byte < nextLine - line) throw invalid();
    line = nextLine;
    byte = nextByte;
  }
}

export async function readCsvComparison(file: LocalFile): Promise<CsvComparison> {
  if (!file.size || file.size > REPORT_BYTES) throw new Error("Choose a CSV comparison between 1 byte and 256 KiB.");
  const bytes = await file.arrayBuffer();
  if (bytes.byteLength !== file.size) throw invalid();
  const { document, fieldCount } = parseJson(bytes);
  const keys = ["kind", "table_name", "primary_key", "columns", "schema_sha256", "schema_bytes", "before_sha256",
    "before_bytes", "before_rows", "after_sha256", "after_bytes", "after_rows", "added_rows", "absent_rows",
    "changed_rows", "unchanged_rows", "changes", "changes_truncated"];
  const value = fields(document, keys);
  const { kind, table_name, primary_key, schema_sha256, before_sha256, after_sha256, changes_truncated } = value;
  if (kind !== KIND || !validIdentifier(table_name) || !validIdentifier(primary_key) || !validDigest(schema_sha256) ||
      !validDigest(before_sha256) || !validDigest(after_sha256) || !Array.isArray(value.columns) ||
      !Array.isArray(value.changes)) throw invalid();
  const schema_bytes = count(value.schema_bytes, SCHEMA_BYTES);
  const before_bytes = count(value.before_bytes, CSV_BYTES);
  const after_bytes = count(value.after_bytes, CSV_BYTES);
  if ([schema_bytes, before_bytes, after_bytes].includes("0")) throw invalid();
  const before_rows = count(value.before_rows, Math.min(ROWS_LIMIT, Number(before_bytes) - 1));
  const after_rows = count(value.after_rows, Math.min(ROWS_LIMIT, Number(after_bytes) - 1));
  const added_rows = count(value.added_rows, Number(after_rows));
  const absent_rows = count(value.absent_rows, Number(before_rows));
  const changed_rows = count(value.changed_rows, Math.min(Number(before_rows), Number(after_rows)));
  const unchanged_rows = count(value.unchanged_rows, Math.min(Number(before_rows), Number(after_rows)));
  const shared = Number(changed_rows) + Number(unchanged_rows);
  const total = Number(added_rows) + Number(absent_rows) + Number(changed_rows);
  if (shared + Number(added_rows) !== Number(after_rows) || shared + Number(absent_rows) !== Number(before_rows) ||
      value.changes.length !== Math.min(total, LOCATION_LIMIT) || changes_truncated !== (total > LOCATION_LIMIT) ||
      (before_sha256 === after_sha256 && (total !== 0 || before_bytes !== after_bytes))) throw invalid();
  const columns = value.columns.map((raw): ComparisonColumn => {
    const { name, type, nullable, changed_rows: changed } = fields(raw, ["name", "type", "nullable", "changed_rows"]);
    if (!validIdentifier(name) || !validInputType(type) || typeof nullable !== "boolean") throw invalid();
    return { name, type, nullable, changed_rows: count(changed, Number(changed_rows)) };
  });
  const key = columns.find((column) => column.name === primary_key);
  if (!key || key.nullable || (key.type !== "int64" && key.type !== "text") || key.changed_rows !== "0" ||
      new Set(columns.map((column) => column.name)).size !== columns.length ||
      columns.reduce((sum, column) => sum + Number(column.changed_rows), 0) < Number(changed_rows)) throw invalid();
  let expectedFields = keys.length + 4 * columns.length;
  const locations: { before: Position[]; after: Position[] } = { before: [], after: [] };
  const samples = { added: 0, absent: 0, changed: 0 };
  const changes = value.changes.map((raw): ComparisonChange => {
    const { kind, before, after } = fields(raw, ["kind", "before", "after"]);
    const old = position(before, before_bytes), next = position(after, after_bytes);
    if ((kind !== "added" && kind !== "absent" && kind !== "changed") || (kind === "added") !== (old === null) ||
        (kind === "absent") !== (next === null)) throw invalid();
    expectedFields += 3 + 2 * (Number(old !== null) + Number(next !== null));
    samples[kind]++;
    if (old) locations.before.push(old);
    if (next) locations.after.push(next);
    return { kind, before: old, after: next };
  });
  if (samples.added > Number(added_rows) || samples.absent > Number(absent_rows) ||
      samples.changed > Number(changed_rows) || expectedFields !== fieldCount) throw invalid();
  validateLocations(locations.before);
  validateLocations(locations.after);
  return { kind, table_name, primary_key, columns, schema_sha256, schema_bytes, before_sha256, before_bytes, before_rows,
    after_sha256, after_bytes, after_rows, added_rows, absent_rows, changed_rows, unchanged_rows, changes, changes_truncated };
}

async function verifySnapshot(file: LocalFile, digest: string, rows: string, positions: Position[]): Promise<boolean> {
  const contents = await file.arrayBuffer();
  if (contents.byteLength !== file.size || !await matchesBytesDigest(contents, digest)) return false;
  const bytes = new Uint8Array(contents);
  positions.sort((a, b) => Number(a.byte_offset) - Number(b.byte_offset));
  // Count physical lines and logical record starts in the same bytes that
  // were hashed. The native reader owns schema and cell decoding.
  let line = 1, records = 0, next = 0, recordStart = 0;
  let quoted = false, fieldStart = true;
  const bom = bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf;
  for (let index = bom ? 3 : 0; index < bytes.length; index++) {
    const byte = bytes[index];
    if (byte === 10) {
      line++;
      if (!quoted) {
        records++;
        recordStart = index + 1;
        fieldStart = true;
        const position = positions[next];
        if (position && Number(position.byte_offset) <= recordStart) {
          if (Number(position.byte_offset) !== recordStart || Number(position.line) !== line ||
              recordStart >= bytes.length) return false;
          next++;
        }
      }
    } else if (byte === 34 && quoted) {
      if (bytes[index + 1] === 34) index++;
      else quoted = false;
    } else if (byte === 34 && fieldStart) {
      quoted = true;
      fieldStart = false;
    } else {
      fieldStart = byte === 44 && !quoted;
    }
  }
  // A final record can end at EOF without a trailing LF; the first logical
  // record is the header, and locations always refer to data records.
  if (recordStart < bytes.length) records++;
  return !quoted && records === Number(rows) + 1 && next === positions.length;
}

export async function checkCsvComparisonFiles(
  report: CsvComparison, before: LocalFile, after: LocalFile, schema: LocalFile,
): Promise<boolean> {
  if (before.size > CSV_BYTES || before.size !== Number(report.before_bytes) ||
      after.size > CSV_BYTES || after.size !== Number(report.after_bytes) ||
      schema.size > SCHEMA_BYTES || schema.size !== Number(report.schema_bytes)) return false;
  try {
    const positions = (side: "before" | "after") => report.changes.flatMap((change) => change[side] ? [change[side]] : []);
    if (!await verifySnapshot(before, report.before_sha256, report.before_rows, positions("before")) ||
        !await verifySnapshot(after, report.after_sha256, report.after_rows, positions("after"))) return false;
    const bytes = await schema.arrayBuffer();
    if (bytes.byteLength !== schema.size || !await matchesBytesDigest(bytes, report.schema_sha256)) return false;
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
