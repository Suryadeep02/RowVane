import { ApiFailure, checkResultRow } from "./client.ts";
import type { Cell, SnapshotPage } from "./client.ts";

const MAX_EXPORT_BYTES = 64 * 1024 * 1024;
const MAX_CSV_BYTES = 64 * 1024 * 1024;
const CSV_CHUNK_CHARS = 64 * 1024;
const MAX_TERMINAL_BYTES = 4096;
const FORMAT = "rowvane-results-v1";
const PINNED_FIELDS = [
  "instance_id", "run_id", "view_id", "published_commit", "generation", "total_rows", "total_multiplicity",
] as const;

function record(bytes: Uint8Array): Record<string, unknown> {
  try {
    const value: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
    if (value && typeof value === "object" && !Array.isArray(value)) return value as Record<string, unknown>;
  } catch {
    // Invalid UTF-8 or JSON leaves no complete export.
  }
  throw new ApiFailure("EXPORT_INCOMPLETE");
}

function matchesCut(record: Record<string, unknown>, page: SnapshotPage): boolean {
  return record.format === FORMAT && PINNED_FIELDS.every((field) => record[field] === page[field]);
}

type CellSortKey = bigint | boolean | Uint8Array | null;

export function cellSortKey(cell: Cell, encoder: TextEncoder): CellSortKey {
  const value = cell.value;
  if (typeof value !== "string") return value;
  // Validated decimals in the same column use the same scale.
  return cell.type === "text" ? encoder.encode(value) : BigInt(value.replace(".", ""));
}

export function compareCellKeys(left: CellSortKey, right: CellSortKey): number {
  if (left === right) return 0;
  if (left === null) return -1;
  if (right === null) return 1;
  if (typeof left === "boolean") return left ? 1 : -1;
  if (typeof left === "bigint") return left < (right as bigint) ? -1 : 1;
  const bytes = right as Uint8Array;
  const limit = Math.min(left.length, bytes.length);
  for (let i = 0; i < limit; i++) {
    if (left[i] !== bytes[i]) return left[i]! - bytes[i]!;
  }
  return left.length - bytes.length;
}

export function compareTuple(left: Cell[], right: Cell[], encoder: TextEncoder): number {
  for (const [index, cell] of left.entries()) {
    const other = right[index]!;
    if (cell.value === other.value) continue;
    const order = compareCellKeys(cellSortKey(cell, encoder), cellSortKey(other, encoder));
    if (order) return order;
  }
  return 0;
}

export async function collectSnapshotExport(stream: ReadableStream<Uint8Array>, page: SnapshotPage, maxBytes = MAX_EXPORT_BYTES) {
  const { payload, manifest } = await verifySnapshotStream(stream, page, maxBytes);
  return { data: new Blob([payload], { type: "application/x-ndjson" }), manifest, columns: page.columns };
}

export async function collectSnapshotRows(stream: ReadableStream<Uint8Array>, page: SnapshotPage, maxBytes: number) {
  const rows: SnapshotPage["rows"] = [];
  const expectedRows = BigInt(page.total_rows);
  await verifySnapshotStream(stream, page, maxBytes, (row) => {
    if (BigInt(rows.length) >= expectedRows) throw new ApiFailure("EXPORT_INCOMPLETE");
    rows.push(row);
  });
  return rows;
}

async function verifySnapshotStream(
  stream: ReadableStream<Uint8Array>, page: SnapshotPage, maxBytes: number,
  onRow?: (row: SnapshotPage["rows"][number]) => void,
) {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  let length = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value.length) continue;
      length += value.length;
      if (length > maxBytes + MAX_TERMINAL_BYTES) throw new ApiFailure("EXPORT_LIMIT");
      chunks.push(value);
    }
  } catch (error) {
    void reader.cancel().catch(() => {});
    if (error instanceof ApiFailure) throw error;
    throw new ApiFailure("EXPORT_INCOMPLETE");
  } finally {
    reader.releaseLock();
  }

  const bytes = new Uint8Array(length);
  let position = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, position);
    position += chunk.length;
  }
  chunks.length = 0;
  if (length < 2 || bytes[length - 1] !== 10) throw new ApiFailure("EXPORT_INCOMPLETE");
  const end = bytes.lastIndexOf(10, length - 2) + 1;
  if (length - end > MAX_TERMINAL_BYTES) throw new ApiFailure("EXPORT_INCOMPLETE");
  const manifest = record(bytes.subarray(end, length - 1));
  if (manifest.kind === "incomplete" && (manifest.code === "EXPORT_LIMIT" || manifest.code === "SNAPSHOT_EXPIRED")) {
    throw new ApiFailure(manifest.code);
  }
  if (!end || manifest.kind !== "complete" || !matchesCut(manifest, page) || manifest.bytes !== String(end)) {
    throw new ApiFailure("EXPORT_INCOMPLETE");
  }
  if (end > maxBytes) throw new ApiFailure("EXPORT_LIMIT");
  const headerEnd = bytes.indexOf(10);
  const header = record(bytes.subarray(0, headerEnd));
  const columns: unknown = header.columns;
  if (header.kind !== "header" || !matchesCut(header, page) || !Array.isArray(columns) ||
      columns.length !== page.columns.length || !page.columns.every((column, index) => {
        const actual = columns[index];
        return actual && actual.name === column.name && actual.data_type === column.data_type && actual.nullable === column.nullable;
      })) throw new ApiFailure("EXPORT_INCOMPLETE");

  let rows = 0;
  let weight = 0n;
  let previous: Cell[] | undefined;
  const encoder = new TextEncoder();
  for (let start = headerEnd + 1; start < end;) {
    const newline = bytes.indexOf(10, start);
    const raw = record(bytes.subarray(start, newline));
    if (raw.kind !== "row") throw new ApiFailure("EXPORT_INCOMPLETE");
    let row: ReturnType<typeof checkResultRow>;
    try {
      row = checkResultRow(raw, page.columns);
    } catch {
      throw new ApiFailure("EXPORT_INCOMPLETE");
    }
    if (previous && compareTuple(previous, row.values, encoder) >= 0) throw new ApiFailure("EXPORT_INCOMPLETE");
    onRow?.(row);
    previous = row.values;
    weight += BigInt(row.multiplicity);
    rows++;
    start = newline + 1;
  }
  if (String(rows) !== page.total_rows || String(weight) !== page.total_multiplicity) throw new ApiFailure("EXPORT_INCOMPLETE");
  const payload = bytes.subarray(0, end);
  const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", payload));
  const digest = Array.from(hash, (byte) => byte.toString(16).padStart(2, "0")).join("");
  if (digest !== manifest.sha256) throw new ApiFailure("EXPORT_INCOMPLETE");
  return { payload, manifest };
}

function csvField(text: string): string {
  return /[",\r\n]/.test(text) ? '"' + text.replaceAll('"', '""') + '"' : text;
}

function csvValue(cell: Cell): string {
  if (cell.value === null) return "\\N";
  const text = String(cell.value);
  return cell.type === "text" && text.startsWith("\\") ? "\\" + text : text;
}

function csvColumnName(columns: string[], base: string): string {
  let name = base;
  while (columns.includes(name)) name += "_";
  return name;
}

function csvWriter(maxBytes: number) {
  let output = "";
  const encoder = new TextEncoder();
  const chunks: Uint8Array<ArrayBuffer>[] = [];
  let bytes = 0;
  const flush = () => {
    const chunk = encoder.encode(output);
    bytes += chunk.byteLength;
    if (bytes > maxBytes) throw new ApiFailure("CSV_LIMIT");
    chunks.push(chunk);
    output = "";
  };
  return {
    row(fields: string[]) {
      output += fields.map(csvField).join(",") + "\r\n";
      if (output.length >= CSV_CHUNK_CHARS) flush();
    },
    finish() {
      if (output) flush();
      return new Blob(chunks, { type: "text/csv;charset=utf-8" });
    },
  };
}

export function createComparisonCsv(comparison: {
  columns: SnapshotPage["columns"];
  rows: { values: Cell[]; before: string; after: string }[];
}, maxBytes = MAX_CSV_BYTES): Blob {
  const columns = comparison.columns.map((column) => column.name);
  const csv = csvWriter(maxBytes);
  csv.row([...columns, csvColumnName(columns, "rowvane_before_multiplicity"), csvColumnName(columns, "rowvane_after_multiplicity")]);
  for (const row of comparison.rows) csv.row([...row.values.map(csvValue), row.before, row.after]);
  return csv.finish();
}

export async function createSnapshotCsv(
  verified: Awaited<ReturnType<typeof collectSnapshotExport>>,
  signal?: AbortSignal,
  maxBytes = MAX_CSV_BYTES,
): Promise<Blob> {
  signal?.throwIfAborted();
  const columns = verified.columns.map((column) => column.name);
  const csv = csvWriter(maxBytes);
  csv.row([...columns, csvColumnName(columns, "rowvane_multiplicity")]);

  const reader = verified.data.stream().pipeThrough(new TextDecoderStream("utf-8", { fatal: true })).getReader();
  const cancel = () => { void reader.cancel().catch(() => {}); };
  signal?.addEventListener("abort", cancel, { once: true });
  let pending = "";
  let header = true;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      signal?.throwIfAborted();
      if (done) break;
      const text = pending + value;
      let start = 0;
      for (let newline = text.indexOf("\n"); newline >= 0; newline = text.indexOf("\n", start)) {
        if (header) {
          header = false;
        } else {
          const row = checkResultRow(JSON.parse(text.slice(start, newline)), verified.columns);
          csv.row([...row.values.map(csvValue), row.multiplicity]);
        }
        start = newline + 1;
      }
      pending = text.slice(start);
    }
    if (header || pending) throw new ApiFailure("EXPORT_INCOMPLETE");
    return csv.finish();
  } catch (error) {
    cancel();
    if (signal?.aborted || error instanceof ApiFailure) throw error;
    throw new ApiFailure("EXPORT_INCOMPLETE");
  } finally {
    signal?.removeEventListener("abort", cancel);
    reader.releaseLock();
  }
}
