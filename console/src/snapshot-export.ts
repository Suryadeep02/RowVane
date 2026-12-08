import { ApiFailure, checkResultRow } from "./client.ts";
import type { Cell, SnapshotPage } from "./client.ts";

const MAX_EXPORT_BYTES = 64 * 1024 * 1024;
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

function compareTuple(left: Cell[], right: Cell[], encoder: TextEncoder): number {
  for (const [index, cell] of left.entries()) {
    const a = cell.value;
    const b = right[index]!.value;
    if (a === b) continue;
    if (a === null) return -1;
    if (b === null) return 1;
    if (typeof a === "boolean") return a ? 1 : -1;
    if (cell.type !== "text") {
      // Both cells have the column's validated scale, so compare unscaled integers.
      return BigInt(a.replace(".", "")) < BigInt((b as string).replace(".", "")) ? -1 : 1;
    }
    const aBytes = encoder.encode(a);
    const bBytes = encoder.encode(b as string);
    const difference = aBytes.findIndex((byte, i) => i < bBytes.length && byte !== bBytes[i]);
    if (difference >= 0) return aBytes[difference]! - bBytes[difference]!;
    if (aBytes.length !== bBytes.length) return aBytes.length - bBytes.length;
  }
  return 0;
}

export async function collectSnapshotExport(stream: ReadableStream<Uint8Array>, page: SnapshotPage, maxBytes = MAX_EXPORT_BYTES) {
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
  return { data: new Blob([payload], { type: "application/x-ndjson" }), manifest };
}
