import { ApiFailure, checkResultRow } from "./client.ts";
import type { Cell, SnapshotPage } from "./client.ts";
import { cellSortKey, compareCellKeys, compareTuple } from "./cell-order.ts";
import type { ComparisonRows } from "./snapshot-comparison.ts";
import { chartAxes, chartNumber, makeResultChart, MAX_CHART_ROWS } from "./result-chart.ts";
import type { ChartError } from "./result-chart.ts";

const MAX_EXPORT_BYTES = 64 * 1024 * 1024;
const MAX_CSV_BYTES = 64 * 1024 * 1024;
const CSV_CHUNK_CHARS = 64 * 1024;
const MAX_TERMINAL_BYTES = 4096;
const FORMAT = "rowvane-results-v1";
const PINNED_FIELDS = [
  "instance_id", "run_id", "view_id", "published_commit", "generation", "total_rows", "total_multiplicity",
] as const;
const CUT_FIELDS = ["kind", "format", ...PINNED_FIELDS];
const RECORD_SHAPES = {
  header: { fields: [...CUT_FIELDS, "columns"], list: "columns", itemFields: ["name", "data_type", "nullable"] },
  row: { fields: ["kind", "values", "multiplicity"], list: "values", itemFields: ["type", "value"] },
  complete: { fields: [...CUT_FIELDS, "bytes", "sha256"] },
  incomplete: { fields: ["kind", "code"] },
};
const verifiedMetadata = new WeakMap<Blob, string>();

function hasFields(value: unknown, fields: string[]): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value) &&
    Object.keys(value).length === fields.length && fields.every((field) => Object.hasOwn(value, field));
}

function record(bytes: Uint8Array): Record<string, unknown> {
  try {
    const value = JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes));
    if (value && typeof value.kind === "string" && Object.hasOwn(RECORD_SHAPES, value.kind)) {
      const shape = RECORD_SHAPES[value.kind as keyof typeof RECORD_SHAPES];
      if (!hasFields(value, shape.fields)) throw new ApiFailure("EXPORT_INCOMPLETE");
      let expectedFields = shape.fields.length;
      if ("list" in shape) {
        const children = value[shape.list];
        if (!Array.isArray(children) || !children.every((child) => hasFields(child, shape.itemFields))) {
          throw new ApiFailure("EXPORT_INCOMPLETE");
        }
        expectedFields += children.length * shape.itemFields.length;
      }
      // JSON.parse collapses duplicate keys (including escaped-equivalent spellings).
      // Count member separators outside strings against the exact v1 object shape.
      let quoted = false, fields = 0;
      for (let index = 0; index < bytes.length; index++) {
        if (quoted && bytes[index] === 92) index++;
        else if (bytes[index] === 34) quoted = !quoted;
        else if (!quoted && bytes[index] === 58) fields++;
      }
      if (fields === expectedFields) return value;
    }
  } catch {
    // Invalid UTF-8, JSON or object shape leaves no complete export.
  }
  throw new ApiFailure("EXPORT_INCOMPLETE");
}

function matchesCut(record: Record<string, unknown>, page: SnapshotPage): boolean {
  return record.format === FORMAT && PINNED_FIELDS.every((field) => record[field] === page[field]);
}

export async function collectSnapshotExport(stream: ReadableStream<Uint8Array>, page: SnapshotPage, maxBytes = MAX_EXPORT_BYTES) {
  const { payload, manifest } = await verifySnapshotStream(stream, page, maxBytes);
  const data = new Blob([payload], { type: "application/x-ndjson" });
  verifiedMetadata.set(data, JSON.stringify([manifest, page.columns]));
  return { data, manifest, columns: page.columns };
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
  const pageOffset = BigInt(page.offset);
  const pageEnd = pageOffset + BigInt(page.rows.length);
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
    const index = BigInt(rows);
    if (index >= pageOffset && index < pageEnd) {
      const pinned = page.rows[Number(index - pageOffset)]!;
      if (pinned.multiplicity !== row.multiplicity || row.values.some((cell, column) =>
        cell.type !== pinned.values[column]?.type || cell.value !== pinned.values[column]?.value)) {
        throw new ApiFailure("EXPORT_INCOMPLETE");
      }
    }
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

export function createComparisonCsv(comparison: ComparisonRows & {
  columns: SnapshotPage["columns"];
}, maxBytes = MAX_CSV_BYTES): Blob {
  const columns = comparison.columns.map((column) => column.name);
  const csv = csvWriter(maxBytes);
  if (comparison.primaryKey !== undefined) {
    const details = columns.slice(1);
    csv.row(["change", `key.${comparison.primaryKey}`, ...details.map((name) => `before.${name}`),
      ...details.map((name) => `after.${name}`)]);
    const side = (values: Cell[] | null) => details.map((_, index) => values ? csvValue(values[index + 1]!) : "");
    for (const row of comparison.rows) csv.row([row.op, csvValue(row.key), ...side(row.before), ...side(row.after)]);
    return csv.finish();
  }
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
  await visitVerifiedRows(verified, (row) => csv.row([...row.values.map(csvValue), row.multiplicity]), signal);
  return csv.finish();
}

export async function inspectSnapshotExtremes(
  verified: Awaited<ReturnType<typeof collectSnapshotExport>>,
  column: number,
  direction: "largest" | "smallest",
  signal?: AbortSignal,
) {
  if (!Number.isInteger(column) || !verified.columns[column] || (direction !== "largest" && direction !== "smallest")) {
    throw new ApiFailure("EXPORT_INCOMPLETE");
  }
  const encoder = new TextEncoder();
  const factor = direction === "largest" ? -1 : 1;
  const candidates: { row: SnapshotPage["rows"][number]; key: ReturnType<typeof cellSortKey> }[] = [];
  let scannedRows = 0n, nullRows = 0n, nullMultiplicity = 0n;
  await visitVerifiedRows(verified, (row) => {
    scannedRows++;
    const selected = row.values[column]!;
    if (selected.value === null) {
      nullRows++;
      nullMultiplicity += BigInt(row.multiplicity);
      return;
    }
    const key = cellSortKey(selected, encoder);
    // Rows arrive in engine tuple order. Insert after ties so earlier tuples win.
    const better = candidates.findIndex((prior) => factor * compareCellKeys(key, prior.key) < 0);
    if (better === -1) {
      if (candidates.length < 20) candidates.push({ row, key });
    } else {
      if (candidates.length === 20) candidates.pop();
      candidates.splice(better, 0, { row, key });
    }
  }, signal);
  return { rows: candidates.map(({ row }) => row), scannedRows: String(scannedRows),
    nullRows: String(nullRows), nullMultiplicity: String(nullMultiplicity) };
}

export async function inspectSnapshotTimeSeries(
  verified: Awaited<ReturnType<typeof collectSnapshotExport>>,
  metric: number,
  signal?: AbortSignal,
) {
  if (verified.columns[0]?.data_type !== "timestamp_utc" || !chartAxes(verified.columns).metrics.includes(metric)) {
    return { error: "axes" as const };
  }
  type Row = SnapshotPage["rows"][number];
  type Point = { row: Row; time: bigint; amount: bigint };
  let first: Point | undefined, last: Point | undefined, issue: ChartError | undefined;
  let scannedRows = 0n;
  function point(row: Row): Point {
    return { row, time: BigInt(row.values[0]!.value as string), amount: chartNumber(row.values[metric]!.value as string) };
  }
  await visitVerifiedRows(verified, (row) => {
    scannedRows++;
    if (issue) return;
    if (row.multiplicity !== "1") { issue = "multiplicity"; return; }
    if (row.values[0]!.value === null) { issue = "dimension"; return; }
    if (row.values[metric]!.value === null) { issue = "metric"; return; }
    const entry = point(row);
    if (last && entry.time <= last.time) { issue = "duplicate"; return; }
    first ??= entry;
    last = entry;
  }, signal);
  if (issue) return { error: issue };
  if (!first || !last) return { error: "empty" as const };
  const start = first.time, end = last.time, span = end - start;
  const bucketCount = Math.floor((MAX_CHART_ROWS - 2) / 2);
  const buckets: ({ minimum: Point; maximum: Point } | undefined)[] = Array(bucketCount).fill(undefined);
  await visitVerifiedRows(verified, (row) => {
    const entry = point(row);
    const index = span === 0n ? 0 : Math.min(bucketCount - 1, Number((entry.time - start) * BigInt(bucketCount) / span));
    const bucket = buckets[index];
    if (!bucket) buckets[index] = { minimum: entry, maximum: entry };
    else {
      if (entry.amount < bucket.minimum.amount) bucket.minimum = entry;
      if (entry.amount > bucket.maximum.amount) bucket.maximum = entry;
    }
  }, signal);
  // Retain original endpoint rows and earliest exact extrema for each bucket.
  const chosen = new Map<bigint, Row>([[first.time, first.row], [last.time, last.row]]);
  for (const bucket of buckets) if (bucket) {
    chosen.set(bucket.minimum.time, bucket.minimum.row);
    chosen.set(bucket.maximum.time, bucket.maximum.row);
  }
  const rows = [...chosen.values()];
  const chart = makeResultChart({ instance_id: String(verified.manifest.instance_id), run_id: String(verified.manifest.run_id),
    view_id: String(verified.manifest.view_id), published_commit: String(verified.manifest.published_commit),
    generation: String(verified.manifest.generation), columns: verified.columns, rows }, 0, metric);
  if ("error" in chart) return chart;
  if (chart.kind !== "time") throw new ApiFailure("EXPORT_INCOMPLETE");
  return { scannedRows: String(scannedRows), chart };
}

async function visitVerifiedRows(
  verified: Awaited<ReturnType<typeof collectSnapshotExport>>,
  onRow: (row: SnapshotPage["rows"][number]) => void,
  signal?: AbortSignal,
) {
  signal?.throwIfAborted();
  // Bind the immutable Blob to the metadata checked with its payload digest.
  // A local pass needs neither another daemon read nor a second whole-file buffer.
  if (verifiedMetadata.get(verified.data) !== JSON.stringify([verified.manifest, verified.columns]) ||
      verified.data.size > MAX_EXPORT_BYTES || verified.manifest.bytes !== String(verified.data.size)) {
    throw new ApiFailure("EXPORT_INCOMPLETE");
  }
  const reader = verified.data.stream().pipeThrough(new TextDecoderStream("utf-8", { fatal: true })).getReader();
  const cancel = () => { void reader.cancel().catch(() => {}); };
  signal?.addEventListener("abort", cancel, { once: true });
  let pending = "";
  let header = true;
  let rows = 0n, weight = 0n;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      signal?.throwIfAborted();
      if (done) break;
      const text = pending + value;
      let start = 0;
      for (let newline = text.indexOf("\n"); newline >= 0; newline = text.indexOf("\n", start)) {
        const raw = JSON.parse(text.slice(start, newline));
        if (header) {
          if (raw.kind !== "header" || raw.format !== FORMAT ||
              !PINNED_FIELDS.every((field) => raw[field] === verified.manifest[field])) throw new ApiFailure("EXPORT_INCOMPLETE");
          header = false;
        } else {
          if (raw.kind !== "row") throw new ApiFailure("EXPORT_INCOMPLETE");
          const row = checkResultRow(raw, verified.columns);
          rows++;
          weight += BigInt(row.multiplicity);
          onRow(row);
        }
        start = newline + 1;
      }
      pending = text.slice(start);
    }
    if (header || pending || String(rows) !== verified.manifest.total_rows || String(weight) !== verified.manifest.total_multiplicity) {
      throw new ApiFailure("EXPORT_INCOMPLETE");
    }
  } catch (error) {
    cancel();
    if (signal?.aborted || error instanceof ApiFailure) throw error;
    throw new ApiFailure("EXPORT_INCOMPLETE");
  } finally {
    signal?.removeEventListener("abort", cancel);
    reader.releaseLock();
  }
}
