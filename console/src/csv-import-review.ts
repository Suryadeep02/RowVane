import { validDigest, validId, validIdentifier, validInputType } from "./client.ts";
import type { InputColumn } from "./client.ts";

const KIND = "rowvane-csv-snapshot-review-v1";
const BOUND_KIND = "rowvane-csv-snapshot-review-v2";
const REVIEW_BYTES = 256 * 1024;
const CSV_BYTES = 16 * 1024 * 1024;
const ROWS_LIMIT = 100_000;
const BATCH_ROWS_LIMIT = 1000;

export type CsvReview = {
  kind: typeof KIND | typeof BOUND_KIND;
  plan_sha256?: string;
  file_sha256: string;
  file_bytes: string;
  table_name: string;
  table_id: string;
  source_id: string;
  total_rows: string;
  transactions: string;
  largest_transaction_rows: string;
  primary_key: string;
  columns: Omit<InputColumn, "column_id">[];
};

type LocalFile = Pick<Blob, "size" | "arrayBuffer">;

function invalid(): Error {
  return new Error("Choose a valid RowVane CSV review created by review-csv-snapshot.");
}

function fields(value: unknown, keys: readonly string[]): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value) ||
      Object.keys(value).length !== keys.length || !keys.every((key) => Object.hasOwn(value, key))) throw invalid();
  return value as Record<string, unknown>;
}

function numberText(value: unknown, max: number): string {
  if (typeof value !== "string" || value.length > 8 ||
      /^(?:0|[1-9][0-9]*)$/.exec(value)?.[0] !== value || Number(value) > max) throw invalid();
  return value;
}

export async function readCsvReview(file: LocalFile): Promise<CsvReview> {
  if (!file.size || file.size > REVIEW_BYTES) throw new Error("Choose a CSV review file between 1 byte and 256 KiB.");
  const bytes = await file.arrayBuffer();
  if (bytes.byteLength !== file.size) throw invalid();
  let document: unknown;
  try {
    document = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch {
    throw invalid();
  }
  const bound = !!document && typeof document === "object" && "kind" in document && document.kind === BOUND_KIND;
  const result = fields(document, [
    "kind", "file_sha256", "file_bytes", "table_name", "table_id", "source_id",
    "total_rows", "transactions", "largest_transaction_rows", "primary_key", "columns",
    ...(bound ? ["plan_sha256"] : []),
  ]);
  const { kind, file_sha256, table_name, table_id, source_id, primary_key, plan_sha256 } = result;
  if ((kind !== KIND && kind !== BOUND_KIND) || (bound && !validDigest(plan_sha256)) ||
      !validDigest(file_sha256) || !validIdentifier(table_name) ||
      !validId(table_id) || !validId(source_id) || !validIdentifier(primary_key) ||
      !Array.isArray(result.columns)) throw invalid();

  const file_bytes = numberText(result.file_bytes, CSV_BYTES);
  const total_rows = numberText(result.total_rows, ROWS_LIMIT);
  const transactions = numberText(result.transactions, ROWS_LIMIT);
  const largest_transaction_rows = numberText(result.largest_transaction_rows, BATCH_ROWS_LIMIT);
  const rows = Number(total_rows), batches = Number(transactions), largest = Number(largest_transaction_rows);
  if (file_bytes === "0" || batches > rows || (rows > 0 && largest + batches - 1 > rows) ||
      rows > largest * batches || (rows === 0 && (batches !== 0 || largest !== 0))) throw invalid();

  const columns = result.columns.map((column: unknown) => {
    const { name, type, nullable } = fields(column, ["name", "type", "nullable"]);
    if (!validIdentifier(name) || !validInputType(type) || typeof nullable !== "boolean") throw invalid();
    return { name, type, nullable };
  });
  const key = columns.find((column) => column.name === primary_key);
  if (!key || key.nullable || (key.type !== "int64" && key.type !== "text") ||
      new Set(columns.map((column) => column.name)).size !== columns.length) throw invalid();
  return {
    kind, file_sha256, file_bytes, table_name, table_id, source_id, total_rows, transactions,
    largest_transaction_rows, primary_key, columns, ...(typeof plan_sha256 === "string" ? { plan_sha256 } : {}),
  };
}

export async function matchesReviewedCsv(review: CsvReview, file: LocalFile): Promise<boolean> {
  if (file.size > CSV_BYTES || file.size !== Number(review.file_bytes)) return false;
  return matchesFileDigest(file, review.file_sha256);
}

export async function matchesFileDigest(file: LocalFile, expected: string): Promise<boolean> {
  const contents = await file.arrayBuffer();
  if (contents.byteLength !== file.size) return false;
  return matchesBytesDigest(contents, expected);
}

export async function matchesBytesDigest(contents: ArrayBuffer, expected: string): Promise<boolean> {
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", contents));
  return Array.from(digest, (byte) => byte.toString(16).padStart(2, "0")).join("") === expected;
}
