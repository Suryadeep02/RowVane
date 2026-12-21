import { validDigest, validId, validIdentifier, validInputType } from "./client.ts";
import type { Catalog, Cut, InputColumn, SourceInventory, TableDefinition } from "./client.ts";

const KIND = "rowvane-csv-snapshot-review-v1";
const BOUND_KIND = "rowvane-csv-snapshot-review-v2";
const REVIEW_BYTES = 256 * 1024;
const PLAN_KIND = "rowvane-csv-snapshot-plan-v1";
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

export type CsvDestination = {
  cut: Cut;
  table_id: string;
  source_id: string;
  table_name: string;
  schema_version: string;
  source_offset: string;
  planned_offset: string;
  partition_ended: boolean;
};

export type CsvDraftOffer = { destination: CsvDestination; sql: string };
export type CsvPlanBinding = { plan_sha256: string; table_id: string; source_id: string; definition: TableDefinition };

export function csvDestinationCurrent(destination: CsvDestination, scope: Cut): boolean {
  const observed = destination.cut;
  return observed.instance_id === scope.instance_id && observed.run_id === scope.run_id &&
    BigInt(observed.published_commit) >= BigInt(scope.published_commit);
}

function sameColumns(first: InputColumn[], second: InputColumn[]): boolean {
  return first.length === second.length && first.every((column, index) => {
    const expected = second[index];
    return expected !== undefined && column.column_id === expected.column_id && column.name === expected.name &&
      column.type === expected.type && column.nullable === expected.nullable;
  });
}

export function checkedCsvDestination(review: CsvReview, binding: CsvPlanBinding, scope: Cut, catalog: Catalog, inventory: SourceInventory): CsvDestination {
  if (!review.plan_sha256 || binding.plan_sha256 !== review.plan_sha256 || binding.table_id !== review.table_id ||
      binding.source_id !== review.source_id) throw new Error("Verify a review bound to its original prepared plan.");
  const { instance_id, run_id, published_commit } = catalog;
  if (scope.instance_id !== instance_id || scope.run_id !== run_id || BigInt(published_commit) < BigInt(scope.published_commit) ||
      inventory.instance_id !== instance_id || inventory.run_id !== run_id || inventory.published_commit !== published_commit) {
    throw new Error("The workspace moved during the destination check. Check again.");
  }
  const originals = catalog.operations.filter((entry) => entry.operation === "create_table");
  const candidates = originals.filter((entry) => entry.catalog_id === review.table_id);
  const names = originals.filter((entry) => entry.definition.name === review.table_name);
  // The prepared snapshot has schema version 1. RowVane sends effective table overrides only after a migration.
  if (candidates.length !== 1 || names.length !== 1 || candidates[0] !== names[0] ||
      catalog.tables?.some((entry) => entry.table_id === review.table_id || entry.definition.name === review.table_name)) {
    throw new Error("The reviewed table ID or schema does not match the running workspace.");
  }
  const table = candidates[0];
  const definition = table?.definition;
  const key = definition?.columns.find((column) => column.column_id === definition.primary_key_column_id);
  if (!table || !definition || definition.name !== review.table_name || key?.name !== review.primary_key ||
      definition.primary_key_column_id !== binding.definition.primary_key_column_id ||
      !sameColumns(definition.columns, binding.definition.columns) || (table.schema_version ?? "1") !== "1") {
    throw new Error("The reviewed table ID or schema does not match the running workspace.");
  }

  const schema_version = table.schema_version ?? "1";
  const source = inventory.sources.find((entry) => entry.source_id === review.source_id);
  const partition = source?.partitions[0];
  if (!source || source.table_id !== review.table_id || source.epoch !== "1" || source.schema_version !== schema_version ||
      source.mode !== "versioned" || source.retention !== "keep_rows" || source.partitions.length !== 1 || partition?.partition !== 0) {
    throw new Error("The reviewed ordered source does not match the table's current source binding.");
  }
  return { cut: { instance_id, run_id, published_commit }, table_id: review.table_id, source_id: review.source_id,
    table_name: review.table_name, schema_version, source_offset: partition.high_water, planned_offset: review.transactions,
    partition_ended: partition.partition_ended };
}

type LocalFile = Pick<Blob, "size" | "arrayBuffer">;

function planColumns(raw: unknown): InputColumn[] {
  if (!Array.isArray(raw)) throw invalid();
  const columns = raw.map((entry) => {
    const { column_id, name, type, nullable } = fields(entry, ["column_id", "name", "type", "nullable"]);
    if (!validId(column_id) || !validIdentifier(name) || !validInputType(type) || typeof nullable !== "boolean") throw invalid();
    return { column_id, name, type, nullable };
  });
  if (new Set(columns.map((column) => column.column_id)).size !== columns.length) throw invalid();
  return columns;
}

function strictCsvJson(bytes: ArrayBuffer, allowBom = false): unknown {
  const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: !allowBom }).decode(bytes);
  const document: unknown = JSON.parse(text);
  let lexicalKeys = 0;
  for (const token of text.matchAll(/"(?:[^"\\]|\\.)*"[ \t\r\n]*(:)?|(-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)/gs)) {
    if (token[1]) lexicalKeys++;
    if (token[2] !== undefined && !/^(?:0|[1-9][0-9]*)$/.test(token[2])) throw invalid();
  }
  let parsedKeys = 0;
  const pending = [document];
  while (pending.length) {
    const item = pending.pop();
    if (Array.isArray(item)) {
      for (const entry of item) pending.push(entry);
    } else if (item && typeof item === "object") {
      const values = Object.values(item);
      parsedKeys += values.length;
      for (const entry of values) pending.push(entry);
    }
  }
  if (parsedKeys !== lexicalKeys) throw invalid();
  return document;
}

export async function verifyCsvHandoffPlan(review: CsvReview, file: LocalFile): Promise<{ matches: boolean; binding?: CsvPlanBinding }> {
  if (!review.plan_sha256 || !file.size || file.size > REVIEW_BYTES) return { matches: false };
  const bytes = await file.arrayBuffer();
  if (bytes.byteLength !== file.size || !await matchesBytesDigest(bytes, review.plan_sha256)) return { matches: false };
  try {
    const plan = fields(strictCsvJson(bytes), ["kind", "table_id", "source_id", "total_rows", "file_sha256", "catalog_manifest", "import_manifest"]);
    if (plan.kind !== PLAN_KIND || plan.table_id !== review.table_id || plan.source_id !== review.source_id ||
        plan.total_rows !== review.total_rows || plan.file_sha256 !== review.file_sha256) throw invalid();
    const manifest = fields(plan.catalog_manifest, ["format_version", "tables", "views"]);
    if (manifest.format_version !== "1" || !Array.isArray(manifest.tables) || manifest.tables.length !== 1 ||
        !Array.isArray(manifest.views) || manifest.views.length) throw invalid();
    const table = fields(manifest.tables[0], ["table_id", "definition"]);
    if (table.table_id !== review.table_id) throw invalid();
    const { name, primary_key_column_id, columns: rawColumns } = fields(table.definition, ["name", "primary_key_column_id", "columns"]);
    const columns = planColumns(rawColumns);
    const key = columns.find((column) => column.column_id === primary_key_column_id);
    if (name !== review.table_name || !validId(primary_key_column_id) || key?.name !== review.primary_key ||
        columns.length !== review.columns.length || columns.some((column, index) => {
          const expected = review.columns[index];
          return !expected || column.name !== expected.name || column.type !== expected.type || column.nullable !== expected.nullable;
        })) throw invalid();
    const importManifest = plan.import_manifest as Record<string, unknown> | null;
    const grouped = !!importManifest && Object.hasOwn(importManifest, "transaction_rows");
    const source = fields(importManifest, ["format_version", "format", "table_id", "source_id", "file_sha256", "epoch", "mode",
      "partition", "partitions", "primary_key_column_id", "columns", ...(grouped ? ["transaction_rows"] : [])]);
    if (source.format_version !== "1" || source.format !== "csv_snapshot" || source.mode !== "versioned" || source.epoch !== "1" ||
        source.partition !== 0 || source.partitions !== 1 || source.table_id !== review.table_id || source.source_id !== review.source_id ||
        source.file_sha256 !== review.file_sha256 || source.primary_key_column_id !== primary_key_column_id ||
        !sameColumns(columns, planColumns(source.columns))) throw invalid();
    const total = Number(review.total_rows);
    const groups = source.transaction_rows;
    if (grouped && groups !== null) {
      if (!Array.isArray(groups) || !groups.length || groups.length !== Number(review.transactions) ||
          groups.some((size) => !Number.isInteger(size) || size < 1 || size > BATCH_ROWS_LIMIT) ||
          groups.reduce((sum, size) => sum + size, 0) !== total ||
          groups.reduce((largest, size) => Math.max(largest, size), 0) !== Number(review.largest_transaction_rows)) throw invalid();
    } else if (review.transactions !== review.total_rows || Number(review.largest_transaction_rows) !== (total ? 1 : 0)) throw invalid();
    return { matches: true, binding: { plan_sha256: review.plan_sha256, table_id: review.table_id, source_id: review.source_id,
      definition: { name, primary_key_column_id, columns } } };
  } catch {
    // Older review-only artifacts can still match a file without establishing a live draft binding.
    return { matches: true };
  }
}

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
    document = strictCsvJson(bytes, true);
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
