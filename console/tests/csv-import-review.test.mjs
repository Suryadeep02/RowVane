import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { readCsvReview, matchesReviewedCsv, checkedCsvDestination, csvDestinationCurrent, verifyCsvHandoffPlan } from "../src/csv-import-review.ts";

const id = (n) => "f995429c-8364-4a96-b5fe-" + String(n).padStart(12, "0");
const csv = "sku,note\r\n001,\"first\r\nsecond\"\r\n002,\"null\"\r\n003,null\r\n";
const review = {
  kind: "rowvane-csv-snapshot-review-v1",
  file_sha256: createHash("sha256").update(csv).digest("hex"), file_bytes: String(Buffer.byteLength(csv)),
  table_name: "Stock from sheet", table_id: id(1), source_id: id(2), total_rows: "3",
  transactions: "2", largest_transaction_rows: "2", primary_key: "sku",
  columns: [{ name: "sku", type: "text", nullable: false }, { name: "note", type: "text", nullable: true }],
};
const file = (document) => new Blob([JSON.stringify(document)]);

test("review matches the original bytes, including CRLF, multiline text and quoted null", async () => {
  assert.deepEqual(await readCsvReview(file(review)), review);
  assert.equal(await matchesReviewedCsv(review, new Blob([csv])), true);
  assert.equal(await matchesReviewedCsv(review, new Blob([csv.replace("001", "007")])), false);
  assert.equal(await matchesReviewedCsv(review, new Blob([csv.replaceAll("\r\n", "\n")])), false);
});

test("review rejects ambiguous types, metadata that could carry rows, and impossible grouped counts", async () => {
  const key = review.columns[0];
  for (const document of [
    { ...review, kind: "wrong-format" },
    { ...review, file_sha256: "0".repeat(63) },
    { ...review, file_bytes: "16777217" },
    { ...review, total_rows: "03" },
    { ...review, transactions: "3" },
    { ...review, transactions: "1" },
    { ...review, largest_transaction_rows: "1" },
    { ...review, largest_transaction_rows: "3" },
    { ...review, rows: [["001", "private"]] },
    { ...review, table_id: "123" },
    { ...review, columns: [{ ...key, nullable: true }] },
    { ...review, columns: [key, { ...key, type: "int64" }] },
    { ...review, columns: [key, { name: "amount", type: "decimal(29,2)", nullable: true }] },
    { ...review, columns: [key, { name: "notes\0", type: "text", nullable: false }] },
  ]) {
    await assert.rejects(readCsvReview(file(document)), /valid RowVane CSV review/);
  }
  await assert.rejects(readCsvReview(new Blob([new Uint8Array(256 * 1024 + 1)])), /256 KiB/);
  await assert.rejects(readCsvReview(new Blob([new Uint8Array([255])])), /valid RowVane CSV review/);
});

test("the reviewer supports an empty plan and never reads a size mismatch", async () => {
  const empty = { ...review, total_rows: "0", transactions: "0", largest_transaction_rows: "0" };
  assert.deepEqual(await readCsvReview(file(empty)), empty);
  assert.equal(await matchesReviewedCsv(review, {
    size: 16 * 1024 * 1024 + 1,
    arrayBuffer: () => assert.fail("an oversized CSV must not be read"),
  }), false);
});

test("accounting for a prepared plan does not alter existing standalone review files", async () => {
  const bound = { ...review, kind: "rowvane-csv-snapshot-review-v2", plan_sha256: "a".repeat(64) };
  assert.deepEqual(await readCsvReview(file(bound)), bound);
  for (const changed of [
    { ...bound, plan_sha256: "a".repeat(63) },
    { ...bound, plan_sha256: undefined },
    { ...bound, kind: review.kind },
  ]) {
    await assert.rejects(readCsvReview(file(changed)), /valid RowVane CSV review/);
  }
  const duplicated = JSON.stringify(bound).replace('"source_id":', `"source_id":"${id(8)}","source_id":`);
  await assert.rejects(readCsvReview(new Blob([duplicated])), /valid RowVane CSV review/);
});

test("CSV report handoff binds a reviewed plan to the exact catalog table and source at one cut", () => {
  const bound = { ...review, kind: "rowvane-csv-snapshot-review-v2", plan_sha256: "a".repeat(64) };
  const scope = { instance_id: id(10), run_id: id(11), published_commit: "9007199254740992" };
  const observed = { ...scope, published_commit: "9007199254740993" };
  const table = { operation: "create_table", catalog_id: bound.table_id, schema_version: "1", definition: {
    name: bound.table_name, primary_key_column_id: id(3), columns: bound.columns.map((column, index) => ({ ...column, column_id: id(3 + index) })) } };
  const binding = { plan_sha256: bound.plan_sha256, table_id: bound.table_id, source_id: bound.source_id, definition: table.definition };
  const source = { source_id: bound.source_id, table_id: bound.table_id, epoch: "1", schema_version: "1", mode: "versioned", retention: "keep_rows",
    partitions: [{ partition: 0, high_water: "1", partition_ended: false, control_sequence: "0" }] };
  const catalog = { ...observed, operations: [table] }, inventory = { ...observed, sources: [source] };
  assert.deepEqual(checkedCsvDestination(bound, binding, scope, catalog, inventory), {
    cut: observed, table_id: bound.table_id, source_id: bound.source_id, table_name: bound.table_name,
    schema_version: "1", source_offset: "1", planned_offset: "2", partition_ended: false,
  });
  const destination = checkedCsvDestination(bound, binding, scope, catalog, inventory);
  assert.equal(csvDestinationCurrent(destination, scope), true);
  assert.equal(csvDestinationCurrent(destination, observed), true);
  assert.equal(csvDestinationCurrent(destination, { ...observed, published_commit: "9007199254740994" }), false);
  assert.equal(csvDestinationCurrent(destination, { ...observed, run_id: id(12) }), false);
  assert.throws(() => checkedCsvDestination(review, binding, scope, catalog, inventory));
  assert.throws(() => checkedCsvDestination(bound, { ...binding, plan_sha256: "b".repeat(64) }, scope, catalog, inventory));
  for (const changed of [
    { ...catalog, published_commit: scope.published_commit },
    { ...catalog, operations: [{ ...table, catalog_id: id(9) }] },
    { ...catalog, operations: [table, { ...table, catalog_id: id(9) }] },
    { ...catalog, operations: [table, { ...table, definition: { ...table.definition, name: "wrong" } }] },
    { ...catalog, operations: [{ ...table, definition: { ...table.definition, name: "wrong" } }],
      tables: [{ table_id: table.catalog_id, schema_version: "1", definition: table.definition }] },
    { ...catalog, operations: [{ ...table, definition: { ...table.definition, name: "wrong" } }] },
    { ...catalog, operations: [{ ...table, definition: { ...table.definition, primary_key_column_id: id(4) } }] },
    { ...catalog, operations: [{ ...table, definition: { ...table.definition, columns: [table.definition.columns[0], { ...table.definition.columns[1], column_id: id(8) }] } }] },
    { ...catalog, operations: [{ ...table, definition: { ...table.definition, columns: [{ ...table.definition.columns[0], type: "int64" }, table.definition.columns[1]] } }] },
    { ...catalog, tables: [{ table_id: table.catalog_id, schema_version: "2", definition: { ...table.definition, columns: [...table.definition.columns, { name: "extra", column_id: id(17), type: "int64", nullable: true }] } }] },
  ]) assert.throws(() => checkedCsvDestination(bound, binding, scope, changed, inventory));
  for (const updated of [
    { ...inventory, run_id: id(12) }, { ...inventory, sources: [] },
    ...[{ source_id: id(8) }, { table_id: id(8) }, { epoch: "2" }, { schema_version: "2" }, { mode: "arrival_order" },
      { retention: "window_only" }, { partitions: [...source.partitions, { ...source.partitions[0], partition: 1 }] }].map((change) => ({ ...inventory, sources: [{ ...source, ...change }] })),
  ]) assert.throws(() => checkedCsvDestination(bound, binding, scope, catalog, updated));
});

test("a matching plan digest alone does not establish the table and column IDs for handoff", async () => {
  const definition = { name: review.table_name, primary_key_column_id: id(3), columns: review.columns.map((column, index) => ({ ...column, column_id: id(3 + index) })) };
  const plan = { kind: "rowvane-csv-snapshot-plan-v1", table_id: review.table_id, source_id: review.source_id, total_rows: review.total_rows,
    file_sha256: review.file_sha256, catalog_manifest: { format_version: "1", tables: [{ table_id: review.table_id, definition }], views: [] },
    import_manifest: { format_version: "1", format: "csv_snapshot", table_id: review.table_id, source_id: review.source_id, file_sha256: review.file_sha256,
      epoch: "1", mode: "versioned", partition: 0, partitions: 1, primary_key_column_id: id(3), columns: definition.columns, transaction_rows: [2, 1] } };
  const verified = async (document, override = {}) => {
    const contents = typeof document === "string" ? document : JSON.stringify(document);
    const plan_sha256 = createHash("sha256").update(contents).digest("hex");
    return verifyCsvHandoffPlan({ ...review, kind: "rowvane-csv-snapshot-review-v2", plan_sha256, ...override }, new Blob([contents]));
  };
  assert.deepEqual((await verified(plan)).binding?.definition, definition);
  const everyRow = { ...plan, import_manifest: { ...plan.import_manifest, transaction_rows: null } };
  assert.deepEqual((await verified(everyRow, { transactions: "3", largest_transaction_rows: "1" })).binding?.definition, definition);
  assert.deepEqual((await verified({ ...everyRow, total_rows: "0" }, { total_rows: "0", transactions: "0", largest_transaction_rows: "0" })).binding?.definition, definition);
  for (const [changed, override] of [
    [plan, { table_id: id(15) }], [plan, { source_id: id(15) }], [plan, { table_name: "Another" }],
    [{ ...plan, import_manifest: { ...plan.import_manifest, transaction_rows: [1, 2, 1] } }, {}],
    [{ ...plan, import_manifest: { ...plan.import_manifest, columns: [definition.columns[0], { ...definition.columns[1], column_id: id(17) }] } }, {}],
    [{ ...plan, catalog_manifest: { ...plan.catalog_manifest, views: [{ name: "unexpected" }] } }, {}],
    [JSON.stringify(plan).replace('"kind":', '"kind":"forged","kind":'), {}],
    [JSON.stringify(plan).replace('"partitions":1', '"partitions":1e0'), {}],
    [JSON.stringify(plan).replace('"partitions":1', '"partitions":1.000000000000000000001'), {}],
    [{ kind: "synthetic prepared plan fixture" }, {}],
  ]) assert.deepEqual(await verified(changed, override), { matches: true });
  assert.deepEqual(await verified(plan, { plan_sha256: "0".repeat(64) }), { matches: false });
});
