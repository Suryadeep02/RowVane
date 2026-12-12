import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { readCsvReview, matchesReviewedCsv } from "../src/csv-import-review.ts";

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
});
