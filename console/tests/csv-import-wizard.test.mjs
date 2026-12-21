import assert from "node:assert/strict";
import test from "node:test";
import { readCsvProfile, suggestedCsvColumns, buildCsvSchema, firstCsvReport } from "../src/csv-import-wizard.ts";

const profile = {
  kind: "rowvane-csv-snapshot-profile-v1", total_rows: "3", table_name: "inventory",
  primary_key: { column: "sku", null_rows: "0", empty_rows: "0", duplicate_rows: "0" },
  columns: [
    { name: "sku", suggested_type: "text", nullable: false, null_rows: "0", empty_rows: "0" },
    { name: "category", suggested_type: "text", nullable: true, null_rows: "1", empty_rows: "0" },
    { name: "quantity", suggested_type: "int64", nullable: false, null_rows: "0", empty_rows: "0" },
  ],
};
const asFile = (value) => new Blob([JSON.stringify(value)]);

test("the schema uses the native suggestions and preserves a leading-zero text key", async () => {
  const parsed = await readCsvProfile(asFile(profile));
  assert.deepEqual(parsed, profile);
  assert.deepEqual(buildCsvSchema(parsed, "sku", suggestedCsvColumns(parsed)), {
    name: "inventory", primary_key: "sku", columns: [
      { name: "sku", type: "text", nullable: false },
      { name: "category", type: "text", nullable: true },
      { name: "quantity", type: "int64", nullable: false },
    ],
  });
  const edited = suggestedCsvColumns(parsed);
  edited[2].type = "decimal(8,2)";
  assert.equal(buildCsvSchema(parsed, "sku", edited).columns[2].type, "decimal(8,2)");
  assert.throws(() => buildCsvSchema(parsed, "category", edited), /profile.*selected key/i);
  edited[1].nullable = false;
  assert.throws(() => buildCsvSchema(parsed, "sku", edited), /NULL/);
  edited[1].nullable = true;
  edited[2].type = "int128";
  assert.throws(() => buildCsvSchema(parsed, "sku", edited), /column type/i);
});

test("native key issues are visible but prevent a schema download", async () => {
  for (const [field, count] of [["duplicate_rows", "1"], ["null_rows", "1"], ["empty_rows", "1"]]) {
    const candidate = structuredClone(profile);
    candidate.primary_key[field] = count;
    if (field !== "duplicate_rows") candidate.columns[0][field] = count;
    const parsed = await readCsvProfile(asFile(candidate));
    assert.throws(() => buildCsvSchema(parsed, "sku", suggestedCsvColumns(parsed)), /primary key.*problems/i);
  }
});

test("native profile parsing rejects malformed counts, extra row data and inconsistent metadata", async () => {
  for (const invalid of [
    { ...profile, total_rows: "03" },
    { ...profile, total_rows: "100001" },
    { ...profile, rows: [["0012", "private", "5"]] },
    { ...profile, primary_key: { ...profile.primary_key, column: "missing" } },
    { ...profile, primary_key: { ...profile.primary_key, null_rows: "1" } },
    { ...profile, primary_key: { ...profile.primary_key, duplicate_rows: "3" } },
    { ...profile, columns: [profile.columns[0], profile.columns[0]] },
    { ...profile, columns: [{ ...profile.columns[0], suggested_type: "bool" }, profile.columns[1]] },
    { ...profile, columns: [profile.columns[0], { ...profile.columns[1], null_rows: "3", empty_rows: "1" }] },
    { ...profile, columns: [{ ...profile.columns[0], nullable: true }] },
    { ...profile, columns: [profile.columns[0], { ...profile.columns[1], nullable: false }] },
  ]) {
    await assert.rejects(readCsvProfile(asFile(invalid)), /RowVane CSV profile/);
  }
  await assert.rejects(readCsvProfile(new Blob([new Uint8Array(256 * 1024 + 1)])), /256 KiB/);
});

test("the first report reuses the reviewed table and columns, quoting identifiers", () => {
  const review = {
    table_id: "f995429c-8364-4a96-b5fe-000000000001", table_name: 'Stock "today"', primary_key: "sku",
    columns: [
      { name: "sku", type: "text", nullable: false },
      { name: "row_count", type: "text", nullable: true },
      { name: 'quantity "received"', type: "int64", nullable: false },
    ],
  };
  assert.equal(firstCsvReport(review, "row_count", ""),
    'SELECT "row_count", COUNT(*) AS "row_count_value" FROM "Stock ""today""" GROUP BY "row_count"');
  assert.equal(firstCsvReport(review, "row_count", 'quantity "received"'),
    'SELECT "row_count", SUM("quantity ""received""") AS "total" FROM "Stock ""today""" GROUP BY "row_count"');
  assert.equal(firstCsvReport(review, "", ""), 'SELECT COUNT(*) AS "row_count" FROM "Stock ""today"""');
  assert.equal(firstCsvReport(review, "sku", "sku"), undefined);
  assert.equal(firstCsvReport(review, "missing", ""), undefined);
});
