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

test("version two profiles retain bounded physical key issue locations", async () => {
  const located = {
    ...profile, kind: "rowvane-csv-snapshot-profile-v2", total_rows: "6",
    primary_key: { column: "sku", null_rows: "1", empty_rows: "2", duplicate_rows: "2" },
    columns: [{ ...profile.columns[0], null_rows: "1", empty_rows: "2" }, ...profile.columns.slice(1)],
    key_issues: [
      { kind: "null", line: "4", byte_offset: "42" },
      { kind: "empty", line: "5", byte_offset: "52" },
      { kind: "duplicate", line: "6", byte_offset: "60", first_occurrence: { line: "2", byte_offset: "22" } },
      { kind: "empty_duplicate", line: "7", byte_offset: "71", first_occurrence: { line: "5", byte_offset: "52" } },
    ],
    key_issues_truncated: false,
  };
  assert.deepEqual(await readCsvProfile(asFile(located)), located);
  const truncated = { ...profile, kind: located.kind, total_rows: "26",
    primary_key: { ...profile.primary_key, duplicate_rows: "25" }, key_issues_truncated: true,
    key_issues: Array.from({ length: 20 }, (_, i) => ({ kind: "duplicate", line: String(i + 3),
      byte_offset: String(5 + 2 * i), first_occurrence: { line: "2", byte_offset: "3" } })),
  };
  assert.deepEqual(await readCsvProfile(asFile(truncated)), truncated);
  const clean = { ...profile, kind: located.kind, key_issues: [], key_issues_truncated: false };
  assert.deepEqual(await readCsvProfile(asFile(clean)), clean);
  for (const invalid of [
    { ...located, kind: profile.kind },
    { ...located, key_issues_truncated: true },
    { ...located, key_issues: located.key_issues.slice(1) },
    { ...located, key_issues: [...located.key_issues].reverse() },
    { ...located, key_issues: [{ ...located.key_issues[0], key: "raw" }, ...located.key_issues.slice(1)] },
    { ...located, key_issues: [{ ...located.key_issues[0], line: "04" }, ...located.key_issues.slice(1)] },
    { ...located, key_issues: [{ ...located.key_issues[0], byte_offset: "16777216" }, ...located.key_issues.slice(1)] },
    { ...located, key_issues: [...located.key_issues.slice(0, 2), { ...located.key_issues[2], first_occurrence: { line: "6", byte_offset: "60" } }, located.key_issues[3]] },
    { ...located, key_issues: [...located.key_issues.slice(0, 3), { ...located.key_issues[3], first_occurrence: { line: "2", byte_offset: "22" } }] },
    { ...truncated, key_issues: [...truncated.key_issues, { ...truncated.key_issues[19], line: "23", byte_offset: "45" }] },
    { ...truncated, key_issues_truncated: false },
  ]) await assert.rejects(readCsvProfile(asFile(invalid)), /RowVane CSV profile/);
});

test("duplicate references must agree on record positions and fit the number of distinct nonempty keys", async () => {
  const located = {
    ...profile, kind: "rowvane-csv-snapshot-profile-v2", total_rows: "5",
    primary_key: { ...profile.primary_key, empty_rows: "1", duplicate_rows: "2" },
    columns: [{ ...profile.columns[0], empty_rows: "1" }, ...profile.columns.slice(1)],
    key_issues: [
      { kind: "empty", line: "4", byte_offset: "40" },
      { kind: "duplicate", line: "5", byte_offset: "50", first_occurrence: { line: "3", byte_offset: "30" } },
      { kind: "duplicate", line: "6", byte_offset: "60", first_occurrence: { line: "2", byte_offset: "22" } },
    ], key_issues_truncated: false,
  };
  assert.deepEqual(await readCsvProfile(asFile(located)), located);
  for (const first_occurrence of [
    { line: "2", byte_offset: "1" },
    { line: "3", byte_offset: "22" }, { line: "2", byte_offset: "30" },
    { line: "2", byte_offset: "31" }, { line: "2", byte_offset: "41" },
    { line: "4", byte_offset: "40" }, { line: "5", byte_offset: "50" },
  ]) {
    const invalid = structuredClone(located);
    invalid.key_issues[2].first_occurrence = first_occurrence;
    await assert.rejects(readCsvProfile(asFile(invalid)), /RowVane CSV profile/);
  }
  const impossibleLines = structuredClone(located);
  impossibleLines.key_issues[2].line = "20";
  await assert.rejects(readCsvProfile(asFile(impossibleLines)), /RowVane CSV profile/);
  await assert.rejects(readCsvProfile(asFile({ ...located, total_rows: "4" })), /RowVane CSV profile/);
});

test("a nonempty duplicate past the first 20 issues still requires an original record", async () => {
  const first = { line: "2", byte_offset: "22" };
  const truncated = {
    ...profile, kind: "rowvane-csv-snapshot-profile-v2", total_rows: "22",
    primary_key: { ...profile.primary_key, empty_rows: "20", duplicate_rows: "20" },
    columns: [{ ...profile.columns[0], empty_rows: "20" }, ...profile.columns.slice(1)],
    key_issues: [{ kind: "empty", ...first }, ...Array.from({ length: 19 }, (_, i) => ({
      kind: "empty_duplicate", line: String(i + 3), byte_offset: String(30 + i * 8), first_occurrence: first,
    }))], key_issues_truncated: true,
  };
  assert.deepEqual(await readCsvProfile(asFile(truncated)), truncated);
  await assert.rejects(readCsvProfile(asFile({ ...truncated, total_rows: "21" })), /RowVane CSV profile/);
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
