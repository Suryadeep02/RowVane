import assert from "node:assert/strict";
import test from "node:test";
import { readCsvComparison, checkCsvComparisonFiles } from "../src/csv-snapshot-comparison.ts";

const schema = {
  name: "Stock", primary_key: "id",
  columns: [
    { name: "id", type: "int64", nullable: false },
    { name: "qty", type: "int64", nullable: false },
    { name: "note", type: "text", nullable: true },
  ],
};
const asFile = (value) => new Blob([JSON.stringify(value)]);
const schemaFile = asFile(schema);
const before = new Blob(["id,qty,note\n1,7,null\n2,1,old\n3,9,same\n"]);
const after = new Blob(["id,qty,note\n3,9,same\n1,8,\"null\"\n4,2,new\n"]);
const digest = async (file) => Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", await file.arrayBuffer())),
  (byte) => byte.toString(16).padStart(2, "0")).join("");
const report = {
  kind: "rowvane-csv-snapshot-comparison-v1", table_name: schema.name, primary_key: schema.primary_key,
  schema_sha256: await digest(schemaFile), schema_bytes: String(schemaFile.size),
  before_sha256: await digest(before), before_bytes: String(before.size), before_rows: "3",
  after_sha256: await digest(after), after_bytes: String(after.size), after_rows: "3",
  added_rows: "1", changed_rows: "1", absent_rows: "1", unchanged_rows: "1",
  columns: schema.columns.map((column, index) => ({ ...column, changed_rows: index === 0 ? "0" : "1" })),
  changes: [
    { kind: "changed", before: { line: "2", byte_offset: "12" }, after: { line: "3", byte_offset: "21" } },
    { kind: "absent", before: { line: "3", byte_offset: "21" }, after: null },
    { kind: "added", before: null, after: { line: "4", byte_offset: "32" } },
  ],
  changes_truncated: false,
};

test("native CSV comparison verifies both exact original exports and schema", async () => {
  const checked = await readCsvComparison(asFile(report));
  assert.deepEqual(checked, report);
  assert.equal(await checkCsvComparisonFiles(checked, before, after, schemaFile), true);
  const changedBefore = new Blob([(await before.text()).replace("1,7,", "1,8,")]);
  const changedAfter = new Blob([(await after.text()).replace("4,2,", "5,2,")]);
  const changedSchema = asFile({ ...schema, name: "Other" });
  for (const [previous, current, typed] of [
    [changedBefore, after, schemaFile],
    [before, changedAfter, schemaFile],
    [before, after, changedSchema],
    [after, before, schemaFile],
  ]) {
    assert.equal(await checkCsvComparisonFiles(checked, previous, current, typed), false);
  }
  assert.equal(await checkCsvComparisonFiles({ ...checked, table_name: "Other" }, before, after, schemaFile), false);
});

test("file binding rejects forged line starts and row counts with valid original digests", async () => {
  for (const altered of [
    { ...report, changes: [{ ...report.changes[0], before: { line: "2", byte_offset: "13" } }, ...report.changes.slice(1)] },
    { ...report, changes: [...report.changes.slice(0, 2), { ...report.changes[2], after: { line: "5", byte_offset: "32" } }] },
    { ...report, before_rows: "4", after_rows: "4", unchanged_rows: "2" },
  ]) {
    const checked = await readCsvComparison(asFile(altered));
    assert.equal(await checkCsvComparisonFiles(checked, before, after, schemaFile), false);
  }
});

test("sampled record starts bind physical lines through BOM, quoted CRLF and a final record without LF", async () => {
  const prefix = '\uFEFFid,qty,note\r\n1,7,"first\r\nsecond ""quoted"""\r\n';
  const earlier = new Blob([prefix, '2,3,"end"']);
  const later = new Blob([prefix, '2,4,"end"']);
  const location = { line: "4", byte_offset: String(new Blob([prefix]).size) };
  const compared = {
    ...report, before_sha256: await digest(earlier), after_sha256: await digest(later),
    before_bytes: String(earlier.size), after_bytes: String(later.size), before_rows: "2", after_rows: "2",
    added_rows: "0", absent_rows: "0", changed_rows: "1", unchanged_rows: "1",
    columns: report.columns.map((column) => ({ ...column, changed_rows: column.name === "qty" ? "1" : "0" })),
    changes: [{ kind: "changed", before: location, after: location }],
  };
  assert.equal(await checkCsvComparisonFiles(await readCsvComparison(asFile(compared)), earlier, later, schemaFile), true);
  // This is a real physical line start, but it belongs to a quoted field
  // rather than the beginning of a data record.
  const inside = { line: "3", byte_offset: String(new Blob(['\uFEFFid,qty,note\r\n1,7,"first\r\n']).size) };
  const forged = { ...compared, changes: [{ kind: "changed", before: inside, after: location }] };
  assert.equal(await checkCsvComparisonFiles(await readCsvComparison(asFile(forged)), earlier, later, schemaFile), false);
});

test("CSV comparison rejects impossible totals, samples, positions and extra payloads", async () => {
  for (const invalid of [
    { ...report, added_rows: "2" },
    { ...report, before_rows: "100001" },
    { ...report, changes_truncated: true },
    { ...report, changes: report.changes.slice(1) },
    { ...report, changes: [{ ...report.changes[0], before: null }, ...report.changes.slice(1)] },
    { ...report, changes: [report.changes[0], { ...report.changes[1], before: report.changes[0].before }, report.changes[2]] },
    { ...report, changes: [report.changes[0], report.changes[1], { ...report.changes[2], after: { line: "4", byte_offset: "20" } }] },
    { ...report, changes: [{ ...report.changes[0], secret: "private cell" }, ...report.changes.slice(1)] },
    { ...report, changes: [{ ...report.changes[0], before: { line: "2", byte_offset: String(before.size) } }, ...report.changes.slice(1)] },
    { ...report, columns: [{ ...report.columns[0], changed_rows: "1" }, ...report.columns.slice(1)] },
    { ...report, columns: report.columns.map((column) => ({ ...column, changed_rows: "0" })) },
    { ...report, columns: [report.columns[0], report.columns[1], report.columns[1]] },
    { ...report, before_bytes: report.after_bytes, before_sha256: report.after_sha256 },
    { ...report, schema_sha256: "A".repeat(64) },
  ]) await assert.rejects(readCsvComparison(asFile(invalid)), /CSV comparison/);
  const duplicate = JSON.stringify(report).replace('"before_rows":', '"before_rows":"999","before_rows":');
  await assert.rejects(readCsvComparison(new Blob([duplicate])), /CSV comparison/);
});

test("empty complete files and exact counts beyond the twenty-location sample", async () => {
  const header = new Blob(["id,qty,note\n"]);
  const empty = {
    ...report, before_rows: "0", after_rows: "0", added_rows: "0", absent_rows: "0", changed_rows: "0", unchanged_rows: "0",
    before_bytes: String(header.size), after_bytes: String(header.size), before_sha256: await digest(header), after_sha256: await digest(header),
    columns: report.columns.map((column) => ({ ...column, changed_rows: "0" })), changes: [],
  };
  assert.deepEqual(await readCsvComparison(asFile(empty)), empty);
  assert.equal(await checkCsvComparisonFiles(empty, header, header, schemaFile), true);
  const rows = new Blob(["id,qty,note\n", ...Array.from({ length: 23 }, (_, index) => `${index + 10},1,x\n`)]);
  const truncated = {
    ...empty, after_rows: "23", added_rows: "23", changes_truncated: true, after_bytes: String(rows.size), after_sha256: await digest(rows),
    changes: Array.from({ length: 20 }, (_, index) => ({
      kind: "added", before: null, after: { line: String(index + 2), byte_offset: String(index * 7 + header.size) },
    })),
  };
  assert.deepEqual(await readCsvComparison(asFile(truncated)), truncated);
  assert.equal(await checkCsvComparisonFiles(truncated, header, rows, schemaFile), true);
  await assert.rejects(readCsvComparison(asFile({ ...truncated, after_rows: "24" })), /CSV comparison/);
});
