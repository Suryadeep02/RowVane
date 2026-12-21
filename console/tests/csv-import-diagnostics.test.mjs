import assert from "node:assert/strict";
import test from "node:test";
import { readCsvDiagnostics, checkCsvDiagnosticFiles } from "../src/csv-import-diagnostics.ts";

const schema = {
  name: "Stock", primary_key: "sku",
  columns: [
    { name: "sku", type: "text", nullable: false },
    { name: "qty", type: "int64", nullable: false },
    { name: "price", type: "decimal(4,2)", nullable: true },
  ],
};
const asFile = (value) => new Blob([JSON.stringify(value)]);
const csv = new Blob(["sku,qty,price\r\n001,null,1.234\r\n002,8,null\r\n"]);
const schemaFile = asFile(schema);
const digest = async (file) => Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256", await file.arrayBuffer())),
  (byte) => byte.toString(16).padStart(2, "0")).join("");

const report = {
  kind: "rowvane-csv-snapshot-diagnostics-v1", table_name: schema.name, primary_key: schema.primary_key,
  file_sha256: await digest(csv), file_bytes: String(csv.size),
  schema_sha256: await digest(schemaFile), schema_bytes: String(schemaFile.size),
  total_rows: "2", invalid_rows: "1", invalid_cells: "2",
  columns: schema.columns.map((column, index) => ({ ...column, invalid_cells: index === 0 ? "0" : "1" })),
  issues: [
    { kind: "null_not_allowed", column: "qty", line: "2", byte_offset: "15" },
    { kind: "invalid_type", column: "price", line: "2", byte_offset: "15" },
  ],
  issues_truncated: false,
};

test("CSV diagnostics preserve multiple bad cells on the same physical record and verify exact files", async () => {
  const checked = await readCsvDiagnostics(asFile(report));
  assert.deepEqual(checked, report);
  assert.equal(await checkCsvDiagnosticFiles(checked, csv, schemaFile), true);
  const changedCsv = new Blob([(await csv.text()).replace("001", "003")]);
  const changedSchema = asFile({ ...schema, name: "Other" });
  assert.equal(changedCsv.size, csv.size);
  assert.equal(changedSchema.size, schemaFile.size);
  assert.equal(await checkCsvDiagnosticFiles(checked, changedCsv, schemaFile), false);
  assert.equal(await checkCsvDiagnosticFiles(checked, csv, changedSchema), false);
  assert.equal(await checkCsvDiagnosticFiles({ ...checked, table_name: "Other" }, csv, schemaFile), false);
});

test("CSV diagnostics reject impossible counts, positions, unknown cells and ambiguous JSON", async () => {
  for (const invalid of [
    { ...report, invalid_rows: "0" },
    { ...report, total_rows: "100001" },
    { ...report, invalid_cells: "3" },
    { ...report, issues_truncated: true },
    { ...report, schema_sha256: "A".repeat(64) },
    { ...report, issues: report.issues.slice(1) },
    { ...report, issues: [...report.issues].reverse() },
    { ...report, issues: [report.issues[0], { ...report.issues[1], byte_offset: "16" }] },
    { ...report, issues: [report.issues[0], { ...report.issues[1], column: "not_in_schema" }] },
    { ...report, issues: [report.issues[0], { ...report.issues[1], kind: "null_not_allowed" }] },
    { ...report, issues: [report.issues[0], { ...report.issues[1], kind: "value_limit" }] },
    { ...report, issues: [report.issues[0], { ...report.issues[1], value: "private" }] },
    { ...report, issues: report.issues.map((issue) => ({ ...issue, line: "03", byte_offset: "15" })) },
    { ...report, columns: [{ ...report.columns[0], nullable: true }, ...report.columns.slice(1)] },
  ]) await assert.rejects(readCsvDiagnostics(asFile(invalid)), /CSV diagnostic/);
  const duplicate = JSON.stringify(report).replace('"total_rows":', '"total_rows":"999", "total_rows":');
  await assert.rejects(readCsvDiagnostics(new Blob([duplicate])), /CSV diagnostic/);
});

test("CSV diagnostics report exact total counts beyond the first twenty locations", async () => {
  const truncated = {
    ...report, total_rows: "25", invalid_rows: "25", invalid_cells: "25", file_bytes: "1024",
    columns: report.columns.map((column, index) => ({ ...column, invalid_cells: index === 1 ? "25" : "0" })),
    issues: Array.from({ length: 20 }, (_, index) => ({ kind: "invalid_type", column: "qty", line: String(index + 2), byte_offset: String(index * 8 + 15) })),
    issues_truncated: true,
  };
  assert.deepEqual(await readCsvDiagnostics(asFile(truncated)), truncated);
  await assert.rejects(readCsvDiagnostics(asFile({ ...truncated, invalid_rows: "24" })), /CSV diagnostic/);
  const impossible = { ...truncated, invalid_cells: "35", columns: truncated.columns.map((column, index) =>
    index === 0 ? { ...column, invalid_cells: "10" } : column) };
  await assert.rejects(readCsvDiagnostics(asFile(impossible)), /CSV diagnostic/);
  const clean = { ...report, columns: report.columns.map((column) => ({ ...column, invalid_cells: "0" })),
    invalid_rows: "0", invalid_cells: "0", issues: [] };
  assert.deepEqual(await readCsvDiagnostics(asFile(clean)), clean);
});
