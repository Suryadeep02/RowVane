import assert from "node:assert/strict";
import test from "node:test";
import { parseReportRehearsal, readReportRehearsal, REHEARSAL_REPORT_BYTES } from "../src/report-rehearsal.ts";

const expected = { values: ["9007199254740993", null], multiplicity: "2" };
const inserted = { values: ["9007199254740993", "east"], multiplicity: "2" };
const baseline = {
  name: "Seed", commit: "9007199254740993", fresh_calculation: "matched", missing: [], unexpected: [],
};
const change = {
  name: "Customer arrives", commit: "9007199254740994", fresh_calculation: "matched",
  missing: [], unexpected: [], delta: { added: [inserted], removed: [expected] },
  retry_after_restart: "receipt_and_result_matched",
};
const report = {
  format: "rowvane-report-rehearsal-result-v1",
  outcome: "matched",
  expectations: "reviewed",
  schema_sha256: "a".repeat(64), suite_sha256: "b".repeat(64), sql_sha256: "c".repeat(64),
  cases: [{
    name: "Late customer",
    outcome: "matched",
    columns: [{ name: "customer", type: "int64", nullable: false }, { name: "segment", type: "text", nullable: true }],
    checks: [baseline, change],
  }],
};

test("report rehearsal keeps exact commit strings, null, and multiplicity", () => {
  assert.deepEqual(parseReportRehearsal(report), report);
  assert.equal(parseReportRehearsal(report).cases[0].checks[1].delta.removed[0].values[1], null);
});

test("report rehearsal labels unreviewed expectations and accepts a first counterexample", () => {
  const failure = structuredClone(report);
  failure.outcome = failure.cases[0].outcome = "counterexample";
  failure.expectations = "unreviewed";
  failure.cases[0].columns[1].nullable = false;
  failure.cases[0].checks = [{ ...baseline, missing: [expected] }];
  assert.deepEqual(parseReportRehearsal(failure), failure);
  failure.cases[0].checks.push(change);
  assert.throws(() => parseReportRehearsal(failure), /rehearsal/);
});

test("report rehearsal rejects false success and malformed result types", () => {
  const mutations = [
    (data) => { data.cases[0].checks[0].missing = [expected]; },
    (data) => { data.cases[0].checks[1].commit = "9007199254740993"; },
    (data) => { data.cases[0].checks[1].delta.added[0].values[0] = 9007199254740992; },
    (data) => { data.cases[0].checks[1].delta.removed[0].values[0] = null; },
    (data) => { data.cases[0].checks[1].delta.added[0].multiplicity = "01"; },
    (data) => { data.cases[0].checks[1].delta.added[0].values.pop(); },
    (data) => { data.cases[0].checks[1].delta.added.push(inserted); },
    (data) => { data.cases[0].checks[1].delta.added.push(expected); },
    (data) => { data.cases[0].checks[1].retry_after_restart = "assumed"; },
    (data) => { data.sql_sha256 = "has no checksum"; },
  ];
  for (const mutate of mutations) {
    const changed = structuredClone(report);
    mutate(changed);
    assert.throws(() => parseReportRehearsal(changed), /rehearsal/);
  }
});

test("report rehearsal rejects oversized and invalid UTF-8 files before interpreting", async () => {
  const tooLarge = { size: REHEARSAL_REPORT_BYTES + 1, arrayBuffer: () => assert.fail("read oversized report") };
  await assert.rejects(readReportRehearsal(tooLarge), /size/);
  await assert.rejects(readReportRehearsal(new Blob([Uint8Array.of(0xc0, 0x80)])), /rehearsal/);
  assert.deepEqual(await readReportRehearsal(new Blob([JSON.stringify(report)])), report);
});

test("report rehearsal accepts wide native output schemas", () => {
  const wide = structuredClone(report);
  wide.cases[0].checks = [baseline];
  const columns = Array.from({ length: 1_025 }, (_, index) => ({ ...report.cases[0].columns[0], name: `item_${index}` }));
  wide.cases[0].columns = columns;
  assert.equal(parseReportRehearsal(wide).cases[0].columns.length, 1_025);
  wide.cases[0].columns = [...columns, ...columns];
  assert.throws(() => parseReportRehearsal(wide), /rehearsal/);
});
