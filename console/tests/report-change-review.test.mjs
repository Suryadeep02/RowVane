import assert from "node:assert/strict";
import test from "node:test";
import { parseReportChangeReview, readReportEvidence } from "../src/report-rehearsal.ts";

const warehouse = { name: "warehouse", type: "text", nullable: false };
const count = { name: "shipments", type: "int128", nullable: false };
const renamed = { ...count, name: "items" };
const baseline = { values: ["east", "2"], multiplicity: "1" };
const candidate = { values: ["east", "1"], multiplicity: "1" };
const seed = { name: "Seed", commit: "5", outcome: "matched", baseline_only: [], candidate_only: [] };
const correction = {
  name: "Quantity becomes unknown", commit: "6", outcome: "different",
  baseline_only: [baseline], candidate_only: [candidate], retry_after_restart: "receipt_and_both_results_matched",
};
const report = {
  format: "rowvane-report-change-review-v1",
  outcome: "different", schema_sha256: "a".repeat(64), suite_sha256: "b".repeat(64),
  baseline_sql_sha256: "c".repeat(64), candidate_sql_sha256: "d".repeat(64),
  cases: [{
    name: "A late correction clears the quantity",
    baseline_columns: [warehouse, count], candidate_columns: [warehouse, count],
    schema_changes: [], checks: [seed, correction],
  }],
};

test("report evidence reads a same-cut observed comparison", async () => {
  assert.deepEqual(parseReportChangeReview(report), report);
  const contents = new Blob([JSON.stringify(report)]);
  assert.deepEqual(await readReportEvidence(contents), report);
});

test("report review tracks alias and shape changes independently of row comparison", () => {
  const input = structuredClone(report);
  const example = input.cases[0];
  example.candidate_columns[1] = renamed;
  example.schema_changes = [{ position: 2, baseline: count, candidate: renamed }];
  example.checks = [seed];
  assert.deepEqual(parseReportChangeReview(input), input);

  example.candidate_columns = [warehouse];
  example.schema_changes = [{ position: 2, baseline: count, candidate: null }];
  example.checks = [{ ...seed, outcome: "incompatible" }];
  assert.deepEqual(parseReportChangeReview(input), input);

  example.checks = [seed];
  assert.throws(() => parseReportChangeReview(input), /review/);
});

test("report review rejects inconsistent claimed evidence", () => {
  const changes = [
    (data) => { data.outcome = "matched"; },
    (data) => { data.cases[0].checks[1].commit = "7"; },
    (data) => { data.cases[0].checks[1].outcome = "matched"; },
    (data) => { data.cases[0].checks.push({ ...data.cases[0].checks[1], commit: "7" }); },
    (data) => { data.cases[0].checks[1].candidate_only = [baseline]; },
    (data) => { data.cases[0].checks[1].candidate_only = [{ ...candidate, values: ["east", null] }]; },
    (data) => { data.cases[0].candidate_columns[1] = renamed; },
    (data) => { data.cases[0].schema_changes.push({ position: 2, baseline: count, candidate: renamed }); },
  ];
  for (const change of changes) {
    const input = structuredClone(report);
    change(input);
    assert.throws(() => parseReportChangeReview(input), /review/);
  }
});

test("report review preserves only possible bounded witness-reduction counts", () => {
  const reduced = structuredClone(report);
  reduced.minimization = { attempts: 6, accepted: 2, refused: 1, completed: true };
  assert.deepEqual(parseReportChangeReview(reduced), reduced);
  for (const change of [{ attempts: 13 }, { accepted: 6 }, { completed: false }, { refused: -1 }]) {
    const invalid = structuredClone(reduced);
    Object.assign(invalid.minimization, change);
    assert.throws(() => parseReportChangeReview(invalid), /review/);
  }
  reduced.cases[0].checks = [seed];
  reduced.outcome = "matched";
  assert.throws(() => parseReportChangeReview(reduced), /review/);
});

test("a single pair of definitions keeps the same output schemas across all cases", () => {
  const input = structuredClone(report);
  input.cases.push({ ...input.cases[0], name: "Another independent case", checks: [seed] });
  assert.deepEqual(parseReportChangeReview(input), input);
  const differentType = { ...count, type: "text" };
  input.cases[1].baseline_columns = [warehouse, differentType];
  input.cases[1].candidate_columns = [warehouse, differentType];
  assert.throws(() => parseReportChangeReview(input), /review/);
});
