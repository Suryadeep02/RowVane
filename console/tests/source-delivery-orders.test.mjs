import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { readReportEvidence } from "../src/report-rehearsal.ts";

const read = (value) => readReportEvidence(new Blob([typeof value === "string" ? value : JSON.stringify(value)]));
const digest = (rows) => createHash("sha256").update(JSON.stringify(rows)).digest("hex");
const rows = [{ multiplicity: "2", values: [null] }];
const first = {
  step: 1, name: "Newer values", partition: 0, offset: "1", high_water: "1", commit: "4",
  outcomes: ["applied", "applied"], rejection: null, changed_key_count: "2",
  retry_after_restart: "not_requested", fresh_calculation: "matched", distinct_rows: 1, report_sha256: digest(rows),
};
const older = {
  ...first, step: 2, name: "Old values", partition: 1, commit: "5", outcomes: ["stale", "stale"], changed_key_count: "0",
  retry_after_restart: "receipt_and_result_matched",
};
const final = {
  rows, retained_keys: ["7", "8"].map((value) => ({ key: { type: "int64", value }, state: "live", revision: "2" })),
  confirmed_offsets: ["1", "1"],
};
const report = {
  format: "rowvane-source-delivery-orders-v1", outcome: "divergent", expectations: "reviewed",
  schema_sha256: "a".repeat(64), sql_sha256: "b".repeat(64), history_sha256: "c".repeat(64),
  source_table: "deliveries", partitions: 2, columns: [{ name: "value", type: "int64", nullable: true }],
  comparison: {
    report_equal: true, retained_keys_equal: true, confirmed_offsets_equal: false,
    intermediate_reports_differ: true, outcomes_differ: true, revision_conflicts: 0, numeric_overflows: 1,
  },
  schedules: [
    { order: [1, 2], steps: [first, older], final },
    { order: [2, 1], steps: [
      { ...older, commit: "3", high_water: "0", outcomes: [], rejection: "NUMERIC_OVERFLOW",
        retry_after_restart: "not_applicable_refused", distinct_rows: 0, report_sha256: digest([]) },
      { ...first },
    ], final: structuredClone({ ...final, confirmed_offsets: ["1", "0"] }) },
  ],
};

test("delivery orders distinguish a verified numeric refusal from changed final rows, keys and progress", async () => {
  assert.deepEqual(await read(report), report);
  const conflict = structuredClone(report);
  conflict.schedules[1].steps[0].rejection = "SOURCE_REVISION_CONFLICT";
  conflict.comparison.revision_conflicts = 1;
  conflict.comparison.numeric_overflows = 0;
  assert.deepEqual(await read(conflict), conflict);
});

test("a batch cannot change more keys than the schedule retained", async () => {
  const value = structuredClone(report);
  for (const trial of value.schedules) trial.final.retained_keys.pop();
  await assert.rejects(read(value), /delivery orders/);
});

test("each live key needs a change in the initially empty source", async () => {
  const value = structuredClone(report);
  value.schedules[0].steps[0].changed_key_count = "1";
  await assert.rejects(read(value), /delivery orders/);
});

test("newer tombstones can apply without row changes but must leave revision markers", async () => {
  const value = structuredClone(report);
  value.comparison.intermediate_reports_differ = false;
  for (const trial of value.schedules) {
    for (const step of trial.steps) Object.assign(step, { changed_key_count: "0", distinct_rows: 0, report_sha256: digest([]) });
    trial.final.rows = [];
    for (const marker of trial.final.retained_keys) marker.state = "deleted";
  }
  assert.deepEqual(await read(value), value);
  for (const marker of value.schedules[1].final.retained_keys) Object.assign(marker, { state: "unseen", revision: null });
  value.comparison.retained_keys_equal = false;
  await assert.rejects(read(value), /delivery orders/);
});

test("a refusal cannot seed stale or duplicate events in an empty source", async () => {
  const value = structuredClone(report);
  value.schedules[0].steps[0].outcomes.push("duplicate");
  value.schedules[1].steps[1].outcomes.unshift("stale");
  await assert.rejects(read(value), /delivery orders/);
});

test("a fully refused schedule may retain unseen keys only within the refused event bound", async () => {
  const value = structuredClone(report);
  const refused = { ...first, commit: "3", high_water: "0", changed_key_count: "0", outcomes: [],
    rejection: "SOURCE_REVISION_CONFLICT", distinct_rows: 0, report_sha256: digest([]) };
  const retained_keys = [{ key: { type: "int64", value: "10" }, state: "unseen", revision: null }];
  value.schedules = [{ order: [1], steps: [refused], final: { retained_keys, rows: [], confirmed_offsets: ["0", "0"] } }];
  value.outcome = "conflict";
  Object.assign(value.comparison, { confirmed_offsets_equal: true, intermediate_reports_differ: false, outcomes_differ: false,
    revision_conflicts: 1, numeric_overflows: 0 });
  assert.deepEqual(await read(value), value);
  for (let id = 11; id <= 26; id++) retained_keys.push({ key: { type: "int64", value: String(id) }, state: "unseen", revision: null });
  await assert.rejects(read(value), /delivery orders/);
});

test("a rejected original step still has a fixed event count across accepted alternates", async () => {
  const value = structuredClone(report);
  const start = { ...first, outcomes: ["applied"], changed_key_count: "1" };
  const conflict = { ...start, step: 2, name: "Conflict", offset: "2", outcomes: [], changed_key_count: "0",
    rejection: "SOURCE_REVISION_CONFLICT" };
  const newer = { ...start, step: 3, name: "Correction", partition: 1, commit: "5" };
  const stale = { ...conflict, commit: "6", high_water: "2", outcomes: ["stale"], rejection: null };
  const result = { ...final, retained_keys: [final.retained_keys[0]] };
  const alternate = { ...result, confirmed_offsets: ["2", "1"] };
  value.schedules = [
    { order: [1, 2, 3], steps: [start, conflict, newer], final: result },
    { order: [1, 3, 2], steps: [start, newer, stale], final: alternate },
    { order: [3, 1, 2], steps: [{ ...newer, commit: "4" },
      { ...start, commit: "5", outcomes: ["stale"], changed_key_count: "0" }, { ...stale, outcomes: ["stale", "stale"] }], final: alternate },
  ];
  Object.assign(value.comparison, { intermediate_reports_differ: false, revision_conflicts: 1, numeric_overflows: 0 });
  await assert.rejects(read(value), /delivery orders/);
  value.schedules[2].steps[2].outcomes.pop();
  assert.deepEqual(await read(value), value);
});

test("delivery orders cannot claim convergence from one partition or missing alternate orders", async () => {
  const one = structuredClone(report);
  one.schedules.pop();
  one.outcome = "single_order";
  Object.assign(one.comparison, { confirmed_offsets_equal: true, intermediate_reports_differ: false, outcomes_differ: false, numeric_overflows: 0 });
  await assert.rejects(read(one), /delivery orders/);
  one.schedules[0].steps[1].partition = 0;
  one.schedules[0].steps[1].offset = one.schedules[0].steps[1].high_water = "2";
  one.schedules[0].final.confirmed_offsets = ["2", "0"];
  assert.deepEqual(await read(one), one);
  one.outcome = "converged";
  await assert.rejects(read(one), /delivery orders/);
});

test("delivery orders cannot manufacture divergence by permuting equal rows", async () => {
  const value = structuredClone(report);
  for (const [index, trial] of value.schedules.entries()) {
    const rows = [{ multiplicity: "1", values: ["7"] }, { multiplicity: "1", values: [null] }];
    if (index) rows.reverse();
    trial.final.rows = rows;
    for (const step of trial.steps) if (step.distinct_rows) {
      step.distinct_rows = 2;
      step.report_sha256 = digest(rows);
    }
  }
  value.comparison.report_equal = false;
  await assert.rejects(read(value), /delivery orders/);
});

test("delivery orders reject altered schedules, unattested claims and inconsistent native observations", async () => {
  for (const mutate of [
    (value) => { value.expectations = "unreviewed"; },
    (value) => { value.outcome = "converged"; },
    (value) => { value.comparison.numeric_overflows = 0; },
    (value) => { value.comparison.report_equal = false; },
    (value) => { value.comparison.intermediate_reports_differ = false; },
    (value) => { value.comparison.outcomes_differ = false; },
    (value) => { value.schedules.push(value.schedules[0]); },
    (_, trial) => { trial.order = [1, 2]; },
    (_, trial) => { trial.steps[1].step = 2; },
    (_, trial) => { trial.steps[1].name = "substitute"; },
    (_, trial) => { trial.steps[1].partition = 1; },
    (_, trial) => { trial.steps[0].offset = "0"; },
    (_, trial) => { trial.steps[0].high_water = "1"; },
    (_, trial) => { trial.steps[0].retry_after_restart = "not_requested"; },
    (_, trial) => { trial.steps[0].rejection = "SOURCE_BATCH_CHECK_LIMIT"; },
    (_, trial) => { trial.steps[0].outcomes = ["stale"]; },
    (_, trial) => { trial.steps[1].commit = "5"; },
    (_, trial) => { trial.steps[1].changed_key_count = "3"; },
    (_, trial) => { trial.steps[1].distinct_rows = 2; },
    (_, trial) => { trial.steps[1].report_sha256 = "a".repeat(64); },
    (_, trial) => { trial.final.confirmed_offsets[1] = "1"; },
    (_, trial) => { trial.final.rows[0].multiplicity = "1"; },
    (_, trial) => { trial.final.rows[0].values = ["01"]; },
    (_, trial) => { trial.final.retained_keys[0].key.value = "8"; },
    (_, trial) => { trial.final.retained_keys[0].revision = "3"; },
    (_, trial) => { trial.final.retained_keys[1].revision = "18446744073709551616"; },
    (_, trial) => { trial.final.retained_keys[1].state = "unseen"; },
    (_, trial) => { trial.final.retained_keys[0].extra = true; },
    (value) => { for (const trial of value.schedules) trial.final.retained_keys.reverse(); },
    (value) => { for (const trial of value.schedules) trial.final.retained_keys.push({
      key: { type: "int64", value: "9" }, state: "live", revision: "3",
    }); },
  ]) {
    const value = structuredClone(report);
    mutate(value, value.schedules[1]);
    await assert.rejects(read(value), /delivery orders/, String(mutate));
  }
  const text = JSON.stringify(report);
  await assert.rejects(read(text.replace('"step":1', '"step":1e0')), /delivery orders/);
  await assert.rejects(read(text.replace('"step":1', '"step":3,"step":1')), /delivery orders/);
});
