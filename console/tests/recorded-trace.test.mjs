import assert from "node:assert/strict";
import test from "node:test";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { parseRecordedTrace } from "../src/recorded-trace.ts";
import { revenueSample } from "../src/sample.ts";

const tables = revenueSample.tables.map((table) => ({ table_id: table.table_id, name: table.definition.name }));
const view_id = revenueSample.view.view_id;
const hash = createHash("sha256").update(readFileSync(new URL("../../fixtures/revenue.json", import.meta.url))).digest("hex");
const row = [{ type: "int128", value: "9223372036854775808" }];
const records = [
  { phase: "source_change", table_id: tables[0].table_id, key: { type: "int64", value: "1" },
    before: null, after: [{ type: "text", value: "Business" }] },
  { phase: "join_probe", view_id, arrangement: "old_right", key: { type: "int64", value: "1" }, matched_distinct_rows: "2" },
  { phase: "row_delta", view_id, operator: "aggregate", weight: "-1", row },
];
const artifact = {
  schema: "1", scenario: "revenue", mode: "recorded_synthetic_memory", fixture_sha256: hash,
  daemon_sha256: "b".repeat(64), view_id, view_generation: "1", tables,
  steps: Array.from({ length: 6 }, (_, index) => ({
    label: revenueSample.batches[index].label, commit: String(4 + index), work_units: "12",
    observation: { base_commit: String(3 + index), omitted_records: "1", records },
    result_rows: [{ multiplicity: "1", values: row }],
  })),
};

test("recorded trace keeps exact signed deltas and truncation for each synthetic cut", () => {
  const report = parseRecordedTrace(JSON.stringify(artifact));
  assert.equal(report.steps[4].commit, "8");
  assert.equal(report.steps[4].observation.omitted_records, "1");
  assert.deepEqual(report.steps[1].observation.records, records);
});

test("the recorded loader refuses live labels, wrong cuts and unknown operators", () => {
  assert.throws(() => parseRecordedTrace(" ".repeat(512 * 1024 + 1)), /recorded trace/);
  for (const changed of [
    { ...artifact, mode: "live" },
    { ...artifact, fixture_sha256: "a".repeat(64) },
    { ...artifact, view_generation: "2" },
    { ...artifact, steps: artifact.steps.slice(1) },
    { ...artifact, steps: artifact.steps.map((step) => ({ ...step, commit: "0" })) },
    { ...artifact, steps: artifact.steps.map((step) => ({ ...step, observation: {
      ...step.observation, records: [{ ...records[2], operator: "external" }],
    } })) },
    { ...artifact, steps: artifact.steps.map((step) => ({ ...step, observation: {
      ...step.observation, records: [{ ...records[2], row: [{ ...row[0], unrelated: "private" }] }],
    } })) },
  ]) {
    assert.throws(() => parseRecordedTrace(JSON.stringify(changed)), /recorded trace/);
  }
});
