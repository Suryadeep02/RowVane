import assert from "node:assert/strict";
import test from "node:test";
import { parseRecoveryReport } from "../src/recovery-report.ts";

const fixtureHash = "cefff4ae489eb144ac6065368be3d2ce0ff3746f28851784063b8653659068fb";
const instance = "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74";
const row = { values: [
  { type: "text", value: "Business" },
  { type: "int128", value: "20000" },
  { type: "int128", value: "2" },
  { type: "int128", value: "1" },
], multiplicity: "1" };
const retail = { values: [
  { type: "text", value: "Retail" },
  { type: "int128", value: "21500" },
  { type: "int128", value: "3" },
  { type: "int128", value: "3" },
], multiplicity: "1" };
const report = {
  schema: "1", scenario: "revenue", mode: "native_process_kill", failure_point: "after_acknowledgment",
  daemon_sha256: "a".repeat(64), fixture_sha256: fixtureHash, instance_id: instance,
  platform: { os: "Darwin", machine: "arm64", filesystem: "apfs" }, child_exit_status: -9,
  before: { run_id: "30be0679-429d-4008-871f-a04271274c28", acknowledged_commit: "6", checkpoint_cut: "5",
    request_sha256: "c".repeat(64), receipt: { commit: "6", operation_count: "1", changed_key_count: "1" } },
  after: { run_id: "30be0679-429d-4008-871f-a04271274c29", recovered_commit: "6", replayed_frames: "1",
    repaired_tail_bytes: "0", receipt_replayed: true, capability_rotated: true },
  comparison: { kind: "canonical_fixture", outcome: "matched", commit: "6",
    view_id: "33333333-3333-4333-8333-333333333333", generation: "1", expected_rows: [row, retail], observed_rows: [row, retail] },
};

test("the viewer preserves the report’s exact recovered cut and typed bag", () => {
  const parsed = parseRecoveryReport(JSON.stringify(report));
  assert.equal(parsed.instance_id, instance);
  assert.equal(parsed.after.recovered_commit, report.before.acknowledged_commit);
  assert.deepEqual(parsed.comparison.observed_rows, [row, retail]);
});

test("oversized, cross-run and inconsistent recovery claims fail explicitly", () => {
  assert.throws(() => parseRecoveryReport(" ".repeat(32_769)), /recovery report/);
  for (const changed of [
    { ...report, mode: "simulated" },
    { ...report, child_exit_status: 0 },
    { ...report, after: { ...report.after, run_id: report.before.run_id } },
    { ...report, after: { ...report.after, recovered_commit: "5" } },
    { ...report, comparison: { ...report.comparison, observed_rows: [] } },
    { ...report, comparison: { ...report.comparison, observed_rows: [{ ...row, multiplicity: "0" }] } },
    { ...report, comparison: { ...report.comparison, expected_rows: [row], observed_rows: [row] } },
    { ...report, comparison: { ...report.comparison, view_id: instance } },
    { ...report, after: { ...report.after, replayed_frames: "2" } },
    { ...report, fixture_sha256: "b".repeat(64) },
    { ...report, comparison: { ...report.comparison, observed_rows: [{ ...row, unrelated: "private" }, retail] } },
  ]) {
    assert.throws(() => parseRecoveryReport(JSON.stringify(changed)), /recovery report/);
  }
});

test("a recorded failure has its own checked outcome", () => {
  const failure = {
    schema: "1", scenario: "revenue", mode: "recorded_recovery_failure",
    phase: "reopen_readiness", code: "LAB_CHILD_EXITED", child_exit_status: -9,
  };
  assert.deepEqual(parseRecoveryReport(JSON.stringify(failure)), failure);
  assert.throws(() => parseRecoveryReport(JSON.stringify({ ...failure, unrelated: "private" })), /recovery report/);
});
