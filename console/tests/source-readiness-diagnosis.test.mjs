import assert from "node:assert/strict";
import test from "node:test";
import { diagnoseReadiness } from "../src/readiness-diagnosis.ts";

const time = (value) => ({ type: "timestamp_utc", value });
const activeSnapshot = (commit, newer) => {
  const scope = { instance_id: "same-workspace", run_id: "same-run", published_commit: commit };
  const source = { source_id: "feed-a", table_id: "table-a", epoch: "1" };
  const minimum = time("100");
  const clocks = [
    { partition: 0, ended: false, watermark: time(newer ? "120" : "80") },
    { partition: 1, ended: false, watermark: time("90") },
    { partition: 2, ended: false, watermark: null },
    { partition: 3, ended: true, watermark: time("50") },
  ];
  return {
    report: {
      ...scope, kind: "rowvane-source-progress-v1", requirements_version: "3", lineage: { kind: "original" },
      status: "waiting",
      positions: [{ ...source, partition: 0, min_offset: "7", high_water: newer ? "6" : "2",
                    partition_ended: false, state: "waiting" }],
      watermarks: [{ ...source, min_watermark: minimum, observed_watermark: null, source_complete: false, state: "waiting" }],
      rolling_clocks: [{ ...source, min_rolling_time: time("110"), observed_clock: { sequence: "1", time: time("98") }, state: "waiting" }],
    },
    partition_details: [{ ...scope, ...source, clock: { watermark: null, complete: false },
                         rolling_clock: { sequence: "1", time: time("98") }, partitions: clocks }],
  };
};

test("readiness diagnosis names an unchanged low watermark, the unset one, and the independent clock", () => {
  const result = diagnoseReadiness(activeSnapshot("23", true), activeSnapshot("18", false));
  assert.equal(result.previous_commit, "18");
  assert.deepEqual(result.watermarks.map(({ partition, observed, movement }) => [partition, observed, movement]), [
    [1, "90", "unchanged"], [2, null, "unchanged"],
  ]);
  assert.deepEqual(result.offsets.map(({ partition, observed, movement, change }) => [partition, observed, movement, change]),
                   [[0, "6", "advanced", "4"]]);
  assert.equal(result.rolling[0].movement, "unchanged");
  assert.equal(result.status, "waiting");
});

test("readiness diagnosis starts a fresh observation when requirements or workspace history change", () => {
  const prior = activeSnapshot("18", false);
  const restored = activeSnapshot("20", true);
  restored.report.lineage = { kind: "released", authority_epoch: "new-authority" };
  assert.equal(diagnoseReadiness(restored, prior).previous_commit, null);
  const changedThreshold = activeSnapshot("20", true);
  changedThreshold.report.watermarks[0].min_watermark = time("200");
  assert.equal(diagnoseReadiness(changedThreshold, prior).previous_commit, null);
});

test("readiness diagnosis refuses partition regressions inside one checked history", () => {
  const prior = activeSnapshot("18", false);
  const after = activeSnapshot("23", true);
  after.partition_details[0].partitions[1].watermark = time("89");
  assert.throws(() => diagnoseReadiness(after, prior), /SOURCE_DIAGNOSIS_MISMATCH/);
});

test("reported offsets cannot grow faster than commits even across several partitions", () => {
  const prior = activeSnapshot("18", false);
  const after = activeSnapshot("21", false);
  prior.report.positions.push({ ...prior.report.positions[0], partition: 1 });
  after.report.positions[0].high_water = "4";
  after.report.positions.push({ ...after.report.positions[0], partition: 1 });
  assert.throws(() => diagnoseReadiness(after, prior), /SOURCE_DIAGNOSIS_MISMATCH/);
  after.report.positions[1].high_water = "3";
  assert.equal(diagnoseReadiness(after, prior).previous_commit, "18");
});
