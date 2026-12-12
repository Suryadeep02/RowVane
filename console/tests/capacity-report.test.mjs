import assert from "node:assert/strict";
import test from "node:test";
import { CAPACITY_REPORT_BYTES, capacityComparison, parseCapacityReport, readCapacityReport } from "../src/capacity-report.ts";
import { buildCapacityGuidance } from "../src/capacity-guidance.ts";

const complete = {
  format: "rowvane-capacity-rehearsal-v1",
  platform: { system: "Darwin", architecture: "arm64" },
  profile: { rows: 1_000, writers: 2, batches_per_writer: 4, changes_per_batch: 16, group_commit: false },
  traffic: {
    scheduled: 8, offered: 8, accepted: 8, refused: 0, unattempted: 0, refusals: [],
    accepted_latency_ms: { p50: 0.273, p95: 10.18, p99: 10.18 },
  },
  cuts: { pinned: "9007199254740994", checkpoint: "9007199254740996", final: "9007199254741002", recovered: "9007199254741002" },
  verified: { seed_groups: 137, final_groups: 137, recovered_receipts: 2, old_lease_retired: true, post_checkpoint_commits: 6, replayed_frames: 6 },
  milliseconds: { seed: 125, traffic_with_reader_and_checkpoint: 44, checkpoint: 13, restart_ready: 110 },
  native_child_peak_rss_bytes: 36_864_000,
  storage: { pinned_active_wal_bytes: 10_599, final_active_wal_bytes: 20_388, engine_bytes: 70_000 },
};
const grouped = { ...complete, profile: { ...complete.profile, group_commit: true } };
const refused = {
  ...complete,
  traffic: {
    ...complete.traffic, offered: 6, accepted: 5, refused: 1, unattempted: 2,
    refusals: [{ http_status: 503, code: "ADMISSION_LIMIT" }],
  },
  cuts: { ...complete.cuts, final: "9007199254740999", recovered: "9007199254740999" },
  verified: { ...complete.verified, post_checkpoint_commits: 3, replayed_frames: 3 },
};
const noneAccepted = {
  ...complete,
  traffic: {
    ...complete.traffic, offered: 2, accepted: 0, refused: 2, unattempted: 6,
    refusals: Array.from({ length: 2 }, () => ({ http_status: 503, code: "ADMISSION_LIMIT" })),
    accepted_latency_ms: null,
  },
  cuts: Object.fromEntries(Object.keys(complete.cuts).map((key) => [key, complete.cuts.pinned])),
  verified: { ...complete.verified, recovered_receipts: 0, post_checkpoint_commits: 0, replayed_frames: 0 },
};

const parse = (fixture) => parseCapacityReport(JSON.stringify(fixture));

test("a complete report keeps its precise commit strings and recorded observations", () => {
  assert.deepEqual(parse(complete), complete);
  assert.deepEqual(parse(grouped), grouped);
});

test("the opt-in version binds the writer profile to its exact manual checkpoint", () => {
  const checkpoint_profile = {
    cut: complete.cuts.checkpoint, generation: "2", trigger: "manual", already_current: false, elapsed_nanos: "7000000",
    phases: {
      prepare_nanos: "1200000", pending_retirement_nanos: null, retained_verify_nanos: "1000000",
      candidate: { write_nanos: "600000", verify_nanos: "300000", verification: "digest" },
      publish_nanos: "1000000", retire_nanos: null,
    },
  };
  const profiled = { ...complete, format: "rowvane-capacity-rehearsal-v2", checkpoint_profile };
  assert.deepEqual(parse(profiled), profiled);
  assert.equal(capacityComparison(parse(profiled), parse(grouped)), "comparable");
  for (const changed of [
    { ...complete, checkpoint_profile },
    { ...profiled, checkpoint_profile: null },
    { ...profiled, checkpoint_profile: { ...checkpoint_profile, cut: complete.cuts.pinned } },
    { ...profiled, checkpoint_profile: { ...checkpoint_profile, trigger: "automatic" } },
    { ...profiled, checkpoint_profile: { ...checkpoint_profile, elapsed_nanos: "14000000" } },
    { ...profiled, verified: { ...profiled.verified, final_groups: 0 } },
    { ...profiled, cuts: { ...complete.cuts, checkpoint: complete.cuts.pinned },
      verified: { ...profiled.verified, post_checkpoint_commits: 8, replayed_frames: 8 },
      checkpoint_profile: { ...checkpoint_profile, cut: complete.cuts.pinned } },
  ]) {
    assert.throws(() => parse(changed), /capacity rehearsal report/);
  }
});

test("partial admission and recorded refusals preserve the accepted-write denominator", () => {
  assert.deepEqual(parse(refused), refused);
  assert.deepEqual(parse(noneAccepted), noneAccepted);
});

test("invalid workload, admission and recovery claims never become imported evidence", () => {
  for (const edited of [
    { format: "rowvane-capacity-rehearsal-v2" },
    { platform: { ...complete.platform, host: "private hostname" } },
    { profile: { ...complete.profile, rows: 31 } },
    { profile: { ...complete.profile, batches_per_writer: 129 } },
    { traffic: { ...complete.traffic, unattempted: 1 } },
    { traffic: { ...complete.traffic, offered: 7 } },
    { traffic: { ...complete.traffic, accepted_latency_ms: { p50: 1, p95: 2, p99: 1 } } },
    { traffic: { ...complete.traffic, accepted_latency_ms: { p50: 1, p95: 2, p99: 90 } } },
    { traffic: { ...complete.traffic, accepted_latency_ms: null } },
    { traffic: { ...refused.traffic, refusals: [{ http_status: 503, code: "OUTCOME_UNKNOWN" }] } },
    { cuts: { ...complete.cuts, recovered: "9007199254741003" } },
    { cuts: { ...complete.cuts, pinned: "09007199254740994" } },
    { cuts: { ...complete.cuts, pinned: "18446744073709551616" } },
    { cuts: { ...complete.cuts, final: "9007199254741003", recovered: "9007199254741003" },
      verified: { ...complete.verified, post_checkpoint_commits: 7, replayed_frames: 7 } },
    { cuts: { ...complete.cuts, checkpoint: complete.cuts.final },
      verified: { ...complete.verified, post_checkpoint_commits: 0, replayed_frames: 0 } },
    { verified: { ...complete.verified, replayed_frames: 5 } },
    { verified: { ...complete.verified, old_lease_retired: false } },
    { verified: { ...complete.verified, seed_groups: 136 } },
    { verified: { ...complete.verified, final_groups: 136 } },
    { cuts: { ...complete.cuts, checkpoint: complete.cuts.pinned },
      verified: { ...complete.verified, post_checkpoint_commits: 8, replayed_frames: 8 } },
    { milliseconds: { ...complete.milliseconds, checkpoint: 45 } },
    { milliseconds: { ...complete.milliseconds, restart_ready: -1 } },
    { native_child_peak_rss_bytes: Number.MAX_SAFE_INTEGER + 1 },
    { storage: { ...complete.storage, engine_bytes: 10 } },
  ]) {
    assert.throws(() => parse({ ...complete, ...edited }), /capacity rehearsal report/);
  }
  assert.throws(() => parse({ ...refused, verified: { ...refused.verified, recovered_receipts: 1 } }), /recovered receipts/);
  assert.throws(() => parse({ ...noneAccepted, profile: { ...complete.profile, rows: 32 },
    verified: { ...noneAccepted.verified, seed_groups: 32, final_groups: 31 } }), /fixture group counts/);
});

test("with two batches the checkpoint follows exactly the opening batch of each accepted writer", () => {
  const twoBatches = {
    ...complete, profile: { ...complete.profile, batches_per_writer: 2 },
    traffic: { ...complete.traffic, scheduled: 4, accepted: 4, offered: 4 },
    cuts: { ...complete.cuts, final: "9007199254740998", recovered: "9007199254740998" },
    verified: { ...complete.verified, post_checkpoint_commits: 2, replayed_frames: 2 },
  };
  assert.deepEqual(parse(twoBatches), twoBatches);
  assert.throws(() => parse({ ...twoBatches, cuts: { ...twoBatches.cuts, checkpoint: complete.cuts.pinned },
    verified: { ...twoBatches.verified, post_checkpoint_commits: 4, replayed_frames: 4 } }), /capacity rehearsal report/);
});

test("the file reader bounds bytes before decoding and rejects invalid UTF-8", async () => {
  let read = false;
  await assert.rejects(readCapacityReport({ size: CAPACITY_REPORT_BYTES + 1, async arrayBuffer() { read = true; } }), /64 KiB/);
  assert.equal(read, false);
  await assert.rejects(readCapacityReport(new Blob([Uint8Array.of(0xff)])), /UTF-8/);
  await assert.rejects(readCapacityReport(new Blob(["{"])), /JSON/);
  assert.throws(() => parseCapacityReport("é".repeat(CAPACITY_REPORT_BYTES)), /64 KiB/);
  assert.deepEqual(await readCapacityReport(new Blob([JSON.stringify(complete)])), complete);
});

test("comparison only pairs completed opposite modes for the same recorded profile and platform", () => {
  assert.equal(capacityComparison(parse(complete), parse(grouped)), "comparable");
  assert.equal(capacityComparison(parse(grouped), parse(complete)), "comparable");
  assert.equal(capacityComparison(parse(grouped), parse(grouped)), "same_mode");
  assert.equal(capacityComparison(parse(complete), parse({ ...grouped, profile: { ...grouped.profile, rows: 2_000 } })), "workload");
  assert.equal(capacityComparison(parse(complete), parse({ ...grouped, platform: { ...grouped.platform, system: "Linux" } })), "platform");
  assert.equal(capacityComparison(parse(grouped), parse(refused)), "incomplete");
});

test("capacity guidance exports measurements without commits, filenames, platform or arbitrary labels", () => {
  const summary = buildCapacityGuidance(parse(complete), parse(grouped));
  assert.deepEqual(summary, {
    format: "rowvane-capacity-guidance-v1",
    workload: { rows: 1000, writers: 2, batches_per_writer: 4, changes_per_batch: 16 },
    runs: [false, true].map((group_commit) => ({
      group_commit, accepted: 8, refused: 0, unattempted: 0, accepted_p99_ms: 10.18,
      checkpoint_command_ms: 13, writer_checkpoint_ms: null, candidate_write_ms: null,
      restart_ready_ms: 110, replayed_frames: 6,
    })),
  });
  assert.deepEqual(buildCapacityGuidance(parse(complete)), { ...summary, runs: summary.runs.slice(0, 1) });
  assert.throws(() => buildCapacityGuidance(parse(complete), parse(refused)), /same workload and platform/);
});
