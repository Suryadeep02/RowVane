import assert from "node:assert/strict";
import test from "node:test";
import { CAPACITY_REPORT_BYTES, capacityComparison, parseCapacityReport, readCapacityReport } from "../src/capacity-report.ts";
import { buildCapacityGuidance } from "../src/capacity-guidance.ts";
import { compareTrialSeries, readTrialSeries, summarizeTrials } from "../src/capacity-trials.ts";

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
const paced = {
  ...grouped,
  format: "rowvane-capacity-rehearsal-v3",
  profile: { ...grouped.profile, arrivals_per_second: 20 },
  traffic: { ...grouped.traffic, offered: 5, accepted: 5, unattempted: 3 },
  cuts: { ...grouped.cuts, paced_end: "9007199254740999", final: "9007199254741000", recovered: "9007199254741000" },
  verified: { ...grouped.verified, post_checkpoint_commits: 4, replayed_frames: 4, recovery_probe_replayed: true },
  checkpoint_profile: {
    cut: grouped.cuts.checkpoint, generation: "2", trigger: "manual", already_current: false, elapsed_nanos: "7000000",
    phases: {
      prepare_nanos: "1200000", pending_retirement_nanos: null, retained_verify_nanos: "1000000",
      candidate: { write_nanos: "600000", verify_nanos: "300000", verification: "digest" },
      publish_nanos: "1000000", retire_nanos: null,
    },
  },
  pacing: {
    missed_windows: 3, unattempted_after_refusal: 0, max_offer_lateness_ns: 40000, checkpoint_call_lateness_ns: 100000,
    writer_pressure: {
      admitted: 5, refused_full: 0, wal_data_syncs_by_width: [1, 2, ...Array(14).fill(0)],
      waits: [100, 250, 500, 1000, 2000, 5000, 10000, 50000, 100000, 500000, 2000000, null]
        .map((upper_micros, index) => ({ upper_micros, count: index === 1 ? 5 : 0 })),
    },
  },
};
const viablePacing = { ...paced, milliseconds: { ...paced.milliseconds, traffic_with_reader_and_checkpoint: 600 } };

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

test("paced reports keep missed windows and the recovery probe apart from accepted latency", () => {
  assert.deepEqual(parse(viablePacing), viablePacing);
  assert.throws(() => parse(paced), /paced checkpoint timing/);
  assert.throws(() => parse({ ...viablePacing, milliseconds: { ...paced.milliseconds, traffic_with_reader_and_checkpoint: 350 } }),
    /paced schedule timing/);
  assert.equal(parse({ ...viablePacing, milliseconds: { ...paced.milliseconds, traffic_with_reader_and_checkpoint: 400 } })
    .milliseconds.traffic_with_reader_and_checkpoint, 400);
  const single = { ...viablePacing, profile: { ...paced.profile, group_commit: false },
    pacing: { ...paced.pacing, writer_pressure: { ...paced.pacing.writer_pressure, wal_data_syncs_by_width: [5, ...Array(15).fill(0)] } } };
  assert.equal(capacityComparison(parse(viablePacing), parse(single)), "comparable");
  assert.equal(capacityComparison(parse(viablePacing), parse(complete)), "workload");
  assert.equal(capacityComparison(parse(viablePacing), parse({ ...single, profile: { ...single.profile, arrivals_per_second: 21 } })), "workload");
});

test("the paced reader rejects impossible queue counts, timing and recovery proof", () => {
  const pressure = paced.pacing.writer_pressure;
  for (const changed of [
    { cuts: { ...paced.cuts, paced_end: paced.cuts.final } },
    { verified: { ...paced.verified, recovery_probe_replayed: false } },
    { pacing: { ...paced.pacing, missed_windows: 2, unattempted_after_refusal: 1 } },
    { pacing: { ...paced.pacing, max_offer_lateness_ns: 100_000_000 } },
    { pacing: { ...paced.pacing, writer_pressure: { ...pressure, refused_full: 1 } } },
    { pacing: { ...paced.pacing, writer_pressure: { ...pressure, waits: pressure.waits.slice(1) } } },
    { pacing: { ...paced.pacing, writer_pressure: { ...pressure, wal_data_syncs_by_width: [2, 2, ...Array(14).fill(0)] } } },
    { profile: { ...paced.profile, group_commit: false } },
  ]) assert.throws(() => parse({ ...viablePacing, ...changed }), /capacity rehearsal report/);
});

test("paced guidance exports the missed-window denominator and measured queue summary", () => {
  assert.deepEqual(buildCapacityGuidance(parse(viablePacing)), {
    format: "rowvane-capacity-guidance-v2",
    workload: { rows: 1000, writers: 2, batches_per_writer: 4, changes_per_batch: 16, arrivals_per_second: 20 },
    runs: [{
      group_commit: true, accepted: 5, refused: 0, unattempted: 3, accepted_p99_ms: 10.18,
      checkpoint_command_ms: 13, writer_checkpoint_ms: 7, candidate_write_ms: 0.6,
      restart_ready_ms: 110, replayed_frames: 4,
      missed_windows: 3, mailbox_admitted: 5, mailbox_refusals: 0, p95_wait_upper_micros: 250, producer_syncs: 3,
    }],
  });
});

const reportFile = (value) => new Blob([JSON.stringify(value)]);
const withSeedTime = (value, seed) => ({ ...value, milliseconds: { ...value.milliseconds, seed } });

test("repeated runs report independent sample counts, medians and ranges", async () => {
  const reports = [complete, {
    ...complete, traffic: { ...complete.traffic, accepted_latency_ms: { p50: 1, p95: 3, p99: 16 } },
  }, noneAccepted];
  const series = await readTrialSeries(reports.map(reportFile), false);
  const summary = summarizeTrials(series);
  assert.deepEqual(summary.admission, { accepted: 16, offered: 18, scheduled: 24, refused: 2, missed: null });
  assert.deepEqual(summary.p99, { n: 2, min: 10.18, median: 13.09, max: 16 });
  assert.equal(summary.writerCheckpoint, null);
  assert.equal(summary.producerSyncs, null);
  const other = await readTrialSeries([grouped, withSeedTime(grouped, 126)].map(reportFile), true);
  assert.equal(compareTrialSeries(series, other), undefined);
});

test("trial file selection rejects duplicate content and mismatched cohorts", async () => {
  const restyled = Object.fromEntries(Object.entries(complete).reverse());
  await assert.rejects(readTrialSeries([reportFile(complete), reportFile(restyled)], false), /duplicate/);
  await assert.rejects(readTrialSeries([complete, grouped].map(reportFile), false), /single-sync/);
  await assert.rejects(readTrialSeries([viablePacing, withSeedTime({ ...viablePacing,
    profile: { ...viablePacing.profile, arrivals_per_second: 22 } }, 126)].map(reportFile), true), /workload/);
  await assert.rejects(readTrialSeries([viablePacing, grouped].map(reportFile), true), /report format/);
  let read = false;
  const input = { size: 70_000, async arrayBuffer() { read = true; } };
  await assert.rejects(readTrialSeries(Array(6).fill(input), false), /two to five/);
  await assert.rejects(readTrialSeries([input, reportFile(complete)], false), /64 KiB/);
  assert.equal(read, false);
});

test("trial group widths are weighted across runs and comparable only within the same report format", async () => {
  const third = { ...viablePacing, pacing: { ...viablePacing.pacing, writer_pressure: {
    ...viablePacing.pacing.writer_pressure, wal_data_syncs_by_width: [5, ...Array(15).fill(0)],
  } } };
  const pacedGroup = await readTrialSeries([viablePacing, third].map(reportFile), true);
  const compared = await readTrialSeries([complete, withSeedTime(complete, 126)].map(reportFile), false);
  assert.equal(compareTrialSeries(compared, pacedGroup), "format");
  const summary = summarizeTrials(pacedGroup);
  assert.deepEqual(summary.admission, { accepted: 10, offered: 10, scheduled: 16, refused: 0, missed: 6 });
  assert.deepEqual(summary.producerSyncs, { frames: 10, syncs: 8, framesPerSync: 1.25 });
});
