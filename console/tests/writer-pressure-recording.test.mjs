import test from "node:test";
import assert from "node:assert/strict";
import { WRITER_WAIT_BOUNDS } from "../src/writer-wait.ts";
import { parseWriterPressureRecording, readWriterPressureRecording } from "../src/writer-pressure-recording.ts";

const instance = "11111111-1111-4111-8111-111111111111";
const run = "22222222-2222-4222-8222-222222222222";
const restart = "33333333-3333-4333-8333-333333333333";
const widths = () => Array(16).fill("0");
const waits = (fast, slow = 0n) => WRITER_WAIT_BOUNDS.map((upper_micros, index) => ({
  upper_micros, count: (index === 0 ? fast : index === 11 ? slow : 0n).toString(),
}));
function baseline(run_id = run, commit = "10", sources = true) {
  const queue = { admitted: "5", refused_full: "2", waiting: "2", peak_waiting: "2", max_wait_micros: "100", waits: waits(3n) };
  return { instance_id: instance, run_id, published_commit: commit, direct_queue: queue,
    wal_data_syncs_by_width: widths(), ...(sources ? { source_queue: { ...queue, attempted: "7", began: "3" } } : {}) };
}
function interval({ from = "10", to = "10", before = "2", after = "1", admitted = "1", refused = "4",
  fast = 1n, slow = 1n, sources = true } = {}) {
  const histogram = waits(fast, slow);
  const queue = { admitted, refused_full: refused, started: (fast + slow).toString(), waiting_before: before,
    waiting_after: after, waits: histogram, p95_bucket: slow ? histogram[11] : fast ? histogram[0] : null };
  return { kind: "interval", instance_id: instance, run_id: run, from_commit: from, to_commit: to, elapsed_millis: "101",
    direct_queue: queue, wal_data_syncs_by_width: widths(), ...(sources ? { source_queue: { ...queue,
      attempted: (BigInt(admitted) + BigInt(refused)).toString() } } : {}) };
}
const first = { kind: "baseline", observation: baseline() };
const next = interval();
const following = interval({ before: "1", after: "0", admitted: "98", refused: "1", fast: 99n, slow: 0n, to: "11" });
const reset = { kind: "reset", previous_run_id: run, observation: baseline(restart, "11") };
const serialize = (...frames) => new TextEncoder().encode(frames.map((frame) => JSON.stringify(frame)).join("\n") + "\n");

test("the recording sums histograms across same-run intervals and separates reset baselines", () => {
  const result = parseWriterPressureRecording(serialize(first, next, following, reset));
  assert.equal(result.frameCount, 4);
  assert.equal(result.runs.length, 2);
  const [record, newRun] = result.runs;
  assert.equal(record.runId, run);
  assert.equal(record.fromCommit, "10");
  assert.equal(record.toCommit, "11");
  assert.equal(record.elapsedMillis, "202");
  assert.equal(record.intervals.length, 2);
  assert.deepEqual(record.direct, { admitted: "99", refused: "5", started: "101", waitingBefore: "2", waitingAfter: "0",
    p95: 100, worstRefusals: 0, worstWait: 0 });
  assert.equal(record.sources.p95, 100);
  assert.equal(newRun.runId, restart);
  assert.equal(newRun.intervals.length, 0);
  assert.equal(newRun.direct.p95, undefined);
  assert.equal(newRun.direct.waitingBefore, "2");
});

test("legacy producer-only recordings retain a baseline without inventing sources", async () => {
  const raw = serialize({ kind: "baseline", observation: baseline(run, "10", false) }, interval({ sources: false }));
  const report = await readWriterPressureRecording(new Blob([raw]));
  assert.equal(report.runs[0].sources, undefined);
  assert.equal(report.runs[0].direct.p95, null);
  const canceled = new AbortController();
  canceled.abort();
  await assert.rejects(readWriterPressureRecording(new Blob([raw]), canceled.signal));
});

test("retains exact counters above JavaScript safe integers", () => {
  const big = "9007199254740993";
  const obs = baseline(run, "10", false);
  obs.direct_queue = { admitted: big, refused_full: "0", waiting: "0", peak_waiting: "1", max_wait_micros: "100", waits: waits(BigInt(big)) };
  const huge = interval({ sources: false, before: "0", after: "0", admitted: big, refused: big, fast: BigInt(big), slow: 0n });
  const result = parseWriterPressureRecording(serialize({ kind: "baseline", observation: obs }, huge));
  assert.equal(result.runs[0].direct.started, big);
  assert.equal(result.runs[0].direct.refused, big);
});

test("refuses inconsistent intervals, identity, queue continuity, and resets", () => {
  const mutations = [
    { ...next, from_commit: "9" }, { ...next, to_commit: "9" }, { ...next, instance_id: restart }, { ...next, run_id: restart },
    { ...next, elapsed_millis: "0" }, { ...next, elapsed_millis: "0101" }, { ...next, source_queue: undefined },
    { ...next, direct_queue: { ...next.direct_queue, waiting_before: "3" } },
    { ...next, direct_queue: { ...next.direct_queue, started: "3" } },
    { ...next, direct_queue: { ...next.direct_queue, p95_bucket: next.direct_queue.waits[0] } },
    { ...next, direct_queue: { ...next.direct_queue, waits: waits(2n) } },
    { ...next, direct_queue: { ...next.direct_queue, private_detail: "unexpected" } },
    { ...next, source_queue: { ...next.source_queue, attempted: "6" } },
    { ...next, wal_data_syncs_by_width: ["0"] },
    { ...reset, previous_run_id: restart }, { ...reset, observation: baseline(run) },
    { ...reset, observation: baseline(restart, "9") }, { ...reset, observation: { ...baseline(restart), instance_id: restart } },
    { ...reset, observation: baseline(restart, "11", false) },
  ];
  for (const value of mutations) assert.throws(() => parseWriterPressureRecording(serialize(first, value)));
  assert.throws(() => parseWriterPressureRecording(serialize(first, next, reset, { ...reset, previous_run_id: restart, observation: baseline(run, "11") })));
  const overflow = interval({ before: "2", after: "1", admitted: "18446744073709551615", fast: 18446744073709551615n, slow: 0n });
  assert.throws(() => parseWriterPressureRecording(serialize(first, overflow)));
});

test("refuses malformed, partial, duplicate-field, and oversized recordings", () => {
  const encoder = new TextEncoder();
  const valid = new TextDecoder().decode(serialize(first, next));
  for (const raw of ["", valid.slice(0, -1), valid + "\n", valid.replace('"kind":"baseline"', '"kind":"baseline","ki\\u006ed":"baseline"'),
    valid.replace('"count":"3"', '"count":"3","count":"3"'), valid + "{\"kind\":", JSON.stringify(next) + "\n",
    valid.replace('"upper_micros":100', '"upper_micros":99.999999999999999999'),
    valid.replace('"upper_micros":100', '"upper_micros":100.00000000000000000001'),
    valid.replace('"upper_micros":100', '"upper_micros":1e2'),
    JSON.stringify({ ...first, unexpected: true }) + "\n", JSON.stringify({ ...first, observation: { ...baseline(), direct_queue: { ...baseline().direct_queue, max_wait_micros: null } } }) + "\n"])
    assert.throws(() => parseWriterPressureRecording(encoder.encode(raw)));
  const idle = interval({ sources: false, before: "2", after: "2", admitted: "0", refused: "0", fast: 0n, slow: 0n });
  const rows = serialize({ kind: "baseline", observation: baseline(run, "10", false) }, ...Array(3600).fill(idle));
  assert.throws(() => parseWriterPressureRecording(rows));
  assert.throws(() => parseWriterPressureRecording(Uint8Array.from([0xff, 10])));
});
