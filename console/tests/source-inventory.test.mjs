import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";

const token = "a".repeat(64);
const cut = {
  instance_id: "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  run_id: "30be0679-429d-4008-871f-a04271274c28",
  published_commit: "18446744073709551615",
};
const source = {
  source_id: "11111111-1111-4111-8111-111111111111",
  table_id: "33333333-3333-4333-8333-333333333333",
  schema_version: "2",
  epoch: "1",
  mode: "arrival_order",
  retention: "keep_rows",
  partitions: [
    { partition: 0, high_water: "9007199254740999", control_sequence: "0", partition_ended: false },
    { partition: 1, high_water: "14", control_sequence: "2", partition_ended: true },
  ],
};
const next = {
  ...source,
  source_id: "22222222-2222-4222-8222-222222222222",
  table_id: "44444444-4444-4444-8444-444444444444",
  mode: "versioned",
  retention: "window_only",
};

test("source inventory authenticates a read and preserves exact counters", async () => {
  for (const sources of [[], [source, next]]) {
    const client = new LocalClient(token, async (path, init) => {
      assert.equal(path, "/api/v1/sources");
      assert.equal(init.method, "GET");
      assert.equal(init.headers.Authorization, "Bearer " + token);
      assert.equal(init.body, undefined);
      return Response.json({ ...cut, sources });
    });
    assert.deepEqual(await client.sourceInventory(cut), { ...cut, sources });
  }
});

test("source inventory rejects wrong cuts, extra payloads, and impossible source positions", async () => {
  const good = { ...cut, sources: [source] };
  for (const reply of [
    { ...good, instance_id: next.source_id },
    { ...good, run_id: next.source_id },
    { ...good, published_commit: "1" },
    { ...good, sources: Array(33).fill(source) },
    { ...good, sources: [next, source] },
    { ...good, sources: [source, { ...next, table_id: source.table_id }] },
    { ...good, sources: [{ ...source, retention: "window_only" }] },
    { ...good, sources: [{ ...source, epoch: "01" }] },
    { ...good, sources: [{ ...source, partitions: [] }] },
    { ...good, sources: [{ ...source, partitions: Array(33).fill(source.partitions[0]) }] },
    { ...good, sources: [{ ...source, partitions: [source.partitions[1]] }] },
    { ...good, sources: [{ ...source, partitions: [{ ...source.partitions[0], high_water: 1 }] }] },
    { ...good, sources: [{ ...source, partitions: [{ ...source.partitions[0], latest_receipt: {} }] }] },
  ]) {
    const client = new LocalClient(token, async () => Response.json(reply));
    await assert.rejects(client.sourceInventory(cut), { code: "PROTOCOL_ERROR" });
  }
});

test("source inventory cancels a response larger than the local inventory bound", async () => {
  let cancelled = false;
  const body = new ReadableStream({
    start(controller) { controller.enqueue(new Uint8Array(128 * 1024 + 1)); },
    cancel() { cancelled = true; },
  });
  const client = new LocalClient(token, async () => new Response(body));
  await assert.rejects(client.sourceInventory(cut), { code: "PROTOCOL_ERROR" });
  assert.equal(cancelled, true);
});

const timestamp = (value) => ({ type: "timestamp_utc", value });
const advance = {
  source_id: source.source_id,
  epoch: source.epoch,
  partition: 0,
  sequence: "9007199254740999",
  expected_offset: "9007199254741000",
  action: { op: "advance_watermark", watermark: timestamp("-9223372036854775808") },
};
const beforeAdvance = { ...cut, published_commit: "9007199254741001" };
const afterAdvance = { ...cut, published_commit: "9007199254741002" };
const advanced = {
  ...afterAdvance, source_id: advance.source_id, partition: advance.partition, sequence: advance.sequence,
  outcome: "committed", commit_id: afterAdvance.published_commit, replayed_receipt: false,
  receipt: { commit: afterAdvance.published_commit },
};

test("advancing a watermark sends exact typed counters and checks fresh and replayed receipts", async () => {
  for (const reply of [advanced, {
    ...advanced, ...cut, replayed_receipt: true,
  }]) {
    const client = new LocalClient(token, async (path, init) => {
      assert.equal(path, "/api/v1/source-controls");
      assert.equal(init.method, "POST");
      assert.equal(init.headers.Authorization, "Bearer " + token);
      assert.equal(init.body, JSON.stringify(advance));
      return Response.json(reply);
    });
    assert.equal((await client.advanceWatermark(advance, reply.replayed_receipt ? cut : beforeAdvance)).commit_id,
      advanced.commit_id);
  }
});

test("watermark changes reject a mismatched run, position, cut or receipt", async () => {
  for (const reply of [
    { ...advanced, run_id: next.source_id },
    { ...advanced, instance_id: next.source_id },
    { ...advanced, source_id: next.source_id },
    { ...advanced, partition: 1 },
    { ...advanced, sequence: "9007199254741000" },
    { ...advanced, outcome: "rejected" },
    { ...advanced, commit_id: "9007199254741003", receipt: { commit: "9007199254741003" } },
    { ...advanced, commit_id: beforeAdvance.published_commit, receipt: { commit: beforeAdvance.published_commit } },
    { ...advanced, receipt: { commit: beforeAdvance.published_commit } },
    { ...advanced, replayed_receipt: "false" },
  ]) {
    const client = new LocalClient(token, async () => Response.json(reply));
    await assert.rejects(client.advanceWatermark(advance, beforeAdvance), { code: "PROTOCOL_ERROR" });
  }
});

const clockCut = {
  ...cut,
  source_id: source.source_id,
  table_id: source.table_id,
  epoch: source.epoch,
  clock: { watermark: timestamp("-9223372036854775808"), complete: false },
  rolling_clock: { time: timestamp("9223372036854775807"), sequence: "9007199254740999" },
  partitions: [
    { partition: 0, ended: false, watermark: timestamp("-9223372036854775808") },
    { partition: 1, ended: true, watermark: null },
  ],
};

test("source clocks authenticate one read and preserve exact timestamps", async () => {
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/sources/" + source.source_id + "/clocks");
    assert.equal(init.method, "GET");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.equal(init.body, undefined);
    return Response.json({ ...clockCut, request_id: "1" });
  });
  assert.deepEqual(await client.sourceClocks(cut, source), clockCut);
});

test("source clocks refuse a stale cut, wrong identity, or invalid clock state", async () => {
  for (const reply of [
    { ...clockCut, published_commit: "1" },
    { ...clockCut, run_id: next.source_id },
    { ...clockCut, source_id: next.source_id },
    { ...clockCut, table_id: next.table_id },
    { ...clockCut, epoch: "2" },
    { ...clockCut, clock: { watermark: null, complete: false } },
    { ...clockCut, clock: { ...clockCut.clock, complete: true } },
    { ...clockCut, rolling_clock: { time: timestamp("9223372036854775808"), sequence: "1" } },
    { ...clockCut, rolling_clock: { time: timestamp("0"), sequence: "0" } },
    { ...clockCut, partitions: [clockCut.partitions[1]] },
    { ...clockCut, partitions: [...clockCut.partitions].reverse() },
    { ...clockCut, partitions: [{ ...clockCut.partitions[0], receipt: {} }, clockCut.partitions[1]] },
    { ...clockCut, latest_receipt: {} },
  ]) {
    const client = new LocalClient(token, async () => Response.json(reply));
    await assert.rejects(client.sourceClocks(cut, source), { code: "PROTOCOL_ERROR" });
  }
});

test("source clocks cancel a reply above their separate byte bound", async () => {
  let cancelled = false;
  const body = new ReadableStream({
    start(controller) { controller.enqueue(new Uint8Array(8 * 1024 + 1)); },
    cancel() { cancelled = true; },
  });
  const client = new LocalClient(token, async () => new Response(body));
  await assert.rejects(client.sourceClocks(cut, source), { code: "PROTOCOL_ERROR" });
  assert.equal(cancelled, true);
});
