import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";

const id = (suffix) => `307e3e77-e44c-422b-a20c-${String(suffix).padStart(12, "0")}`;
const token = "b".repeat(64);
const cut = { instance_id: id(1), run_id: id(2), published_commit: "9007199254740993" };
const source = id(3);
const batch = { source_id: source, epoch: "1", partition: 0, offset: "4", events: [
  { revision: "7", change: { op: "delete", key: { type: "text", value: "escaped\r\nkey" } } },
  { revision: "6", change: { op: "delete", key: { type: "int64", value: "9007199254740993" } } },
] };
const reply = { ...cut, source_id: source, epoch: "1", partition: 0, offset: "4", state: "would_apply",
  outcomes: ["applied", "stale"], changed_key_count: "1", receipt_commit: null };

test("checks a saved source batch over the read-only route without rewriting the file JSON", async () => {
  const saved = JSON.stringify(batch, null, 2);
  const signal = new AbortController().signal;
  const client = new LocalClient(token, async (path, options) => {
    assert.equal(path, "/api/v1/source-batches/check");
    assert.equal(options.method, "POST");
    assert.equal(options.headers.Authorization, `Bearer ${token}`);
    assert.equal(options.headers["X-RowVane-Write-Epoch"], undefined);
    assert.equal(options.signal, signal);
    assert.ok(options.body.includes(saved));
    assert.deepEqual(JSON.parse(options.body), { expected: cut, request: batch });
    return Response.json(reply);
  });
  assert.deepEqual(await client.checkSourceBatch(source, saved, cut, signal), reply);
});

test("a different source, invalid JSON and oversized checks stay in the tab", async () => {
  const client = new LocalClient(token, async () => assert.fail("unexpected source batch request"));
  await assert.rejects(client.checkSourceBatch(id(4), JSON.stringify(batch), cut), { code: "SOURCE_BATCH_CHECK_SCOPE" });
  for (const raw of ["[1]", "{", JSON.stringify({ ...batch, epoch: 1 }), JSON.stringify({ ...batch, events: [] })]) {
    await assert.rejects(client.checkSourceBatch(source, raw, cut), { code: "SOURCE_BATCH_CHECK_INPUT" });
  }
  const oversized = JSON.stringify({ ...batch, events: Array(1001).fill(batch.events[0]) });
  await assert.rejects(client.checkSourceBatch(source, oversized, cut), { code: "SOURCE_BATCH_CHECK_LIMIT" });
  await assert.rejects(client.checkSourceBatch(source, " ".repeat(1_048_576) + JSON.stringify(batch), cut),
    { code: "SOURCE_BATCH_CHECK_LIMIT" });
});

test("checks the exact batch result and distinguishes retained receipts from a proposed outcome", async () => {
  const raw = JSON.stringify(batch);
  for (const bad of [
    { ...reply, source_id: id(7) }, { ...reply, run_id: id(8) }, { ...reply, published_commit: "9007199254740994" },
    { ...reply, epoch: "2" }, { ...reply, partition: 1 }, { ...reply, offset: "3" },
    { ...reply, outcomes: ["applied"] }, { ...reply, outcomes: ["applied", "ignored"] },
    { ...reply, changed_key_count: "2" }, { ...reply, receipt_commit: "1" },
    { ...reply, state: "already_committed" }, { ...reply, state: "already_committed", receipt_commit: "0" },
    { ...reply, state: "already_committed", receipt_commit: "9007199254740994" },
  ]) {
    const client = new LocalClient(token, async () => Response.json(bad));
    await assert.rejects(client.checkSourceBatch(source, raw, cut), { code: "PROTOCOL_ERROR" });
  }
  const committed = { ...reply, state: "already_committed", receipt_commit: "9007199254740992", changed_key_count: "0" };
  const client = new LocalClient(token, async () => Response.json({ ...committed, original_payload: batch }));
  assert.deepEqual(await client.checkSourceBatch(source, raw, cut), committed);
});

test("source batch impact is scoped to the selected report and fresh checked batch", async () => {
  const saved = JSON.stringify(batch, null, 2);
  const selected = { view_id: id(4), generation: "3" };
  const impact = { ...selected, changed_distinct_rows: "2", added_multiplicity: "9007199254740993", removed_multiplicity: "1" };
  const client = new LocalClient(token, async (path, options) => {
    assert.equal(path, "/api/v1/source-batches/check");
    assert.ok(options.body.includes(saved));
    assert.deepEqual(JSON.parse(options.body), { expected: cut, request: batch, report_impact: selected });
    return Response.json({ ...reply, report_impact: impact });
  });
  assert.deepEqual(await client.checkSourceBatch(source, saved, cut, undefined, selected), { ...reply, report_impact: impact });
  const observe = (document) => new LocalClient(token, async () => Response.json(document));
  await assert.rejects(observe({ ...reply, report_impact: impact }).checkSourceBatch(source, saved, cut), { code: "PROTOCOL_ERROR" });
  await assert.rejects(observe(reply).checkSourceBatch(source, saved, cut, undefined, selected), { code: "PROTOCOL_ERROR" });
  for (const changed of [{ generation: "2" }, { view_id: id(5) }, { added_multiplicity: "01" }, { changed_distinct_rows: "0" }]) {
    await assert.rejects(observe({ ...reply, report_impact: { ...impact, ...changed } }).checkSourceBatch(source, saved, cut, undefined, selected), { code: "PROTOCOL_ERROR" });
  }
  const retained = { ...reply, state: "already_committed", receipt_commit: "5" };
  assert.deepEqual(await observe(retained).checkSourceBatch(source, saved, cut, undefined, selected), retained);
  await assert.rejects(observe({ ...retained, report_impact: impact }).checkSourceBatch(source, saved, cut, undefined, selected), { code: "PROTOCOL_ERROR" });
});
