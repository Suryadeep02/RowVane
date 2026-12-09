import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";

const id = (n) => `1c4f4716-f4eb-4161-827a-${String(n).padStart(12, "0")}`;
const token = "c".repeat(64);
const sha = "4".repeat(64);
const source = id(3);
const authority = id(4);
const initial = { instance_id: id(1), run_id: id(2), published_commit: "9007199254740993" };
const input = { source_id: source, epoch: "1", partition: 1, offset: "3", events: [
  { revision: "91", change: { op: "upsert", row: [{ type: "text", value: "sent only in the exact request" }] } },
] };
const sourceScope = {
  source_id: input.source_id, epoch: input.epoch, partition: input.partition, offset: input.offset,
};
const checked = { ...initial, ...sourceScope, request_sha256: sha, state: "would_apply",
  outcomes: ["applied"], changed_key_count: "1", receipt_commit: null };
const receipt = { commit: "9007199254740994", offset: "3", outcomes: ["applied"], changed_key_count: "1" };
const status = {
  ...initial, api_major: 1, lifecycle: "ready", capabilities: ["typed_json", "bounded_snapshot",
    "source_batch_check", "checked_source_submission"], authority_epoch: authority,
  write_lineage: { kind: "released", authority_epoch: authority },
};
const saved = JSON.stringify(input, null, 2) + "\n";

test("sends the exact bytes attached to the checked proposal under the selected write authority", async () => {
  const calls = [];
  const client = new LocalClient(token, async (path, options) => {
    calls.push(path);
    if (path === "/api/v1/status") return Response.json(status);
    if (path === "/api/v1/source-batches/check") {
      assert.ok(options.body.includes(saved));
      return Response.json(checked);
    }
    assert.equal(path, "/api/v1/source-batches");
    assert.equal(options.method, "POST");
    assert.equal(options.body, saved);
    assert.equal(options.headers["X-RowVane-Write-Epoch"], authority);
    return Response.json({ ...initial, published_commit: receipt.commit, source_id: source,
      partition: 1, outcome: "committed", commit_id: receipt.commit, replayed_receipt: false, receipt });
  });
  const current = await client.status();
  const review = await client.checkSourceBatch(source, saved, current);
  assert.equal(review.request_sha256, sha);
  const intent = client.checkedSourceIntent(review, current);
  assert.equal(intent.event_count, 1);
  assert.equal(intent.schema_version, "1");
  assert.equal(intent.authority_epoch, authority);
  assert.ok(!JSON.stringify(intent).includes("sent only"));
  const result = await client.submitCheckedSourceBatch(review, current);
  assert.deepEqual(result.receipt, receipt);
  assert.deepEqual(calls, ["/api/v1/status", "/api/v1/source-batches/check", "/api/v1/source-batches"]);
});

test("recovery checks a new run using reads alone and requires exact retained metadata", async () => {
  const intent = { ...sourceScope, instance_id: initial.instance_id, published_commit: initial.published_commit,
    authority_epoch: authority, request_sha256: sha, event_count: 1, schema_version: "1" };
  const restarted = { ...status, run_id: id(6), published_commit: receipt.commit };
  const position = { ...restarted, epoch: "1", schema_version: "2", partition: 1, high_water: "3", partition_ended: false,
    latest_request_sha256: sha, latest_receipt: receipt };
  const client = new LocalClient(token, async (path, options) => {
    assert.equal(path, `/api/v1/sources/${source}/partitions/1`);
    assert.equal(options.method, "GET");
    assert.equal(options.headers["X-RowVane-Write-Epoch"], undefined);
    return Response.json(position);
  });
  const recovered = await client.inspectSourceBatchReceipt(intent, restarted);
  assert.equal(recovered.state, "retained");
  assert.deepEqual(recovered.receipt, receipt);
  position.latest_request_sha256 = "f".repeat(64);
  await assert.rejects(client.inspectSourceBatchReceipt(intent, restarted), { code: "SOURCE_OFFSET_CONFLICT" });
  await assert.rejects(client.inspectSourceBatchReceipt(intent, { ...restarted, authority_epoch: id(8) }),
    { code: "SOURCE_BATCH_WORKSPACE_CHANGED" });
});

test("an unbound, copied or stale review never sends a source write", async () => {
  let candidate = checked;
  const client = new LocalClient(token, async (path) => {
    if (path === "/api/v1/status") return Response.json(status);
    assert.equal(path, "/api/v1/source-batches/check");
    return Response.json(candidate);
  });
  const current = await client.status();
  const original = await client.checkSourceBatch(source, saved, current);
  const invalid = [
    [{ ...original }, current],
    [original, { ...current, run_id: id(8) }],
    [original, { ...current, published_commit: receipt.commit }],
    [original, { ...current, instance_id: id(9) }],
    [original, { ...current, lifecycle: "faulted" }],
  ];
  for (const [review, live] of invalid) {
    await assert.rejects(client.submitCheckedSourceBatch(review, live), { code: "SOURCE_BATCH_CHECK_CUT_CHANGED" });
  }
  candidate = { ...checked, request_sha256: undefined };
  const legacy = await client.checkSourceBatch(source, saved, current);
  assert.equal(legacy.request_sha256, undefined);
  await assert.rejects(client.submitCheckedSourceBatch(legacy, current), { code: "SOURCE_BATCH_CHECK_CUT_CHANGED" });
  candidate = { ...checked, request_sha256: "not-a-digest" };
  await assert.rejects(client.checkSourceBatch(source, saved, current), { code: "PROTOCOL_ERROR" });
});

test("receipt lookup distinguishes missing, terminal, expired and inconsistent offsets", async () => {
  const intent = { ...sourceScope, instance_id: initial.instance_id, published_commit: initial.published_commit,
    authority_epoch: authority, request_sha256: sha, event_count: 1, schema_version: "1" };
  const current = { ...status, published_commit: "9007199254740996" };
  const earlier = { ...receipt, offset: "2", commit: initial.published_commit };
  const position = { ...current, epoch: "1", partition: 1, high_water: "2", partition_ended: false,
    latest_request_sha256: "9".repeat(64), latest_receipt: earlier };
  let response = position;
  const client = new LocalClient(token, async () => Response.json(response));
  const observed = await client.inspectSourceBatchReceipt(intent, current);
  assert.equal(observed.state, "not_observed");
  for (const [reply, code] of [
    [{ ...position, partition_ended: true }, "SOURCE_PARTITION_ENDED"],
    [{ ...position, schema_version: "2" }, "SCHEMA_VERSION_STALE"],
    [{ ...position, high_water: "4", latest_receipt: { ...receipt, offset: "4" } }, "SOURCE_OFFSET_EXPIRED"],
    [{ ...position, high_water: "0", latest_request_sha256: null, latest_receipt: null }, "SOURCE_OFFSET_GAP"],
    [{ ...position, latest_receipt: null }, "PROTOCOL_ERROR"],
    [{ ...position, latest_receipt: { ...earlier, outcomes: ["unknown"] } }, "PROTOCOL_ERROR"],
    [{ ...position, latest_receipt: { ...earlier, changed_key_count: "2" } }, "PROTOCOL_ERROR"],
    [{ ...position, epoch: "2" }, "SOURCE_EPOCH_STALE"],
    [{ ...position, run_id: id(8) }, "PROTOCOL_ERROR"],
  ]) {
    response = reply;
    await assert.rejects(client.inspectSourceBatchReceipt(intent, current), { code });
  }
});

test("a guarded or mismatched workspace cannot confirm an original branch receipt", async () => {
  const intent = { ...sourceScope, instance_id: initial.instance_id, published_commit: initial.published_commit,
    request_sha256: sha, event_count: 1, schema_version: "1" };
  const client = new LocalClient(token, async () => assert.fail("foreign receipt read"));
  const original = { ...status, authority_epoch: undefined, write_lineage: { kind: "original" } };
  for (const status of [
    { ...original, instance_id: id(9) },
    { ...original, published_commit: "9007199254740992" },
    { ...original, lifecycle: "reconciliation_required", write_lineage: { kind: "guarded", backup_index_sha256: sha } },
    { ...original, lifecycle: "faulted", write_lineage: { kind: "guarded", backup_index_sha256: sha } },
    { ...original, authority_epoch: authority, write_lineage: { kind: "released", authority_epoch: authority } },
  ]) {
    await assert.rejects(client.inspectSourceBatchReceipt(intent, status), { code: "SOURCE_BATCH_WORKSPACE_CHANGED" });
  }
});
