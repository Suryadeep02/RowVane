import assert from "node:assert/strict";
import test from "node:test";
import { reconcileProducer } from "../src/write-resolution.ts";

const instance = "35bb9d51-0a1f-4762-a3ea-43c11a2b525c";
const producer = "260e7ee4-bd42-4a8f-bd95-60690adda150";
const digest = "a".repeat(64);
const receipt = { commit: "9007199254741000", operation_count: "3", changed_key_count: "2" };
const metadata = {
  version: 1,
  instance_id: instance,
  producer_id: producer,
  registered: true,
  published_commit: "9007199254740999",
  high_water_sequence: "0",
  pending: { sequence: "1", request_sha256: digest },
};
const status = {
  instance_id: instance,
  producer_id: producer,
  published_commit: "9007199254741001",
  high_water_sequence: "1",
  latest_request_sha256: digest,
  latest_receipt: receipt,
};

test("a matching digest and receipt resolves only the retained sequence", () => {
  assert.deepEqual(reconcileProducer(metadata, status), {
    state: "committed",
    metadata: {
      ...metadata, published_commit: "9007199254741001", high_water_sequence: "1", pending: null,
    },
    receipt,
  });
  assert.equal(metadata.pending.sequence, "1");
});

test("zero high-water and unavailable payload do not prove the prior write was refused", () => {
  assert.deepEqual(reconcileProducer(metadata, {
    ...status, high_water_sequence: "0", latest_request_sha256: null, latest_receipt: null,
  }), { state: "pending_unconfirmed" });
});

test("ahead, conflicting and inconsistent evidence preserve the unresolved identity", () => {
  for (const [changes, expected] of [
    [{ high_water_sequence: "2" }, "receipt_unavailable"],
    [{ latest_request_sha256: "b".repeat(64) }, "digest_conflict"],
    [{ latest_receipt: null }, "receipt_unavailable"],
    [{ latest_receipt: { ...receipt, commit: "9007199254741002" } }, "receipt_unavailable"],
    [{ latest_receipt: { ...receipt, commit: metadata.published_commit } }, "receipt_unavailable"],
  ]) {
    assert.deepEqual(reconcileProducer(metadata, { ...status, ...changes }), { state: expected });
  }
});

test("instance changes and either form of regression require reconciliation", () => {
  assert.deepEqual(reconcileProducer(metadata, {
    ...status, instance_id: "35bb9d51-0a1f-4762-a3ea-43c11a2b525d",
  }), { state: "producer_changed" });
  assert.deepEqual(reconcileProducer(metadata, {
    ...status, producer_id: "260e7ee4-bd42-4a8f-bd95-60690adda151",
  }), { state: "producer_changed" });
  assert.deepEqual(reconcileProducer(metadata, {
    ...status, published_commit: "9007199254740998",
  }), { state: "history_regressed" });
  assert.deepEqual(reconcileProducer({
    ...metadata, high_water_sequence: "5", pending: { ...metadata.pending, sequence: "6" },
  }, status), { state: "history_regressed" });
});

test("an observed producer advance without a pending digest never assigns a new sequence", () => {
  const ready = { ...metadata, pending: null };
  assert.deepEqual(reconcileProducer(ready, status), { state: "producer_changed" });
  assert.deepEqual(reconcileProducer(ready, {
    ...status, high_water_sequence: "0", latest_request_sha256: null, latest_receipt: null,
  }), { state: "ready", metadata: { ...ready, published_commit: status.published_commit } });
});
