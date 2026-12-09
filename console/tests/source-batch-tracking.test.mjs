import assert from "node:assert/strict";
import test from "node:test";
import { clearSourceBatchTracking, readSourceBatchTracking, saveSourceBatchTracking } from "../src/source-batch-tracking.ts";

const id = (n) => `64fa59a4-82d1-477f-a45a-${String(n).padStart(12, "0")}`;
const pending = { instance_id: id(1), published_commit: "9007199254740993", source_id: id(2),
  epoch: "1", partition: 0, offset: "4", request_sha256: "5".repeat(64), authority_epoch: id(3), event_count: 12,
  schema_version: "2" };

function session() {
  const entries = new Map();
  return { entries, storage: {
    getItem: (key) => entries.get(key) ?? null,
    setItem: (key, value) => entries.set(key, value),
    removeItem: (key) => entries.delete(key),
  } };
}

test("only normalized metadata goes into tab storage and a matching attempt clears it", () => {
  const { entries, storage } = session();
  saveSourceBatchTracking(storage, { ...pending, events: [{ body: "private value" }], bearer_token: "private token" });
  assert.equal(entries.size, 1);
  const serialized = [...entries.values()][0];
  assert.ok(!serialized.includes("private"));
  assert.ok(!serialized.includes("events"));
  assert.ok(!serialized.includes("bearer_token"));
  assert.deepEqual(readSourceBatchTracking(storage, pending.instance_id), pending);
  assert.equal(readSourceBatchTracking(storage, id(9)), null);
  clearSourceBatchTracking(storage, { ...pending, request_sha256: "6".repeat(64) });
  assert.deepEqual(readSourceBatchTracking(storage, pending.instance_id), pending);
  clearSourceBatchTracking(storage, pending);
  assert.equal(readSourceBatchTracking(storage, pending.instance_id), null);
});

test("an unresolved request stays intact when a different input tries to replace it", () => {
  const { entries, storage } = session();
  saveSourceBatchTracking(storage, pending);
  const previous = [...entries.values()][0];
  for (const attempt of [
    { ...pending, offset: "5" },
    { ...pending, authority_epoch: id(8) },
    { ...pending, request_sha256: "f".repeat(64) },
  ]) {
    assert.throws(() => saveSourceBatchTracking(storage, attempt), { code: "SOURCE_BATCH_TRACKING_CONFLICT" });
    assert.equal([...entries.values()][0], previous);
  }
});

test("unavailable storage fails before tracking and a failed cleanup leaves a recoverable record", () => {
  const { entries, storage } = session();
  assert.throws(() => saveSourceBatchTracking(undefined, pending), { code: "SOURCE_BATCH_TRACKING_UNAVAILABLE" });
  const broken = { ...storage, setItem: () => { throw Error("quota"); } };
  assert.throws(() => saveSourceBatchTracking(broken, pending), { code: "SOURCE_BATCH_TRACKING_UNAVAILABLE" });
  assert.equal(entries.size, 0);
  saveSourceBatchTracking(storage, pending);
  clearSourceBatchTracking({ ...storage, removeItem: () => { throw Error("disabled"); } }, pending);
  assert.deepEqual(readSourceBatchTracking(storage, pending.instance_id), pending);
});

test("corrupt metadata is refused and preserved, including malformed unsigned counters", () => {
  const { entries, storage } = session();
  saveSourceBatchTracking(storage, pending);
  const key = [...entries.keys()][0];
  for (const raw of ["not JSON", " ".repeat(1_025),
    JSON.stringify({ ...pending, instance_id: id(9) }),
    JSON.stringify({ ...pending, offset: "18446744073709551616" }),
    JSON.stringify({ ...pending, event_count: 1_001 }),
    JSON.stringify({ ...pending, partition: -1 }),
  ]) {
    entries.set(key, raw);
    assert.throws(() => readSourceBatchTracking(storage, pending.instance_id), { code: "SOURCE_BATCH_TRACKING_INVALID" });
    assert.throws(() => saveSourceBatchTracking(storage, pending), { code: "SOURCE_BATCH_TRACKING_INVALID" });
    assert.equal(entries.get(key), raw);
  }
});
