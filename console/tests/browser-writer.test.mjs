import assert from "node:assert/strict";
import test from "node:test";
import { ApiFailure } from "../src/client.ts";
import { BrowserWriter } from "../src/browser-writer.ts";
import { readWriter } from "../src/writer-storage.ts";

const status = {
  instance_id: "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  run_id: "30be0679-429d-4008-871f-a04271274c28",
  published_commit: "9007199254740999",
  lifecycle: "ready",
};
const change = { op: "delete", table_id: "11111111-1111-4111-8111-111111111111",
  key: { type: "int64", value: "9223372036854775807" } };

function fixture() {
  const entries = new Map();
  const active = new Set();
  const storage = {
    getItem: (key) => entries.get(key) ?? null,
    setItem: (key, value) => entries.set(key, value),
  };
  const locks = {
    async request(name, options, run) {
      if (active.has(name)) return run(null);
      active.add(name);
      try { return await run({ name }); } finally { active.delete(name); }
    },
  };
  const state = { sends: [], highWater: "0", producer: null, receipt: null, digest: null,
    commit: BigInt(status.published_commit), registerCount: 0, drop: true, reject: false };
  const client = {
    async status() { return { ...status, published_commit: state.commit.toString() }; },
    async registerProducer(producer) {
      state.producer = producer;
      state.registerCount++;
      state.commit++;
    },
    async producerStatus(producer) {
      if (producer !== state.producer) throw new ApiFailure("UNKNOWN_PRODUCER", undefined, 404);
      return {
        ...await this.status(), producer_id: producer, high_water_sequence: state.highWater,
        latest_request_sha256: state.digest, latest_receipt: state.receipt,
      };
    },
    async fingerprint(input) {
      const observed = readWriter(storage, status.instance_id);
      assert.equal(observed.pending, null);
      assert.equal(input.producer_id, state.producer);
      return { ...await this.status(), request_sha256: "a".repeat(64) };
    },
    async submit(input) {
      state.sends.push(JSON.stringify(input));
      const record = readWriter(storage, status.instance_id);
      assert.equal(record.pending.sequence, input.sequence);
      if (state.reject) throw new ApiFailure("CONFLICT", undefined, 409);
      if (state.highWater === input.sequence) return;
      state.commit++;
      state.highWater = input.sequence;
      state.digest = "a".repeat(64);
      state.receipt = { commit: state.commit.toString(), operation_count: "1", changed_key_count: "1" };
      if (state.drop) throw new ApiFailure("UNAVAILABLE");
    },
  };
  const open = (create) => BrowserWriter.open(client, status, storage, locks, create);
  return { open, storage, state };
}

test("a lost write reply is resolved on reload from producer evidence without resending", async () => {
  const { open, storage, state } = fixture();
  assert.equal(await open(false), null);
  const writer = await open(true);
  assert.equal(writer.state, "ready");
  assert.equal(state.registerCount, 1);
  await assert.rejects(writer.submit([change], "9007199254741000"), { code: "UNAVAILABLE" });
  assert.equal(writer.state, "pending_unconfirmed");
  assert.equal(readWriter(storage, status.instance_id).pending.sequence, "1");
  await writer.close();

  const reopened = await open(false);
  assert.equal(reopened.state, "committed");
  assert.equal(reopened.metadata.pending, null);
  assert.equal(reopened.metadata.high_water_sequence, "1");
  assert.equal(state.registerCount, 1);
  assert.equal(state.sends.length, 1);
  await reopened.close();
});

test("a definitive first rejection permits correction after observing the same high-water", async () => {
  const { open, state } = fixture();
  const writer = await open(true);
  state.reject = true;
  await assert.rejects(writer.submit([change], "9007199254741000"), { code: "CONFLICT" });
  assert.equal(writer.metadata.pending, null);
  assert.equal(writer.metadata.high_water_sequence, "0");
  state.reject = false;
  state.drop = false;
  await writer.submit([change], "9007199254741000");
  assert.equal(writer.state, "committed");
  assert.equal(JSON.parse(state.sends[1]).sequence, "1");
  await writer.close();
});
