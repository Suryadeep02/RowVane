import assert from "node:assert/strict";
import test from "node:test";
import { claimWriter, findWriter, readWriter, saveWriter } from "../src/writer-storage.ts";

const instance = "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74";
const cut = {
  instance_id: instance,
  run_id: "30be0679-429d-4008-871f-a04271274c28",
  published_commit: "9007199254740999",
};

function memory() {
  const entries = new Map();
  return {
    entries,
    getItem: (key) => entries.get(key) ?? null,
    setItem: (key, value) => entries.set(key, value),
  };
}

function locks() {
  const held = new Set();
  return {
    async request(name, options, run) {
      if (held.has(name)) {
        assert.equal(options.ifAvailable, true);
        return run(null);
      }
      held.add(name);
      try {
        return await run({ name });
      } finally {
        held.delete(name);
      }
    },
  };
}

test("producer allocation is explicit and the configured identity survives reload", async () => {
  const storage = memory();
  const manager = locks();
  assert.equal(await findWriter(storage, manager, cut, false), null);
  const assigned = await findWriter(storage, manager, cut, true);
  assert.equal(assigned.registered, false);
  assert.equal(assigned.high_water_sequence, "0");
  assert.equal(assigned.published_commit, "9007199254740999");
  assert.deepEqual(await findWriter(storage, manager, cut, true), assigned);
  assert.deepEqual(readWriter(storage, instance), assigned);
});

test("the exclusive writer lock rejects competing tabs and releases the same slot", async () => {
  const storage = memory();
  const manager = locks();
  const assigned = await findWriter(storage, manager, cut, true);
  assert.equal(await claimWriter(undefined, assigned), null);
  const release = await claimWriter(manager, assigned);
  assert.equal(typeof release, "function");
  assert.equal(await claimWriter(manager, assigned), null);
  await release();
  const next = await claimWriter(manager, assigned);
  assert.equal(typeof next, "function");
  await next();
});

test("one atomic metadata record excludes the token and transaction body", async () => {
  const storage = memory();
  const writer = await findWriter(storage, locks(), cut, true);
  const pending = { sequence: "1", request_sha256: "a".repeat(64) };
  saveWriter(storage, {
    ...writer, registered: true, pending: { ...pending, rows: ["private row"] }, capability: "secret token",
  });
  const records = [...storage.entries.values()];
  assert.equal(records.length, 1);
  assert.equal(records[0].includes("private row"), false);
  assert.equal(records[0].includes("secret token"), false);
  assert.deepEqual(readWriter(storage, instance).pending, pending);
});

test("corrupted persisted metadata and failed storage prevent producer use", async () => {
  const storage = memory();
  const manager = locks();
  const writer = await findWriter(storage, manager, cut, true);
  saveWriter(storage, { ...writer, high_water_sequence: "1", pending: null });
  await assert.rejects(findWriter(storage, manager, cut, true), { code: "WRITER_METADATA_INVALID" });
  const failing = { getItem: () => null, setItem: () => { throw new Error("quota"); } };
  await assert.rejects(findWriter(failing, manager, cut, true), { code: "WRITER_STORAGE_UNAVAILABLE" });
});
