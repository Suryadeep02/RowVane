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
  let failWrites = false;
  const storage = {
    getItem: (key) => entries.get(key) ?? null,
    setItem: (key, value) => {
      if (failWrites) throw new Error("quota");
      entries.set(key, value);
    },
  };
  const locks = {
    async request(name, options, run) {
      if (active.has(name)) return run(null);
      active.add(name);
      try { return await run({ name }); } finally { active.delete(name); }
    },
  };
  const state = { sends: [], highWater: "0", producer: null, receipt: null, digest: null,
    commit: BigInt(status.published_commit), registerCount: 0, drop: true, reject: false, failFollowup: false,
    unavailableReads: 0, dropBefore: false, run: status.run_id, authority: undefined };
  const client = {
    async status() {
      if (state.unavailableReads > 0) {
        state.unavailableReads--;
        throw new ApiFailure("UNAVAILABLE");
      }
      return { ...status, run_id: state.run, published_commit: state.commit.toString(), authority_epoch: state.authority };
    },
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
      if (state.dropBefore) throw new ApiFailure("UNAVAILABLE");
      if (state.reject) {
        if (state.failFollowup) state.unavailableReads = 1;
        throw new ApiFailure("CONFLICT", undefined, 409);
      }
      if (state.highWater === input.sequence) return;
      state.commit++;
      state.highWater = input.sequence;
      state.digest = "a".repeat(64);
      state.receipt = { commit: state.commit.toString(), operation_count: "1", changed_key_count: "1" };
      if (state.drop) throw new ApiFailure("UNAVAILABLE");
    },
  };
  const open = (create) => BrowserWriter.open(client, { ...status, authority_epoch: state.authority }, storage, locks, create);
  return {
    open, storage, state, client,
    failStorage: () => { failWrites = true; },
    removeMetadata: () => entries.clear(),
  };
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

function preparedFileFixture() {
  const context = fixture();
  const { client } = context;
  const batch = { expected_commit: null, schema_versions: { [change.table_id]: "2" }, mutations: [change] };
  const file = JSON.stringify(batch);
  const digest = "a".repeat(64);
  client.fingerprintRequestFile = async (text, producer, sequence, current) => {
    assert.equal(text, file);
    assert.equal(producer, context.state.producer);
    assert.equal(sequence, "1");
    return { ...current, request_sha256: digest, request: structuredClone(batch) };
  };
  client.checkTransaction = async (request, expected) => {
    assert.deepEqual(request, { producer_id: context.state.producer, sequence: "1", ...batch });
    return {
      ...expected, producer_id: request.producer_id, sequence: request.sequence, request_sha256: digest,
      state: "would_commit", operation_count: "1", changed_key_count: "1", receipt_commit: null,
    };
  };
  return { ...context, file, batch, digest };
}

test("a checked native file uses the ordinary receipt recovery without storing its rows", async () => {
  const { open, storage, state, file, batch, digest } = preparedFileFixture();
  const writer = await open(true);
  const proof = await writer.checkRequestFile(file);
  assert.equal(proof.operation_count, "1");
  assert.equal(proof.changed_key_count, "1");
  assert.equal(proof.request_sha256, digest);
  assert.equal(state.sends.length, 0);
  assert.equal(readWriter(storage, status.instance_id).pending, null);

  await assert.rejects(writer.submitCheckedFile(proof), { code: "UNAVAILABLE" });
  assert.deepEqual(JSON.parse(state.sends[0]), { producer_id: state.producer, sequence: "1", ...batch });
  assert.deepEqual(readWriter(storage, status.instance_id).pending, { sequence: "1", request_sha256: digest });
  await writer.close();
  const reopened = await open(false);
  assert.equal(reopened.state, "committed");
  assert.equal(reopened.receipt.commit, state.commit.toString());
  assert.equal(state.sends.length, 1);
  await reopened.close();
});

test("a prepared file can preview one report without adding selectors to the submitted transaction", async () => {
  const { open, state, client, file, batch, digest } = preparedFileFixture();
  const report = { view_id: "336159f7-1385-4505-8883-59b691c91cfc", generation: "2" };
  const check = client.checkTransaction;
  client.checkTransaction = async (input, expected, signal, selected) => {
    assert.equal(signal.aborted, false);
    assert.deepEqual(selected, report);
    return { ...await check(input, expected), report_impact: {
      ...selected, changed_distinct_rows: "2", added_multiplicity: "1", removed_multiplicity: "1",
    } };
  };
  const writer = await open(true);
  const proof = await writer.checkRequestFile(file, undefined, report);
  assert.equal(proof.request_sha256, digest);
  assert.equal(proof.report_impact.changed_distinct_rows, "2");
  assert.equal(state.sends.length, 0);
  await assert.rejects(writer.submitCheckedFile(proof), { code: "UNAVAILABLE" });
  assert.deepEqual(JSON.parse(state.sends[0]), { producer_id: state.producer, sequence: "1", ...batch });
  await writer.close();
});

test("a prepared file with an advanced cut or changed fingerprint cannot become a pending write", async () => {
  const { open, storage, state, client, file } = preparedFileFixture();
  const writer = await open(true);
  const old = await writer.checkRequestFile(file);
  state.commit++;
  await assert.rejects(writer.submitCheckedFile(old), { code: "STALE_PREVIEW" });

  const current = await writer.checkRequestFile(file);
  client.fingerprint = async (request, expected) => ({ ...expected, request_sha256: "b".repeat(64) });
  await assert.rejects(writer.submitCheckedFile(current), { code: "REQUEST_FILE_MISMATCH" });
  assert.equal(state.sends.length, 0);
  assert.equal(readWriter(storage, status.instance_id).pending, null);
  await writer.close();
});

test("the initial file and typed staging check must agree before a prepared proof can be used", async () => {
  const { open, state, client, file } = preparedFileFixture();
  const writer = await open(true);
  const check = client.checkTransaction;
  client.checkTransaction = async (input, current) => ({
    ...await check(input, current), request_sha256: "b".repeat(64),
  });
  await assert.rejects(writer.checkRequestFile(file), { code: "REQUEST_FILE_MISMATCH" });
  client.checkTransaction = check;
  const verified = await writer.checkRequestFile(file);
  await assert.rejects(writer.submitCheckedFile({ ...verified }), { code: "REQUEST_FILE_CHECK_REQUIRED" });
  assert.equal(state.sends.length, 0);
  await writer.close();
});

test("switching the authenticated client retires prepared proofs even when the cut stays identical", async () => {
  const { open, state, client, file } = preparedFileFixture();
  const writer = await open(true);
  const proof = await writer.checkRequestFile(file);
  await writer.reconnect({ ...client }, await client.status());
  await assert.rejects(writer.submitCheckedFile(proof), { code: "REQUEST_FILE_CHECK_REQUIRED" });
  state.drop = false;
  await writer.submitCheckedFile(await writer.checkRequestFile(file));
  assert.equal(state.sends.length, 1);
  await writer.close();
});

test("an authentic checked file cannot send after an observed advance during the last fingerprint", async () => {
  const { open, storage, state, client, file, digest } = preparedFileFixture();
  const writer = await open(true);
  const checked = await writer.checkRequestFile(file);
  let latest = checked;
  client.fingerprint = async (request, expected) => {
    latest = { ...checked, published_commit: (++state.commit).toString() };
    return { ...expected, request_sha256: digest };
  };
  await assert.rejects(writer.submitCheckedFile(checked, { signal: new AbortController().signal, latest: () => latest }),
    { code: "STALE_PREVIEW" });
  assert.equal(state.sends.length, 0);
  assert.equal(readWriter(storage, status.instance_id).pending, null);
  await writer.close();
});

test("canceling an authorized prepared file during its last read leaves no pending write", async () => {
  const { open, storage, state, client, file, digest } = preparedFileFixture();
  const writer = await open(true);
  const checked = await writer.checkRequestFile(file);
  const operation = new AbortController();
  client.fingerprint = async (request, expected) => {
    operation.abort();
    return { ...expected, request_sha256: digest };
  };
  await assert.rejects(writer.submitCheckedFile(checked, { signal: operation.signal, latest: () => checked }),
    { name: "AbortError" });
  assert.equal(state.sends.length, 0);
  assert.equal(readWriter(storage, status.instance_id).pending, null);
  await writer.close();
});

test("reattaching a prepared file after reload verifies the pending digest before allowing an exact retry", async () => {
  const { open, storage, state, client, file, digest } = preparedFileFixture();
  const writer = await open(true);
  const proof = await writer.checkRequestFile(file);
  state.dropBefore = true;
  await assert.rejects(writer.submitCheckedFile(proof), { code: "UNAVAILABLE" });
  const pending = readWriter(storage, status.instance_id);
  const original = state.sends[0];
  await writer.close();

  const reopened = await open(false);
  assert.equal(reopened.state, "pending_unconfirmed");
  assert.equal(reopened.canRetry, false);
  const fingerprintFile = client.fingerprintRequestFile;
  client.fingerprintRequestFile = async (contents, producer, sequence, current) => {
    const exact = await fingerprintFile(file, producer, sequence, current);
    return contents === file ? exact : { ...exact, request_sha256: "b".repeat(64) };
  };
  client.fingerprint = async (request, expected) => {
    assert.equal(JSON.stringify(request), original);
    return { ...expected, request_sha256: digest };
  };
  await assert.rejects(reopened.attachPendingFile(file + "changed"), { code: "PENDING_FILE_MISMATCH" });
  assert.equal(reopened.canRetry, false);
  assert.equal(await reopened.attachPendingFile(file), "attached");
  assert.deepEqual(readWriter(storage, status.instance_id), pending);
  assert.equal(reopened.canRetry, true);
  assert.equal(state.sends.length, 1);
  state.dropBefore = false;
  state.drop = false;
  await reopened.retry();
  assert.equal(reopened.state, "committed");
  assert.deepEqual(state.sends, [original, original]);
  assert.equal(readWriter(storage, status.instance_id).pending, null);
  await reopened.close();
});

test("direct file attachment cannot reopen a pending write on a released restore authority", async () => {
  const { open, storage, state, file } = preparedFileFixture();
  const original = await open(true);
  const checked = await original.checkRequestFile(file);
  state.dropBefore = true;
  await assert.rejects(original.submitCheckedFile(checked), { code: "UNAVAILABLE" });
  const pending = readWriter(storage, status.instance_id).pending;
  await original.close();

  state.commit++;
  state.authority = "85f8e1fd-a24e-47a7-aa1d-83ca13fcd12c";
  const restored = await open(false);
  await assert.rejects(restored.attachPendingFile(file), { code: "WRITER_AUTHORITY_CHANGED" });
  assert.equal(restored.canRetry, false);
  assert.equal(state.sends.length, 1);
  assert.deepEqual(readWriter(storage, status.instance_id).pending, pending);
  await restored.close();
});

test("a file checked on the original authority cannot submit after release", async () => {
  const { open, storage, state, file } = preparedFileFixture();
  const writer = await open(true);
  const checked = await writer.checkRequestFile(file);
  state.authority = "85f8e1fd-a24e-47a7-aa1d-83ca13fcd12c";
  await assert.rejects(writer.submitCheckedFile(checked), { code: "WRITER_AUTHORITY_CHANGED" });
  assert.equal(readWriter(storage, status.instance_id).pending, null);
  assert.equal(state.sends.length, 0);
  await writer.close();
});

test("an attached file stays pending when the authority changes before explicit retry", async () => {
  const { open, storage, state, client, file, digest } = preparedFileFixture();
  const original = await open(true);
  const checked = await original.checkRequestFile(file);
  state.dropBefore = true;
  await assert.rejects(original.submitCheckedFile(checked), { code: "UNAVAILABLE" });
  await original.close();

  const reopened = await open(false);
  client.fingerprint = async (_request, expected) => ({ ...expected, request_sha256: digest });
  assert.equal(await reopened.attachPendingFile(file), "attached");
  const attached = readWriter(storage, status.instance_id).pending;
  state.authority = "85f8e1fd-a24e-47a7-aa1d-83ca13fcd12c";
  state.dropBefore = false;
  await assert.rejects(reopened.retry(), { code: "WRITER_AUTHORITY_CHANGED" });
  assert.equal(state.sends.length, 1);
  assert.deepEqual(readWriter(storage, status.instance_id).pending, attached);
  await reopened.close();
});

test("a receipt that arrives during file reattachment resolves the batch through producer reads", async () => {
  const { open, storage, state, client, file, digest } = preparedFileFixture();
  const original = await open(true);
  const checked = await original.checkRequestFile(file);
  state.dropBefore = true;
  await assert.rejects(original.submitCheckedFile(checked), { code: "UNAVAILABLE" });
  await original.close();

  const reopened = await open(false);
  client.fingerprint = async (_request, expected) => {
    state.commit++;
    state.highWater = "1";
    state.digest = digest;
    state.receipt = { commit: state.commit.toString(), changed_key_count: "1", operation_count: "1" };
    return { ...expected, request_sha256: digest };
  };
  assert.equal(await reopened.attachPendingFile(file), "committed");
  assert.equal(reopened.canRetry, false);
  assert.equal(reopened.receipt.commit, state.commit.toString());
  assert.equal(readWriter(storage, status.instance_id).pending, null);
  assert.equal(state.sends.length, 1);
  await reopened.close();
});

test("a pending file with a different typed fingerprint cannot be retained for retry", async () => {
  const { open, storage, state, client, file } = preparedFileFixture();
  const original = await open(true);
  const checked = await original.checkRequestFile(file);
  state.dropBefore = true;
  await assert.rejects(original.submitCheckedFile(checked), { code: "UNAVAILABLE" });
  await original.close();

  const reopened = await open(false);
  const prior = readWriter(storage, status.instance_id);
  client.fingerprint = async (_request, expected) => ({ ...expected, request_sha256: "b".repeat(64) });
  await assert.rejects(reopened.attachPendingFile(file), { code: "PENDING_FILE_MISMATCH" });
  assert.equal(reopened.canRetry, false);
  assert.deepEqual(readWriter(storage, status.instance_id), prior);
  assert.equal(state.sends.length, 1);
  await reopened.close();
});

test("canceling attachment after its final producer read cannot enable retry", async () => {
  const { open, storage, state, client, file, digest } = preparedFileFixture();
  const original = await open(true);
  const checked = await original.checkRequestFile(file);
  state.dropBefore = true;
  await assert.rejects(original.submitCheckedFile(checked), { code: "UNAVAILABLE" });
  await original.close();

  const reopened = await open(false);
  const pending = readWriter(storage, status.instance_id).pending;
  client.fingerprint = async (_request, expected) => ({ ...expected, request_sha256: digest });
  const producer = client.producerStatus.bind(client);
  const operation = new AbortController();
  let observations = 0;
  client.producerStatus = async (...args) => {
    const current = await producer(...args);
    if (++observations === 2) queueMicrotask(() => queueMicrotask(() => operation.abort()));
    return current;
  };
  await assert.rejects(reopened.attachPendingFile(file, operation.signal), { name: "AbortError" });
  assert.equal(observations, 2);
  assert.equal(reopened.canRetry, false);
  assert.deepEqual(readWriter(storage, status.instance_id).pending, pending);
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

test("a confirmed refusal remains resolvable when the follow-up check fails and the page reloads", async () => {
  const { open, storage, state } = fixture();
  const writer = await open(true);
  state.reject = true;
  state.failFollowup = true;
  await assert.rejects(writer.submit([change], "9007199254741000"), { code: "CONFLICT" });
  assert.equal(readWriter(storage, status.instance_id).pending.definitively_rejected, true);
  assert.equal(writer.canRetry, false);
  await writer.close();

  const reopened = await open(false);
  assert.equal(reopened.state, "ready");
  assert.equal(reopened.metadata.pending, null);
  assert.equal(reopened.metadata.high_water_sequence, "0");
  assert.equal(state.sends.length, 1);
  await reopened.close();
});

test("re-authentication keeps an exact unresolved payload without resending it", async () => {
  const { open, client, state } = fixture();
  const writer = await open(true);
  state.dropBefore = true;
  await assert.rejects(writer.submit([change], "9007199254741000"), { code: "UNAVAILABLE" });
  state.dropBefore = false;
  state.drop = false;
  state.run = "30be0679-429d-4008-871f-a04271274c29";
  await writer.reconnect(client, await client.status());
  assert.equal(writer.metadata.pending.sequence, "1");
  assert.equal(writer.canRetry, true);
  assert.equal(state.sends.length, 1);
  await writer.retry();
  assert.equal(state.sends[0], state.sends[1]);
  assert.equal(writer.state, "committed");
  await writer.close();
});

test("exact retry refuses when persisted metadata disappears or cannot be rewritten", async () => {
  for (const failure of ["failStorage", "removeMetadata"]) {
    const setup = fixture();
    const writer = await setup.open(true);
    setup.state.dropBefore = true;
    await assert.rejects(writer.submit([change], "9007199254741000"), { code: "UNAVAILABLE" });
    setup[failure]();
    await assert.rejects(writer.retry(), { code: failure === "failStorage" ? "WRITER_STORAGE_UNAVAILABLE" : "WRITER_METADATA_INVALID" });
    assert.equal(writer.state, "storage_unavailable");
    assert.equal(setup.state.sends.length, 1);
    await writer.close();
  }
});

test("catalog mutation preflight becomes read-only when writer metadata cannot be saved", async () => {
  const setup = fixture();
  const writer = await setup.open(true);
  setup.failStorage();
  await assert.rejects(writer.authorizeCatalogWrite(), { code: "WRITER_STORAGE_UNAVAILABLE" });
  assert.equal(writer.state, "storage_unavailable");
  await writer.close();
});
