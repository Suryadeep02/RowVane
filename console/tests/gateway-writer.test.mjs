import assert from "node:assert/strict";
import test from "node:test";
import { ApiFailure } from "../src/client.ts";
import { GatewayWriter } from "../src/gateway-writer.ts";

const gateway = { producer_id: "2d6f549d-f544-43bb-85a3-0cafbf928bb8", health: "ready" };
const status = { instance_id: "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74", run_id: "30be0679-429d-4008-871f-a04271274c28",
  published_commit: "7", lifecycle: "ready", delivery_gateway: gateway };
const sentinel = "fixture row never belongs in browser storage";
const change = { op: "delete", table_id: "2d933afa-55d6-4ed0-a1ee-d5d3364dd4f7", key: { type: "text", value: sentinel } };

function fixture(dropBeforeAdmission) {
  const entries = new Map();
  const active = new Set();
  const storage = { getItem: (key) => entries.get(key) ?? null, setItem: (key, value) => entries.set(key, value), removeItem: (key) => entries.delete(key) };
  const locks = { async request(name, _options, run) {
    if (active.has(name)) return run(null);
    active.add(name);
    try { return await run({ name }); } finally { active.delete(name); }
  } };
  let created = 0;
  let latest = null;
  let sent = null;
  let drop = true;
  const clientState = () => ({ ...status, slot: "1", generation: "1", label: "Browser", high_water: latest?.sequence ?? "0", latest });
  const terminal = (key) => ({ ...key, state: "engine_committed", engine_sequence: "1", receipt: {
    outcome: "committed", commit: "7", operation_count: "1", changed_key_count: "1",
  } });
  const client = {
    async status() { return status; },
    async gatewayClients() { return created ? [clientState()] : []; },
    async registerGatewayClient(id) {
      assert.ok([...entries.values()].some((value) => value.includes(id)), "registration must be saved before sending");
      created++;
      return clientState();
    },
    async gatewayClient(slot) { assert.equal(slot, "1"); return clientState(); },
    async fingerprint() { return { ...status, request_sha256: "c".repeat(64) }; },
    async submitGateway(key, expected, rows) {
      assert.ok([...entries.values()].some((value) => value.includes(key.submission_id)), "submission must be saved before sending");
      assert.deepEqual(rows, [change]);
      assert.equal(expected, "7");
      assert.ok([...entries.values()].every((value) => !value.includes(sentinel)));
      sent = key;
      if (drop) {
        drop = false;
        if (!dropBeforeAdmission) latest = terminal(key);
        throw new ApiFailure("OUTCOME_UNKNOWN");
      }
      latest = terminal(key);
      return latest;
    },
    async gatewaySubmission(action, key) {
      assert.deepEqual(key, sent);
      if (action === "resolve-or-fence" && latest === null) {
        latest = { ...key, state: "not_accepted_fenced", engine_sequence: null, receipt: null };
      }
      if (action === "acknowledgements") latest = { ...latest, state: "acknowledged" };
      return latest ?? { ...key, state: "not_found_at_read", engine_sequence: null, receipt: null };
    },
  };
  return { client, storage, locks, entries, created: () => created };
}

test("a lost response reconnects the same client and reads the durable receipt without a second send", async () => {
  const { client, storage, locks, entries, created } = fixture(false);
  const first = await GatewayWriter.open(client, status, storage, locks, "new");
  await assert.rejects(GatewayWriter.open(client, status, storage, locks), { code: "WRITER_IN_ANOTHER_TAB" });
  await assert.rejects(first.submit([change], "7"), { code: "OUTCOME_UNKNOWN" });
  assert.ok(first.pending);
  await first.close();
  const resumed = await GatewayWriter.open(client, status, storage, locks);
  assert.equal(created(), 1);
  assert.equal(resumed.delivery.state, "engine_committed");
  assert.equal(resumed.ready, false);
  await resumed.acknowledge();
  assert.equal(resumed.delivery.state, "acknowledged");
  assert.equal(resumed.ready, true);
  assert.ok([...entries.values()].every((value) => !value.includes(sentinel)));
  await resumed.close();
});

function gatewayFileFixture() {
  const context = fixture(false);
  const request = { expected_commit: "7", mutations: [change], schema_versions: { [change.table_id]: "2" } };
  const json = JSON.stringify(request);
  const digest = "c".repeat(64);
  const sent = [];
  const { client } = context;
  client.fingerprintRequestFile = async (input, producer, sequence, expected) => {
    assert.equal(input, json);
    assert.equal(producer, gateway.producer_id);
    assert.equal(sequence, "1");
    return { ...expected, request_sha256: digest, request: structuredClone(request) };
  };
  const submission = client.submitGateway;
  client.submitGateway = async (key, guard, rows, cut, signal, versions) => {
    sent.push({ key, guard, rows, cut, versions });
    return submission(key, guard, rows, cut, signal, versions);
  };
  client.reapplyGateway = () => assert.fail("An ordinary file cannot enter the reviewed reapplication route");
  return { ...context, request, json, digest, sent };
}

test("a prepared gateway file binds the exact guarded request to one durable delivery", async () => {
  const { client, storage, locks, json, digest, request, sent } = gatewayFileFixture();
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const check = await writer.checkRequestFile(json);
  assert.equal(check.slot, "1");
  assert.equal(check.generation, "1");
  assert.equal(check.sequence, "1");
  assert.equal(check.request_sha256, digest);
  assert.equal(check.operation_count, "1");
  assert.equal(writer.pending, null);
  assert.equal(sent.length, 0);
  await assert.rejects(writer.submitCheckedFile(check), { code: "OUTCOME_UNKNOWN" });
  assert.equal(writer.pending.sha256, digest);
  assert.equal(sent[0].guard, request.expected_commit);
  assert.deepEqual(sent[0].versions, request.schema_versions);
  assert.deepEqual(sent[0].rows, request.mutations);
  await writer.close();

  const resumed = await GatewayWriter.open(client, status, storage, locks);
  assert.equal(resumed.delivery.state, "engine_committed");
  assert.deepEqual(resumed.pending, sent[0].key);
  assert.equal(sent.length, 1);
  await resumed.close();
});

test("a prepared gateway file cannot send after the attached slot generation advances", async () => {
  const { client, storage, locks, json, sent } = gatewayFileFixture();
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const check = await writer.checkRequestFile(json);
  const getClient = client.gatewayClient;
  client.gatewayClient = async (...args) => ({ ...await getClient(...args), generation: "2" });
  await assert.rejects(writer.submitCheckedFile(check), { code: "CLIENT_GENERATION_STALE" });
  assert.equal(writer.pending, null);
  assert.equal(sent.length, 0);
  await writer.close();
});

test("a prepared gateway file rejects a changed canonical fingerprint without reserving a submission", async () => {
  const { client, storage, locks, entries, json, sent } = gatewayFileFixture();
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const original = [...entries];
  const fingerprint = client.fingerprint;
  client.fingerprint = async (_input, cut) => ({ ...cut, request_sha256: "b".repeat(64) });
  await assert.rejects(writer.checkRequestFile(json), { code: "REQUEST_FILE_MISMATCH" });
  client.fingerprint = fingerprint;
  const checked = await writer.checkRequestFile(json);
  assert.deepEqual([...entries], original);
  assert.deepEqual(Object.keys(checked).sort(), ["authority_epoch", "generation", "instance_id", "operation_count",
    "producer_id", "published_commit", "request_sha256", "run_id", "sequence", "slot"]);
  assert.equal(JSON.stringify(checked).includes(sentinel), false);
  await assert.rejects(writer.submitCheckedFile({ ...checked }), { code: "REQUEST_FILE_CHECK_REQUIRED" });
  client.fingerprint = async (_input, cut) => ({ ...cut, request_sha256: "b".repeat(64) });
  await assert.rejects(writer.submitCheckedFile(checked), { code: "REQUEST_FILE_MISMATCH" });
  assert.equal(sent.length, 0);
  assert.equal(writer.pending, null);
  assert.deepEqual([...entries], original);
  await writer.close();
});

test("a prepared gateway file cannot send after its checked cut is overtaken during final fingerprinting", async () => {
  const { client, storage, locks, json, digest, sent } = gatewayFileFixture();
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const checked = await writer.checkRequestFile(json);
  let latest = status;
  client.fingerprint = async (_input, cut) => {
    latest = { ...status, published_commit: "8" };
    return { ...cut, request_sha256: digest };
  };
  await assert.rejects(writer.submitCheckedFile(checked, { signal: new AbortController().signal, latest: () => latest }),
    { code: "STALE_PREVIEW" });
  assert.equal(writer.pending, null);
  assert.equal(sent.length, 0);
  await writer.close();
});

test("canceling a gateway file delivery before saving its identity does not send it", async () => {
  const { client, storage, locks, json, digest, sent } = gatewayFileFixture();
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const checked = await writer.checkRequestFile(json);
  const operation = new AbortController();
  client.fingerprint = async (_input, cut) => {
    operation.abort();
    return { ...cut, request_sha256: digest };
  };
  await assert.rejects(writer.submitCheckedFile(checked, { signal: operation.signal, latest: () => status }), { name: "AbortError" });
  assert.equal(writer.pending, null);
  assert.equal(sent.length, 0);
  await writer.close();
});

test("prepared gateway files cannot carry a checked proof past a same-run reconnect", async () => {
  const { client, storage, locks, json, sent } = gatewayFileFixture();
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const proof = await writer.checkRequestFile(json);
  await writer.reconnect({ ...client }, status);
  await assert.rejects(writer.submitCheckedFile(proof), { code: "REQUEST_FILE_CHECK_REQUIRED" });
  assert.equal(writer.pending, null);
  assert.equal(sent.length, 0);
  await writer.close();
});

test("a portable gateway receipt contains the same committed delivery before and after acknowledgment", async () => {
  const { client, storage, locks, json, sent } = gatewayFileFixture();
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const post = await writer.checkRequestFile(json);
  await assert.rejects(writer.submitCheckedFile(post), { code: "OUTCOME_UNKNOWN" });
  await writer.inspect();
  const delivered = writer.pending;
  const file = await writer.prepareReceiptFile();
  assert.deepEqual(file, {
    format_version: "1", instance_id: status.instance_id, authority_epoch: null, gateway_producer_id: gateway.producer_id,
    ...delivered, engine_sequence: "1",
    receipt: { commit: "7", operation_count: "1", changed_key_count: "1" },
  });
  assert.equal(JSON.stringify(file).includes(sentinel), false);
  assert.equal(writer.delivery.state, "engine_committed");
  await writer.acknowledge();
  assert.deepEqual(await writer.prepareReceiptFile(), file);
  assert.equal(writer.delivery.state, "acknowledged");
  assert.equal(sent.length, 1);
  await writer.close();
});

test("a delivery can commit between the slot read and the exact receipt lookup", async () => {
  const { client, storage, locks, json } = gatewayFileFixture();
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const checked = await writer.checkRequestFile(json);
  await assert.rejects(writer.submitCheckedFile(checked), { code: "OUTCOME_UNKNOWN" });
  const getSlot = client.gatewayClient;
  client.gatewayClient = async (...args) => ({ ...await getSlot(...args), published_commit: "7" });
  const lookup = client.gatewaySubmission;
  client.gatewaySubmission = async (...args) => {
    const delivery = await lookup(...args);
    return { ...delivery, receipt: { ...delivery.receipt, commit: "8" } };
  };
  const portable = await writer.prepareReceiptFile();
  assert.equal(portable.receipt.commit, "8");
  assert.equal(Object.hasOwn(portable, "published_commit"), false);
  await writer.close();
});

test("an unresolved or unaccepted gateway delivery cannot produce a committed receipt file", async () => {
  const { client, storage, locks } = fixture(true);
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  await assert.rejects(writer.prepareReceiptFile(), { code: "GATEWAY_RECEIPT_UNAVAILABLE" });
  await assert.rejects(writer.submit([change], "7"), { code: "OUTCOME_UNKNOWN" });
  await assert.rejects(writer.prepareReceiptFile(), { code: "GATEWAY_RECEIPT_UNAVAILABLE" });
  assert.equal(writer.delivery.state, "not_found_at_read");
  assert.ok(writer.pending);
  await writer.close();
});

test("guarded reconnect and inspection keep the original browser evidence", async () => {
  const { client, storage, locks, entries } = fixture(true);
  const original = await GatewayWriter.open(client, status, storage, locks, "new");
  await assert.rejects(original.submit([change], "7"), { code: "OUTCOME_UNKNOWN" });
  const captured = [...entries];
  const restored = { ...status, published_commit: "5", lifecycle: "reconciliation_required",
    delivery_gateway: { ...gateway, health: "reconciliation_required" } };
  const fail = () => assert.fail("guarded inspection entered the writer");
  const noWriter = new Proxy({}, { get: () => fail });
  await assert.rejects(original.reconnect(noWriter, restored), { code: "RESTORE_RECONCILIATION_REQUIRED" });
  assert.equal(original.ready, false);
  await original.close();
  await assert.rejects(
    GatewayWriter.open(noWriter, restored, storage, locks, { slot: "1", generation: "1" }),
    { code: "RESTORE_RECONCILIATION_REQUIRED" },
  );
  assert.deepEqual([...entries], captured);
});

test("a released workspace opens a separate browser outbox and keeps the previous intent", async () => {
  const { client, storage, locks, entries } = fixture(true);
  const original = await GatewayWriter.open(client, status, storage, locks, "new");
  await assert.rejects(original.submit([change], "7"), { code: "OUTCOME_UNKNOWN" });
  const [previous] = entries;
  const released = { ...status, authority_epoch: "462cc7a1-60e7-403e-a641-77acf61ea615" };
  await assert.rejects(original.reconnect(client, released), { code: "GATEWAY_HISTORY_CHANGED" });
  await original.close();
  const successor = {
    async status() { return released; },
    async gatewayClients() { return []; },
    async gatewayClient() {
      return { ...released, slot: "1", generation: "1", label: "After restore", high_water: "0", latest: null };
    },
    async registerGatewayClient() { return this.gatewayClient(); },
  };
  assert.equal(await GatewayWriter.open(successor, released, storage, locks), null);
  const writer = await GatewayWriter.open(successor, released, storage, locks, "new");
  assert.equal(writer.pending, null);
  assert.equal(writer.nextSequence, "1");
  assert.equal(entries.size, 2);
  assert.equal(entries.get(previous[0]), previous[1]);
  await writer.close();
});

test("reviewed reapplication checks the exact digest before creating a fresh browser submission", async () => {
  const { client, storage, locks, entries } = fixture(false);
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const candidate = {
    review: 2, submission_id: "462cc7a1-60e7-403e-a641-77acf61ea615",
    new_request_sha256: "a".repeat(64), submitted: false,
  };
  const before = [...entries];
  await assert.rejects(writer.submit([change], "7", candidate), { code: "REAPPLICATION_MISMATCH" });
  assert.deepEqual([...entries], before);
  client.gatewayReviewInventory = async () => ({ ...status, reapplications: [{ ...candidate, new_request_sha256: "c".repeat(64) }] });
  client.submitGateway = async () => assert.fail("reviewed request entered ordinary submission");
  client.reapplyGateway = async (review, key, expected, batch) => {
    assert.equal(review, 2);
    assert.notEqual(key.submission_id, candidate.submission_id);
    assert.equal(key.sequence, "1");
    assert.equal(expected, "7");
    assert.deepEqual(batch, [change]);
    assert.ok([...entries.values()].some((value) => value.includes(key.submission_id)));
    return { ...key, state: "accepted", engine_sequence: null, receipt: null };
  };
  await writer.submit([change], "7", { ...candidate, new_request_sha256: "c".repeat(64) });
  assert.equal(writer.delivery.state, "accepted");
  await writer.close();
});

test("an oversized reapplication is refused before saving a pending identity", async () => {
  const { client, storage, locks, entries } = fixture(false);
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const review = {
    review: 1, submission_id: "462cc7a1-60e7-403e-a641-77acf61ea615",
    new_request_sha256: "c".repeat(64), submitted: false,
  };
  const rows = Array.from({ length: 70 }, (_, index) => ({
    op: "insert", table_id: change.table_id, row: [
      { type: "int64", value: String(index) }, { type: "text", value: "a".repeat(14_800) },
    ],
  }));
  const envelope = { producer_id: gateway.producer_id, sequence: "1", expected_commit: "7", mutations: rows };
  const missing = 1_048_550 - Buffer.byteLength(JSON.stringify(envelope));
  for (const [index, mutation] of rows.entries()) {
    mutation.row[1].value += "a".repeat(Math.floor(missing / rows.length) + Number(index < missing % rows.length));
  }
  assert.equal(Buffer.byteLength(JSON.stringify(envelope)), 1_048_550);
  assert.ok(rows.every((mutation) => mutation.row[1].value.length <= 16_384));
  client.gatewayReviewInventory = async () => ({ ...status, reapplications: [review] });
  client.reapplyGateway = async () => { throw new ApiFailure("BODY_LIMIT"); };
  const before = [...entries];
  await assert.rejects(writer.submit(rows, "7", review), { code: "BODY_LIMIT" });
  assert.equal(writer.pending, null);
  assert.deepEqual([...entries], before);
  await writer.close();
});

test("a review consumed by another client is refused before creating a browser submission", async () => {
  const { client, storage, locks, entries } = fixture(false);
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const review = {
    review: 1, submission_id: "462cc7a1-60e7-403e-a641-77acf61ea615",
    new_request_sha256: "c".repeat(64), submitted: false,
  };
  let attempts = 0;
  client.reapplyGateway = async () => { attempts++; throw new ApiFailure("REAPPLICATION_CONFLICT"); };
  const before = [...entries];
  for (const available of [[], [{ ...review, submitted: true }], [{ ...review, submission_id: gateway.producer_id }]]) {
    client.gatewayReviewInventory = async () => ({ ...status, reapplications: available });
    await assert.rejects(writer.submit([change], "7", review), { code: "REAPPLICATION_UNAVAILABLE" });
    assert.equal(writer.pending, null);
    assert.deepEqual([...entries], before);
  }
  assert.equal(attempts, 0);
  await writer.close();
});

test("a newer observed review cut invalidates an exact commit guard before saving pending", async () => {
  const { client, storage, locks, entries } = fixture(false);
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const review = {
    review: 1, submission_id: "462cc7a1-60e7-403e-a641-77acf61ea615",
    new_request_sha256: "c".repeat(64), submitted: false,
  };
  client.gatewayReviewInventory = async () => ({ ...status, published_commit: "8", reapplications: [review] });
  client.reapplyGateway = async () => assert.fail("a stale reviewed batch was submitted");
  const before = [...entries];
  await assert.rejects(writer.submit([change], "7", review), { code: "STALE_PREVIEW" });
  assert.equal(writer.pending, null);
  assert.deepEqual([...entries], before);
  await writer.close();
});

test("absence keeps an unresolved identity until a durable fence and inventory reconnects a lost local record", async () => {
  const { client, storage, locks, entries, created } = fixture(true);
  const first = await GatewayWriter.open(client, status, storage, locks, "new");
  await assert.rejects(first.submit([change], "7"), { code: "OUTCOME_UNKNOWN" });
  await first.inspect();
  assert.equal(first.delivery.state, "not_found_at_read");
  await assert.rejects(first.submit([change], "7"), { code: "WRITER_NOT_READY" });
  await first.resolveOrFence();
  assert.equal(first.delivery.state, "not_accepted_fenced");
  assert.equal(first.nextSequence, "2");
  await first.close();
  entries.clear();
  assert.equal(await GatewayWriter.open(client, status, storage, locks), null);
  const recovered = await GatewayWriter.open(client, status, storage, locks, { slot: "1" });
  assert.equal(recovered.nextSequence, "2");
  assert.equal(recovered.ready, false);
  assert.equal(created(), 1);
  await recovered.close();
});

test("a definitive registration limit leaves existing inventory available for reconnection", async () => {
  const { client, storage, locks, entries } = fixture(false);
  let calls = 0;
  client.registerGatewayClient = async () => { calls++; throw new ApiFailure("CLIENT_LIMIT", undefined, 503); };
  await assert.rejects(GatewayWriter.open(client, status, storage, locks, "new"), { code: "CLIENT_LIMIT" });
  assert.equal(entries.size, 0);
  const existing = await GatewayWriter.open(client, status, storage, locks, { slot: "1" });
  assert.equal(existing.client.slot, "1");
  assert.equal(calls, 1);
  await existing.close();
});

test("a lost registration response retries the same saved operation", async () => {
  const { client, storage, locks, created } = fixture(false);
  const register = client.registerGatewayClient.bind(client);
  let registration;
  client.registerGatewayClient = async (operation, ...rest) => {
    if (!registration) {
      registration = operation;
      await register(operation, ...rest);
      throw new ApiFailure("UNAVAILABLE");
    }
    assert.equal(operation, registration);
    return client.gatewayClient("1");
  };
  await assert.rejects(GatewayWriter.open(client, status, storage, locks, "new"), { code: "UNAVAILABLE" });
  const resumed = await GatewayWriter.open(client, status, storage, locks);
  assert.equal(created(), 1);
  assert.equal(resumed.client.slot, "1");
  await resumed.close();
});

test("a retired client explicitly reuses its slot and retries an ambiguous activation with the saved identity", async () => {
  const { client, storage, locks, entries } = fixture(true);
  const old = await GatewayWriter.open(client, status, storage, locks, "new");
  await assert.rejects(old.submit([change], "7"), { code: "OUTCOME_UNKNOWN" });
  const pending = old.pending;
  await old.close();
  let retired = false;
  let activation;
  const next = { ...status, slot: "1", generation: "2", label: "Browser", high_water: "0", latest: null };
  const original = client.gatewayClient;
  client.gatewayClient = async (slot) => activation ? next : original(slot);
  client.gatewaySlots = async () => [{ ...await original("1"), active: !retired, retirement_operation_id: retired ? crypto.randomUUID() : null }];
  client.activateGatewayClient = async (slot, generation, operation) => {
    assert.equal(slot, "1");
    assert.equal(generation, "2");
    assert.ok([...entries.values()].some((value) => value.includes(operation) && !value.includes(pending.submission_id)));
    if (!activation) {
      activation = operation;
      throw new ApiFailure("OUTCOME_UNKNOWN");
    }
    assert.equal(operation, activation);
    return next;
  };
  const reuse = { reuse: { slot: "1", generation: "1" } };
  await assert.rejects(GatewayWriter.open(client, status, storage, locks, reuse), { code: "GATEWAY_HISTORY_CHANGED" });
  assert.ok([...entries.values()].some((value) => value.includes(pending.submission_id)));
  retired = true;
  await assert.rejects(GatewayWriter.open(client, status, storage, locks, reuse), { code: "OUTCOME_UNKNOWN" });
  const resumed = await GatewayWriter.open(client, status, storage, locks);
  assert.equal(resumed.ready, true);
  assert.equal(resumed.client.generation, "2");
  assert.equal(resumed.nextSequence, "1");
  await resumed.close();
});

test("a completed activation retired elsewhere permits deliberate reuse again", async () => {
  const { client, storage, locks } = fixture(false);
  let generation = "1";
  const vacant = () => ({ ...status, slot: "1", generation, label: "Browser", high_water: "0", latest: null,
    active: false, retirement_operation_id: crypto.randomUUID() });
  client.gatewaySlots = async () => [vacant()];
  client.gatewayClient = async () => ({ ...vacant(), active: true, retirement_operation_id: null });
  client.activateGatewayClient = async (_slot, target) => {
    if (target === "2") {
      generation = "2";
      throw new ApiFailure("CLIENT_SLOT_VACANT", undefined, 409);
    }
    generation = target;
    return client.gatewayClient();
  };
  await assert.rejects(GatewayWriter.open(client, status, storage, locks, { reuse: { slot: "1", generation: "1" } }),
    { code: "CLIENT_SLOT_VACANT" });
  const writer = await GatewayWriter.open(client, status, storage, locks, { reuse: { slot: "1", generation: "2" } });
  assert.equal(writer.client.generation, "3");
  assert.equal(writer.ready, true);
  await writer.close();
});

test("an unresolved activation cannot run when a different slot is selected", async () => {
  const { client, storage, locks } = fixture(false);
  const state = (slot, generation) => ({ ...status, slot, generation, label: "Browser", high_water: "0", latest: null,
    active: false, retirement_operation_id: crypto.randomUUID() });
  client.gatewaySlots = async () => [state("1", "1"), state("2", "1")];
  let sent = 0;
  client.activateGatewayClient = async (slot, generation) => {
    assert.equal(slot, "1");
    if (++sent === 1) throw new ApiFailure("OUTCOME_UNKNOWN");
    return state(slot, generation);
  };
  client.gatewayClient = async () => state("1", "2");
  await assert.rejects(GatewayWriter.open(client, status, storage, locks, { reuse: { slot: "1", generation: "1" } }),
    { code: "OUTCOME_UNKNOWN" });
  await assert.rejects(GatewayWriter.open(client, status, storage, locks, { reuse: { slot: "2", generation: "1" } }),
    { code: "GATEWAY_RECOVERY_REQUIRED" });
  assert.equal(sent, 1);
  const recovered = await GatewayWriter.open(client, status, storage, locks);
  assert.equal(recovered.client.slot, "1");
  assert.equal(recovered.ready, true);
  await recovered.close();
});

test("deliberate inspection recovers a competing activation's unacknowledged receipt", async () => {
  const { client, storage, locks } = fixture(false);
  const pending = { slot: "1", generation: "2", sequence: "1", submission_id: crypto.randomUUID(), sha256: "c".repeat(64),
    state: "engine_committed", engine_sequence: "1", receipt: { outcome: "committed", commit: "7", operation_count: "1", changed_key_count: "1" } };
  const active = { ...status, slot: "1", generation: "2", label: "Browser", high_water: "1", latest: pending, active: true, retirement_operation_id: null };
  let activated = false;
  client.gatewaySlots = async () => [activated ? active : { ...active, generation: "1", high_water: "0", latest: null,
    active: false, retirement_operation_id: crypto.randomUUID() }];
  client.activateGatewayClient = async () => {
    activated = true;
    throw new ApiFailure("CLIENT_SLOT_OCCUPIED", undefined, 409);
  };
  client.gatewayClient = async () => active;
  client.gatewaySubmission = async (action) => action === "acknowledgements" ? { ...pending, state: "acknowledged" } : pending;
  await assert.rejects(GatewayWriter.open(client, status, storage, locks, { reuse: { slot: "1", generation: "1" } }),
    { code: "CLIENT_SLOT_OCCUPIED" });
  const inspected = await GatewayWriter.open(client, status, storage, locks, { slot: "1", generation: "2" });
  assert.equal(inspected.recoveryOnly, true);
  assert.equal(inspected.delivery.state, "engine_committed");
  await inspected.acknowledge();
  assert.equal(inspected.confirmedSequence, "1");
  assert.equal(inspected.ready, false);
  await inspected.close();
});

test("an ambiguous legacy registration that was retired permits deliberate reuse", async () => {
  const { client, storage, locks } = fixture(false);
  const retired = { ...status, slot: "1", generation: "1", label: "Browser", high_water: "0", latest: null,
    active: false, retirement_operation_id: crypto.randomUUID() };
  let oldOperation;
  client.registerGatewayClient = async (operation) => {
    if (!oldOperation) { oldOperation = operation; throw new ApiFailure("OUTCOME_UNKNOWN"); }
    assert.equal(operation, oldOperation);
    throw new ApiFailure("CLIENT_SLOT_VACANT", undefined, 409);
  };
  await assert.rejects(GatewayWriter.open(client, status, storage, locks, "new"), { code: "OUTCOME_UNKNOWN" });
  await assert.rejects(GatewayWriter.open(client, status, storage, locks), { code: "CLIENT_SLOT_VACANT" });
  client.gatewaySlots = async () => [retired];
  client.activateGatewayClient = async (_slot, generation) => ({ ...retired, generation, active: true, retirement_operation_id: null });
  client.gatewayClient = async () => ({ ...retired, generation: "2", active: true, retirement_operation_id: null });
  const resumed = await GatewayWriter.open(client, status, storage, locks, { reuse: { slot: "1", generation: "1" } });
  assert.equal(resumed.ready, true);
  assert.equal(resumed.client.generation, "2");
  await resumed.close();
});

test("aborting a stale open releases the writer lock without overwriting a newer session", async () => {
  const { client, storage, locks, created } = fixture(false);
  const register = client.registerGatewayClient.bind(client);
  let registration;
  let reached;
  const started = new Promise((resolve) => { reached = resolve; });
  let releaseResponse;
  const delayed = new Promise((resolve) => { releaseResponse = resolve; });
  client.registerGatewayClient = async (operation, ...rest) => {
    if (!registration) {
      registration = operation;
      await register(operation, ...rest);
      reached();
      await delayed;
    }
    assert.equal(operation, registration);
    return client.gatewayClient("1");
  };
  const controller = new AbortController();
  const rejected = assert.rejects(GatewayWriter.open(client, status, storage, locks, "new", controller.signal), { name: "AbortError" });
  await started;
  controller.abort();
  await new Promise((done) => setImmediate(done));
  const resumed = await GatewayWriter.open(client, status, storage, locks);
  releaseResponse();
  await rejected;
  assert.equal(resumed.ready, true);
  assert.equal(created(), 1);
  await resumed.close();
});

test("catalog writes require the same writable metadata even at an unchanged cut", async () => {
  const { client, storage, locks, entries } = fixture(false);
  const writer = await GatewayWriter.open(client, status, storage, locks, "new");
  const save = storage.setItem;
  storage.setItem = () => { throw new Error("quota"); };
  await assert.rejects(writer.authorizeCatalogWrite(), { code: "WRITER_STORAGE_UNAVAILABLE" });
  assert.equal(writer.ready, false);
  storage.setItem = save;
  await writer.inspect();
  assert.equal(writer.ready, true);
  entries.clear();
  await assert.rejects(writer.authorizeCatalogWrite(), { code: "WRITER_METADATA_INVALID" });
  assert.equal(entries.size, 0);
  await writer.close();
});
