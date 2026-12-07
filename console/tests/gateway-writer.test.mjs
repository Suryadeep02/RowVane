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
  const storage = { getItem: (key) => entries.get(key) ?? null, setItem: (key, value) => entries.set(key, value) };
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
  assert.equal(created(), 1);
  await recovered.close();
});
