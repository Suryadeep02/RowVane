import assert from "node:assert/strict";
import test from "node:test";
import { ApiFailure, LocalClient } from "../src/client.ts";

const token = "a".repeat(64);
const cut = { instance_id: "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74", run_id: "30be0679-429d-4008-871f-a04271274c28", published_commit: "7" };
const operation = "2d6f549d-f544-43bb-85a3-0cafbf928bb8";
const key = { slot: "1", generation: "1", sequence: "1", submission_id: "b549dd7f-1abb-4afd-87ba-6fa6d1a9fc90", sha256: "b".repeat(64) };
const accepted = { ...key, state: "accepted", engine_sequence: null, receipt: null };
const committed = { ...key, state: "engine_committed", engine_sequence: "1",
  receipt: { outcome: "committed", commit: "7", operation_count: "1", changed_key_count: "1" } };
const client = { slot: "1", generation: "1", label: "Browser", high_water: "1", latest: committed };

test("gateway routing keeps accepted, not-at-read, committed and acknowledged outcomes distinct", async () => {
  const { slot, ...identity } = key;
  const local = new LocalClient(token, async (path, init) => {
    assert.equal(init.headers.Authorization, "Bearer " + token);
    switch (path) {
      case "/api/v1/clients":
        assert.deepEqual(JSON.parse(init.body), { operation_id: operation, label: "Browser" });
        return Response.json({ ...cut, ...client });
      case "/api/v1/clients/1":
        assert.equal(init.method, "GET");
        return Response.json({ ...cut, ...client });
      case "/api/v1/clients/1/submissions":
        assert.deepEqual(JSON.parse(init.body), { ...identity, expected_commit: "6", mutations: [] });
        return Response.json({ ...cut, ...accepted });
      case "/api/v1/clients/1/lookup":
        assert.deepEqual(JSON.parse(init.body), identity);
        return Response.json({ ...cut, ...key, state: "not_found_at_read" });
      case "/api/v1/clients/1/resolve-or-fence":
        assert.deepEqual(JSON.parse(init.body), identity);
        return Response.json({ ...cut, ...committed });
      case "/api/v1/clients/1/acknowledgements":
        assert.deepEqual(JSON.parse(init.body), identity);
        return Response.json({ ...cut, ...committed, state: "acknowledged" });
      default: assert.fail(path);
    }
  });
  assert.equal((await local.registerGatewayClient(operation, "Browser", cut)).latest.state, "engine_committed");
  assert.equal((await local.gatewayClient(slot, cut)).high_water, "1");
  assert.equal((await local.submitGateway(key, "6", [], cut)).state, "accepted");
  assert.equal((await local.gatewaySubmission("lookup", key, cut)).state, "not_found_at_read");
  assert.equal((await local.gatewaySubmission("resolve-or-fence", key, cut)).receipt.commit, "7");
  assert.equal((await local.gatewaySubmission("acknowledgements", key, cut)).state, "acknowledged");
});

test("gateway responses reject changed identities, regressed commits and impossible receipts", async () => {
  for (const changed of [
    { generation: "2" }, { sha256: "c".repeat(64) }, { published_commit: "6" }, { engine_sequence: "0" },
    { receipt: null }, { receipt: { ...committed.receipt, commit: "8" } },
    { state: "accepted" }, { state: "engine_rejected" },
  ]) {
    const bad = new LocalClient(token, async () => Response.json({ ...cut, ...committed, ...changed }));
    await assert.rejects(bad.gatewaySubmission("lookup", key, cut), (error) => error instanceof ApiFailure && error.code === "PROTOCOL_ERROR");
  }
  const badInventory = new LocalClient(token, async () => Response.json({ ...cut, clients: [client, client] }));
  await assert.rejects(badInventory.gatewayClients(cut), { code: "PROTOCOL_ERROR" });
});

test("review inspection binds the archived and replacement identities to the released authority", async () => {
  const epoch = "9fafe5fe-5532-4e89-8a72-6cfad012644f";
  const session = { ...cut, authority_epoch: epoch };
  const review = { review: 2, submission_id: operation, new_request_sha256: key.sha256, submitted: true };
  const document = { ...session, review: 2, submission_id: operation, new_request_sha256: key.sha256,
    state: "delivery_retained", replacement: key, delivery: committed };
  const fetch = (response) => new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/workspace/reapplications/2");
    assert.equal(init.method, "GET");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    return Response.json(response);
  });
  assert.deepEqual(await fetch(document).inspectGatewayReapplication(review, session), document);
  const superseded = { ...document, state: "superseded", delivery: null };
  assert.deepEqual(await fetch(superseded).inspectGatewayReapplication(review, session), superseded);
  const waiting = { ...document, state: "not_submitted", replacement: null, delivery: null };
  assert.deepEqual(await fetch(waiting).inspectGatewayReapplication({ ...review, submitted: false }, session), waiting);
  await assert.rejects(fetch(waiting).inspectGatewayReapplication(review, session), { code: "PROTOCOL_ERROR" });
  for (const bad of [
    { authority_epoch: operation }, { review: 1 }, { submission_id: key.submission_id },
    { new_request_sha256: "c".repeat(64) }, { published_commit: "6" },
    { replacement: { ...key, submission_id: operation } },
    { delivery: { ...committed, sequence: "2" } },
    { delivery: { ...accepted, state: "not_accepted_fenced" } },
    { state: "superseded" }, { state: "delivery_retained", delivery: null },
  ]) {
    await assert.rejects(fetch({ ...document, ...bad }).inspectGatewayReapplication(review, session), { code: "PROTOCOL_ERROR" });
  }
});
