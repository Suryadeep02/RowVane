import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";

const token = "c".repeat(64);
const cut = { instance_id: "83df1ce6-b35f-4052-905b-37f9529f5825",
  run_id: "83df1ce6-b35f-4052-905b-37f9529f5826", published_commit: "9007199254740995" };
const table = "83df1ce6-b35f-4052-905b-37f9529f5827";
const request = { producer_id: "83df1ce6-b35f-4052-905b-37f9529f5828", sequence: "1",
  expected_commit: cut.published_commit, schema_versions: { [table]: "2" }, mutations: [
    { op: "delete", table_id: table, key: { type: "int64", value: "9007199254740993" } },
  ] };
const preview = { ...cut, producer_id: request.producer_id, sequence: "1", request_sha256: "a".repeat(64),
  state: "would_commit", operation_count: "1", changed_key_count: "1", receipt_commit: null };

test("the console checks exact typed app batches at one authenticated cut", async () => {
  const client = new LocalClient(token, async (path, options) => {
    assert.equal(path, "/api/v1/transactions/check");
    assert.equal(options.method, "POST");
    assert.equal(options.headers.Authorization, "Bearer " + token);
    assert.deepEqual(JSON.parse(options.body), { expected: cut, request });
    return Response.json(preview);
  });
  assert.deepEqual(await client.checkTransaction(request, cut), preview);
});

test("direct transaction checks refuse contradictory results and preserve an exact retained receipt", async () => {
  const observe = (document) => new LocalClient(token, async () => Response.json(document));
  const retry = { ...preview, state: "already_committed", receipt_commit: "6" };
  assert.deepEqual(await observe(retry).checkTransaction({ ...request, expected_commit: "5" }, cut), retry);
  await assert.rejects(observe(retry).checkTransaction(request, cut), { code: "PROTOCOL_ERROR" });
  for (const changed of [
    { published_commit: "9007199254740996" }, { run_id: table }, { instance_id: table },
    { producer_id: table }, { sequence: "2" }, { request_sha256: "bad" },
    { operation_count: "2" }, { changed_key_count: "2" }, { receipt_commit: "6" },
    { state: "already_committed" }, { state: "already_committed", receipt_commit: "0" },
  ]) {
    await assert.rejects(observe({ ...preview, ...changed }).checkTransaction(request, cut), { code: "PROTOCOL_ERROR" });
  }
});

test("report impact is scoped to the selected generation and the exact proposed transaction", async () => {
  const selected = { view_id: "83df1ce6-b35f-4052-905b-37f9529f5829", generation: "2" };
  const impact = { ...selected, changed_distinct_rows: "2", added_multiplicity: "9007199254740993", removed_multiplicity: "1" };
  const client = new LocalClient(token, async (path, options) => {
    assert.equal(path, "/api/v1/transactions/check");
    assert.deepEqual(JSON.parse(options.body), { expected: cut, request, report_impact: selected });
    return Response.json({ ...preview, report_impact: impact });
  });
  assert.deepEqual(await client.checkTransaction(request, cut, undefined, selected), { ...preview, report_impact: impact });

  const observe = (document) => new LocalClient(token, async () => Response.json(document));
  const replay = { ...preview, state: "already_committed", receipt_commit: "6" };
  const original = { ...request, expected_commit: "5" };
  assert.deepEqual(await observe(replay).checkTransaction(original, cut, undefined, selected), replay);
  await assert.rejects(observe({ ...replay, report_impact: impact }).checkTransaction(original, cut, undefined, selected), { code: "PROTOCOL_ERROR" });
  await assert.rejects(observe({ ...preview, report_impact: impact }).checkTransaction(request, cut), { code: "PROTOCOL_ERROR" });
  await assert.rejects(observe(preview).checkTransaction(request, cut, undefined, selected), { code: "PROTOCOL_ERROR" });
  await assert.rejects(observe(preview).checkTransaction(request, cut, undefined, { ...selected, generation: "0" }), { code: "PROTOCOL_ERROR" });

  for (const changed of [
    { view_id: table }, { generation: "3" }, { added_multiplicity: "01" },
    { added_multiplicity: (1n << 128n).toString() }, { removed_multiplicity: 1 },
    { changed_distinct_rows: "0" }, { changed_distinct_rows: "3", added_multiplicity: "1" },
    { column_values: ["unexpected data"] },
  ]) {
    await assert.rejects(observe({ ...preview, report_impact: { ...impact, ...changed } })
      .checkTransaction(request, cut, undefined, selected), { code: "PROTOCOL_ERROR" });
  }
  const none = { ...selected, changed_distinct_rows: "0", added_multiplicity: "0", removed_multiplicity: "0" };
  assert.equal((await observe({ ...preview, report_impact: none }).checkTransaction(request, cut, undefined, selected))
    .report_impact.changed_distinct_rows, "0");
});

test("transaction checks and fingerprints refuse oversized streamed metadata", async () => {
  const reply = { ...preview, request_encoding: "1", payload: "x".repeat(256 * 1_024) };
  const response = () => new Response(new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(JSON.stringify(reply)));
      controller.close();
    },
  }));
  const client = new LocalClient(token, async () => response());
  await assert.rejects(client.checkTransaction(request, cut), { code: "PROTOCOL_ERROR" });
  await assert.rejects(client.fingerprint(request, cut), { code: "PROTOCOL_ERROR" });
});
