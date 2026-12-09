import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";

const token = "b".repeat(64);
const id = (value) => "68a682b5-655f-4c45-bc4e-" + String(value).padStart(12, "0");
const cut = { instance_id: id(1), run_id: id(2), published_commit: "12" };
const migration = {
  operation_id: id(3), table_id: id(4), expected_schema_version: "2",
  column: { column_id: id(5), name: "Audit note", type: "text", nullable: false },
  default: { type: "text", value: "private default" },
};
const report = { view_id: id(6), name: "Joined inventory", generation: "2" };
const preview = {
  ...cut, operation_id: migration.operation_id, table_id: migration.table_id,
  proposed_schema_version: "3", state: "would_commit", row_count: "2", views: [report],
  receipt_commit: null, work_units: "19", staged_bytes_estimate: "4096",
};
const reply = (value) => Response.json({ request_id: "3", ...value });

test("checking a column addition sends the exact typed operation without requesting a write", async () => {
  const signal = new AbortController().signal;
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/catalog/migrations/check");
    assert.equal(init.method, "POST");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.equal(init.signal, signal);
    assert.deepEqual(JSON.parse(init.body), { expected: cut, request: migration });
    return reply(preview);
  });
  assert.deepEqual(await client.checkColumnAddition(migration, { ...cut, api_major: 1 }, signal), preview);

  const retained = {
    ...preview, state: "already_committed", receipt_commit: "10", work_units: null, staged_bytes_estimate: null,
  };
  assert.deepEqual(await new LocalClient(token, async () => reply(retained)).checkColumnAddition(migration, cut), retained);
});

test("checking a column addition rejects another cut, request, schema or inconsistent receipt", async () => {
  for (const invalid of [
    { ...preview, run_id: id(77) },
    { ...preview, published_commit: "13" },
    { ...preview, operation_id: id(77) },
    { ...preview, proposed_schema_version: "4" },
    { ...preview, row_count: 2 },
    { ...preview, views: [report, report] },
    { ...preview, views: [{ ...report, generation: "13" }] },
    { ...preview, receipt_commit: "10" },
    { ...preview, state: "already_committed", receipt_commit: "10" },
    { ...preview, state: "already_committed", receipt_commit: "13", work_units: null, staged_bytes_estimate: null },
    { ...preview, work_units: "250001" },
    { ...preview, staged_bytes_estimate: "16777217" },
  ]) {
    const client = new LocalClient(token, async () => reply(invalid));
    await assert.rejects(client.checkColumnAddition(migration, cut), { code: "PROTOCOL_ERROR" });
  }
});
