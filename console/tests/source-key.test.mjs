import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";

const id = (end) => "f21662ad-2d05-40b5-8cb8-" + String(end).padStart(12, "0");
const token = "b".repeat(64);
const cut = { instance_id: id(1), run_id: id(2), published_commit: "9007199254741001" };
const source = {
  source_id: id(3), table_id: id(4), epoch: "1", schema_version: "2", mode: "versioned",
  retention: "window_only", partitions: [{ partition: 0, high_water: "2", partition_ended: false, control_sequence: "1" }],
};
const key = { type: "text", value: "first\r\nsecond" };
const base = {
  ...cut, source_id: source.source_id, table_id: source.table_id, epoch: "1", schema_version: "2",
  key_type: "text", state: "retired", revision: "9007199254740993", revision_schema_version: "1",
  retirement: { commit: "9007199254741000", partition: 0, control_sequence: "1" },
};

test("source inspection posts an exact key and checked cut without placing the key in a URL", async () => {
  const signal = new AbortController().signal;
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, `/api/v1/sources/${source.source_id}/keys/inspect`);
    assert.equal(init.method, "POST");
    assert.equal(init.headers.Authorization, `Bearer ${token}`);
    assert.equal(init.headers["X-RowVane-Write-Epoch"], undefined);
    assert.equal(init.cache, "no-store");
    assert.equal(init.signal, signal);
    assert.deepEqual(JSON.parse(init.body), { expected: cut, key });
    return Response.json({ ...base, request_id: "17" });
  });
  assert.deepEqual(await client.inspectSourceKey(source, key, { ...cut, capabilities: [] }, signal), base);
});

test("source key markers validate exact revision, schema, and retained window proof", async () => {
  for (const value of [
    { ...base, instance_id: id(9) },
    { ...base, run_id: id(9) },
    { ...base, published_commit: "9007199254741002" },
    { ...base, published_commit: "9007199254741000" },
    { ...base, source_id: id(9) },
    { ...base, table_id: id(9) },
    { ...base, epoch: "2" },
    { ...base, schema_version: "1" },
    { ...base, key_type: "int64" },
    { ...base, state: "missing" },
    { ...base, state: "unseen" },
    { ...base, state: "deleted" },
    { ...base, revision: null },
    { ...base, revision: "-1" },
    { ...base, revision: 9007199254740992 },
    { ...base, revision_schema_version: "3" },
    { ...base, retirement: null },
    { ...base, retirement: { ...base.retirement, commit: "9007199254741002" } },
    { ...base, retirement: { ...base.retirement, commit: "0" } },
    { ...base, retirement: { ...base.retirement, partition: 1 } },
    { ...base, retirement: { ...base.retirement, control_sequence: "0" } },
  ]) {
    const client = new LocalClient(token, async () => Response.json(value));
    await assert.rejects(client.inspectSourceKey(source, key, cut), { code: "PROTOCOL_ERROR" });
  }
  for (const valid of [
    base,
    { ...base, state: "unseen", revision: null, revision_schema_version: null, retirement: null },
    { ...base, state: "deleted", retirement: null },
    { ...base, state: "deleted", revision: "0", retirement: null },
    { ...base, state: "live", retirement: null, schema_version: "3" },
  ]) {
    const client = new LocalClient(token, async () => Response.json(valid));
    assert.deepEqual(await client.inspectSourceKey(source, key, cut), valid);
  }
});

test("source key requests reject malformed inputs and keep typed refusals", async () => {
  const noNetwork = new LocalClient(token, async () => assert.fail("unexpected source request"));
  await assert.rejects(noNetwork.inspectSourceKey({ ...source, mode: "arrival_order" }, key, cut),
    { code: "SOURCE_REVISIONS_UNAVAILABLE" });
  for (const invalid of [
    { type: "int64", value: "03" }, { type: "int64", value: "9223372036854775808" },
    { type: "text", value: null }, { type: "text", value: "\u{10000}".repeat(4097) },
  ]) {
    await assert.rejects(noNetwork.inspectSourceKey(source, invalid, cut), { code: "SOURCE_KEY_TYPE" });
  }
  const stale = new LocalClient(token, async () =>
    Response.json({ error: { code: "SOURCE_KEY_CUT_CHANGED" } }, { status: 409 }));
  await assert.rejects(stale.inspectSourceKey(source, key, cut), { code: "SOURCE_KEY_CUT_CHANGED", serverStatus: 409 });
});
