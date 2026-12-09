import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";

const cut = {
  instance_id: "b74b45e5-0be2-4df1-9155-32dc99d11111",
  run_id: "b74b45e5-0be2-4df1-9155-32dc99d22222",
  published_commit: "9007199254740993",
};
const token = "c".repeat(64);
const sql = "SELECT id, label FROM logs";
const columns = [
  { name: "id", data_type: "int64", nullable: false },
  { name: "label", data_type: "text", nullable: true },
];
const row = (key, text = null, weight = "1") => ({
  values: [{ type: "int64", value: key }, { type: "text", value: text }],
  multiplicity: weight,
});
const complete = {
  ...cut, columns, rows: [row("7", null, "2"), row("9007199254740993", "checked")],
  total_rows: "2", total_multiplicity: "3", truncated: false,
};

test("query preview posts the unsaved draft and exact expected cut as a local read", async () => {
  const signal = new AbortController().signal;
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/queries/preview");
    assert.equal(init.method, "POST");
    assert.equal(init.signal, signal);
    assert.equal(init.cache, "no-store");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.deepEqual(JSON.parse(init.body), { sql, expected: cut });
    return Response.json(complete);
  });
  const expected = { ...cut, capabilities: ["query_preview"] };
  assert.deepEqual(await client.previewQuery(sql, expected, signal), complete);
});

test("query preview checks typed rows, exact ordering, prefix weights and the entire cut", async () => {
  for (const invalid of [
    { ...complete, instance_id: cut.run_id },
    { ...complete, run_id: cut.instance_id },
    { ...complete, published_commit: "9007199254740994" },
    { ...complete, published_commit: "9007199254740992" },
    { ...complete, columns: [columns[0], { ...columns[1], name: "id" }] },
    { ...complete, columns: [columns[0], { ...columns[1], name: "\ud800" }] },
    { ...complete, columns: [columns[0], { ...columns[1], name: "\u{10000}".repeat(4097) }] },
    { ...complete, columns: [] },
    { ...complete, total_rows: 2 },
    { ...complete, total_multiplicity: "2" },
    { ...complete, total_multiplicity: "03" },
    { ...complete, truncated: true },
    { ...complete, rows: [row("7"), row("7")] },
    { ...complete, rows: complete.rows.toReversed() },
    { ...complete, rows: [row(null), row("8")] },
    { ...complete, rows: [row("3", null, "0"), row("8")] },
    { ...complete, rows: [row("3", "\ud800"), row("8")] },
    { ...complete, rows: [row("3"), { values: [], multiplicity: "2" }] },
    { ...complete, total_rows: "22", total_multiplicity: "22", truncated: true,
      rows: Array.from({ length: 21 }, (_, i) => row(String(i))) },
    { ...complete, rows: [], total_rows: "2", truncated: true },
  ]) {
    const client = new LocalClient(token, async () => Response.json(invalid));
    await assert.rejects(client.previewQuery(sql, cut), { code: "PROTOCOL_ERROR" });
  }
  for (const valid of [
    complete,
    { ...complete, total_rows: "0", total_multiplicity: "0", rows: [] },
    { ...complete, total_rows: "23", total_multiplicity: "24", truncated: true },
    { ...complete, total_rows: "3", total_multiplicity: "4", truncated: true },
  ]) {
    const client = new LocalClient(token, async () => Response.json(valid));
    assert.deepEqual(await client.previewQuery(sql, cut), valid);
  }
});

test("query preview surfaces refusals and bounds the wire reply before parsing", async () => {
  for (const [status, code] of [[409, "QUERY_CUT_CHANGED"], [413, "QUERY_PREVIEW_LIMIT"], [503, "QUERY_PREVIEW_BUSY"]]) {
    const client = new LocalClient(token, async () => Response.json({ error: { code } }, { status }));
    await assert.rejects(client.previewQuery(sql, cut), { code, serverStatus: status });
  }
  const over = new LocalClient(token, async () => Response.json({ ...complete, over: "x".repeat(1_048_576) }));
  await assert.rejects(over.previewQuery(sql, cut), { code: "PROTOCOL_ERROR" });
});
