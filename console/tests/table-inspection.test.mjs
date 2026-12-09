import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";

const token = "a".repeat(64);
const id = (suffix) => "11111111-1111-4111-8111-" + String(suffix).padStart(12, "0");
const cut = { instance_id: id(1), run_id: id(2), published_commit: "9007199254740993" };
const table = id(3);
const primary = id(4);
const definition = {
  name: 'Café "Orders"',
  primary_key_column_id: primary,
  columns: [
    { column_id: id(5), name: "Active", type: "bool", nullable: true },
    { column_id: primary, name: "Order", type: "int64", nullable: false },
    { column_id: id(6), name: "Price", type: "decimal(28,2)", nullable: true },
  ],
};
const cell = (type, value) => ({ type, value });
const row = (key) => [cell("bool", null), cell("int64", key), cell("decimal(28,2)", "9007199254740993.01")];
const largeKey = cell("int64", "9007199254740993");
const lookup = { kind: "lookup", key: largeKey };
const preview = { kind: "preview" };
const sample = {
  ...cut, table_id: table, schema_version: "2", definition, storage: "memory", total_rows: "23",
  rows: [row("9007199254740992"), row("9007199254740993")], truncated: true,
};

test("table inspection posts expected cut and exact lookup key without a URL value", async () => {
  const reply = { ...sample, rows: [row(largeKey.value)], truncated: false };
  const signal = new AbortController().signal;
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, `/api/v1/tables/${table}/inspect`);
    assert.equal(init.method, "POST");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.equal(init.headers["X-RowVane-Write-Epoch"], undefined);
    assert.equal(init.cache, "no-store");
    assert.equal(init.signal, signal);
    assert.deepEqual(JSON.parse(init.body), { expected: cut, query: lookup });
    return Response.json(reply);
  });
  const statusFields = { ...cut, api_major: 1, capabilities: ["table_inspection"] };
  assert.deepEqual(await client.inspectTable(table, lookup, statusFields, signal), reply);
});

test("preview accepts only bounded rows at the requested cut and in exact key order", async () => {
  const wrongWidth = [row("-1").slice(1)];
  const wrongType = [[cell("int64", "1"), ...row("-1").slice(1)]];
  const nullKey = [[cell("bool", true), cell("int64", null), cell("decimal(28,2)", null)]];
  for (const bad of [
    { ...sample, instance_id: id(9) },
    { ...sample, run_id: id(9) },
    { ...sample, published_commit: "9007199254740994" },
    { ...sample, published_commit: "9007199254740992" },
    { ...sample, table_id: id(9) },
    { ...sample, schema_version: "0" },
    { ...sample, definition: { ...definition, primary_key_column_id: id(9) } },
    { ...sample, total_rows: "1" },
    { ...sample, total_rows: 23 },
    { ...sample, truncated: false },
    { ...sample, total_rows: "2", truncated: true },
    { ...sample, rows: [] },
    { ...sample, rows: wrongWidth },
    { ...sample, rows: wrongType },
    { ...sample, rows: nullKey },
    { ...sample, rows: sample.rows.toReversed() },
    { ...sample, rows: [sample.rows[0], sample.rows[0]] },
    { ...sample, rows: Array.from({ length: 21 }, (_, i) => row(String(i))) },
    { ...sample, storage: "disk" },
    { ...sample, storage: "other" },
  ]) {
    const client = new LocalClient(token, async () => Response.json(bad));
    await assert.rejects(client.inspectTable(table, preview, cut), { code: "PROTOCOL_ERROR" });
  }
  for (const good of [
    sample,
    { ...sample, storage: "disk", rows: [], truncated: false },
    { ...sample, total_rows: "0", rows: [], truncated: false },
    { ...sample, total_rows: "2", truncated: false },
  ]) {
    const client = new LocalClient(token, async () => Response.json(good));
    assert.deepEqual(await client.inspectTable(table, preview, cut), good);
  }
});

test("text keys use UTF-8 order and lookup distinguishes an empty key from a miss", async () => {
  const textDefinition = {
    ...definition, columns: [definition.columns[0], { ...definition.columns[1], type: "text" }, definition.columns[2]],
  };
  const textRow = (key) => [cell("bool", false), cell("text", key), cell("decimal(28,2)", null)];
  const good = {
    ...sample, definition: textDefinition, total_rows: "4", truncated: false,
    rows: ["", "a\nquote\"", "\uE000", "\u{10000}"].map(textRow),
  };
  const accepts = new LocalClient(token, async () => Response.json(good));
  assert.deepEqual(await accepts.inspectTable(table, preview, cut), good);
  const empty = { kind: "lookup", key: cell("text", "") };
  for (const [rows, ok] of [[[], true], [[textRow("")], true], [[textRow("miss")], false], [good.rows, false]]) {
    const response = { ...good, rows };
    const client = new LocalClient(token, async () => Response.json(response));
    if (ok) assert.deepEqual(await client.inspectTable(table, empty, cut), response);
    else await assert.rejects(client.inspectTable(table, empty, cut), { code: "PROTOCOL_ERROR" });
  }
});

test("lookup refuses malformed keys before fetching and stops overlong wire responses", async () => {
  const noRequest = new LocalClient(token, async () => assert.fail("unexpected table request"));
  for (const key of [
    cell("int64", 2), cell("int64", "02"), cell("int64", "-0"), cell("int64", "9223372036854775808"),
    cell("int64", null), cell("bool", true), cell("text", "\u{10000}".repeat(4097)), cell("text", "\ud800"),
  ]) {
    await assert.rejects(noRequest.inspectTable(table, { kind: "lookup", key }, cut), { code: "TABLE_KEY_TYPE" });
  }
  const over = new LocalClient(token, async () => Response.json({ ...sample, padding: "a".repeat(1_048_576) }));
  await assert.rejects(over.inspectTable(table, preview, cut), { code: "PROTOCOL_ERROR" });
  const stale = new LocalClient(token, async () =>
    Response.json({ error: { code: "TABLE_CUT_CHANGED" } }, { status: 409 }));
  await assert.rejects(stale.inspectTable(table, preview, cut), { code: "TABLE_CUT_CHANGED", serverStatus: 409 });
});

test("page seeks strictly after the exact prior key and preserves a checked cut", async () => {
  const query = { kind: "page", after: largeKey };
  const following = row("9007199254740994");
  const last = { ...sample, rows: [following], truncated: false };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, `/api/v1/tables/${table}/inspect`);
    assert.deepEqual(JSON.parse(init.body), { expected: cut, query });
    return Response.json(last);
  });
  assert.deepEqual(await client.inspectTable(table, query, cut), last);
  for (const bad of [
    { ...last, rows: [row(largeKey.value)] },
    { ...last, rows: [row("9007199254740992")] },
    { ...last, rows: [], truncated: true },
    { ...last, total_rows: "1", truncated: true },
    { ...last, run_id: id(9) },
  ]) {
    const rejected = new LocalClient(token, async () => Response.json(bad));
    await assert.rejects(rejected.inspectTable(table, query, cut), { code: "PROTOCOL_ERROR" });
  }
  const empty = { ...last, rows: [] };
  const beyond = new LocalClient(token, async () => Response.json(empty));
  assert.deepEqual(await beyond.inspectTable(table, query, cut), empty);
  const badKey = new LocalClient(token, async () => assert.fail("unexpected table request"));
  await assert.rejects(badKey.inspectTable(table, { kind: "page", after: cell("int64", "01") }, cut),
    { code: "TABLE_KEY_TYPE" });
});

test("text continuation checks UTF-8 order at the boundary and accepts CRLF", async () => {
  const textDefinition = {
    ...definition, columns: [definition.columns[0], { ...definition.columns[1], type: "text" }, definition.columns[2]],
  };
  const textRow = (key) => [cell("bool", true), cell("text", key), cell("decimal(28,2)", null)];
  for (const [after, valid, invalid] of [
    ["A\r", "A\r\n", "A\n"],
    ["\uE000", "\u{10000}", "\uD7FF"],
  ]) {
    const query = { kind: "page", after: cell("text", after) };
    const good = { ...sample, definition: textDefinition, rows: [textRow(valid)], truncated: false };
    const next = new LocalClient(token, async () => Response.json(good));
    assert.deepEqual(await next.inspectTable(table, query, cut), good);
    const repeated = new LocalClient(token, async () => Response.json({ ...good, rows: [textRow(invalid)] }));
    await assert.rejects(repeated.inspectTable(table, query, cut), { code: "PROTOCOL_ERROR" });
  }
});
