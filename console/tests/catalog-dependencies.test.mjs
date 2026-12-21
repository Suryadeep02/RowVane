import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";

const token = "a".repeat(64);
const id = (suffix) => "6c574d76-6204-4d38-8a41-" + String(suffix).padStart(12, "0");
const expected = { instance_id: id(1), run_id: id(2), published_commit: "9007199254740993" };
const table = {
  table_id: id(3), name: 'Café "Inventory"', schema_version: "2",
  source: { source_id: id(4), mode: "versioned", partitions: 2 },
};
const report = { view_id: id(5), name: "Stock by location", generation: "9007199254740993" };
const dependencies = { ...expected, kind: "table", table, views: [report] };
const response = (value) => Response.json({ request_id: "3", ...value });

test("dependency inspection reads an exact authenticated catalog cut with no row data", async () => {
  const signal = new AbortController().signal;
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/catalog/dependencies");
    assert.equal(init.method, "POST");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.equal(init.cache, "no-store");
    assert.equal(init.signal, signal);
    assert.deepEqual(JSON.parse(init.body), {
      expected,
      target: { kind: "table", selector: { by: "id", id: table.table_id } },
    });
    return response(dependencies);
  });
  const status = { ...expected, api_major: 1, capabilities: ["catalog_dependencies"] };
  assert.deepEqual(await client.describeTable(table.table_id, status, signal), dependencies);

  const empty = { ...dependencies, views: [], table: { ...table, source: null } };
  assert.deepEqual(await new LocalClient(token, async () => response(empty))
    .describeTable(table.table_id, expected), empty);
});

test("dependency inspection rejects moved cuts and incomplete ownership or generation metadata", async () => {
  for (const bad of [
    { ...dependencies, run_id: id(99) },
    { ...dependencies, published_commit: "9007199254740994" },
    { ...dependencies, table: { ...table, table_id: id(99) } },
    { ...dependencies, table: { ...table, schema_version: "9007199254740994" } },
    { ...dependencies, table: { ...table, name: "invalid\u0000" } },
    { ...dependencies, table: { ...table, source: undefined } },
    { ...dependencies, table: { ...table, source: { ...table.source, source_id: "bad" } } },
    { ...dependencies, table: { ...table, source: { ...table.source, partitions: 33 } } },
    { ...dependencies, views: null },
    { ...dependencies, views: [report, report] },
    { ...dependencies, views: [{ ...report, generation: "9007199254740994" }] },
    { ...dependencies, views: [{ ...report, generation: 2 }] },
  ]) {
    await assert.rejects(new LocalClient(token, async () => response(bad)).describeTable(table.table_id, expected),
      { code: "PROTOCOL_ERROR" });
  }
});

test("dependency inspection refuses oversized authenticated response bodies", async () => {
  const oversized = { ...dependencies, unrecognized_bytes: "x".repeat(1_048_576) };
  const client = new LocalClient(token, async () => response(oversized));
  await assert.rejects(client.describeTable(table.table_id, expected), { code: "PROTOCOL_ERROR" });
});

test("report dependency inspection binds the selected generation and all sources to an exact cut", async () => {
  const direct = { table_id: id(6), name: "Direct table", schema_version: "1", source: null };
  const document = { ...expected, kind: "view", view: report, tables: [table, direct] };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/catalog/dependencies");
    assert.deepEqual(JSON.parse(init.body), { expected, target: { kind: "view", selector: { by: "id", id: report.view_id } } });
    return response(document);
  });
  assert.deepEqual(await client.describeView(report, expected), document);
  const selected = { ...report, bound_table_ids: [table.table_id, direct.table_id] };
  assert.deepEqual(await client.describeView(selected, expected), document);
  for (const invalid of [{ ...document, tables: [table] }, { ...document, view: { ...report, name: "Different report" } }]) {
    await assert.rejects(new LocalClient(token, async () => response(invalid)).describeView(selected, expected), { code: "PROTOCOL_ERROR" });
  }
  for (const invalid of [
    { ...document, published_commit: "9007199254740994" }, { ...document, view: { ...report, generation: "2" } },
    { ...document, tables: [] }, { ...document, tables: [table, table] },
    { ...document, tables: [table, { ...direct, source: table.source }] },
    { ...document, tables: [{ ...table, source: { ...table.source, partitions: 33 } }] },
  ]) await assert.rejects(new LocalClient(token, async () => response(invalid)).describeView(report, expected));
});
