import assert from "node:assert/strict";
import test from "node:test";
import { ApiFailure, LocalClient } from "../src/client.ts";

const token = "a".repeat(64);
const table = "11111111-1111-4111-8111-111111111111";
const key = "11111111-1111-4111-8111-111111111112";
const producer = "260e7ee4-bd42-4a8f-bd95-60690adda150";
const view = "33333333-3333-4333-8333-333333333333";
const cut = {
  instance_id: "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  run_id: "30be0679-429d-4008-871f-a04271274c28",
  published_commit: "9007199254740999",
};
const current = { ...cut, published_commit: "9007199254741000" };
const receipt = { commit: current.published_commit, operation_count: "1", changed_key_count: "1" };
const request = {
  producer_id: producer,
  sequence: "1",
  expected_commit: cut.published_commit,
  mutations: [{ op: "delete", table_id: table, key: { type: "int64", value: "9223372036854775807" } }],
};

test("fingerprint and submit use the same typed request and verify its identity", async () => {
  const digest = "c".repeat(64);
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(init.method, "POST");
    assert.equal(init.headers["Content-Type"], "application/json");
    assert.equal(init.redirect, "error");
    assert.equal(init.body, JSON.stringify(request));
    if (path.endsWith("/fingerprint")) return Response.json({
      ...cut, request_encoding: "1", request_sha256: digest, producer_id: producer, sequence: "1",
    });
    assert.equal(path, "/api/v1/transactions");
    return Response.json({
      ...current, outcome: "committed", commit_id: receipt.commit, receipt, producer_id: producer, sequence: "1",
    });
  });
  assert.equal((await client.fingerprint(request, cut)).request_sha256, digest);
  assert.deepEqual((await client.submit(request, cut)).receipt, receipt);
});

test("producer status checks its latest receipt and zero observation", async () => {
  const zero = {
    ...cut, producer_id: producer, high_water_sequence: "0", latest_request_sha256: null, latest_receipt: null,
  };
  for (const [value, valid] of [
    [zero, true],
    [{ ...zero, latest_request_sha256: "c".repeat(64) }, false],
    [{ ...zero, producer_id: table }, false],
    [{ ...zero, high_water_sequence: "1", latest_request_sha256: "c".repeat(64), latest_receipt: receipt }, false],
    [{ ...zero, ...current, high_water_sequence: "1", latest_request_sha256: "c".repeat(64), latest_receipt: receipt }, true],
  ]) {
    const client = new LocalClient(token, async (path) => {
      assert.equal(path, `/api/v1/producers/${producer}/status`);
      return Response.json(value);
    });
    if (valid) assert.deepEqual(await client.producerStatus(producer, cut), value);
    else await assert.rejects(client.producerStatus(producer, cut), { code: "PROTOCOL_ERROR" });
  }
});

test("catalog supplies checked source schema for composing typed changes", async () => {
  const operation = {
    operation: "create_table", catalog_id: table,
    definition: {
      name: "orders", primary_key_column_id: key,
      columns: [{ column_id: key, name: "id", type: "int64", nullable: false }],
    },
  };
  const good = new LocalClient(token, async () => Response.json({ ...cut, operations: [operation] }));
  assert.deepEqual((await good.catalog(cut)).operations, [operation]);
  const malformed = {
    ...operation, definition: { ...operation.definition, primary_key_column_id: view },
  };
  const bad = new LocalClient(token, async () => Response.json({ ...cut, operations: [malformed] }));
  await assert.rejects(bad.catalog(cut), { code: "PROTOCOL_ERROR" });
});

test("table creation sends the exact authenticated definition and verifies the receipt", async () => {
  const input = {
    table_id: table,
    definition: {
      name: "inventory",
      primary_key_column_id: key,
      columns: [
        { column_id: key, name: "sku", type: "text", nullable: false },
        { column_id: view, name: "unit_cost", type: "decimal(12,2)", nullable: true },
      ],
    },
  };
  const receipt = {
    ...current, table_id: table, outcome: "committed", commit_id: cut.published_commit,
    replayed_receipt: true,
  };
  for (const [reply, valid] of [
    [receipt, true],
    [{ ...receipt, table_id: producer }, false],
    [{ ...receipt, commit_id: "9007199254741001" }, false],
    [{ ...receipt, published_commit: "12" }, false],
    [{ ...receipt, run_id: producer }, false],
  ]) {
    const client = new LocalClient(token, async (path, init) => {
      assert.equal(path, "/api/v1/catalog/tables");
      assert.equal(init.method, "POST");
      assert.equal(init.headers.Authorization, "Bearer " + token);
      assert.equal(init.body, JSON.stringify(input));
      return Response.json(reply);
    });
    if (valid) assert.deepEqual(await client.createTable(input, current), receipt);
    else await assert.rejects(client.createTable(input, current), { code: "PROTOCOL_ERROR" });
  }
});

test("add column verifies the exact typed migration and accepts its retained receipt", async () => {
  const operation = "2ab1e480-1ee4-48cc-9ae6-f63af846a47d";
  const input = {
    operation_id: operation, table_id: table, expected_schema_version: "9007199254740998",
    column: { column_id: view, name: "Order active", type: "bool", nullable: false },
    default: { type: "bool", value: false },
  };
  const migration = { operation_id: operation, table_id: table, schema_version: "9007199254740999", commit: cut.published_commit };
  const good = {
    ...current, operation_id: operation, table_id: table, outcome: "committed", commit_id: migration.commit,
    replayed_receipt: true, receipt: migration,
  };
  for (const [reply, valid] of [
    [good, true],
    [{ ...good, run_id: producer }, false],
    [{ ...good, operation_id: producer }, false],
    [{ ...good, receipt: { ...migration, table_id: producer } }, false],
    [{ ...good, receipt: { ...migration, schema_version: "9007199254740998" } }, false],
    [{ ...good, receipt: { ...migration, commit: current.published_commit } }, false],
    [{ ...good, replayed_receipt: false }, false],
  ]) {
    const client = new LocalClient(token, async (path, init) => {
      assert.equal(path, "/api/v1/catalog/migrations");
      assert.equal(init.method, "POST");
      assert.equal(init.headers.Authorization, "Bearer " + token);
      assert.equal(init.body, JSON.stringify(input));
      return Response.json(reply);
    });
    if (valid) assert.equal((await client.addColumn(input, current)).receipt.schema_version, migration.schema_version);
    else await assert.rejects(client.addColumn(input, current), { code: "PROTOCOL_ERROR" });
  }
});

test("SQL validation keeps server byte spans and registration identity", async () => {
  const failed = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/queries/validate");
    assert.deepEqual(JSON.parse(init.body), { sql: "SELECT nope FROM orders" });
    return Response.json({
      error: { code: "UNKNOWN_COLUMN", message: "the engine refused the request", details: { start: 7, end: 11 } },
    }, { status: 400 });
  });
  await assert.rejects(failed.validateSql("SELECT nope FROM orders", cut), (error) =>
    error instanceof ApiFailure && error.code === "UNKNOWN_COLUMN" &&
    error.span?.start === 7 && error.span.end === 11);
  const input = { view_id: view, name: "totals", sql: "SELECT COUNT(*) FROM orders" };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/catalog/views");
    assert.deepEqual(JSON.parse(init.body), input);
    return Response.json({ ...current, view_id: view, outcome: "committed", commit_id: current.published_commit });
  });
  assert.equal((await client.registerView(input, cut)).commit_id, current.published_commit);
});

test("SQL validation exposes only checked output columns from the bound plan", async () => {
  const output = [
    { name: "Category \u2603", data_type: "text", nullable: true },
    { name: "average", data_type: "decimal(38,6)", nullable: true },
    { name: "distinct_count", data_type: "int128", nullable: false },
  ];
  const makeClient = (plan) => new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/queries/validate");
    assert.equal(init.method, "POST");
    return Response.json({ ...current, plan });
  });
  const query = "SELECT category, AVG(amount) AS average FROM orders GROUP BY category";
  const checked = await makeClient({ output_schema: output }).validateSql(query, cut);
  assert.deepEqual(checked.outputColumns, output);
  assert.equal(checked.published_commit, current.published_commit);
  assert.equal((await makeClient({}).validateSql(query, cut)).outputColumns, undefined);
  for (const schema of [
    [], {}, Array(2001).fill(output[0]), [null],
    [output[0], { ...output[1], name: output[0].name }],
    [{ ...output[0], name: "" }], [{ ...output[0], name: "name\0" }], [{ ...output[0], name: "欄".repeat(6000) }],
    [{ ...output[0], nullable: "true" }], [{ ...output[0], data_type: "decimal(39,8)" }],
  ]) {
    await assert.rejects(makeClient({ output_schema: schema }).validateSql(query, cut), { code: "PROTOCOL_ERROR" });
  }
});

test("view lifecycle uses stable request identity and exact generation counters", async () => {
  const base = { operation_id: key, view_id: view, expected_commit: cut.published_commit, sql: "SELECT id FROM orders" };
  const build = { ...base, name: "totals" };
  const replace = { ...base, expected_generation: "9007199254740993" };
  for (const [path, body, generation] of [
    ["/api/v1/catalog/view-builds", build, "1"],
    ["/api/v1/catalog/view-replacements", replace, "9007199254740994"],
  ]) {
    const reply = { ...current, outcome: "committed", commit_id: current.published_commit,
      view_id: view, operation_id: key, generation, replayed_receipt: false };
    const verify = (response) => new LocalClient(token, async (url, init) => {
      assert.equal(url, path);
      assert.deepEqual(JSON.parse(init.body), body);
      return Response.json(response);
    });
    const send = (client) => body === build ? client.buildView(body, cut) : client.replaceView(body, cut);
    assert.equal((await send(verify(reply))).generation, generation);
    await assert.rejects(send(verify({ ...reply, replayed_receipt: undefined })), { code: "PROTOCOL_ERROR" });
    await assert.rejects(send(verify({ ...reply, commit_id: cut.published_commit })), { code: "PROTOCOL_ERROR" });
    const later = { ...current, published_commit: (BigInt(current.published_commit) + 1n).toString() };
    const replay = { ...reply, ...later, replayed_receipt: true };
    const retry = (response) => body === build ? verify(response).buildView(body, later) : verify(response).replaceView(body, later);
    assert.equal((await retry(replay)).commit_id, reply.commit_id);
    await assert.rejects(retry({ ...replay, replayed_receipt: false }), { code: "PROTOCOL_ERROR" });
    await assert.rejects(send(verify({ ...reply, operation_id: table })), { code: "PROTOCOL_ERROR" });
    await assert.rejects(send(verify({ ...reply, generation: Number(generation) })), { code: "PROTOCOL_ERROR" });
  }
});

test("catalog validates and prefers current view definitions", async () => {
  const views = [{ view_id: view, name: "totals", sql: "SELECT id FROM orders", generation: "2" }];
  const client = (entries) => new LocalClient(token, async () => Response.json({ ...cut, operations: [], views: entries }));
  assert.deepEqual((await client(views).catalog(cut)).views, views);
  await assert.rejects(client([...views, ...views]).catalog(cut), { code: "PROTOCOL_ERROR" });
  await assert.rejects(client([{ ...views[0], generation: "0" }]).catalog(cut), { code: "PROTOCOL_ERROR" });
});
