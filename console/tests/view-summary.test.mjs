import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";

const token = "a".repeat(64);
const instance = "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74";
const run = "30be0679-429d-4008-871f-a04271274c28";
const view = "2d6f549d-f544-43bb-85a3-0cafbf928bb8";
const expected = { instance_id: instance, run_id: run, published_commit: "25" };
const row = (value, multiplicity = "1") => ({ values: [{ type: "int64", value }], multiplicity });
const summary = {
  ...expected, published_commit: "26", view_id: view, generation: "1",
  event_cursor: { run_id: run, sequence: "25" }, total_rows: "10001", total_multiplicity: "10002",
  columns: [{ name: "amount", data_type: "int64", nullable: true }],
  rows: [row(null, "2"), ...Array.from({ length: 9 }, (_, index) => row(String(index + 1)))],
};
const counts = { ...summary, columns: [], rows: [] };
const checked = ({ columns, rows, ...metadata }, includeRows = true) => ({
  ...metadata, preview: includeRows ? { columns, rows } : null,
});

test("a report summary checks the selected view, cursor and ordered typed bag at a later cut", async () => {
  const client = new LocalClient(token, async (path, options) => {
    assert.equal(path, "/api/v1/views/" + view + "/summary/10");
    assert.equal(options.method, "GET");
    assert.equal(options.headers.Authorization, "Bearer " + token);
    assert.equal(options.body, undefined);
    return Response.json(summary);
  });
  assert.deepEqual(await client.viewSummary(view, "1", expected), checked(summary));
  const empty = { ...summary, total_rows: "0", total_multiplicity: "0", rows: [] };
  assert.deepEqual(await new LocalClient(token, async () => Response.json(empty)).viewSummary(view, "1", expected),
    checked(empty));
  for (const invalid of [
    { ...summary, view_id: run },
    { ...summary, instance_id: view },
    { ...summary, run_id: view },
    { ...summary, published_commit: "24" },
    { ...summary, generation: "2" },
    { ...summary, event_cursor: { run_id: run, sequence: "27" } },
    { ...summary, event_cursor: { run_id: view, sequence: "25" } },
    { ...summary, rows: summary.rows.slice(0, 9) },
    { ...summary, rows: [...summary.rows.slice(0, 9), summary.rows[8]] },
    { ...summary, rows: [row("10"), ...summary.rows.slice(1)] },
    { ...summary, total_multiplicity: "10001" },
    { ...summary, total_rows: "11", total_multiplicity: String((1n << 127n) + 11n) },
    { ...empty, total_multiplicity: "1" },
    { ...summary, total_rows: "10" },
    { ...summary, columns: [{ name: "amount", data_type: "int64", nullable: false }] },
  ]) {
    const invalidClient = new LocalClient(token, async () => Response.json(invalid));
    await assert.rejects(invalidClient.viewSummary(view, "1", expected), { code: "PROTOCOL_ERROR" });
  }
});

test("wide previews fall back to verified counts without accepting malformed results", async () => {
  for (const oversized of [
    () => Response.json({ error: { code: "RESPONSE_LIMIT" } }, { status: 413 }),
    () => new Response(new Uint8Array(1_048_577)),
  ]) {
    const paths = [];
    const client = new LocalClient(token, async (path) => {
      paths.push(path);
      return paths.length === 1 ? oversized() : Response.json(counts);
    });
    assert.deepEqual(await client.viewSummary(view, "1", expected), checked(counts, false));
    assert.deepEqual(paths, ["/api/v1/views/" + view + "/summary/10", "/api/v1/views/" + view + "/summary/0"]);
  }
  let calls = 0;
  const invalidClient = new LocalClient(token, async () => {
    calls++;
    return Response.json({ ...summary, rows: [] });
  });
  await assert.rejects(invalidClient.viewSummary(view, "1", expected), { code: "PROTOCOL_ERROR" });
  assert.equal(calls, 1);
  for (const invalid of [{ ...counts, columns: summary.columns }, { ...counts, rows: [summary.rows[0]] },
    { ...counts, total_rows: "0", total_multiplicity: "1" },
    { ...counts, total_rows: "1", total_multiplicity: String(1n << 127n) }, { ...counts, generation: "2" }]) {
    const client = new LocalClient(token, async (path) => path.endsWith("/10")
      ? Response.json({ error: { code: "RESPONSE_LIMIT" } }, { status: 413 })
      : Response.json(invalid));
    await assert.rejects(client.viewSummary(view, "1", expected), { code: "PROTOCOL_ERROR" });
  }
  for (const response of [
    () => Response.json({ error: { code: "RESPONSE_LIMIT" } }, { status: 500 }),
    () => new Response(new Uint8Array(1_048_577), { status: 403 }),
  ]) {
    let requests = 0;
    const client = new LocalClient(token, async () => {
      requests++;
      return requests === 1 ? response() : Response.json(counts);
    });
    await assert.rejects(client.viewSummary(view, "1", expected));
    assert.equal(requests, 1);
  }
  const countsOnly = new LocalClient(token, async (path) => {
    assert.equal(path, "/api/v1/views/" + view + "/summary/0");
    return Response.json(counts);
  });
  assert.deepEqual(await countsOnly.viewSummary(view, "1", expected, { countsOnly: true }), checked(counts, false));
});
