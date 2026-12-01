import assert from "node:assert/strict";
import test from "node:test";
import { ApiFailure, LocalClient } from "../src/client.ts";

const token = "a".repeat(64);
const instance = "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74";
const run = "30be0679-429d-4008-871f-a04271274c28";
const view = "2d6f549d-f544-43bb-85a3-0cafbf928bb8";
const cut = { run_id: run, instance_id: instance, published_commit: "25" };
const status = { ...cut, api_major: 1, lifecycle: "ready", capabilities: ["typed_json", "bounded_snapshot"] };
const snapshot = {
  ...cut,
  view_id: view,
  generation: "1",
  event_cursor: { run_id: run, sequence: "24" },
  columns: [{ name: "sum", data_type: "int128", nullable: true }],
  rows: [{ values: [{ type: "int128", value: "9223372036854775808" }], multiplicity: "1" }],
};

const reply = (value, options) => Response.json(value, options);

test("local connection uses a relative API route with redirect and credential controls", async () => {
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/status");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.equal(init.headers["X-RowVane-API-Major"], "1");
    assert.equal(init.redirect, "error");
    assert.equal(init.credentials, "omit");
    assert.equal(init.cache, "no-store");
    return reply(status);
  });
  assert.deepEqual(await client.status(), status);
  assert.equal(JSON.stringify(client).includes(token), false);
  assert.throws(() => new LocalClient("not a capability"));
});

test("version disagreement and expired sessions are explicit", async () => {
  const old = new LocalClient(token, async () => reply({ ...status, api_major: 2 }));
  await assert.rejects(old.status(), (error) => error instanceof ApiFailure && error.code === "INCOMPATIBLE_API");
  const expired = new LocalClient(token, async () => reply({ error: { code: "UNAUTHORIZED" } }, { status: 401 }));
  await assert.rejects(expired.status(), (error) => error instanceof ApiFailure && error.code === "UNAUTHORIZED");
});

test("status rejects a lifecycle that is not a protocol string", async () => {
  const bad = new LocalClient(token, async () => reply({ ...status, lifecycle: ["ready"] }));
  await assert.rejects(bad.status(), (error) => error instanceof ApiFailure && error.code === "PROTOCOL_ERROR");
});

test("connection requires typed transport and whole snapshot capabilities", async () => {
  for (const capabilities of [[], ["typed_json"], ["bounded_snapshot"]]) {
    const old = new LocalClient(token, async () => reply({ ...status, capabilities }));
    await assert.rejects(old.status(), (error) => error instanceof ApiFailure && error.code === "INCOMPATIBLE_API");
  }
});

test("a whole snapshot retains decimal strings and rejects mixed identities or invalid rows", async () => {
  const good = new LocalClient(token, async () => reply(snapshot));
  assert.deepEqual(await good.snapshot(view, cut), snapshot);
  for (const adverse of [
    { ...snapshot, event_cursor: { run_id: "another run", sequence: "24" } },
    { ...snapshot, rows: [{ ...snapshot.rows[0], multiplicity: "0" }] },
    { ...snapshot, rows: [{ values: [{ type: "int128", value: 9223372036854775808 }], multiplicity: "1" }] },
    { ...snapshot, rows: [{ values: [{ type: "int128", value: "170141183460469231731687303715884105728" }], multiplicity: "1" }] },
    { ...snapshot, published_commit: "24" },
  ]) {
    const bad = new LocalClient(token, async () => reply(adverse));
    await assert.rejects(bad.snapshot(view, cut), (error) => error instanceof ApiFailure && error.code === "PROTOCOL_ERROR");
  }
  await assert.rejects(good.snapshot("../status", cut),(error)=>error instanceof ApiFailure && error.code==="PROTOCOL_ERROR");
});
