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

test("writer pressure rejects inconsistent waits and responses from a retired daemon", async () => {
  const waits = [100, 250, 500, 1_000, 2_000, 5_000, 10_000, 50_000, 100_000, 500_000, 2_000_000, null]
    .map((upper_micros, index) => ({ upper_micros, count: index === 2 ? "2" : "0" }));
  const pressure = {
    ...cut,
    direct_queue: { admitted: "3", refused_full: "1", waiting: "1", peak_waiting: "2", max_wait_micros: "435", waits },
    wal_data_syncs_by_width: ["0", "1", ...Array(14).fill("0")],
  };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/admin/writer-pressure");
    assert.equal(init.method, "GET");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    return reply(pressure);
  });
  assert.deepEqual(await client.writerPressure(cut), pressure);
  for (const altered of [
    { ...pressure, run_id: view },
    { ...pressure, published_commit: "24" },
    { ...pressure, direct_queue: { ...pressure.direct_queue, admitted: "8" } },
    { ...pressure, direct_queue: { ...pressure.direct_queue, peak_waiting: "0" } },
    { ...pressure, direct_queue: { ...pressure.direct_queue, admitted: "2", waiting: "0", peak_waiting: "0" } },
    { ...pressure, direct_queue: { ...pressure.direct_queue, waits: waits.slice(1) } },
    { ...pressure, direct_queue: { ...pressure.direct_queue, max_wait_micros: "100" } },
    { ...pressure, wal_data_syncs_by_width: [1] },
  ]) {
    await assert.rejects(new LocalClient(token, async () => reply(altered)).writerPressure(cut), { code: "PROTOCOL_ERROR" });
  }
});

test("writer pressure source scope checks exact extra counters and requires the negotiated reply", async () => {
  const waits = [100, 250, 500, 1_000, 2_000, 5_000, 10_000, 50_000, 100_000, 500_000, 2_000_000, null]
    .map((upper_micros, index) => ({ upper_micros, count: index === 2 ? "18446744073709551614" : "0" }));
  const source_queue = { attempted: "36893488147419103230", admitted: "18446744073709551615", refused_full: "18446744073709551615",
    began: "18446744073709551614", waiting: "1", peak_waiting: "3", max_wait_micros: "435", waits };
  const pressure = { ...cut, source_queue, direct_queue: { admitted: "0", refused_full: "0", waiting: "0", peak_waiting: "0", max_wait_micros: null,
    waits: waits.map((bucket) => ({ ...bucket, count: "0" })) }, wal_data_syncs_by_width: Array(16).fill("0") };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/admin/writer-pressure?sources=yes");
    assert.equal(init.method, "GET");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    return reply(pressure);
  });
  assert.deepEqual(await client.writerPressure(cut, undefined, true), pressure);
  for (const altered of [undefined, null, { ...source_queue, attempted: "36893488147419103229" },
    { ...source_queue, began: "18446744073709551615" }, { ...source_queue, began: "01" },
    { ...source_queue, waiting: "2" }, { ...source_queue, max_wait_micros: "100" },
    { ...source_queue, waits: waits.slice(1) }, { ...source_queue, attempted: "36893488147419103231" },
    { ...source_queue, admitted: "18446744073709551614", attempted: "36893488147419103229", waiting: "0", peak_waiting: "0" }]) {
    await assert.rejects(new LocalClient(token, async () => reply({ ...pressure, source_queue: altered })).writerPressure(cut, undefined, true),
      { code: "PROTOCOL_ERROR" });
  }
});

test("checkpoint profile reads are authenticated and check run, cut, and nonoverlapping phases", async () => {
  const expected = { ...cut, checkpoint: { cut: "24", generation: "4" } };
  const profile = {
    cut: "20", generation: "3", trigger: "automatic", already_current: false, elapsed_nanos: "1800",
    phases: {
      prepare_nanos: "900", pending_retirement_nanos: null, retained_verify_nanos: "200",
      candidate: { write_nanos: null, verify_nanos: "100", verification: "digest" },
      publish_nanos: "100", retire_nanos: null,
    },
  };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/admin/checkpoints");
    assert.equal(init.method, "GET");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    return reply({ ...expected, profile });
  });
  assert.deepEqual(await client.checkpointProfile(expected), { ...expected, profile });
  assert.deepEqual(await new LocalClient(token, async () => reply({ ...expected, profile: null })).checkpointProfile(expected),
    { ...expected, profile: null });
  for (const altered of [
    { ...expected },
    { ...cut, profile },
    { ...expected, profile, run_id: view },
    { ...expected, profile, published_commit: "24" },
    { ...expected, profile, checkpoint: { cut: "23", generation: "4" } },
    { ...expected, profile: { ...profile, cut: "25" } },
    { ...expected, profile: { ...profile, generation: "5" } },
    { ...expected, profile: { ...profile, already_current: true } },
    { ...expected, profile: { ...profile, elapsed_nanos: "1000" } },
    { ...expected, profile: { ...profile, elapsed_nanos: "18446744073709551616" } },
  ]) {
    await assert.rejects(new LocalClient(token, async () => reply(altered)).checkpointProfile(expected), { code: "PROTOCOL_ERROR" });
  }
});

test("relationship checks require one cut, consistent counts, and distinct typed missing keys", async () => {
  const relationship = {
    fact: { table_id: instance, column_id: run },
    dimension: { table_id: view, column_id: run },
  };
  const completeness = {
    ...cut, total_facts: "4", matched_facts: "1", unmatched_facts: "3", key_type: "int64",
    missing_keys: [{ type: "int64", value: null }, { type: "int64", value: "9007199254740999" }],
  };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/relationships/check");
    assert.equal(init.method, "POST");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.deepEqual(JSON.parse(init.body), relationship);
    return reply(completeness);
  });
  assert.deepEqual(await client.relationshipCompleteness(relationship, cut), completeness);
  for (const bad of [
    { ...completeness, published_commit: "24" },
    { ...completeness, matched_facts: "2" },
    { ...completeness, missing_keys: [{ type: "text", value: null }] },
    { ...completeness, key_type: "text", missing_keys: [{ type: "text", value: "é".repeat(8193) }] },
    { ...completeness, missing_keys: Array(2).fill(completeness.missing_keys[0]) },
    { ...completeness, missing_keys: Array(9).fill(completeness.missing_keys[0]) },
  ]) {
    await assert.rejects(new LocalClient(token, async () => reply(bad))
      .relationshipCompleteness(relationship, cut), { code: "PROTOCOL_ERROR" });
  }
});

test("join fanout checks expose only exact, mutually consistent counts at the observed cut", async () => {
  const relationship = { fact: { table_id: instance, column_id: run }, dimension: { table_id: view, column_id: run } };
  const fanout = { ...cut, total_facts: "4", total_dimensions: "5", matched_facts: "3", unmatched_facts: "1",
    multiply_matched_facts: "2", inner_rows: "7", left_rows: "8", excess_copies: "4", key_type: "int64" };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/relationships/check?fanout=yes");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.deepEqual(JSON.parse(init.body), relationship);
    return reply(fanout);
  });
  assert.deepEqual(await client.relationshipFanout(relationship, cut), fanout);
  assert.deepEqual(await new LocalClient(token, async () => reply({ ...fanout, request_id: "0" })).relationshipFanout(relationship, cut), fanout);
  const read = (value) => new LocalClient(token, async () => reply(value)).relationshipFanout(relationship, cut);
  // Two facts join three times each, and the third needs its own single match.
  const single = { ...fanout, total_dimensions: "4" };
  assert.deepEqual(await read(single), single);
  await assert.rejects(read({ ...single, total_dimensions: "3" }), { code: "PROTOCOL_ERROR" });
  // Two facts making seven joined rows must use different keys, e.g. two and five matches.
  const mixed = { ...fanout, key_type: "bool", total_facts: "2", total_dimensions: "7", matched_facts: "2",
    unmatched_facts: "0", left_rows: "7", excess_copies: "5" };
  assert.deepEqual(await read(mixed), mixed);
  await assert.rejects(read({ ...mixed, total_dimensions: "6" }), { code: "PROTOCOL_ERROR" });
  // Match counts of one, two and three require three distinct non-NULL keys.
  const threeKeys = { ...fanout, total_dimensions: "6", inner_rows: "6", left_rows: "7", excess_copies: "3" };
  assert.deepEqual(await read(threeKeys), threeKeys);
  await assert.rejects(read({ ...threeKeys, key_type: "bool" }), { code: "PROTOCOL_ERROR" });
  for (const changed of [
    { published_commit: "24" }, { multiply_matched_facts: "4" }, { multiply_matched_facts: "0" },
    { total_dimensions: "0" }, { total_dimensions: "100000" }, { inner_rows: "6" },
    { excess_copies: "3" }, { left_rows: "7" }, { unmatched_facts: "0" },
    { total_dimensions: "2", multiply_matched_facts: "2" },
    { missing_keys: [{ type: "int64", value: "1" }] },
  ]) await assert.rejects(new LocalClient(token, async () => reply({ ...fanout, ...changed }))
    .relationshipFanout(relationship, cut), { code: "PROTOCOL_ERROR" });
});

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

test("status keeps exact capacity counters with the checkpoint generation at its published cut", async () => {
  const usage = { registered_producers: 1, estimated_state_bytes: "9007199254740993", active_wal_bytes: "18446744073709551615" };
  const limits = { producer_slots: 64, max_batch_ops: "1000", max_state_bytes: "9007199254740994", max_wal_bytes: "1024" };
  const checkpoint = { cut: "20", generation: "7" };
  const capacity = { ...status, capabilities: [...status.capabilities, "workspace_capacity"], usage, limits, checkpoint };
  const observe = (value) => new LocalClient(token, async () => reply(value)).status();
  assert.deepEqual(await observe(capacity), capacity);
  const guarded = { ...capacity, lifecycle: "reconciliation_required", restore_base_commit: "25" };
  assert.equal((await observe(guarded)).usage.active_wal_bytes, "18446744073709551615");
  const zeroWal = { ...capacity, limits: { ...limits, max_wal_bytes: "0" } };
  assert.deepEqual(await observe(zeroWal), zeroWal);
  const legacy = { ...status, usage: { registered_producers: 1 }, limits: { producer_slots: 64, max_batch_ops: "1000" } };
  assert.deepEqual(await observe(legacy), legacy);
  for (const bad of [
    { ...capacity, usage: undefined },
    { ...capacity, limits: undefined },
    { ...capacity, checkpoint: undefined },
    { ...capacity, usage: { ...usage, estimated_state_bytes: undefined } },
    { ...capacity, usage: { ...usage, active_wal_bytes: 1024 } },
    { ...capacity, usage: { ...usage, active_wal_bytes: "18446744073709551616" } },
    { ...capacity, usage: { ...usage, estimated_state_bytes: "01" } },
    { ...capacity, limits: { ...limits, max_state_bytes: "0" } },
    { ...capacity, checkpoint: { ...checkpoint, cut: "26" } },
    { ...capacity, checkpoint: { ...checkpoint, generation: "0" } },
  ]) {
    await assert.rejects(observe(bad), { code: "PROTOCOL_ERROR" });
  }
});

test("guarded status validates independent engine and gateway progress", async () => {
  const position = {
    registration_commit: "3", engine_high_water: "2", ledger_high_water: "1", ledger_receipt_commit: "23",
  };
  const restored = {
    ...status,
    lifecycle: "reconciliation_required",
    capabilities: [...status.capabilities, "delivery_gateway"],
    restore_base_commit: "25",
    delivery_gateway: { producer_id: view, health: "reconciliation_required", restore_position: position },
  };
  assert.deepEqual(await new LocalClient(token, async () => reply(restored)).status(), restored);
  for (const invalid of [
    { ...restored, restore_base_commit: "24" },
    { ...restored, lifecycle: "ready" },
    { ...restored, delivery_gateway: { ...restored.delivery_gateway, health: "ready" } },
    { ...restored, delivery_gateway: { ...restored.delivery_gateway, restore_position: { ...position, ledger_high_water: 1 } } },
    { ...restored, delivery_gateway: { ...restored.delivery_gateway, restore_position: { ...position, ledger_receipt_commit: "26" } } },
  ]) {
    await assert.rejects(
      new LocalClient(token, async () => reply(invalid)).status(),
      (error) => error instanceof ApiFailure && error.code === "PROTOCOL_ERROR",
    );
  }
});

test("a released workspace sends the verified write epoch on new mutations", async () => {
  const epoch = "462cc7a1-60e7-403e-a641-77acf61ea615";
  const released = { ...status, authority_epoch: epoch };
  const checks = [];
  const client = new LocalClient(token, async (path, init) => {
    checks.push([path, init.headers["X-RowVane-Write-Epoch"]]);
    if (path.endsWith("/status")) return reply(released);
    return reply({ error: { code: "CLIENT_LIMIT" } }, { status: 503 });
  });
  assert.deepEqual(await client.status(), released);
  await assert.rejects(client.registerGatewayClient(view, "After restore", released), { code: "CLIENT_LIMIT" });
  assert.deepEqual(checks, [["/api/v1/status", undefined], ["/api/v1/clients", epoch]]);
  const malformed = new LocalClient(token, async () => reply({ ...released, authority_epoch: "old" }));
  await assert.rejects(malformed.status(), { code: "PROTOCOL_ERROR" });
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

test("pages stay at the opened cut, generation and schema and require consecutive offsets", async () => {
  const handle = "30be0679-429d-4008-871f-a04271274c29";
  const cursor = "30be0679-429d-4008-871f-a04271274c2a";
  const { event_cursor, ...pinned } = snapshot;
  const first = { ...pinned, handle, offset: "0", next_cursor: cursor, total_rows: "2", total_multiplicity: "3" };
  const second = { ...first, offset: "1", next_cursor: null,
    rows: [{ values: [{ type: "int128", value: null }], multiplicity: "2" }] };
  const good = new LocalClient(token, async (path, init) => {
    switch (init.method) {
      case "POST":
        assert.equal(path, `/api/v1/views/${view}/snapshot-handles`);
        assert.deepEqual(JSON.parse(init.body), { page_size: "1" });
        return reply(first);
      case "GET":
        assert.equal(path, `/api/v1/snapshot-handles/${handle}/pages/${cursor}`);
        return reply(second);
      case "DELETE":
        assert.equal(path, `/api/v1/snapshot-handles/${handle}`);
        return reply({ ...cut, published_commit: "27", handle, released: true });
      default: assert.fail(init.method);
    }
  });
  assert.deepEqual(await good.openSnapshot(view, cut, 1), first);
  assert.deepEqual(await good.snapshotPage(first), second);
  await good.releaseSnapshot(second);
  for (const invalid of [
    { ...first, total_multiplicity: "2", rows: [{ ...first.rows[0], multiplicity: "2" }] },
    { ...first, total_rows: "1", next_cursor: null, total_multiplicity: "2" },
  ]) {
    const bad = new LocalClient(token, async () => reply(invalid));
    await assert.rejects(bad.openSnapshot(view, cut, 1), { code: "PROTOCOL_ERROR" });
  }
  for (const changed of [
    { published_commit: "26" }, { generation: "2" }, { offset: "0" }, { total_rows: "3" },
    { total_multiplicity: "4" }, { columns: [{ ...first.columns[0], name: "renamed" }] },
    { next_cursor: cursor }, { handle: view }, { rows: [] },
  ]) {
    const bad = new LocalClient(token, async () => reply({ ...second, ...changed }));
    await assert.rejects(bad.snapshotPage(first), (error) => error instanceof ApiFailure && error.code === "PROTOCOL_ERROR");
  }
  const expired = new LocalClient(token, async () => reply({ error: { code: "SNAPSHOT_EXPIRED" } }, { status: 410 }));
  await assert.rejects(expired.snapshotPage(first), (error) => error instanceof ApiFailure && error.code === "SNAPSHOT_EXPIRED");
});

test("pinned lookup returns only ordered matching tuples from the original lease", async () => {
  const handle = "30be0679-429d-4008-871f-a04271274c29";
  const cursor = "30be0679-429d-4008-871f-a04271274c2a";
  const columns = [{ name: "id", data_type: "int64", nullable: true }, { name: "note", data_type: "text", nullable: true }];
  const key = { type: "int64", value: "9007199254740993" };
  const rows = [
    { values: [key, { type: "text", value: null }], multiplicity: "2" },
    { values: [key, { type: "text", value: "a" }], multiplicity: "1" },
  ];
  const matched = { ...cut, view_id: view, generation: "1", handle, columns, total_rows: "4", total_multiplicity: "5", rows, truncated: false };
  const page = { ...cut, view_id: view, generation: "1", handle, columns, total_rows: "4", total_multiplicity: "5", rows: rows.slice(0, 1), offset: "0", next_cursor: cursor };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, `/api/v1/snapshot-handles/${handle}/lookup`);
    assert.equal(init.method, "POST");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.deepEqual(JSON.parse(init.body), { key });
    return reply(matched);
  });
  assert.deepEqual(await client.snapshotLookup(page, key), matched);
  for (const changed of [
    { run_id: view }, { published_commit: "26" }, { handle: view }, { generation: "2" },
    { total_multiplicity: "6" }, { columns: [{ ...columns[0], name: "changed" }, columns[1]] },
    { columns: [{ ...columns[0], extra: true }, columns[1]] },
    { rows: rows.toReversed() }, { rows: [rows[0], rows[0]] }, { rows: [{ ...rows[0], values: [{ ...key, value: "1" }, rows[0].values[1]] }] },
    { rows: [{ ...rows[0], extra: true }] }, { rows: [{ ...rows[0], values: [{ ...key, extra: true }, rows[0].values[1]] }] },
    { rows: [], truncated: true }, { rows: Array(21).fill(rows[0]) },
  ]) {
    const bad = new LocalClient(token, async () => reply({ ...matched, ...changed }));
    await assert.rejects(bad.snapshotLookup(page, key), { code: "PROTOCOL_ERROR" });
  }
  const noRequest = new LocalClient(token, async () => assert.fail("invalid lookup should be local"));
  await assert.rejects(noRequest.snapshotLookup(page, { type: "text", value: "1" }), { code: "SNAPSHOT_LOOKUP_KEY" });
  const unbounded = new LocalClient(token, async () => new Response(JSON.stringify(matched) + " ".repeat(256 * 1024)));
  await assert.rejects(unbounded.snapshotLookup(page, key), { code: "PROTOCOL_ERROR" });
  const expired = new LocalClient(token, async () => reply({ error: { code: "SNAPSHOT_EXPIRED" } }, { status: 410 }));
  await assert.rejects(expired.snapshotLookup(page, key), { code: "SNAPSHOT_EXPIRED" });
});

test("pinned lookup agrees with visible matches and still allows a prefix cut short by the byte limit", async () => {
  const key = { type: "text", value: "blue" };
  const row = (value, color = "blue") => ({ values: [{ ...key, value: color }, { type: "int64", value }], multiplicity: "1" });
  const result = {
    ...cut, view_id: view, generation: "1", handle: "30be0679-429d-4008-871f-a04271274c29",
    columns: [{ name: "color", data_type: "text", nullable: false }, { name: "n", data_type: "int64", nullable: false }],
    total_rows: "5", total_multiplicity: "6",
  };
  const middle = { ...result, rows: [row("2"), row("4")], offset: "1", next_cursor: "30be0679-429d-4008-871f-a04271274c2a" };
  const all = { ...middle, offset: "0", next_cursor: null,
    rows: [row("1"), ...middle.rows, row("5"), { ...row("6", "red"), multiplicity: "2" }] };
  const lookup = (page, rows, truncated = false) => new LocalClient(token, async () =>
    reply({ ...result, rows, truncated })).snapshotLookup(page, key);
  const matches = [row("1"), row("2"), row("4"), row("5")];
  assert.deepEqual((await lookup(middle, matches)).rows, matches);
  assert.deepEqual((await lookup(all, matches)).rows, matches);
  for (const page of [middle, all]) {
    for (const prefix of [[row("1")], [row("1"), row("2")]]) {
      assert.deepEqual((await lookup(page, prefix, true)).rows, prefix);
    }
    for (const [rows, truncated] of [
      [[], false], [[row("2")], false], [[row("4")], true], [[row("2"), row("3")], true],
      [[{ ...row("2"), multiplicity: "2" }, row("4")], false],
    ]) await assert.rejects(lookup(page, rows, truncated), { code: "PROTOCOL_ERROR" });
  }
  await assert.rejects(lookup(all, [...matches, { ...row("6"), multiplicity: "2" }]), { code: "PROTOCOL_ERROR" });
  await assert.rejects(lookup(all, matches, true), { code: "PROTOCOL_ERROR" });
  await assert.rejects(lookup(middle, [row("-1"), ...matches.slice(0, 3)]), { code: "PROTOCOL_ERROR" });
  const last = { ...all, offset: "4", rows: all.rows.slice(-1) };
  const prefix = matches.slice(0, 3);
  assert.deepEqual((await lookup(middle, prefix, true)).rows, prefix);
  assert.deepEqual((await lookup(last, prefix, true)).rows, prefix);
  await assert.rejects(lookup(last, matches, true), { code: "PROTOCOL_ERROR" });
  await assert.rejects(lookup(last, [{ ...row("5"), multiplicity: "2" }]), { code: "PROTOCOL_ERROR" });
});

test("a single-column pinned lookup cannot have a second distinct matching row", async () => {
  const key = { type: "int64", value: "7" };
  const result = { ...cut, view_id: view, generation: "1", handle: "30be0679-429d-4008-871f-a04271274c29",
    columns: [{ name: "n", data_type: "int64", nullable: false }], total_rows: "3", total_multiplicity: "4" };
  const page = { ...result, offset: "0", next_cursor: "30be0679-429d-4008-871f-a04271274c2a",
    rows: [{ values: [{ ...key, value: "1" }], multiplicity: "1" }] };
  const rows = [{ values: [key], multiplicity: "2" }];
  const lookup = (truncated) => new LocalClient(token, async () => reply({ ...result, rows, truncated })).snapshotLookup(page, key);
  assert.deepEqual((await lookup(false)).rows, rows);
  await assert.rejects(lookup(true), { code: "PROTOCOL_ERROR" });
});

test("fixed-scale snapshots accept precise values and reject malformed decimal cells", async () => {
  const type = "decimal(38,6)";
  const exact = "99999999999999999999999999999999.123456";
  const result = {
    ...snapshot,
    columns: [{ name: "avg", data_type: type, nullable: true }],
    rows: [{ values: [{ type, value: exact }], multiplicity: "1" }],
  };
  assert.deepEqual(await new LocalClient(token, async () => reply(result)).snapshot(view, cut), result);
  for (const value of [1.234567, "-0.000000", "1.2345678", "1.234567\n", "1e0", "0.0"]) {
    const response = { ...result, rows: [{ values: [{ type, value }], multiplicity: "1" }] };
    await assert.rejects(new LocalClient(token, async () => reply(response)).snapshot(view, cut), /PROTOCOL_ERROR/);
  }
});

test("timestamp snapshots retain the complete signed microsecond range", async () => {
  const type = "timestamp_utc";
  const result = { ...snapshot,
    columns: [{ name: "time", data_type: type, nullable: true }],
    rows: [{ values: [{ type, value: "-9223372036854775808" }], multiplicity: "1" }],
  };
  assert.deepEqual(await new LocalClient(token, async () => reply(result)).snapshot(view, cut), result);
  for (const value of [1700000000000000, "0.1", "1\n", "9223372036854775808", "1970-01-01T00:00:00Z"]) {
    const response = { ...result, rows: [{ values: [{ type, value }], multiplicity: "1" }] };
    await assert.rejects(new LocalClient(token, async () => reply(response)).snapshot(view, cut), /PROTOCOL_ERROR/);
  }
});
