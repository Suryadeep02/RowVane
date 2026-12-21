import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { LocalClient, sourceReadinessContinues } from "../src/client.ts";

const token = "a".repeat(64);
const cut = {
  instance_id: "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  run_id: "30be0679-429d-4008-871f-a04271274c28",
  published_commit: "18446744073709551615",
};
const source = {
  source_id: "11111111-1111-4111-8111-111111111111",
  table_id: "33333333-3333-4333-8333-333333333333",
  schema_version: "2",
  epoch: "1",
  mode: "arrival_order",
  retention: "keep_rows",
  partitions: [
    { partition: 0, high_water: "9007199254740999", control_sequence: "0", partition_ended: false },
    { partition: 1, high_water: "14", control_sequence: "2", partition_ended: true },
  ],
};
const next = {
  ...source,
  source_id: "22222222-2222-4222-8222-222222222222",
  table_id: "44444444-4444-4444-8444-444444444444",
  mode: "versioned",
  retention: "window_only",
};

test("source inventory authenticates a read and preserves exact counters", async () => {
  for (const sources of [[], [source, next]]) {
    const client = new LocalClient(token, async (path, init) => {
      assert.equal(path, "/api/v1/sources");
      assert.equal(init.method, "GET");
      assert.equal(init.headers.Authorization, "Bearer " + token);
      assert.equal(init.body, undefined);
      return Response.json({ ...cut, sources });
    });
    assert.deepEqual(await client.sourceInventory(cut), { ...cut, sources });
  }
});

test("negotiated source key capacity covers every versioned feed at the inventory cut", async () => {
  const capacity = { source_id: next.source_id, retained_keys: "99999", key_limit: "100000", remaining_keys: "1" };
  const valid = { ...cut, sources: [source, next], key_capacity: [capacity] };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/sources?key-capacity=yes");
    assert.equal(init.method, "GET");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    return Response.json(valid);
  });
  assert.deepEqual(await client.sourceInventory(cut, undefined, true), valid);
  for (const value of [
    { ...valid, key_capacity: [] }, { ...valid, key_capacity: [capacity, capacity] },
    { ...valid, key_capacity: [{ ...capacity, source_id: source.source_id }] },
    { ...valid, key_capacity: [{ ...capacity, retained_keys: "100001", remaining_keys: "0" }] },
    { ...valid, key_capacity: [{ ...capacity, remaining_keys: "2" }] },
    { ...valid, key_capacity: [{ ...capacity, key_limit: "0" }] },
  ]) {
    const invalid = new LocalClient(token, async () => Response.json(value));
    await assert.rejects(invalid.sourceInventory(cut, undefined, true), { code: "PROTOCOL_ERROR" });
  }
  await assert.rejects(new LocalClient(token, async () => Response.json({ ...cut, sources: [source, next] }))
    .sourceInventory(cut, undefined, true), { code: "PROTOCOL_ERROR" });
});

test("negotiated inventory accepts the maximum supported number of sources and partitions", async () => {
  const makeId = (number) => "48900000-0000-4000-8000-" + String(number).padStart(12, "0");
  const max = "18446744073709551615";
  const sources = Array.from({ length: 32 }, (_, index) => ({
    source_id: makeId(index + 1), table_id: makeId(index + 40), epoch: max, schema_version: max,
    mode: "versioned", retention: "window_only",
    partitions: Array.from({ length: 32 }, (_, partition) => ({
      partition, high_water: max, partition_ended: false, control_sequence: max,
    })),
  }));
  const key_capacity = sources.map(({ source_id }) => ({ source_id, retained_keys: "100000", key_limit: "100000", remaining_keys: "0" }));
  const document = { ...cut, published_commit: max, sources, key_capacity, lineage: { kind: "released", authority_epoch: makeId(80) } };
  assert.ok(JSON.stringify(document).length > 128 * 1024);
  const client = new LocalClient(token, async () => Response.json(document));
  assert.deepEqual((await client.sourceInventory(cut, undefined, true)).key_capacity, key_capacity);
});

test("source inventory rejects wrong cuts, extra payloads, and impossible source positions", async () => {
  const good = { ...cut, sources: [source] };
  for (const reply of [
    { ...good, instance_id: next.source_id },
    { ...good, run_id: next.source_id },
    { ...good, published_commit: "1" },
    { ...good, sources: Array(33).fill(source) },
    { ...good, sources: [next, source] },
    { ...good, sources: [source, { ...next, table_id: source.table_id }] },
    { ...good, sources: [{ ...source, retention: "window_only" }] },
    { ...good, sources: [{ ...source, epoch: "01" }] },
    { ...good, sources: [{ ...source, partitions: [] }] },
    { ...good, sources: [{ ...source, partitions: Array(33).fill(source.partitions[0]) }] },
    { ...good, sources: [{ ...source, partitions: [source.partitions[1]] }] },
    { ...good, sources: [{ ...source, partitions: [{ ...source.partitions[0], high_water: 1 }] }] },
    { ...good, sources: [{ ...source, partitions: [{ ...source.partitions[0], latest_receipt: {} }] }] },
  ]) {
    const client = new LocalClient(token, async () => Response.json(reply));
    await assert.rejects(client.sourceInventory(cut), { code: "PROTOCOL_ERROR" });
  }
});

test("source inventory cancels a response larger than the local inventory bound", async () => {
  let cancelled = false;
  const body = new ReadableStream({
    start(controller) { controller.enqueue(new Uint8Array(128 * 1024 + 1)); },
    cancel() { cancelled = true; },
  });
  const client = new LocalClient(token, async () => new Response(body));
  await assert.rejects(client.sourceInventory(cut), { code: "PROTOCOL_ERROR" });
  assert.equal(cancelled, true);
});

const timestamp = (value) => ({ type: "timestamp_utc", value });
const advance = {
  source_id: source.source_id,
  epoch: source.epoch,
  partition: 0,
  sequence: "9007199254740999",
  expected_offset: "9007199254741000",
  action: { op: "advance_watermark", watermark: timestamp("-9223372036854775808") },
};
const beforeAdvance = { ...cut, published_commit: "9007199254741001" };
const afterAdvance = { ...cut, published_commit: "9007199254741002" };
const advanced = {
  ...afterAdvance, source_id: advance.source_id, partition: advance.partition, sequence: advance.sequence,
  outcome: "committed", commit_id: afterAdvance.published_commit, replayed_receipt: false,
  receipt: { commit: afterAdvance.published_commit },
};

test("advancing a watermark sends exact typed counters and checks fresh and replayed receipts", async () => {
  for (const reply of [advanced, {
    ...advanced, ...cut, replayed_receipt: true,
  }]) {
    const client = new LocalClient(token, async (path, init) => {
      assert.equal(path, "/api/v1/source-controls");
      assert.equal(init.method, "POST");
      assert.equal(init.headers.Authorization, "Bearer " + token);
      assert.equal(init.body, JSON.stringify(advance));
      return Response.json(reply);
    });
    assert.equal((await client.applySourceControl(advance, reply.replayed_receipt ? cut : beforeAdvance)).commit_id,
      advanced.commit_id);
  }
});

test("watermark changes reject a mismatched run, position, cut or receipt", async () => {
  for (const reply of [
    { ...advanced, run_id: next.source_id },
    { ...advanced, instance_id: next.source_id },
    { ...advanced, source_id: next.source_id },
    { ...advanced, partition: 1 },
    { ...advanced, sequence: "9007199254741000" },
    { ...advanced, outcome: "rejected" },
    { ...advanced, commit_id: "9007199254741003", receipt: { commit: "9007199254741003" } },
    { ...advanced, commit_id: beforeAdvance.published_commit, receipt: { commit: beforeAdvance.published_commit } },
    { ...advanced, receipt: { commit: beforeAdvance.published_commit } },
    { ...advanced, replayed_receipt: "false" },
  ]) {
    const client = new LocalClient(token, async () => Response.json(reply));
    await assert.rejects(client.applySourceControl(advance, beforeAdvance), { code: "PROTOCOL_ERROR" });
  }
});

test("checking partition finalization binds the exact guarded request and published cut", async () => {
  const request = { ...advance, action: { op: "end_partition" } };
  const canonical = `{"action":{"op":"end_partition"},"epoch":"1","expected_offset":"${request.expected_offset}","partition":0,"sequence":"${request.sequence}","source_id":"${request.source_id}"}`;
  const request_sha256 = createHash("sha256").update(canonical).digest("hex");
  const projection = { partition_ended: true, clock: { watermark: timestamp("140"), complete: false }, retired_rows: "0" };
  const preview = { ...beforeAdvance, authority_epoch: null, source_id: request.source_id, epoch: request.epoch, sequence: request.sequence,
    partition: 0, expected_offset: request.expected_offset, request_sha256, state: "would_commit", receipt_commit: null, projection };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/source-controls/check");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.deepEqual(JSON.parse(init.body), { expected: beforeAdvance, request });
    return Response.json(preview);
  });
  assert.deepEqual(await client.checkSourceControl(request, beforeAdvance), preview);
  const relay = (reply) => new LocalClient(token, async () => Response.json(reply));
  await assert.rejects(relay(preview).checkSourceControl(advance, beforeAdvance), { code: "PROTOCOL_ERROR" });
  for (const invalid of [
    { ...preview, request_sha256: "a".repeat(64) },
    { ...preview, expected_offset: "0" },
    { ...preview, partition: 1 },
    { ...preview, authority_epoch: next.source_id },
    { ...preview, published_commit: afterAdvance.published_commit },
    { ...preview, projection: { ...projection, partition_ended: false } },
    { ...preview, projection: { ...projection, retired_rows: "00" } },
    { ...preview, projection: { ...projection, clock: { ...projection.clock, malformed: 1 } } },
    { ...preview, receipt_commit: beforeAdvance.published_commit },
  ]) await assert.rejects(relay(invalid).checkSourceControl(request, beforeAdvance), { code: "PROTOCOL_ERROR" });
  const { projection: _removed, ...retained } = preview;
  const replay = { ...retained, state: "already_committed", receipt_commit: beforeAdvance.published_commit };
  assert.deepEqual(await relay(replay).checkSourceControl(request, beforeAdvance), replay);
});

test("confirmed finalization sends a frozen checked cut and only accepts a valid commit or retained retry", async () => {
  const request = { ...advance, action: { op: "end_partition" } };
  const checked = { ...beforeAdvance, authority_epoch: null };
  const initial = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/source-controls/finalize");
    assert.deepEqual(JSON.parse(init.body), { expected: beforeAdvance, authority_epoch: null, request });
    return Response.json(advanced);
  });
  assert.equal((await initial.applySourceControl(request, beforeAdvance, undefined, checked)).commit_id, advanced.commit_id);
  await assert.rejects(initial.applySourceControl(request, beforeAdvance), { code: "SOURCE_CONTROL_CHECK_MISMATCH" });
  await assert.rejects(initial.applySourceControl(request, beforeAdvance, undefined,
    { ...checked, authority_epoch: next.source_id }), { code: "SOURCE_CONTROL_CHECK_AUTHORITY_CHANGED" });
  const afterRestart = { ...cut, run_id: next.source_id };
  const reconnect = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/source-controls/finalize");
    assert.deepEqual(JSON.parse(init.body), { expected: beforeAdvance, authority_epoch: null, request });
    return Response.json({ ...advanced, ...afterRestart, replayed_receipt: true });
  });
  assert.equal((await reconnect.applySourceControl(request, afterRestart, undefined, checked)).commit_id, advanced.commit_id);
  for (const replayed_receipt of [false, true]) {
    const contradictory = new LocalClient(token, async () => Response.json({
      ...advanced, replayed_receipt, commit_id: "9007199254741003", published_commit: "9007199254741003",
      receipt: { commit: "9007199254741003" },
    }));
    await assert.rejects(contradictory.applySourceControl(request, beforeAdvance, undefined, checked), { code: "PROTOCOL_ERROR" });
  }
});

const rolling = { source_id: source.source_id, epoch: source.epoch, sequence: advance.sequence,
  time: timestamp("9223372036854775807") };
const { partition: _unusedPartition, ...rollingReceipt } = advanced;

test("rolling clock writes use the exact native request and bind the receipt to the active authority", async () => {
  const authority = next.source_id;
  const client = new LocalClient(token, async (path, init) => {
    if (path === "/api/v1/status") return Response.json({ ...beforeAdvance, api_major: 1,
      lifecycle: "ready", capabilities: ["typed_json", "bounded_snapshot", "rolling_windows"], authority_epoch: authority });
    assert.equal(path, "/api/v1/source-clocks");
    assert.equal(init.method, "POST");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.equal(init.headers["X-RowVane-Write-Epoch"], authority);
    assert.equal(init.body, JSON.stringify(rolling));
    return Response.json(rollingReceipt);
  });
  await client.status();
  await assert.rejects(client.advanceRollingClock(rolling, beforeAdvance), { code: "WRITE_EPOCH_REQUIRED" });
  assert.deepEqual(await client.advanceRollingClock(rolling, { ...beforeAdvance, authority_epoch: authority }), {
    ...afterAdvance, commit_id: advanced.commit_id, replayed_receipt: false,
  });
  const replay = new LocalClient(token, async () => Response.json({ ...rollingReceipt, ...cut, replayed_receipt: true }));
  assert.deepEqual(await replay.advanceRollingClock(rolling, cut), { ...cut, commit_id: advanced.commit_id, replayed_receipt: true });
});

test("rolling clocks reject invalid requests and contradictory replay evidence", async () => {
  let sent = 0;
  const client = new LocalClient(token, async () => { sent++; return Response.json(rollingReceipt); });
  for (const input of [
    { ...rolling, source_id: "other" }, { ...rolling, epoch: "0" }, { ...rolling, sequence: "01" },
    { ...rolling, time: timestamp("9223372036854775808") }, { ...rolling, time: timestamp(null) },
    { ...rolling, time: { type: "int64", value: "9" } },
  ]) {
    await assert.rejects(client.advanceRollingClock(input, beforeAdvance), { code: "PROTOCOL_ERROR" });
  }
  assert.equal(sent, 0);
  for (const invalid of [
    { run_id: next.source_id }, { instance_id: next.source_id }, { source_id: next.source_id }, { partition: 0 },
    { sequence: "9007199254741000" }, { outcome: "rejected" }, { receipt: { commit: beforeAdvance.published_commit } },
    { replayed_receipt: null }, { replayed_receipt: true, commit_id: "1", receipt: { commit: "1" } },
    { commit_id: beforeAdvance.published_commit, receipt: { commit: beforeAdvance.published_commit } },
  ]) {
    const source = new LocalClient(token, async () => Response.json({ ...rollingReceipt, ...invalid }));
    await assert.rejects(source.advanceRollingClock(rolling, beforeAdvance), { code: "PROTOCOL_ERROR" });
  }
});

test("clock impact checks bind one saved report to a parsed source request and a current cut", async () => {
  const selected = { view_id: next.source_id, generation: "1" };
  const report_impact = { ...selected, changed_distinct_rows: "2", added_multiplicity: "1", removed_multiplicity: "1" };
  const canonical = `{"epoch":"1","sequence":"${rolling.sequence}","source_id":"${rolling.source_id}","time":{"type":"timestamp_utc","value":"9223372036854775807"}}`;
  const request_sha256 = createHash("sha256").update(canonical).digest("hex");
  const preview = { ...beforeAdvance, source_id: rolling.source_id, epoch: rolling.epoch,
    sequence: rolling.sequence, request_sha256, state: "would_commit", receipt_commit: null, report_impact };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/source-clocks/check");
    assert.deepEqual(JSON.parse(init.body), { expected: beforeAdvance, request: rolling, report_impact: selected });
    return Response.json(preview);
  });
  assert.deepEqual(await client.checkRollingClock(rolling, beforeAdvance, selected), preview);
  const { report_impact: _impact, ...retained } = preview;
  const replay = { ...retained, state: "already_committed", receipt_commit: beforeAdvance.published_commit };
  const respond = (value) => new LocalClient(token, async () => Response.json(value));
  assert.deepEqual(await respond(replay).checkRollingClock(rolling, beforeAdvance, selected), replay);
  const edited = { ...rolling, time: timestamp("9223372036854775806") };
  await assert.rejects(respond(preview).checkRollingClock(edited, beforeAdvance, selected), { code: "PROTOCOL_ERROR" });
  await assert.rejects(respond(replay).checkRollingClock(edited, beforeAdvance, selected), { code: "PROTOCOL_ERROR" });
  for (const invalid of [
    { ...preview, request_sha256: "invalid" }, { ...preview, epoch: "2" }, { ...preview, sequence: "1" },
    { ...preview, published_commit: afterAdvance.published_commit }, { ...preview, report_impact: undefined },
    { ...preview, report_impact: { ...report_impact, generation: "2" } },
    { ...preview, report_impact: { ...report_impact, payload: "extra" } },
    { ...replay, report_impact }, { ...replay, receipt_commit: "1" },
  ]) {
    await assert.rejects(respond(invalid).checkRollingClock(rolling, beforeAdvance, selected), { code: "PROTOCOL_ERROR" });
  }
});

const clockCut = {
  ...cut,
  source_id: source.source_id,
  table_id: source.table_id,
  epoch: source.epoch,
  clock: { watermark: timestamp("-9223372036854775808"), complete: false },
  rolling_clock: { time: timestamp("9223372036854775807"), sequence: "9007199254740999" },
  partitions: [
    { partition: 0, ended: false, watermark: timestamp("-9223372036854775808") },
    { partition: 1, ended: true, watermark: null },
  ],
};

test("source clocks authenticate one read and preserve exact timestamps", async () => {
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/sources/" + source.source_id + "/clocks");
    assert.equal(init.method, "GET");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.equal(init.body, undefined);
    return Response.json({ ...clockCut, request_id: "1" });
  });
  assert.deepEqual(await client.sourceClocks(cut, source), clockCut);
});

test("source clocks refuse a stale cut, wrong identity, or invalid clock state", async () => {
  for (const reply of [
    { ...clockCut, published_commit: "1" },
    { ...clockCut, run_id: next.source_id },
    { ...clockCut, source_id: next.source_id },
    { ...clockCut, table_id: next.table_id },
    { ...clockCut, epoch: "2" },
    { ...clockCut, clock: { watermark: null, complete: false } },
    { ...clockCut, clock: { ...clockCut.clock, complete: true } },
    { ...clockCut, rolling_clock: { time: timestamp("9223372036854775808"), sequence: "1" } },
    { ...clockCut, rolling_clock: { time: timestamp("0"), sequence: "0" } },
    { ...clockCut, partitions: [clockCut.partitions[1]] },
    { ...clockCut, partitions: [...clockCut.partitions].reverse() },
    { ...clockCut, partitions: [{ ...clockCut.partitions[0], receipt: {} }, clockCut.partitions[1]] },
    { ...clockCut, latest_receipt: {} },
  ]) {
    const client = new LocalClient(token, async () => Response.json(reply));
    await assert.rejects(client.sourceClocks(cut, source), { code: "PROTOCOL_ERROR" });
  }
});

test("source clocks cancel a reply above their separate byte bound", async () => {
  let cancelled = false;
  const body = new ReadableStream({
    start(controller) { controller.enqueue(new Uint8Array(8 * 1024 + 1)); },
    cancel() { cancelled = true; },
  });
  const client = new LocalClient(token, async () => new Response(body));
  await assert.rejects(client.sourceClocks(cut, source), { code: "PROTOCOL_ERROR" });
  assert.equal(cancelled, true);
});

test("combined source progress authenticates only the metadata read and retains exact clocks and lineage", async () => {
  const lineage = { kind: "guarded", backup_index_sha256: "f".repeat(64) };
  const clocks = [
    { source_id: source.source_id, clock: { watermark: timestamp("-9223372036854775808"), complete: false } },
    { source_id: next.source_id, clock: { watermark: null, complete: false } },
  ];
  const reply = { ...cut, sources: [source, next], clocks, lineage };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/source-progress");
    assert.equal(init.method, "GET");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.equal(init.body, undefined);
    return Response.json(reply);
  });
  assert.deepEqual(await client.sourceProgress(cut), reply);
});

test("combined source progress rejects malformed, missing, reordered or contradictory clock and lineage fields", async () => {
  const clock = { source_id: source.source_id, clock: { watermark: null, complete: false } };
  const good = { ...cut, sources: [source], clocks: [clock], lineage: { kind: "original" } };
  for (const data of [
    { ...good, lineage: null },
    { ...good, lineage: { kind: "original", authority_epoch: next.source_id } },
    { ...good, lineage: { kind: "guarded", backup_index_sha256: "malformed" } },
    { ...good, clocks: [] },
    { ...good, clocks: [clock, clock] },
    { ...good, clocks: [{ ...clock, source_id: next.source_id }] },
    { ...good, clocks: [{ ...clock, clock: { watermark: null, complete: true } }] },
    { ...good, clocks: [{ ...clock, clock: { watermark: timestamp("9223372036854775808"), complete: false } }] },
    { ...good, clocks: [{ ...clock, clock: { watermark: { type: "int64", value: "1" }, complete: false } }] },
  ]) {
    const client = new LocalClient(token, async () => Response.json(data));
    await assert.rejects(client.sourceProgress(cut), { code: "PROTOCOL_ERROR" });
  }
});

test("source readiness rechecks exact reported values and rejects conflicting states or bindings", async () => {
  const lineage = { kind: "original" };
  const inventory = { ...cut, lineage, sources: [source], clocks: [
    { source_id: source.source_id, clock: { watermark: null, complete: false } },
  ] };
  const requirements = {
    format_version: "2", instance_id: cut.instance_id, lineage,
    positions: [{ source_id: source.source_id, epoch: source.epoch, partition: 0, min_offset: "9007199254741000" }],
    watermarks: [{ source_id: source.source_id, epoch: source.epoch, min_watermark: timestamp("-9007199254740993") }],
  };
  const report = { ...cut, lineage, kind: "rowvane-source-progress-v1", requirements_version: "2", status: "waiting",
    positions: [{ ...requirements.positions[0], table_id: source.table_id,
      high_water: "9007199254740999", partition_ended: false, state: "waiting" }],
    watermarks: [{ ...requirements.watermarks[0], table_id: source.table_id,
      observed_watermark: null, source_complete: false, state: "waiting" }],
  };
  const good = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/source-progress/check");
    assert.equal(init.method, "POST");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.deepEqual(JSON.parse(init.body), requirements);
    return Response.json({ ...cut, report });
  });
  assert.deepEqual(await good.checkSourceRequirements(requirements, inventory), report);
  for (const bad of [
    { ...report, published_commit: "18446744073709551614" },
    { ...report, status: "ready" },
    { ...report, requirements_version: "1" },
    { ...report, positions: [{ ...report.positions[0], table_id: next.table_id }] },
    { ...report, positions: [{ ...report.positions[0], state: "reached" }] },
    { ...report, status: "ready",
      positions: [{ ...report.positions[0], high_water: requirements.positions[0].min_offset, state: "reached" }],
      watermarks: [{ ...report.watermarks[0], observed_watermark: timestamp("0"), state: "reached" }] },
    { ...report, watermarks: [{ ...report.watermarks[0], observed_watermark: timestamp("-9007199254740994") }] },
    { ...report, watermarks: [{ ...report.watermarks[0], min_watermark: timestamp("0") }] },
    { ...report, watermarks: [{ ...report.watermarks[0], observed_watermark: timestamp("0") }] },
    { ...report, lineage: { kind: "guarded", backup_index_sha256: "0".repeat(64) } },
  ]) {
    const client = new LocalClient(token, async () => Response.json({ ...cut, report: bad }));
    await assert.rejects(client.checkSourceRequirements(requirements, inventory), { code: "PROTOCOL_ERROR" });
  }
});

test("rolling readiness preserves exact time and sequence across checked cuts", async () => {
  const lineage = { kind: "original" };
  const observed = { time: timestamp("-9007199254740993"), sequence: "9007199254740993" };
  const latest = { ...cut, published_commit: "18446744073709551615" };
  const earlier = { ...cut, published_commit: "18446744073709551614" };
  const inventory = { ...earlier, lineage, sources: [source],
    clocks: [{ source_id: source.source_id, clock: { watermark: null, complete: false } }],
    rolling_clocks: [{ source_id: source.source_id, rolling_clock: observed }] };
  const required = { source_id: source.source_id, epoch: source.epoch, min_rolling_time: timestamp("-9007199254740992") };
  const input = { format_version: "3", instance_id: cut.instance_id, lineage, positions: [], rolling_clocks: [required] };
  const item = { ...required, table_id: source.table_id, state: "reached",
    observed_clock: { time: required.min_rolling_time, sequence: "9007199254740994" } };
  const report = { ...latest, kind: "rowvane-source-progress-v1", requirements_version: "3", lineage,
    positions: [], rolling_clocks: [item], status: "ready" };
  const client = new LocalClient(token, async (path) => {
    if (path.endsWith("/check")) return Response.json({ ...latest, report });
    assert.equal(path, "/api/v1/source-progress?rolling=yes");
    return Response.json(inventory);
  });
  assert.deepEqual(await client.sourceProgress(earlier, undefined, true), inventory);
  assert.deepEqual(await client.checkSourceRequirements(input, inventory), report);
  for (const bad of [
    { ...item, observed_clock: null },
    { ...item, observed_clock: { ...item.observed_clock, sequence: observed.sequence } },
    { ...item, observed_clock: { ...item.observed_clock, time: timestamp("-9007199254740994") } },
    { ...item, state: "ended_below_threshold" },
    { ...item, min_rolling_time: timestamp("0") },
    { ...item, table_id: next.table_id },
  ]) {
    const relay = new LocalClient(token, async () => Response.json({ ...latest, report: { ...report, rolling_clocks: [bad] } }));
    await assert.rejects(relay.checkSourceRequirements(input, inventory), { code: "PROTOCOL_ERROR" });
  }
  assert.equal(sourceReadinessContinues(report, { ...report, rolling_clocks: [
    { ...item, observed_clock: { ...item.observed_clock, sequence: "9007199254740995" } },
  ] }), false);
});

test("successive readiness reports preserve overlapping observations after the inventory cut advances", () => {
  const original = {
    ...cut, published_commit: "100", lineage: { kind: "original" }, kind: "rowvane-source-progress-v1",
    requirements_version: "2", status: "ready",
    positions: [{ source_id: source.source_id, table_id: source.table_id, epoch: "1",
      partition: 0, min_offset: "9", high_water: "10", partition_ended: true, state: "reached" }],
    watermarks: [{ source_id: next.source_id, table_id: next.table_id, epoch: "1",
      min_watermark: timestamp("-2"), observed_watermark: timestamp("1"), source_complete: true, state: "reached" }],
  };
  assert.equal(sourceReadinessContinues(original, { ...original, published_commit: "101" }), true);
  for (const changed of [
    { ...original, published_commit: "99" },
    { ...original, positions: [{ ...original.positions[0], high_water: "9" }] },
    { ...original, published_commit: "101", positions: [{ ...original.positions[0], partition_ended: false }] },
    { ...original, published_commit: "101", positions: [{ ...original.positions[0], high_water: "11" }] },
    { ...original, published_commit: "101", watermarks: [{ ...original.watermarks[0], source_complete: false }] },
    { ...original, published_commit: "101", watermarks: [{ ...original.watermarks[0], observed_watermark: timestamp("2") }] },
  ]) assert.equal(sourceReadinessContinues(original, changed), false);
  const active = { ...original, positions: [{ ...original.positions[0], partition_ended: false }] };
  assert.equal(sourceReadinessContinues(active, { ...active, published_commit: "101",
    positions: [{ ...active.positions[0], high_water: "11" }] }), true);
});

test("detailed readiness binds scoped partition clocks to both types of requirements", async () => {
  const latest = cut;
  const earlier = { ...cut, published_commit: "18446744073709551614" };
  const lineage = { kind: "original" };
  const scopedSource = { ...source, partitions: source.partitions.map((part) => ({ ...part, partition_ended: false })) };
  const identity = { source_id: source.source_id, epoch: source.epoch };
  const observed = { time: timestamp("80"), sequence: "1" };
  const inventory = { ...earlier, lineage, sources: [scopedSource],
    clocks: [{ source_id: source.source_id, clock: { watermark: null, complete: false } }],
    rolling_clocks: [{ source_id: source.source_id, rolling_clock: observed }] };
  const input = {
    format_version: "3", instance_id: cut.instance_id, lineage,
    positions: [{ ...identity, partition: 0, min_offset: "9007199254741000" }],
    watermarks: [{ ...identity, min_watermark: timestamp("100") }],
    rolling_clocks: [{ ...identity, min_rolling_time: timestamp("110") }],
  };
  const details = {
    ...identity, table_id: source.table_id,
    clock: { watermark: timestamp("90"), complete: false }, rolling_clock: observed,
    partitions: [
      { partition: 0, ended: false, watermark: timestamp("120") },
      { partition: 1, ended: false, watermark: timestamp("90") },
    ],
  };
  const report = {
    ...latest, kind: "rowvane-source-progress-v1", requirements_version: "3", lineage, status: "waiting",
    positions: [{ ...input.positions[0], table_id: source.table_id, partition_ended: false,
      high_water: source.partitions[0].high_water, state: "waiting" }],
    watermarks: [{ ...input.watermarks[0], table_id: source.table_id, state: "waiting",
      observed_watermark: details.clock.watermark, source_complete: false }],
    rolling_clocks: [{ ...input.rolling_clocks[0], table_id: source.table_id, observed_clock: observed, state: "waiting" }],
  };
  const reply = { ...latest, report, partition_details: [details] };
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, "/api/v1/source-progress/check?details=yes");
    assert.equal(init.method, "POST");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.deepEqual(JSON.parse(init.body), input);
    return Response.json(reply);
  });
  assert.deepEqual(await client.diagnoseSourceRequirements(input, inventory), { report, partition_details: [{ ...latest, ...details }] });
  for (const changed of [
    [],
    [{ ...details, published_commit: earlier.published_commit }],
    [{ ...details, table_id: next.table_id }],
    [{ ...details, partitions: details.partitions.slice(0, 1) }],
    [{ ...details, clock: { watermark: timestamp("120"), complete: false } }],
    [{ ...details, rolling_clock: { sequence: "2", time: timestamp("82") } }],
    [{ ...details, partitions: [{ ...details.partitions[0], ended: true }, details.partitions[1]] }],
  ]) {
    const conflicting = new LocalClient(token, async () => Response.json({ ...reply, partition_details: changed }));
    await assert.rejects(conflicting.diagnoseSourceRequirements(input, inventory), { code: "PROTOCOL_ERROR" });
  }
});
