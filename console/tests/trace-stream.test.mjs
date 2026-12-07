import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";
import { TraceDecoder } from "../src/trace-stream.ts";

const cursor = {
  instance_id: "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  run_id: "30be0679-429d-4008-871f-a04271274c28",
  published_commit: "9007199254740999",
  sequence: "3",
};
const record = {
  instance_id: cursor.instance_id, run_id: cursor.run_id, commit_id: "9007199254741000",
  event_sequence: "4", kind: "data_committed", view_generation: "1",
  trace: {
    schema_version: "1", build_version: "0.1.0", build_sha256: "a".repeat(64), request_id: "11",
    work_units: "9007199254740999", staged_bytes_estimate: "8192",
    synchronized_elapsed_us: "209", published_elapsed_us: "218",
    operation_count: "3", changed_key_count: "2",
  },
};
const encoder = new TextEncoder();
const encode = (value) => encoder.encode(JSON.stringify(value) + "\n");

test("fragmented event records preserve exact cursor and point metrics", () => {
  const next = { ...record, event_sequence: "5", commit_id: "9007199254741001", kind: "view_registered", trace: undefined };
  const decoder = new TraceDecoder(cursor);
  const initial = encode(record);
  assert.deepEqual([...decoder.push(initial.subarray(0, 27))], []);
  const joined = new Uint8Array(initial.length - 27 + encode(next).length);
  joined.set(initial.subarray(27));
  joined.set(encode(next), initial.length - 27);
  const received = [...decoder.push(joined)];
  assert.deepEqual(received, [record, { ...next, trace: undefined }]);
  assert.deepEqual(decoder.cursor, { ...cursor, published_commit: "9007199254741001", sequence: "5" });
  decoder.finish();
});

test("wrong identity, invalid phase order and unknown trace versions fail explicitly", () => {
  for (const invalid of [
    { ...record, instance_id: record.run_id },
    { ...record, run_id: record.instance_id },
    { ...record, trace: { ...record.trace, schema_version: "2" } },
    { ...record, trace: { ...record.trace, published_elapsed_us: "208" } },
    { ...record, trace: { ...record.trace, work_units: 9007199254741000 } },
  ]) {
    assert.throws(() => [...new TraceDecoder(cursor).push(encode(invalid))], { code: "PROTOCOL_ERROR" });
  }
});

test("skipped, repeated and explicit gap frames require a new coherent cursor", () => {
  for (const gap of [
    { ...record, event_sequence: "5" },
    { ...record, event_sequence: "3" },
    { ...record, commit_id: "9007199254741001" },
    { ...record, view_generation: undefined },
    { ...record, view_generation: "2" },
    { kind: "resnapshot_required", code: "RESNAPSHOT_REQUIRED" },
  ]) {
    const decoder = new TraceDecoder(cursor);
    assert.throws(() => [...decoder.push(encode(gap))], { code: "RESNAPSHOT_REQUIRED" });
    assert.deepEqual(decoder.cursor, cursor);
  }
});

test("a trace line has a hard byte cap and cannot finish mid-frame", () => {
  const ready = new TraceDecoder(cursor);
  const body = JSON.stringify(record).padEnd(16_384, " ") + "\n";
  assert.equal([...ready.push(encoder.encode(body))].length, 1);
  const excess = new TraceDecoder(cursor);
  assert.throws(() => [...excess.push(new Uint8Array(16_385).fill(0x20))], { code: "PROTOCOL_ERROR" });
  const partial = new TraceDecoder(cursor);
  assert.deepEqual([...partial.push(encode(record).subarray(0, 100))], []);
  assert.throws(() => partial.finish(), { code: "PROTOCOL_ERROR" });
});

test("view lifecycle events keep the affected identity and mark a generation boundary", () => {
  const view = "33333333-3333-4333-8333-333333333333";
  const changed = { ...record, kind: "generation_changed", code: "GENERATION_CHANGED", view_id: view, view_generation: "2" };
  const built = { ...record, kind: "view_built", view_id: view };
  assert.deepEqual([...new TraceDecoder(cursor).push(encode(changed))], [changed]);
  assert.deepEqual([...new TraceDecoder(cursor).push(encode(built))], [built]);
  for (const bad of [{ ...changed, code: undefined }, { ...changed, view_id: "wrong" }, { ...changed, view_generation: "1" }]) {
    assert.throws(() => [...new TraceDecoder(cursor).push(encode(bad))], { code: "PROTOCOL_ERROR" });
  }
});

test("stream authentication stays in headers and a rejected cursor is explicit", async () => {
  const token = "a".repeat(64);
  const cancel = new AbortController();
  const client = new LocalClient(token, async (path, init) => {
    assert.equal(path, `/api/v1/events?run_id=${cursor.run_id}&after=3`);
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.equal(init.credentials, "omit");
    assert.equal(init.redirect, "error");
    assert.equal(init.signal, cancel.signal);
    return new Response(encode(record), { headers: { "Content-Type": "application/x-ndjson" } });
  });
  const reader = (await client.streamEvents(cursor, cancel.signal)).getReader();
  assert.deepEqual((await reader.read()).value, encode(record));
  await reader.cancel();
  const rejected = new LocalClient(token, async () => Response.json({ error: { code: "RESNAPSHOT_REQUIRED" } }, { status: 409 }));
  await assert.rejects(rejected.streamEvents(cursor), { code: "RESNAPSHOT_REQUIRED" });
  const pending = new LocalClient(token, async (_path, init) => new Promise((_resolve, reject) =>
    init.signal.addEventListener("abort", () => reject(init.signal.reason), { once: true })));
  const request = pending.streamEvents(cursor, cancel.signal);
  cancel.abort();
  await assert.rejects(request, { name: "AbortError" });
});
