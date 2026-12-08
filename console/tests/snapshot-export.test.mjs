import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { LocalClient } from "../src/client.ts";
import { collectSnapshotExport } from "../src/snapshot-export.ts";

const handle = "30be0679-429d-4008-871f-a04271274c29";
const cut = {
  instance_id: "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  run_id: "30be0679-429d-4008-871f-a04271274c28",
  view_id: "2d6f549d-f544-43bb-85a3-0cafbf928bb8",
  published_commit: "25", generation: "2", total_rows: "2", total_multiplicity: "4",
};
const columns = [{ name: "city", data_type: "text", nullable: true }];
const page = { ...cut, columns, handle };
const format = "rowvane-results-v1";
const encode = (document) => JSON.stringify(document) + "\n";
const header = { ...cut, format, kind: "header", columns };
const rows = [
  { kind: "row", values: [{ type: "text", value: null }], multiplicity: "3" },
  { kind: "row", values: [{ type: "text", value: "Zürich\n東京" }], multiplicity: "1" },
];
const data = encode(header) + rows.map(encode).join("");
const completion = (text) => ({ ...cut, kind: "complete", format,
  bytes: String(Buffer.byteLength(text)), sha256: createHash("sha256").update(text).digest("hex") });

function stream(value) {
  const bytes = new TextEncoder().encode(value);
  return new ReadableStream({ start(controller) {
    for (let offset = 0; offset < bytes.length; offset += 13) controller.enqueue(bytes.slice(offset, offset + 13));
    controller.close();
  } });
}

test("exports original UTF-8 bytes after checking the pinned identity, length, count and digest", async () => {
  const manifest = completion(data);
  const client = new LocalClient("a".repeat(64), async (path, init) => {
    assert.equal(path, `/api/v1/snapshot-handles/${handle}/export`);
    assert.equal(init.method, "GET");
    return new Response(stream(data + encode(manifest)), { headers: { "Content-Type": "application/x-ndjson" } });
  });
  const result = await collectSnapshotExport(await client.snapshotExportStream(page), page);
  assert.equal(await result.data.text(), data);
  assert.deepEqual(result.manifest, manifest);
});

test("export sends plaintext consent only on a confirmed request", async () => {
  const seen = [];
  const client = new LocalClient("a".repeat(64), async (_, init) => {
    seen.push(new Headers(init.headers).get("X-RowVane-Plaintext-Export"));
    return new Response(stream(data), { headers: { "Content-Type": "application/x-ndjson" } });
  });
  await client.snapshotExportStream(page);
  await client.snapshotExportStream(page, undefined, true);
  assert.deepEqual(seen, [null, "yes"]);
});

test("truncated, re-ordered, mixed-cut, incomplete and over-limit exports produce no download", async () => {
  const manifest = completion(data);
  const onlyOne = encode(header) + encode(rows[0]);
  const rehashedInvalid = [
    [rows[1], rows[0]],
    [rows[0], { ...rows[0], multiplicity: "1" }],
    [{ ...rows[0], kind: "status" }, rows[1]],
    [rows[0], { ...rows[1], values: [{ type: "int64", value: "1" }] }],
    [rows[0], { ...rows[1], multiplicity: "2" }],
  ].map((records) => {
    const altered = encode(header) + records.map(encode).join("");
    return altered + encode(completion(altered));
  });
  for (const bytes of [data, data + encode(manifest).slice(0, -1),
    encode(header) + rows.toReversed().map(encode).join("") + encode(manifest),
    data + encode({ ...manifest, generation: "3" }),
    onlyOne + encode(completion(onlyOne)), ...rehashedInvalid]) {
    await assert.rejects(collectSnapshotExport(stream(bytes), page), { code: "EXPORT_INCOMPLETE" });
  }
  await assert.rejects(collectSnapshotExport(stream(data + encode({ kind: "incomplete", code: "SNAPSHOT_EXPIRED" })), page),
    { code: "SNAPSHOT_EXPIRED" });
  await assert.rejects(collectSnapshotExport(stream(data + encode(manifest)), page, 10), { code: "EXPORT_LIMIT" });
});

test("export row ordering follows Unicode scalar order for TEXT", async () => {
  const ordered = encode(header) + ["\ue000", "\u{10000}"].map((value) =>
    encode({ kind: "row", values: [{ type: "text", value }], multiplicity: "2" })).join("");
  assert.equal(await (await collectSnapshotExport(stream(ordered + encode(completion(ordered))), page)).data.text(), ordered);
});

test("export row ordering compares exact decimals and UTC microseconds", async () => {
  for (const [type, values] of [
    ["decimal(38,2)", ["-12.34", "-2.34"]],
    ["decimal(38,2)", ["2.34", "12.34"]],
    ["timestamp_utc", ["-9223372036854775808", "9223372036854775807"]],
    ["timestamp_utc", ["-2", "-1"]],
    ["timestamp_utc", ["2", "11"]],
  ]) {
    const columns = [{ name: "value", data_type: type, nullable: false }];
    const pinnedPage = { ...page, columns };
    const document = (ordered) => encode({ ...header, columns }) + ordered.map((value) =>
      encode({ kind: "row", values: [{ type, value }], multiplicity: "2" })).join("");
    const ordered = document(values);
    const result = await collectSnapshotExport(stream(ordered + encode(completion(ordered))), pinnedPage);
    assert.equal(await result.data.text(), ordered);
    const unordered = document(values.toReversed());
    await assert.rejects(collectSnapshotExport(stream(unordered + encode(completion(unordered))), pinnedPage),
      { code: "EXPORT_INCOMPLETE" });
  }
});
