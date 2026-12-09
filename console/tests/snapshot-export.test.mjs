import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { LocalClient } from "../src/client.ts";
import { collectSnapshotExport, createSnapshotCsv } from "../src/snapshot-export.ts";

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

async function verifiedCsvFixture() {
  const columns = [
    { name: "rowvane_multiplicity", data_type: "text", nullable: true },
    { name: "rowvane_multiplicity_", data_type: "decimal(28,2)", nullable: false },
    { name: 'quote"', data_type: "bool", nullable: false },
  ];
  const text = [null, "\\N", 'éZürich, "a"\r\n東京'];
  const multiplicities = ["9007199254740993", "2", "1"];
  const pinned = { ...page, columns, total_rows: "3", total_multiplicity: "9007199254740996" };
  const bytes = encode({ ...header, columns, total_rows: pinned.total_rows, total_multiplicity: pinned.total_multiplicity }) +
    text.map((value, index) => encode({ kind: "row", values: [
      { type: "text", value }, { type: "decimal(28,2)", value: "12345678901234567890.34" }, { type: "bool", value: index === 0 },
    ], multiplicity: multiplicities[index] })).join("");
  const done = { ...completion(bytes), total_rows: pinned.total_rows, total_multiplicity: pinned.total_multiplicity };
  return collectSnapshotExport(stream(bytes + encode(done)), pinned);
}

test("verified CSV matches the native header, quoting, null, and exact decimal conventions", async () => {
  const verified = await verifiedCsvFixture();
  const expected = 'rowvane_multiplicity,rowvane_multiplicity_,"quote""",rowvane_multiplicity__\r\n' +
    '\\N,12345678901234567890.34,true,9007199254740993\r\n' +
    '\\\\N,12345678901234567890.34,false,2\r\n' +
    '"éZürich, ""a""\r\n東京",12345678901234567890.34,false,1\r\n';
  const limit = Buffer.byteLength(expected);
  assert.equal(await (await createSnapshotCsv(verified, undefined, limit)).text(), expected);
  await assert.rejects(createSnapshotCsv(verified, undefined, limit - 1), { code: "CSV_LIMIT" });
});

test("CSV conversion can be cancelled without affecting the verified original", async () => {
  const verified = await verifiedCsvFixture();
  const controller = new AbortController();
  const conversion = createSnapshotCsv(verified, controller.signal);
  controller.abort();
  await assert.rejects(conversion, { name: "AbortError" });
  assert.ok((await verified.data.text()).includes("9007199254740993"));
});

test("verified CSV keeps a long row intact across byte and output chunks", async () => {
  const pinned = { ...page, total_rows: "1", total_multiplicity: "1" };
  const exportHeader = encode({ ...header, total_rows: "1", total_multiplicity: "1" });
  const prefix = '{"kind":"row","values":[{"type":"text","value":"';
  const literal = "a".repeat(65_535 - Buffer.byteLength(exportHeader + prefix)) + '東京,"a"\n';
  const row = { kind: "row", values: [{ type: "text", value: literal }], multiplicity: "1" };
  const payload = exportHeader + encode(row);
  const done = { ...completion(payload), total_rows: "1", total_multiplicity: "1" };
  const verified = await collectSnapshotExport(stream(payload + encode(done)), pinned);
  const csv = await createSnapshotCsv(verified);
  assert.equal(await csv.text(), `city,rowvane_multiplicity\r\n"${literal.replaceAll('"', '""')}",1\r\n`);
});
