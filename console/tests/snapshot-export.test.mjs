import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { LocalClient } from "../src/client.ts";
import { collectSnapshotExport, createSnapshotCsv } from "../src/snapshot-export.ts";
import * as snapshots from "../src/snapshot-export.ts";

const handle = "30be0679-429d-4008-871f-a04271274c29";
const cut = {
  instance_id: "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  run_id: "30be0679-429d-4008-871f-a04271274c28",
  view_id: "2d6f549d-f544-43bb-85a3-0cafbf928bb8",
  published_commit: "25", generation: "2", total_rows: "2", total_multiplicity: "4",
};
const columns = [{ name: "city", data_type: "text", nullable: true }];
const page = { ...cut, columns, handle, offset: "0", rows: [] };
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

async function verifiedSeries(values, type = "decimal(38,2)") {
  const columns = [{ name: "time", data_type: "timestamp_utc", nullable: true }, { name: "measure", data_type: type, nullable: true }];
  const seriesRows = values.map(([time, amount, multiplicity = "1"]) => ({ kind: "row", values: [
    { type: "timestamp_utc", value: time }, { type, value: amount },
  ], multiplicity }));
  const seriesCut = { ...cut, total_rows: String(seriesRows.length),
    total_multiplicity: String(seriesRows.reduce((total, entry) => total + BigInt(entry.multiplicity), 0n)) };
  const body = encode({ ...seriesCut, format, kind: "header", columns }) + seriesRows.map(encode).join("");
  const manifest = { ...completion(body), ...seriesCut };
  return collectSnapshotExport(stream(body + encode(manifest)), { ...page, ...seriesCut, columns, rows: seriesRows.slice(0, 2) });
}

test("the verified overview retains endpoints and exact extrema from every occupied time bucket", async () => {
  const values = Array.from({ length: 100 }, (_, index) => [String(index - 50), "1.00"]);
  values[3][1] = "9007199254740993.01";
  values[94][1] = "-9007199254740993.02";
  const verified = await verifiedSeries(values);
  const before = await verified.data.text();
  const result = await snapshots.inspectSnapshotTimeSeries(verified, 1);
  assert.equal(result.scannedRows, "100");
  assert.equal(result.chart.kind, "time");
  assert.ok(result.chart.points.length <= 48);
  assert.equal(result.chart.points[0].dimension, "-50");
  assert.equal(result.chart.points.at(-1).dimension, "49");
  assert.equal(result.chart.minimum, "-9007199254740993.02");
  assert.equal(result.chart.maximum, "9007199254740993.01");
  for (let index = 0; index < 23; index++) {
    const bucket = values.filter(([time]) => Math.min(22, Math.floor((Number(time) + 50) * 23 / 99)) === index);
    const minimum = bucket.reduce((prior, row) => prior === undefined || BigInt(row[1].replace(".", "")) < BigInt(prior[1].replace(".", "")) ? row : prior, undefined);
    const maximum = bucket.reduce((prior, row) => prior === undefined || BigInt(row[1].replace(".", "")) > BigInt(prior[1].replace(".", "")) ? row : prior, undefined);
    assert.ok(result.chart.points.some((point) => point.dimension === minimum[0]));
    assert.ok(result.chart.points.some((point) => point.dimension === maximum[0]));
  }
  assert.equal(await verified.data.text(), before);
});

test("the overview handles exact extreme timestamps, sparse buckets and one-point results", async () => {
  const values = [["-9223372036854775808", "-2"], ["0", "2"], ["9223372036854775807", "-1"]];
  const overview = await snapshots.inspectSnapshotTimeSeries(await verifiedSeries(values, "int128"), 1);
  assert.deepEqual(overview.chart.points.map((point) => point.dimension), values.map(([time]) => time));
  assert.equal(overview.chart.points[0].time, 0);
  assert.equal(overview.chart.points.at(-1).time, 100);
  const single = await snapshots.inspectSnapshotTimeSeries(await verifiedSeries([["-1", "0.00"]]), 1);
  assert.equal(single.chart.points[0].time, 50);
  assert.equal(single.chart.points[0].position, 50);
  assert.equal(single.chart.points[0].label, "1969-12-31T23:59:59.999999Z");
});

test("a pinned time overview refuses NULLs, repeated time, non-unit rows, wrong axes and forged export provenance", async () => {
  for (const [values, expected] of [
    [[], "empty"], [[[null, "1.00"]], "dimension"], [[["0", null]], "metric"],
    [[["0", "1.00"], ["0", "2.00"]], "duplicate"], [[["0", "1.00", "2"]], "multiplicity"],
  ]) assert.deepEqual(await snapshots.inspectSnapshotTimeSeries(await verifiedSeries(values), 1), { error: expected });
  const verified = await verifiedSeries([["0", "1.00"]]);
  assert.deepEqual(await snapshots.inspectSnapshotTimeSeries(verified, 0), { error: "axes" });
  await assert.rejects(snapshots.inspectSnapshotTimeSeries({ ...verified, data: new Blob([await verified.data.text()]) }, 1), { code: "EXPORT_INCOMPLETE" });
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(snapshots.inspectSnapshotTimeSeries(verified, 1, controller.signal));
});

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

test("an internally consistent export must agree exactly with all displayed pinned rows", async () => {
  const original = data + encode(completion(data));
  const different = data.replace("Zürich", "Münich");
  assert.equal(Buffer.byteLength(different), Buffer.byteLength(data));
  const forged = different + encode(completion(different));
  for (const pinned of [{ ...page, rows }, { ...page, offset: "1", rows: [rows[1]] }]) {
    await assert.rejects(collectSnapshotExport(stream(forged), pinned), { code: "EXPORT_INCOMPLETE" });
    await assert.rejects(snapshots.collectSnapshotRows(stream(forged), pinned, 10_000), { code: "EXPORT_INCOMPLETE" });
    assert.equal(await (await collectSnapshotExport(stream(original), pinned)).data.text(), data);
  }
  const movedWeight = encode(header) + rows.map((row) => encode({ ...row, multiplicity: "2" })).join("");
  await assert.rejects(collectSnapshotExport(stream(movedWeight + encode(completion(movedWeight))),
    { ...page, offset: "1", rows: [rows[1]] }), { code: "EXPORT_INCOMPLETE" });
});

test("v1 exports reject unknown and duplicate fields even with correct cut, totals and digest", async () => {
  const manifest = completion(data);
  for (const line of [
    encode({ ...manifest, write_lineage: null }),
    encode({ ...manifest, extra: "field" }),
    encode(manifest).replace('"instance_id":', '"instance_id":"different","instance_id":'),
    encode(manifest).replace('"instance_id":', '"instance_\\u0069d":"different","instance_id":'),
  ]) {
    await assert.rejects(collectSnapshotExport(stream(data + line), page), { code: "EXPORT_INCOMPLETE" });
  }
  for (const altered of [
    data.replace(encode(header), encode({ ...header, write_lineage: null })),
    data.replace(encode(header), encode({ ...header, extra: "field" })),
    data.replace(encode(header), encode({ ...header, columns: [{ ...columns[0], extra: true }] })),
    data.replace('"name":"city"', '"name":"other","name":"city"'),
    data.replace(encode(rows[0]), encode({ ...rows[0], extra: "field" })),
    data.replace('"multiplicity":"3"', '"multiplicity":"1","multiplicity":"3"'),
    data.replace('"value":null', '"value":"different","value":null'),
    data.replace('"value":null', '"value":null,"extra":null'),
  ]) {
    await assert.rejects(collectSnapshotExport(stream(altered + encode(completion(altered))), page), { code: "EXPORT_INCOMPLETE" });
  }
  // Colons and escaped quotes inside string values are legitimate data.
  const escaped = data.replace("Zürich", 'city:\\"Zürich\\"');
  assert.equal(await (await collectSnapshotExport(stream(escaped + encode(completion(escaped))), page)).data.text(), escaped);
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

test("inspection ranks at most twenty complete tuples across the verified export with exact decimal ties", async () => {
  const columns = [
    { name: "id", data_type: "int64", nullable: false },
    { name: "amount", data_type: "decimal(38,4)", nullable: true },
  ];
  const row = (id, value, multiplicity = "1") => ({ kind: "row", values: [
    { type: "int64", value: String(id) }, { type: "decimal(38,4)", value },
  ], multiplicity });
  const rows = Array.from({ length: 10_001 }, (_, index) => row(index + 1, `${index + 1}.0000`));
  rows[4_999] = row(5_000, null, "9007199254740993");
  rows[9_997] = row(9_998, "-9007199254740993.0001");
  rows[9_998] = row(9_999, "-9007199254740993.0001");
  rows[9_999] = row(10_000, "9007199254740993.0001", "7");
  rows[10_000] = row(10_001, "9007199254740993.0001");
  const pinned = { ...page, columns, total_rows: String(rows.length),
    total_multiplicity: String(rows.reduce((sum, row) => sum + BigInt(row.multiplicity), 0n)) };
  const bytes = encode({ ...cut, columns, total_rows: pinned.total_rows, total_multiplicity: pinned.total_multiplicity, kind: "header", format }) + rows.map(encode).join("");
  const done = { ...completion(bytes), total_rows: pinned.total_rows, total_multiplicity: pinned.total_multiplicity };
  // Feed the original bytes once. Inspection must not change the retained download.
  const verified = await collectSnapshotExport(new Blob([bytes + encode(done)]).stream(), pinned);
  const largest = await snapshots.inspectSnapshotExtremes(verified, 1, "largest");
  const smallest = await snapshots.inspectSnapshotExtremes(verified, 1, "smallest");
  assert.equal(largest.rows.length, 20);
  assert.equal(smallest.rows.length, 20);
  assert.deepEqual(largest.rows.slice(0, 3).map((row) => row.values[0].value), ["10000", "10001", "9997"]);
  assert.equal(largest.rows[0].multiplicity, "7");
  assert.deepEqual(smallest.rows.map((row) => row.values[0].value), ["9998", "9999", ...Array.from({ length: 18 }, (_, i) => String(i + 1))]);
  assert.equal(largest.scannedRows, "10001");
  assert.equal(largest.nullRows, "1");
  assert.equal(largest.nullMultiplicity, "9007199254740993");
  assert.equal(await verified.data.text(), bytes);
  assert.deepEqual(verified.manifest, done);
});

test("inspection handles exact wide integer, UTC, and text ordering and skips all-null columns", async () => {
  for (const [type, values] of [
    ["int128", ["9007199254740993", "9007199254740992", "-9007199254740993"]],
    ["timestamp_utc", ["9223372036854775807", "9223372036854775806", "-9223372036854775808"]],
    ["text", ["\u{10000}", "\ue000", "A"]],
  ]) {
    const columns = [{ name: "id", data_type: "int64", nullable: false }, { name: "value", data_type: type, nullable: true }];
    const pinned = { ...page, columns, total_rows: "4", total_multiplicity: "4" };
    const bytes = encode({ ...cut, columns, total_rows: pinned.total_rows, total_multiplicity: pinned.total_multiplicity, kind: "header", format }) + [...values, null].map((value, index) =>
      encode({ kind: "row", values: [{ type: "int64", value: String(index + 1) }, { type, value }], multiplicity: "1" })).join("");
    const verified = await collectSnapshotExport(stream(bytes + encode({ ...completion(bytes), total_rows: "4" })), pinned);
    const result = await snapshots.inspectSnapshotExtremes(verified, 1, "largest");
    assert.deepEqual(result.rows.map((row) => row.values[1].value), values);
    assert.deepEqual((await snapshots.inspectSnapshotExtremes(verified, 1, "smallest")).rows.map((row) => row.values[1].value), values.toReversed());
  }
  const pinned = { ...page, total_rows: "1", total_multiplicity: "3" };
  const bytes = encode({ ...header, total_rows: "1", total_multiplicity: "3" }) + encode(rows[0]);
  const verified = await collectSnapshotExport(stream(bytes + encode({ ...completion(bytes), total_rows: "1", total_multiplicity: "3" })), pinned);
  assert.deepEqual(await snapshots.inspectSnapshotExtremes(verified, 0, "smallest"), {
    rows: [], scannedRows: "1", nullRows: "1", nullMultiplicity: "3",
  });
});

test("inspection refuses incomplete or tampered exports before any result and supports cancellation", async () => {
  const inspect = async (text, pinned = page) => snapshots.inspectSnapshotExtremes(await collectSnapshotExport(stream(text), pinned), 0, "largest");
  await assert.rejects(inspect(data), { code: "EXPORT_INCOMPLETE" });
  await assert.rejects(inspect(data.replace("Zürich", "Münich") + encode(completion(data))), { code: "EXPORT_INCOMPLETE" });
  const verified = await collectSnapshotExport(stream(data + encode(completion(data))), page);
  // The reader must consume the complete export before returning. A missing last row cannot look like a small result.
  await assert.rejects(snapshots.inspectSnapshotExtremes({ ...verified, data: new Blob([encode(header), encode(rows[0])]) }, 0, "largest"),
    { code: "EXPORT_INCOMPLETE" });
  await assert.rejects(snapshots.inspectSnapshotExtremes({ ...verified, data: new Blob([data.replace("Zürich", "Münich")]) }, 0, "largest"),
    { code: "EXPORT_INCOMPLETE" });
  await assert.rejects(snapshots.inspectSnapshotExtremes({ ...verified, manifest: { ...verified.manifest, sha256: "a".repeat(64) } }, 0, "largest"),
    { code: "EXPORT_INCOMPLETE" });
  await assert.rejects(snapshots.inspectSnapshotExtremes(verified, 1, "largest"), { code: "EXPORT_INCOMPLETE" });
  const controller = new AbortController();
  const scan = snapshots.inspectSnapshotExtremes(verified, 0, "largest", controller.signal);
  controller.abort();
  await assert.rejects(scan, { name: "AbortError" });
  assert.equal(await verified.data.text(), data);
});
