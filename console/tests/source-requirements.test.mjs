import assert from "node:assert/strict";
import test from "node:test";
import { draftFromSourceRequirements, makeSourceRequirements, readSourceRequirementsFile, requirementsBindingMatches, reportRequirementCoverage } from "../src/source-requirements.ts";

const id = (number) => "f91b40a7-5d91-4e90-9de7-" + String(number).padStart(12, "0");
const source = (number) => ({
  source_id: id(number), table_id: id(number + 10), epoch: "2", schema_version: "1",
  mode: "arrival_order", retention: "keep_rows",
  partitions: [{ partition: 0, high_water: "9007199254740992", control_sequence: "1", partition_ended: false }],
});
const inventory = {
  instance_id: id(40), run_id: id(41), published_commit: "9007199254740994",
  lineage: { kind: "released", authority_epoch: id(42) },
  sources: [source(1), source(2)], clocks: [],
};
const offsets = [{ sourceId: id(1), partition: 0, minimum: "18446744073709551615" }];
const watermarks = [{ sourceId: id(2), minimum: "-9223372036854775808" }];
const draft = { offsets, watermarks };

test("report requirement coverage distinguishes uncovered partitions, clock-only targets and unrelated inputs", () => {
  const firstSource = { ...source(1), partitions: [source(1).partitions[0], { ...source(1).partitions[0], partition: 1 }] };
  const checked = { ...inventory, sources: [firstSource, source(2), source(3)] };
  const dependency = (item) => ({ table_id: item.table_id, name: item.table_id, schema_version: item.schema_version,
    source: { source_id: item.source_id, mode: item.mode, partitions: item.partitions.length } });
  const view = { ...checked, kind: "view", view: { view_id: id(50), name: "Joined report", generation: "4" },
    tables: [dependency(firstSource), dependency(source(2))] };
  const result = reportRequirementCoverage(view, checked, { ...draft, offsets: [...offsets, { sourceId: id(3), partition: 0, minimum: "0" }] });
  assert.deepEqual(result.inputs.map(({ selectedOffsets, uncoveredPartitions, watermark, rolling }) =>
    ({ selectedOffsets, uncoveredPartitions, watermark, rolling })), [
    { selectedOffsets: [0], uncoveredPartitions: [1], watermark: false, rolling: false },
    { selectedOffsets: [], uncoveredPartitions: [0], watermark: true, rolling: false },
  ]);
  assert.deepEqual(result.unrelatedSources, [id(3)]);
  const mixed = { ...view, tables: [dependency(firstSource), { table_id: id(60), name: "Direct", schema_version: "1", source: null }] };
  assert.equal(reportRequirementCoverage(mixed, checked, draft).inputs[1].sourceId, undefined);
  for (const invalid of [
    { ...view, published_commit: "9007199254740993" }, { ...view, run_id: id(99) },
    { ...view, tables: [{ ...dependency(firstSource), schema_version: "2" }] },
    { ...view, tables: [{ ...dependency(firstSource), source: null }] },
    { ...view, tables: [{ ...dependency(firstSource), source: { ...dependency(firstSource).source, partitions: 1 } }] },
  ]) assert.throws(() => reportRequirementCoverage(invalid, checked, draft));
});

test("a source requirements download preserves exact values and omits the v2 field from v1", () => {
  const offsetOnly = makeSourceRequirements(inventory, { offsets, watermarks: [] });
  assert.deepEqual(offsetOnly, {
    format_version: "1", instance_id: inventory.instance_id, lineage: inventory.lineage,
    positions: [{ source_id: id(1), epoch: "2", partition: 0, min_offset: "18446744073709551615" }],
  });
  const mixed = makeSourceRequirements(inventory, draft);
  assert.deepEqual(mixed, { ...offsetOnly, format_version: "2", watermarks: [
    { source_id: id(2), epoch: "2", min_watermark: { type: "timestamp_utc", value: "-9223372036854775808" } },
  ] });
  assert.deepEqual(makeSourceRequirements(inventory, { offsets: [], watermarks }).positions, []);
});

test("rolling requirements preserve a clock-only target and mix with offsets and watermarks", async () => {
  const supporting = { ...inventory, rolling_clocks: inventory.sources.map((entry) => ({
    source_id: entry.source_id, rolling_clock: null,
  })) };
  const rolling = [{ sourceId: id(2), minimum: "-9007199254740993" }];
  const base = { offsets: [], watermarks: [], rolling };
  const saved = makeSourceRequirements(supporting, base);
  assert.deepEqual(saved, { format_version: "3", instance_id: inventory.instance_id, lineage: inventory.lineage,
    positions: [], rolling_clocks: [{ source_id: id(2), epoch: "2",
      min_rolling_time: { type: "timestamp_utc", value: rolling[0].minimum } }] });
  const mixed = makeSourceRequirements(supporting, { ...draft, rolling });
  const reopened = await readSourceRequirementsFile(new File([JSON.stringify(mixed)], "clock.json"));
  assert.deepEqual(draftFromSourceRequirements(supporting, reopened), { ...draft, rolling });
  assert.throws(() => makeSourceRequirements(inventory, base), { code: "SOURCE_REQUIREMENTS_INPUT" });
  for (const malformed of [[], null, [...saved.rolling_clocks, ...saved.rolling_clocks]]) {
    assert.throws(() => draftFromSourceRequirements(supporting, { ...saved, rolling_clocks: malformed }),
      { code: "SOURCE_REQUIREMENTS_INPUT" });
  }
});

test("UTC date drafts save canonical wire values while imported files retain strict integer validation", () => {
  const supporting = { ...inventory, rolling_clocks: [{ source_id: id(2), rolling_clock: null }] };
  const input = { offsets: [], watermarks: [{ sourceId: id(2), minimum: "1969-12-31T23:59:59.999999Z" }],
    rolling: [{ sourceId: id(2), minimum: "1970-01-01T00:00:00.000001Z" }] };
  const saved = makeSourceRequirements(supporting, input);
  assert.equal(saved.watermarks[0].min_watermark.value, "-1");
  assert.equal(saved.rolling_clocks[0].min_rolling_time.value, "1");
  const reopened = draftFromSourceRequirements(supporting, saved);
  assert.equal(reopened.watermarks[0].minimum, "-1");
  assert.equal(reopened.rolling[0].minimum, "1");
  const malformed = structuredClone(saved);
  malformed.watermarks[0].min_watermark.value = input.watermarks[0].minimum;
  assert.throws(() => draftFromSourceRequirements(supporting, malformed), { code: "SOURCE_REQUIREMENTS_INPUT" });
  assert.throws(() => makeSourceRequirements(supporting, { ...input, rolling: [{ ...input.rolling[0], minimum: "2024-02-30T00:00:00Z" }] }),
    { code: "SOURCE_REQUIREMENTS_INPUT" });
});

test("requirements reject duplicate, absent, malformed, and out-of-range targets", () => {
  for (const invalid of [
    { offsets: [], watermarks: [] },
    { offsets: [{ ...offsets[0], sourceId: id(9) }], watermarks },
    { offsets: [{ ...offsets[0], partition: 1 }], watermarks },
    { offsets: [{ ...offsets[0], minimum: "01" }], watermarks },
    { offsets: [{ ...offsets[0], minimum: "18446744073709551616" }], watermarks },
    { offsets: [...offsets, ...offsets], watermarks },
    { offsets, watermarks: [{ ...watermarks[0], minimum: "" }] },
    { offsets, watermarks: [{ ...watermarks[0], minimum: "9223372036854775808" }] },
    { offsets, watermarks: [...watermarks, ...watermarks] },
  ]) assert.throws(() => makeSourceRequirements(inventory, invalid), { code: "SOURCE_REQUIREMENTS_INPUT" });
});

test("forward progress retains the original thresholds but changed session, lineage or bindings require a new draft", () => {
  const advanced = {
    ...inventory, published_commit: "9007199254740995",
    sources: inventory.sources.map((entry) => ({
      ...entry, partitions: [{ ...entry.partitions[0], high_water: "9007199254740993" }],
    })),
  };
  assert.equal(requirementsBindingMatches(inventory, advanced, draft), true);
  for (const changed of [
    { ...advanced, published_commit: "9007199254740993" },
    { ...advanced, instance_id: id(50) },
    { ...advanced, run_id: id(51) },
    { ...advanced, lineage: { kind: "released", authority_epoch: id(52) } },
    { ...advanced, sources: [advanced.sources[0]] },
    { ...advanced, sources: [advanced.sources[0], { ...advanced.sources[1], table_id: id(53) }] },
    { ...advanced, sources: [advanced.sources[0], { ...advanced.sources[1], epoch: "3" }] },
    { ...advanced, sources: [{ ...advanced.sources[0], partitions: [] }, advanced.sources[1]] },
  ]) assert.equal(requirementsBindingMatches(inventory, changed, draft), false);
});

test("reopens both saved native shapes without rebinding their selected epochs", async () => {
  for (const initial of [draft, { offsets, watermarks: [] }, { offsets: [], watermarks }]) {
    const file = makeSourceRequirements(inventory, initial);
    const loaded = await readSourceRequirementsFile(new File([JSON.stringify(file, null, 2)], "feeds.json"));
    const reopened = draftFromSourceRequirements(inventory, loaded);
    assert.deepEqual(reopened, initial);
    assert.deepEqual(makeSourceRequirements(inventory, reopened), file);
  }
  const saved = makeSourceRequirements(inventory, draft);
  for (const moved of [
    { ...saved, instance_id: id(99) },
    { ...saved, lineage: { kind: "original" } },
    { ...saved, positions: [{ ...saved.positions[0], epoch: "3" }] },
    { ...saved, watermarks: [{ ...saved.watermarks[0], source_id: id(9) }] },
  ]) assert.throws(() => draftFromSourceRequirements(inventory, moved), { code: "SOURCE_REQUIREMENTS_BINDING_CHANGED" });
});

test("reopening uses strict JSON keys, numeric partition tokens and the native file size cap", async () => {
  const saved = makeSourceRequirements(inventory, draft);
  const json = JSON.stringify(saved);
  for (const malformed of [
    json.replace('"partition":0', '"partition":0e0'),
    json.replace('"partition":0', '"partition":0.0'),
    json.replace('"partition":0', '"partition":-0'),
    json.replace('"partition":0', '"partition":1,"partition":0'),
    json.replace('"format_version":"2"', '"format_version":"1","format_version":"2"'),
    json.replace('"partition":0', '"partition":0,"\\u0070artition":0'),
    "\ufeff" + json,
    "{".repeat(256 * 1024 + 1),
    Uint8Array.of(0xc0, 0xaf),
  ]) await assert.rejects(readSourceRequirementsFile(new File([malformed], "feeds.json")), { code: "SOURCE_REQUIREMENTS_INPUT" });
  for (const malformed of [
    { ...saved, watermarks: [] },
    { ...saved, watermarks: null },
    { ...saved, format_version: "1" },
    { ...saved, positions: [{ ...saved.positions[0], unknown: "x" }] },
    { ...saved, watermarks: [{ ...saved.watermarks[0], min_watermark: { type: "int64", value: "0" } }] },
    { ...saved, positions: [...saved.positions, ...saved.positions] },
  ]) assert.throws(() => draftFromSourceRequirements(inventory, malformed), { code: "SOURCE_REQUIREMENTS_INPUT" });
});
