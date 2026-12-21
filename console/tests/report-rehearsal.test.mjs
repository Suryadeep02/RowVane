import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { parseReportRehearsal, readReportEvidence, readReportRehearsal, REHEARSAL_REPORT_BYTES } from "../src/report-rehearsal.ts";

const expected = { values: ["9007199254740993", null], multiplicity: "2" };
const inserted = { values: ["9007199254740993", "east"], multiplicity: "2" };
const baseline = {
  name: "Seed", commit: "9007199254740993", fresh_calculation: "matched", missing: [], unexpected: [],
};
const change = {
  name: "Customer arrives", commit: "9007199254740994", fresh_calculation: "matched",
  missing: [], unexpected: [], delta: { added: [inserted], removed: [expected] },
  retry_after_restart: "receipt_and_result_matched",
};
const report = {
  format: "rowvane-report-rehearsal-result-v1",
  outcome: "matched",
  expectations: "reviewed",
  schema_sha256: "a".repeat(64), suite_sha256: "b".repeat(64), sql_sha256: "c".repeat(64),
  cases: [{
    name: "Late customer",
    outcome: "matched",
    columns: [{ name: "customer", type: "int64", nullable: false }, { name: "segment", type: "text", nullable: true }],
    checks: [baseline, change],
  }],
};

test("report rehearsal keeps exact commit strings, null, and multiplicity", () => {
  assert.deepEqual(parseReportRehearsal(report), report);
  assert.equal(parseReportRehearsal(report).cases[0].checks[1].delta.removed[0].values[1], null);
});

test("report rehearsal labels unreviewed expectations and accepts a first counterexample", () => {
  const failure = structuredClone(report);
  failure.outcome = failure.cases[0].outcome = "counterexample";
  failure.expectations = "unreviewed";
  failure.cases[0].columns[1].nullable = false;
  failure.cases[0].checks = [{ ...baseline, missing: [expected] }];
  assert.deepEqual(parseReportRehearsal(failure), failure);
  failure.cases[0].checks.push(change);
  assert.throws(() => parseReportRehearsal(failure), /rehearsal/);
});

test("report rehearsal rejects false success and malformed result types", () => {
  const mutations = [
    (data) => { data.cases[0].checks[0].missing = [expected]; },
    (data) => { data.cases[0].checks[1].commit = "9007199254740993"; },
    (data) => { data.cases[0].checks[1].delta.added[0].values[0] = 9007199254740992; },
    (data) => { data.cases[0].checks[1].delta.removed[0].values[0] = null; },
    (data) => { data.cases[0].checks[1].delta.added[0].multiplicity = "01"; },
    (data) => { data.cases[0].checks[1].delta.added[0].values.pop(); },
    (data) => { data.cases[0].checks[1].delta.added.push(inserted); },
    (data) => { data.cases[0].checks[1].delta.added.push(expected); },
    (data) => { data.cases[0].checks[1].retry_after_restart = "assumed"; },
    (data) => { data.sql_sha256 = "has no checksum"; },
  ];
  for (const mutate of mutations) {
    const changed = structuredClone(report);
    mutate(changed);
    assert.throws(() => parseReportRehearsal(changed), /rehearsal/);
  }
});

test("report rehearsal rejects oversized and invalid UTF-8 files before interpreting", async () => {
  const tooLarge = { size: REHEARSAL_REPORT_BYTES + 1, arrayBuffer: () => assert.fail("read oversized report") };
  await assert.rejects(readReportRehearsal(tooLarge), /size/);
  await assert.rejects(readReportRehearsal(new Blob([Uint8Array.of(0xc0, 0x80)])), /rehearsal/);
  assert.deepEqual(await readReportRehearsal(new Blob([JSON.stringify(report)])), report);
});

test("report rehearsal accepts wide native output schemas", () => {
  const wide = structuredClone(report);
  wide.cases[0].checks = [baseline];
  const columns = Array.from({ length: 1_025 }, (_, index) => ({ ...report.cases[0].columns[0], name: `item_${index}` }));
  wide.cases[0].columns = columns;
  assert.equal(parseReportRehearsal(wide).cases[0].columns.length, 1_025);
  wide.cases[0].columns = [...columns, ...columns];
  assert.throws(() => parseReportRehearsal(wide), /rehearsal/);
});

test("metric reconciliation evidence validates exact grouped arithmetic, unique group keys and cuts", async () => {
  const canonical = (value) => Array.isArray(value) ? `[${value.map(canonical).join(",")}]`
    : value !== null && typeof value === "object"
      ? `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(",")}}`
      : JSON.stringify(value);
  const bind = (data) => {
    const { binding_sha256: _, ...value } = data;
    return { ...value, binding_sha256: createHash("sha256").update(canonical(value)).digest("hex") };
  };
  const total = { name: "total", type: "decimal(38,2)", nullable: true };
  const grouped = [{ name: "region", type: "text", nullable: true }, { ...total, name: "subtotal" }];
  const seed = { name: "Seed", commit: "5", outcome: "matched", scalar_total: "0.01", grouped_total: "0.01",
    grouped_rows: [
      { values: ["east", "12345678901234567890.34"], multiplicity: "1" },
      { values: [null, "-12345678901234567890.33"], multiplicity: "1" },
    ] };
  const changed = { name: "Late correction", commit: "6", outcome: "different", scalar_total: "0.01",
    grouped_total: "1.01", grouped_rows: [{ values: [null, "1.01"], multiplicity: "1" }],
    retry_after_restart: "receipt_and_both_results_matched" };
  const data = { format: "rowvane-metric-reconciliation-result-v1", outcome: "different", reason: null,
    proposal_sha256: "e".repeat(64), table_count: 1, history_case_count: 1, choice: "1",
    label: "Synthetic total", measure_column: "subtotal", cases: [
      { name: "Synthetic correction", seed_present: true, step_count: 2, scalar_columns: [total],
        grouped_columns: grouped, checks: [seed, changed] },
    ] };
  const read = (record) => readReportEvidence(new Blob([JSON.stringify(record)]));
  assert.deepEqual(await read(bind(data)), bind(data));
  for (const mutate of [
    (v) => { v.cases[0].checks[0].grouped_total = "0.02"; },
    (v) => { v.cases[0].checks[0].commit = "9007199254740993"; },
    (v) => { v.cases[0].checks[0].grouped_rows[0].multiplicity = "2"; },
    (v) => { v.cases[0].checks[0].grouped_rows[1].values[0] = "east"; },
    (v) => { v.cases[0].grouped_columns[1].type = "decimal(38,3)"; },
    (v) => { v.cases[0].checks[1].outcome = "matched"; },
    (v) => { v.outcome = "equal"; },
  ]) {
    const malformed = structuredClone(data);
    mutate(malformed);
    await assert.rejects(read(bind(malformed)), /rehearsal/);
  }
  await assert.rejects(read({ ...bind(data), label: "Unbound label" }), /rehearsal/);
  const incomplete = bind({ ...data, outcome: "incomplete", reason: "native_refusal", cases: [] });
  assert.deepEqual(await read(incomplete), incomplete);
  const empty = structuredClone(data);
  empty.outcome = "equal";
  empty.cases[0].step_count = 0;
  empty.cases[0].checks = [{ ...seed, scalar_total: null, grouped_total: null, grouped_rows: [] }];
  assert.deepEqual(await read(bind(empty)), bind(empty));
  // These observations can be arithmetically self-consistent but cannot be
  // the native SUM projection or the empty seed claimed by the evidence.
  for (const [type, nullable, amount] of [
    ["int64", true, "3"], ["decimal(5,2)", true, "3.00"], ["int128", false, "3"],
  ]) {
    const forged = structuredClone(empty);
    Object.assign(forged.cases[0].scalar_columns[0], { type, nullable });
    Object.assign(forged.cases[0].grouped_columns[1], { type, nullable });
    Object.assign(forged.cases[0].checks[0], {
      scalar_total: amount, grouped_total: amount, grouped_rows: [{ values: ["east", amount], multiplicity: "1" }],
    });
    await assert.rejects(read(bind(forged)), /rehearsal/);
  }
  const impossibleEmpty = structuredClone(empty);
  impossibleEmpty.cases[0].seed_present = false;
  Object.assign(impossibleEmpty.cases[0].checks[0], {
    commit: "4", scalar_total: "3.00", grouped_total: "3.00",
    grouped_rows: [{ values: ["east", "3.00"], multiplicity: "1" }],
  });
  await assert.rejects(read(bind(impossibleEmpty)), /rehearsal/);
});

test("metric invariant evidence separates equal, different, and incomplete checks", async () => {
  const canonical = (value) => Array.isArray(value) ? `[${value.map(canonical).join(",")}]`
    : value !== null && typeof value === "object"
      ? `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(",")}}`
      : JSON.stringify(value);
  function bind(record) {
    const { binding_sha256: _ignored, ...payload } = record;
    return { ...payload, binding_sha256: createHash("sha256").update(canonical(payload)).digest("hex") };
  }
  const wrap = (outcome, reason, rehearsal) => ({ format: "rowvane-metric-invariant-result-v1",
    outcome, reason, proposal_sha256: "d".repeat(64), table_count: 1, choice: "1", target: { table: "orders", column: "label" }, rehearsal });
  const equal = structuredClone(report);
  equal.cases[0].checks[0].commit = "4";
  equal.cases[0].checks[1] = { ...change, commit: "5", name: "One permitted field edit", delta: { added: [], removed: [] },
    retry_after_restart: "not_requested" };
  const different = structuredClone(equal);
  different.outcome = different.cases[0].outcome = "counterexample";
  Object.assign(different.cases[0].checks[1], { missing: [expected], unexpected: [inserted], delta: change.delta });
  const baselineMismatch = structuredClone(different);
  baselineMismatch.cases[0].checks = [{ ...baseline, commit: "4", missing: [expected] }];
  const cases = [wrap("equal", null, equal), wrap("different", null, different),
    wrap("incomplete", "baseline_mismatch", baselineMismatch), wrap("incomplete", "native_refusal", null)].map(bind);
  for (const item of cases) assert.deepEqual(await readReportEvidence(new Blob([JSON.stringify(item)])), item);

  const malformed = [wrap("equal", null, different), wrap("different", null, baselineMismatch),
    wrap("incomplete", "baseline_mismatch", different), wrap("incomplete", "native_validation_failed", equal),
    { ...cases[0], choice: "01" }, { ...cases[0], outcome: "equal", reason: "native_refusal" },
    { ...cases[0], target: { ...cases[0].target, key: "private" } }];
  const badDelta = structuredClone(different);
  badDelta.cases[0].checks[1].delta = { added: [], removed: [] };
  malformed.push(wrap("different", null, badDelta));
  const unreviewed = { ...equal, expectations: "unreviewed" };
  malformed.push(wrap("equal", null, unreviewed));
  for (const item of malformed) await assert.rejects(readReportEvidence(new Blob([JSON.stringify(bind(item))])), /rehearsal/);
  const duplicate = JSON.stringify(cases[0]).replace('"choice":"1"', '"choice":"2","choice":"1"');
  await assert.rejects(readReportEvidence(new Blob([duplicate])), /rehearsal/);

  for (const field of ["proposal_sha256", "choice", "target", "table_count", "binding_sha256"]) {
    const tampered = structuredClone(cases[1]);
    tampered[field] = field === "target" ? { table: "other", column: "label" }
      : field === "choice" ? "2" : field === "table_count" ? 2 : "e".repeat(64);
    await assert.rejects(readReportEvidence(new Blob([JSON.stringify(tampered)])), /rehearsal/);
  }
  for (const mutation of [
    (item) => { item.table_count = 0; },
    (item) => { item.table_count = 9; },
    (item) => { item.table_count = 2; },
    (item) => { item.rehearsal.cases[0].checks[0].commit = "0"; item.rehearsal.cases[0].checks[1].commit = "1"; },
    (item) => { item.rehearsal.cases[0].checks[0].commit = "18446744073709551614";
      item.rehearsal.cases[0].checks[1].commit = "18446744073709551615"; },
    (item) => { item.rehearsal.cases[0].checks[1].fresh_calculation = "unavailable:INVENTED_FAILURE"; },
    (item) => { item.rehearsal.cases[0].name = "é".repeat(51); },
    (item) => { item.rehearsal.cases[0].name = "\ud800"; },
    (item) => { item.rehearsal.cases[0].columns[0].name = "\ud800"; },
    (item) => { item.rehearsal.cases[0].checks[1].missing[0].values[1] = "é".repeat(513);
      item.rehearsal.cases[0].checks[1].delta.removed[0].values[1] = "é".repeat(513); },
    (item) => { item.rehearsal.cases[0].checks[1].unexpected[0].values[1] = "\ud800";
      item.rehearsal.cases[0].checks[1].delta.added[0].values[1] = "\ud800"; },
  ]) {
    const invalid = structuredClone(cases[1]);
    mutation(invalid);
    await assert.rejects(readReportEvidence(new Blob([JSON.stringify(bind(invalid))])), /rehearsal/);
  }
});

test("threshold evidence binds exact synthetic cuts, expected counts and first discrepancy", async () => {
  const canonical = (value) => Array.isArray(value) ? `[${value.map(canonical).join(",")}]`
    : value !== null && typeof value === "object"
      ? `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(",")}}`
      : JSON.stringify(value);
  function bind(record) {
    const { binding_sha256: _ignored, ...payload } = record;
    return { ...payload, binding_sha256: createHash("sha256").update(canonical(payload)).digest("hex") };
  }
  const count = (value) => [{ values: [value], multiplicity: "1" }];
  const makeCase = (name, names, expected, actual = expected) => ({
    name, outcome: expected.some((value, i) => actual[i] !== value) ? "counterexample" : "matched",
    columns: [{ name: "total", type: "int128", nullable: false }],
    checks: names.map((name, i) => ({ name, commit: String(4 + i), fresh_calculation: "matched",
      missing: expected[i] === actual[i] ? [] : count(expected[i]), unexpected: expected[i] === actual[i] ? [] : count(actual[i]),
      ...(i === 0 ? {} : { retry_after_restart: "not_requested", delta: { added: actual[i] === actual[i - 1] ? [] : count(actual[i]),
        removed: actual[i] === actual[i - 1] ? [] : count(actual[i - 1]) } }),
    })),
  });
  const boundary = ["Seed", "At threshold", "Across threshold", "Return across threshold", "Delete row"];
  const nullable = ["Seed", "Qualifying value", "Clear to NULL", "Restore qualifying value", "Delete row"];
  const wrap = (outcome, cases) => ({ format: "rowvane-threshold-result-v1", outcome,
    reason: outcome === "incomplete" ? "incompatible_report" : null,
    proposal_sha256: "c".repeat(64), table_count: 1, operator: ">", native_operator: outcome === "incomplete" ? null : outcome === "matched" ? ">" : ">=",
    pivot: "9223372036854775806", target: { table: "shipments", column: "quantity" }, nullable: true,
    witness_sha256: outcome === "different" ? "b".repeat(64) : null,
    rehearsal: outcome === "incomplete" ? null : { ...report,
      outcome: outcome === "different" ? "counterexample" : "matched", cases },
  });
  const matched = bind(wrap("matched", [makeCase("Threshold boundary", boundary, ["1", "0", "0", "1", "0"]),
    makeCase("Nullable threshold", nullable, ["0", "1", "0", "1", "0"])]));
  const different = bind(wrap("different", [makeCase("Threshold boundary", boundary.slice(0, 2), ["1", "0"], ["1", "1"])]));
  const incomplete = bind(wrap("incomplete", []));
  for (const result of [matched, different, incomplete]) {
    assert.deepEqual(await readReportEvidence(new Blob([JSON.stringify(result)])), result);
  }
  const changes = [
    (result) => { result.rehearsal.cases[0].checks.pop(); },
    (result) => { result.rehearsal.cases.pop(); },
    (result) => { result.rehearsal.cases[0].checks[1].delta.added = []; },
    (result) => { result.rehearsal.cases[0].checks[1].name = "Away from boundary"; },
    (result) => { result.rehearsal.cases[0].checks[1].fresh_calculation = "unavailable:QUERY_PREVIEW_LIMIT"; },
    (result) => { result.rehearsal.cases[0].columns[0].type = "int64"; },
    (result) => { result.pivot = "9223372036854775807"; },
    (result) => { result.operator = ">="; },
    (result) => { result.native_operator = "="; },
    (result) => { result.witness_sha256 = "c".repeat(64); },
  ];
  for (const change of changes) {
    const result = structuredClone(matched);
    change(result);
    await assert.rejects(readReportEvidence(new Blob([JSON.stringify(bind(result))])), /rehearsal/);
  }
  const forged = structuredClone(different);
  forged.rehearsal.cases[0].checks[1].missing = count("1");
  forged.rehearsal.cases[0].checks[1].unexpected = count("0");
  await assert.rejects(readReportEvidence(new Blob([JSON.stringify(bind(forged))])), /rehearsal/);
  const duplicate = JSON.stringify(matched).replace('"nullable":true', '"nullable":false,"nullable":true');
  await assert.rejects(readReportEvidence(new Blob([duplicate])), /rehearsal/);
});
