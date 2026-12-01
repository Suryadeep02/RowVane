import assert from "node:assert/strict";
import test from "node:test";
import { evidenceState, liveEvidence, parseIndependentReport } from "../src/evidence.ts";
import { REVENUE_FIXTURE_SHA256, revenueSample } from "../src/sample.ts";

const cut = {
  instance_id: "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  run_id: "30be0679-429d-4008-871f-a04271274c29",
  published_commit: "6", view_id: revenueSample.view.view_id, generation: "1",
};
const rows = [
  ["Business", "20000", "2", "1"], ["Retail", "21500", "3", "3"],
].map(([segment, ...values]) => ({
  values: [{ type: "text", value: segment }, ...values.map((value) => ({ type: "int128", value }))],
  multiplicity: "1",
}));
const report = {
  schema: "1", mode: "recorded_native_recovery", scenario: "revenue", checker: "DuckDB",
  fixture_sha256: REVENUE_FIXTURE_SHA256, daemon_sha256: "a".repeat(64),
  source_report_sha256: "b".repeat(64), checker_sha256: "c".repeat(64), cut,
  comparison: { status: "matched", checker_version: "2.0.0", expected_rows: rows, observed_rows: rows },
};
const snapshot = { ...cut, rows: [...rows].reverse(), columns: [{ name: "private name" }] };

test("comparison follows every component of the exact inspected cut", () => {
  assert.equal(evidenceState(undefined, cut, true, null), "unavailable");
  assert.equal(evidenceState(snapshot, cut, true, null), "unchecked");
  assert.equal(evidenceState(snapshot, cut, true, report), "matched");
  assert.equal(evidenceState(snapshot, cut, false, report), "stale");
  assert.equal(evidenceState(snapshot, { ...cut, published_commit: "7" }, true, report), "stale");
  for (const key of Object.keys(cut)) {
    assert.equal(evidenceState(snapshot, cut, true, { ...report, cut: { ...cut, [key]: "different" } }), "stale", key);
  }
});

test("checker failure, disagreement and changed observed rows stay distinct", () => {
  const failed = { ...report, comparison: { status: "checker_failed", code: "CHECKER_TIMEOUT" } };
  assert.equal(evidenceState(snapshot, cut, true, failed), "checker_failed");
  const mismatch = { ...report, comparison: { ...report.comparison, status: "mismatch", observed_rows: [] } };
  assert.equal(evidenceState({ ...snapshot, rows: [] }, cut, true, mismatch), "mismatch");
  assert.equal(evidenceState(snapshot, cut, true, mismatch), "unverified");
  assert.equal(evidenceState({ ...snapshot, rows: [] }, cut, true, report), "unverified");
});

test("current snapshot export redacts SQL, raw values and unknown fields", () => {
  const document = liveEvidence({ ...snapshot, secret: "private capability", sql: "private query" }, "matched");
  assert.deepEqual(document, { schema: "1", mode: "live_snapshot_metadata", cut, comparison: { status: "matched" } });
  assert.doesNotMatch(JSON.stringify(document), /private|values|Business|21500/);
});

function canonical(value) {
  if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]";
  if (value !== null && typeof value === "object") {
    return "{" + Object.keys(value).sort().map((key) => JSON.stringify(key) + ":" + canonical(value[key])).join(",") + "}";
  }
  return JSON.stringify(value);
}

test("the recorded attachment must match the canonical checker inputs and checked result shape", async () => {
  const tables = revenueSample.tables.map(({ table_id, definition }) => ({
    id: table_id, name: definition.name, schema: { primary_key: 0, columns: definition.columns.map((column) => ({
      name: column.name, data_type: column.type, nullable: column.nullable,
    })) },
    rows: revenueSample.batches[0].mutations.filter((mutation) => mutation.table_id === table_id)
      .map((mutation) => mutation.row[0].value === "102" ? revenueSample.batches[1].mutations[0].row : mutation.row),
  }));
  const document = { ...report, checker_input_json: canonical({
    tables, queries: [{ id: "revenue", sql: revenueSample.view.sql, types: ["text", "int128", "int128", "int128"] }],
  }) };
  assert.deepEqual(await parseIndependentReport(JSON.stringify(document)), document);
  const mismatch = { ...document, comparison: { ...report.comparison, status: "mismatch", observed_rows: [] } };
  assert.deepEqual(await parseIndependentReport(JSON.stringify(mismatch)), mismatch);
  const nullable = structuredClone(document);
  nullable.comparison.observed_rows = structuredClone(rows);
  nullable.comparison.observed_rows[0].values[1].value = null;
  nullable.comparison.status = "mismatch";
  assert.deepEqual(await parseIndependentReport(JSON.stringify(nullable)), nullable);
  const nullCount = structuredClone(nullable);
  nullCount.comparison.observed_rows[0].values[2].value = null;
  for (const changed of [
    nullCount,
    { ...document, checker_input_json: '{"private":"data"}' },
    { ...document, cut: { ...cut, generation: "2" } },
    { ...document, comparison: { ...report.comparison, observed_rows: [] } },
    { ...document, comparison: { ...report.comparison, observed_rows: [{ ...rows[0], private: "data" }, rows[1]] } },
    { ...document, comparison: { ...report.comparison, status: "mismatch" } },
    { ...document, comparison: { ...report.comparison, status: "mismatch", expected_rows: [] } },
  ]) {
    await assert.rejects(parseIndependentReport(JSON.stringify(changed)), /independent comparison/);
  }
});
