import assert from "node:assert/strict";
import test from "node:test";
import { parseSourceDeliveryRehearsal, readReportEvidence } from "../src/report-rehearsal.ts";

const conflict = "SOURCE_REVISION_CONFLICT";
const total = { values: ["north", "120"], multiplicity: "1" };
const applied = {
  name: "New revision applies", partition: 0, offset: "1", high_water: "1", commit: "4",
  outcomes: ["applied"], expected_outcomes: ["applied"], changed_key_count: "1",
  fresh_calculation: "matched", missing: [], unexpected: [],
  delta: { added: [total], removed: [] }, request_sha256: "a".repeat(64),
  rejection: null, expected_rejection: null, retry_after_restart: "not_requested",
  key_states: [{ state: "live", revision: "2" }],
};
const refused = {
  name: "Same revision conflicts", partition: 0, offset: "2", high_water: "1", commit: "4",
  outcomes: [], expected_outcomes: [], changed_key_count: "0",
  fresh_calculation: "matched", missing: [], unexpected: [],
  delta: { added: [], removed: [] }, request_sha256: null,
  rejection: conflict, expected_rejection: conflict, retry_after_restart: "not_requested",
  key_states: [{ state: "live", revision: "2" }],
};
const stale = {
  ...applied, name: "Old revision is stale", partition: 1, offset: "1", high_water: "1", commit: "5",
  outcomes: ["stale"], expected_outcomes: ["stale"], changed_key_count: "0",
  delta: { added: [], removed: [] }, retry_after_restart: "receipt_and_result_matched",
};
const report = {
  format: "rowvane-source-delivery-rehearsal-result-v1", outcome: "matched", expectations: "reviewed",
  schema_sha256: "b".repeat(64), sql_sha256: "c".repeat(64), history_sha256: "d".repeat(64),
  source_table: "deliveries", partitions: 2,
  columns: [{ name: "warehouse", type: "text", nullable: false }, { name: "total", type: "int128", nullable: true }],
  steps: [applied, refused, stale],
};

test("source delivery evidence preserves error non-consumption, stale acceptance and exact replay", async () => {
  assert.deepEqual(parseSourceDeliveryRehearsal(report), report);
  assert.deepEqual(await readReportEvidence(new Blob([JSON.stringify(report)])), report);
});

test("a source outcome mismatch or a missing expected tuple has to identify the first counterexample", () => {
  const changed = structuredClone(report);
  changed.steps[2].expected_outcomes = ["applied"];
  assert.throws(() => parseSourceDeliveryRehearsal(changed), /source delivery/);
  changed.outcome = "counterexample";
  changed.steps[2].missing = [{ ...total, values: ["north", null] }];
  assert.deepEqual(parseSourceDeliveryRehearsal(changed), changed);
  changed.steps.push({ ...stale, name: "Extra step", commit: "6", offset: "2", high_water: "2" });
  assert.throws(() => parseSourceDeliveryRehearsal(changed), /source delivery/);
});

test("an unexpected conflict demonstrates a counterexample without an advancing position", () => {
  const changed = structuredClone(report);
  changed.steps = [changed.steps[0], {
    ...changed.steps[1], expected_rejection: null, expected_outcomes: ["duplicate"],
  }];
  changed.outcome = "counterexample";
  assert.deepEqual(parseSourceDeliveryRehearsal(changed), changed);
});

test("source delivery evidence rejects impossible commits, positions, and event results", () => {
  const mutations = [
    (value) => { value.steps[1].high_water = "2"; },
    (value) => { value.steps[1].commit = "5"; },
    (value) => { value.steps[1].request_sha256 = "a".repeat(64); },
    (value) => { value.steps[1].retry_after_restart = "receipt_and_result_matched"; },
    (value) => { value.steps[2].high_water = "2"; },
    (value) => { value.steps[2].commit = "4"; },
    (value) => { value.steps[2].partition = 2; },
    (value) => { value.steps[2].changed_key_count = "1"; },
    (value) => { value.steps[2].delta.added = [total]; },
    (value) => { value.steps[2].outcomes = ["stale", "applied"]; },
    (value) => { value.steps[2].key_states[0].revision = "02"; },
    (value) => { value.steps[2].key_states = []; },
    (value) => { value.steps[2].key_states[0].state = "unseen"; },
    (value) => { value.steps[2].key_states = [{ state: "unseen", revision: null }]; },
  ];
  for (const mutate of mutations) {
    const value = structuredClone(report);
    mutate(value);
    assert.throws(() => parseSourceDeliveryRehearsal(value), /source delivery/);
  }
});
