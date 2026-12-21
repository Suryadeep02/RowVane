import assert from "node:assert/strict";
import test from "node:test";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { metricRegressionBlob, readReportEvidence } from "../src/report-rehearsal.ts";

const example = JSON.parse(readFileSync(new URL("../src/metric-decision-example.json", import.meta.url), "utf8"));
const canonical = (value) => value === null || typeof value !== "object" ? JSON.stringify(value) : Array.isArray(value)
  ? `[${value.map(canonical).join(",")}]`
  : `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(",")}}`;
const digest = (value) => createHash("sha256").update(canonical(value)).digest("hex");
const read = (value) => readReportEvidence(new Blob([JSON.stringify(value)]));
const bind = (value) => {
  delete value.binding_sha256;
  value.binding_sha256 = digest(value);
  return value;
};

test("opens the native-recorded metric decision with both complete result bags", async () => {
  const decision = await read(example);
  assert.equal(decision.format, "rowvane-metric-decision-v1");
  assert.equal(decision.proposal.choices.first.label, "Every shipment");
  assert.deepEqual(decision.observation.first, [{ values: ["east", "2"], multiplicity: "1" }]);
  assert.deepEqual(decision.observation.second, [{ values: ["east", "1"], multiplicity: "1" }]);
  assert.deepEqual(decision, example);
});

test("exports exactly one chosen native expectation and binds its complete synthetic prefix", async () => {
  const decision = await read(example);
  const history = decision.proposal.history.cases[decision.observation.case_index];
  const witness = { format: "rowvane-report-change-history-v1", cases: [
    { ...history, steps: history.steps.slice(0, decision.observation.step_count) },
  ] };
  for (const choice of ["first", "second"]) {
    const blob = await metricRegressionBlob(decision, choice);
    assert.equal(blob.type, "application/json");
    const artifact = JSON.parse(await blob.text());
    assert.equal(artifact.format, "rowvane-metric-regression-v1");
    assert.equal(artifact.choice, choice);
    assert.deepEqual(artifact.decision, decision);
    assert.deepEqual(artifact.expected, {
      columns: decision.review.cases[0].baseline_columns, rows: decision.observation[choice],
    });
    assert.equal(artifact.witness_sha256, digest(witness));
    const { binding_sha256, ...bound } = artifact;
    assert.equal(binding_sha256, digest(bound));
    assert.ok(blob.size < 1024 * 1024);
  }
});

test("regression export refuses no choice, rejection and altered evidence", async () => {
  const decision = await read(example);
  for (const choice of [undefined, "reject"]) {
    await assert.rejects(metricRegressionBlob(decision, choice), /choose/i);
  }
  const altered = structuredClone(decision);
  altered.observation.second[0].multiplicity = "2";
  await assert.rejects(metricRegressionBlob(altered, "second"), /metric decision/i);
});

test("metric decision accepts reordered and escaped fields but rejects repeated SQL", async () => {
  const reordered = Object.fromEntries(Object.entries(example).reverse());
  const text = JSON.stringify(reordered, null, 2).replace('"sql":', '"\\u0073ql":');
  assert.deepEqual(await readReportEvidence(new Blob([text])), example);
  const duplicate = text.replace('"\\u0073ql":', '"sql": "SELECT 0", "\\u0073ql":');
  await assert.rejects(readReportEvidence(new Blob([duplicate])), /metric decision/i);
});

test("metric decision requires exact integer tokens for the case and step", async () => {
  const text = JSON.stringify(example);
  for (const malformed of [
    text.replace('"step_count":1', '"step_count":1.000000000000000000009'),
    text.replace('"case_index":0', '"case_index":-0'),
    text.replace('"step_count":1', '"step_count":1e0'),
  ]) await assert.rejects(readReportEvidence(new Blob([malformed])), /metric decision/i);
});

test("metric decision rejects an impossible commit even when the observation and checks agree", async () => {
  const input = structuredClone(example);
  input.review.cases[0].checks[0].commit = "0";
  input.review.cases[0].checks[1].commit = input.observation.commit = "1";
  await assert.rejects(read(bind(input)), /metric decision/i);
});

test("metric decision accepts only the review fields recorded by a direct comparison", async () => {
  const input = structuredClone(example);
  input.review.minimization = { attempts: 1, accepted: 1, refused: 0, completed: true };
  await assert.rejects(read(bind(input)), /metric decision/i);
});

test("metric decision rejects result-only precision in the source schema", async () => {
  const input = structuredClone(example);
  input.schema.tables[0].columns[2].type = "decimal(29,0)";
  input.proposal.schema_sha256 = input.review.schema_sha256 = digest(input.schema);
  input.proposal_sha256 = digest(input.proposal);
  await assert.rejects(read(bind(input)), /metric decision/i);
});

test("metric decision rejects invalid output identifiers even when the columns match", async () => {
  const input = structuredClone(example);
  const review = input.review.cases[0];
  review.baseline_columns[0].name = review.candidate_columns[0].name = "warehouse\0";
  await assert.rejects(read(bind(input)), /metric decision/i);
});

test("metric decision checks text limits in cases after the first difference", async () => {
  const input = structuredClone(example);
  const history = structuredClone(input.proposal.history.cases[0]);
  const review = structuredClone(input.review.cases[0]);
  history.name = review.name = "Another correction";
  input.proposal.history.cases.push(history);
  input.review.cases.push(review);
  input.review.suite_sha256 = digest(input.proposal.history);
  input.proposal_sha256 = digest(input.proposal);
  await read(bind(input));
  review.checks[1].baseline_only[0].values[0] = "x".repeat(16_385);
  await assert.rejects(read(bind(input)), /metric decision/i);
});

test("metric decision rejects inconsistently bound interpretations, histories and observed bags", async () => {
  const alterations = [
    (data) => { data.proposal.choices.first.rule = "Use a different business rule"; },
    (data) => { [data.proposal.choices.first, data.proposal.choices.second] = [data.proposal.choices.second, data.proposal.choices.first]; },
    (data) => { data.schema.tables[0].columns[2].nullable = false; },
    (data) => { data.observation.step_count = 0; },
    (data) => { data.observation.commit = "100"; },
    (data) => { [data.observation.first, data.observation.second] = [data.observation.second, data.observation.first]; },
    (data) => { data.observation.second[0].multiplicity = "2"; },
    (data) => { data.observation.first.push(data.observation.first[0]); },
    (data) => { data.observation.first[0].values[1] = null; },
    (data) => {
      const overLimit = { values: ["x".repeat(16_385), "1"], multiplicity: "1" };
      data.observation.first.push(overLimit);
      data.observation.second.push(overLimit);
    },
    (data) => { data.review.cases[0].checks[1].baseline_only = [{ values: ["east", "3"], multiplicity: "1" }]; },
  ];
  for (const alter of alterations) {
    const input = structuredClone(example);
    alter(input);
    await assert.rejects(read(bind(input)), /metric decision/i);
  }
  const edited = structuredClone(example);
  edited.proposal.choices.second.label += " changed";
  await assert.rejects(read(edited), /metric decision/i);
});
