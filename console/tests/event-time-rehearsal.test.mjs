import assert from "node:assert/strict";
import test from "node:test";
import demo from "../src/event-time-example.json" with { type: "json" };
import { parseEventTimeRehearsal, readReportEvidence } from "../src/report-rehearsal.ts";

test("the built-in walkthrough is a valid native evidence file", async () => {
  const evidence = parseEventTimeRehearsal(demo);
  assert.deepEqual(evidence, demo);
  assert.deepEqual(await readReportEvidence(new Blob([JSON.stringify(demo)])), demo);
  const watermarkReady = evidence.steps.at(-2);
  assert.equal(watermarkReady.watermark.status, "ready");
  assert.equal(watermarkReady.rolling_clock.status, "waiting");
  assert.equal(evidence.steps.at(-1).readiness, "ready");
  assert.equal(evidence.steps.at(-1).delta.added[0].multiplicity, evidence.steps.at(-1).delta.removed[0].multiplicity);
});

test("event-time evidence can flag an early readiness assumption", () => {
  const wrong = structuredClone(demo);
  wrong.steps.pop();
  wrong.steps.at(-1).expected_readiness = "ready";
  wrong.outcome = "counterexample";
  assert.deepEqual(parseEventTimeRehearsal(wrong), wrong);
});

test("event-time evidence rejects shifted partition progress, clocks and verdicts", () => {
  const changes = [
    (input) => { input.steps[0].positions[1].offset = "1"; },
    (input) => { input.steps[1].positions[0].offset = "2"; },
    (input) => { input.steps[1].rolling_clock.observed = "21000000"; },
    (input) => { input.steps[2].watermark.status = "ready"; },
    (input) => { input.steps[3].watermark.observed = "0000"; },
    (input) => { input.steps[4].readiness = "ready"; },
    (input) => { input.steps[4].delta.added = [{ values: ["1"], multiplicity: "1" }]; },
    (input) => { input.steps[5].rolling_clock.status = "waiting"; },
    (input) => { input.steps[5].expected_readiness = "waiting"; },
    (input) => { input.outcome = "counterexample"; },
  ];
  for (const change of changes) {
    const invalid = structuredClone(demo);
    change(invalid);
    assert.throws(() => parseEventTimeRehearsal(invalid), /event-time/);
  }
});

test("an expired delivery cannot advance its offset, commit or report rows", () => {
  const refused = {
    ...demo.steps[0], name: "Expired delivery", commit: "4",
    positions: demo.steps[0].positions.map((position) => ({ ...position, offset: "0", status: "waiting" })),
    rejection: "WINDOW_EXPIRED", expected_rejection: "WINDOW_EXPIRED",
    delta: { added: [], removed: [] },
  };
  const result = { ...demo, steps: [refused, ...demo.steps] };
  assert.deepEqual(parseEventTimeRehearsal(result), result);
  const corrupt = structuredClone(result);
  corrupt.steps[0].delta.added = demo.steps[0].delta.added;
  assert.throws(() => parseEventTimeRehearsal(corrupt), /event-time/);
  const unexpected = { ...demo, outcome: "counterexample", steps: [{ ...refused, expected_rejection: null }] };
  assert.deepEqual(parseEventTimeRehearsal(unexpected), unexpected);
});

test("the effective watermark needs a declaration from every partition", () => {
  const early = structuredClone(demo);
  early.requirements.offsets[1] = "0";
  early.requirements.rolling_time = "20000000";
  early.steps = [early.steps[0]];
  const step = early.steps[0];
  step.positions[1].status = "ready";
  step.watermark = { observed: "25000000", status: "ready" };
  step.rolling_clock.status = step.readiness = step.expected_readiness = "ready";
  assert.throws(() => parseEventTimeRehearsal(early), /event-time/);

  const oneWatermark = structuredClone(demo);
  oneWatermark.steps = oneWatermark.steps.slice(0, 3);
  oneWatermark.steps[2].watermark = { observed: "26000000", status: "ready" };
  assert.throws(() => parseEventTimeRehearsal(oneWatermark), /event-time/);
});
