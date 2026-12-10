import assert from "node:assert/strict";
import test from "node:test";
import { compareChartCuts, makeChartComparison } from "../src/result-chart-comparison.ts";
import { MAX_CHART_ROWS } from "../src/result-chart.ts";

const base = { instance_id: "instance", run_id: "run", view_id: "view", generation: "1" };

function result(published_commit, rows, types = ["text", "decimal(25,4)"]) {
  return { ...base, published_commit,
    columns: types.map((data_type, index) => ({ name: ["group", "metric", "split"][index], data_type, nullable: true })),
    rows: rows.map((row) => ({ multiplicity: "1", values: row.map((value, index) => ({ type: types[index], value })) })),
  };
}

function pin(result) {
  return { ...result, handle: "active-pin", offset: "0", next_cursor: null, total_rows: String(result.rows.length),
    total_multiplicity: String(result.rows.length) };
}

test("chart comparison binds newer results to one complete active pin and exact report schema", () => {
  const before = pin(result("9007199254740992", [["Retail", "2.0000"]]));
  const after = result("9007199254740993", [["Retail", "3.0000"]]);
  assert.deepEqual(compareChartCuts(before, after), { before, after });
  for (const current of [undefined, { ...after, published_commit: before.published_commit },
    { ...after, published_commit: "9007199254740991" }, { ...after, instance_id: "other" },
    { ...after, run_id: "other" }, { ...after, generation: "2" }, { ...after, view_id: "other" },
    { ...after, columns: [...after.columns].reverse() }, { ...after, columns: after.columns.slice(1) },
    { ...after, columns: after.columns.map((column) => ({ ...column, nullable: false })) }]) {
    assert.equal(compareChartCuts(before, current), undefined);
  }
  for (const partial of [{ offset: "1" }, { next_cursor: "next" }, { total_rows: "2" }]) {
    assert.equal(compareChartCuts({ ...before, ...partial }, after), undefined);
  }
  assert.equal(compareChartCuts(before, after, true), undefined);
  assert.equal(compareChartCuts(before, after, false, true), undefined);
  assert.equal(compareChartCuts(undefined, after), undefined);
});

test("compares signed fixed decimals and keeps added and removed zeros distinct from missing points", () => {
  const before = pin(result("8", [["Retail", "-9007199254740993.0001"], ["Removed", "0.0000"], ["Equal", "2.0000"]]));
  const after = result("9", [["Retail", "0.0000"], ["Added", "0.0000"], ["Equal", "2.0000"]]);
  const chart = makeChartComparison({ before, after }, 0, 1);
  assert.deepEqual(chart.points.map(({ label, before, after, delta }) => [label, before?.value, after?.value, delta]), [
    ['"Added"', undefined, "0.0000", undefined], ['"Equal"', "2.0000", "2.0000", "0.0000"],
    ['"Removed"', "0.0000", undefined, undefined], ['"Retail"', "-9007199254740993.0001", "0.0000", "9007199254740993.0001"],
  ]);
  assert.equal(chart.points[0].after.position, chart.zero);
  assert.equal(chart.points[1].before.position, 100);
  assert.equal(chart.points[1].after.position, 100);
  assert.equal(chart.points[3].before.position, 0);
  assert.equal(chart.points[3].after.position, chart.zero);
});

test("keeps exact integer differences beyond INT128 and canonical negative decimal differences", () => {
  const minimum = "-170141183460469231731687303715884105728";
  const maximum = "170141183460469231731687303715884105727";
  const types = ["text", "int128"];
  const before = pin(result("7", [["Value", minimum]], types));
  const after = result("8", [["Value", maximum]], types);
  assert.equal(makeChartComparison({ before, after }, 0, 1).points[0].delta, "340282366920938463463374607431768211455");
  assert.equal(makeChartComparison({ before: after, after: before }, 0, 1).points[0].delta,
    "-340282366920938463463374607431768211455");
  const fixed = makeChartComparison({ before: pin(result("9", [["A", "1.1000"]])), after: result("10", [["A", "1.0999"]]) }, 0, 1);
  assert.equal(fixed.points[0].delta, "-0.0001");
});

test("joins UTC and series exactly with sorted output, even if one cut is empty", () => {
  const types = ["timestamp_utc", "int64", "text"];
  const before = pin(result("19", [["1", "12", "é"], ["0", "0", "é"], ["0", "1", "z"]], types));
  const after = result("20", [["0", "7", "é"], ["1", "10", "z"], ["0", "1", "z"]], types);
  const chart = makeChartComparison({ before, after }, 0, 1, 2);
  assert.deepEqual(chart.points.map(({ label, series, before, after }) => [label, series, before?.value, after?.value]), [
    ["1970-01-01T00:00:00.000000Z", '"z"', "1", "1"], ["1970-01-01T00:00:00.000000Z", '"é"', "0", "7"],
    ["1970-01-01T00:00:00.000001Z", '"z"', undefined, "10"], ["1970-01-01T00:00:00.000001Z", '"é"', "12", undefined],
  ]);
  const emptyBefore = pin(result("19", [], types));
  const emptyAfter = result("20", [], types);
  assert.equal(makeChartComparison({ before: emptyBefore, after }, 0, 1, 2).points.every((point) => !point.before), true);
  assert.equal(makeChartComparison({ before, after: emptyAfter }, 0, 1, 2).points.every((point) => !point.after), true);
  assert.deepEqual(makeChartComparison({ before: emptyBefore, after: emptyAfter }, 0, 1, 2), { error: "empty" });
});

test("refuses an ambiguous side and bounds the complete union of rows and series", () => {
  const rows = Array.from({ length: MAX_CHART_ROWS }, (_, index) => [`Category ${index}`, "2.0000"]);
  const before = pin(result("1", rows));
  const extra = result("2", [["Another category", "2.0000"]]);
  assert.deepEqual(makeChartComparison({ before, after: extra }, 0, 1), { error: "rows" });
  const duplicate = result("2", [["Duplicate", "1.0000"], ["Duplicate", "2.0000"]]);
  assert.deepEqual(makeChartComparison({ before, after: duplicate }, 0, 1), { error: "duplicate", side: "preview" });
  const types = ["text", "int64", "text"];
  const oldSplit = pin(result("1", [["a", "1", "A"], ["a", "1", "B"], ["a", "1", "C"]], types));
  const newSplit = result("2", [["a", "1", "C"], ["a", "1", "D"], ["a", "1", "E"]], types);
  assert.deepEqual(makeChartComparison({ before: oldSplit, after: newSplit }, 0, 1, 2), { error: "series_limit" });
});
