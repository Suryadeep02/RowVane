import assert from "node:assert/strict";
import test from "node:test";
import { MAX_CHART_ROWS, chartAxes, chartPalette, chartResult, makeResultChart } from "../src/result-chart.ts";

function result(rows, types = ["text", "int64"]) {
  return {
    instance_id: "instance", run_id: "run", view_id: "view", generation: "1", published_commit: "93",
    columns: types.map((data_type, index) => ({ name: ["group", "amount", "extra"][index], data_type, nullable: true })),
    rows: rows.map((values) => ({ multiplicity: "1", values: values.map((value, index) => ({ type: types[index], value })) })),
  };
}

test("uses the complete result at the same cut as the table and refuses every partial pin", () => {
  const current = result([["Retail", "21500"]]);
  const pin = { ...result([["Retail", "20000"]]), published_commit: "92", handle: "lease", offset: "0",
    next_cursor: null, total_rows: "1", total_multiplicity: "1" };
  assert.deepEqual(chartResult(current, undefined, false), { state: "ready", source: "current", result: current });
  assert.deepEqual(chartResult(current, pin, true), { state: "ready", source: "pinned", result: pin });
  for (const incomplete of [{ next_cursor: "next" }, { offset: "1" }, { total_rows: "2" }]) {
    assert.equal(chartResult(current, { ...pin, ...incomplete }, false).state, "partial");
  }
  assert.equal(chartResult(current, undefined, true).state, "limited");
  assert.equal(chartResult(undefined, undefined, false).state, "unavailable");
});

test("offers typed axes and requires two distinct columns", () => {
  const input = result([], ["text", "int64", "timestamp_utc", "int128", "decimal(18,4)", "bool"]);
  assert.deepEqual(chartAxes(input.columns), { dimensions: [0, 1, 2, 3], metrics: [1, 3, 4], series: [0, 1, 3] });
  const data = result([["1", "2"]], ["int64", "int64"]);
  for (const [dimension, metric] of [[1, 1], [-1, 1], [0, 2], [0, "1"]]) {
    assert.deepEqual(makeResultChart(data, dimension, metric), { error: "axes" });
  }
  assert.equal(makeResultChart(result([["1", true]], ["int64", "bool"]), 0, 1).error, "axes");
});

test("bars order UTF-8 and integer categories and measure signed values from exact zero", () => {
  const data = result([["\u{10000}", "9007199254740993.0001"], ["\ue000", "-9007199254740993.0001"],
    ["", "0.0000"]], ["text", "decimal(25,4)"]);
  const chart = makeResultChart(data, 0, 1);
  assert.equal(chart.kind, "bars");
  assert.equal(chart.zero, 50);
  assert.deepEqual(chart.points.map(({ label, value, position }) => [label, value, position]), [
    ['""', "0.0000", 50], ['"\ue000"', "-9007199254740993.0001", 0],
    ['"\u{10000}"', "9007199254740993.0001", 100],
  ]);
  const integers = makeResultChart(result([["10", "0"], ["-2", "0"]], ["int64", "int128"]), 0, 1);
  assert.equal(integers.zero, 50);
  assert.deepEqual(integers.points.map(({ label, position }) => [label, position]), [["-2", 50], ["10", 50]]);
  const liabilities = makeResultChart(result([["Small", "-1"], ["Large", "-4"]]), 0, 1);
  assert.equal(liabilities.zero, 100);
  assert.deepEqual(liabilities.points.map(({ position }) => position), [0, 75]);
  assert.equal(makeResultChart(result([["Retail", "1"]]), 0, 1).zero, 0);
});

test("time points use exact UTC microseconds and actual numeric distances", () => {
  const data = result([["9007199254741002", "9007199254740997"], ["9007199254740992", "9007199254740993"],
    ["9007199254740993", "9007199254740995"]], ["timestamp_utc", "int128"]);
  const chart = makeResultChart(data, 0, 1);
  assert.equal(chart.kind, "time");
  assert.deepEqual(chart.points.map(({ dimension, time, position, value }) => [dimension, time, position, value]), [
    ["9007199254740992", 0, 0, "9007199254740993"], ["9007199254740993", 10, 50, "9007199254740995"],
    ["9007199254741002", 100, 100, "9007199254740997"],
  ]);
  assert.match(chart.points[0].label, /\.740992Z$/);
  assert.match(chart.points[1].label, /\.740993Z$/);
  assert.deepEqual([chart.minimum, chart.maximum], ["9007199254740993", "9007199254740997"]);
  const negative = makeResultChart(result([["-1", "4"], ["0", "4"]], ["timestamp_utc", "int64"]), 0, 1);
  assert.equal(negative.points[0].label, "1969-12-31T23:59:59.999999Z");
  assert.equal(negative.points[1].label, "1970-01-01T00:00:00.000000Z");
  assert.deepEqual(negative.points.map(({ position }) => position), [50, 50]);
  const endpoints = makeResultChart(result([["9223372036854775807", "3"], ["-9223372036854775808", "1"]],
    ["timestamp_utc", "int64"]), 0, 1);
  assert.deepEqual(endpoints.points.map(({ label, time }) => [label, time]), [
    ["-9223372036854775808 µs since Unix epoch", 0], ["9223372036854775807 µs since Unix epoch", 100],
  ]);
});

test("refuses ambiguous inputs and oversized or incomplete charts instead of omitting rows", () => {
  const many = result(Array.from({ length: MAX_CHART_ROWS }, (_, index) => [String(index), "2"]));
  assert.equal(makeResultChart(many, 0, 1).points.length, MAX_CHART_ROWS);
  assert.equal(makeResultChart({ ...many, rows: [...many.rows, ...result([["added", "3"]]).rows] }, 0, 1).error, "rows");
  assert.equal(makeResultChart(result([]), 0, 1).error, "empty");
  assert.equal(makeResultChart(result([["long 👋".repeat(80), "1"]]), 0, 1).error, "label");
  assert.equal(makeResultChart(result([["a", "1"], ["a", "2"]]), 0, 1).error, "duplicate");
  assert.equal(makeResultChart(result([[null, "1"]]), 0, 1).error, "dimension");
  assert.equal(makeResultChart(result([["a", null]]), 0, 1).error, "metric");
  const multiple = result([["a", "1"]]);
  multiple.rows[0].multiplicity = "9007199254740993";
  assert.equal(makeResultChart(multiple, 0, 1).error, "multiplicity");
});

test("splits coincident and sparse UTC buckets using one exact domain and stable UTF-8 series order", () => {
  const data = result([
    ["9007199254741012", "9007199254740997.0004", "\u{10000}"],
    ["9007199254740992", "9007199254740993.0004", "\ue000"],
    ["9007199254740992", "9007199254740993.0001", "\u{10000}"],
    ["9007199254740997", "9007199254740994.0002", "\ue000"],
  ], ["timestamp_utc", "decimal(25,4)", "text"]);
  const chart = makeResultChart(data, 0, 1, 2);
  assert.equal(chart.kind, "time");
  assert.deepEqual(chart.legend, [{ value: "\ue000", label: '"\ue000"' }, { value: "\u{10000}", label: '"\u{10000}"' }]);
  assert.deepEqual(chart.points.map(({ dimension, series, time, value, position }) => [dimension, series, time, value, position]), [
    ["9007199254740992", 0, 0, "9007199254740993.0004", 0.007499],
    ["9007199254740992", 1, 0, "9007199254740993.0001", 0],
    ["9007199254740997", 0, 25, "9007199254740994.0002", 25.000624],
    ["9007199254741012", 1, 100, "9007199254740997.0004", 100],
  ]);
  assert.equal(new Set(chart.points.map((point) => point.id)).size, data.rows.length);
  const reversed = makeResultChart({ ...data, rows: [...data.rows].reverse() }, 0, 1, 2);
  assert.deepEqual(reversed, chart);
  assert.equal(makeResultChart(data, 0, 1).error, "duplicate");
});

test("split category bars share one signed zero and sort numeric series by exact integers", () => {
  const data = result([["Retail", "2.0000", "10"], ["Business", "-4.0000", "-2"],
    ["Retail", "-2.0000", "-2"], ["Other", "4.0000", "10"]], ["text", "decimal(25,4)", "int128"]);
  const chart = makeResultChart(data, 0, 1, 2);
  assert.equal(chart.zero, 50);
  assert.deepEqual(chart.legend.map(({ value }) => value), ["-2", "10"]);
  assert.deepEqual(chart.points.map(({ dimension, series, position, value }) => [dimension, series, position, value]), [
    ["Business", 0, 0, "-4.0000"], ["Other", 1, 100, "4.0000"],
    ["Retail", 0, 25, "-2.0000"], ["Retail", 1, 75, "2.0000"],
  ]);
});

test("keeps unusual category and series keys distinct and refuses ambiguous or oversized splits", () => {
  const typed = (rows) => result(rows, ["text", "int64", "text"]);
  const complex = makeResultChart(typed([["a,b", "1", "c"], ["a", "2", "b,c"], ["", "3", ""]]), 0, 1, 2);
  assert.equal(new Set(complex.points.map((point) => point.id)).size, 3);
  assert.equal(makeResultChart(typed([["a", "1", "A"], ["a", "2", "A"]]), 0, 1, 2).error, "duplicate");
  assert.equal(makeResultChart(typed([["a", "1", null]]), 0, 1, 2).error, "series_null");
  assert.equal(makeResultChart(typed([["a", "1", "z".repeat(257)]]), 0, 1, 2).error, "label");
  const split = (length) => typed(Array.from({ length }, (_, index) => ["a", String(index), `Series ${index}`]));
  assert.equal(makeResultChart(split(4), 0, 1, 2).legend.length, 4);
  assert.equal(makeResultChart(split(5), 0, 1, 2).error, "series_limit");
  const distinct = typed([["a", "1", "A"]]);
  for (const invalid of [0, 1, -1, 3]) assert.equal(makeResultChart(distinct, 0, 1, invalid).error, "axes");
  assert.equal(makeResultChart(result([["Category", "1", "0"]], ["text", "int64", "timestamp_utc"]), 0, 1, 2).error, "axes");
});

test("chart palette preserves surviving series and reuses slots within the active series limit", () => {
  const legend = (...names) => names.map((value) => ({ value, label: value }));
  const original = chartPalette(legend("East", "West"));
  assert.deepEqual([...original], [["East", 0], ["West", 1]]);
  const removed = chartPalette(legend("West"), original);
  assert.deepEqual([...removed], [["West", 1]]);
  const added = chartPalette(legend("Central", "South", "West", "Zenith"), removed);
  assert.deepEqual([...added].sort(), [["Central", 0], ["South", 2], ["West", 1], ["Zenith", 3]]);
  const disjoint = chartPalette(legend("A", "B", "C", "D"), added);
  assert.deepEqual([...disjoint], [["A", 0], ["B", 1], ["C", 2], ["D", 3]]);
  assert.deepEqual([...original], [["East", 0], ["West", 1]]);
});
