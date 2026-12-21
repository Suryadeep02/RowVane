import assert from "node:assert/strict";
import test from "node:test";
import { catalogTables } from "../src/client.ts";
import { joinedReportSql, reportSql, windowReportTables } from "../src/report-query.ts";

const columns = [
  { column_id: "sku", name: "Item ID", type: "int64", nullable: false },
  { column_id: "qty", name: 'On "Hand"', type: "decimal(12,2)", nullable: true },
  { column_id: "category", name: "total", type: "text", nullable: true },
  { column_id: "available", name: "row_count", type: "bool", nullable: true },
];
const table = {
  operation: "create_table",
  catalog_id: "warehouse",
  schema_version: "2",
  definition: { name: 'Warehouse "Stock"', primary_key_column_id: "sku", columns },
};

test("projection follows catalog order and quotes SQL identifiers", () => {
  assert.equal(
    reportSql(table, { kind: "rows", columns: ["qty", "sku"] }),
    'SELECT "Item ID", "On ""Hand""" FROM "Warehouse ""Stock"""',
  );
  for (const selection of [[], ["retired"], ["sku", "sku"]]) {
    assert.equal(reportSql(table, { kind: "rows", columns: selection }), undefined);
  }
});

test("count can use a nullable group and avoids duplicate aliases", () => {
  assert.equal(
    reportSql(table, { kind: "count" }),
    'SELECT COUNT(*) AS "row_count" FROM "Warehouse ""Stock"""',
  );
  assert.equal(
    reportSql(table, { kind: "count", group: "available" }),
    'SELECT "row_count", COUNT(*) AS "row_count_value" FROM "Warehouse ""Stock""" GROUP BY "row_count"',
  );
  assert.equal(reportSql(table, { kind: "count", group: "stale" }), undefined);
});

test("sum requires a current numeric column and keeps the grouping name distinct", () => {
  assert.equal(
    reportSql(table, { kind: "sum", column: "qty", group: "category" }),
    'SELECT "total", SUM("On ""Hand""") AS "total_value" FROM "Warehouse ""Stock""" GROUP BY "total"',
  );
  assert.equal(
    reportSql(table, { kind: "sum", column: "sku" }),
    'SELECT SUM("Item ID") AS "total" FROM "Warehouse ""Stock"""',
  );
  for (const column of ["category", "available", "retired"]) {
    assert.equal(reportSql(table, { kind: "sum", column }), undefined);
  }
});

test("guided distinct reports and additional aggregates keep exact SQL and aliases", () => {
  const source = ' FROM "Warehouse ""Stock"""';
  assert.equal(reportSql(table, { kind: "rows", columns: ["category", "available"], distinct: true }),
    'SELECT DISTINCT "total", "row_count"' + source);
  assert.equal(reportSql(table, { kind: "rows", columns: ["category"], distinct: true },
    [{ column: "available", operator: "eq", value: "true" }]), 'SELECT DISTINCT "total"' + source + ' WHERE "row_count" = TRUE');
  for (const [kind, column, expression, name] of [
    ["count_distinct", "category", 'COUNT(DISTINCT "total")', "distinct_count"],
    ["min", "category", 'MIN("total")', "minimum"],
    ["max", "available", 'MAX("row_count")', "maximum"],
    ["avg", "qty", 'AVG("On ""Hand""")', "average"],
  ]) {
    assert.equal(reportSql(table, { kind, column }), `SELECT ${expression} AS "${name}"` + source);
    assert.equal(reportSql(table, { kind, column: "removed" }), undefined);
  }
  assert.equal(reportSql(table, { kind: "avg", column: "category" }), undefined);
  const aliasTable = { ...table, definition: { ...table.definition,
    columns: [...columns, { column_id: "average", name: "average", type: "text", nullable: true }],
  } };
  assert.equal(reportSql(aliasTable, { kind: "avg", column: "qty", group: "average" }),
    'SELECT "average", AVG("On ""Hand""") AS "average_value"' + source + ' GROUP BY "average"');
});

test("typed filters generate exact literals and precede grouping", () => {
  const filters = [
    { column: "sku", operator: "ge", value: "-9223372036854775808" },
    { column: "category", operator: "eq", value: "O'Reilly; North" },
    { column: "available", operator: "ne", value: "false" },
    { column: "qty", operator: "is_not_null" },
  ];
  assert.equal(reportSql(table, { kind: "sum", column: "qty", group: "category" }, filters),
    'SELECT "total", SUM("On ""Hand""") AS "total_value" FROM "Warehouse ""Stock""" '
    + 'WHERE "Item ID" >= -9223372036854775808 AND "total" = \'O\'\'Reilly; North\' AND "row_count" <> FALSE AND "On ""Hand""" IS NOT NULL '
    + 'GROUP BY "total"');
  assert.equal(reportSql(table, { kind: "count" }, [{ column: "category", operator: "eq", value: "" }]),
    'SELECT COUNT(*) AS "row_count" FROM "Warehouse ""Stock""" WHERE "total" = \'\'');
  assert.equal(reportSql(table, { kind: "rows", columns: ["sku"] }, [{ column: "category", operator: "is_null" }]),
    'SELECT "Item ID" FROM "Warehouse ""Stock""" WHERE "total" IS NULL');
});

test("filters refuse stale columns, incompatible operators and noncanonical values", () => {
  const count = { kind: "count" };
  const numeric = { column: "sku", operator: "eq", value: "0" };
  for (const filter of [
    { ...numeric, column: "retired" }, { ...numeric, operator: "not_supported" },
    { ...numeric, value: "01" }, { ...numeric, value: "9223372036854775808" },
    { ...numeric, value: "-9223372036854775809" }, { ...numeric, value: "1e3" },
    { ...numeric, operator: "is_null" }, { column: "qty", operator: "eq", value: "1.20" },
    { column: "available", operator: "gt", value: "true" }, { column: "available", operator: "eq", value: "yes" },
    { column: "category", operator: "ne", value: "\0" }, { column: "category", operator: "eq", value: "\ud800" },
    { column: "category", operator: "eq", value: "’".repeat(6000) },
  ]) {
    assert.equal(reportSql(table, count, [filter]), undefined, JSON.stringify(filter).slice(0, 80));
  }
  assert.equal(reportSql(table, count, Array(5).fill(numeric)), undefined);
});

test("the full draft limit counts escaped literals and every combined condition", () => {
  const count = { kind: "count" };
  const quoteFilter = { column: "category", operator: "eq", value: "'".repeat(12_000) };
  const valid = reportSql(table, count, [quoteFilter]);
  assert.ok(valid);
  assert.equal((valid.match(/'/g) ?? []).length, 24_002);
  assert.equal(reportSql(table, count, [quoteFilter, quoteFilter]), undefined);
  assert.equal(reportSql(table, count, [{ ...quoteFilter, value: "'".repeat(16_384) }]), undefined);
});

const details = {
  operation: "create_table",
  catalog_id: "details",
  definition: { name: 'Details "2026"', primary_key_column_id: "details_sku", columns: [
    { column_id: "details_sku", name: "Item ID", type: "int64", nullable: false },
    { column_id: "details_name", name: "right_Item ID", type: "text", nullable: false },
    { column_id: "details_qty", name: "right count", type: "decimal(9,2)", nullable: true },
  ] },
};
const relationship = { join: "left", leftKey: "sku", rightKey: "details_sku" };

test("joined rows preserve table order and alias colliding selected column names", () => {
  const query = { kind: "rows", columns: [
    { side: "right", id: "details_name" }, { side: "right", id: "details_sku" },
    { side: "left", id: "category" }, { side: "left", id: "sku" },
  ] };
  assert.equal(joinedReportSql(table, details, relationship, query),
    'SELECT left_table."Item ID" AS "left_Item ID", left_table."total" AS "total", '
    + 'right_table."Item ID" AS "right_Item ID_", right_table."right_Item ID" AS "right_Item ID" '
    + 'FROM "Warehouse ""Stock""" AS left_table LEFT JOIN "Details ""2026""" AS right_table '
    + 'ON left_table."Item ID" = right_table."Item ID"');
  assert.match(joinedReportSql(table, details, { ...relationship, join: "inner" }, query), / INNER JOIN /);
});

test("joined counts group by either table with an unambiguous output name", () => {
  const clause = 'FROM "Warehouse ""Stock""" AS left_table LEFT JOIN "Details ""2026""" AS right_table '
    + 'ON left_table."Item ID" = right_table."Item ID"';
  assert.equal(joinedReportSql(table, details, relationship, { kind: "count" }), 'SELECT COUNT(*) AS "row_count" ' + clause);
  assert.equal(joinedReportSql(table, details, relationship, { kind: "count", group: { side: "left", id: "available" } }),
    'SELECT left_table."row_count" AS "row_count", COUNT(*) AS "row_count_value" ' + clause + ' GROUP BY left_table."row_count"');
  assert.equal(joinedReportSql(table, details, relationship, { kind: "count", group: { side: "right", id: "details_name" } }),
    'SELECT right_table."right_Item ID" AS "right_Item ID", COUNT(*) AS "row_count" ' + clause + ' GROUP BY right_table."right_Item ID"');
});

test("joined sums preserve exact left numeric fields, nullable groups and qualified filters", () => {
  const clause = ' FROM "Warehouse ""Stock""" AS left_table LEFT JOIN "Details ""2026""" AS right_table '
    + 'ON left_table."Item ID" = right_table."Item ID"';
  assert.equal(joinedReportSql(table, details, relationship, { kind: "sum", column: "qty" }),
    'SELECT SUM(left_table."On ""Hand""") AS "total"' + clause);
  assert.equal(joinedReportSql(table, details, relationship, { kind: "sum", column: "sku", group: { side: "left", id: "category" } }),
    'SELECT left_table."total" AS "total", SUM(left_table."Item ID") AS "total_value"' + clause + ' GROUP BY left_table."total"');
  assert.equal(joinedReportSql(table, details, relationship, { kind: "sum", column: "qty", group: { side: "right", id: "details_name" } },
    [{ column: "right:details_sku", operator: "is_null" }]),
    'SELECT right_table."right_Item ID" AS "right_Item ID", SUM(left_table."On ""Hand""") AS "total"' + clause
    + ' WHERE right_table."Item ID" IS NULL GROUP BY right_table."right_Item ID"');
  for (const column of ["category", "available", "details_qty", "removed"]) {
    assert.equal(joinedReportSql(table, details, relationship, { kind: "sum", column }), undefined);
  }
  assert.equal(joinedReportSql(table, details, relationship, { kind: "sum", column: "qty", group: { side: "right", id: "missing" } }), undefined);
});

test("joined filters qualify the source column and honor the left join's nullable right side", () => {
  const query = { kind: "count", group: { side: "left", id: "category" } };
  const filters = [
    { column: "left:sku", operator: "ge", value: "9007199254740993" },
    { column: "right:details_sku", operator: "is_null" },
  ];
  assert.equal(joinedReportSql(table, details, relationship, query, filters),
    'SELECT left_table."total" AS "total", COUNT(*) AS "row_count" FROM "Warehouse ""Stock""" AS left_table '
    + 'LEFT JOIN "Details ""2026""" AS right_table ON left_table."Item ID" = right_table."Item ID" '
    + 'WHERE left_table."Item ID" >= 9007199254740993 AND right_table."Item ID" IS NULL GROUP BY left_table."total"');
  assert.equal(joinedReportSql(table, details, { ...relationship, join: "inner" }, query, filters), undefined);
  assert.equal(joinedReportSql(table, details, relationship, query, [{ ...filters[0], column: "right:sku" }]), undefined);
});

test("join drafts reject invalid relationship keys, projections and oversized aliases", () => {
  const query = { kind: "rows", columns: [{ side: "left", id: "sku" }, { side: "right", id: "details_sku" }] };
  for (const selector of [
    { ...relationship, leftKey: "removed" }, { ...relationship, rightKey: "" },
    { ...relationship, leftKey: "qty", rightKey: "details_qty" }, { ...relationship, join: "cross" },
  ]) {
    assert.equal(joinedReportSql(table, details, selector, query), undefined);
  }
  assert.equal(joinedReportSql(table, table, relationship, query), undefined);
  const removed = { side: "right", id: "removed" };
  const duplicate = query.columns[0];
  for (const columns of [[], [removed], [duplicate, duplicate]]) {
    assert.equal(joinedReportSql(table, details, relationship, { kind: "rows", columns }), undefined);
  }
  assert.equal(joinedReportSql(table, details, relationship, { kind: "count", group: removed }), undefined);
  const wide = { ...details, definition: { ...details.definition,
    columns: [{ ...details.definition.columns[0], name: "欄".repeat(5_000) }, ...details.definition.columns.slice(1)],
  } };
  assert.equal(joinedReportSql(table, wide, relationship, query), undefined);
});

test("report drafts use effective columns after an additive schema migration", () => {
  const original = { ...table, definition: { ...table.definition, columns: columns.slice(0, 2) } };
  const [current] = catalogTables({
    operations: [original],
    tables: [{ table_id: table.catalog_id, schema_version: "2", definition: table.definition }],
  });
  const query = { kind: "sum", column: "qty", group: "category" };
  assert.equal(reportSql(original, query), undefined);
  assert.equal(
    reportSql(current, query),
    'SELECT "total", SUM("On ""Hand""") AS "total_value" FROM "Warehouse ""Stock""" GROUP BY "total"',
  );
});

const eventTable = {
  ...table,
  definition: {
    ...table.definition,
    columns: [...columns,
      { column_id: "recorded", name: 'Recorded "UTC"', type: "timestamp_utc", nullable: false },
      { column_id: "optional", name: "Optional time", type: "timestamp_utc", nullable: true },
    ],
  },
};

test("window drafts use only tables with matching source schema and a required UTC timestamp", () => {
  const unbound = { ...eventTable, catalog_id: "unbound" };
  const nullable = { ...eventTable, catalog_id: "nullable", definition: {
    ...eventTable.definition,
    columns: eventTable.definition.columns.filter((column) => column.column_id !== "recorded"),
  } };
  assert.deepEqual(windowReportTables([unbound, eventTable, nullable], [
    { table_id: table.catalog_id, schema_version: "1" },
    { table_id: nullable.catalog_id, schema_version: "2" },
  ]), []);
  assert.deepEqual(windowReportTables([unbound, eventTable, nullable], [
    { table_id: table.catalog_id, schema_version: "2" },
  ]), [eventTable]);
});

test("window count drafts quote names and convert whole seconds to exact microseconds", () => {
  const query = { kind: "window_count", column: "recorded", width: "60", lateness: "5", retention: "3600" };
  const key = 'TUMBLE_START("Recorded ""UTC""", 60000000, 0, 5000000, 3600000000)';
  assert.equal(reportSql(eventTable, query),
    'SELECT ' + key + ' AS "window_start", COUNT(*) AS "row_count" FROM "Warehouse ""Stock""" GROUP BY ' + key);
  assert.match(reportSql(eventTable, { ...query, retention: "18446744073709" }), /18446744073709000000/);
  assert.match(reportSql(eventTable, { ...query, lateness: "0", retention: "0" }), /, 0, 0, 0\)/);
  for (const change of [
    { column: "optional" }, { column: "sku" }, { column: "missing" },
    { width: "0" }, { width: "-1" }, { width: "1.5" }, { width: "1e3" },
    { width: "9223372036855" }, { lateness: "-1" }, { retention: "4" },
    { retention: "18446744073710" }, { retention: "" },
  ]) {
    assert.equal(reportSql(eventTable, { ...query, ...change }), undefined);
  }
});

test("window SUM drafts support exact numeric measures and optional categories", () => {
  const query = { kind: "window_sum", column: "recorded", measure: "qty", width: "3600", lateness: "5", retention: "7200" };
  const key = 'TUMBLE_START("Recorded ""UTC""", 3600000000, 0, 5000000, 7200000000)';
  const from = ' FROM "Warehouse ""Stock""" GROUP BY ' + key;
  assert.equal(reportSql(eventTable, query), `SELECT ${key} AS "window_start", SUM("On ""Hand""") AS "total"${from}`);
  assert.equal(reportSql(eventTable, { ...query, group: "category" }),
    `SELECT ${key} AS "window_start", "total", SUM("On ""Hand""") AS "total_value"${from}, "total"`);
  assert.equal(reportSql(eventTable, { ...query, measure: "sku", group: "available" }),
    `SELECT ${key} AS "window_start", "row_count", SUM("Item ID") AS "total"${from}, "row_count"`);
  for (const change of [
    { measure: "category" }, { measure: "available" }, { measure: "recorded" }, { measure: "missing" },
    { group: "missing" }, { column: "optional" }, { width: "0" }, { retention: "4" },
  ]) {
    assert.equal(reportSql(eventTable, { ...query, ...change }), undefined);
  }
  assert.equal(reportSql(eventTable, query, [{ column: "qty", operator: "is_not_null" }]), undefined);
});

test("a category named like a window or count output keeps all output names unique", () => {
  const aliasTable = { ...eventTable, definition: { ...eventTable.definition, columns: [
    ...eventTable.definition.columns, { column_id: "bucket", name: "window_start", type: "text", nullable: true },
  ] } };
  const settings = { column: "recorded", width: "1", lateness: "0", retention: "5" };
  const key = 'TUMBLE_START("Recorded ""UTC""", 1000000, 0, 0, 5000000)';
  const from = ' FROM "Warehouse ""Stock""" GROUP BY ' + key;
  assert.equal(reportSql(aliasTable, { ...settings, kind: "window_count", group: "bucket" }),
    `SELECT ${key} AS "window_start_value", "window_start", COUNT(*) AS "row_count"${from}, "window_start"`);
  assert.equal(reportSql(aliasTable, { ...settings, kind: "window_count", group: "available" }),
    `SELECT ${key} AS "window_start", "row_count", COUNT(*) AS "row_count_value"${from}, "row_count"`);
  assert.equal(reportSql(aliasTable, { ...settings, kind: "window_sum", measure: "qty", group: "bucket" }),
    `SELECT ${key} AS "window_start_value", "window_start", SUM("On ""Hand""") AS "total"${from}, "window_start"`);
  assert.equal(reportSql(aliasTable, { ...settings, kind: "window_count", group: "retired" }), undefined);
});

test("rolling count drafts keep required timestamps, exact durations and optional typed filters", () => {
  const query = { kind: "rolling_count", column: "recorded", horizon: "10", future: "5" };
  const base = 'SELECT COUNT(*) AS "row_count" FROM "Warehouse ""Stock""" WHERE ';
  const predicate = 'ROLLING_LAST("Recorded ""UTC""", 10000000, 5000000)';
  assert.equal(reportSql(eventTable, query), base + predicate);
  assert.equal(reportSql(eventTable, query, [{ column: "available", operator: "eq", value: "true" }]),
    base + '"row_count" = TRUE AND ' + predicate);
  assert.match(reportSql(eventTable, { ...query, horizon: "18446744073709", future: "0" }), /18446744073709000000, 0\)$/);
  assert.equal(reportSql(eventTable, query, [{ column: "missing", operator: "eq", value: "0" }]), undefined);
  for (const invalid of [
    { column: "optional" }, { column: "sku" }, { column: "missing" },
    { horizon: "0" }, { horizon: "-1" }, { horizon: "1e3" }, { horizon: "1\n" }, { horizon: "18446744073710" },
    { future: "01" }, { future: "0.5" }, { future: "" }, { future: "18446744073710" },
  ]) {
    assert.equal(reportSql(eventTable, { ...query, ...invalid }), undefined, JSON.stringify(invalid));
  }
});
