import assert from "node:assert/strict";
import test from "node:test";
import { catalogTables } from "../src/client.ts";
import { reportSql, windowReportTables } from "../src/report-query.ts";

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
