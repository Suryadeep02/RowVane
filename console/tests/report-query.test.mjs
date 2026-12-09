import assert from "node:assert/strict";
import test from "node:test";
import { catalogTables } from "../src/client.ts";
import { reportSql } from "../src/report-query.ts";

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
