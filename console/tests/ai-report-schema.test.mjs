import assert from "node:assert/strict";
import test from "node:test";
import { aiReportSchemaBlob } from "../src/ai-report-schema.ts";

const inventory = {
  operation: "create_table",
  catalog_id: "workspace-table-id",
  schema_version: "5",
  rows: [{ sku: "private row" }],
  definition: {
    name: "Inventory Dépôt",
    primary_key_column_id: "sku-id",
    columns: [
      { column_id: "stock-id", name: "On hand", type: "int64", nullable: true, default: 68 },
      { column_id: "sku-id", name: "sku", type: "text", nullable: false },
      { column_id: "notes-id", name: "Internal fraud review notes", type: "text", nullable: true },
    ],
  },
};

test("schema download keeps selected names and types and strips IDs, defaults, and rows", async () => {
  const orders = { ...inventory, catalog_id: "orders", definition: { ...inventory.definition, name: "Orders" } };
  const file = aiReportSchemaBlob([orders, inventory], new Map([[inventory.catalog_id, ["stock-id"]]]));
  assert.equal(file.type, "application/json");
  assert.deepEqual(JSON.parse(await file.text()), {
    format: "rowvane-report-schema-v1",
    tables: [{ name: "Inventory Dépôt", primary_key: "sku", columns: [
      { name: "On hand", type: "int64", nullable: true },
      { name: "sku", type: "text", nullable: false },
    ] }],
  });
});

test("schema download refuses stale, empty, wide, or malformed selections", () => {
  const invalid = { ...inventory, definition: { ...inventory.definition, primary_key_column_id: "missing" } };
  assert.throws(() => aiReportSchemaBlob([inventory], new Map()));
  assert.throws(() => aiReportSchemaBlob([inventory], new Map([["missing", []]])));
  assert.throws(() => aiReportSchemaBlob([invalid], new Map([[invalid.catalog_id, []]])));
  assert.throws(() => aiReportSchemaBlob([inventory], new Map([[inventory.catalog_id, ["stale-column"]]])));
  const many = Array.from({ length: 9 }, (_, id) => ({ ...inventory, catalog_id: String(id) }));
  assert.throws(() => aiReportSchemaBlob(many, new Map(many.map(({ catalog_id }) => [catalog_id, []]))));
  const wide = { ...inventory, definition: { ...inventory.definition, name: "é".repeat(17_000) } };
  assert.throws(() => aiReportSchemaBlob([wide], new Map([[wide.catalog_id, []]])));
});

test("the primary key stays in the download and a wider schema does not silently add columns", async () => {
  const projected = new Map([[inventory.catalog_id, []]]);
  const added = { ...inventory, definition: {
    ...inventory.definition,
    columns: [...inventory.definition.columns, { column_id: "new", name: "Added contact email", type: "text", nullable: true }],
  } };
  const before = await aiReportSchemaBlob([inventory], projected).text();
  const after = await aiReportSchemaBlob([added], projected).text();
  assert.equal(before, after);
  assert.deepEqual(JSON.parse(after).tables[0].columns, [{ name: "sku", type: "text", nullable: false }]);
});
