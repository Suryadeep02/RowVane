import assert from "node:assert/strict";
import test from "node:test";
import { composeMutation } from "../src/compose.ts";

const table = {
  catalog_id: "11111111-1111-4111-8111-111111111111",
  operation: "create_table",
  definition: {
    name: "orders",
    primary_key_column_id: "11111111-1111-4111-8111-111111111113",
    columns: [
      { column_id: "11111111-1111-4111-8111-111111111112", name: "amount", type: "int64", nullable: true },
      { column_id: "11111111-1111-4111-8111-111111111113", name: "id", type: "int64", nullable: false },
      { column_id: "11111111-1111-4111-8111-111111111114", name: "paid", type: "bool", nullable: false },
    ],
  },
};
const id = table.definition.primary_key_column_id;
const amount = table.definition.columns[0].column_id;
const paid = table.definition.columns[2].column_id;
const wide = "-9223372036854775808";

test("upsert uses schema order, exact signed integer text, typed NULL and bool", () => {
  const change = composeMutation(table, "upsert", { [id]: wide, [paid]: "false" }, [amount]);
  assert.deepEqual(change, {
    op: "upsert", table_id: table.catalog_id,
    row: [{ type: "int64", value: null }, { type: "int64", value: wide }, { type: "bool", value: false }],
  });
});

test("delete reads the actual key column and leaves unrelated input out", () => {
  assert.deepEqual(composeMutation(table, "delete", { [id]: "9223372036854775807", [amount]: "junk" }, []), {
    op: "delete", table_id: table.catalog_id, key: { type: "int64", value: "9223372036854775807" },
  });
});

test("draft refuses coercions, overflow, undefined booleans and key NULL", () => {
  for (const invalid of ["", " 1", "01", "-0", "1e3", "9223372036854775808"]) {
    assert.throws(() => composeMutation(table, "insert", { [id]: invalid, [paid]: "true" }, [amount]), /id/);
  }
  assert.throws(() => composeMutation(table, "delete", { [id]: "2" }, [id]), /id/);
  assert.throws(() => composeMutation(table, "insert", { [id]: "2" }, [amount]), /paid/);
});
