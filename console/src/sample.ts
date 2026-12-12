import fixture from "../../fixtures/revenue.json" with { type: "json" };
import type { CatalogTable, MaterializedResult, Mutation, TableDefinition, ViewRegistration } from "./client.ts";

export const REVENUE_FIXTURE_SHA256 = "cefff4ae489eb144ac6065368be3d2ce0ff3746f28851784063b8653659068fb";
export function revenueBagKey(rows: MaterializedResult["rows"]): string {
  return JSON.stringify(rows.map((row) =>
    JSON.stringify([row.values.map((cell) => [cell.type, cell.value]), row.multiplicity])).sort());
}

function sampleTotals(retail: string) {
  const rows = [
    ["Business", "20000", "2", "1"], ["Retail", retail, "3", "3"],
  ] as const;
  return revenueBagKey(rows.map(([segment, ...values]) => ({
    values: [{ type: "text", value: segment }, ...values.map((value) => ({ type: "int128" as const, value }))],
    multiplicity: "1",
  })));
}

export const REVENUE_S0_BAG_KEY = sampleTotals("20000");
export const REVENUE_S1_BAG_KEY = sampleTotals("21500");

export const revenueSample = fixture as {
  tables: { table_id: string; definition: TableDefinition }[];
  view: ViewRegistration;
  batches: { label: string; mutations: Mutation[] }[];
};

export function matchesRevenueSample(tables: CatalogTable[]) {
  return revenueSample.tables.every(({ table_id, definition }) => {
    const table = tables.find(({ catalog_id }) => catalog_id === table_id)?.definition;
    return table?.name === definition.name &&
      table.primary_key_column_id === definition.primary_key_column_id &&
      table.columns.length === definition.columns.length &&
      definition.columns.every((column, index) => {
        const observed = table.columns[index];
        return observed?.column_id === column.column_id && observed.name === column.name &&
          observed.type === column.type && observed.nullable === column.nullable;
      });
  });
}
