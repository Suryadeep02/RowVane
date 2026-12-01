import fixture from "../../fixtures/revenue.json" with { type: "json" };
import type { CatalogTable, Mutation, TableDefinition, ViewRegistration } from "./client.ts";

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
