import type { CatalogTable } from "./client.ts";

export const AI_SCHEMA_MAX_TABLES = 8;
const AI_SCHEMA_MAX_BYTES = 32 * 1024;

export function aiReportSchemaBlob(tables: CatalogTable[], selection: ReadonlyMap<string, readonly string[]>): Blob {
  const included = tables.filter(({ catalog_id }) => selection.has(catalog_id));
  if (!selection.size || selection.size > AI_SCHEMA_MAX_TABLES || included.length !== selection.size) {
    throw new Error("Choose up to eight current tables.");
  }
  const schema = {
    format: "rowvane-report-schema-v1",
    tables: included.map(({ catalog_id, definition }) => {
      const { name, columns, primary_key_column_id } = definition;
      const key = columns.find(({ column_id }) => column_id === primary_key_column_id);
      if (!key) throw new Error("A selected table has no primary key in the current schema.");
      const selected = new Set(selection.get(catalog_id));
      selected.add(primary_key_column_id);
      const shared = columns.filter(({ column_id }) => selected.has(column_id));
      if (shared.length !== selected.size) throw new Error("A selected column is missing from the current schema.");
      return { name, primary_key: key.name, columns: shared.map(({ name, type, nullable }) => ({ name, type, nullable })) };
    }),
  };
  const blob = new Blob([JSON.stringify(schema, null, 2) + "\n"], { type: "application/json" });
  if (blob.size > AI_SCHEMA_MAX_BYTES) throw new Error("Choose fewer columns or tables to fit the 32 KiB schema limit.");
  return blob;
}
