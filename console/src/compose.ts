import { validDecimal, validInt64, validText } from "./client.ts";
import type { CatalogTable, Cell, InputColumn, Mutation } from "./client.ts";

export class ComposeFieldError extends Error {
  readonly columnId: string;

  constructor(columnId: string, message: string) {
    super(message);
    this.columnId = columnId;
  }
}

function value(column: InputColumn, fields: Record<string, string>, nulls: readonly string[]): Cell {
  const input = fields[column.column_id] ?? "";
  const kind = column.type;
  if (nulls.includes(column.column_id)) {
    if (!column.nullable) throw new ComposeFieldError(column.column_id, column.name + " cannot be NULL.");
    return { type: kind, value: null };
  }
  if (kind === "bool") {
    if (input !== "true" && input !== "false") throw new ComposeFieldError(column.column_id, "Choose true or false for " + column.name + ".");
    return { type: kind, value: input === "true" };
  }
  if (kind === "int64" || kind === "timestamp_utc") {
    if (!validInt64(input)) {
      const expected = kind === "int64" ? "an exact INT64" : "signed microseconds since the Unix epoch";
      throw new ComposeFieldError(column.column_id, "Enter " + expected + " for " + column.name + ".");
    }
  } else if (kind === "text") {
    if (!validText(input)) throw new ComposeFieldError(column.column_id, "Enter valid TEXT within 16,384 UTF-8 bytes for " + column.name + ".");
  } else if (!validDecimal(input, kind)) {
    throw new ComposeFieldError(column.column_id, "Enter an exact " + kind.toUpperCase() + " for " + column.name + ".");
  }
  return { type: kind, value: input };
}

export function composeMutation(
  table: CatalogTable,
  op: Mutation["op"],
  fields: Record<string, string>,
  nulls: readonly string[],
): Mutation {
  const { columns, primary_key_column_id } = table.definition;
  if (op === "delete") {
    const key = columns.find((column) => column.column_id === primary_key_column_id);
    if (!key) throw new Error("The selected table has no primary key.");
    return { op, table_id: table.catalog_id, key: value(key, fields, nulls) };
  }
  return { op, table_id: table.catalog_id, row: columns.map((column) => value(column, fields, nulls)) };
}
