import { ApiFailure } from "./client.ts";

const MAX_SQL_BYTES = 32 * 1024;

export async function readSqlDraft(file: Pick<File, "size" | "arrayBuffer">): Promise<string> {
  if (file.size > MAX_SQL_BYTES) throw new ApiFailure("QUERY_INPUT");
  try {
    const bytes = await file.arrayBuffer();
    if (bytes.byteLength <= MAX_SQL_BYTES) {
      return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
    }
  } catch {
    // The editor keeps its current draft if the file is unreadable or contains malformed text.
  }
  throw new ApiFailure("QUERY_INPUT");
}

export function sqlDraftBlob(sql: string): Blob {
  if (sql.length > MAX_SQL_BYTES || /\p{Surrogate}/u.test(sql)) throw new ApiFailure("QUERY_INPUT");
  const bytes = new TextEncoder().encode(sql);
  if (bytes.length > MAX_SQL_BYTES) throw new ApiFailure("QUERY_INPUT");
  return new Blob([bytes], { type: "text/plain;charset=utf-8" });
}
