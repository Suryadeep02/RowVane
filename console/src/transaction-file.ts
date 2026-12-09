import { ApiFailure, MAX_TRANSACTION_BYTES } from "./client.ts";

export async function readTransactionFile(file: File, signal: AbortSignal): Promise<string> {
  signal.throwIfAborted();
  if (file.size > MAX_TRANSACTION_BYTES) throw new ApiFailure("REQUEST_FILE_LIMIT");
  const bytes = await file.arrayBuffer();
  signal.throwIfAborted();
  if (bytes.byteLength > MAX_TRANSACTION_BYTES) throw new ApiFailure("REQUEST_FILE_LIMIT");
  try {
    return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch {
    throw new ApiFailure("REQUEST_FILE_INPUT");
  }
}
