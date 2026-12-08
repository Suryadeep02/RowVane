import { ApiFailure } from "./client.ts";
import type { Cut } from "./client.ts";

export type TraceCursor = Cut & { sequence: string };
export type CommitTrace = {
  schema_version: "1";
  build_version: string;
  build_sha256: string | null;
  request_id: string;
  work_units: string;
  staged_bytes_estimate: string;
  synchronized_elapsed_us: string;
  published_elapsed_us: string;
  operation_count?: string;
  changed_key_count?: string;
};
export type TraceEvent = {
  instance_id: string;
  run_id: string;
  commit_id: string;
  event_sequence: string;
  view_generation: string;
  view_id?: string;
  code?: "GENERATION_CHANGED";
  kind: "data_committed" | "table_created" | "view_registered" | "producer_registered" | "producer_slot_changed" | "view_built" | "generation_changed" | "schema_migrated";
  trace?: CommitTrace;
};

const MAX_EVENT_LINE_BYTES = 16_384;
const MAX_U64 = (1n << 64n) - 1n;

function object(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return value as Record<string, unknown>;
}

function count(value: unknown): value is string {
  return typeof value === "string" && /^(0|[1-9][0-9]{0,19})$/.test(value) && BigInt(value) <= MAX_U64;
}

function checkedTrace(input: unknown): CommitTrace {
  const trace = object(input);
  if (
    trace.schema_version !== "1" ||
    typeof trace.build_version !== "string" || trace.build_version.length > 64 ||
    (trace.build_sha256 !== null &&
      (typeof trace.build_sha256 !== "string" || !/^[0-9a-f]{64}$/.test(trace.build_sha256))) ||
    !count(trace.request_id) || !count(trace.work_units) || !count(trace.staged_bytes_estimate) ||
    !count(trace.synchronized_elapsed_us) || !count(trace.published_elapsed_us) ||
    BigInt(trace.synchronized_elapsed_us) > BigInt(trace.published_elapsed_us)
  ) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const { operation_count, changed_key_count } = trace;
  if ((operation_count !== undefined || changed_key_count !== undefined) && (
    !count(operation_count) || !count(changed_key_count) || BigInt(changed_key_count) > BigInt(operation_count)
  )) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return trace as CommitTrace;
}

export class TraceDecoder {
  #cursor: TraceCursor;
  #line = new Uint8Array(MAX_EVENT_LINE_BYTES);
  #length = 0;
  #text = new TextDecoder("utf-8", { fatal: true });

  constructor(cursor: TraceCursor) {
    this.#cursor = { ...cursor };
  }

  get cursor(): TraceCursor {
    return { ...this.#cursor };
  }

  *push(chunk: Uint8Array): IterableIterator<TraceEvent> {
    let offset = 0;
    while (offset < chunk.length) {
      const delimiter = chunk.indexOf(10, offset);
      const end = delimiter < 0 ? chunk.length : delimiter;
      const part = chunk.subarray(offset, end);
      if (this.#length + part.length > this.#line.length) throw new ApiFailure("PROTOCOL_ERROR");
      this.#line.set(part, this.#length);
      this.#length += part.length;
      if (delimiter < 0) return;

      const event = this.#decode();
      this.#length = 0;
      offset = delimiter + 1;
      yield event;
    }
  }

  finish() {
    if (this.#length !== 0) throw new ApiFailure("PROTOCOL_ERROR");
  }

  #decode(): TraceEvent {
    let decoded: unknown;
    try {
      decoded = JSON.parse(this.#text.decode(this.#line.subarray(0, this.#length)));
    } catch {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const event = object(decoded);
    if (event.kind === "resnapshot_required" && event.code === "RESNAPSHOT_REQUIRED") {
      throw new ApiFailure("RESNAPSHOT_REQUIRED");
    }
    const { instance_id, run_id, commit_id, event_sequence, kind, view_generation, view_id, code } = event;
    const lifecycle = kind === "view_built" || kind === "generation_changed";
    if (
      instance_id !== this.#cursor.instance_id || run_id !== this.#cursor.run_id ||
      !count(commit_id) || !count(event_sequence) ||
      (kind !== "data_committed" && kind !== "table_created" && kind !== "schema_migrated" &&
       kind !== "view_registered" && kind !== "producer_registered" && kind !== "producer_slot_changed" && !lifecycle)
    ) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    if (
      (!lifecycle && view_generation !== "1") || BigInt(commit_id) !== BigInt(this.#cursor.published_commit) + 1n ||
      BigInt(event_sequence) !== BigInt(this.#cursor.sequence) + 1n
    ) {
      throw new ApiFailure("RESNAPSHOT_REQUIRED");
    }
    if (lifecycle && (typeof view_id !== "string" || !/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(view_id) ||
        !count(view_generation) || (kind === "view_built" ? view_generation !== "1" || code !== undefined
          : BigInt(view_generation) < 2n || code !== "GENERATION_CHANGED"))) throw new ApiFailure("PROTOCOL_ERROR");
    const trace = event.trace === undefined ? undefined : checkedTrace(event.trace);
    this.#cursor = { instance_id, run_id, published_commit: commit_id, sequence: event_sequence };
    return { instance_id, run_id, commit_id, event_sequence, kind, view_generation: view_generation as string, trace,
      ...(lifecycle ? { view_id: view_id as string } : {}), ...(kind === "generation_changed" ? { code: "GENERATION_CHANGED" as const } : {}) };
  }
}
