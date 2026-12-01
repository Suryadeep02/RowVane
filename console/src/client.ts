export type Cut = {
  instance_id: string;
  run_id: string;
  published_commit: string;
};

export type Status = Cut & {
  api_major: 1;
  lifecycle: "ready" | "faulted" | "reconciliation_required";
  capabilities: string[];
  replayed_frames?: string;
};

export type DataType = "bool" | "int64" | "int128" | "text";

export type Cell = { type: DataType; value: boolean | string | null };

export type Snapshot = Cut & {
  view_id: string;
  generation: string;
  columns: { name: string; data_type: DataType; nullable: boolean }[];
  rows: { values: Cell[]; multiplicity: string }[];
  event_cursor: { run_id: string; sequence: string };
};

export type Catalog = Cut & {
  operations: (
    | { operation: "create_table"; catalog_id: string; definition: { name: string } }
    | { operation: "register_view"; catalog_id: string; definition: { name: string; sql: string } }
  )[];
};

export class ApiFailure extends Error {
  readonly code: string;

  constructor(code: string) {
    super(code);
    this.code = code;
  }
}

const UUID = /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/;
const MAX_U64 = (1n << 64n) - 1n;
const MAX_MULTIPLICITY = (1n << 127n) - 1n;

function object(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return value as Record<string, unknown>;
}

function id(value: unknown): value is string {
  return typeof value === "string" && UUID.test(value);
}

function integer(value: unknown, min: bigint, max: bigint): value is string {
  if (typeof value !== "string" || value.length > 40 || !/^(?:0|-?[1-9][0-9]*)$/.test(value)) {
    return false;
  }
  const number = BigInt(value);
  return number >= min && number <= max;
}

function cut(value: unknown, expected?: Cut): Record<string, unknown> {
  const document = object(value);
  const { instance_id, run_id, published_commit } = document;
  if (
    !id(instance_id) ||
    !id(run_id) ||
    !integer(published_commit, 0n, MAX_U64) ||
    (expected &&
      (instance_id !== expected.instance_id ||
        run_id !== expected.run_id ||
        BigInt(published_commit) < BigInt(expected.published_commit)))
  ) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return document;
}

function cellMatches(value: unknown, kind: DataType, nullable: boolean): boolean {
  const cell = object(value);
  if (cell.type !== kind) return false;
  if (cell.value === null) return nullable;

  switch (kind) {
    case "bool":
      return typeof cell.value === "boolean";
    case "text":
      return typeof cell.value === "string";
    case "int64":
      return integer(cell.value, -(1n << 63n), (1n << 63n) - 1n);
    case "int128":
      return integer(cell.value, -(1n << 127n), MAX_MULTIPLICITY);
  }
}

export class LocalClient {
  #token: string;
  #fetcher: typeof fetch;

  constructor(token: string, fetcher: typeof fetch = globalThis.fetch.bind(globalThis)) {
    if (!/^[a-f0-9]{64}$/.test(token)) throw new ApiFailure("INVALID_CAPABILITY");
    this.#token = token;
    this.#fetcher = fetcher;
  }

  async #get(path: string, signal?: AbortSignal): Promise<unknown> {
    let response: Response;
    try {
      response = await this.#fetcher("/api/v1" + path, {
        headers: { Authorization: "Bearer " + this.#token, "X-RowVane-API-Major": "1" },
        cache: "no-store",
        redirect: "error",
        credentials: "omit",
        signal,
      });
    } catch (error) {
      if (signal?.aborted) throw error;
      throw new ApiFailure("UNAVAILABLE");
    }

    if (response.status === 401) throw new ApiFailure("UNAUTHORIZED");
    let body: unknown;
    try {
      body = await response.json();
    } catch (error) {
      if (signal?.aborted) throw error;
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    if (!response.ok) {
      const code = object(object(body).error).code;
      throw new ApiFailure(typeof code === "string" && /^[A-Z_]{1,64}$/.test(code) ? code : "REQUEST_FAILED");
    }
    return body;
  }

  async status(signal?: AbortSignal): Promise<Status> {
    const value = cut(await this.#get("/status", signal));
    if (value.api_major !== 1) throw new ApiFailure("INCOMPATIBLE_API");
    if (
      typeof value.lifecycle !== "string" ||
      !["ready", "faulted", "reconciliation_required"].includes(value.lifecycle) ||
      !Array.isArray(value.capabilities) ||
      !value.capabilities.every((item) => typeof item === "string") ||
      (value.replayed_frames !== undefined && !integer(value.replayed_frames, 0n, MAX_U64))
    ) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    if (!value.capabilities.includes("typed_json") || !value.capabilities.includes("bounded_snapshot")) {
      throw new ApiFailure("INCOMPATIBLE_API");
    }
    return value as unknown as Status;
  }

  async catalog(expected: Cut, signal?: AbortSignal): Promise<Catalog> {
    const value = cut(await this.#get("/catalog", signal), expected);
    if (!Array.isArray(value.operations)) throw new ApiFailure("PROTOCOL_ERROR");
    for (const raw of value.operations) {
      const entry = object(raw);
      const definition = object(entry.definition);
      if (
        !id(entry.catalog_id) ||
        typeof definition.name !== "string" ||
        (entry.operation !== "create_table" &&
          (entry.operation !== "register_view" || typeof definition.sql !== "string"))
      ) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
    }
    return value as unknown as Catalog;
  }

  async snapshot(viewId: string, expected: Cut, signal?: AbortSignal): Promise<Snapshot> {
    if (!id(viewId)) throw new ApiFailure("PROTOCOL_ERROR");
    const value = cut(await this.#get("/views/" + viewId + "/snapshot", signal), expected);
    const cursor = object(value.event_cursor);
    if (
      value.view_id !== viewId ||
      cursor.run_id !== value.run_id ||
      !integer(cursor.sequence, 0n, MAX_U64) ||
      !integer(value.generation, 1n, MAX_U64) ||
      !Array.isArray(value.columns) ||
      !Array.isArray(value.rows) ||
      value.rows.length > 10_000
    ) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const kinds: readonly string[] = ["bool", "int64", "int128", "text"];
    const columns = value.columns.map((raw) => {
      const column = object(raw);
      if (
        typeof column.name !== "string" ||
        typeof column.nullable !== "boolean" ||
        typeof column.data_type !== "string" ||
        !kinds.includes(column.data_type)
      ) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      return { kind: column.data_type as DataType, nullable: column.nullable };
    });
    for (const raw of value.rows) {
      const row = object(raw);
      const cells = row.values;
      if (
        !integer(row.multiplicity, 1n, MAX_MULTIPLICITY) ||
        !Array.isArray(cells) ||
        cells.length !== columns.length ||
        !columns.every((column, index) => cellMatches(cells[index], column.kind, column.nullable))
      ) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
    }
    return value as unknown as Snapshot;
  }
}
