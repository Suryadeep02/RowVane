import type { ProducerObservation, Receipt } from "./write-resolution.ts";
import type { TraceCursor } from "./trace-stream.ts";
import { cellSortKey, compareCellKeys, compareTuple } from "./cell-order.ts";
import { parseCheckpointProfile } from "./checkpoint-profile.ts";
import type { CheckpointProfile } from "./checkpoint-profile.ts";
import { WRITER_WAIT_BOUNDS } from "./writer-wait.ts";

export type Cut = {
  instance_id: string;
  run_id: string;
  published_commit: string;
};

export type CheckpointObservation = Cut & { checkpoint: NonNullable<Status["checkpoint"]>; profile: CheckpointProfile | null };

export type WriterQueue = {
  admitted: string;
  refused_full: string;
  waiting: string;
  peak_waiting: string;
  max_wait_micros: string | null;
  waits: { upper_micros: number | null; count: string }[];
};
export type WriterPressure = Cut & {
  direct_queue: WriterQueue;
  source_queue?: WriterQueue & { attempted: string; began: string };
  wal_data_syncs_by_width: string[];
};

export type Status = Cut & {
  api_major: 1;
  lifecycle: "ready" | "faulted" | "reconciliation_required";
  capabilities: string[];
  replayed_frames?: string;
  restore_base_commit?: string;
  authority_epoch?: string;
  write_lineage?: unknown;
  limits?: { producer_slots: number; max_batch_ops: string; max_state_bytes?: string; max_wal_bytes?: string };
  usage?: { registered_producers: number; estimated_state_bytes?: string; active_wal_bytes?: string };
  checkpoint?: { cut: string; generation: string };
  event_cursor?: { run_id: string; sequence: string };
  view_build?: { operation_id: string; view_id?: string; table_id?: string; phase: "queued" | "building" | "committing" } | null;
  delivery_gateway?: {
    producer_id: string;
    health: "ready" | "faulted" | "reconciliation_required";
    restore_position?: {
      registration_commit: string;
      engine_high_water: string;
      ledger_high_water: string;
      ledger_receipt_commit: string | null;
    };
  };
};

type DecimalType = `decimal(${number},${number})`;
export type DataType = "bool" | "int64" | "int128" | "text" | "timestamp_utc" | DecimalType;

export type Cell = { type: DataType; value: boolean | string | null };

export type InputColumn = { column_id: string; name: string; type: Exclude<DataType, "int128">; nullable: boolean };
export { digest as validDigest, id as validId, inputType as validInputType, dependencyName as validIdentifier };
export type TableDefinition = { name: string; primary_key_column_id: string; columns: InputColumn[] };
export type TableCreation = { table_id: string; definition: TableDefinition };
export type ColumnMigration = {
  operation_id: string;
  table_id: string;
  expected_schema_version: string;
  column: InputColumn;
  default?: Cell;
};
export type ColumnMigrationCheck = Cut & {
  operation_id: string;
  table_id: string;
  proposed_schema_version: string;
  row_count: string;
  views: TableDependencies["views"];
} & (
  { state: "would_commit"; receipt_commit: null; work_units: string; staged_bytes_estimate: string } |
  { state: "already_committed"; receipt_commit: string; work_units: null; staged_bytes_estimate: null }
);
export type CatalogTable = { operation: "create_table"; catalog_id: string; definition: TableDefinition; schema_version?: string };
export type TableDependencies = Cut & {
  kind: "table";
  table: {
    table_id: string;
    name: string;
    schema_version: string;
    source: { source_id: string; mode: "arrival_order" | "versioned"; partitions: number } | null;
  };
  views: { view_id: string; name: string; generation: string }[];
};
export type ViewDependencies = Cut & {
  kind: "view";
  view: TableDependencies["views"][number];
  tables: TableDependencies["table"][];
};
export type TableKey = { type: "int64" | "text"; value: string };
export type TableQuery = { kind: "preview" } | { kind: "lookup"; key: TableKey } | { kind: "page"; after?: TableKey };
export type TableInspection = Cut & {
  table_id: string;
  definition: TableDefinition;
  schema_version: string;
  total_rows: string;
  storage: "memory" | "disk";
  rows: Cell[][];
  truncated: boolean;
};
type CurrentTable = { table_id: string; definition: TableDefinition; schema_version: string };
export type SourcePartition = {
  partition: number;
  high_water: string;
  partition_ended: boolean;
  control_sequence: string;
};
export type SourceBatchOutcome = "applied" | "duplicate" | "stale";
export type SourceBatchCheck = Cut & {
  source_id: string;
  epoch: string;
  partition: number;
  offset: string;
  state: "would_apply" | "already_committed";
  outcomes: readonly SourceBatchOutcome[];
  changed_key_count: string;
  receipt_commit: string | null;
  request_sha256?: string;
  report_impact?: ReportImpact;
};
export type SourceBatchIntent = Pick<SourceBatchCheck,
  "instance_id" | "published_commit" | "source_id" | "epoch" | "partition" | "offset"> & {
  authority_epoch?: string;
  request_sha256: string;
  event_count: number;
  schema_version: string;
};
type SourceBatchReceipt = {
  offset: string;
  commit: string;
  outcomes: SourceBatchOutcome[];
  changed_key_count: string;
};
export type SourceBatchCommit = Cut & { receipt: SourceBatchReceipt; replayed_receipt: boolean };
export type SourceBatchReceiptCheck = Cut & (
  { state: "retained"; receipt: SourceBatchReceipt } | { state: "not_observed" }
);
export type SourceSummary = {
  source_id: string;
  table_id: string;
  epoch: string;
  schema_version: string;
  mode: "arrival_order" | "versioned";
  retention: "keep_rows" | "window_only";
  partitions: SourcePartition[];
};
export type SourceKeyCapacity = {
  source_id: string;
  retained_keys: string;
  key_limit: string;
  remaining_keys: string;
};
export type SourceInventory = Cut & { sources: SourceSummary[]; key_capacity?: SourceKeyCapacity[] };
export type SourceLineage =
  | { kind: "original" }
  | { kind: "guarded"; backup_index_sha256: string }
  | { kind: "released"; authority_epoch: string };
export type SourceProgressInventory = SourceInventory & {
  lineage: SourceLineage;
  clocks: { source_id: string; clock: SourceClocks["clock"] }[];
  rolling_clocks?: { source_id: string; rolling_clock: RollingClockPosition | null }[];
};
type RequiredOffset = { source_id: string; epoch: string; partition: number; min_offset: string };
type RequiredWatermark = { source_id: string; epoch: string; min_watermark: ClockTimestamp };
type RequiredRollingClock = { source_id: string; epoch: string; min_rolling_time: ClockTimestamp };
export type SourceRequirementsDocument = {
  instance_id: string;
  lineage: SourceLineage;
  positions: RequiredOffset[];
} & ({ format_version: "1" } | { format_version: "2"; watermarks: RequiredWatermark[] } |
  { format_version: "3"; rolling_clocks: RequiredRollingClock[]; watermarks?: RequiredWatermark[] });
type RequirementState = "reached" | "waiting" | "ended_below_threshold";
export type SourceReadiness = Cut & {
  kind: "rowvane-source-progress-v1";
  requirements_version: SourceRequirementsDocument["format_version"];
  lineage: SourceLineage;
  status: "ready" | "waiting" | "blocked";
  positions: (RequiredOffset & { table_id: string; high_water: string; partition_ended: boolean; state: RequirementState })[];
  watermarks?: (RequiredWatermark & {
    table_id: string; observed_watermark: ClockTimestamp | null; source_complete: boolean; state: RequirementState;
  })[];
  rolling_clocks?: (RequiredRollingClock & {
    table_id: string; observed_clock: RollingClockPosition | null; state: "reached" | "waiting";
  })[];
};
export type SourceKeyInspection = Cut & {
  source_id: string;
  table_id: string;
  epoch: string;
  schema_version: string;
  key_type: TableKey["type"];
  state: "unseen" | "live" | "deleted" | "retired";
  revision: string | null;
  revision_schema_version: string | null;
  retirement: { commit: string; partition: number; control_sequence: string } | null;
};
type ClockTimestamp = { type: "timestamp_utc"; value: string };
type RollingClockPosition = { time: ClockTimestamp; sequence: string };
export type SourceControlRequest = {
  source_id: string;
  epoch: string;
  partition: number;
  sequence: string;
  expected_offset: string;
  action: { op: "advance_watermark"; watermark: ClockTimestamp } | { op: "end_partition" };
};
export type SourceControlFence = Cut & { authority_epoch: string | null };
export type SourceControlCheck = SourceControlFence & Omit<SourceControlRequest, "action"> & {
  request_sha256: string;
  state: "would_commit" | "already_committed";
  receipt_commit: string | null;
  projection?: { partition_ended: boolean; clock: SourceClocks["clock"]; retired_rows: string };
};
export type RollingClockAdvance = {
  source_id: string;
  epoch: string;
  sequence: string;
  time: ClockTimestamp;
};
export type SourceClocks = Cut & {
  source_id: string;
  table_id: string;
  epoch: string;
  clock: { watermark: ClockTimestamp | null; complete: boolean };
  rolling_clock: { time: ClockTimestamp; sequence: string } | null;
  partitions: { partition: number; ended: boolean; watermark: ClockTimestamp | null }[];
};
export type SourceReadinessDetails = { report: SourceReadiness; partition_details: SourceClocks[] };
export type SchemaVersions = Record<string, string>;
export type RelationshipColumn = { table_id: string; column_id: string };
export type Relationship = { fact: RelationshipColumn; dimension: RelationshipColumn };
export type RelationshipCompleteness = Cut & {
  total_facts: string;
  matched_facts: string;
  unmatched_facts: string;
  key_type: InputColumn["type"];
  missing_keys: Cell[];
};
export type RelationshipFanout = Omit<RelationshipCompleteness, "missing_keys"> & {
  total_dimensions: string;
  multiply_matched_facts: string;
  inner_rows: string;
  left_rows: string;
  excess_copies: string;
};
export type ViewRegistration = { view_id: string; name: string; sql: string };
type ViewOperation = { operation_id: string; view_id: string; sql: string; expected_commit: string | null };
export type ViewBuild = ViewOperation & { name: string };
export type ViewReplacement = ViewOperation & { expected_generation: string };
export type CatalogView = ViewRegistration & { generation: string; bound_table_ids?: string[] };
export type BuildPreview = { inputs: { table_id: string; rows: string }[]; candidate_rows_upper_bound: string; max_work: string; max_staged_bytes: string };
export type Mutation =
  | { op: "insert" | "upsert"; table_id: string; row: Cell[] }
  | { op: "delete"; table_id: string; key: Cell };

export type TransactionBatch = {
  expected_commit: string | null;
  mutations: Mutation[];
  schema_versions?: SchemaVersions;
};

export type Transaction = TransactionBatch & {
  producer_id: string;
  sequence: string;
};

export type ReportImpactTarget = Pick<CatalogView, "view_id" | "generation">;

export type ReportImpact = ReportImpactTarget & {
  changed_distinct_rows: string;
  added_multiplicity: string;
  removed_multiplicity: string;
};

export type ReportRowsPreview = {
  columns: MaterializedResult["columns"];
  rows: { values: Cell[]; delta: string }[];
  truncated: boolean;
};

export type TransactionCheck = Cut & {
  producer_id: string;
  sequence: string;
  request_sha256: string;
  state: "would_commit" | "already_committed";
  operation_count: string;
  changed_key_count: string;
  receipt_commit: string | null;
  report_impact?: ReportImpact;
  report_rows?: ReportRowsPreview;
};

export type RollingClockCheck = Cut & {
  source_id: string;
  epoch: string;
  sequence: string;
  request_sha256: string;
  state: "would_commit" | "already_committed";
  receipt_commit: string | null;
  report_impact?: ReportImpact;
};

export type GatewayIdentity = {
  slot: string;
  generation: string;
  sequence: string;
  submission_id: string;
  sha256: string;
};

export type GatewayReceipt = ({ outcome: "committed" } & Receipt) | { outcome: "rejected"; code: string };

export type GatewayDelivery = GatewayIdentity & {
  state: "accepted" | "assigned" | "engine_committed" | "engine_rejected" | "acknowledged" | "not_accepted_fenced" | "not_found_at_read";
  engine_sequence: string | null;
  receipt: GatewayReceipt | null;
};

export type GatewayClientStatus = {
  slot: string;
  generation: string;
  label: string;
  high_water: string;
  latest: GatewayDelivery | null;
};

export type GatewayClientSlot = GatewayClientStatus & { active: boolean; retirement_operation_id: string | null };
export type ReviewedReapplication = { review: number; submission_id: string; new_request_sha256: string; submitted: boolean };
export type ReapplicationInspection = Cut & {
  authority_epoch: string;
  review: number;
  submission_id: string;
  new_request_sha256: string;
} & (
  | { state: "not_submitted"; replacement: null; delivery: null }
  | { state: "delivery_retained"; replacement: GatewayIdentity; delivery: GatewayDelivery }
  | { state: "superseded"; replacement: GatewayIdentity; delivery: null }
);

export function hasAvailableReview(reviews: ReviewedReapplication[], expected: ReviewedReapplication): boolean {
  return !expected.submitted && reviews.some((entry) => !entry.submitted && entry.review === expected.review &&
    entry.submission_id === expected.submission_id && entry.new_request_sha256 === expected.new_request_sha256);
}

export type MaterializedResult = Cut & {
  view_id: string;
  generation: string;
  columns: { name: string; data_type: DataType; nullable: boolean }[];
  rows: { values: Cell[]; multiplicity: string }[];
};

export type QueryPreview = Cut & Pick<MaterializedResult, "columns" | "rows"> & {
  total_rows: string;
  total_multiplicity: string;
  truncated: boolean;
};

export type Snapshot = MaterializedResult & {
  event_cursor: { run_id: string; sequence: string };
};

export type ViewSummary = Cut & Pick<MaterializedResult, "view_id" | "generation"> & {
  event_cursor: Snapshot["event_cursor"];
  total_rows: string;
  total_multiplicity: string;
  preview: Pick<MaterializedResult, "columns" | "rows"> | null;
};

export type SnapshotPage = MaterializedResult & {
  handle: string;
  offset: string;
  total_rows: string;
  total_multiplicity: string;
  next_cursor: string | null;
};

export type SnapshotLookup = MaterializedResult & {
  handle: string;
  total_rows: string;
  total_multiplicity: string;
  truncated: boolean;
};

export type Catalog = Cut & {
  views?: CatalogView[];
  tables?: CurrentTable[];
  operations: (
    | CatalogTable
    | { operation: "register_view"; catalog_id: string; definition: { name: string; sql: string } }
  )[];
};

export function catalogTables(catalog?: Catalog): CatalogTable[] {
  const current = new Map(catalog?.tables?.map(({ table_id, definition, schema_version }) =>
    [table_id, { definition, schema_version }]));
  return catalog?.operations.filter((entry) => entry.operation === "create_table")
    .map((entry) => ({ ...entry, ...current.get(entry.catalog_id) })) ?? [];
}

function checkTableDefinition(raw: unknown): TableDefinition {
  const definition = object(raw);
  if (typeof definition.name !== "string" || !id(definition.primary_key_column_id) ||
      !Array.isArray(definition.columns)) throw new ApiFailure("PROTOCOL_ERROR");
  const seen = new Set<string>();
  let foundKey = false;
  for (const raw of definition.columns) {
    const column = object(raw);
    if (!id(column.column_id) || seen.has(column.column_id) || typeof column.name !== "string" ||
        !inputType(column.type) || typeof column.nullable !== "boolean") {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    seen.add(column.column_id);
    if (column.column_id === definition.primary_key_column_id) {
      foundKey = !column.nullable && (column.type === "int64" || column.type === "text");
    }
  }
  if (!foundKey) throw new ApiFailure("PROTOCOL_ERROR");
  return definition as TableDefinition;
}

export function catalogViews(catalog?: Catalog): CatalogView[] {
  return catalog?.views ?? catalog?.operations.flatMap((entry) => entry.operation === "register_view"
    ? [{ view_id: entry.catalog_id, ...entry.definition, generation: "1" }] : []) ?? [];
}

export class ApiFailure extends Error {
  readonly code: string;
  readonly span?: { start: number; end: number };
  readonly serverStatus?: number;

  constructor(code: string, span?: { start: number; end: number }, serverStatus?: number) {
    super(code);
    this.code = code;
    this.span = span;
    this.serverStatus = serverStatus;
  }
}

const UUID = /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/;
const MAX_U64 = (1n << 64n) - 1n;
const MAX_U128 = (1n << 128n) - 1n;
export const MAX_TRANSACTION_BYTES = 1_048_576;
const TRANSACTION_METADATA_BYTES = 65_536;
const MAX_MULTIPLICITY = (1n << 127n) - 1n;
const INPUT_TYPES: readonly string[] = ["int64", "text", "bool", "timestamp_utc"];
const SOURCE_INVENTORY_BYTES = 128 * 1024;
const SOURCE_KEY_CAPACITY_BYTES = 144 * 1024;
const SOURCE_PROGRESS_BYTES = 192 * 1024;
const SOURCE_READINESS_BYTES = 512 * 1024;
const SOURCE_CLOCKS_BYTES = 8 * 1024;
const SOURCE_KEY_BYTES = 8 * 1024;
const TABLE_INSPECTION_BYTES = 1_048_576;
const CATALOG_DEPENDENCIES_BYTES = 1_048_576;
const COLUMN_MIGRATION_CHECK_BYTES = 1_048_576;
const TABLE_PREVIEW_ROWS = 20;
const QUERY_PREVIEW_BYTES = 1_048_576;
const QUERY_PREVIEW_ROWS = 20;
const VIEW_SUMMARY_BYTES = 1_048_576;
const SNAPSHOT_LOOKUP_BYTES = 256 * 1024;
export const LEASE_RELEASE_TIMEOUT = 5_000;
const VIEW_SUMMARY_COUNTS_BYTES = 65_536;

function decimalType(kind: unknown, maxPrecision = 38): { precision: number; scale: number } | undefined {
  if (typeof kind !== "string" || kind.length > 14) return;
  const match = /^decimal\(([1-9][0-9]?),([0-9])\)$/.exec(kind);
  if (!match || match[0] !== kind) return;
  const precision = Number(match[1]);
  const scale = Number(match[2]);
  if (precision <= maxPrecision && scale <= precision) return { precision, scale };
}

function inputType(kind: unknown): kind is InputColumn["type"] {
  return typeof kind === "string" && (INPUT_TYPES.includes(kind) || !!decimalType(kind, 28));
}

export function validDecimal(value: unknown, kind: DecimalType): value is string {
  const type = decimalType(kind);
  if (!type || typeof value !== "string" || value.length > 40) return false;
  const match = /^(-?)(0|[1-9][0-9]*)(?:\.([0-9]+))?$/.exec(value);
  if (!match || match[0] !== value) return false;
  const [, sign, whole, fraction = ""] = match;
  const digits = (whole + fraction).replace(/^0+/, "");
  return fraction.length === type.scale && digits.length <= type.precision && (!sign || digits.length > 0);
}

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
  if (typeof value !== "string" || value.length > 40 || /^(?:0|-?[1-9][0-9]*)$/.exec(value)?.[0] !== value) {
    return false;
  }
  const number = BigInt(value);
  return number >= min && number <= max;
}

export function validInt64(value: unknown): value is string {
  return integer(value, -(1n << 63n), (1n << 63n) - 1n);
}

function gatewaySlot(value: unknown): value is string {
  return integer(value, 1n, (1n << 32n) - 1n);
}

export function gatewayIdentity(raw: unknown): GatewayIdentity {
  const identity = object(raw);
  if (!gatewaySlot(identity.slot) || !integer(identity.generation, 1n, MAX_U64) ||
      !integer(identity.sequence, 1n, MAX_U64) || !id(identity.submission_id) ||
      !digest(identity.sha256)) throw new ApiFailure("PROTOCOL_ERROR");
  const { slot, generation, sequence, submission_id, sha256 } = identity;
  return { slot, generation, sequence, submission_id, sha256 };
}

function gatewayDelivery(raw: unknown, commit: string, expected?: GatewayIdentity): GatewayDelivery {
  const value = object(raw);
  const identity = gatewayIdentity(value);
  if (expected && (identity.slot !== expected.slot || identity.generation !== expected.generation ||
      identity.sequence !== expected.sequence || identity.submission_id !== expected.submission_id ||
      identity.sha256 !== expected.sha256)) throw new ApiFailure("PROTOCOL_ERROR");
  const { state } = value;
  if (state === "not_found_at_read") {
    if (value.receipt != null || value.engine_sequence != null) throw new ApiFailure("PROTOCOL_ERROR");
    return { ...identity, state, engine_sequence: null, receipt: null };
  }
  if (state === "accepted" || state === "not_accepted_fenced" || state === "assigned") {
    if (value.receipt !== null || (state === "assigned" ? !integer(value.engine_sequence, 1n, MAX_U64) : value.engine_sequence !== null)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return { ...identity, state, engine_sequence: value.engine_sequence as string | null, receipt: null };
  }
  if ((state !== "engine_committed" && state !== "engine_rejected" && state !== "acknowledged") ||
      !integer(value.engine_sequence, 1n, MAX_U64)) throw new ApiFailure("PROTOCOL_ERROR");
  const receipt = object(value.receipt);
  if (receipt.outcome === "committed" && state !== "engine_rejected") {
    return { ...identity, state, engine_sequence: value.engine_sequence, receipt: {
      outcome: "committed", ...checkedReceipt(receipt, commit),
    } };
  }
  if (receipt.outcome === "rejected" && state !== "engine_committed" && typeof receipt.code === "string" &&
      /^[A-Z_0-9]{1,64}$/.test(receipt.code)) {
    return { ...identity, state, engine_sequence: value.engine_sequence, receipt: { outcome: "rejected", code: receipt.code } };
  }
  throw new ApiFailure("PROTOCOL_ERROR");
}

function checkedGatewayClient(raw: unknown, commit: string): GatewayClientStatus {
  const value = object(raw);
  const { slot, generation, label, high_water } = value;
  if (!gatewaySlot(slot) || !integer(generation, 1n, MAX_U64) || typeof label !== "string" ||
      !integer(high_water, 0n, MAX_U64)) throw new ApiFailure("PROTOCOL_ERROR");
  const latest = value.latest === null ? null : gatewayDelivery(value.latest, commit);
  if ((high_water === "0") !== (latest === null) ||
      (latest && (latest.slot !== slot || latest.generation !== generation || latest.sequence !== high_water || latest.state === "not_found_at_read"))) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return { slot, generation, label, high_water, latest };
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

export function checkWriterPressure(value: unknown, expected?: Cut, includeSources = false): WriterPressure {
  const observed = cut(value, expected);
  const widths = observed.wal_data_syncs_by_width;
  if (!Array.isArray(widths) || widths.length !== 16 || !widths.every((value) => integer(value, 0n, MAX_U64))) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  function checkedQueue(raw: unknown): WriterQueue {
    const queue = object(raw);
    const bounds = WRITER_WAIT_BOUNDS;
    const counts = [queue.admitted, queue.refused_full, queue.waiting, queue.peak_waiting];
    const maximum = queue.max_wait_micros;
    if (!counts.every((value) => integer(value, 0n, MAX_U64)) ||
        (maximum !== null && !integer(maximum, 0n, MAX_U64)) || !Array.isArray(queue.waits) || queue.waits.length !== bounds.length) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    let total = 0n;
    let highest = -1;
    const waits = queue.waits.map((raw, index) => {
      const { upper_micros, count } = object(raw);
      if (upper_micros !== bounds[index] || !integer(count, 0n, MAX_U64)) throw new ApiFailure("PROTOCOL_ERROR");
      total += BigInt(count);
      if (count !== "0") highest = index;
      return { upper_micros: upper_micros as number | null, count };
    });
    const [admitted, refused_full, waiting, peak_waiting] = counts as [string, string, string, string];
    const maxBucket = maximum === null ? -1 : bounds.findIndex((bound) => bound === null || BigInt(maximum) <= BigInt(bound));
    if (total + BigInt(waiting) !== BigInt(admitted) || BigInt(waiting) > BigInt(peak_waiting) ||
        BigInt(peak_waiting) > BigInt(admitted) || (admitted !== "0" && peak_waiting === "0") ||
        maxBucket !== highest) throw new ApiFailure("PROTOCOL_ERROR");
    return { admitted, refused_full, waiting, peak_waiting, max_wait_micros: maximum, waits };
  }
  const result: WriterPressure = {
    instance_id: observed.instance_id as string, run_id: observed.run_id as string, published_commit: observed.published_commit as string,
    direct_queue: checkedQueue(observed.direct_queue),
    wal_data_syncs_by_width: widths,
  };
  if (includeSources) {
    const raw = object(observed.source_queue);
    const queue = checkedQueue(raw);
    const { attempted, began } = raw;
    if (Object.keys(raw).length !== 8 || !integer(attempted, 0n, 2n * MAX_U64) || !integer(began, 0n, MAX_U64) ||
        BigInt(attempted) !== BigInt(queue.admitted) + BigInt(queue.refused_full) ||
        BigInt(began) !== BigInt(queue.admitted) - BigInt(queue.waiting)) throw new ApiFailure("PROTOCOL_ERROR");
    result.source_queue = { ...queue, attempted, began };
  } else if (observed.source_queue !== undefined) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return result;
}

function checkedSourceInventory(document: unknown, expected: Cut): SourceInventory {
  const value = cut(document, expected);
  const { instance_id, run_id, published_commit } = value as Cut;
  const commit = BigInt(published_commit);
  const { sources } = value;
  if (!Array.isArray(sources) || sources.length > 32 || (sources.length > 0 && commit === 0n)) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  let previous = "";
  const tables = new Set<string>();
  for (const raw of sources) {
    const source = object(raw);
    const { source_id, table_id, epoch, schema_version, mode, retention, partitions } = source;
    if (Object.keys(source).length !== 7 || typeof source_id !== "string" || !id(source_id) || source_id <= previous ||
        typeof table_id !== "string" || !id(table_id) || tables.has(table_id) ||
        !integer(epoch, 1n, MAX_U64) || !integer(schema_version, 1n, MAX_U64) ||
        (mode !== "arrival_order" && mode !== "versioned") ||
        (retention !== "keep_rows" && (retention !== "window_only" || mode !== "versioned")) ||
        !Array.isArray(partitions) || partitions.length < 1 || partitions.length > 32) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    previous = source_id;
    tables.add(table_id);
    for (const [index, rawPartition] of partitions.entries()) {
      const partition = object(rawPartition);
      if (Object.keys(partition).length !== 4 || partition.partition !== index ||
          !integer(partition.high_water, 0n, commit) || !integer(partition.control_sequence, 0n, commit) ||
          typeof partition.partition_ended !== "boolean" ||
          (partition.partition_ended && partition.control_sequence === "0")) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
    }
  }
  return { instance_id, run_id, published_commit, sources: sources as SourceSummary[] };
}

function clockTimestamp(raw: unknown): ClockTimestamp {
  const value = object(raw);
  if (Object.keys(value).length !== 2 || value.type !== "timestamp_utc" || !validInt64(value.value)) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return { type: "timestamp_utc", value: value.value };
}

function checkedRollingPosition(raw: unknown, commit: string): RollingClockPosition | null {
  if (raw === null) return null;
  const position = object(raw);
  if (Object.keys(position).length !== 2 || !integer(position.sequence, 1n, BigInt(commit))) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return { time: clockTimestamp(position.time), sequence: position.sequence };
}

function rollingClockRequest(input: RollingClockAdvance): RollingClockAdvance {
  const { source_id, epoch, sequence } = input;
  if (!id(source_id) || !integer(epoch, 1n, MAX_U64) || !integer(sequence, 1n, MAX_U64)) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return { source_id, epoch, sequence, time: clockTimestamp(input.time) };
}

function sourceControlRequest(input: SourceControlRequest): SourceControlRequest {
  const { source_id, epoch, partition, sequence, expected_offset } = input;
  if (!id(source_id) || !integer(epoch, 1n, MAX_U64) || !integer(sequence, 1n, MAX_U64) ||
      !integer(expected_offset, 0n, MAX_U64) || !Number.isInteger(partition) || partition < 0 || partition >= 32) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const action = object(input.action);
  if (action.op === "end_partition" && Object.keys(action).length === 1) {
    return { source_id, epoch, partition, sequence, expected_offset, action: { op: "end_partition" } };
  }
  if (action.op === "advance_watermark" && Object.keys(action).length === 2) {
    return { source_id, epoch, partition, sequence, expected_offset,
      action: { op: "advance_watermark", watermark: clockTimestamp(action.watermark) } };
  }
  throw new ApiFailure("PROTOCOL_ERROR");
}

async function fingerprintText(canonical: string): Promise<string> {
  const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(canonical)));
  return Array.from(hash, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

function checkedReportImpact(raw: unknown, target: ReportImpactTarget): ReportImpact {
  const impact = object(raw);
  const { view_id, generation, changed_distinct_rows, added_multiplicity, removed_multiplicity } = impact;
  if (Object.keys(impact).length !== 5 || view_id !== target.view_id || generation !== target.generation ||
      !integer(changed_distinct_rows, 0n, MAX_U64) || !integer(added_multiplicity, 0n, MAX_U128) ||
      !integer(removed_multiplicity, 0n, MAX_U128)) throw new ApiFailure("PROTOCOL_ERROR");
  const total = BigInt(added_multiplicity) + BigInt(removed_multiplicity);
  if (BigInt(changed_distinct_rows) > total || (changed_distinct_rows === "0") !== (total === 0n)) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return { view_id, generation, changed_distinct_rows, added_multiplicity, removed_multiplicity };
}

function checkedReportRows(raw: unknown, impact: ReportImpact): ReportRowsPreview {
  const document = object(raw);
  const { columns: rawColumns, rows: rawRows, truncated } = document;
  if (Object.keys(document).length !== 3 || !Array.isArray(rawColumns) || rawColumns.length > 2_000 ||
      !Array.isArray(rawRows) || rawRows.length > 20 || typeof truncated !== "boolean" ||
      (rawColumns.length === 0 && rawRows.length !== 0)) throw new ApiFailure("PROTOCOL_ERROR");
  const columns = resultColumns(rawColumns);
  if (new Set(columns.map((column) => column.name)).size !== columns.length ||
      columns.some((column) => !column.name || column.name.includes("\0") || !validText(column.name))) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const encoder = new TextEncoder();
  let added = 0n;
  let removed = 0n;
  let previous: Cell[] | undefined;
  const rows = rawRows.map((rawRow) => {
    const { values, delta } = object(rawRow);
    if (Object.keys(object(rawRow)).length !== 2 || !integer(delta, -(1n << 127n), MAX_MULTIPLICITY) || delta === "0" ||
        !Array.isArray(values) || values.length !== columns.length ||
        !columns.every((column, index) => cellMatches(values[index], column.data_type, column.nullable) &&
          Object.keys(object(values[index])).length === 2 &&
          (column.data_type !== "text" || values[index].value === null || validText(values[index].value))) ||
        (previous && compareTuple(previous, values as Cell[], encoder) >= 0)) throw new ApiFailure("PROTOCOL_ERROR");
    previous = values as Cell[];
    const weight = BigInt(delta);
    if (weight < 0n) removed -= weight;
    else added += weight;
    return { values: previous, delta };
  });
  const missing = BigInt(impact.changed_distinct_rows) - BigInt(rows.length);
  const remainingAdded = BigInt(impact.added_multiplicity) - added;
  const remainingRemoved = BigInt(impact.removed_multiplicity) - removed;
  const maxRemoved = 1n << 127n;
  const minimumMissing = (remainingAdded + MAX_MULTIPLICITY - 1n) / MAX_MULTIPLICITY +
    (remainingRemoved + maxRemoved - 1n) / maxRemoved;
  if (missing < 0n || truncated !== (missing > 0n) || remainingAdded < 0n || remainingRemoved < 0n ||
      (missing === 0n && remainingAdded + remainingRemoved !== 0n) ||
      remainingAdded + remainingRemoved < missing || minimumMissing > missing) throw new ApiFailure("PROTOCOL_ERROR");
  return { columns, rows, truncated };
}

function checkedSourceLineage(raw: unknown): SourceLineage {
  const value = object(raw);
  if (value.kind === "original" && Object.keys(value).length === 1) return { kind: "original" };
  if (Object.keys(value).length === 2) {
    if (value.kind === "guarded" && digest(value.backup_index_sha256)) {
      return { kind: "guarded", backup_index_sha256: value.backup_index_sha256 };
    }
    if (value.kind === "released" && id(value.authority_epoch)) {
      return { kind: "released", authority_epoch: value.authority_epoch };
    }
  }
  throw new ApiFailure("PROTOCOL_ERROR");
}

function sourceBatchAuthority(status: Status): string | undefined {
  if (!status.capabilities.includes("checked_source_submission")) {
    throw new ApiFailure("SOURCE_BATCH_SUBMISSION_UNSUPPORTED");
  }
  const lineage = checkedSourceLineage(status.write_lineage);
  if (status.lifecycle !== "reconciliation_required") {
    if (lineage.kind === "original" && status.authority_epoch === undefined) return undefined;
    if (lineage.kind === "released" && lineage.authority_epoch === status.authority_epoch) return lineage.authority_epoch;
  }
  throw new ApiFailure("SOURCE_BATCH_WORKSPACE_CHANGED");
}

function sourceOutcomes(value: unknown): value is SourceBatchOutcome[] {
  return Array.isArray(value) && value.length > 0 &&
    value.every((outcome) => outcome === "applied" || outcome === "duplicate" || outcome === "stale");
}

function checkedSourceReceipt(raw: unknown, offset: string, published: string): SourceBatchReceipt {
  const value = object(raw);
  if (value.offset !== offset || !integer(value.commit, BigInt(offset), BigInt(published)) ||
      !sourceOutcomes(value.outcomes) || !integer(value.changed_key_count, 0n,
        BigInt(value.outcomes.filter((outcome) => outcome === "applied").length))) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return { offset, commit: value.commit, outcomes: value.outcomes, changed_key_count: value.changed_key_count };
}

function checkedSourceProgress(document: unknown, expected: Cut): SourceProgressInventory {
  const inventory = checkedSourceInventory(document, expected);
  const { clocks, lineage, rolling_clocks } = object(document);
  if (!Array.isArray(clocks) || clocks.length !== inventory.sources.length) throw new ApiFailure("PROTOCOL_ERROR");
  const result: SourceProgressInventory = { ...inventory, lineage: checkedSourceLineage(lineage), clocks: clocks.map((raw, index) => {
    const entry = object(raw);
    const source = inventory.sources[index]!;
    const clock = object(entry.clock);
    const complete = source.partitions.every((partition) => partition.partition_ended);
    if (Object.keys(entry).length !== 2 || entry.source_id !== source.source_id ||
        Object.keys(clock).length !== 2 || clock.complete !== complete) throw new ApiFailure("PROTOCOL_ERROR");
    return { source_id: source.source_id, clock: {
      complete, watermark: clock.watermark === null ? null : clockTimestamp(clock.watermark),
    } };
  }) };
  if (rolling_clocks !== undefined) {
    const retained = inventory.sources.filter((source) => source.retention === "keep_rows");
    if (!Array.isArray(rolling_clocks) || rolling_clocks.length !== retained.length) throw new ApiFailure("PROTOCOL_ERROR");
    result.rolling_clocks = rolling_clocks.map((raw, index) => {
      const clock = object(raw);
      const source_id = retained[index]!.source_id;
      if (Object.keys(clock).length !== 2 || clock.source_id !== source_id) throw new ApiFailure("PROTOCOL_ERROR");
      return { source_id, rolling_clock: checkedRollingPosition(clock.rolling_clock, inventory.published_commit) };
    });
  }
  return result;
}

function requirementState(reached: boolean, ended: boolean): RequirementState {
  return reached ? "reached" : ended ? "ended_below_threshold" : "waiting";
}

function offsetContinues(
  prior: Pick<SourcePartition, "high_water" | "partition_ended">,
  current: Pick<SourcePartition, "high_water" | "partition_ended">, sameCut: boolean,
): boolean {
  return sameCut || prior.partition_ended
    ? current.high_water === prior.high_water && current.partition_ended === prior.partition_ended
    : BigInt(current.high_water) >= BigInt(prior.high_water);
}

function watermarkContinues(prior: SourceClocks["clock"], current: SourceClocks["clock"], sameCut: boolean): boolean {
  if (sameCut || prior.complete) {
    return current.watermark?.value === prior.watermark?.value && current.complete === prior.complete;
  }
  return prior.watermark === null ||
    (current.watermark !== null && BigInt(current.watermark.value) >= BigInt(prior.watermark.value));
}

function rollingContinues(prior: RollingClockPosition | null, current: RollingClockPosition | null, sameCut: boolean): boolean {
  if (prior?.sequence === current?.sequence) return prior?.time.value === current?.time.value;
  return !sameCut && (prior === null || (current !== null &&
    BigInt(current.sequence) > BigInt(prior.sequence) && BigInt(current.time.value) >= BigInt(prior.time.value)));
}

export function sourceReadinessContinues(prior: SourceReadiness, current: SourceReadiness): boolean {
  if (prior.instance_id !== current.instance_id || prior.run_id !== current.run_id ||
      JSON.stringify(prior.lineage) !== JSON.stringify(current.lineage) ||
      BigInt(prior.published_commit) > BigInt(current.published_commit)) return false;
  const sameCut = prior.published_commit === current.published_commit;
  const key = (item: { source_id: string; epoch: string; table_id: string }) =>
    `${item.source_id}:${item.epoch}:${item.table_id}`;
  const offsets = new Map(prior.positions.map((item) => [`${key(item)}:${item.partition}`, item]));
  const clocks = new Map(prior.watermarks?.map((item) => [key(item), item]));
  const rolling = new Map(prior.rolling_clocks?.map((item) => [key(item), item.observed_clock]));
  return current.positions.every((item) => {
    const previous = offsets.get(`${key(item)}:${item.partition}`);
    return !previous || offsetContinues(previous, item, sameCut);
  }) && (current.watermarks ?? []).every((item) => {
    const previous = clocks.get(key(item));
    return !previous || watermarkContinues(
      { watermark: previous.observed_watermark, complete: previous.source_complete },
      { watermark: item.observed_watermark, complete: item.source_complete },
      sameCut,
    );
  }) && (current.rolling_clocks ?? []).every((item) => {
    const previous = rolling.get(key(item));
    return previous === undefined || rollingContinues(previous, item.observed_clock, sameCut);
  });
}

function checkedSourceReadiness(document: unknown, input: SourceRequirementsDocument, inventory: SourceProgressInventory): SourceReadiness {
  const outer = cut(document, inventory);
  const expected = outer as Cut;
  const report = cut(outer.report, expected);
  const lineage = checkedSourceLineage(report.lineage);
  if (report.kind !== "rowvane-source-progress-v1" || report.requirements_version !== input.format_version ||
      report.published_commit !== expected.published_commit || JSON.stringify(lineage) !== JSON.stringify(input.lineage) ||
      !Array.isArray(report.positions) || report.positions.length !== input.positions.length) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const sources = new Map(inventory.sources.map((source) => [source.source_id, source]));
  const sameCut = expected.published_commit === inventory.published_commit;
  const positions = report.positions.map((raw, index) => {
    const required = input.positions[index]!;
    const item = object(raw);
    const { high_water, partition_ended } = item;
    const binding = sources.get(required.source_id);
    const prior = binding?.partitions[required.partition];
    if (Object.keys(item).length !== 8 || !binding || !prior || item.table_id !== binding.table_id ||
        item.source_id !== required.source_id || item.epoch !== required.epoch || item.partition !== required.partition ||
        item.min_offset !== required.min_offset || !integer(high_water, 0n, BigInt(expected.published_commit)) ||
        typeof partition_ended !== "boolean") throw new ApiFailure("PROTOCOL_ERROR");
    if (!offsetContinues(prior, { high_water, partition_ended }, sameCut)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const state = requirementState(BigInt(high_water) >= BigInt(required.min_offset), partition_ended);
    if (item.state !== state) throw new ApiFailure("PROTOCOL_ERROR");
    return { ...required, table_id: binding.table_id, high_water, partition_ended, state };
  });
  let watermarks: SourceReadiness["watermarks"];
  const requiredWatermarks = input.format_version !== "1" ? input.watermarks : undefined;
  if (requiredWatermarks) {
    if (!Array.isArray(report.watermarks) || report.watermarks.length !== requiredWatermarks.length) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const clocks = new Map(inventory.clocks.map((entry) => [entry.source_id, entry.clock]));
    watermarks = report.watermarks.map((raw, index) => {
      const required = requiredWatermarks[index]!;
      const item = object(raw);
      const table = sources.get(required.source_id)?.table_id;
      const minimum = clockTimestamp(item.min_watermark);
      const observed = item.observed_watermark === null ? null : clockTimestamp(item.observed_watermark);
      const prior = clocks.get(required.source_id);
      if (Object.keys(item).length !== 7 || !table || !prior || item.table_id !== table ||
          item.source_id !== required.source_id || item.epoch !== required.epoch ||
          minimum.value !== required.min_watermark.value || typeof item.source_complete !== "boolean") {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      if (!watermarkContinues(prior, { watermark: observed, complete: item.source_complete }, sameCut)) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      const state = requirementState(observed !== null && BigInt(observed.value) >= BigInt(minimum.value), item.source_complete);
      if (item.state !== state) throw new ApiFailure("PROTOCOL_ERROR");
      return { ...required, table_id: table, observed_watermark: observed, source_complete: item.source_complete, state };
    });
  } else if (Object.hasOwn(report, "watermarks")) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  let rolling_clocks: SourceReadiness["rolling_clocks"];
  if (input.format_version === "3") {
    if (!inventory.rolling_clocks || !Array.isArray(report.rolling_clocks) ||
        report.rolling_clocks.length !== input.rolling_clocks.length) throw new ApiFailure("PROTOCOL_ERROR");
    const known = new Map(inventory.rolling_clocks.map((item) => [item.source_id, item.rolling_clock]));
    rolling_clocks = report.rolling_clocks.map((raw, index) => {
      const required = input.rolling_clocks[index]!;
      const item = object(raw);
      const source = sources.get(required.source_id);
      const prior = known.get(required.source_id);
      const minimum = clockTimestamp(item.min_rolling_time);
      const observed_clock = checkedRollingPosition(item.observed_clock, expected.published_commit);
      if (Object.keys(item).length !== 6 || !source || source.retention !== "keep_rows" || prior === undefined ||
          item.table_id !== source.table_id || item.source_id !== required.source_id ||
          source.epoch !== required.epoch || item.epoch !== required.epoch ||
          minimum.value !== required.min_rolling_time.value || !rollingContinues(prior, observed_clock, sameCut)) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      const state = observed_clock && BigInt(observed_clock.time.value) >= BigInt(minimum.value) ? "reached" : "waiting";
      if (item.state !== state) throw new ApiFailure("PROTOCOL_ERROR");
      return { ...required, table_id: source.table_id, observed_clock, state };
    });
  } else if (Object.hasOwn(report, "rolling_clocks")) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const states = [...positions, ...(watermarks ?? []), ...(rolling_clocks ?? [])].map((item) => item.state);
  const status = states.includes("ended_below_threshold") ? "blocked" : states.includes("waiting") ? "waiting" : "ready";
  if (report.status !== status) throw new ApiFailure("PROTOCOL_ERROR");
  return {
    instance_id: expected.instance_id, run_id: expected.run_id, published_commit: expected.published_commit,
    kind: "rowvane-source-progress-v1", requirements_version: input.format_version, lineage, status, positions,
    ...(watermarks ? { watermarks } : {}),
    ...(rolling_clocks ? { rolling_clocks } : {}),
  };
}

function checkedSourceClocks(document: unknown, expected: Cut, source: SourceSummary): SourceClocks {
  const value = cut(document, expected);
  const { instance_id, run_id, published_commit } = value as Cut;
  const keys = ["instance_id", "run_id", "published_commit", "request_id", "source_id", "table_id",
    "epoch", "clock", "rolling_clock", "partitions"];
  if (Object.keys(value).some((key) => !keys.includes(key)) || published_commit === "0" ||
      value.source_id !== source.source_id || value.table_id !== source.table_id || value.epoch !== source.epoch ||
      !Array.isArray(value.partitions) || value.partitions.length !== source.partitions.length) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const partitions = value.partitions.map((raw, index) => {
    const part = object(raw);
    if (Object.keys(part).length !== 3 || part.partition !== index || typeof part.ended !== "boolean") {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return { partition: index, ended: part.ended, watermark: part.watermark === null ? null : clockTimestamp(part.watermark) };
  });
  const active = partitions.filter((part) => !part.ended);
  const complete = active.length === 0;
  const clock = object(value.clock);
  const watermark = clock.watermark === null ? null : clockTimestamp(clock.watermark);
  const eligible = complete ? partitions : active;
  let effective: bigint | null = null;
  for (const part of eligible) {
    if (!part.watermark) {
      if (complete) continue;
      effective = null;
      break;
    }
    const time = BigInt(part.watermark.value);
    if (effective === null || (complete ? time > effective : time < effective)) effective = time;
  }
  if (Object.keys(clock).length !== 2 || clock.complete !== complete ||
      (watermark?.value ?? null) !== (effective?.toString() ?? null)) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const rolling_clock = checkedRollingPosition(value.rolling_clock, published_commit);
  if (rolling_clock && source.retention !== "keep_rows") throw new ApiFailure("PROTOCOL_ERROR");
  return { instance_id, run_id, published_commit, source_id: source.source_id, table_id: source.table_id,
    epoch: source.epoch, clock: { watermark, complete }, rolling_clock, partitions };
}

async function boundedJson(response: Response, limit: number, limitCode: "PROTOCOL_ERROR" | "RESPONSE_LIMIT" = "PROTOCOL_ERROR"): Promise<unknown> {
  const reader = response.body?.getReader();
  if (!reader) throw new ApiFailure("PROTOCOL_ERROR");
  const bytes = new Uint8Array(limit);
  let length = 0;
  try {
    for (;;) {
      const read = await reader.read();
      if (read.done) break;
      if (read.value.length > limit - length) throw new ApiFailure(limitCode);
      bytes.set(read.value, length);
      length += read.value.length;
    }
    const decoded = new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(0, length));
    return JSON.parse(decoded);
  } finally {
    void reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

function materializedResult(value: Record<string, unknown>, maxRows: number): MaterializedResult {
  if (!integer(value.generation, 1n, MAX_U64) || !Array.isArray(value.columns) ||
      !Array.isArray(value.rows) || value.rows.length > maxRows) throw new ApiFailure("PROTOCOL_ERROR");
  const columns = resultColumns(value.columns);
  for (const raw of value.rows) checkResultRow(raw, columns);
  return value as MaterializedResult;
}

export function resultColumns(columns: unknown[]): MaterializedResult["columns"] {
  return columns.map((raw) => {
    const column = object(raw);
    if (typeof column.name !== "string" || typeof column.nullable !== "boolean" ||
        !(typeof column.data_type === "string" && (INPUT_TYPES.includes(column.data_type) ||
          column.data_type === "int128" || decimalType(column.data_type)))) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return { name: column.name, data_type: column.data_type as DataType, nullable: column.nullable };
  });
}

export function checkResultRow(raw: unknown, columns: MaterializedResult["columns"]): MaterializedResult["rows"][number] {
  const row = object(raw);
  const cells = row.values;
  if (!integer(row.multiplicity, 1n, MAX_MULTIPLICITY) || !Array.isArray(cells) || cells.length !== columns.length ||
      !columns.every((column, index) => cellMatches(cells[index], column.data_type, column.nullable))) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return { values: cells as Cell[], multiplicity: row.multiplicity };
}

function checkedPage(value: Record<string, unknown>, maxRows: number): SnapshotPage {
  const result = materializedResult(value, maxRows);
  if (!id(value.handle) || !integer(value.offset, 0n, MAX_U64) || !integer(value.total_rows, 0n, MAX_U64) ||
      !integer(value.total_multiplicity, BigInt(value.total_rows), (1n << 128n) - 1n) ||
      (value.next_cursor !== null && !id(value.next_cursor))) throw new ApiFailure("PROTOCOL_ERROR");
  const total = BigInt(value.total_rows);
  const totalMultiplicities = BigInt(value.total_multiplicity);
  const end = BigInt(value.offset) + BigInt(result.rows.length);
  const pageWeight = result.rows.reduce((sum, row) => sum + BigInt(row.multiplicity), 0n);
  if (end > total || (end === total) !== (value.next_cursor === null) ||
      (result.rows.length === 0 && total !== 0n) || pageWeight + total - BigInt(result.rows.length) > totalMultiplicities ||
      (value.offset === "0" && end === total && pageWeight !== totalMultiplicities)) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return result as SnapshotPage;
}

function checkLookupOverlap(page: SnapshotPage, key: TableKey, rows: SnapshotLookup["rows"], truncated: boolean, encoder: TextEncoder) {
  // The page is contiguous. Hits inside its bounds must be the same ordered prefix of its matching rows.
  const first = page.rows[0];
  const last = page.rows.at(-1);
  const visible = page.rows.filter((row) => row.values[0]?.value === key.value);
  let before = 0n, after = 0n, overlap = 0;
  let weight = page.rows.reduce((sum, row) => sum + BigInt(row.multiplicity), 0n);
  for (const row of rows) {
    if (first && compareTuple(row.values, first.values, encoder) < 0) before++;
    else if (last && compareTuple(row.values, last.values, encoder) > 0) after++;
    else {
      const known = visible[overlap++];
      if (!known || compareTuple(row.values, known.values, encoder) !== 0 ||
          row.multiplicity !== known.multiplicity) throw new ApiFailure("PROTOCOL_ERROR");
      continue;
    }
    weight += BigInt(row.multiplicity);
  }
  const left = BigInt(page.offset) - before;
  const right = BigInt(page.total_rows) - BigInt(page.offset) - BigInt(page.rows.length) - after;
  const total = BigInt(page.total_multiplicity);
  if (left < 0n || right < 0n || weight + left + right > total || total > weight + (left + right) * MAX_MULTIPLICITY ||
      (overlap < visible.length && (!truncated || after > 0n))) throw new ApiFailure("PROTOCOL_ERROR");
  if (truncated) {
    const moreBefore = before === BigInt(rows.length) && left > 0n;
    const lastKey = last?.values[0];
    const moreAfter = right > 0n && lastKey && compareTuple([key], [lastKey], encoder) >= 0;
    if (!rows.length || page.columns.length === 1 || (overlap === visible.length && !moreBefore && !moreAfter)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
  }
}

function cellMatches(value: unknown, kind: DataType, nullable: boolean): boolean {
  const cell = object(value);
  if (cell.type !== kind) return false;
  if (cell.value === null) return nullable;

  switch (kind) {
    case "bool":
      return typeof cell.value === "boolean";
    case "text":
      // JSON escape sequences can introduce lone surrogates even after strict UTF-8 decoding.
      return typeof cell.value === "string" && !/\p{Surrogate}/u.test(cell.value);
    case "int64":
    case "timestamp_utc":
      return validInt64(cell.value);
    case "int128":
      return integer(cell.value, -(1n << 127n), MAX_MULTIPLICITY);
    default:
      return validDecimal(cell.value, kind);
  }
}

export function validText(value: string): boolean {
  return value.length <= 16_384 && !/\p{Surrogate}/u.test(value) && new TextEncoder().encode(value).length <= 16_384;
}

function validTableKey({ type, value }: TableKey): boolean {
  return type === "int64" ? validInt64(value) : type === "text" && typeof value === "string" && validText(value);
}

function dependencyName(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && !value.includes("\0") && validText(value);
}

function checkedDependencyViews(raw: unknown, limit: bigint): TableDependencies["views"] {
  if (!Array.isArray(raw)) throw new ApiFailure("PROTOCOL_ERROR");
  const views: TableDependencies["views"] = [];
  const seen = new Set<string>();
  for (const report of raw) {
    const { view_id, name, generation } = object(report);
    if (!id(view_id) || seen.has(view_id) || !dependencyName(name) || !integer(generation, 1n, limit)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    seen.add(view_id);
    views.push({ view_id, name, generation });
  }
  return views;
}

function checkedDependencyTable(raw: unknown, limit: bigint): TableDependencies["table"] {
  const table = object(raw);
  if (!id(table.table_id) || !dependencyName(table.name) || !integer(table.schema_version, 1n, limit)) throw new ApiFailure("PROTOCOL_ERROR");
  let source: TableDependencies["table"]["source"] = null;
  if (table.source !== null) {
    const { source_id, mode, partitions } = object(table.source);
    if (!id(source_id) || (mode !== "arrival_order" && mode !== "versioned") ||
        typeof partitions !== "number" || !Number.isInteger(partitions) || partitions < 1 || partitions > 32) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    source = { source_id, mode, partitions };
  }
  return { table_id: table.table_id, name: table.name, schema_version: table.schema_version, source };
}

function checkedTableDependencies(raw: unknown, tableId: string, expected: Cut): TableDependencies {
  const value = cut(raw, expected);
  const limit = BigInt(expected.published_commit);
  const table = checkedDependencyTable(value.table, limit);
  if (value.kind !== "table" || value.published_commit !== expected.published_commit ||
      !integer(value.request_id, 1n, MAX_U64) || table.table_id !== tableId) throw new ApiFailure("PROTOCOL_ERROR");
  const views = checkedDependencyViews(value.views, limit);
  const { instance_id, run_id, published_commit } = expected;
  return {
    instance_id, run_id, published_commit, kind: "table", views,
    table,
  };
}

type ViewDependencyTarget = ReportImpactTarget & Partial<Pick<CatalogView, "name" | "bound_table_ids">>;

function checkedViewDependencies(raw: unknown, selected: ViewDependencyTarget, expected: Cut): ViewDependencies {
  const value = cut(raw, expected);
  const limit = BigInt(expected.published_commit);
  if (value.kind !== "view" || value.published_commit !== expected.published_commit || Object.keys(value).length !== 7 ||
      !integer(value.request_id, 1n, MAX_U64) || !Array.isArray(value.tables) ||
      value.tables.length < 1 || value.tables.length > 2) throw new ApiFailure("PROTOCOL_ERROR");
  const view = checkedDependencyViews([value.view], limit)[0]!;
  if (view.view_id !== selected.view_id || (selected.name !== undefined && view.name !== selected.name)) throw new ApiFailure("PROTOCOL_ERROR");
  if (view.generation !== selected.generation) throw new ApiFailure("VIEW_GENERATION_STALE");
  const tables = value.tables.map((rawTable) => checkedDependencyTable(rawTable, limit));
  const sources = tables.flatMap((table) => table.source ? [table.source.source_id] : []);
  const expectedTables = selected.bound_table_ids;
  if (new Set(tables.map((table) => table.table_id)).size !== tables.length || new Set(sources).size !== sources.length ||
      (expectedTables && (expectedTables.length !== tables.length || tables.some((table) => !expectedTables.includes(table.table_id))))) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return { instance_id: expected.instance_id, run_id: expected.run_id, published_commit: expected.published_commit,
    kind: "view", view, tables };
}

function checkedSourceKey(reply: unknown, source: SourceSummary, key: TableKey, expected: Cut): SourceKeyInspection {
  const value = cut(reply, expected);
  const { source_id, table_id, epoch, schema_version, key_type, state, revision, revision_schema_version } = value;
  if (value.published_commit !== expected.published_commit || source_id !== source.source_id ||
      table_id !== source.table_id || epoch !== source.epoch ||
      !integer(schema_version, BigInt(source.schema_version), MAX_U64) || key_type !== key.type ||
      (state !== "unseen" && state !== "live" && state !== "deleted" && state !== "retired")) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  if (state === "unseen" ? revision !== null || revision_schema_version !== null
    : !integer(revision, 0n, MAX_U64) || !integer(revision_schema_version, 1n, BigInt(schema_version))) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  let retirement: SourceKeyInspection["retirement"] = null;
  if (state === "retired") {
    const proof = object(value.retirement);
    const { commit, partition, control_sequence } = proof;
    if (source.retention !== "window_only" || !integer(commit, 1n, BigInt(expected.published_commit)) ||
        typeof partition !== "number" || !source.partitions.some((candidate) => candidate.partition === partition) ||
        !integer(control_sequence, 1n, MAX_U64)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    retirement = { commit, partition, control_sequence };
  } else if (value.retirement !== null) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const { instance_id, run_id, published_commit } = expected;
  return { instance_id, run_id, published_commit, source_id, table_id, epoch, schema_version, key_type,
    state, revision, revision_schema_version, retirement } as SourceKeyInspection;
}

function checkedTableInspection(value: Record<string, unknown>, table: string, query: TableQuery, expected: Cut): TableInspection {
  const { definition, total_rows, storage, rows, truncated } = value;
  if (value.table_id !== table || value.published_commit !== expected.published_commit ||
      !integer(value.schema_version, 1n, MAX_U64) || !integer(total_rows, 0n, MAX_U64) ||
      typeof truncated !== "boolean" || (storage !== "memory" && storage !== "disk") ||
      !Array.isArray(rows) || rows.length > TABLE_PREVIEW_ROWS || BigInt(rows.length) > BigInt(total_rows)) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const { columns, primary_key_column_id } = checkTableDefinition(definition);
  const primary = columns.findIndex((column) => column.column_id === primary_key_column_id);
  const after = query.kind === "page" ? query.after : undefined;
  const key = query.kind === "lookup" ? query.key : after;
  if (key && columns[primary]?.type !== key.type) throw new ApiFailure("PROTOCOL_ERROR");
  if (storage === "disk" ? truncated || rows.length !== 0
    : query.kind === "lookup" ? truncated || rows.length > 1
    : after ? truncated && (rows.length === 0 || BigInt(rows.length) >= BigInt(total_rows))
    : truncated !== (BigInt(rows.length) < BigInt(total_rows)) || (rows.length === 0 && total_rows !== "0")) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const encoder = new TextEncoder();
  let previous = after && cellSortKey(after, encoder);
  for (const row of rows) {
    if (!Array.isArray(row) || row.length !== columns.length || columns.some((column, index) =>
      !cellMatches(row[index], column.type, column.nullable) ||
      (column.type === "text" && row[index].value !== null && !validText(row[index].value)))) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const cell = row[primary] as Cell;
    if (query.kind === "lookup" && cell.value !== query.key.value) throw new ApiFailure("PROTOCOL_ERROR");
    const key = cellSortKey(cell, encoder);
    if (previous !== undefined && compareCellKeys(previous, key) >= 0) throw new ApiFailure("PROTOCOL_ERROR");
    previous = key;
  }
  return value as TableInspection;
}

function checkedBagPrefix(rawColumns: unknown[], rawRows: unknown[], totalRows: string, totalMultiplicity: string) {
  const columns = resultColumns(rawColumns);
  if (new Set(columns.map((column) => column.name)).size !== columns.length ||
      columns.some((column) => column.name === "" || column.name.includes("\0") || !validText(column.name))) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const remaining = BigInt(totalRows) - BigInt(rawRows.length);
  const rows = rawRows.map((row) => checkResultRow(row, columns));
  const encoder = new TextEncoder();
  let weight = 0n;
  for (const [index, row] of rows.entries()) {
    const previous = rows[index - 1];
    if (row.values.some((cell) => cell.type === "text" && typeof cell.value === "string" && !validText(cell.value)) ||
        (previous && compareTuple(previous.values, row.values, encoder) >= 0)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    weight += BigInt(row.multiplicity);
  }
  const total = BigInt(totalMultiplicity);
  if (remaining < 0n || weight + remaining > total || total > weight + remaining * MAX_MULTIPLICITY) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return { columns, rows };
}

function checkedQueryPreview(value: Record<string, unknown>, expected: Cut): QueryPreview {
  const { columns: rawColumns, rows: rawRows, total_rows, total_multiplicity, truncated } = value;
  if (value.published_commit !== expected.published_commit || !Array.isArray(rawColumns) ||
      rawColumns.length === 0 || rawColumns.length > 2_000 || !Array.isArray(rawRows) || rawRows.length > QUERY_PREVIEW_ROWS ||
      !integer(total_rows, 0n, MAX_U64) ||
      !integer(total_multiplicity, BigInt(total_rows), MAX_U128) || typeof truncated !== "boolean") {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const remaining = BigInt(total_rows) - BigInt(rawRows.length);
  if (remaining < 0n || truncated !== (remaining > 0n) || (total_rows !== "0" && rawRows.length === 0)) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const { columns, rows } = checkedBagPrefix(rawColumns, rawRows, total_rows, total_multiplicity);
  return { ...value, columns, rows } as QueryPreview;
}

function checkedViewSummary(value: Record<string, unknown>, viewId: string, generation: string, preview: 0 | 10): ViewSummary {
  const { columns: rawColumns, rows: rawRows, total_rows, total_multiplicity } = value;
  const cursor = object(value.event_cursor);
  if (value.view_id !== viewId || value.generation !== generation || BigInt(generation) > BigInt(String(value.published_commit)) ||
      cursor.run_id !== value.run_id || !integer(cursor.sequence, 0n, BigInt(String(value.published_commit))) ||
      !Array.isArray(rawColumns) || !Array.isArray(rawRows) ||
      !integer(total_rows, 0n, MAX_U64) || !integer(total_multiplicity, BigInt(total_rows), MAX_U128) ||
      (total_rows === "0" && total_multiplicity !== "0") ||
      BigInt(rawRows.length) !== (BigInt(total_rows) < BigInt(preview) ? BigInt(total_rows) : BigInt(preview)) ||
      (preview === 0 ? rawColumns.length !== 0 : rawColumns.length === 0 || rawColumns.length > 2_000)) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  const { columns, rows } = checkedBagPrefix(rawColumns, rawRows, total_rows, total_multiplicity);
  return {
    instance_id: String(value.instance_id), run_id: String(value.run_id), published_commit: String(value.published_commit),
    view_id: viewId, generation, event_cursor: { run_id: String(cursor.run_id), sequence: cursor.sequence },
    total_rows, total_multiplicity, preview: preview === 0 ? null : { columns, rows },
  };
}

function checkedReceipt(value: unknown, published: unknown): Receipt {
  const receipt = object(value);
  if (
    !integer(receipt.commit, 1n, MAX_U64) ||
    !integer(receipt.operation_count, 0n, MAX_U64) ||
    !integer(receipt.changed_key_count, 0n, MAX_U64) ||
    !integer(published, BigInt(receipt.commit), MAX_U64) ||
    BigInt(receipt.changed_key_count) > BigInt(receipt.operation_count)
  ) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return { commit: receipt.commit, operation_count: receipt.operation_count, changed_key_count: receipt.changed_key_count };
}

function digest(value: unknown): value is string {
  return typeof value === "string" && /^[a-f0-9]{64}$/.test(value);
}

export function checkedSourceBatchIntent(raw: unknown, instance: string): SourceBatchIntent {
  const value = object(raw);
  const { instance_id, published_commit, source_id, epoch, partition, offset, authority_epoch,
    request_sha256, event_count, schema_version } = value;
  if (instance_id !== instance || !id(instance_id) || !id(source_id) ||
      !integer(published_commit, 1n, MAX_U64) || !integer(epoch, 1n, MAX_U64) ||
      !integer(offset, 1n, MAX_U64) || !integer(schema_version, 1n, MAX_U64) ||
      typeof partition !== "number" || !Number.isInteger(partition) ||
      partition < 0 || partition >= 32 || (authority_epoch !== undefined && !id(authority_epoch)) ||
      !digest(request_sha256) || typeof event_count !== "number" || !Number.isInteger(event_count) ||
      event_count < 1 || event_count > 1_000) {
    throw new ApiFailure("SOURCE_BATCH_TRACKING_INVALID");
  }
  return { instance_id, published_commit, source_id, epoch, partition, offset, authority_epoch,
    request_sha256, event_count, schema_version };
}

function committedCut(value: Record<string, unknown>, field: string, identity: string) {
  if (
    value.outcome !== "committed" || value[field] !== identity ||
    !integer(value.commit_id, 1n, MAX_U64) ||
    !integer(value.published_commit, BigInt(value.commit_id), MAX_U64)
  ) {
    throw new ApiFailure("PROTOCOL_ERROR");
  }
  return value as Cut & { commit_id: string };
}

export class LocalClient {
  #token: string;
  #fetcher: typeof fetch;
  #writeEpoch?: string;
  #checkedSourceRequests = new WeakMap<SourceBatchCheck, { body: string; schema_version: string }>();

  constructor(token: string, fetcher: typeof fetch = globalThis.fetch.bind(globalThis)) {
    if (!/^[a-f0-9]{64}$/.test(token)) throw new ApiFailure("INVALID_CAPABILITY");
    this.#token = token;
    this.#fetcher = fetcher;
  }

  async #fetch(path: string, signal?: AbortSignal, body?: string, method = body === undefined ? "GET" : "POST", confirmPlaintext = false): Promise<Response> {
    try {
      return await this.#fetcher("/api/v1" + path, {
        method,
        headers: {
          Authorization: "Bearer " + this.#token, "X-RowVane-API-Major": "1",
          ...(body === undefined ? {} : { "Content-Type": "application/json" }),
          ...(method === "POST" && this.#writeEpoch ? { "X-RowVane-Write-Epoch": this.#writeEpoch } : {}),
          ...(confirmPlaintext ? { "X-RowVane-Plaintext-Export": "yes" } : {}),
        },
        body,
        cache: "no-store",
        redirect: "error",
        credentials: "omit",
        signal,
      });
    } catch (error) {
      if (signal?.aborted) throw error;
      throw new ApiFailure("UNAVAILABLE");
    }
  }

  async #request(path: string, signal?: AbortSignal, body?: string): Promise<unknown> {
    return this.#readJson(await this.#fetch(path, signal, body), signal);
  }

  async #readJson(response: Response, signal?: AbortSignal, limit?: number,
    limitCode?: "PROTOCOL_ERROR" | "RESPONSE_LIMIT"): Promise<unknown> {
    if (response.status === 401) throw new ApiFailure("UNAUTHORIZED", undefined, 401);
    let payload: unknown;
    try {
      payload = limit === undefined ? await response.json() : await boundedJson(response, limit, limitCode);
    } catch (error) {
      if (signal?.aborted) throw error;
      if (limitCode === "RESPONSE_LIMIT" && error instanceof ApiFailure && error.code === limitCode) throw error;
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    if (!response.ok) {
      const problem = object(object(payload).error);
      const code = typeof problem.code === "string" && /^[A-Z_]{1,64}$/.test(problem.code)
        ? problem.code : "REQUEST_FAILED";
      const details = problem.details === undefined ? undefined : object(problem.details);
      const start = details?.start;
      const end = details?.end;
      const span = typeof start === "number" && typeof end === "number" &&
        Number.isSafeInteger(start) && Number.isSafeInteger(end) && start >= 0 && end >= start
        ? { start, end } : undefined;
      throw new ApiFailure(code, span, code === "REQUEST_FAILED" ? undefined : response.status);
    }
    return payload;
  }

  async status(signal?: AbortSignal): Promise<Status> {
    const value = cut(await this.#request("/status", signal));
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
    if (value.restore_base_commit !== undefined &&
        (value.lifecycle !== "reconciliation_required" || value.restore_base_commit !== value.published_commit)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const epoch = value.authority_epoch;
    if (epoch !== undefined && (!id(epoch) || value.lifecycle === "reconciliation_required")) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    if (value.limits !== undefined) {
      const limits = object(value.limits);
      if (!Number.isSafeInteger(limits.producer_slots) || !integer(limits.max_batch_ops, 0n, MAX_U64)) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
    }
    if (value.usage !== undefined && !Number.isSafeInteger(object(value.usage).registered_producers)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    if (value.capabilities.includes("workspace_capacity")) {
      const usage = object(value.usage);
      const limits = object(value.limits);
      const checkpoint = object(value.checkpoint);
      if (!integer(usage.estimated_state_bytes, 1n, MAX_U64) ||
          !integer(usage.active_wal_bytes, 1n, MAX_U64) ||
          !integer(limits.max_state_bytes, 1n, MAX_U64) ||
          !integer(limits.max_wal_bytes, 0n, MAX_U64) ||
          !integer(checkpoint.cut, 0n, BigInt((value as Cut).published_commit)) ||
          !integer(checkpoint.generation, 1n, MAX_U64)) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
    }
    if (value.event_cursor !== undefined || value.capabilities.includes("live_commit_trace")) {
      const cursor = object(value.event_cursor);
      if (cursor.run_id !== value.run_id || !integer(cursor.sequence, 0n, MAX_U64)) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
    }
    if (value.view_build != null) {
      const progress = object(value.view_build);
      if ((!id(progress.view_id) && !id(progress.table_id)) || (progress.view_id !== undefined && progress.table_id !== undefined) ||
          !id(progress.operation_id) ||
          (progress.phase !== "queued" && progress.phase !== "building" && progress.phase !== "committing")) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
    }
    if (value.capabilities.includes("delivery_gateway")) {
      const gateway = object(value.delivery_gateway);
      if (!id(gateway.producer_id) || (gateway.health !== "ready" && gateway.health !== "faulted" &&
          gateway.health !== "reconciliation_required")) throw new ApiFailure("PROTOCOL_ERROR");
      if (gateway.restore_position !== undefined) {
        const position = object(gateway.restore_position);
        if (!integer(value.restore_base_commit, 0n, MAX_U64) || gateway.health !== "reconciliation_required") {
          throw new ApiFailure("PROTOCOL_ERROR");
        }
        const commit = BigInt(value.restore_base_commit);
        if (!integer(position.registration_commit, 1n, commit) ||
            !integer(position.ledger_high_water, 0n, MAX_U64) ||
            !integer(position.engine_high_water, BigInt(position.ledger_high_water), MAX_U64) ||
            BigInt(position.engine_high_water) > BigInt(position.ledger_high_water) + 1n ||
            (position.ledger_high_water === "0" && position.ledger_receipt_commit !== null) ||
            (position.ledger_high_water !== "0" && !integer(position.ledger_receipt_commit, BigInt(position.registration_commit) + 1n, commit))) {
          throw new ApiFailure("PROTOCOL_ERROR");
        }
      }
    }
    this.#writeEpoch = epoch;
    return value as unknown as Status;
  }

  async sourceInventory(expected: Cut, signal?: AbortSignal, includeKeyCapacity = false): Promise<SourceInventory> {
    const response = await this.#fetch(includeKeyCapacity ? "/sources?key-capacity=yes" : "/sources", signal);
    const document = await this.#readJson(response, signal, includeKeyCapacity ? SOURCE_KEY_CAPACITY_BYTES : SOURCE_INVENTORY_BYTES);
    const inventory = checkedSourceInventory(document, expected);
    if (!includeKeyCapacity) return inventory;
    const { key_capacity } = object(document);
    const versioned = inventory.sources.filter((source) => source.mode === "versioned");
    if (!Array.isArray(key_capacity) || key_capacity.length !== versioned.length) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const capacity = key_capacity.map((raw, index) => {
      const entry = object(raw);
      const { source_id, retained_keys, key_limit, remaining_keys } = entry;
      if (Object.keys(entry).length !== 4 || source_id !== versioned[index]?.source_id ||
          !integer(key_limit, 1n, MAX_U64) || !integer(retained_keys, 0n, BigInt(key_limit)) ||
          !integer(remaining_keys, 0n, BigInt(key_limit)) ||
          BigInt(retained_keys) + BigInt(remaining_keys) !== BigInt(key_limit)) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      return { source_id, retained_keys, key_limit, remaining_keys } as SourceKeyCapacity;
    });
    return { ...inventory, key_capacity: capacity };
  }

  async checkpointProfile(expected: Cut & Pick<Status, "checkpoint">, signal?: AbortSignal): Promise<CheckpointObservation> {
    const response = await this.#fetch("/admin/checkpoints", signal);
    const observed = cut(await this.#readJson(response, signal, 8_192), expected);
    const published = observed.published_commit as string;
    const { cut: checkpoint, generation } = object(observed.checkpoint);
    const minimum = expected.checkpoint;
    if (!integer(checkpoint, BigInt(minimum?.cut ?? "0"), BigInt(published)) ||
        !integer(generation, BigInt(minimum?.generation ?? "1"), MAX_U64) || generation === "0") {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const profile = observed.profile === null ? null : parseCheckpointProfile(observed.profile);
    if (profile === undefined || (profile && (BigInt(profile.cut) > BigInt(checkpoint) || BigInt(profile.generation) > BigInt(generation)))) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return { instance_id: expected.instance_id, run_id: expected.run_id, published_commit: published,
      checkpoint: { cut: checkpoint, generation }, profile };
  }

  async writerPressure(expected: Cut, signal?: AbortSignal, includeSources = false): Promise<WriterPressure> {
    const response = await this.#fetch(includeSources ? "/admin/writer-pressure?sources=yes" : "/admin/writer-pressure", signal);
    return checkWriterPressure(await this.#readJson(response, signal, 8_192), expected, includeSources);
  }

  async sourceProgress(expected: Cut, signal?: AbortSignal, includeRolling = false): Promise<SourceProgressInventory> {
    const response = await this.#fetch(includeRolling ? "/source-progress?rolling=yes" : "/source-progress", signal);
    const inventory = checkedSourceProgress(await this.#readJson(response, signal, SOURCE_PROGRESS_BYTES), expected);
    if (includeRolling && !inventory.rolling_clocks) throw new ApiFailure("PROTOCOL_ERROR");
    return inventory;
  }

  async checkSourceRequirements(requirements: SourceRequirementsDocument, expected: SourceProgressInventory, signal?: AbortSignal): Promise<SourceReadiness> {
    const response = await this.#fetch("/source-progress/check", signal, JSON.stringify(requirements));
    return checkedSourceReadiness(await this.#readJson(response, signal, SOURCE_READINESS_BYTES), requirements, expected);
  }

  async diagnoseSourceRequirements(requirements: SourceRequirementsDocument, expected: SourceProgressInventory, signal?: AbortSignal): Promise<SourceReadinessDetails> {
    const response = await this.#fetch("/source-progress/check?details=yes", signal, JSON.stringify(requirements));
    const document = object(await this.#readJson(response, signal, SOURCE_READINESS_BYTES));
    const report = checkedSourceReadiness(document, requirements, expected);
    const targets = report.watermarks ?? [];
    const details = document.partition_details;
    if (!Array.isArray(details) || details.length !== targets.length) throw new ApiFailure("PROTOCOL_ERROR");
    const summaries = new Map(expected.sources.map((item) => [item.source_id, item]));
    const rolling = new Map(report.rolling_clocks?.map((item) => [item.source_id, item.observed_clock]));
    const positions = new Map(report.positions.map((item) => [`${item.source_id}:${item.partition}`, item.partition_ended]));
    const { instance_id, run_id, published_commit } = report;
    const sameCut = published_commit === expected.published_commit;
    const partition_details = details.map((raw, index) => {
      const target = targets[index]!;
      const summary = summaries.get(target.source_id)!;
      const details = object(raw);
      const detailKeys = ["source_id", "table_id", "epoch", "clock", "rolling_clock", "partitions"];
      if (Object.keys(details).length !== detailKeys.length || !detailKeys.every((key) => Object.hasOwn(details, key))) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      const source = checkedSourceClocks({ ...details, instance_id, run_id, published_commit }, report, summary);
      if (source.clock.watermark?.value !== target.observed_watermark?.value ||
          source.clock.complete !== target.source_complete ||
          (rolling.has(source.source_id) && !rollingContinues(rolling.get(source.source_id)!, source.rolling_clock, true))) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      for (const marker of source.partitions) {
        const prior = summary.partitions[marker.partition]!;
        const reportedEnd = positions.get(`${source.source_id}:${marker.partition}`);
        if (((sameCut || prior.partition_ended) && marker.ended !== prior.partition_ended) ||
            (reportedEnd !== undefined && marker.ended !== reportedEnd)) {
          throw new ApiFailure("PROTOCOL_ERROR");
        }
      }
      return source;
    });
    return { report, partition_details };
  }

  async sourceClocks(expected: Cut, source: SourceSummary, signal?: AbortSignal): Promise<SourceClocks> {
    if (!id(source.source_id)) throw new ApiFailure("PROTOCOL_ERROR");
    const response = await this.#fetch("/sources/" + source.source_id + "/clocks", signal);
    return checkedSourceClocks(await this.#readJson(response, signal, SOURCE_CLOCKS_BYTES), expected, source);
  }

  async applySourceControl(
    input: SourceControlRequest, expected: Cut & Pick<Status, "authority_epoch">, signal?: AbortSignal, checked?: SourceControlFence,
  ) {
    if (this.#writeEpoch !== expected.authority_epoch) throw new ApiFailure("WRITE_EPOCH_REQUIRED");
    const request = sourceControlRequest(input);
    let path = "/source-controls";
    let body = JSON.stringify(request);
    if (request.action.op === "end_partition") {
      if (!checked || checked.instance_id !== expected.instance_id) throw new ApiFailure("SOURCE_CONTROL_CHECK_MISMATCH");
      if (checked.authority_epoch !== (expected.authority_epoch ?? null)) throw new ApiFailure("SOURCE_CONTROL_CHECK_AUTHORITY_CHANGED");
      const { instance_id, run_id, published_commit, authority_epoch } = checked;
      path = "/source-controls/finalize";
      body = JSON.stringify({ expected: { instance_id, run_id, published_commit }, authority_epoch, request });
    }
    const value = cut(await this.#request(path, signal, body), expected);
    const committed = committedCut(value, "source_id", request.source_id);
    const receipt = object(value.receipt);
    if (value.partition !== request.partition || value.sequence !== request.sequence ||
        receipt.commit !== committed.commit_id || BigInt(committed.commit_id) < BigInt(request.sequence) ||
        BigInt(committed.commit_id) <= BigInt(request.expected_offset) ||
        typeof value.replayed_receipt !== "boolean" ||
        (checked && BigInt(committed.commit_id) !== BigInt(checked.published_commit) + 1n) ||
        (!value.replayed_receipt && (BigInt(committed.commit_id) <= BigInt(expected.published_commit) ||
          (checked && checked.run_id !== expected.run_id)))) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return { instance_id: committed.instance_id, run_id: committed.run_id,
      published_commit: committed.published_commit, commit_id: committed.commit_id };
  }

  async checkSourceControl(input: SourceControlRequest, expected: Cut & Pick<Status, "authority_epoch">, signal?: AbortSignal): Promise<SourceControlCheck> {
    const request = sourceControlRequest(input);
    const { instance_id, run_id, published_commit } = expected;
    const body = JSON.stringify({ expected: { instance_id, run_id, published_commit }, request });
    const reply = await this.#fetch("/source-controls/check", signal, body);
    const value = cut(await this.#readJson(reply, signal, SOURCE_CLOCKS_BYTES), expected);
    const { source_id, epoch, partition, sequence, expected_offset, request_sha256, state, receipt_commit } = value;
    const authority_epoch = expected.authority_epoch ?? null;
    if (value.published_commit !== published_commit || value.authority_epoch !== authority_epoch ||
        source_id !== request.source_id || epoch !== request.epoch ||
        partition !== request.partition || sequence !== request.sequence || expected_offset !== request.expected_offset ||
        !digest(request_sha256)) throw new ApiFailure("PROTOCOL_ERROR");
    const { action } = request;
    const canonical = JSON.stringify({ action, epoch, expected_offset, partition, sequence, source_id });
    if (request_sha256 !== await fingerprintText(canonical)) throw new ApiFailure("PROTOCOL_ERROR");
    const observation = { instance_id, run_id, published_commit, authority_epoch, source_id, epoch, partition, sequence, expected_offset, request_sha256 };
    if (state === "would_commit" && receipt_commit === null) {
      const projection = object(value.projection);
      const clock = object(projection.clock);
      const { partition_ended, retired_rows } = projection;
      if (Object.keys(projection).length !== 3 || Object.keys(clock).length !== 2 ||
          partition_ended !== (action.op === "end_partition") || typeof clock.complete !== "boolean" ||
          (clock.complete && !partition_ended) || !integer(retired_rows, 0n, 100_000n)) throw new ApiFailure("PROTOCOL_ERROR");
      const watermark = clock.watermark === null ? null : clockTimestamp(clock.watermark);
      return { ...observation, state, receipt_commit, projection: { partition_ended, retired_rows, clock: { watermark, complete: clock.complete } } };
    }
    if (state === "already_committed" && value.projection === undefined &&
        integer(receipt_commit, BigInt(sequence), BigInt(published_commit)) && BigInt(receipt_commit) > BigInt(expected_offset)) {
      return { ...observation, state, receipt_commit };
    }
    throw new ApiFailure("PROTOCOL_ERROR");
  }

  async advanceRollingClock(input: RollingClockAdvance, expected: Cut & Pick<Status, "authority_epoch">, signal?: AbortSignal) {
    if (this.#writeEpoch !== expected.authority_epoch) throw new ApiFailure("WRITE_EPOCH_REQUIRED");
    const request = rollingClockRequest(input);
    const { source_id, sequence } = request;
    const response = await this.#fetch("/source-clocks", signal, JSON.stringify(request));
    const value = cut(await this.#readJson(response, signal, SOURCE_CLOCKS_BYTES), expected);
    const committed = committedCut(value, "source_id", source_id);
    const receipt = object(value.receipt);
    if (value.partition !== undefined || value.sequence !== sequence || receipt.commit !== committed.commit_id ||
        BigInt(committed.commit_id) < BigInt(sequence) || typeof value.replayed_receipt !== "boolean" ||
        (!value.replayed_receipt && BigInt(committed.commit_id) <= BigInt(expected.published_commit))) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return { instance_id: committed.instance_id, run_id: committed.run_id, published_commit: committed.published_commit,
      commit_id: committed.commit_id, replayed_receipt: value.replayed_receipt };
  }

  async checkRollingClock(input: RollingClockAdvance, expected: Cut, report: ReportImpactTarget, signal?: AbortSignal): Promise<RollingClockCheck> {
    const request = rollingClockRequest(input);
    if (!id(report.view_id) || !integer(report.generation, 1n, MAX_U64)) throw new ApiFailure("PROTOCOL_ERROR");
    const { instance_id, run_id, published_commit } = expected;
    const target = { view_id: report.view_id, generation: report.generation };
    const body = JSON.stringify({ expected: { instance_id, run_id, published_commit }, request, report_impact: target });
    const reply = await this.#fetch("/source-clocks/check", signal, body);
    const value = cut(await this.#readJson(reply, signal, SOURCE_CLOCKS_BYTES), expected);
    const { source_id, epoch, sequence, request_sha256, state, receipt_commit } = value;
    if (value.published_commit !== published_commit || source_id !== request.source_id || epoch !== request.epoch ||
        sequence !== request.sequence || !digest(request_sha256)) throw new ApiFailure("PROTOCOL_ERROR");
    // The durable request fingerprint uses lexically ordered JSON keys. Every
    // field of the normalized clock request contains only canonical ASCII.
    const canonical = JSON.stringify({ epoch, sequence, source_id, time: request.time });
    if (request_sha256 !== await fingerprintText(canonical)) throw new ApiFailure("PROTOCOL_ERROR");
    const observation = { instance_id, run_id, published_commit, source_id, epoch, sequence, request_sha256 };
    if (state === "would_commit" && receipt_commit === null) {
      return { ...observation, state, receipt_commit, report_impact: checkedReportImpact(value.report_impact, target) };
    }
    if (state === "already_committed" && value.report_impact === undefined &&
        integer(receipt_commit, BigInt(sequence), BigInt(published_commit))) {
      return { ...observation, state, receipt_commit };
    }
    throw new ApiFailure("PROTOCOL_ERROR");
  }

  async catalog(expected: Cut, signal?: AbortSignal): Promise<Catalog> {
    const value = cut(await this.#request("/catalog", signal), expected);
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
      if (entry.operation === "create_table") {
        checkTableDefinition(definition);
      }
    }
    if (value.tables !== undefined) {
      if (!Array.isArray(value.tables)) throw new ApiFailure("PROTOCOL_ERROR");
      const seen = new Set<string>();
      for (const raw of value.tables) {
        const table = object(raw);
        if (!id(table.table_id) || seen.has(table.table_id) ||
            !integer(table.schema_version, 1n, MAX_U64)) throw new ApiFailure("PROTOCOL_ERROR");
        seen.add(table.table_id);
        checkTableDefinition(table.definition);
      }
    }
    if (value.views !== undefined) {
      if (!Array.isArray(value.views)) throw new ApiFailure("PROTOCOL_ERROR");
      const seen = new Set<string>();
      for (const raw of value.views) {
        const view = object(raw);
        if (!id(view.view_id) || seen.has(view.view_id) || typeof view.name !== "string" ||
            typeof view.sql !== "string" || !integer(view.generation, 1n, MAX_U64)) throw new ApiFailure("PROTOCOL_ERROR");
        if (view.bound_table_ids !== undefined &&
            (!Array.isArray(view.bound_table_ids) || view.bound_table_ids.length < 1 ||
              view.bound_table_ids.length > 2 || !view.bound_table_ids.every(id))) throw new ApiFailure("PROTOCOL_ERROR");
        seen.add(view.view_id);
      }
    }
    return value as unknown as Catalog;
  }

  async relationshipCompleteness(relationship: Relationship, expected: Cut, signal?: AbortSignal): Promise<RelationshipCompleteness> {
    const { fact, dimension } = relationship;
    if (fact.table_id === dimension.table_id ||
        ![fact.table_id, fact.column_id, dimension.table_id, dimension.column_id].every(id)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const value = cut(await this.#request("/relationships/check", signal, JSON.stringify(relationship)), expected);
    const { total_facts, matched_facts, unmatched_facts, key_type, missing_keys } = value;
    if (!integer(total_facts, 0n, 100_000n) || !integer(matched_facts, 0n, BigInt(total_facts)) ||
        !integer(unmatched_facts, 0n, BigInt(total_facts)) ||
        BigInt(matched_facts) + BigInt(unmatched_facts) !== BigInt(total_facts) ||
        !inputType(key_type) ||
        !Array.isArray(missing_keys) || missing_keys.length > 8 || BigInt(missing_keys.length) > BigInt(unmatched_facts) ||
        (missing_keys.length === 0) !== (unmatched_facts === "0") ||
        missing_keys.some((cell) => !cellMatches(cell, key_type, true)) ||
        (key_type === "text" && missing_keys.some((cell) => cell.value !== null && !validText(cell.value))) ||
        new Set(missing_keys.map((cell: Cell) => cell.value)).size !== missing_keys.length) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return value as unknown as RelationshipCompleteness;
  }

  async relationshipFanout(relationship: Relationship, expected: Cut, signal?: AbortSignal): Promise<RelationshipFanout> {
    const { fact, dimension } = relationship;
    if (fact.table_id === dimension.table_id ||
        ![fact.table_id, fact.column_id, dimension.table_id, dimension.column_id].every(id)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const response = await this.#fetch("/relationships/check?fanout=yes", signal, JSON.stringify(relationship));
    const value = cut(await this.#readJson(response, signal, 8_192), expected);
    const { instance_id, run_id, published_commit } = value as Cut;
    const { total_facts, total_dimensions, matched_facts, unmatched_facts, multiply_matched_facts,
      inner_rows, left_rows, excess_copies, key_type, request_id } = value;
    if (!integer(total_facts, 0n, 100_000n) || !integer(total_dimensions, 0n, 100_000n) ||
        !integer(matched_facts, 0n, BigInt(total_facts)) || !integer(unmatched_facts, 0n, BigInt(total_facts)) ||
        !integer(multiply_matched_facts, 0n, BigInt(matched_facts)) || !integer(inner_rows, 0n, 10_000_000_000n) ||
        !integer(left_rows, 0n, 10_000_000_000n) || !integer(excess_copies, 0n, 10_000_000_000n) || !inputType(key_type) ||
        (request_id !== undefined && !integer(request_id, 0n, MAX_U64)) ||
        Object.keys(value).length !== (request_id === undefined ? 12 : 13)) throw new ApiFailure("PROTOCOL_ERROR");
    const facts = BigInt(total_facts), dimensions = BigInt(total_dimensions), matched = BigInt(matched_facts), unmatched = BigInt(unmatched_facts);
    const multiplied = BigInt(multiply_matched_facts), inner = BigInt(inner_rows), extra = BigInt(excess_copies);
    // A singly matched key needs a dimension row separate from all repeated keys.
    const repeatedRows = dimensions - (matched > multiplied ? 1n : 0n);
    // Unequal match counts need two repeated keys. The upper bound puts one fact
    // on a two-row key and every other multiplied fact on the remaining rows.
    const needsTwoRepeatedKeys = multiplied > 0n && extra % multiplied !== 0n;
    const maxExtra = needsTwoRepeatedKeys ? 1n + (multiplied - 1n) * (repeatedRows - 3n) : multiplied * (repeatedRows - 1n);
    if (facts + dimensions > 100_000n || matched + unmatched !== facts || inner !== matched + extra ||
        BigInt(left_rows) !== inner + unmatched || inner > matched * dimensions || extra < multiplied ||
        extra > maxExtra || (key_type === "bool" && needsTwoRepeatedKeys && matched > multiplied)) throw new ApiFailure("PROTOCOL_ERROR");
    return { instance_id, run_id, published_commit, total_facts, total_dimensions, matched_facts, unmatched_facts,
      multiply_matched_facts, inner_rows, left_rows, excess_copies, key_type };
  }

  async inspectTable(table: string, query: TableQuery, expected: Cut, signal?: AbortSignal): Promise<TableInspection> {
    if (!id(table)) throw new ApiFailure("PROTOCOL_ERROR");
    const key = query.kind === "lookup" ? query.key : query.kind === "page" ? query.after : undefined;
    if (key !== undefined && (!key || !validTableKey(key))) throw new ApiFailure("TABLE_KEY_TYPE");
    const { instance_id, run_id, published_commit } = expected;
    const body = JSON.stringify({ expected: { instance_id, run_id, published_commit }, query });
    const response = await this.#fetch(`/tables/${table}/inspect`, signal, body);
    const value = cut(await this.#readJson(response, signal, TABLE_INSPECTION_BYTES), expected);
    return checkedTableInspection(value, table, query, expected);
  }

  async describeTable(table: string, expected: Cut, signal?: AbortSignal): Promise<TableDependencies> {
    if (!id(table)) throw new ApiFailure("PROTOCOL_ERROR");
    const { instance_id, run_id, published_commit } = expected;
    const body = JSON.stringify({
      expected: { instance_id, run_id, published_commit },
      target: { kind: "table", selector: { by: "id", id: table } },
    });
    const reply = await this.#fetch("/catalog/dependencies", signal, body);
    return checkedTableDependencies(await this.#readJson(reply, signal, CATALOG_DEPENDENCIES_BYTES), table, expected);
  }

  async describeView(view: ViewDependencyTarget, expected: Cut, signal?: AbortSignal): Promise<ViewDependencies> {
    if (!id(view.view_id) || !integer(view.generation, 1n, MAX_U64)) throw new ApiFailure("PROTOCOL_ERROR");
    const { instance_id, run_id, published_commit } = expected;
    const body = JSON.stringify({ expected: { instance_id, run_id, published_commit },
      target: { kind: "view", selector: { by: "id", id: view.view_id } } });
    const reply = await this.#fetch("/catalog/dependencies", signal, body);
    return checkedViewDependencies(await this.#readJson(reply, signal, CATALOG_DEPENDENCIES_BYTES), view, expected);
  }

  async inspectSourceKey(source: SourceSummary, key: TableKey, expected: Cut, signal?: AbortSignal): Promise<SourceKeyInspection> {
    if (!id(source.source_id)) throw new ApiFailure("PROTOCOL_ERROR");
    if (source.mode !== "versioned") throw new ApiFailure("SOURCE_REVISIONS_UNAVAILABLE");
    if (!validTableKey(key)) throw new ApiFailure("SOURCE_KEY_TYPE");
    const { instance_id, run_id, published_commit } = expected;
    const body = JSON.stringify({ expected: { instance_id, run_id, published_commit }, key });
    const response = await this.#fetch(`/sources/${source.source_id}/keys/inspect`, signal, body);
    return checkedSourceKey(await this.#readJson(response, signal, SOURCE_KEY_BYTES), source, key, expected);
  }

  async checkSourceBatch(source: string, savedJson: string, expected: Cut, signal?: AbortSignal, report?: ReportImpactTarget): Promise<SourceBatchCheck> {
    if (savedJson.length > 1_048_576) throw new ApiFailure("SOURCE_BATCH_CHECK_LIMIT");
    let input: Record<string, unknown>;
    try {
      input = object(JSON.parse(savedJson));
    } catch {
      throw new ApiFailure("SOURCE_BATCH_CHECK_INPUT");
    }
    const { source_id, epoch, partition, offset, events } = input;
    const schema_version = input.schema_version ?? "1";
    if (!id(source_id) || !integer(epoch, 1n, MAX_U64) || !integer(offset, 1n, MAX_U64) ||
        !integer(schema_version, 1n, MAX_U64) ||
        typeof partition !== "number" || !Number.isSafeInteger(partition) || partition < 0 || partition >= 32 ||
        !Array.isArray(events) || !events.length) throw new ApiFailure("SOURCE_BATCH_CHECK_INPUT");
    if (source_id !== source) throw new ApiFailure("SOURCE_BATCH_CHECK_SCOPE");
    if (report && (!id(report.view_id) || !integer(report.generation, 1n, MAX_U64))) throw new ApiFailure("PROTOCOL_ERROR");
    const selector = report && { view_id: report.view_id, generation: report.generation };
    const { instance_id, run_id, published_commit } = expected;
    // Keep the file's exact JSON so the daemon can reject duplicate fields and validate all typed values.
    const body = `{"expected":${JSON.stringify({ instance_id, run_id, published_commit })},"request":${savedJson}${selector ? `,"report_impact":${JSON.stringify(selector)}` : ""}}`;
    if (events.length > 1_000 || new TextEncoder().encode(body).length > 1_048_576) {
      throw new ApiFailure("SOURCE_BATCH_CHECK_LIMIT");
    }
    const response = await this.#fetch("/source-batches/check", signal, body);
    const result = cut(await this.#readJson(response, signal, 32 * 1024), expected);
    const { state, outcomes, changed_key_count, receipt_commit, request_sha256 } = result;
    if (result.published_commit !== published_commit || result.source_id !== source_id || result.epoch !== epoch ||
        result.partition !== partition || result.offset !== offset || !sourceOutcomes(outcomes) ||
        outcomes.length !== events.length || (request_sha256 !== undefined && !digest(request_sha256)) ||
        !integer(changed_key_count, 0n, BigInt(outcomes.filter((outcome) => outcome === "applied").length)) ||
        (state === "would_apply" ? receipt_commit !== null
          : state !== "already_committed" || !integer(receipt_commit, 1n, BigInt(published_commit)))) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    let report_impact: ReportImpact | undefined;
    if (selector && state === "would_apply") report_impact = checkedReportImpact(result.report_impact, selector);
    else if (result.report_impact !== undefined) throw new ApiFailure("PROTOCOL_ERROR");
    const review = Object.freeze({ instance_id, run_id, published_commit, source_id, epoch, partition, offset, state,
      outcomes: Object.freeze(outcomes), changed_key_count, receipt_commit,
      ...(request_sha256 === undefined ? {} : { request_sha256 }),
      ...(report_impact ? { report_impact: Object.freeze(report_impact) } : {}),
    }) as SourceBatchCheck;
    if (request_sha256 !== undefined && state === "would_apply") {
      this.#checkedSourceRequests.set(review, { body: savedJson, schema_version });
    }
    return review;
  }

  checkedSourceIntent(review: SourceBatchCheck, current: Status): SourceBatchIntent {
    const authority_epoch = sourceBatchAuthority(current);
    const request = this.#checkedSourceRequests.get(review);
    if (!request || !review.request_sha256 ||
        current.lifecycle !== "ready" || current.instance_id !== review.instance_id ||
        current.run_id !== review.run_id || current.published_commit !== review.published_commit ||
        this.#writeEpoch !== authority_epoch) {
      throw new ApiFailure("SOURCE_BATCH_CHECK_CUT_CHANGED");
    }
    const { instance_id, published_commit, source_id, epoch, partition, offset, request_sha256 } = review;
    return { instance_id, published_commit, source_id, epoch, partition, offset, request_sha256,
      authority_epoch, event_count: review.outcomes.length, schema_version: request.schema_version };
  }

  async submitCheckedSourceBatch(review: SourceBatchCheck, current: Status, signal?: AbortSignal): Promise<SourceBatchCommit> {
    const prepared = this.checkedSourceIntent(review, current);
    const { body } = this.#checkedSourceRequests.get(review)!;
    const response = await this.#fetch("/source-batches", signal, body);
    const value = cut(await this.#readJson(response, signal, 32 * 1024), current);
    const published_commit = value.published_commit as string;
    const receipt = checkedSourceReceipt(value.receipt, prepared.offset, published_commit);
    if (value.outcome !== "committed" || value.source_id !== prepared.source_id ||
        value.partition !== prepared.partition || value.commit_id !== receipt.commit ||
        typeof value.replayed_receipt !== "boolean" || receipt.outcomes.length !== prepared.event_count ||
        BigInt(receipt.commit) <= BigInt(prepared.published_commit)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return { instance_id: current.instance_id, run_id: current.run_id, published_commit,
      receipt, replayed_receipt: value.replayed_receipt };
  }

  async inspectSourceBatchReceipt(intent: SourceBatchIntent, current: Status, signal?: AbortSignal): Promise<SourceBatchReceiptCheck> {
    if (!id(intent.source_id) || current.instance_id !== intent.instance_id ||
        sourceBatchAuthority(current) !== intent.authority_epoch ||
        BigInt(current.published_commit) < BigInt(intent.published_commit)) {
      throw new ApiFailure("SOURCE_BATCH_WORKSPACE_CHANGED");
    }
    const response = await this.#fetch(`/sources/${intent.source_id}/partitions/${intent.partition}`, signal);
    const value = cut(await this.#readJson(response, signal, 1_048_576), current);
    const published_commit = value.published_commit as string;
    const at = { instance_id: current.instance_id, run_id: current.run_id, published_commit };
    const { high_water, latest_request_sha256, latest_receipt } = value;
    if (value.partition !== intent.partition || !integer(high_water, 0n, BigInt(published_commit)) ||
        typeof value.partition_ended !== "boolean") throw new ApiFailure("PROTOCOL_ERROR");
    if (value.epoch !== intent.epoch) throw new ApiFailure("SOURCE_EPOCH_STALE");
    const latest = high_water === "0" ? null : checkedSourceReceipt(latest_receipt, high_water, published_commit);
    if (latest ? !digest(latest_request_sha256) : latest_request_sha256 !== null || latest_receipt !== null) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    if (high_water === intent.offset) {
      if (latest_request_sha256 !== intent.request_sha256) throw new ApiFailure("SOURCE_OFFSET_CONFLICT");
      if (!latest || latest.outcomes.length !== intent.event_count ||
          BigInt(latest.commit) <= BigInt(intent.published_commit)) throw new ApiFailure("PROTOCOL_ERROR");
      return { ...at, state: "retained", receipt: latest };
    }
    if (BigInt(high_water) > BigInt(intent.offset)) throw new ApiFailure("SOURCE_OFFSET_EXPIRED");
    if (BigInt(high_water) + 1n !== BigInt(intent.offset)) throw new ApiFailure("SOURCE_OFFSET_GAP");
    if (value.partition_ended) throw new ApiFailure("SOURCE_PARTITION_ENDED");
    const schema_version = value.schema_version ?? "1";
    if (!integer(schema_version, 1n, BigInt(published_commit))) throw new ApiFailure("PROTOCOL_ERROR");
    if (schema_version !== intent.schema_version) throw new ApiFailure("SCHEMA_VERSION_STALE");
    return { ...at, state: "not_observed" };
  }

  async previewQuery(sql: string, expected: Cut, signal?: AbortSignal): Promise<QueryPreview> {
    const { instance_id, run_id, published_commit } = expected;
    const body = JSON.stringify({ sql, expected: { instance_id, run_id, published_commit } });
    const response = await this.#fetch("/queries/preview", signal, body);
    const value = cut(await this.#readJson(response, signal, QUERY_PREVIEW_BYTES), expected);
    return checkedQueryPreview(value, expected);
  }

  async gatewayClients(expected: Cut, signal?: AbortSignal): Promise<GatewayClientStatus[]> {
    const value = cut(await this.#request("/clients", signal), expected);
    if (!Array.isArray(value.clients)) throw new ApiFailure("PROTOCOL_ERROR");
    const clients = value.clients.map((raw) => checkedGatewayClient(raw, String(value.published_commit)));
    if (new Set(clients.map((client) => client.slot)).size !== clients.length) throw new ApiFailure("PROTOCOL_ERROR");
    return clients;
  }

  async gatewaySlots(expected: Cut, signal?: AbortSignal): Promise<GatewayClientSlot[]> {
    const value = cut(await this.#request("/client-slots", signal), expected);
    if (!Array.isArray(value.slots) || value.slots.length > 16) throw new ApiFailure("PROTOCOL_ERROR");
    const slots = value.slots.map((raw) => {
      const record = object(raw);
      const client = checkedGatewayClient(record, String(value.published_commit));
      const { active, retirement_operation_id } = record;
      if (typeof active !== "boolean" || (active ? retirement_operation_id !== null : !id(retirement_operation_id)) ||
          (!active && client.latest && client.latest.state !== "acknowledged" && client.latest.state !== "not_accepted_fenced")) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      return { ...client, active, retirement_operation_id: retirement_operation_id as string | null };
    });
    if (new Set(slots.map((slot) => slot.slot)).size !== slots.length) throw new ApiFailure("PROTOCOL_ERROR");
    return slots;
  }

  async gatewayReapplications(expected: Cut, signal?: AbortSignal): Promise<ReviewedReapplication[]> {
    return (await this.gatewayReviewInventory(expected, signal)).reapplications;
  }

  async gatewayReviewInventory(expected: Cut, signal?: AbortSignal): Promise<Cut & { reapplications: ReviewedReapplication[] }> {
    const value = cut(await this.#request("/workspace/reapplications", signal), expected);
    if (!Array.isArray(value.reapplications) || value.reapplications.length > 32) throw new ApiFailure("PROTOCOL_ERROR");
    const reviews = value.reapplications.map((raw) => {
      const { review, submission_id, new_request_sha256, submitted } = object(raw);
      if (!reviewNumber(review) || !id(submission_id) || !digest(new_request_sha256) ||
          typeof submitted !== "boolean") throw new ApiFailure("PROTOCOL_ERROR");
      return { review, submission_id, new_request_sha256, submitted };
    });
    if (new Set(reviews.map((choice) => choice.review)).size !== reviews.length) throw new ApiFailure("PROTOCOL_ERROR");
    return { ...value as Cut, reapplications: reviews };
  }

  async inspectGatewayReapplication(review: ReviewedReapplication, expected: Cut & Pick<Status, "authority_epoch">,
    signal?: AbortSignal): Promise<ReapplicationInspection> {
    if (!reviewNumber(review.review) || !id(review.submission_id) || !digest(review.new_request_sha256) ||
        !id(expected.authority_epoch)) throw new ApiFailure("PROTOCOL_ERROR");
    const value = cut(await this.#request(`/workspace/reapplications/${review.review}`, signal), expected);
    const { published_commit, authority_epoch, run_id, instance_id, state } = value as ReapplicationInspection;
    if (authority_epoch !== expected.authority_epoch || value.review !== review.review ||
        value.submission_id !== review.submission_id || value.new_request_sha256 !== review.new_request_sha256) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const identity = { instance_id, run_id, published_commit, authority_epoch, review: review.review,
      submission_id: review.submission_id, new_request_sha256: review.new_request_sha256 };
    if (state === "not_submitted" && !review.submitted && value.replacement === null && value.delivery === null) {
      return { ...identity, state, replacement: null, delivery: null };
    }
    const replacement = gatewayIdentity(value.replacement);
    if (replacement.sha256 !== review.new_request_sha256 || replacement.submission_id === review.submission_id) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    if (state === "superseded" && value.delivery === null) return { ...identity, state, replacement, delivery: null };
    if (state === "delivery_retained") {
      const delivery = gatewayDelivery(value.delivery, published_commit, replacement);
      if (delivery.state !== "not_found_at_read" && delivery.state !== "not_accepted_fenced") {
        return { ...identity, state, replacement, delivery };
      }
    }
    throw new ApiFailure("PROTOCOL_ERROR");
  }

  async retireGatewayClient(client: GatewayClientStatus, operationId: string, expected: Cut, signal?: AbortSignal): Promise<void> {
    const { slot, generation, high_water: last_sequence } = client;
    if (!gatewaySlot(slot) || !integer(generation, 1n, MAX_U64) || !id(operationId)) throw new ApiFailure("PROTOCOL_ERROR");
    const last_request_sha256 = client.latest?.sha256 ?? null;
    const value = cut(await this.#request(`/clients/${slot}/retire`, signal,
      JSON.stringify({ generation, operation_id: operationId, last_sequence, last_request_sha256 })), expected);
    if (value.state !== "retired" || value.slot !== slot || value.generation !== generation || value.operation_id !== operationId ||
        value.last_sequence !== last_sequence || value.last_request_sha256 !== last_request_sha256) throw new ApiFailure("PROTOCOL_ERROR");
  }

  async activateGatewayClient(slot: string, generation: string, operationId: string, label: string, expected: Cut,
    signal?: AbortSignal): Promise<GatewayClientStatus> {
    if (!gatewaySlot(slot) || !integer(generation, 2n, MAX_U64) || !id(operationId)) throw new ApiFailure("PROTOCOL_ERROR");
    const value = cut(await this.#request(`/clients/${slot}/activate`, signal,
      JSON.stringify({ generation, operation_id: operationId, label })), expected);
    const client = checkedGatewayClient(value, String(value.published_commit));
    if (client.slot !== slot || client.generation !== generation || client.label !== label) throw new ApiFailure("PROTOCOL_ERROR");
    return client;
  }

  async registerGatewayClient(operationId: string, label: string, expected: Cut, signal?: AbortSignal): Promise<GatewayClientStatus> {
    if (!id(operationId)) throw new ApiFailure("PROTOCOL_ERROR");
    const value = cut(await this.#request("/clients", signal, JSON.stringify({ operation_id: operationId, label })), expected);
    return checkedGatewayClient(value, String(value.published_commit));
  }

  async gatewayClient(slot: string, expected: Cut, signal?: AbortSignal): Promise<GatewayClientStatus & Cut> {
    if (!gatewaySlot(slot)) throw new ApiFailure("PROTOCOL_ERROR");
    const value = cut(await this.#request(`/clients/${slot}`, signal), expected);
    const client = checkedGatewayClient(value, String(value.published_commit));
    if (client.slot !== slot) throw new ApiFailure("PROTOCOL_ERROR");
    return { ...value as Cut, ...client };
  }

  async submitGateway(key: GatewayIdentity, expectedCommit: string | null, mutations: Mutation[],
    expected: Cut, signal?: AbortSignal, schemaVersions?: SchemaVersions): Promise<GatewayDelivery> {
    const { slot, body } = gatewaySubmissionBody(key, { expected_commit: expectedCommit, mutations, schema_versions: schemaVersions });
    const value = cut(await this.#request(`/clients/${slot}/submissions`, signal, body), expected);
    const delivery = gatewayDelivery(value, String(value.published_commit), key);
    if (delivery.state === "not_found_at_read") throw new ApiFailure("PROTOCOL_ERROR");
    return delivery;
  }

  async reapplyGateway(review: number, key: GatewayIdentity, expectedCommit: string | null, mutations: Mutation[],
    expected: Cut, signal?: AbortSignal, schemaVersions?: SchemaVersions): Promise<GatewayDelivery> {
    const { slot, body } = gatewaySubmissionBody(key, { expected_commit: expectedCommit, mutations, schema_versions: schemaVersions }, review);
    const value = cut(await this.#request(`/clients/${slot}/reapply`, signal, body), expected);
    const delivery = gatewayDelivery(value, String(value.published_commit), key);
    if (delivery.state === "not_found_at_read") throw new ApiFailure("PROTOCOL_ERROR");
    return delivery;
  }

  async gatewaySubmission(action: "lookup" | "resolve-or-fence" | "acknowledgements", key: GatewayIdentity,
    expected: Cut, signal?: AbortSignal): Promise<GatewayDelivery> {
    const { slot, ...identity } = gatewayIdentity(key);
    const value = cut(await this.#request(`/clients/${slot}/${action}`, signal, JSON.stringify(identity)), expected);
    const delivery = gatewayDelivery(value, String(value.published_commit), key);
    if ((action !== "lookup" && delivery.state === "not_found_at_read") ||
        (action === "acknowledgements" && delivery.state !== "acknowledged" && delivery.state !== "not_accepted_fenced")) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return delivery;
  }

  async snapshot(viewId: string, expected: Cut, signal?: AbortSignal): Promise<Snapshot> {
    if (!id(viewId)) throw new ApiFailure("PROTOCOL_ERROR");
    const value = cut(await this.#request("/views/" + viewId + "/snapshot", signal), expected);
    const cursor = object(value.event_cursor);
    if (
      value.view_id !== viewId ||
      cursor.run_id !== value.run_id ||
      !integer(cursor.sequence, 0n, MAX_U64)
    ) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    materializedResult(value, 10_000);
    return value as unknown as Snapshot;
  }

  async viewSummary(viewId: string, generation: string, expected: Cut,
    { signal, countsOnly = false }: { signal?: AbortSignal; countsOnly?: boolean } = {}): Promise<ViewSummary> {
    if (!id(viewId) || !integer(generation, 1n, MAX_U64)) throw new ApiFailure("PROTOCOL_ERROR");
    const read = async (preview: 0 | 10) => {
      const response = await this.#fetch(`/views/${viewId}/summary/${preview}`, signal);
      const value = cut(await this.#readJson(response, signal, preview ? VIEW_SUMMARY_BYTES : VIEW_SUMMARY_COUNTS_BYTES,
        response.ok ? "RESPONSE_LIMIT" : "PROTOCOL_ERROR"), expected);
      return checkedViewSummary(value, viewId, generation, preview);
    };
    if (countsOnly) return read(0);
    try {
      return await read(10);
    } catch (error) {
      if (!signal?.aborted && error instanceof ApiFailure && error.code === "RESPONSE_LIMIT" &&
          (error.serverStatus === undefined || error.serverStatus === 413)) {
        return read(0);
      }
      throw error;
    }
  }

  async openSnapshot(viewId: string, expected: Cut, pageSize: number, signal?: AbortSignal,
    temporaryForHandle?: string): Promise<SnapshotPage> {
    if (!id(viewId) || !Number.isInteger(pageSize) || pageSize < 1 || pageSize > 1_000) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const result = object(await this.#request(`/views/${viewId}/snapshot-handles`, signal,
      JSON.stringify({ page_size: String(pageSize) })));
    try {
      const page = checkedPage(cut(result, expected), pageSize);
      if (page.view_id !== viewId || page.offset !== "0") throw new ApiFailure("PROTOCOL_ERROR");
      return page;
    } catch (error) {
      // A rejected page can still identify a new lease that the caller never receives.
      if (id(temporaryForHandle) && id(result.handle) && result.handle !== temporaryForHandle &&
          result.instance_id === expected.instance_id && result.run_id === expected.run_id && result.view_id === viewId) {
        await this.releaseSnapshot({ ...expected, handle: result.handle }, AbortSignal.timeout(LEASE_RELEASE_TIMEOUT)).catch(() => {});
      }
      throw error;
    }
  }

  async snapshotPage(previous: SnapshotPage, signal?: AbortSignal): Promise<SnapshotPage> {
    if (!id(previous.handle) || !id(previous.next_cursor)) throw new ApiFailure("PROTOCOL_ERROR");
    const result = cut(await this.#request(`/snapshot-handles/${previous.handle}/pages/${previous.next_cursor}`, signal), previous);
    const page = checkedPage(result, 1_000);
    const offset = BigInt(previous.offset) + BigInt(previous.rows.length);
    if (page.handle !== previous.handle || page.view_id !== previous.view_id ||
        page.published_commit !== previous.published_commit || page.generation !== previous.generation ||
        page.total_rows !== previous.total_rows || page.total_multiplicity !== previous.total_multiplicity ||
        page.offset !== String(offset) || page.next_cursor === previous.next_cursor ||
        page.columns.length !== previous.columns.length || page.columns.some((column, index) => {
          const prior = previous.columns[index];
          return !prior || column.name !== prior.name || column.data_type !== prior.data_type || column.nullable !== prior.nullable;
        })) throw new ApiFailure("PROTOCOL_ERROR");
    return page;
  }

  async snapshotLookup(page: SnapshotPage, key: TableKey, signal?: AbortSignal): Promise<SnapshotLookup> {
    if (!id(page.handle)) throw new ApiFailure("PROTOCOL_ERROR");
    if (!validTableKey(key) || page.columns[0]?.data_type !== key.type) throw new ApiFailure("SNAPSHOT_LOOKUP_KEY");
    const response = await this.#fetch(`/snapshot-handles/${page.handle}/lookup`, signal, JSON.stringify({ key }));
    const value = cut(await this.#readJson(response, signal, SNAPSHOT_LOOKUP_BYTES), page);
    const { handle, view_id, generation, published_commit, total_rows, total_multiplicity, truncated } = value;
    if (Object.keys(value).length !== 11 || handle !== page.handle || view_id !== page.view_id || generation !== page.generation ||
        published_commit !== page.published_commit || total_rows !== page.total_rows || total_multiplicity !== page.total_multiplicity ||
        typeof truncated !== "boolean" || !Array.isArray(value.columns) || !Array.isArray(value.rows) || value.rows.length > 20) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const columns = resultColumns(value.columns);
    if (value.columns.some((column) => Object.keys(object(column)).length !== 3) ||
        columns.length !== page.columns.length || columns.some((column, index) => {
      const prior = page.columns[index];
      return !prior || column.name !== prior.name || column.data_type !== prior.data_type || column.nullable !== prior.nullable;
    })) throw new ApiFailure("PROTOCOL_ERROR");
    const rows = value.rows.map((raw) => {
      const row = checkResultRow(raw, columns);
      if (Object.keys(object(raw)).length !== 2 || row.values.some((cell) => Object.keys(cell).length !== 2)) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
      return row;
    });
    const encoder = new TextEncoder();
    for (const [index, row] of rows.entries()) {
      const previous = rows[index - 1];
      if (row.values[0]?.value !== key.value || row.values[0]?.type !== key.type ||
          row.values.some((cell) => cell.type === "text" && typeof cell.value === "string" && !validText(cell.value)) ||
          (previous && compareTuple(previous.values, row.values, encoder) >= 0)) throw new ApiFailure("PROTOCOL_ERROR");
    }
    checkLookupOverlap(page, key, rows, truncated, encoder);
    return { instance_id: page.instance_id, run_id: page.run_id, published_commit, handle, view_id, generation,
      columns, rows, total_rows, total_multiplicity, truncated };
  }

  async releaseSnapshot(page: Cut & { handle: string }, signal?: AbortSignal): Promise<void> {
    if (!id(page.handle)) throw new ApiFailure("PROTOCOL_ERROR");
    const response = await this.#fetch(`/snapshot-handles/${page.handle}`, signal, undefined, "DELETE");
    const result = cut(await this.#readJson(response, signal), page);
    if (result.handle !== page.handle || result.released !== true) throw new ApiFailure("PROTOCOL_ERROR");
  }

  async snapshotExportStream(page: SnapshotPage, signal?: AbortSignal, confirmPlaintext = false): Promise<ReadableStream<Uint8Array>> {
    if (!id(page.handle)) throw new ApiFailure("PROTOCOL_ERROR");
    const response = await this.#fetch(`/snapshot-handles/${page.handle}/export`, signal, undefined, "GET", confirmPlaintext);
    if (!response.ok) await this.#readJson(response, signal);
    if (!response.body || response.headers.get("Content-Type") !== "application/x-ndjson") {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return response.body;
  }

  async validateSql(sql: string, expected: Cut, signal?: AbortSignal) {
    const value = cut(await this.#request("/queries/validate", signal, JSON.stringify({ sql })), expected);
    const plan = object(value.plan);
    let outputColumns: MaterializedResult["columns"] | undefined;
    if (plan.output_schema !== undefined) {
      if (!Array.isArray(plan.output_schema) || !plan.output_schema.length ||
          plan.output_schema.length > 2_000) throw new ApiFailure("PROTOCOL_ERROR");
      outputColumns = resultColumns(plan.output_schema);
      const names = outputColumns.map((column) => column.name);
      if (new Set(names).size !== names.length || names.some((name) => !name || name.includes("\0") || !validText(name))) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
    }
    let buildPreview: BuildPreview | undefined;
    if (value.build_preview !== undefined) {
      const preview = object(value.build_preview);
      if (!Array.isArray(preview.inputs) || preview.inputs.length < 1 || preview.inputs.length > 2 ||
          !preview.inputs.every((raw) => { const input = object(raw); return id(input.table_id) && integer(input.rows, 0n, MAX_U64); }) ||
          !integer(preview.candidate_rows_upper_bound, 0n, MAX_U64) || !integer(preview.max_work, 0n, MAX_U64) ||
          !integer(preview.max_staged_bytes, 0n, MAX_U64)) throw new ApiFailure("PROTOCOL_ERROR");
      buildPreview = preview as BuildPreview;
    }
    return { ...value as Cut, plan, buildPreview, outputColumns };
  }

  async createTable(input: TableCreation, expected: Cut, signal?: AbortSignal) {
    const value = cut(await this.#request("/catalog/tables", signal, JSON.stringify(input)), expected);
    return committedCut(value, "table_id", input.table_id);
  }

  async checkColumnAddition(input: ColumnMigration, expected: Cut, signal?: AbortSignal): Promise<ColumnMigrationCheck> {
    if (!id(input.operation_id) || !id(input.table_id) || !integer(input.expected_schema_version, 1n, MAX_U64)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const { instance_id, run_id, published_commit } = expected;
    const body = JSON.stringify({ expected: { instance_id, run_id, published_commit }, request: input });
    const reply = await this.#fetch("/catalog/migrations/check", signal, body);
    const value = cut(await this.#readJson(reply, signal, COLUMN_MIGRATION_CHECK_BYTES), expected);
    const { operation_id, table_id, proposed_schema_version, row_count, state,
      receipt_commit, work_units, staged_bytes_estimate } = value;
    if (value.published_commit !== published_commit || !integer(value.request_id, 1n, MAX_U64) ||
        operation_id !== input.operation_id || table_id !== input.table_id ||
        !integer(proposed_schema_version, 1n, MAX_U64) ||
        BigInt(proposed_schema_version) !== BigInt(input.expected_schema_version) + 1n ||
        !integer(row_count, 0n, MAX_U64)) throw new ApiFailure("PROTOCOL_ERROR");
    const views = checkedDependencyViews(value.views, BigInt(published_commit));
    const report = { instance_id, run_id, published_commit, operation_id, table_id, proposed_schema_version, row_count, views };
    if (state === "would_commit" && receipt_commit === null && integer(work_units, 1n, 250_000n) &&
        integer(staged_bytes_estimate, 1n, 16_777_216n)) {
      return { ...report, state, receipt_commit, work_units, staged_bytes_estimate };
    }
    if (state === "already_committed" && integer(receipt_commit, 1n, BigInt(published_commit)) &&
        work_units === null && staged_bytes_estimate === null) {
      return { ...report, state, receipt_commit, work_units, staged_bytes_estimate };
    }
    throw new ApiFailure("PROTOCOL_ERROR");
  }

  async addColumn(input: ColumnMigration, expected: Cut, signal?: AbortSignal) {
    const value = cut(await this.#request("/catalog/migrations", signal, JSON.stringify(input)), expected);
    const committed = committedCut(value, "table_id", input.table_id);
    const receipt = object(value.receipt);
    if (value.operation_id !== input.operation_id || typeof value.replayed_receipt !== "boolean" ||
        receipt.operation_id !== input.operation_id || receipt.table_id !== input.table_id ||
        receipt.commit !== committed.commit_id || !integer(receipt.schema_version, 1n, BigInt(committed.commit_id)) ||
        BigInt(receipt.schema_version) !== BigInt(input.expected_schema_version) + 1n ||
        (!value.replayed_receipt && BigInt(committed.commit_id) <= BigInt(expected.published_commit))) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return { ...committed, replayed_receipt: value.replayed_receipt, receipt: {
      operation_id: input.operation_id, table_id: input.table_id, commit: committed.commit_id, schema_version: receipt.schema_version,
    } };
  }

  async registerView(input: ViewRegistration, expected: Cut, signal?: AbortSignal) {
    const value = cut(await this.#request("/catalog/views", signal, JSON.stringify(input)), expected);
    return committedCut(value, "view_id", input.view_id);
  }

  async #viewOperation(path: string, input: ViewOperation, generation: bigint, expected: Cut, signal?: AbortSignal) {
    const value = cut(await this.#request(path, signal, JSON.stringify(input)), expected);
    const committed = committedCut(value, "view_id", input.view_id);
    if (value.operation_id !== input.operation_id || !integer(value.generation, 1n, MAX_U64) ||
        BigInt(value.generation) !== generation || typeof value.replayed_receipt !== "boolean" ||
        (input.expected_commit !== null && BigInt(committed.commit_id) !== BigInt(input.expected_commit) + 1n) ||
        (!value.replayed_receipt && BigInt(committed.commit_id) <= BigInt(expected.published_commit))) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return { ...committed, generation: value.generation };
  }

  buildView(input: ViewBuild, expected: Cut, signal?: AbortSignal) {
    return this.#viewOperation("/catalog/view-builds", input, 1n, expected, signal);
  }

  replaceView(input: ViewReplacement, expected: Cut, signal?: AbortSignal) {
    return this.#viewOperation("/catalog/view-replacements", input, BigInt(input.expected_generation) + 1n, expected, signal);
  }

  async registerProducer(producerId: string, expected: Cut, signal?: AbortSignal) {
    const request = { producer_id: producerId, definition: { label: "RowVane console" } };
    const value = cut(await this.#request("/producers", signal, JSON.stringify(request)), expected);
    return committedCut(value, "producer_id", producerId);
  }

  async producerStatus(producerId: string, expected: Cut, signal?: AbortSignal): Promise<ProducerObservation & Cut> {
    if (!id(producerId)) throw new ApiFailure("PROTOCOL_ERROR");
    const value = cut(await this.#request("/producers/" + producerId + "/status", signal), expected);
    if (value.producer_id !== producerId || !integer(value.high_water_sequence, 0n, MAX_U64)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    if (value.high_water_sequence === "0") {
      if (value.latest_request_sha256 !== null || value.latest_receipt !== null) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
    } else {
      if (!digest(value.latest_request_sha256)) throw new ApiFailure("PROTOCOL_ERROR");
      checkedReceipt(value.latest_receipt, value.published_commit);
    }
    return value as ProducerObservation & Cut;
  }

  async fingerprint(input: Transaction, expected: Cut, signal?: AbortSignal) {
    return this.#fingerprint(JSON.stringify(input), input.producer_id, input.sequence, expected, signal);
  }

  async checkTransaction(input: Transaction, expected: Cut, signal?: AbortSignal, report?: ReportImpactTarget, includeReportRows = false): Promise<TransactionCheck> {
    if (!id(input.producer_id) || !integer(input.sequence, 1n, MAX_U64) ||
        (input.expected_commit !== null && !integer(input.expected_commit, 0n, MAX_U64))) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    if ((includeReportRows && !report) || (report && (!id(report.view_id) || !integer(report.generation, 1n, MAX_U64)))) throw new ApiFailure("PROTOCOL_ERROR");
    const { instance_id, run_id, published_commit } = expected;
    const target = report && { view_id: report.view_id, generation: report.generation };
    const body = JSON.stringify({ expected: { instance_id, run_id, published_commit }, request: input, report_impact: target,
      ...(includeReportRows && { include_report_rows: true }) });
    if (new TextEncoder().encode(body).length > MAX_TRANSACTION_BYTES) throw new ApiFailure("TRANSACTION_CHECK_LIMIT");
    const reply = await this.#fetch("/transactions/check", signal, body);
    const value = cut(await this.#readJson(reply, signal, includeReportRows ? 2 * TRANSACTION_METADATA_BYTES : TRANSACTION_METADATA_BYTES), expected);
    const { producer_id, sequence, request_sha256, state, receipt_commit, operation_count, changed_key_count } = value;
    if (value.published_commit !== published_commit || producer_id !== input.producer_id || sequence !== input.sequence ||
        !digest(request_sha256) || operation_count !== input.mutations.length.toString() ||
        !integer(changed_key_count, 0n, BigInt(operation_count))) throw new ApiFailure("PROTOCOL_ERROR");
    if (state === "would_commit") {
      if (receipt_commit !== null || (input.expected_commit !== null && input.expected_commit !== published_commit)) {
        throw new ApiFailure("PROTOCOL_ERROR");
      }
    } else if (state !== "already_committed" || !integer(receipt_commit, 1n, BigInt(published_commit)) ||
        (input.expected_commit !== null && BigInt(receipt_commit) !== BigInt(input.expected_commit) + 1n)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    let report_impact: ReportImpact | undefined;
    if (target && state === "would_commit") {
      report_impact = checkedReportImpact(value.report_impact, target);
    } else if (value.report_impact !== undefined) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    let report_rows: ReportRowsPreview | undefined;
    if (includeReportRows && report_impact) report_rows = checkedReportRows(value.report_rows, report_impact);
    else if (value.report_rows !== undefined) throw new ApiFailure("PROTOCOL_ERROR");
    return { instance_id, run_id, published_commit, producer_id, sequence, request_sha256, state,
      operation_count, changed_key_count, receipt_commit, ...(report_impact && { report_impact }), ...(report_rows && { report_rows }) };
  }

  async fingerprintRequestFile(savedJson: string, producer: string, sequence: string, expected: Cut, signal?: AbortSignal) {
    if (!id(producer) || !integer(sequence, 1n, MAX_U64)) throw new ApiFailure("PROTOCOL_ERROR");
    if (savedJson.length > MAX_TRANSACTION_BYTES) throw new ApiFailure("REQUEST_FILE_LIMIT");
    let input: Record<string, unknown>;
    try {
      input = object(JSON.parse(savedJson));
    } catch {
      throw new ApiFailure("REQUEST_FILE_INPUT");
    }
    const { mutations, expected_commit = null, schema_versions } = input;
    if (!Array.isArray(mutations) ||
        (expected_commit !== null && !integer(expected_commit, 0n, MAX_U64)) ||
        Object.keys(input).some((field) => !["mutations", "expected_commit", "schema_versions"].includes(field))) {
      throw new ApiFailure("REQUEST_FILE_INPUT");
    }
    // The file is a JSON object with a mutations field. Keep the original fields
    // so the server checks duplicates and parses the exact typed request.
    const fields = savedJson.slice(savedJson.indexOf("{") + 1);
    const body = `{"producer_id":"${producer}","sequence":"${sequence}",${fields}`;
    if (new TextEncoder().encode(body).length > MAX_TRANSACTION_BYTES) throw new ApiFailure("REQUEST_FILE_LIMIT");
    const checked = await this.#fingerprint(body, producer, sequence, expected, signal);
    return { ...checked, request: {
      mutations: mutations as Mutation[], expected_commit,
      ...(schema_versions === undefined ? {} : { schema_versions: schema_versions as SchemaVersions }),
    } };
  }

  async #fingerprint(body: string, producer: string, sequence: string, expected: Cut, signal?: AbortSignal) {
    const reply = await this.#fetch("/transactions/fingerprint", signal, body);
    const value = cut(await this.#readJson(reply, signal, TRANSACTION_METADATA_BYTES), expected);
    if (
      value.request_encoding !== "1" || value.producer_id !== producer ||
      value.sequence !== sequence || !digest(value.request_sha256)
    ) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return { ...value as Cut, request_sha256: value.request_sha256 };
  }

  async submit(input: Transaction, expected: Cut, signal?: AbortSignal) {
    const value = cut(await this.#request("/transactions", signal, JSON.stringify(input)), expected);
    const committed = committedCut(value, "producer_id", input.producer_id);
    const receipt = checkedReceipt(value.receipt, value.published_commit);
    if (value.sequence !== input.sequence || receipt.commit !== committed.commit_id) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return { ...committed, receipt };
  }

  async streamEvents(cursor: TraceCursor, signal?: AbortSignal): Promise<ReadableStream<Uint8Array>> {
    if (!id(cursor.run_id) || !integer(cursor.sequence, 0n, MAX_U64)) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    const response = await this.#fetch("/events?run_id=" + cursor.run_id + "&after=" + cursor.sequence, signal);
    if (!response.ok) await this.#readJson(response, signal);
    if (response.headers.get("Content-Type")?.split(";")[0] !== "application/x-ndjson" || !response.body) {
      throw new ApiFailure("PROTOCOL_ERROR");
    }
    return response.body;
  }
}

export function gatewaySubmissionBody(key: GatewayIdentity, batch: TransactionBatch, review?: number) {
  if (review !== undefined && !reviewNumber(review)) throw new ApiFailure("PROTOCOL_ERROR");
  const { slot, ...identity } = gatewayIdentity(key);
  const submission = { ...identity, expected_commit: batch.expected_commit, mutations: batch.mutations,
    schema_versions: batch.schema_versions };
  const body = JSON.stringify(review === undefined ? submission : { review, submission });
  if (new TextEncoder().encode(body).length > MAX_TRANSACTION_BYTES) throw new ApiFailure("BODY_LIMIT");
  return { slot, body };
}

function reviewNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= 1 && value <= 32;
}
