import { validDigest } from "./client.ts";
import type { Cut } from "./client.ts";
import { matchesFileDigest } from "./csv-import-review.ts";
import type { CsvReview } from "./csv-import-review.ts";

const MAX_CHECK_BYTES = 8 * 1024;
const MAX_PLAN_BYTES = 256 * 1024;
const MAX_COMMIT = (1n << 64n) - 1n;
const FORMAT = "rowvane-csv-import-check-v1";
type LocalFile = Pick<Blob, "size" | "arrayBuffer">;
type ReviewScope = Pick<CsvReview, "table_id" | "source_id" | "file_sha256" | "plan_sha256" |
  "total_rows" | "transactions" | "largest_transaction_rows">;

export type CsvImportCheck = {
  kind: typeof FORMAT;
  table_id: string;
  file_sha256: string;
  plan_sha256: string;
  retained_receipt: { offset: string; commit: string } | null;
  progress: Cut & {
    source_id: string;
    partition: 0;
    state: "not_registered" | "pending" | "committed_pending" | "synchronized" | "complete";
    partition_ended: boolean;
    confirmed_offset: string;
    pending_offset: string | null;
    source_offset: string | null;
    planned_offset: string;
    remaining_transactions: number;
    remaining_records: number;
  };
};

function invalid(): Error {
  return new Error("Choose a valid CSV import check for this review and the current workspace session.");
}

function document(value: unknown, fields: readonly string[]): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value) || Object.keys(value).length !== fields.length ||
      !fields.every((field) => Object.hasOwn(value, field))) throw invalid();
  return value as Record<string, unknown>;
}

function isCommit(value: unknown): value is string {
  return typeof value === "string" && /^(?:0|[1-9][0-9]{0,19})$/.exec(value)?.[0] === value && BigInt(value) <= MAX_COMMIT;
}

function offset(value: unknown, maximum: number): number {
  if (!isCommit(value) || Number(value) > maximum) throw invalid();
  return Number(value);
}

export async function readCsvImportCheck(file: LocalFile, review: ReviewScope, scope: Cut): Promise<CsvImportCheck> {
  if (!file.size || file.size > MAX_CHECK_BYTES) throw invalid();
  const bytes = await file.arrayBuffer();
  if (bytes.byteLength !== file.size) throw invalid();
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch {
    throw invalid();
  }
  const artifact = document(parsed, ["kind", "table_id", "file_sha256", "plan_sha256", "retained_receipt", "progress"]);
  if (artifact.kind !== FORMAT || artifact.table_id !== review.table_id || artifact.file_sha256 !== review.file_sha256 ||
      !validDigest(artifact.plan_sha256) || artifact.plan_sha256 !== review.plan_sha256) throw invalid();
  const { plan_sha256 } = artifact;
  const progress = document(artifact.progress, [
    "instance_id", "run_id", "published_commit", "source_id", "partition", "state", "partition_ended",
    "confirmed_offset", "pending_offset", "source_offset", "planned_offset", "remaining_transactions", "remaining_records",
  ]);
  const { published_commit, partition_ended, remaining_transactions, remaining_records } = progress;
  if (progress.instance_id !== scope.instance_id || progress.run_id !== scope.run_id || !isCommit(published_commit) ||
      progress.source_id !== review.source_id || progress.partition !== 0 || typeof partition_ended !== "boolean" ||
      progress.planned_offset !== review.transactions || typeof remaining_records !== "number" ||
      !Number.isInteger(remaining_records) || typeof remaining_transactions !== "number") throw invalid();
  if (BigInt(published_commit) > BigInt(scope.published_commit)) {
    throw new Error("This CSV import check is newer than the current workspace view. Refresh Workspace, then open the check again.");
  }
  const planned = Number(review.transactions);
  const confirmed = offset(progress.confirmed_offset, planned);
  const pending = progress.pending_offset === null ? null : offset(progress.pending_offset, planned);
  const source = progress.source_offset === null ? null : offset(progress.source_offset, planned);
  const effective = source ?? 0;
  if ((pending !== null && pending !== confirmed + 1) ||
      (source === null ? confirmed !== 0 || pending !== null : source !== confirmed && source !== pending) ||
      remaining_transactions !== planned - effective || (partition_ended && (source === null || remaining_transactions !== 0))) {
    throw invalid();
  }
  const largest = Number(review.largest_transaction_rows);
  const appliedRows = Number(review.total_rows) - remaining_records;
  if (remaining_records < remaining_transactions || remaining_records > remaining_transactions * largest ||
      appliedRows < effective || appliedRows > effective * largest) throw invalid();
  const state = source === null ? "not_registered" : pending !== null ? (source === pending ? "committed_pending" : "pending")
    : remaining_transactions ? "synchronized" : "complete";
  if (progress.state !== state) throw invalid();
  let retained_receipt: CsvImportCheck["retained_receipt"] = null;
  if (effective > 0) {
    const { offset, commit } = document(artifact.retained_receipt, ["offset", "commit"]);
    if (offset !== String(effective) || !isCommit(commit) || commit === "0" || BigInt(commit) > BigInt(published_commit)) throw invalid();
    retained_receipt = { offset, commit };
  } else if (artifact.retained_receipt !== null) {
    throw invalid();
  }
  return {
    kind: FORMAT, table_id: review.table_id, file_sha256: review.file_sha256, plan_sha256, retained_receipt,
    progress: {
      ...scope, published_commit, source_id: review.source_id, partition: 0, state, partition_ended,
      confirmed_offset: String(confirmed), pending_offset: pending === null ? null : String(pending),
      source_offset: source === null ? null : String(source), planned_offset: review.transactions,
      remaining_transactions, remaining_records,
    },
  };
}

export async function matchesCheckedPlan(check: Pick<CsvImportCheck, "plan_sha256">, file: LocalFile): Promise<boolean> {
  return file.size > 0 && file.size <= MAX_PLAN_BYTES && matchesFileDigest(file, check.plan_sha256);
}
