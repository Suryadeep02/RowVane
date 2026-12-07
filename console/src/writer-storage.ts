import { ApiFailure } from "./client.ts";
import type { Cut } from "./client.ts";
import type { WriterMetadata } from "./write-resolution.ts";

type WriterStorage = Pick<Storage, "getItem" | "setItem">;
type WriterLocks = Pick<LockManager, "request">;

const MAX_U64 = (1n << 64n) - 1n;
const PRODUCER_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

function storageKey(instance: string) {
  return "rowvane.writer.v1:" + instance;
}

function counter(value: unknown): value is string {
  return typeof value === "string" && /^(?:0|[1-9][0-9]{0,19})$/.test(value) && BigInt(value) <= MAX_U64;
}

export function readWriter(storage: WriterStorage, instance: string): WriterMetadata | null {
  let raw: string | null;
  try {
    raw = storage.getItem(storageKey(instance));
  } catch {
    throw new ApiFailure("WRITER_STORAGE_UNAVAILABLE");
  }
  if (raw === null) return null;
  try {
    if (raw.length > 768) throw Error();
    const record = JSON.parse(raw) as WriterMetadata;
    if (
      record.version !== 1 || record.instance_id !== instance ||
      typeof record.producer_id !== "string" || !PRODUCER_ID.test(record.producer_id) ||
      typeof record.registered !== "boolean" ||
      !counter(record.published_commit) || !counter(record.high_water_sequence) ||
      (!record.registered && (record.high_water_sequence !== "0" || record.pending !== null))
    ) {
      throw Error();
    }
    const pending = record.pending;
    if (pending !== null && (
      !counter(pending.sequence) || BigInt(pending.sequence) !== BigInt(record.high_water_sequence) + 1n ||
      typeof pending.request_sha256 !== "string" || !/^[0-9a-f]{64}$/.test(pending.request_sha256) ||
      (pending.definitively_rejected !== undefined && pending.definitively_rejected !== true)
    )) {
      throw Error();
    }
    return record;
  } catch {
    throw new ApiFailure("WRITER_METADATA_INVALID");
  }
}

export function saveWriter(storage: WriterStorage, metadata: WriterMetadata) {
  const pending = metadata.pending;
  const entry: WriterMetadata = {
    version: 1,
    instance_id: metadata.instance_id,
    producer_id: metadata.producer_id,
    registered: metadata.registered,
    published_commit: metadata.published_commit,
    high_water_sequence: metadata.high_water_sequence,
    pending: pending && {
      sequence: pending.sequence,
      request_sha256: pending.request_sha256,
      definitively_rejected: pending.definitively_rejected,
    },
  };
  try {
    storage.setItem(storageKey(entry.instance_id), JSON.stringify(entry));
  } catch {
    throw new ApiFailure("WRITER_STORAGE_UNAVAILABLE");
  }
}

export function findWriter(storage: WriterStorage, locks: WriterLocks, cut: Cut, create: boolean) {
  return locks.request(storageKey(cut.instance_id) + ":setup", { mode: "exclusive" }, () => {
    const current = readWriter(storage, cut.instance_id);
    if (current || !create) return current;
    const metadata: WriterMetadata = {
      version: 1,
      instance_id: cut.instance_id,
      producer_id: crypto.randomUUID(),
      registered: false,
      published_commit: cut.published_commit,
      high_water_sequence: "0",
      pending: null,
    };
    saveWriter(storage, metadata);
    return metadata;
  });
}

export async function claimWriter(
  locks: WriterLocks | undefined,
  metadata: WriterMetadata,
): Promise<(() => Promise<void>) | null> {
  return claimExclusiveWriter(locks, storageKey(metadata.instance_id) + ":" + metadata.producer_id);
}

export async function claimExclusiveWriter(
  locks: WriterLocks | undefined,
  key: string,
): Promise<(() => Promise<void>) | null> {
  if (!locks) return null;
  return new Promise((resolve, reject) => {
    let release!: () => void;
    const held = new Promise<void>((done) => { release = done; });
    const task = locks.request(key, { mode: "exclusive", ifAvailable: true }, async (lock) => {
      if (!lock) {
        resolve(null);
        return;
      }
      resolve(async () => {
        release();
        await task;
      });
      await held;
    });
    void task.catch(reject);
  });
}
