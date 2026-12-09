import { ApiFailure, checkedSourceBatchIntent } from "./client.ts";
import type { Cut, SourceBatchIntent } from "./client.ts";
import type { SourceWriteAccess } from "./source-watermark.tsx";

export type SourceBatchSession = {
  pending: SourceBatchIntent | null;
  active: boolean;
  claim: () => (() => void) | null;
  remember: (attempt: SourceBatchIntent, retain: boolean) => void;
};

export type SourceBatchDelivery = {
  access?: SourceWriteAccess;
  session: SourceBatchSession;
  onChanged: (cut?: Cut) => void;
};

type TrackingStorage = Pick<Storage, "getItem" | "setItem" | "removeItem">;

function key(instance: string) {
  return "rowvane.source-batch.v1:" + instance;
}

export function tabSourceBatchStorage(): TrackingStorage | undefined {
  try {
    return window.sessionStorage;
  } catch {
    return undefined;
  }
}

export function readSourceBatchTracking(storage: TrackingStorage | undefined, instance: string): SourceBatchIntent | null {
  if (!storage) return null;
  let raw: string | null;
  try {
    raw = storage.getItem(key(instance));
  } catch {
    throw new ApiFailure("SOURCE_BATCH_TRACKING_UNAVAILABLE");
  }
  if (raw === null) return null;
  try {
    if (raw.length > 1_024) throw new Error();
    return checkedSourceBatchIntent(JSON.parse(raw), instance);
  } catch {
    throw new ApiFailure("SOURCE_BATCH_TRACKING_INVALID");
  }
}

export function saveSourceBatchTracking(storage: TrackingStorage | undefined, attempt: SourceBatchIntent) {
  if (!storage) throw new ApiFailure("SOURCE_BATCH_TRACKING_UNAVAILABLE");
  const record = JSON.stringify(checkedSourceBatchIntent(attempt, attempt.instance_id));
  const previous = readSourceBatchTracking(storage, attempt.instance_id);
  if (previous && JSON.stringify(previous) !== record) {
    throw new ApiFailure("SOURCE_BATCH_TRACKING_CONFLICT");
  }
  try {
    storage.setItem(key(attempt.instance_id), record);
  } catch {
    throw new ApiFailure("SOURCE_BATCH_TRACKING_UNAVAILABLE");
  }
}

export function clearSourceBatchTracking(storage: TrackingStorage | undefined, attempt: SourceBatchIntent) {
  if (!storage) return;
  try {
    const previous = readSourceBatchTracking(storage, attempt.instance_id);
    if (previous && JSON.stringify(previous) === JSON.stringify(checkedSourceBatchIntent(attempt, attempt.instance_id))) {
      storage.removeItem(key(attempt.instance_id));
    }
  } catch {
    // Retaining metadata after a verified receipt permits another read-only check after reload.
  }
}
