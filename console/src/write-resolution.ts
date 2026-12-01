export type Receipt = {
  commit: string;
  operation_count: string;
  changed_key_count: string;
};

export type ProducerObservation = {
  instance_id: string;
  producer_id: string;
  published_commit: string;
  high_water_sequence: string;
  latest_request_sha256: string | null;
  latest_receipt: Receipt | null;
};

export type WriterMetadata = {
  version: 1;
  instance_id: string;
  producer_id: string;
  registered: boolean;
  published_commit: string;
  high_water_sequence: string;
  pending: { sequence: string; request_sha256: string; definitively_rejected?: true } | null;
};

type Resolution =
  | { state: "ready"; metadata: WriterMetadata }
  | { state: "committed"; metadata: WriterMetadata; receipt: Receipt }
  | {
      state:
        | "producer_changed"
        | "history_regressed"
        | "pending_unconfirmed"
        | "receipt_unavailable"
        | "digest_conflict";
    };

export function reconcileProducer(metadata: WriterMetadata, observed: ProducerObservation): Resolution {
  if (observed.instance_id !== metadata.instance_id || observed.producer_id !== metadata.producer_id) {
    return { state: "producer_changed" };
  }
  const published = BigInt(observed.published_commit);
  const retained = BigInt(metadata.published_commit);
  const highWater = BigInt(observed.high_water_sequence);
  if (published < retained || highWater < BigInt(metadata.high_water_sequence)) {
    return { state: "history_regressed" };
  }

  const pending = metadata.pending;
  if (!pending) {
    if (observed.high_water_sequence !== metadata.high_water_sequence) return { state: "producer_changed" };
    return { state: "ready", metadata: { ...metadata, published_commit: observed.published_commit } };
  }

  const awaited = BigInt(pending.sequence);
  if (highWater < awaited) {
    return pending.definitively_rejected
      ? { state: "ready", metadata: { ...metadata, published_commit: observed.published_commit, pending: null } }
      : { state: "pending_unconfirmed" };
  }
  if (highWater > awaited) return { state: "receipt_unavailable" };
  if (observed.latest_request_sha256 !== pending.request_sha256) return { state: "digest_conflict" };

  const receipt = observed.latest_receipt;
  if (!receipt || BigInt(receipt.commit) <= retained || BigInt(receipt.commit) > published) {
    return { state: "receipt_unavailable" };
  }
  return {
    state: "committed",
    metadata: {
      ...metadata,
      published_commit: observed.published_commit,
      high_water_sequence: observed.high_water_sequence,
      pending: null,
    },
    receipt,
  };
}
