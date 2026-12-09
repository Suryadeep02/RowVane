import { ApiFailure, gatewayIdentity, gatewaySubmissionBody, hasAvailableReview } from "./client.ts";
import type { Cut, GatewayClientStatus, GatewayDelivery, GatewayIdentity, LocalClient, Mutation, ReviewedReapplication, SchemaVersions, Status, Transaction, TransactionBatch } from "./client.ts";
import { claimExclusiveWriter } from "./writer-storage.ts";
import type { Receipt } from "./write-resolution.ts";

type GatewayApi = Pick<LocalClient, "status" | "registerGatewayClient" | "gatewayClient" | "gatewayClients" | "gatewaySlots" |
  "activateGatewayClient" | "fingerprint" | "fingerprintRequestFile" | "submitGateway" | "reapplyGateway" |
  "gatewaySubmission" | "gatewayReviewInventory">;
type Store = Pick<Storage, "getItem" | "setItem" | "removeItem">;
type SlotIdentity = { slot: string; generation: string };
export type GatewayChoice = "new" | { slot: string; generation?: string } | { reuse: SlotIdentity };
export type GatewayFileCheck = Cut & SlotIdentity & {
  authority_epoch?: string;
  producer_id: string;
  sequence: string;
  request_sha256: string;
  operation_count: string;
};
export type GatewayFileScope = { signal: AbortSignal; latest: () => Cut };
type GatewayReceiptFile = GatewayIdentity & {
  format_version: "1";
  instance_id: string;
  authority_epoch: string | null;
  gateway_producer_id: string;
  engine_sequence: string;
  receipt: Receipt;
};

type Metadata = {
  version: 1;
  instance_id: string;
  authority_epoch?: string;
  producer_id: string;
  published_commit: string;
  registration_id: string | null;
  client: SlotIdentity | null;
  high_water: string;
  pending: GatewayIdentity | null;
  recovery_only: boolean;
  activation?: SlotIdentity;
  registration_blocked?: true;
};

const MAX_U64 = (1n << 64n) - 1n;
const UUID = /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/;

function storageKey(instance: string, epoch?: string) {
  return `rowvane.delivery.v1:${instance}${epoch ? ":" + epoch : ""}`;
}

export function hasGatewayHistory(instance: string): boolean {
  try {
    return window.localStorage.getItem(storageKey(instance)) !== null;
  } catch {
    return false;
  }
}

function counter(value: unknown, minimum = 0n): value is string {
  return typeof value === "string" && /^(?:0|[1-9][0-9]{0,19})$/.test(value) && BigInt(value) >= minimum && BigInt(value) <= MAX_U64;
}

function sameCut(left: Cut, right: Cut) {
  return left.instance_id === right.instance_id && left.run_id === right.run_id && left.published_commit === right.published_commit;
}

function readMetadata(storage: Store, instance: string, epoch?: string): Metadata | null {
  let raw: string | null;
  try {
    raw = storage.getItem(storageKey(instance, epoch));
  } catch {
    throw new ApiFailure("WRITER_STORAGE_UNAVAILABLE");
  }
  if (raw === null) return null;
  try {
    const value = JSON.parse(raw);
    const { client, registration_id, producer_id, published_commit, high_water, activation, registration_blocked } = value;
    if (value.version !== 1 || value.instance_id !== instance || value.authority_epoch !== epoch ||
        typeof producer_id !== "string" || !UUID.test(producer_id) ||
        !counter(published_commit) || !counter(high_water) || (client === null) === (registration_id === null) ||
        (registration_id !== null && (typeof registration_id !== "string" || !UUID.test(registration_id))) ||
        (client !== null && (!counter(client?.slot, 1n) || !counter(client?.generation, 1n)))) {
      throw new Error("invalid metadata");
    }
    const pending = value.pending === null ? null : gatewayIdentity(value.pending);
    if ((pending && (!client || pending.slot !== client.slot || pending.generation !== client.generation ||
         BigInt(pending.sequence) !== BigInt(high_water) + 1n)) || (client === null && high_water !== "0")) {
      throw new Error("invalid metadata");
    }
    if (typeof value.recovery_only !== "boolean") throw new Error("invalid metadata");
    if (activation !== undefined && (client !== null || !counter(activation?.slot, 1n) ||
        !counter(activation.generation, 2n) || value.recovery_only)) throw new Error("invalid activation");
    if (registration_blocked !== undefined && (registration_blocked !== true || registration_id === null || activation)) {
      throw new Error("invalid blocked registration");
    }
    return { version: 1, instance_id: instance, producer_id, published_commit, registration_id,
      ...(epoch ? { authority_epoch: epoch } : {}),
      client: client === null ? null : { slot: client.slot, generation: client.generation }, high_water, pending,
      recovery_only: value.recovery_only, ...(activation ? { activation: { slot: activation.slot, generation: activation.generation } } : {}),
      ...(registration_blocked ? { registration_blocked: true } : {}) };
  } catch {
    throw new ApiFailure("WRITER_METADATA_INVALID");
  }
}

function saveMetadata(storage: Store, metadata: Metadata) {
  try {
    storage.setItem(storageKey(metadata.instance_id, metadata.authority_epoch), JSON.stringify(metadata));
  } catch {
    throw new ApiFailure("WRITER_STORAGE_UNAVAILABLE");
  }
}

function pendingDelivery(delivery: GatewayDelivery | null): GatewayIdentity | null {
  if (!delivery || delivery.state === "acknowledged" || delivery.state === "not_accepted_fenced") return null;
  return gatewayIdentity(delivery);
}

function initialMetadata(session: Status, producer_id: string): Metadata {
  return { version: 1, instance_id: session.instance_id, producer_id, published_commit: session.published_commit,
    registration_id: null,
    ...(session.authority_epoch ? { authority_epoch: session.authority_epoch } : {}),
    client: null, high_water: "0", pending: null, recovery_only: false };
}

export class GatewayWriter {
  #checkedFiles = new WeakMap<GatewayFileCheck, TransactionBatch>();
  #client: GatewayApi;
  #session: Status;
  #storage: Store;
  #metadata: Metadata;
  #release: () => Promise<void>;
  #closed = false;
  #current?: AbortController;
  #delivery?: GatewayDelivery;
  #clientStatus?: GatewayClientStatus;
  #verified = false;

  private constructor(client: GatewayApi, session: Status, storage: Store, metadata: Metadata, release: () => Promise<void>) {
    this.#client = client;
    this.#session = session;
    this.#storage = storage;
    this.#metadata = metadata;
    this.#release = release;
  }

  static async open(client: GatewayApi, session: Status, storage: Store, locks: Pick<LockManager, "request"> | undefined,
    choice?: GatewayChoice, signal = new AbortController().signal): Promise<GatewayWriter | null> {
    const gateway = session.delivery_gateway;
    if (!gateway) throw new ApiFailure("GATEWAY_NOT_CONFIGURED");
    if (session.lifecycle === "reconciliation_required") {
      throw new ApiFailure("RESTORE_RECONCILIATION_REQUIRED");
    }
    if (!readMetadata(storage, session.instance_id, session.authority_epoch) && !choice) return null;
    if (!locks) throw new ApiFailure("WRITER_LOCK_UNAVAILABLE");
    const release = await claimExclusiveWriter(locks, storageKey(session.instance_id, session.authority_epoch));
    if (!release) throw new ApiFailure("WRITER_IN_ANOTHER_TAB");
    const releaseOnAbort = () => { void release(); };
    signal.addEventListener("abort", releaseOnAbort, { once: true });
    try {
      signal.throwIfAborted();
      let metadata = readMetadata(storage, session.instance_id, session.authority_epoch);
      if (metadata && metadata.producer_id !== gateway.producer_id) throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
      const selected = typeof choice === "object" && "slot" in choice ? choice : undefined;
      if (metadata?.registration_blocked) {
        if (!choice || choice === "new") throw new ApiFailure("GATEWAY_RECOVERY_REQUIRED");
        metadata = null;
      }
      if (metadata?.registration_id && choice) {
        const target = metadata.activation;
        const matching = target ? typeof choice === "object" && "reuse" in choice && choice.reuse.slot === target.slot &&
          BigInt(choice.reuse.generation) + 1n === BigInt(target.generation) : choice === "new";
        if (!matching) throw new ApiFailure("GATEWAY_RECOVERY_REQUIRED");
      }
      if (typeof choice === "object" && "reuse" in choice && !metadata?.activation) {
        const target = choice.reuse;
        if (metadata?.registration_id || (metadata?.client && (metadata.client.slot !== target.slot ||
            BigInt(metadata.client.generation) > BigInt(target.generation)))) throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
        const slots = await client.gatewaySlots(session, signal);
        const vacant = slots.find((slot) => slot.slot === target.slot && slot.generation === target.generation && !slot.active);
        if (!vacant) throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
        const next = BigInt(vacant.generation) + 1n;
        if (next > MAX_U64) throw new ApiFailure("COUNTER_OVERFLOW");
        signal.throwIfAborted();
        metadata = { ...initialMetadata(session, gateway.producer_id), registration_id: crypto.randomUUID(),
          activation: { slot: vacant.slot, generation: next.toString() } };
        saveMetadata(storage, metadata);
      }
      if (metadata?.client && selected?.generation && (metadata.client.slot !== selected.slot ||
          metadata.client.generation !== selected.generation)) {
        if (metadata.client.slot !== selected.slot || BigInt(selected.generation) <= BigInt(metadata.client.generation)) {
          throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
        }
        metadata = null;
      }
      if (metadata?.recovery_only && selected && metadata.client?.slot === selected.slot) metadata = null;
      if (!metadata) {
        metadata = initialMetadata(session, gateway.producer_id);
        if (selected) {
          const known = await client.gatewayClient(selected.slot, session, signal);
          if (selected.generation && known.generation !== selected.generation) throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
          metadata.client = { slot: known.slot, generation: known.generation };
          metadata.recovery_only = true;
          metadata.pending = pendingDelivery(known.latest);
          metadata.high_water = metadata.pending ? (BigInt(metadata.pending.sequence) - 1n).toString() : known.high_water;
          metadata.published_commit = known.published_commit;
        } else if (choice === "new") {
          const clients = session.capabilities?.includes("client_slots")
            ? await client.gatewaySlots(session, signal) : await client.gatewayClients(session, signal);
          if (clients.length > 0) throw new ApiFailure("GATEWAY_RECOVERY_REQUIRED");
          metadata.registration_id = crypto.randomUUID();
        } else {
          await release();
          return null;
        }
        signal.throwIfAborted();
        saveMetadata(storage, metadata);
      }
      if (metadata.registration_id) {
        const cut = { ...session, published_commit: metadata.published_commit };
        const { activation } = metadata;
        let registered: GatewayClientStatus;
        try {
          registered = activation
            ? await client.activateGatewayClient(activation.slot, activation.generation, metadata.registration_id, "Browser", cut, signal)
            : await client.registerGatewayClient(metadata.registration_id, "Browser", cut, signal);
        } catch (error) {
          signal.throwIfAborted();
          if (!activation && error instanceof ApiFailure && error.serverStatus === 409 &&
              (error.code === "CLIENT_GENERATION_STALE" || error.code === "CLIENT_SLOT_VACANT")) {
            saveMetadata(storage, { ...metadata, registration_blocked: true });
          }
          if (activation && error instanceof ApiFailure && error.serverStatus === 409 &&
              ["CLIENT_GENERATION_STALE", "CLIENT_SLOT_VACANT", "CLIENT_SLOT_OCCUPIED", "GATEWAY_IDEMPOTENCY_CONFLICT"].includes(error.code)) {
            const slots = await client.gatewaySlots(session, signal);
            const current = slots.find((slot) => slot.slot === activation.slot);
            signal.throwIfAborted();
            if (current && BigInt(current.generation) >= BigInt(activation.generation)) {
              saveMetadata(storage, { ...metadata, activation: undefined, registration_id: null, client: activation, recovery_only: true });
            }
          }
          if (error instanceof ApiFailure && error.code === "CLIENT_LIMIT" && error.serverStatus === 503) {
            try {
              storage.removeItem(storageKey(metadata.instance_id, metadata.authority_epoch));
            } catch {
              throw new ApiFailure("WRITER_STORAGE_UNAVAILABLE");
            }
          }
          throw error;
        }
        signal.throwIfAborted();
        if (registered.high_water !== "0") throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
        metadata = { ...metadata, activation: undefined, registration_id: null, client: { slot: registered.slot, generation: registered.generation } };
        saveMetadata(storage, metadata);
      }
      const writer = new GatewayWriter(client, session, storage, metadata, release);
      await writer.#observe(signal);
      return writer;
    } catch (error) {
      await release();
      throw error;
    } finally {
      signal.removeEventListener("abort", releaseOnAbort);
    }
  }

  get pending() { return this.#metadata.pending; }
  get delivery() { return this.#delivery; }
  get client() { return this.#clientStatus; }
  get recoveryOnly() { return this.#metadata.recovery_only; }
  get confirmedSequence() { return this.#metadata.high_water; }
  get nextSequence() {
    const sequence = BigInt(this.confirmedSequence) + 1n;
    return sequence <= MAX_U64 ? sequence.toString() : undefined;
  }
  get ready() {
    return !this.#closed && this.#verified && this.#session.lifecycle === "ready" &&
      this.#session.delivery_gateway?.health === "ready" && !this.pending && !this.recoveryOnly;
  }

  async close() {
    this.#closed = true;
    this.stopWaiting();
    await this.#release();
  }

  stopWaiting() { this.#current?.abort(); }

  reconnect(client: GatewayApi, session: Status) {
    return this.#run((signal) => {
      if (session.lifecycle === "reconciliation_required") {
        this.#verified = false;
        throw new ApiFailure("RESTORE_RECONCILIATION_REQUIRED");
      }
      if (session.instance_id !== this.#metadata.instance_id || session.authority_epoch !== this.#metadata.authority_epoch ||
          session.delivery_gateway?.producer_id !== this.#metadata.producer_id) {
        this.#verified = false;
        throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
      }
      this.#client = client;
      this.#session = session;
      this.#checkedFiles = new WeakMap();
      return this.#observe(signal);
    });
  }

  inspect() { return this.#run((signal) => this.#observe(signal)); }

  authorizeCatalogWrite() {
    return this.#run(async (signal) => {
      const cut = await this.#observe(signal);
      if (!this.ready) throw new ApiFailure("WRITER_NOT_READY");
      this.#save(this.#metadata);
      return cut;
    });
  }

  submit(mutations: Mutation[], expectedCommit: string | null, review?: ReviewedReapplication, schemaVersions?: SchemaVersions) {
    const rows = structuredClone(mutations);
    const guardedVersions = schemaVersions && { ...schemaVersions };
    return this.#run(async (signal) => {
      const { cut, client, sequence } = await this.#readySlot(signal);
      if (expectedCommit !== null && expectedCommit !== cut.published_commit) throw new ApiFailure("STALE_PREVIEW");
      const preview = await this.#client.fingerprint({ producer_id: this.#metadata.producer_id, sequence,
        expected_commit: expectedCommit, mutations: rows,
        ...(guardedVersions ? { schema_versions: guardedVersions } : {}) }, cut, signal);
      if (expectedCommit !== null && preview.published_commit !== expectedCommit) throw new ApiFailure("STALE_PREVIEW");
      if (review && (review.submitted || preview.request_sha256 !== review.new_request_sha256)) {
        throw new ApiFailure("REAPPLICATION_MISMATCH");
      }
      const pending = { ...client, sequence, submission_id: crypto.randomUUID(), sha256: preview.request_sha256 };
      gatewaySubmissionBody(pending, { expected_commit: expectedCommit, mutations: rows, schema_versions: guardedVersions }, review?.review);
      let checked: Cut = preview;
      if (review) {
        const inventory = await this.#client.gatewayReviewInventory(preview, signal);
        if (expectedCommit !== null && inventory.published_commit !== expectedCommit) throw new ApiFailure("STALE_PREVIEW");
        if (!hasAvailableReview(inventory.reapplications, review)) throw new ApiFailure("REAPPLICATION_UNAVAILABLE");
        checked = inventory;
      }
      signal.throwIfAborted();
      await this.#deliver(pending, { expected_commit: expectedCommit, mutations: rows, schema_versions: guardedVersions },
        checked, signal, review?.review);
    });
  }

  checkRequestFile(contents: string, stop?: AbortSignal) {
    return this.#run(async (observation) => {
      const signal = stop ? AbortSignal.any([observation, stop]) : observation;
      signal.throwIfAborted();
      const { cut, client, sequence } = await this.#readySlot(signal);
      const producer_id = this.#metadata.producer_id;
      const raw = await this.#client.fingerprintRequestFile(contents, producer_id, sequence, cut, signal);
      signal.throwIfAborted();
      if (!sameCut(raw, cut) || (raw.request.expected_commit !== null && raw.request.expected_commit !== cut.published_commit)) {
        throw new ApiFailure("STALE_PREVIEW");
      }
      const input: Transaction = { producer_id, sequence, ...raw.request };
      const fingerprint = await this.#client.fingerprint(input, cut, signal);
      signal.throwIfAborted();
      if (!sameCut(fingerprint, cut)) throw new ApiFailure("STALE_PREVIEW");
      if (fingerprint.request_sha256 !== raw.request_sha256) throw new ApiFailure("REQUEST_FILE_MISMATCH");
      const identity = { ...client, sequence, submission_id: crypto.randomUUID(), sha256: raw.request_sha256 };
      gatewaySubmissionBody(identity, raw.request);
      const { instance_id, run_id, published_commit } = cut;
      const { slot, generation } = client;
      const report = Object.freeze({
        instance_id, run_id, published_commit, slot, generation, sequence, producer_id, authority_epoch: this.#metadata.authority_epoch,
        request_sha256: raw.request_sha256, operation_count: raw.request.mutations.length.toString(),
      });
      this.#checkedFiles.set(report, raw.request);
      return report;
    });
  }

  submitCheckedFile(report: GatewayFileCheck, scope?: GatewayFileScope) {
    return this.#run(async (observation) => {
      const signal = scope ? AbortSignal.any([observation, scope.signal]) : observation;
      signal.throwIfAborted();
      const request = this.#checkedFiles.get(report);
      if (!request) throw new ApiFailure("REQUEST_FILE_CHECK_REQUIRED");
      const { cut, client, sequence } = await this.#readySlot(signal);
      const producer_id = this.#metadata.producer_id;
      if (!sameCut(cut, report) || client.slot !== report.slot || client.generation !== report.generation ||
          sequence !== report.sequence || producer_id !== report.producer_id || this.#metadata.authority_epoch !== report.authority_epoch) {
        throw new ApiFailure("STALE_PREVIEW");
      }
      const fingerprint = await this.#client.fingerprint({ producer_id, sequence, ...request }, cut, signal);
      signal.throwIfAborted();
      if (!sameCut(fingerprint, report)) throw new ApiFailure("STALE_PREVIEW");
      if (fingerprint.request_sha256 !== report.request_sha256) throw new ApiFailure("REQUEST_FILE_MISMATCH");
      const latest = scope?.latest();
      if (latest && (latest.instance_id !== report.instance_id || latest.run_id !== report.run_id ||
          BigInt(latest.published_commit) > BigInt(report.published_commit))) throw new ApiFailure("STALE_PREVIEW");
      const pending = { ...client, sequence, submission_id: crypto.randomUUID(), sha256: report.request_sha256 };
      gatewaySubmissionBody(pending, request);
      this.#checkedFiles.delete(report);
      await this.#deliver(pending, request, cut, signal);
    });
  }

  prepareReceiptFile(stop?: AbortSignal): Promise<GatewayReceiptFile> {
    return this.#run(async (observation) => {
      const signal = stop ? AbortSignal.any([observation, stop]) : observation;
      signal.throwIfAborted();
      const cut = await this.#observe(signal);
      signal.throwIfAborted();
      const delivery = this.#delivery;
      if (!delivery?.engine_sequence || delivery.receipt?.outcome !== "committed" ||
          (delivery.state !== "engine_committed" && delivery.state !== "acknowledged")) {
        throw new ApiFailure("GATEWAY_RECEIPT_UNAVAILABLE");
      }
      const { slot, generation, sequence, submission_id, sha256, engine_sequence } = delivery;
      const { commit, operation_count, changed_key_count } = delivery.receipt;
      return {
        format_version: "1", instance_id: cut.instance_id,
        authority_epoch: this.#metadata.authority_epoch ?? null, gateway_producer_id: this.#metadata.producer_id,
        slot, generation, sequence, submission_id, sha256, engine_sequence,
        receipt: { commit, operation_count, changed_key_count },
      };
    });
  }

  async #readySlot(signal: AbortSignal) {
    const cut = await this.#observe(signal);
    signal.throwIfAborted();
    const client = this.#metadata.client;
    if (!this.ready || !client) throw new ApiFailure("WRITER_NOT_READY");
    const sequence = this.nextSequence;
    if (!sequence) throw new ApiFailure("CLIENT_SEQUENCE_EXHAUSTED");
    return { cut, client, sequence };
  }

  async #deliver(pending: GatewayIdentity, request: TransactionBatch, cut: Cut, signal: AbortSignal, review?: number) {
    this.#save({ ...this.#metadata, pending, published_commit: cut.published_commit });
    this.#delivery = undefined;
    const { expected_commit, mutations, schema_versions } = request;
    const result = review === undefined
      ? await this.#client.submitGateway(pending, expected_commit, mutations, cut, signal, schema_versions)
      : await this.#client.reapplyGateway(review, pending, expected_commit, mutations, cut, signal, schema_versions);
    signal.throwIfAborted();
    this.#apply(result);
  }

  resolveOrFence() { return this.#resolve("resolve-or-fence"); }

  acknowledge() { return this.#resolve("acknowledgements"); }

  #resolve(action: "resolve-or-fence" | "acknowledgements") {
    return this.#run(async (signal) => {
      if (!this.pending) throw new ApiFailure("WRITER_NOT_READY");
      this.#requireSaved();
      const result = await this.#client.gatewaySubmission(action, this.pending, this.#cut(), signal);
      signal.throwIfAborted();
      this.#apply(result);
    });
  }

  #cut(): Cut {
    return { instance_id: this.#session.instance_id, run_id: this.#session.run_id, published_commit: this.#metadata.published_commit };
  }

  async #observe(signal: AbortSignal): Promise<Cut> {
    this.#verified = false;
    this.#requireSaved();
    const client = this.#metadata.client;
    if (!client) throw new ApiFailure("WRITER_NOT_READY");
    const status = await this.#client.status(signal);
    if (status.lifecycle === "reconciliation_required") throw new ApiFailure("RESTORE_RECONCILIATION_REQUIRED");
    if (status.instance_id !== this.#session.instance_id || status.run_id !== this.#session.run_id ||
        status.authority_epoch !== this.#metadata.authority_epoch ||
        status.delivery_gateway?.producer_id !== this.#metadata.producer_id ||
        BigInt(status.published_commit) < BigInt(this.#metadata.published_commit)) throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
    const current = await this.#client.gatewayClient(client.slot, status, signal);
    if (current.generation !== client.generation) throw new ApiFailure("CLIENT_GENERATION_STALE");
    if ((current.high_water !== this.confirmedSequence && current.high_water !== this.pending?.sequence) ||
        (!this.pending && pendingDelivery(current.latest))) {
      throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
    }
    signal.throwIfAborted();
    this.#requireSaved();
    this.#session = status;
    this.#clientStatus = current;
    if (current.published_commit !== this.#metadata.published_commit) {
      this.#save({ ...this.#metadata, published_commit: current.published_commit });
    }
    if (this.pending) {
      const result = await this.#client.gatewaySubmission("lookup", this.pending, current, signal);
      signal.throwIfAborted();
      this.#requireSaved();
      this.#apply(result);
    } else {
      this.#delivery = current.latest ?? undefined;
    }
    this.#verified = true;
    return current;
  }

  #apply(delivery: GatewayDelivery) {
    this.#delivery = delivery;
    const committed = delivery.receipt?.outcome === "committed" ? delivery.receipt.commit : undefined;
    const published_commit = committed && BigInt(committed) > BigInt(this.#metadata.published_commit)
      ? committed : this.#metadata.published_commit;
    if (delivery.state === "acknowledged" || delivery.state === "not_accepted_fenced") {
      this.#save({ ...this.#metadata, high_water: delivery.sequence, pending: null, published_commit });
    } else if (published_commit !== this.#metadata.published_commit) {
      this.#save({ ...this.#metadata, published_commit });
    }
  }

  #save(metadata: Metadata) {
    try {
      this.#requireSaved();
      saveMetadata(this.#storage, metadata);
      this.#metadata = metadata;
    } catch (error) {
      this.#verified = false;
      throw error;
    }
  }

  #requireSaved() {
    if (JSON.stringify(readMetadata(this.#storage, this.#metadata.instance_id, this.#metadata.authority_epoch)) !== JSON.stringify(this.#metadata)) {
      this.#verified = false;
      throw new ApiFailure("WRITER_METADATA_INVALID");
    }
  }

  async #run<T>(work: (signal: AbortSignal) => Promise<T>): Promise<T> {
    if (this.#closed || this.#current) throw new ApiFailure("WRITER_BUSY");
    const controller = new AbortController();
    this.#current = controller;
    try {
      return await work(controller.signal);
    } finally {
      this.#current = undefined;
    }
  }
}
