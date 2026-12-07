import { ApiFailure, gatewayIdentity } from "./client.ts";
import type { Cut, GatewayClientStatus, GatewayDelivery, GatewayIdentity, LocalClient, Mutation, Status } from "./client.ts";
import { claimExclusiveWriter } from "./writer-storage.ts";

type GatewayApi = Pick<LocalClient, "status" | "registerGatewayClient" | "gatewayClient" | "fingerprint" | "submitGateway" | "gatewaySubmission">;
type Store = Pick<Storage, "getItem" | "setItem">;
type Choice = "new" | { slot: string };

type Metadata = {
  version: 1;
  instance_id: string;
  producer_id: string;
  published_commit: string;
  registration_id: string | null;
  client: { slot: string; generation: string } | null;
  high_water: string;
  pending: GatewayIdentity | null;
};

const MAX_U64 = (1n << 64n) - 1n;
const UUID = /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/;

function storageKey(instance: string) {
  return `rowvane.delivery.v1:${instance}`;
}

function counter(value: unknown, minimum = 0n): value is string {
  return typeof value === "string" && /^(?:0|[1-9][0-9]{0,19})$/.test(value) && BigInt(value) >= minimum && BigInt(value) <= MAX_U64;
}

function readMetadata(storage: Store, instance: string): Metadata | null {
  let raw: string | null;
  try {
    raw = storage.getItem(storageKey(instance));
  } catch {
    throw new ApiFailure("WRITER_STORAGE_UNAVAILABLE");
  }
  if (raw === null) return null;
  try {
    const value = JSON.parse(raw);
    const { client, registration_id, producer_id, published_commit, high_water } = value;
    if (value.version !== 1 || value.instance_id !== instance || typeof producer_id !== "string" || !UUID.test(producer_id) ||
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
    return { version: 1, instance_id: instance, producer_id, published_commit, registration_id,
      client: client === null ? null : { slot: client.slot, generation: client.generation }, high_water, pending };
  } catch {
    throw new ApiFailure("WRITER_METADATA_INVALID");
  }
}

function saveMetadata(storage: Store, metadata: Metadata) {
  try {
    storage.setItem(storageKey(metadata.instance_id), JSON.stringify(metadata));
  } catch {
    throw new ApiFailure("WRITER_STORAGE_UNAVAILABLE");
  }
}

function pendingDelivery(delivery: GatewayDelivery | null): GatewayIdentity | null {
  if (!delivery || delivery.state === "acknowledged" || delivery.state === "not_accepted_fenced") return null;
  return gatewayIdentity(delivery);
}

export class GatewayWriter {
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
    choice?: Choice): Promise<GatewayWriter | null> {
    const gateway = session.delivery_gateway;
    if (!gateway) throw new ApiFailure("GATEWAY_NOT_CONFIGURED");
    if (!readMetadata(storage, session.instance_id) && !choice) return null;
    if (!locks) throw new ApiFailure("WRITER_LOCK_UNAVAILABLE");
    const release = await claimExclusiveWriter(locks, storageKey(session.instance_id));
    if (!release) throw new ApiFailure("WRITER_IN_ANOTHER_TAB");
    try {
      let metadata = readMetadata(storage, session.instance_id);
      if (!metadata) {
        metadata = {
          version: 1, instance_id: session.instance_id, producer_id: gateway.producer_id,
          published_commit: session.published_commit, registration_id: null, client: null, high_water: "0", pending: null,
        };
        if (choice && choice !== "new") {
          const known = await client.gatewayClient(choice.slot, session);
          metadata.client = { slot: known.slot, generation: known.generation };
          metadata.pending = pendingDelivery(known.latest);
          metadata.high_water = metadata.pending ? (BigInt(metadata.pending.sequence) - 1n).toString() : known.high_water;
          metadata.published_commit = known.published_commit;
        } else if (choice === "new") {
          metadata.registration_id = crypto.randomUUID();
        } else {
          await release();
          return null;
        }
        saveMetadata(storage, metadata);
      }
      if (metadata.producer_id !== gateway.producer_id) throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
      if (metadata.registration_id) {
        const cut = { ...session, published_commit: metadata.published_commit };
        const registered = await client.registerGatewayClient(metadata.registration_id, "Browser", cut);
        if (registered.high_water !== "0") throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
        metadata = { ...metadata, registration_id: null, client: { slot: registered.slot, generation: registered.generation } };
        saveMetadata(storage, metadata);
      }
      const writer = new GatewayWriter(client, session, storage, metadata, release);
      await writer.inspect();
      return writer;
    } catch (error) {
      await release();
      throw error;
    }
  }

  get pending() { return this.#metadata.pending; }
  get delivery() { return this.#delivery; }
  get client() { return this.#clientStatus; }
  get confirmedSequence() { return this.#metadata.high_water; }
  get nextSequence() {
    const sequence = BigInt(this.confirmedSequence) + 1n;
    return sequence <= MAX_U64 ? sequence.toString() : undefined;
  }
  get ready() {
    return !this.#closed && this.#verified && this.#session.lifecycle === "ready" &&
      this.#session.delivery_gateway?.health === "ready" && !this.pending;
  }

  async close() {
    this.#closed = true;
    this.stopWaiting();
    await this.#release();
  }

  stopWaiting() { this.#current?.abort(); }

  reconnect(client: GatewayApi, session: Status) {
    return this.#run((signal) => {
      if (session.instance_id !== this.#metadata.instance_id || session.delivery_gateway?.producer_id !== this.#metadata.producer_id) {
        this.#verified = false;
        throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
      }
      this.#client = client;
      this.#session = session;
      return this.#observe(signal);
    });
  }

  inspect() { return this.#run((signal) => this.#observe(signal)); }

  authorizeCatalogWrite() {
    return this.#run(async (signal) => {
      const cut = await this.#observe(signal);
      if (!this.ready) throw new ApiFailure("WRITER_NOT_READY");
      return cut;
    });
  }

  submit(mutations: Mutation[], expectedCommit: string | null) {
    const rows = structuredClone(mutations);
    return this.#run(async (signal) => {
      const cut = await this.#observe(signal);
      const client = this.#metadata.client;
      if (!this.ready || !client) throw new ApiFailure("WRITER_NOT_READY");
      const sequence = this.nextSequence;
      if (!sequence) throw new ApiFailure("CLIENT_SEQUENCE_EXHAUSTED");
      if (expectedCommit !== null && expectedCommit !== cut.published_commit) throw new ApiFailure("STALE_PREVIEW");
      const preview = await this.#client.fingerprint({ producer_id: this.#metadata.producer_id, sequence,
        expected_commit: expectedCommit, mutations: rows }, cut, signal);
      if (expectedCommit !== null && preview.published_commit !== expectedCommit) throw new ApiFailure("STALE_PREVIEW");
      const pending = { ...client, sequence, submission_id: crypto.randomUUID(), sha256: preview.request_sha256 };
      signal.throwIfAborted();
      this.#save({ ...this.#metadata, pending, published_commit: preview.published_commit });
      this.#delivery = undefined;
      const result = await this.#client.submitGateway(pending, expectedCommit, rows, preview, signal);
      signal.throwIfAborted();
      this.#apply(result);
    });
  }

  resolveOrFence() { return this.#resolve("resolve-or-fence"); }

  acknowledge() { return this.#resolve("acknowledgements"); }

  #resolve(action: "resolve-or-fence" | "acknowledgements") {
    return this.#run(async (signal) => {
      if (!this.pending) throw new ApiFailure("WRITER_NOT_READY");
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
    const client = this.#metadata.client;
    if (!client) throw new ApiFailure("WRITER_NOT_READY");
    const status = await this.#client.status(signal);
    if (status.instance_id !== this.#session.instance_id || status.run_id !== this.#session.run_id ||
        status.delivery_gateway?.producer_id !== this.#metadata.producer_id ||
        BigInt(status.published_commit) < BigInt(this.#metadata.published_commit)) throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
    const current = await this.#client.gatewayClient(client.slot, status, signal);
    if (current.generation !== client.generation ||
        (current.high_water !== this.confirmedSequence && current.high_water !== this.pending?.sequence)) {
      throw new ApiFailure("GATEWAY_HISTORY_CHANGED");
    }
    signal.throwIfAborted();
    this.#session = status;
    this.#clientStatus = current;
    if (current.published_commit !== this.#metadata.published_commit) {
      this.#save({ ...this.#metadata, published_commit: current.published_commit });
    }
    if (this.pending) {
      const result = await this.#client.gatewaySubmission("lookup", this.pending, current, signal);
      signal.throwIfAborted();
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
    saveMetadata(this.#storage, metadata);
    this.#metadata = metadata;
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
