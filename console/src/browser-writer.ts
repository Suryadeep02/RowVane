import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, Mutation, SchemaVersions, Transaction } from "./client.ts";
import { reconcileProducer } from "./write-resolution.ts";
import type { Receipt, WriterMetadata } from "./write-resolution.ts";
import { claimWriter, findWriter, readWriter, saveWriter } from "./writer-storage.ts";

type WriterApi = Pick<LocalClient, "status" | "producerStatus" | "registerProducer" | "fingerprint" | "submit">;
type WriterStorage = Pick<Storage, "getItem" | "setItem">;
type WriterState = ReturnType<typeof reconcileProducer>["state"] |
  "registration_required" | "engine_unavailable" | "storage_unavailable";

export class BrowserWriter {
  #client: WriterApi;
  #session: Cut;
  #storage: WriterStorage;
  #metadata: WriterMetadata;
  #release: () => Promise<void>;
  #retained?: Transaction;
  #observation?: AbortController;
  #closed = false;
  #state: WriterState = "registration_required";
  #receipt?: Receipt;

  private constructor(
    client: WriterApi, session: Cut, storage: WriterStorage, metadata: WriterMetadata,
    release: () => Promise<void>,
  ) {
    this.#client = client;
    this.#session = session;
    this.#storage = storage;
    this.#metadata = metadata;
    this.#release = release;
  }

  static async open(
    client: WriterApi, session: Cut, storage: WriterStorage,
    locks: Pick<LockManager, "request"> | undefined, create: boolean,
  ): Promise<BrowserWriter | null> {
    if (!locks) throw new ApiFailure("WRITER_LOCK_UNAVAILABLE");
    const candidate = await findWriter(storage, locks, session, create);
    if (!candidate) return null;
    const release = await claimWriter(locks, candidate);
    if (!release) throw new ApiFailure("WRITER_IN_ANOTHER_TAB");
    try {
      const metadata = readWriter(storage, session.instance_id);
      if (!metadata || metadata.producer_id !== candidate.producer_id) {
        throw new ApiFailure("WRITER_METADATA_INVALID");
      }
      const writer = new BrowserWriter(client, session, storage, metadata, release);
      await writer.#run((signal) => writer.#observe(signal, create));
      return writer;
    } catch (error) {
      await release();
      throw error;
    }
  }

  get metadata() { return this.#metadata; }
  get state() { return this.#state; }
  get receipt() { return this.#receipt; }
  get canRetry() {
    return this.#state === "pending_unconfirmed" && this.#retained !== undefined &&
      !this.#metadata.pending?.definitively_rejected;
  }

  async close() {
    this.#closed = true;
    this.stopWaiting();
    this.#retained = undefined;
    await this.#release();
  }

  stopWaiting() {
    this.#observation?.abort();
  }

  inspect() {
    return this.#run((signal) => this.#observe(signal));
  }

  authorizeCatalogWrite() {
    return this.#run(async (signal) => {
      const cut = await this.#observe(signal);
      if (this.#state !== "ready" && this.#state !== "committed") throw new ApiFailure("WRITER_NOT_READY");
      return cut;
    });
  }

  reconnect(client: WriterApi, session: Cut) {
    return this.#run((signal) => {
      if (session.instance_id !== this.#session.instance_id) {
        this.#state = "producer_changed";
        throw new ApiFailure("WRITER_SESSION_CHANGED");
      }
      this.#client = client;
      this.#session = session;
      this.#state = "engine_unavailable";
      return this.#observe(signal);
    });
  }

  submit(mutations: Mutation[], expectedCommit: string | null, schemaVersions?: SchemaVersions) {
    const operations = structuredClone(mutations);
    const guardedVersions = schemaVersions && { ...schemaVersions };
    return this.#run(async (signal) => {
      const current = await this.#observe(signal);
      if (this.#state !== "ready" && this.#state !== "committed") {
        throw new ApiFailure("WRITER_NOT_READY");
      }
      if (expectedCommit !== null && expectedCommit !== current.published_commit) {
        throw new ApiFailure("STALE_PREVIEW");
      }
      const sequence = BigInt(this.#metadata.high_water_sequence) + 1n;
      if (sequence >= (1n << 64n)) throw new ApiFailure("PRODUCER_SEQUENCE_EXHAUSTED");
      const input: Transaction = {
        producer_id: this.#metadata.producer_id, sequence: sequence.toString(),
        expected_commit: expectedCommit, mutations: operations,
        ...(guardedVersions ? { schema_versions: guardedVersions } : {}),
      };
      const preview = await this.#client.fingerprint(input, current, signal);
      signal.throwIfAborted();
      if (expectedCommit !== null && expectedCommit !== preview.published_commit) {
        throw new ApiFailure("STALE_PREVIEW");
      }
      this.#record({
        ...this.#metadata,
        published_commit: preview.published_commit,
        pending: { sequence: input.sequence, request_sha256: preview.request_sha256 },
      });
      this.#state = "pending_unconfirmed";
      this.#retained = input;
      await this.#send(input, preview, true, signal);
    });
  }

  retry() {
    return this.#run(async (signal) => {
      const retained = this.#retained;
      const current = await this.#observe(signal);
      if (this.#state === "committed") return;
      if (this.#state !== "pending_unconfirmed" || !retained) {
        throw new ApiFailure("PENDING_PAYLOAD_UNAVAILABLE");
      }
      this.#record(this.#metadata);
      await this.#send(retained, current, false, signal);
    });
  }

  async #run<T>(action: (signal: AbortSignal) => Promise<T>): Promise<T> {
    if (this.#closed || this.#observation) throw new ApiFailure("WRITER_BUSY");
    const observation = new AbortController();
    this.#observation = observation;
    try {
      return await action(observation.signal);
    } finally {
      this.#observation = undefined;
    }
  }

  #record(metadata: WriterMetadata) {
    try {
      const stored = readWriter(this.#storage, this.#metadata.instance_id);
      const current = this.#metadata;
      if (!stored || stored.producer_id !== current.producer_id ||
          stored.registered !== current.registered || stored.published_commit !== current.published_commit ||
          stored.high_water_sequence !== current.high_water_sequence ||
          stored.pending?.sequence !== current.pending?.sequence ||
          stored.pending?.request_sha256 !== current.pending?.request_sha256 ||
          (stored.pending?.definitively_rejected && !current.pending?.definitively_rejected)) {
        throw new ApiFailure("WRITER_METADATA_INVALID");
      }
      saveWriter(this.#storage, metadata);
      this.#metadata = metadata;
    } catch (error) {
      this.#state = "storage_unavailable";
      throw error;
    }
  }

  async #observe(signal: AbortSignal, create = false): Promise<Cut> {
    const current = await this.#client.status(signal);
    signal.throwIfAborted();
    if (current.instance_id !== this.#session.instance_id || current.run_id !== this.#session.run_id) {
      throw new ApiFailure("WRITER_SESSION_CHANGED");
    }
    if (BigInt(current.published_commit) < BigInt(this.#metadata.published_commit)) {
      this.#state = "history_regressed";
      return current;
    }
    if (current.lifecycle !== "ready") {
      this.#state = "engine_unavailable";
      return current;
    }
    const producer = this.#metadata.producer_id;
    let observed;
    try {
      observed = await this.#client.producerStatus(producer, current, signal);
    } catch (error) {
      signal.throwIfAborted();
      if (!(error instanceof ApiFailure) || error.code !== "UNKNOWN_PRODUCER") throw error;
      if (this.#metadata.registered) {
        this.#state = "producer_changed";
        return current;
      }
      if (!create) {
        this.#state = "registration_required";
        return current;
      }
      this.#record(this.#metadata);
      await this.#client.registerProducer(producer, current, signal);
      observed = await this.#client.producerStatus(producer, current, signal);
    }
    signal.throwIfAborted();
    const result = reconcileProducer(this.#metadata, observed);
    if (result.state === "ready" || result.state === "committed") {
      this.#record({ ...result.metadata, registered: true });
      if (!result.metadata.pending) this.#retained = undefined;
    }
    if (result.state === "committed") {
      this.#receipt = result.receipt;
    }
    this.#state = result.state;
    return observed;
  }

  async #send(input: Transaction, cut: Cut, firstAttempt: boolean, signal: AbortSignal) {
    try {
      await this.#client.submit(input, cut, signal);
    } catch (error) {
      const pending = this.#metadata.pending;
      if (firstAttempt && pending && !signal.aborted && error instanceof ApiFailure &&
          error.serverStatus !== undefined && error.code !== "OUTCOME_UNKNOWN") {
        this.#metadata = {
          ...this.#metadata, pending: { ...pending, definitively_rejected: true },
        };
        try {
          this.#record(this.#metadata);
          await this.#observe(signal);
          if (this.#state === "committed") return;
        } catch {
          // Defer settlement until a checked producer observation succeeds.
        }
      }
      throw error;
    }
    signal.throwIfAborted();
    await this.#observe(signal);
  }
}
