import assert from "node:assert/strict";
import test from "node:test";
import { MAX_TRANSACTION_BYTES } from "../src/client.ts";
import { readTransactionFile } from "../src/transaction-file.ts";

test("transaction files preserve UTF-8 and reject unpaired or truncated bytes", async () => {
  const signal = new AbortController().signal;
  const contents = '{"mutations":[{"value":"é 東京 📦"}]}';
  assert.equal(await readTransactionFile(new File([contents], "batch.json"), signal), contents);
  for (const invalid of [new Uint8Array([0xc3]), new Uint8Array([0xed, 0xa0, 0x80])]) {
    await assert.rejects(readTransactionFile(new File([invalid], "batch.json"), signal), { code: "REQUEST_FILE_INPUT" });
  }
});

test("transaction file loading refuses advertised and actual byte counts above the request bound", async () => {
  const signal = new AbortController().signal;
  const advertised = {
    size: MAX_TRANSACTION_BYTES + 1,
    arrayBuffer: () => assert.fail("An oversized file must not be read"),
  };
  await assert.rejects(readTransactionFile(advertised, signal), { code: "REQUEST_FILE_LIMIT" });

  const actual = {
    size: 1,
    arrayBuffer: async () => new Uint8Array(MAX_TRANSACTION_BYTES + 1).buffer,
  };
  await assert.rejects(readTransactionFile(actual, signal), { code: "REQUEST_FILE_LIMIT" });
  const maximum = new File(["x".repeat(MAX_TRANSACTION_BYTES)], "limit.json");
  assert.equal((await readTransactionFile(maximum, signal)).length, MAX_TRANSACTION_BYTES);
});

test("retiring a check cancels file loading before use, even if the file read finishes", async () => {
  const controller = new AbortController();
  const read = readTransactionFile({
    size: 2,
    arrayBuffer: async () => {
      controller.abort();
      return new TextEncoder().encode("{}").buffer;
    },
  }, controller.signal);
  await assert.rejects(read, { name: "AbortError" });

  await assert.rejects(readTransactionFile({
    size: 2,
    arrayBuffer: () => assert.fail("A retired check must not open the file"),
  }, controller.signal), { name: "AbortError" });
});
