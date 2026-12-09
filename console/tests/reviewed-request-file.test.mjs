import assert from "node:assert/strict";
import test from "node:test";
import { LocalClient } from "../src/client.ts";

const token = "a".repeat(64);
const producer = "d6c60c83-4e27-48a9-aeb0-0932e4ff99d1";
const table = "d6c60c83-4e27-48a9-aeb0-0932e4ff99d2";
const cut = {
  instance_id: "d6c60c83-4e27-48a9-aeb0-0932e4ff99d3",
  run_id: "d6c60c83-4e27-48a9-aeb0-0932e4ff99d4",
  published_commit: "9007199254740993",
};
const sequence = "2";
const sha256 = "c".repeat(64);
const mutations = [
  { op: "insert", table_id: table, row: [
    { type: "int64", value: "9007199254740995" },
    { type: "text", value: "line 1\r\nline 2" },
    { type: "bool", value: null },
  ] },
  { op: "delete", table_id: table, key: { type: "int64", value: "9007199254740995" } },
];
const request = { mutations, expected_commit: cut.published_commit, schema_versions: { [table]: "1" } };
const response = { ...cut, producer_id: producer, sequence, request_encoding: "1", request_sha256: sha256 };

test("the typed fingerprint receives the exact reviewed file fields", async () => {
  const file = JSON.stringify(request, null, 2).replaceAll("\n", "\r\n");
  let checks = 0;
  const client = new LocalClient(token, async (path, init) => {
    checks++;
    assert.equal(path, "/api/v1/transactions/fingerprint");
    assert.equal(init.headers.Authorization, "Bearer " + token);
    assert.ok(init.body.endsWith(file.slice(1)));
    assert.deepEqual(JSON.parse(init.body), { producer_id: producer, sequence, ...request });
    return Response.json(response);
  });
  const checked = await client.fingerprintRequestFile(file, producer, sequence, cut);
  assert.deepEqual(checked.request, request);
  assert.equal(checked.request_sha256, sha256);
  assert.equal(checked.published_commit, cut.published_commit);
  assert.equal(checks, 1);
});

test("file checking leaves duplicate fields for the strict daemon decoder", async () => {
  const file = '{"mutations":[],"mutations":[],"expected_commit":null}';
  let checks = 0;
  const client = new LocalClient(token, async (path, init) => {
    checks++;
    assert.equal(path, "/api/v1/transactions/fingerprint");
    assert.equal(init.body.match(/"mutations":/g).length, 2);
    return Response.json({ error: { code: "INVALID_BODY" } }, { status: 400 });
  });
  await assert.rejects(client.fingerprintRequestFile(file, producer, sequence, cut), { code: "INVALID_BODY" });
  assert.equal(checks, 1);
});

test("the file checker refuses wrong documents and contradictory fingerprints", async () => {
  const refused = new LocalClient(token, async () => assert.fail("unexpected fingerprint request"));
  for (const invalid of ["{", "[]", "{}", '{"mutations":[],"sequence":"1"}', '{"mutations":[],"expected_commit":1}']) {
    await assert.rejects(refused.fingerprintRequestFile(invalid, producer, sequence, cut), { code: "REQUEST_FILE_INPUT" });
  }
  const large = '{"mutations":[]}' + " ".repeat(1_048_500);
  await assert.rejects(refused.fingerprintRequestFile(large, producer, sequence, cut), { code: "REQUEST_FILE_LIMIT" });
  for (const edit of [
    { run_id: table }, { instance_id: table }, { published_commit: "1" },
    { producer_id: table }, { sequence: "3" }, { request_sha256: "wrong" }, { request_encoding: "2" },
  ]) {
    const client = new LocalClient(token, async () => Response.json({ ...response, ...edit }));
    await assert.rejects(client.fingerprintRequestFile(JSON.stringify(request), producer, sequence, cut), { code: "PROTOCOL_ERROR" });
  }
});
