import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { ApiFailure, LocalClient } from "../src/client.ts";
import { comparePinnedKey, comparePinnedSnapshot } from "../src/snapshot-comparison.ts";
import { createComparisonCsv } from "../src/snapshot-export.ts";

const columns = [{ name: "label", data_type: "text", nullable: true }];
const cut = {
  instance_id: "24460d1e-a893-4c7d-ad9d-f8ef93bf9a74",
  run_id: "30be0679-429d-4008-871f-a04271274c28",
  view_id: "2d6f549d-f544-43bb-85a3-0cafbf928bb8",
  generation: "2",
};
const oldRows = [[null, "1"], ["gone", "1"], ["\ue000", "9007199254740993"], ["\u{10000}", "2"]];
const newRows = [[null, "1"], ["added", "4"], ["\ue000", "9007199254740994"], ["\u{10000}", "1"]];
const row = ([value, multiplicity]) => ({ values: [{ type: "text", value }], multiplicity });
const snapshot = (handle, published_commit, rows) => ({ ...cut, handle, published_commit, columns,
  offset: "0", rows: rows.map(row), next_cursor: null,
  total_rows: String(rows.length), total_multiplicity: String(rows.reduce((sum, entry) => sum + BigInt(entry[1]), 0n)),
});
const pinned = snapshot("30be0679-429d-4008-871f-a04271274c29", "25", oldRows);
const current = snapshot("30be0679-429d-4008-871f-a04271274c30", "28", newRows);
const line = (record) => JSON.stringify(record) + "\n";

const exactKey = { type: "int64", value: "9007199254740993" };
const lookupColumns = [
  { name: "reading", data_type: "int64", nullable: true },
  { name: "note", data_type: "text", nullable: true },
];
function lookupRow(note, multiplicity, key = exactKey) {
  return { values: [key, { type: "text", value: note }], multiplicity };
}
const largePin = { ...pinned, columns: lookupColumns, rows: [lookupRow("first", "1", { type: "int64", value: "1" })],
  total_rows: "10001", total_multiplicity: "9007199254752000", next_cursor: "30be0679-429d-4008-871f-a04271274c2a" };
const largeCurrent = { ...largePin, handle: current.handle, published_commit: current.published_commit };

function lookupReply(page, rows, options = {}) {
  const { offset, next_cursor, ...identity } = page;
  return { ...identity, rows, truncated: false, ...options };
}

function lookupBrowser(before, after, next = largeCurrent, onOpen = () => {}, prior = largePin, key = exactKey) {
  const seen = [];
  const client = new LocalClient("a".repeat(64), async (path, init) => {
    seen.push([init.method, path]);
    if (path === `/api/v1/views/${prior.view_id}/snapshot-handles`) {
      assert.deepEqual(JSON.parse(init.body), { page_size: "1" });
      onOpen();
      return Response.json(next);
    }
    const prefix = "/api/v1/snapshot-handles/";
    if (path === `${prefix}${prior.handle}/lookup` || path === `${prefix}${next.handle}/lookup`) {
      assert.deepEqual(JSON.parse(init.body), { key });
      const reply = path === `${prefix}${prior.handle}/lookup` ? before : after;
      return reply instanceof Response ? reply : Response.json(reply);
    }
    assert.equal(init.method, "DELETE");
    assert.equal(path, `${prefix}${next.handle}`);
    return Response.json({ instance_id: next.instance_id, run_id: next.run_id,
      published_commit: next.published_commit, handle: next.handle, released: true });
  });
  return { client, seen };
}

test("one off-page key compares complete typed bags with exact multiplicities beyond the full comparison limit", async () => {
  const old = [lookupRow(null, "9007199254740993"), lookupRow("gone", "2"), lookupRow("kept", "1")];
  const newer = [lookupRow(null, "9007199254740994"), lookupRow("kept", "1"), lookupRow("new", "4")];
  const { client, seen } = lookupBrowser(lookupReply(largePin, old), lookupReply(largeCurrent, newer));
  const result = await comparePinnedKey(client, largePin, largeCurrent, exactKey);
  assert.equal(result.beforeCommit, "25");
  assert.equal(result.afterCommit, "28");
  assert.equal(result.generation, "2");
  assert.deepEqual(result.key, exactKey);
  assert.deepEqual(result.rows.map(({ values, before, after }) => [values[1].value, before, after]), [
    [null, "9007199254740993", "9007199254740994"], ["gone", "2", "0"], ["new", "0", "4"],
  ]);
  assert.deepEqual(seen, [
    ["POST", `/api/v1/snapshot-handles/${largePin.handle}/lookup`],
    ["POST", `/api/v1/views/${largePin.view_id}/snapshot-handles`],
    ["POST", `/api/v1/snapshot-handles/${largeCurrent.handle}/lookup`],
    ["DELETE", `/api/v1/snapshot-handles/${largeCurrent.handle}`],
  ]);
});

test("one key compares absence on either side and both sides", async () => {
  const row = lookupRow("new", "2");
  for (const [before, after, expected] of [
    [[], [row], [["0", "2"]]], [[row], [], [["2", "0"]]], [[], [], []],
  ]) {
    const { client } = lookupBrowser(lookupReply(largePin, before), lookupReply(largeCurrent, after));
    const result = await comparePinnedKey(client, largePin, largeCurrent, exactKey);
    assert.deepEqual(result.rows.map((change) => [change.before, change.after]), expected);
  }
});

test("a repeated pinned lookup must agree with the complete matches still on screen", async () => {
  const displayed = [lookupRow(null, "9007199254740993")];
  for (const rows of [[], [lookupRow(null, "9007199254740992")], [lookupRow("changed", "9007199254740993")]]) {
    const { client, seen } = lookupBrowser(lookupReply(largePin, rows), lookupReply(largeCurrent, rows));
    await assert.rejects(comparePinnedKey(client, largePin, largeCurrent, exactKey, undefined, displayed),
      { code: "COMPARE_CUT_MISMATCH" });
    assert.deepEqual(seen, [["POST", `/api/v1/snapshot-handles/${largePin.handle}/lookup`]]);
  }
});

test("equal key matches cannot hide conflicting totals or overlapping rows at the same commit", async () => {
  const rows = [lookupRow("same", "1")];
  const old = lookupReply(largePin, rows);
  const same = { ...largeCurrent, published_commit: largePin.published_commit };
  for (const change of [
    { total_rows: "10002" }, { total_multiplicity: "9007199254752001" },
    { rows: [lookupRow("different", "1", { type: "int64", value: "1" })] },
    { rows: [{ ...same.rows[0], multiplicity: "2" }] },
  ]) {
    const next = { ...same, ...change };
    const { client, seen } = lookupBrowser(old, lookupReply(next, rows), next);
    await assert.rejects(comparePinnedKey(client, largePin, largePin, exactKey), { code: "COMPARE_CUT_MISMATCH" });
    assert.deepEqual(seen.at(-1), ["DELETE", `/api/v1/snapshot-handles/${next.handle}`]);
  }
  const second = lookupRow("second", "1", { type: "int64", value: "2" });
  for (const page of [{ ...largePin, rows: [...largePin.rows, second] }, { ...largePin, offset: "1", rows: [second] }]) {
    const { client } = lookupBrowser(old, lookupReply(same, rows), same);
    assert.deepEqual((await comparePinnedKey(client, page, largePin, exactKey, undefined, rows)).rows, []);
  }
});

test("a rejected temporary open releases only an identifiable new handle for the requested session and view", async () => {
  const before = lookupReply(largePin, []);
  for (const [change, release] of [
    [{ published_commit: "27" }, true],
    [{ offset: "1" }, true],
    [{ rows: [] }, true],
    [{ instance_id: cut.view_id }, false],
    [{ run_id: cut.instance_id }, false],
    [{ view_id: cut.run_id }, false],
    [{ handle: largePin.handle, rows: [] }, false],
    [{ handle: "invalid" }, false],
    [{ handle: undefined }, false],
  ]) {
    const next = { ...largeCurrent, ...change };
    const { client, seen } = lookupBrowser(before, undefined, next);
    await assert.rejects(comparePinnedKey(client, largePin, largeCurrent, exactKey), { code: "PROTOCOL_ERROR" });
    assert.deepEqual(seen.filter(([method]) => method === "DELETE"),
      release ? [["DELETE", `/api/v1/snapshot-handles/${largeCurrent.handle}`]] : []);
  }
});

test("one key preserves an exact quoted TEXT value and refuses a different run before opening a lease", async () => {
  const key = { type: "text", value: 'quoted,"value"\r\n' };
  const columns = [{ name: "sku", data_type: "text", nullable: false }, lookupColumns[1]];
  const before = { ...largePin, columns, rows: [lookupRow("first", "1", { type: "text", value: "a" })] };
  const after = { ...largeCurrent, columns, rows: before.rows };
  const older = lookupReply(before, [lookupRow(null, "1", key)]);
  const newer = lookupReply(after, [lookupRow(null, "2", key)]);
  const { client, seen } = lookupBrowser(older, newer, after, undefined, before, key);
  await assert.rejects(comparePinnedKey(client, before, { ...after, run_id: cut.view_id }, key), { code: "COMPARE_INCOMPATIBLE" });
  assert.deepEqual(seen, []);
  const comparison = await comparePinnedKey(client, before, after, key);
  assert.deepEqual(comparison.key, key);
  assert.deepEqual(comparison.rows, [{ values: [key, { type: "text", value: null }], before: "1", after: "2" }]);
});

test("one key refuses truncation, expired pins, incompatible current leases and conflicting same-cut results", async () => {
  const rows = [lookupRow("before", "2")];
  const old = lookupReply(largePin, rows);
  const newer = lookupReply(largeCurrent, [lookupRow("after", "2")]);
  const expired = () => Response.json({ error: { code: "SNAPSHOT_EXPIRED" } }, { status: 410 });
  for (const [before, after, next, code, release] of [
    [lookupReply(largePin, rows, { truncated: true }), newer, largeCurrent, "COMPARE_KEY_LIMIT", false],
    [expired(), newer, largeCurrent, "PINNED_SNAPSHOT_EXPIRED", false],
    [old, { ...newer, truncated: true }, largeCurrent, "COMPARE_KEY_LIMIT", true],
    [old, expired(), largeCurrent, "SNAPSHOT_EXPIRED", true],
    [old, newer, { ...largeCurrent, generation: "3" }, "COMPARE_INCOMPATIBLE", true],
    [old, newer, { ...largeCurrent, columns: [{ ...lookupColumns[0], name: "other" }, lookupColumns[1]] }, "COMPARE_INCOMPATIBLE", true],
    [old, newer, { ...largeCurrent, handle: largePin.handle }, "PROTOCOL_ERROR", false],
    [old, { ...newer, published_commit: "25" }, { ...largeCurrent, published_commit: "25" }, "COMPARE_CUT_MISMATCH", true],
  ]) {
    const { client, seen } = lookupBrowser(before, after, next);
    await assert.rejects(comparePinnedKey(client, largePin, largePin, exactKey), { code });
    assert.deepEqual(seen.filter(([method]) => method === "DELETE"), release ? [["DELETE", `/api/v1/snapshot-handles/${next.handle}`]] : []);
  }
  const cancelled = new AbortController();
  const { client, seen } = lookupBrowser(old, newer, largeCurrent, () => cancelled.abort());
  await assert.rejects(comparePinnedKey(client, largePin, largeCurrent, exactKey, cancelled.signal), { name: "AbortError" });
  assert.deepEqual(seen.at(-1), ["DELETE", `/api/v1/snapshot-handles/${largeCurrent.handle}`]);
});

function resultStream(page, corrupt = false) {
  const { handle, columns, rows, offset, next_cursor, ...identity } = page;
  const header = { ...identity, kind: "header", format: "rowvane-results-v1", columns };
  const data = line(header) + rows.map((row) => line({ kind: "row", ...row })).join("");
  const sha256 = corrupt ? "f".repeat(64) : createHash("sha256").update(data).digest("hex");
  return new Response(data + line({ ...identity, kind: "complete", format: header.format,
    bytes: String(Buffer.byteLength(data)), sha256 })).body;
}

function browser(after = current, stream = (page) => resultStream(page)) {
  const released = [];
  const seen = [];
  return { released, seen, client: {
    async openSnapshot(id, cut, size) {
      assert.equal(id, pinned.view_id);
      assert.equal(cut.run_id, pinned.run_id);
      assert.equal(size, 1);
      return after;
    },
    async snapshotExportStream(page, _signal, confirmed) {
      seen.push([page.handle, confirmed]);
      return stream(page, confirmed);
    },
    async releaseSnapshot(page) { released.push(page.handle); },
  } };
}

test("compares complete typed result bags with exact multiplicity and releases only the current lease", async () => {
  const { client, released } = browser();
  const result = await comparePinnedSnapshot(client, pinned, current, () => false);
  assert.equal(result.beforeCommit, "25");
  assert.equal(result.afterCommit, "28");
  assert.equal(result.requiresPlaintextDownloadConsent, false);
  assert.deepEqual(result.rows.map(({ values, before, after }) => [values[0].value, before, after]), [
    ["added", "0", "4"], ["gone", "1", "0"], ["\ue000", "9007199254740993", "9007199254740994"],
    ["\u{10000}", "2", "1"],
  ]);
  assert.deepEqual(released, [current.handle]);
});

test("failed or cancelled comparisons never release the original pin", async () => {
  for (const [after, read, code] of [
    [{ ...current, generation: "3" }, null, "COMPARE_INCOMPATIBLE"],
    [{ ...current, total_rows: "1001" }, null, "COMPARE_LIMIT"],
    [current, (page) => resultStream(page, page.handle === current.handle), "EXPORT_INCOMPLETE"],
    [current, (page) => { if (page.handle === pinned.handle) throw new ApiFailure("SNAPSHOT_EXPIRED"); },
      "PINNED_SNAPSHOT_EXPIRED"],
  ]) {
    const { client, released, seen } = browser(after, read ?? undefined);
    await assert.rejects(comparePinnedSnapshot(client, pinned, current, () => false), { code });
    assert.deepEqual(released, [current.handle]);
    if (read === null) assert.deepEqual(seen, []);
  }
  const repeated = browser({ ...current, handle: pinned.handle });
  await assert.rejects(comparePinnedSnapshot(repeated.client, pinned, current, () => false), { code: "PROTOCOL_ERROR" });
  assert.deepEqual(repeated.released, []);
  const cancelled = browser();
  const controller = new AbortController();
  const open = cancelled.client.openSnapshot;
  cancelled.client.openSnapshot = async (...args) => {
    controller.abort();
    return open(...args);
  };
  await assert.rejects(comparePinnedSnapshot(cancelled.client, pinned, current, () => false, controller.signal), { name: "AbortError" });
  assert.deepEqual(cancelled.released, [current.handle]);
  assert.deepEqual(cancelled.seen, []);
});

test("encrypted comparison uses one explicit consent and closes the temporary lease if declined", async () => {
  const read = (page, confirmed) => {
    if (!confirmed) throw new ApiFailure("PLAINTEXT_EXPORT_CONFIRMATION");
    return resultStream(page);
  };
  const declined = browser(current, read);
  assert.equal(await comparePinnedSnapshot(declined.client, pinned, current, () => false), undefined);
  assert.deepEqual(declined.released, [current.handle]);
  const accepted = browser(current, read);
  let prompts = 0;
  const result = await comparePinnedSnapshot(accepted.client, pinned, current, () => { prompts++; return true; });
  assert.equal(prompts, 1);
  assert.equal(result.requiresPlaintextDownloadConsent, true);
  assert.equal(result.rows.length, 4);
  assert.deepEqual(accepted.seen, [[pinned.handle, false], [pinned.handle, true], [current.handle, true]]);
  assert.deepEqual(accepted.released, [current.handle]);
});

test("comparison CSV preserves typed changes, exact counts and unique column names within its byte limit", async () => {
  const columns = [
    { name: "rowvane_before_multiplicity", data_type: "text", nullable: true },
    { name: "rowvane_before_multiplicity_", data_type: "bool", nullable: false },
    { name: "rowvane_after_multiplicity", data_type: "decimal(28,4)", nullable: true },
  ];
  const rows = [
    { values: [{ type: "text", value: null }, { type: "bool", value: false },
      { type: "decimal(28,4)", value: "9007199254740993.0001" }], before: "0", after: "9007199254740994" },
    { values: [{ type: "text", value: '\\N,"quoted"\r\nsecond' }, { type: "bool", value: true },
      { type: "decimal(28,4)", value: null }], before: "2", after: "1" },
  ];
  const header = "rowvane_before_multiplicity,rowvane_before_multiplicity_,rowvane_after_multiplicity,"
    + "rowvane_before_multiplicity__,rowvane_after_multiplicity_\r\n";
  const expected = header + "\\N,false,9007199254740993.0001,0,9007199254740994\r\n"
    + '"\\\\N,""quoted""\r\nsecond",true,\\N,2,1\r\n';
  const bytes = Buffer.byteLength(expected);
  assert.equal(await createComparisonCsv({ columns, rows }, bytes).text(), expected);
  assert.throws(() => createComparisonCsv({ columns, rows }, bytes - 1), { code: "CSV_LIMIT" });
  assert.equal(await createComparisonCsv({ columns, rows: [] }).text(), header);
});

const keyColumns = [
  { name: "SKU", data_type: "text", nullable: false },
  { name: "note", data_type: "text", nullable: true },
  { name: "quantity", data_type: "int64", nullable: false },
];

function keyedPage(page, rows) {
  return { ...page, columns: keyColumns, rows, total_rows: String(rows.length),
    total_multiplicity: String(rows.reduce((total, row) => total + BigInt(row.multiplicity), 0n)) };
}

function keyedRow(key, note, quantity, multiplicity = "1") {
  return { multiplicity, values: [
    { type: "text", value: key }, { type: "text", value: note }, { type: "int64", value: quantity },
  ] };
}

test("key matching compares verified rows in UTF-8 order and produces exact paired CSV", async () => {
  const removed = keyedRow("", "gone", "1");
  const same = keyedRow("same", "", "0");
  const before = keyedRow("\ue000", null, "9007199254740993");
  const after = keyedRow("\ue000", '\\N,"case"\r\nbox', "9007199254740994");
  const added = keyedRow("\u{10000}", "", "-9223372036854775808");
  const pinnedPage = keyedPage(pinned, [removed, same, before]);
  const currentPage = keyedPage(current, [same, after, added]);
  const { client, released } = browser(currentPage);
  const result = await comparePinnedSnapshot(client, pinnedPage, currentPage, () => false, undefined, "SKU");
  assert.equal(result.primaryKey, "SKU");
  assert.deepEqual(result.rows, [
    { op: "removed", key: removed.values[0], before: removed.values, after: null },
    { op: "updated", key: before.values[0], before: before.values, after: after.values },
    { op: "added", key: added.values[0], before: null, after: added.values },
  ]);
  const expected = "change,key.SKU,before.note,before.quantity,after.note,after.quantity\r\n"
    + "removed,,gone,1,,\r\n"
    + 'updated,\ue000,\\N,9007199254740993,"\\\\N,""case""\r\nbox",9007199254740994\r\n'
    + "added,\u{10000},,,,-9223372036854775808\r\n";
  assert.equal(await createComparisonCsv(result).text(), expected);
  await assert.rejects(async () => createComparisonCsv(result, Buffer.byteLength(expected) - 1), { code: "CSV_LIMIT" });
  assert.deepEqual(released, [current.handle]);
});

test("failed key matches do not accept a partial result or release the pinned snapshot", async () => {
  const before = keyedPage(pinned, [keyedRow("a", "before", "1")]);
  const after = keyedPage(current, [keyedRow("a", "after", "1")]);
  for (const [prior, next, name, code] of [
    [before, after, "note", "COMPARE_KEY_SCHEMA"],
    [keyedPage(before, [keyedRow("a", "before", "1", "2")]), after, "SKU", "COMPARE_KEY_ROWS"],
    [before, keyedPage(after, [keyedRow("a", "after", "1"), keyedRow("a", "second", "2")]), "SKU", "COMPARE_KEY_ROWS"],
    [before, { ...after, published_commit: before.published_commit }, "SKU", "COMPARE_CUT_MISMATCH"],
  ]) {
    const { client, released } = browser(next);
    await assert.rejects(comparePinnedSnapshot(client, prior, next, () => false, undefined, name), { code });
    assert.ok(!released.includes(pinned.handle));
    if (code !== "COMPARE_KEY_SCHEMA") assert.deepEqual(released, [current.handle]);
  }
});

test("verified keyed comparison rejects escaped unpaired surrogate text", async () => {
  const prior = keyedPage(pinned, [keyedRow("\ufffd", null, "1")]);
  for (const row of [keyedRow("\ud800", null, "1"), keyedRow("\ufffd", "\udc00", "1")]) {
    const next = keyedPage(current, [row]);
    const { client, released } = browser(next);
    await assert.rejects(comparePinnedSnapshot(client, prior, next, () => false, undefined, "SKU"),
      { code: "EXPORT_INCOMPLETE" });
    assert.deepEqual(released, [current.handle]);
  }
});
