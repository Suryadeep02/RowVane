import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { ApiFailure } from "../src/client.ts";
import { comparePinnedSnapshot } from "../src/snapshot-comparison.ts";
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
