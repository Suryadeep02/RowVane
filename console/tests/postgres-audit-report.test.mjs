import assert from "node:assert/strict";
import test from "node:test";
import { readPostgresAudit } from "../src/postgres-audit-report.ts";

const id = (suffix) => "a4faad9e-c17a-49c9-b602-" + String(suffix).padStart(12, "0");
const cut = { instance_id: id(1), run_id: id(2), published_commit: "18446744073709551615" };
const first = {
  ...cut, feed_id: id(3), table_id: id(4), schema: "inventory_feed",
  outbox_head: "9007199254740993", confirmed_position: "9007199254740993", rowvane_offset: "9007199254740993",
};
const different = {
  ...first, state: "different", scope: "key_range", postgres_rows: "4", rowvane_rows: "4",
  rows: { equal: "1", changed: "2", postgres_only: "1", rowvane_only: "1" },
  column_differences: [{ column: "quantity", changed_rows: "2" }, { column: "note", changed_rows: "1" }],
};
const pending = {
  ...first, feed_id: id(5), table_id: id(6), schema: "orders_feed", state: "delivery_pending",
  outbox_head: "100", confirmed_position: "99", rowvane_offset: "99",
};
const file = (data) => new Blob([JSON.stringify(data)]);

test("reads a single audit and a grouped audit with per-column counts for matching keys only", async () => {
  const single = await readPostgresAudit(file(different));
  assert.deepEqual(single, { ...cut, state: "different", feeds: [different] });
  const group = { format_version: "1", ...cut, state: "delivery_pending", feeds: [different, pending] };
  const { format_version, ...expected } = group;
  assert.deepEqual(await readPostgresAudit(file(group)), expected);
});

test("older reports and a matched audit with requested column counts both remain readable", async () => {
  const { column_differences, ...older } = different;
  assert.deepEqual((await readPostgresAudit(file(older))).feeds[0], older);
  const matched = {
    ...first, state: "matched", rowvane_rows: "4", postgres_rows: "4",
    rows: { equal: "4", changed: "0", postgres_only: "0", rowvane_only: "0" }, column_differences: [],
  };
  assert.deepEqual((await readPostgresAudit(file(matched))).feeds[0], matched);
  const limit = { ...first, state: "limit_exceeded" };
  assert.deepEqual((await readPostgresAudit(file(limit))).feeds[0], limit);
});

test("rejects unverified counts, incompatible cuts, and embedded row values", async () => {
  for (const input of [
    { ...different, rows: { ...different.rows, equal: "2" } },
    { ...different, state: "matched" },
    { ...different, rowvane_offset: "9007199254740994" },
    { ...different, column_differences: [{ column: "quantity", changed_rows: "3" }] },
    { ...different, column_differences: [{ column: "quantity", changed_rows: "1" }] },
    { ...different, column_differences: [{ column: "quantity", changed_rows: "2", value: "private" }] },
    { ...different, column_differences: [different.column_differences[0], different.column_differences[0]] },
    { ...different, sample: [{ key: "private" }] },
    { ...different, confirmed_position: "09007199254740993" },
    { format_version: "1", ...cut, state: "different", feeds: [different, { ...pending, run_id: id(7) }] },
    { format_version: "1", ...cut, state: "different", feeds: [different, pending] },
    { format_version: "1", ...cut, state: "different", feeds: [different, different] },
  ]) await assert.rejects(readPostgresAudit(file(input)), /valid RowVane PostgreSQL audit/);
  await assert.rejects(readPostgresAudit(new Blob([new Uint8Array(65537)])), /64 KiB/);
});

test("waiting delivery must agree with a reachable outbox and source position", async () => {
  for (const positions of [
    { outbox_head: "5", confirmed_position: "5", rowvane_offset: "5" },
    { outbox_head: "5", confirmed_position: "4", rowvane_offset: "1" },
    { outbox_head: "5", confirmed_position: null, rowvane_offset: "3" },
    { outbox_head: "5", confirmed_position: "1", rowvane_offset: null },
    { outbox_head: "5", confirmed_position: "1", rowvane_offset: "3" },
  ]) await assert.rejects(readPostgresAudit(file({ ...pending, ...positions })), /valid RowVane PostgreSQL audit/);
  for (const positions of [
    { outbox_head: "0", confirmed_position: null, rowvane_offset: null },
    { outbox_head: "0", confirmed_position: null, rowvane_offset: "0" },
    { outbox_head: "0", confirmed_position: "0", rowvane_offset: null },
    { outbox_head: "5", confirmed_position: "4", rowvane_offset: "5" },
  ]) {
    const waiting = { ...pending, ...positions };
    assert.deepEqual((await readPostgresAudit(file(waiting))).feeds[0], waiting);
  }
});
