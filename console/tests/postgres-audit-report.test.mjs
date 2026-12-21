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

test("adjacent range audits retain independent cuts and bounded per-range counts", async () => {
  const matched = { ...different, published_commit: "18446744073709551614", state: "matched", rows: { equal: "4", changed: "0", postgres_only: "0", rowvane_only: "0" },
    column_differences: [] };
  const ranges = [{ ...matched, range_number: 1, open_start: true, open_end: false },
    { ...matched, range_number: 2, open_start: false, open_end: true }];
  const same = { format_version: "1", scope: "adjacent_key_ranges", state: "ranges_matched", single_cut: false,
    same_observed_positions: true, range_count: 2, completed_ranges: 2, ranges };
  assert.deepEqual(await readPostgresAudit(file(same)), same);
  const moved = { ...same, state: "cuts_differ", same_observed_positions: false, ranges: [ranges[0],
    { ...ranges[1], published_commit: "18446744073709551615", outbox_head: "9007199254740994", confirmed_position: "9007199254740994", rowvane_offset: "9007199254740994" }] };
  assert.deepEqual(await readPostgresAudit(file(moved)), moved);
  const blocked = { ...same, state: "limit_exceeded", same_observed_positions: false, completed_ranges: 1,
    ranges: [ranges[0], { ...first, scope: "key_range", state: "limit_exceeded", range_number: 2, open_start: false, open_end: true }] };
  assert.deepEqual(await readPostgresAudit(file(blocked)), blocked);
  for (const invalid of [
    { ...same, single_cut: true }, { ...same, whole_table_cut: cut }, { ...same, completed_ranges: 1 },
    { ...same, state: "matched" }, { ...same, same_observed_positions: false }, { ...moved, same_observed_positions: true },
    { ...same, ranges: [ranges[0], { ...ranges[1], range_number: 1 }] },
    { ...same, ranges: [ranges[0], { ...ranges[1], open_start: true }] },
    { ...same, ranges: [ranges[0], { ...ranges[1], feed_id: id(5) }] },
    { ...same, ranges: [ranges[0], { ...ranges[1], run_id: id(5) }] },
    { ...same, ranges: [{ ...ranges[0], split_key: "private" }, ranges[1]] },
    { ...moved, ranges: [moved.ranges[1], moved.ranges[0]] },
    { ...moved, ranges: [ranges[0], { ...moved.ranges[1], published_commit: matched.published_commit }] },
    { ...moved, ranges: [ranges[0], { ...ranges[1], published_commit: "1" }] },
  ]) await assert.rejects(readPostgresAudit(file(invalid)), /valid RowVane PostgreSQL audit/);
});

test("range evidence accepts 64 bounded sections without applying the grouped total row cap", async () => {
  const columns = Array.from({ length: 8 }, (_, index) => ({ column: `column_${index}_` + "a".repeat(53), changed_rows: "1000" }));
  const make = (count) => ({ format_version: "1", scope: "adjacent_key_ranges", state: "different", single_cut: false,
    same_observed_positions: true, range_count: count, completed_ranges: count, ranges: Array.from({ length: count }, (_, index) => ({
      ...different, schema: "a".repeat(63), postgres_rows: "1000", rowvane_rows: "1000", column_differences: columns,
      rows: { equal: "0", changed: "1000", postgres_only: "0", rowvane_only: "0" },
      range_number: index + 1, open_start: index === 0, open_end: index === count - 1,
    })) });
  const maximum = make(64);
  assert.ok(file(maximum).size > 64 * 1024);
  assert.deepEqual(await readPostgresAudit(file(maximum)), maximum);
  await assert.rejects(readPostgresAudit(file(make(65))), /valid RowVane PostgreSQL audit/);
});
