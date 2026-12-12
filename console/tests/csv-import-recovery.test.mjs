import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { matchesCheckedPlan, readCsvImportCheck } from "../src/csv-import-recovery.ts";

const identifier = (value) => "bc4db46e-fc47-4d5e-9699-" + String(value).padStart(12, "0");
const plan = '{"kind":"example prepared plan"}';
const digest = (value) => createHash("sha256").update(value).digest("hex");
const cut = { instance_id: identifier(1), run_id: identifier(2), published_commit: "30" };
const review = { source_id: identifier(3), table_id: identifier(4), file_sha256: "a".repeat(64),
  plan_sha256: digest(plan), transactions: "2", total_rows: "3", largest_transaction_rows: "2" };
const pending = { kind: "rowvane-csv-import-check-v1", table_id: review.table_id, file_sha256: review.file_sha256,
  plan_sha256: digest(plan), retained_receipt: { commit: "25", offset: "1" },
  progress: { ...cut, source_id: review.source_id, partition: 0, state: "committed_pending", partition_ended: false,
    confirmed_offset: "0", pending_offset: "1", source_offset: "1", planned_offset: "2",
    remaining_transactions: 1, remaining_records: 1 },
};
const file = (document) => new Blob([JSON.stringify(document)]);

test("a committed pending batch shows the exact receipt and verifies the selected plan bytes", async () => {
  const checked = await readCsvImportCheck(file(pending), review, cut);
  assert.deepEqual(checked, pending);
  assert.equal(await matchesCheckedPlan(checked, new Blob([plan])), true);
  assert.equal(await matchesCheckedPlan(checked, new Blob([plan + "\n"])), false);
  assert.equal(await matchesCheckedPlan(checked, { size: 262145, arrayBuffer: () => assert.fail("read oversized plan") }), false);
});

test("resume review refuses different input, destination, engine run or impossible progress", async () => {
  for (const artifact of [
    { ...pending, file_sha256: "0".repeat(64) },
    { ...pending, plan_sha256: digest('{"reordered_groups":[1,2]}') },
    { ...pending, table_id: identifier(5) },
    { ...pending, retained_receipt: { offset: "1", commit: "31" } },
    { ...pending, retained_receipt: { offset: "0", commit: "25" } },
    { ...pending, progress: { ...pending.progress, instance_id: identifier(6) } },
    { ...pending, progress: { ...pending.progress, run_id: identifier(7) } },
    { ...pending, progress: { ...pending.progress, source_id: identifier(8) } },
    { ...pending, progress: { ...pending.progress, published_commit: "31" } },
    { ...pending, progress: { ...pending.progress, planned_offset: "3" } },
    { ...pending, progress: { ...pending.progress, pending_offset: "2" } },
    { ...pending, progress: { ...pending.progress, source_offset: "0" } },
    { ...pending, progress: { ...pending.progress, remaining_records: 3 } },
    { ...pending, progress: { ...pending.progress, state: "complete" } },
  ]) {
    await assert.rejects(readCsvImportCheck(file(artifact), review, cut), /CSV import check/);
  }
});

test("the same parser handles all native states without interpreting an ended feed as sendable", async () => {
  const receipt = pending.retained_receipt;
  const variants = [
    [{ state: "not_registered", pending_offset: null, source_offset: null,
       remaining_transactions: 2, remaining_records: 3 }, null],
    [{ state: "pending", source_offset: "0", remaining_transactions: 2, remaining_records: 3 }, null],
    [{ state: "synchronized", pending_offset: null, confirmed_offset: "1" }, receipt],
    [{ state: "complete", partition_ended: true, pending_offset: null, confirmed_offset: "2", source_offset: "2",
       remaining_transactions: 0, remaining_records: 0 }, { offset: "2", commit: "28" }],
  ];
  for (const [fields, retained_receipt] of variants) {
    const artifact = { ...pending, progress: { ...pending.progress, ...fields }, retained_receipt };
    assert.deepEqual(await readCsvImportCheck(file(artifact), review, cut), artifact);
  }
  await assert.rejects(readCsvImportCheck(file({
    ...pending, progress: { ...pending.progress, partition_ended: true },
  }), review, cut), /CSV import check/);
});
