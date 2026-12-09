import assert from "node:assert/strict";
import test from "node:test";
import { readSqlDraft, sqlDraftBlob } from "../src/sql-draft-file.ts";

test("SQL draft files preserve a BOM, Unicode, and CRLF inside a literal", async () => {
  const sql = '\ufeffSELECT id FROM inventory WHERE label = \'étage\r\nbox\'\r\n';
  const bytes = new TextEncoder().encode(sql);
  const chosen = new File([bytes], "inventory.sql");
  assert.equal(await readSqlDraft(chosen), sql);
  const saved = sqlDraftBlob(sql);
  assert.deepEqual(new Uint8Array(await saved.arrayBuffer()), bytes);
  assert.equal(await readSqlDraft(new File([], "blank.sql")), "");
});

test("SQL draft limits count UTF-8 bytes and reject incomplete or malformed text", async () => {
  const limit = "é".repeat(16 * 1024);
  const exact = new File([limit], "exact.sql");
  assert.equal(await readSqlDraft(exact), limit);
  assert.equal(sqlDraftBlob(limit).size, 32 * 1024);
  await assert.rejects(readSqlDraft(new File([limit, "a"], "large.sql")), { code: "QUERY_INPUT" });
  assert.throws(() => sqlDraftBlob(limit + "a"), { code: "QUERY_INPUT" });
  assert.throws(() => sqlDraftBlob("SELECT '\ud800'"), { code: "QUERY_INPUT" });
  const broken = new File([Uint8Array.of(0xe2, 0x80)], "broken.sql");
  await assert.rejects(readSqlDraft(broken), { code: "QUERY_INPUT" });

  let reads = 0;
  const oversized = { size: 32 * 1024 + 1, async arrayBuffer() { reads++; return new ArrayBuffer(0); } };
  await assert.rejects(readSqlDraft(oversized), { code: "QUERY_INPUT" });
  assert.equal(reads, 0);
});
