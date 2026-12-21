import assert from "node:assert/strict";
import test from "node:test";
import { findHelp, helpTopics, readHelpMatch } from "../src/help-topics.ts";

test("plain-language questions find the product workflow, including a hosted database", () => {
  assert.equal(findHelp("How do I use a cloud PostgreSQL database?")?.[0]?.id, "postgres");
  assert.equal(findHelp("What if my customer list is in a spreadsheet?")?.[0]?.id, "spreadsheet");
  assert.equal(findHelp("Why did an older revision not change my report?")?.[0]?.id, "source-revisions");
  assert.equal(findHelp("My watermark is ready yet the rolling clock is waiting")?.[0]?.id, "readiness");
  assert.equal(findHelp("How can I prove the new SQL is safe before replacing a report?")?.[0]?.id, "report-change");
});

test("an AI help match can only open an included answer or abstain", async () => {
  const file = (value) => new Blob([JSON.stringify(value)]);
  const match = { format: "rowvane-help-match-v1", topic_id: "postgres" };
  assert.equal((await readHelpMatch(file(match))).question, "Can I read from a hosted PostgreSQL database?");
  assert.equal(await readHelpMatch(file({ ...match, topic_id: null })), undefined);
  await assert.rejects(readHelpMatch(file({ ...match, topic_id: "unknown" })), /help match/);
  await assert.rejects(readHelpMatch(file({ ...match, answer: "arbitrary text" })), /help match/);
  await assert.rejects(readHelpMatch(new Blob([new Uint8Array(1_025)])), /size/);
});

test("asking a question cannot produce undocumented instructions", () => {
  assert.deepEqual(findHelp("What is the capital of Mars?"), []);
  assert.deepEqual(findHelp("SELECT <script>"), []);
  assert.deepEqual(findHelp(""), []);
  assert.ok(findHelp("source or dashboard").length <= 3);
  assert.equal(new Set(helpTopics.map(({ id }) => id)).size, helpTopics.length);
  assert.ok(helpTopics.every((item) => item.steps.length > 0 && item.reference.path.startsWith("docs/")));
});
test("the product name does not outrank the task or suggest support for an unknown database", () => {
  const cases = [
    ["How do I restore RowVane?", "restore"],
    ["How do I connect Postgres to RowVane?", "postgres"],
    ["Why is RowVane slow?", "capacity"],
    ["What does RowVane do?", "start"],
    ["How do I get started with RowVane?", "start"],
    ["Can I use RowVane with Snowflake?", undefined],
    ["Does RowVane support Snowflake?", undefined],
    ["Can I use a hosted MySQL database?", undefined],
    ["Can I connect a cloud Oracle database?", undefined],
    ["Which columns differ in my PostgreSQL audit?", "postgres-audit"],
    ["How do I check adjacent key ranges in a large table audit?", "postgres-audit"],
    ["How can I save a metric regression for a business rule?", "report-change"],
    ["Can I check import key capacity before continuing?", "import-reconciliation"],
    ["How do I compare recurring CSV exports?", "spreadsheet"],
    ["How can I test a metric invariant?", "report-change"],
    ["How do I extract from a hosted PostgreSQL database with read only access?", "postgres"],
    ["How do I find the lowest values in a complete report export?", "pinned-extremes"],
    ["Can a grouped subtotal reconcile to a headline total?", "report-change"],
    ["How do I import a .jsonl.gz file?", "jsonl-snapshot"],
    ["How do I check whether my threshold is inclusive?", "threshold-rule"],
    ["How can I inspect spikes in a long time series overview?", "pinned-extremes"],
    ["How do I inspect recorded writer pressure?", "capacity"],
    ["CSV IMPORT_NEEDS_RECONCILIATION after changing the saved plan", "import-reconciliation"],
  ];
  for (const [question, expected] of cases) {
    assert.equal(findHelp(question)[0]?.id, expected, question);
  }
});
