import assert from "node:assert/strict";
import test from "node:test";
import { revenueSample } from "../src/sample.ts";
import { workspaceStart } from "../src/workspace-start.ts";

const cut = { instance_id: "sample-instance", run_id: "sample-run", published_commit: "5" };
const sampleTables = revenueSample.tables.map(({ table_id, definition }) => ({
  operation: "create_table", catalog_id: table_id, definition,
}));
const view = { ...revenueSample.view, generation: "1" };
const catalog = (tables, views = []) => ({ ...cut, operations: tables, views });
const snapshot = (retail, overrides = {}) => ({ ...cut, view_id: view.view_id, generation: "1", rows: [
  ["Retail", retail, "3", "3"], ["Business", "20000", "2", "1"],
].map(([segment, ...numbers]) => ({
  values: [{ type: "text", value: segment }, ...numbers.map((value) => ({ type: "int128", value }))], multiplicity: "1",
})), ...overrides });

function start(options) {
  return workspaceStart({ latest: cut, lifecycle: "ready", ...options });
}

test("setup guidance follows the checked catalog and keeps real workspaces out of the sample", () => {
  assert.equal(start({ catalog: catalog([]) }).kind, "create-table");
  const custom = { ...sampleTables[0], definition: { ...sampleTables[0].definition, name: "Customer imports" } };
  assert.equal(start({ catalog: catalog([custom]) }).kind, "draft-report");
  assert.equal(start({ catalog: catalog([custom], [view]) }), undefined);
  assert.equal(start({ catalog: { ...catalog([]), published_commit: "4" } }), undefined);
  assert.equal(start({ catalog: catalog([]), stale: true }), undefined);
});

test("guarded and faulted workspaces route to recovery before first-run actions", () => {
  for (const lifecycle of ["reconciliation_required", "faulted"]) {
    assert.equal(start({ catalog: catalog([]), lifecycle }).kind, "recovery");
  }
});

test("sample steps are based on the canonical view and complete typed results", () => {
  assert.equal(start({ catalog: catalog(sampleTables) }).kind, "sample-query");
  const setup = catalog(sampleTables, [view]);
  assert.equal(start({ catalog: setup, snapshot: snapshot("0", { rows: [] }) }).kind, "sample-load");
  assert.deepEqual(start({ catalog: setup, snapshot: snapshot("20000") }), { kind: "sample-correct", commit: "5" });
  assert.deepEqual(start({ catalog: setup, snapshot: snapshot("21500") }), { kind: "sample-result", commit: "5" });
  for (const result of [
    snapshot("21500", { run_id: "retired-run" }), snapshot("21500", { published_commit: "4" }),
    snapshot("21500", { generation: "2" }), snapshot("20000", { view_id: "another-view" }), snapshot("15100"),
    snapshot("20000", { rows: snapshot("20000").rows.map((row) => ({ ...row, multiplicity: "2" })) }),
  ]) {
    assert.equal(start({ catalog: setup, snapshot: result }).kind, "sample-report");
  }
  const replacement = catalog(sampleTables, [{ ...view, generation: "2" }]);
  assert.equal(start({ catalog: replacement, snapshot: snapshot("21500", { generation: "2" }) }).kind, "sample-report");
});

test("a different report cannot substitute for the sample report", () => {
  const unrelated = { view_id: "unrelated-view", name: "IDs", sql: "SELECT id FROM orders", generation: "1" };
  assert.equal(start({ catalog: catalog(sampleTables, [unrelated]), snapshot: snapshot("0", { view_id: unrelated.view_id }) }).kind,
    "sample-query");
  assert.equal(start({ catalog: catalog(sampleTables, [unrelated, view]), snapshot: snapshot("0", { view_id: unrelated.view_id }) }).kind,
    "sample-report");
  assert.equal(start({ catalog: catalog(sampleTables, [{ ...view, sql: unrelated.sql }]) }), undefined);
});
