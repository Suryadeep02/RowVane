async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an isolated loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByRole("button", { name: "Evidence", exact: true }).press("Enter");
  const panel = page.getByRole("heading", { name: "Report rehearsal", exact: true }).locator("..");
  const open = (value) => panel.getByLabel("Open report evidence", { exact: true }).setInputFiles({
    name: "orders.json", mimeType: "application/json", buffer: Buffer.from(JSON.stringify(value)),
  });
  // The native decimal fixture has equal final rows despite different refusal reasons.
  const first = {
    step: 1, name: "Newer amounts", partition: 0, offset: "1", high_water: "1", commit: "4",
    outcomes: ["applied", "applied"], changed_key_count: "2", rejection: null,
    retry_after_restart: "not_requested", fresh_calculation: "matched", distinct_rows: 1,
    report_sha256: "768f03cd68c1207a4e873fa5d3f7dac1634f75f8d8be08a73935f7a3aaf79c78",
  };
  const refused = { ...first, step: 2, name: "Conflicting amounts", partition: 1, high_water: "0",
    outcomes: [], changed_key_count: "0", rejection: "SOURCE_REVISION_CONFLICT" };
  const final = {
    rows: [{ values: ["4"], multiplicity: "2" }], confirmed_offsets: ["1", "0"],
    retained_keys: ["7", "8"].map((value) => ({ key: { type: "int64", value }, state: "live", revision: "2" })),
  };
  const report = {
    format: "rowvane-source-delivery-orders-v1", expectations: "reviewed", outcome: "refused",
    schema_sha256: "a".repeat(64), history_sha256: "b".repeat(64), sql_sha256: "c".repeat(64),
    columns: [{ name: "total", type: "decimal(1,0)", nullable: false }], source_table: "deliveries", partitions: 2,
    comparison: { report_equal: true, retained_keys_equal: true, confirmed_offsets_equal: true,
      intermediate_reports_differ: true, outcomes_differ: true, revision_conflicts: 1, numeric_overflows: 1 },
    schedules: [
      { order: [1, 2], steps: [first, refused], final },
      { order: [2, 1], steps: [
        { ...refused, rejection: "NUMERIC_OVERFLOW", commit: "3", distinct_rows: 0,
          report_sha256: "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945" }, first,
      ], final },
    ],
  };
  const outgoing = [];
  page.on("request", (request) => { if (new URL(request.url()).origin !== origin || request.method() !== "GET") outgoing.push(request.method()); });
  await open(report);
  const title = panel.getByRole("heading", { name: "Delivery orders", exact: true });
  await title.waitFor();
  await panel.getByRole("status").filter({ hasText: "refused" }).waitFor();
  await panel.getByText("SOURCE_REVISION_CONFLICT", { exact: true }).waitFor();
  await panel.getByText(/Alternate 1 · 2 → 1/).press("Enter");
  await panel.getByText("NUMERIC_OVERFLOW", { exact: true }).waitFor();
  await panel.getByRole("table", { name: "Alternate 1 final rows" }).getByText("2", { exact: true }).waitFor();
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) throw new Error("Orders evidence overflowed.");
  await panel.getByRole("button", { name: "Clear report evidence" }).press("Enter");
  await title.waitFor({ state: "hidden" });
  report.outcome = "converged";
  await open(report);
  await panel.getByRole("alert").filter({ hasText: /delivery orders/ }).waitFor();
  if (await title.isVisible() || outgoing.length) throw new Error("Invalid delivery evidence survived or a request was sent.");
  return "Reviewed distinct conflict and arithmetic refusals, exact final copies, clearing and invalid evidence on a narrow display.";
}
