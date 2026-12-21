async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an isolated loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByRole("navigation", { name: "Workspace" }).getByRole("button", { name: "Evidence", exact: true }).press("Enter");
  const panel = page.getByRole("heading", { name: "Report rehearsal", exact: true }).locator("..");
  const open = (value) => panel.getByLabel("Open report evidence", { exact: true }).setInputFiles({
    name: "search.json", mimeType: "application/json", buffer: Buffer.from(JSON.stringify(value)),
  });
  const columns = [{ name: "shipments", type: "int128", nullable: false }];
  const seed = { name: "Seed", commit: "5", outcome: "matched", baseline_only: [], candidate_only: [] };
  const variant = { ...seed, name: "Search 1: clear nullable value", commit: "6", retry_after_restart: "not_requested" };
  const report = {
    format: "rowvane-report-change-review-v1", outcome: "matched",
    schema_sha256: "a".repeat(64), suite_sha256: "b".repeat(64),
    baseline_sql_sha256: "c".repeat(64), candidate_sql_sha256: "d".repeat(64),
    cases: [{ name: "Synthetic search", baseline_columns: columns, candidate_columns: columns, schema_changes: [], checks: [seed, variant] }],
    search: { seed_suite_sha256: "e".repeat(64), status: "incomplete", attempts: 3, checked: 1, refused: 2, limit: 8 },
  };
  const outgoing = [];
  page.on("request", (request) => { if (new URL(request.url()).origin !== origin || request.method() !== "GET") outgoing.push(request.method()); });
  await open(report);
  await panel.getByRole("status").filter({ hasText: "Search incomplete" }).waitFor();
  await panel.getByText(/Checked 1 of 3 attempted variants.*2 refused/).waitFor();
  await panel.getByText("Review identifiers", { exact: true }).press("Enter");
  await panel.getByText(report.search.seed_suite_sha256, { exact: true }).waitFor();
  report.search.status = "exhausted";
  await open(report);
  await panel.getByRole("alert").filter({ hasText: /valid RowVane report change review/ }).waitFor();
  report.search.attempts = 1;
  report.search.refused = 0;
  await open(report);
  await panel.getByRole("status").filter({ hasText: "No difference found" }).waitFor();
  report.outcome = variant.outcome = "different";
  variant.baseline_only = [{ values: ["2"], multiplicity: "1" }];
  variant.candidate_only = [{ values: ["1"], multiplicity: "1" }];
  report.search.status = "witness";
  report.minimization = { attempts: 1, accepted: 1, refused: 0, completed: true, witness_sha256: "f".repeat(64) };
  await open(report);
  await panel.getByRole("status").filter({ hasText: "different rows" }).waitFor();
  await panel.getByText("Review identifiers", { exact: true }).press("Enter");
  await panel.getByText(report.minimization.witness_sha256, { exact: true }).waitFor();
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) throw new Error("Search evidence overflowed.");
  await panel.getByRole("button", { name: "Clear report evidence", exact: true }).press("Enter");
  if (outgoing.length) throw new Error("Reviewing local search evidence sent a write or external request.");
  return "Checked incomplete search, contradictory refusal counts, limited matching and a reduced row witness.";
}
