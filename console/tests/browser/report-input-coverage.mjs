async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Workspace").click();
  const captured = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const authorization = await (await captured).headerValue("authorization");
  const post = async (path, data) => {
    const response = await page.request.post(origin + "/api/v1/" + path, { headers: { Authorization: authorization }, data });
    if (!response.ok()) throw new Error(`Fixture ${path} rejected: ${response.status()}`);
    return response.json();
  };
  const id = (number) => "51bbbb00-026e-4000-8000-" + String(number).padStart(12, "0");
  const facts = id(1), dimensions = id(2), direct = id(3), factSource = id(4), dimensionSource = id(5), joined = id(6), mixed = id(7);
  for (const [table, name, column] of [[facts, "facts", id(8)], [dimensions, "dimensions", id(9)], [direct, "direct_rows", id(10)]]) {
    await post("catalog/tables", { table_id: table, definition: { name, primary_key_column_id: column,
      columns: [{ column_id: column, name: "id", type: "int64", nullable: false }] } });
  }
  for (const [table, source] of [[facts, factSource], [dimensions, dimensionSource]]) {
    await post("sources", { source_id: source, definition: { table_id: table, partitions: 2, mode: "versioned" } });
  }
  await post("catalog/views", { view_id: joined, name: "Joined feeds", sql: "SELECT COUNT(*) AS n FROM facts INNER JOIN dimensions ON facts.id = dimensions.id" });
  await post("catalog/views", { view_id: mixed, name: "Mixed input", sql: "SELECT COUNT(*) AS n FROM facts INNER JOIN direct_rows ON facts.id = direct_rows.id" });
  await button("Refresh").click();
  await button("Sources").click();
  await button("Build report requirements").click();
  const panel = page.getByRole("region", { name: "Report requirements", exact: true });
  const source = panel.getByLabel("Source for requirements");
  await source.getByRole("option", { name: "facts", exact: true }).waitFor({ state: "attached" });
  await source.selectOption(factSource);
  await panel.getByLabel("Include partition 0", { exact: true }).check();
  await panel.getByRole("button", { name: "Check readiness" }).click();
  const readiness = panel.getByRole("region", { name: "Checked source readiness" });
  await readiness.getByText(/Ready at commit/).waitFor();
  const coverage = panel.getByRole("region", { name: "Report input coverage", exact: true });
  await coverage.getByLabel("Saved report").selectOption(joined);
  await coverage.getByRole("button", { name: "Check report inputs" }).click();
  const table = coverage.getByRole("table", { name: "Selected requirement coverage" });
  await table.getByRole("row", { name: "facts 1 of 2 1 None" }).waitFor();
  await readiness.waitFor({ state: "hidden" });
  await source.selectOption(dimensionSource);
  await panel.getByLabel("Include watermark", { exact: true }).check();
  await panel.getByLabel("Minimum watermark (UTC microseconds)").fill("0");
  await table.getByRole("row", { name: "facts 1 of 2 1 None" }).waitFor();
  await table.getByRole("row", { name: "dimensions 0 of 2 0, 1 Watermark (clock targets only)" }).waitFor();
  await source.selectOption(factSource);
  await panel.getByLabel("Include partition 1", { exact: true }).check();
  await table.getByRole("row", { name: "facts 2 of 2 None None" }).waitFor();
  await coverage.getByLabel("Saved report").selectOption(mixed);
  await coverage.getByRole("button", { name: "Check report inputs" }).click();
  await table.getByRole("row", { name: "direct_rows Direct writes — —" }).waitFor();
  await coverage.getByText("Other sources in these requirements: dimensions.", { exact: true }).waitFor();
  if (!(await panel.getByRole("button", { name: "Check readiness" }).isEnabled())) {
    throw new Error("Coverage prevented checking partial requirements.");
  }
  const before = await page.request.get(origin + "/api/v1/status", { headers: { Authorization: authorization } });
  const prior = await before.json();
  await post("catalog/view-replacements", { operation_id: id(11), view_id: mixed, expected_generation: "1",
    expected_commit: prior.published_commit, sql: "SELECT COUNT(*) AS n FROM dimensions INNER JOIN direct_rows ON dimensions.id = direct_rows.id" });
  await button("Refresh").click();
  await coverage.getByText("Report inputs or their checked cut changed. Check report inputs again.", { exact: true }).waitFor();
  await table.waitFor({ state: "hidden" });
  if (await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth)) throw new Error("Report input coverage overflows a narrow console.");
  return "Verified partial and clock-only coverage, direct writes, unrelated targets, live draft edits and refusal of stale report input coverage.";
}
