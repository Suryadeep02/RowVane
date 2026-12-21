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
    if (!response.ok()) throw new Error(`Fixture ${path} failed with ${response.status()}`);
    return response.json();
  };
  const id = (index) => "ae620000-31b9-4000-8000-" + String(index).padStart(12, "0");
  const fact = id(1), dimension = id(2), factKey = id(3), dimensionKey = id(4), producer = id(5);
  for (const [table, name, primary, key] of [[fact, "Facts", id(6), factKey], [dimension, "Dimensions", id(7), dimensionKey]]) {
    await post("catalog/tables", { table_id: table, definition: { name, primary_key_column_id: primary, columns: [
      { column_id: primary, name: "id", type: "int64", nullable: false },
      { column_id: key, name: "lookup", type: "text", nullable: true },
    ] } });
  }
  await post("producers", { producer_id: producer, definition: { label: "Double count fixture" } });
  const rows = (table, keys) => keys.map((value, index) => ({ op: "insert", table_id: table,
    row: [{ type: "int64", value: String(index + 1) }, { type: "text", value }] }));
  const seed = await post("transactions", { producer_id: producer, sequence: "1", expected_commit: null,
    mutations: [...rows(fact, ["A", "A", "B", null]), ...rows(dimension, ["A", "A", "A", "B", null])] });
  await button("Refresh").click();
  const panel = page.getByRole("region", { name: "Relationship completeness" });
  await panel.getByLabel("Fact table").getByRole("option", { name: "Facts" }).waitFor({ state: "attached" });
  await panel.getByLabel("Fact table").selectOption(fact);
  await panel.getByLabel("Fact key").selectOption(factKey);
  await panel.getByLabel("Dimension table").selectOption(dimension);
  await panel.getByLabel("Dimension key").selectOption(dimensionKey);
  await panel.getByRole("button", { name: "Check relationship" }).click();
  await panel.getByText("Sample missing keys", { exact: true }).waitFor();
  await panel.getByText("NULL", { exact: true }).waitFor();
  const query = async () => {
    const pending = page.waitForResponse((response) => response.url() === origin + "/api/v1/relationships/check?fanout=yes" && response.ok());
    await panel.getByRole("button", { name: "Check join multiplication" }).click();
    return (await pending).json();
  };
  const result = await query();
  if (result.published_commit !== seed.published_commit || result.inner_rows !== "7" || result.left_rows !== "8" ||
      result.multiply_matched_facts !== "2" || result.excess_copies !== "4" || "missing_keys" in result) {
    throw new Error("The counts-only check did not describe the exact native join at the seed cut.");
  }
  const fanout = panel.getByRole("region", { name: "Join multiplication" });
  await fanout.getByText("8", { exact: true }).waitFor();
  await fanout.getByText(/Repeated dimension keys can multiply fact values/).waitFor();
  await panel.getByText("Sample missing keys", { exact: true }).waitFor({ state: "hidden" });
  const deletion = await post("transactions", { producer_id: producer, sequence: "2", expected_commit: null,
    mutations: [{ op: "delete", table_id: dimension, key: { type: "int64", value: "3" } }] });
  await button("Refresh").click();
  const after = await query();
  if (after.published_commit !== deletion.published_commit || after.inner_rows !== "5" || after.excess_copies !== "2") {
    throw new Error("The duplicate deletion was not reflected in join pressure.");
  }
  const status = await page.request.get(origin + "/api/v1/status", { headers: { Authorization: authorization } });
  if ((await status.json()).published_commit !== deletion.published_commit) throw new Error("Reading join multiplication committed data.");
  await page.route(origin + "/api/v1/status", async (route) => {
    const response = await route.fetch();
    const document = await response.json();
    document.capabilities = document.capabilities.filter((capability) => capability !== "relationship_fanout");
    await route.fulfill({ response, json: document });
  });
  await button("Refresh").click();
  await panel.getByRole("button", { name: "Check join multiplication" }).waitFor({ state: "hidden" });
  await panel.getByRole("button", { name: "Check relationship" }).click();
  await panel.getByText("Sample missing keys", { exact: true }).waitFor();
  return "Checked exact join multiplication, duplicate retraction, counts-only privacy, unchanged commit and legacy relationship fallback.";
}
