async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1") throw new Error("Use an owned recovery lab.");
  page.setDefaultTimeout(6_000);
  const origin = new URL(page.url()).origin;
  const button = (name) => page.getByRole("button", { name, exact: true });
  const navigation = page.getByRole("navigation", { name: "Workspace" });
  const go = (name) => navigation.getByRole("button", { name, exact: true }).press("Enter");
  const expectDownload = async (name, filename) => {
    const pending = page.waitForEvent("download");
    await button(name).press("Enter");
    const download = await pending;
    if (download.suggestedFilename() !== filename) throw new Error("Unexpected evidence download name");
    await download.saveAs("output/playwright/" + filename);
  };
  const session = page.waitForRequest(origin + "/api/v1/status");
  await go("Evidence");
  const authorization = await (await session).headerValue("authorization");
  if (!authorization) throw new Error("The owned fixture did not authenticate");
  await page.getByText("This snapshot is unchecked.", { exact: true }).waitFor();

  const picker = page.getByLabel("Open recorded DuckDB comparison", { exact: true });
  let writes = 0;
  const observe = (request) => { if (request.method() === "POST") writes++; };
  page.on("request", observe);
  const matched = page.getByText("The recorded DuckDB result matches this snapshot’s exact typed rows.", { exact: true });
  try {
    await picker.setInputFiles("output/playwright/revenue-independent-check.json");
    await matched.waitFor();
    await page.getByText("Recorded DuckDB comparison matched at commit 6, generation 1.", { exact: true }).waitFor();
    await expectDownload("Download snapshot metadata", "rowvane-snapshot-metadata.json");
    await expectDownload("Download recorded synthetic evidence", "rowvane-recorded-revenue-comparison.json");
    await picker.setInputFiles({ name: "invalid.json", mimeType: "application/json", buffer: Buffer.from("{}") });
    await page.getByRole("alert").filter({ hasText: "supported independent comparison" }).waitFor();
    if (!await matched.isVisible() || writes) throw new Error("Reading evidence changed the workspace");
  } finally {
    page.off("request", observe);
  }

  const isStream = (url) => url.origin === origin && url.pathname === "/api/v1/events";
  const nextStream = page.waitForRequest((request) => isStream(new URL(request.url())), { timeout: 40_000 });
  await page.route(isStream, (route) => route.fulfill({
    status: 409, contentType: "application/json",
    body: JSON.stringify({ error: { code: "RESNAPSHOT_REQUIRED", message: "fixture gap", retryable: false } }),
  }));
  await nextStream;
  await go("Trace");
  await page.getByText("The trace cursor expired or skipped an event.", { exact: true }).waitFor();
  await page.unroute(isStream);
  await go("Evidence");
  await button("Refresh").and(page.locator('[aria-disabled="false"]')).waitFor();
  if (await matched.isVisible()) throw new Error("Refreshing a snapshot falsely repaired the stopped trace");
  await go("Trace");
  await button("Restart trace at current commit").press("Enter");
  await page.getByText("Receiving live commits", { exact: true }).waitFor();
  await go("Evidence");
  await matched.waitFor();

  const response = await page.request.post(origin + "/api/v1/transactions", {
    headers: { Authorization: authorization, "X-RowVane-API-Major": "1" },
    data: { producer_id: "260e7ee4-bd42-4a8f-bd95-60690adda150", sequence: "3", expected_commit: "6", mutations: [] },
  });
  if (response.status() !== 200 || (await response.json()).published_commit !== "7")
    throw new Error("The owned fixture could not advance to commit 7");
  await page.getByText("Latest observed commit", { exact: true }).locator("..").getByText("7", { exact: true }).waitFor();
  await page.getByText(/Comparison stale for the current workspace/).waitFor();
  if (await matched.isVisible()) throw new Error("A historical match remained live after a newer cut");
  await button("Refresh").press("Enter");
  await page.getByText("Snapshot commit", { exact: true }).locator("..").getByText("7", { exact: true }).waitFor();
  await page.getByText("Recorded DuckDB comparison matched at commit 6, generation 1.", { exact: true }).waitFor();

  await page.emulateMedia({ reducedMotion: "reduce" });
  for (const width of [1_440, 720, 390]) {
    await page.setViewportSize({ width, height: 844 });
    for (const name of ["Overview", "Workspace", "Trace", "Recovery lab", "Evidence"]) {
      const item = navigation.getByRole("button", { name, exact: true });
      await item.press("Enter");
      await page.getByRole("heading", { name, level: 1, exact: true }).waitFor();
      if (!await item.evaluate((element) => document.activeElement === element))
        throw new Error("Navigation lost keyboard focus on " + name);
      if (width === 390 && name === "Overview") {
        await page.getByText("See an unmatched order example", { exact: true }).press("Enter");
        await page.getByRole("table", { name: "Fixture counts as customer 7 changes" }).waitFor();
      }
      if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth))
        throw new Error(name + " overflows at " + width + " CSS pixels");
    }
    if (!await button("Download snapshot metadata").isVisible()) throw new Error("Evidence download is hidden");
  }

  const status = origin + "/api/v1/status";
  await button("Refresh").and(page.locator('[aria-disabled="false"]')).waitFor();
  await page.route(status, (route) => route.abort());
  try {
    await button("Refresh").press("Enter");
    await page.getByRole("alert").filter({ hasText: "The local engine is unavailable." }).waitFor();
    await page.getByText(/Comparison stale for the current workspace/).waitFor();
    if (!await button("Download snapshot metadata").isVisible()) throw new Error("The last inspected cut was lost");
  } finally {
    await page.unroute(status);
  }
  return "Real recovered cut matched and exported; observed commit 7 made the historical comparison stale";
}
