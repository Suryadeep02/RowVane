async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const calls = [];
  page.on("request", (request) => { if (request.method() !== "GET" || new URL(request.url()).origin !== origin) calls.push(request.url()); });
  await button("Evidence").press("Enter");
  await button("Try the metric decision example").press("Enter");
  const heading = page.getByRole("heading", { name: "Which interpretation should the report use?", exact: true });
  await heading.waitFor();
  const region = heading.locator("..");
  await region.getByText("Remove quantity", { exact: true }).waitFor();
  await region.getByRole("table", { name: "Result for Every shipment" }).getByText("2", { exact: true }).waitFor();
  await region.getByRole("table", { name: "Result for Measured shipments" }).getByText("1", { exact: true }).first().waitFor();
  const download = region.getByRole("button", { name: "Download selected SQL draft", exact: true });
  const first = region.getByRole("radio", { name: "First: Every shipment", exact: true });
  const second = region.getByRole("radio", { name: "Second: Measured shipments", exact: true });
  const reject = region.getByRole("radio", { name: "Neither interpretation", exact: true });
  if (await first.isChecked() || await second.isChecked() || await reject.isChecked() || !await download.isDisabled()) {
    throw new Error("There must be no default metric decision.");
  }
  await reject.focus();
  await page.keyboard.press("Space");
  await region.getByText("Neither interpretation selected.", { exact: true }).waitFor();
  if (!await download.isDisabled()) throw new Error("Rejecting both enabled a SQL download.");
  await second.focus();
  await page.keyboard.press("Space");
  const downloaded = page.waitForEvent("download");
  await download.press("Enter");
  const file = await downloaded;
  const chunks = [];
  for await (const chunk of await file.createReadStream()) chunks.push(chunk);
  if (file.suggestedFilename() !== "rowvane-metric-draft.sql" || Buffer.concat(chunks).toString("utf8") !==
      "SELECT warehouse, COUNT(quantity) AS shipments FROM shipments GROUP BY warehouse") {
    throw new Error("A different SQL draft was downloaded.");
  }
  await file.delete();
  await button("Clear report evidence").press("Enter");
  await heading.waitFor({ state: "hidden" });
  if (calls.length) throw new Error("Metric review sent a write or external request.");
  return "Reviewed native synthetic results, rejected both choices, selected and downloaded exact SQL without writing to the workspace.";
}
