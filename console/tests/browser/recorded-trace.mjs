async (page) => {
  if (!["127.0.0.1", "[::1]"].includes(new URL(page.url()).hostname))
    throw new Error("Use a disposable numeric-loopback RowVane sample.");
  page.setDefaultTimeout(6_000);
  await page.getByRole("navigation", { name: "Workspace" }).getByRole("button", { name: "Trace" }).press("Enter");
  await page.getByRole("heading", { name: "Live commit timeline" }).waitFor();
  await page.getByRole("heading", { name: "Recorded synthetic operator trace" }).waitFor();
  let writes = 0;
  const observe = (request) => { if (request.method() === "POST") writes++; };
  page.on("request", observe);
  try {
    const picker = page.getByLabel("Open recorded revenue trace");
    await picker.setInputFiles("output/playwright/recorded-trace.json");
    const step = page.getByLabel("Recorded step");
    await step.selectOption("1");
    await page.getByText(/^Recorded commit 5 · View generation 1/).waitFor();
    const source = page.locator("li").filter({ hasText: "Source change in orders" });
    await source.getByText(/Before .*3000/).waitFor();
    await source.getByText(/After .*4500/).waitFor();
    const negative = page.locator("li").filter({ hasText: "aggregate delta · -1" });
    const positive = page.locator("li").filter({ hasText: "aggregate delta · +1" });
    await negative.getByText(/Retail.*20000/).waitFor();
    await positive.getByText(/Retail.*21500/).waitFor();
    await step.selectOption("2");
    const probes = await page.getByText("Previous left arrangement · 2 distinct matching rows", { exact: true }).count();
    if (probes !== 2) throw new Error("recorded S2 fan-out disagrees with the source changes");
    await step.selectOption("4");
    await page.getByText("Right input delta · 2 distinct matching rows", { exact: true }).first().waitFor();
    await page.getByText("Recorded result at commit 8", { exact: true }).press("Enter");
    const settled = await page.locator("details").filter({ hasText: "Recorded result at commit 8" }).locator("pre").textContent();
    const rows = JSON.parse(settled);
    if (rows.length !== 1 || rows[0].values[0].value !== "Business" || rows[0].values[1].value !== "22500")
      throw new Error("recorded S4 result did not preserve the atomic cut");
    await picker.setInputFiles({ name: "invalid-trace.json", mimeType: "application/json", buffer: Buffer.from("{}") });
    await page.getByRole("alert").filter({ hasText: "supported recorded trace" }).waitFor();
    await page.getByText(/^Recorded commit 8 · View generation 1/).waitFor();
    if (writes !== 0) throw new Error("recorded inspection sent an engine write");
    await page.setViewportSize({ width: 390, height: 844 });
    if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth))
      throw new Error("recorded inspector overflows the narrow viewport");
    return "Recorded source images, exact join probes and signed aggregate changes rendered separately";
  } finally {
    page.off("request", observe);
  }
}
