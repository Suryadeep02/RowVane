async (page) => {
  if (!["127.0.0.1", "[::1]"].includes(new URL(page.url()).hostname))
    throw new Error("Use a disposable numeric-loopback RowVane sample.");
  page.setDefaultTimeout(6_000);
  await page.getByRole("navigation", { name: "Workspace" }).getByRole("button", { name: "Recovery lab" }).press("Enter");
  await page.getByRole("heading", { name: "Live engine recovery status" }).waitFor();
  await page.getByRole("heading", { name: "Recorded native recovery experiment" }).waitFor();
  const picker = page.getByLabel("Open recorded recovery.json");
  let writes = 0;
  const observe = (request) => { if (request.method() === "POST") writes++; };
  page.on("request", observe);
  try {
    await picker.setInputFiles("output/playwright/recorded-recovery.json");
    const exact = page.getByText("Recorded result matched the exact revenue fixture at recovered commit 6.", { exact: true });
    await exact.waitFor();
    await page.getByText("-9 (SIGKILL)", { exact: true }).waitFor();
    await page.getByText("The exact retry replayed its durable receipt. The daemon issued a new capability.", { exact: true }).waitFor();
    await page.getByText("Recovered typed result", { exact: true }).press("Enter");
    await page.locator("pre").filter({ hasText: "21500" }).waitFor();
    await picker.setInputFiles({
      name: "invalid-recovery.json", mimeType: "application/json", buffer: Buffer.from("{}"),
    });
    await page.getByRole("alert").filter({ hasText: "supported recovery report" }).waitFor();
    if (!await exact.isVisible() || writes !== 0) throw new Error("report inspection replaced good evidence or sent a write");
    await page.setViewportSize({ width: 390, height: 844 });
    if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth))
      throw new Error("recovery report overflows the narrow viewport");
    return "Native report displayed separately from live status; malformed report refused locally";
  } finally {
    page.off("request", observe);
  }
}
