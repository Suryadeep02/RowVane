async (page) => {
  if (!["127.0.0.1", "[::1]"].includes(new URL(page.url()).hostname))
    throw new Error("Use a disposable numeric-loopback RowVane sample.");
  page.setDefaultTimeout(6_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const result = page.locator(".result");
  const writer = page.locator(".writer-panel");
  const edits = [
    [["Business", "20000", "2", "1"], ["Retail", "20000", "3", "3"]],
    [["Business", "20000", "2", "1"], ["Retail", "21500", "3", "3"]],
    [["Business", "36500", "4", "3"], ["Retail", "5000", "1", "1"]],
    [["Business", "16500", "3", "2"], ["Retail", "5000", "1", "1"]],
    [["Business", "22500", "4", "3"]],
    [["Business", "29500", "5", "4"]],
  ];
  const normal = (lines) => lines.map(([name, ...values]) => [JSON.stringify(name), ...values, "1"]);
  async function expected(step) {
    const commit = String(5 + step);
    await result.getByText("Commit " + commit + " · Generation 1", { exact: true }).waitFor();
    const actual = await result.locator("tbody tr").evaluateAll((rows) =>
      rows.map((row) => Array.from(row.querySelectorAll("td"), (cell) => cell.innerText)));
    if (JSON.stringify(actual) !== JSON.stringify(normal(edits[step])))
      throw new Error("S" + step + " result did not match the fixture: " + JSON.stringify(actual));
  }
  async function preview(step) {
    await page.getByLabel("Revenue sample batch").selectOption(String(step));
    await button("Preview sample batch").click();
    await page.getByRole("heading", { name: "Batch preview" }).waitFor();
  }

  await page.getByText("No materialized query yet.", { exact: true }).waitFor();
  await page.getByLabel("SQL draft").fill("SELECT absent FROM orders");
  await button("Validate SQL").click();
  await page.getByRole("alert").filter({ hasText: "UNKNOWN_COLUMN" }).waitFor();
  await button("Use revenue query").click();
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 2", { exact: true }).waitFor();
  await button("Enable writes in this tab").click();
  await writer.getByText("Confirmed sequence 0.", { exact: true }).waitFor();
  await writer.getByText("1 of 64 producer slots in use.", { exact: true }).waitFor();
  await preview(0);
  if (await button("Submit batch").isEnabled()) throw new Error("the sample can be submitted before registering its view");
  await button("Clear preview").click();
  await button("Register view").click();
  await result.getByText("Commit 4 · Generation 1", { exact: true }).waitFor();
  await result.getByText("No rows.", { exact: true }).waitFor();
  await preview(0);
  await button("Submit batch").click();
  await expected(0);

  const origin = new URL(page.url()).origin;
  const auth = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const capability = (await (await auth).headerValue("authorization")).slice("Bearer ".length);
  const peer = await page.context().newPage();
  try {
    await peer.goto(origin);
    await peer.getByLabel("Session capability").fill(capability);
    await peer.getByRole("button", { name: "Connect", exact: true }).click();
    await peer.getByRole("button", { name: "Open workspace", exact: true }).click();
    await peer.getByText("Another tab holds this writer. This tab can still inspect the engine.", { exact: true }).waitFor();
    await peer.getByText(JSON.stringify("Business"), { exact: true }).waitFor();
    if (await peer.getByRole("button", { name: "Register view", exact: true }).isEnabled()) throw new Error("second tab can write");
  } finally {
    await peer.close();
  }

  const snapshotEndpoint = "**/api/v1/views/*/snapshot";
  await page.route(snapshotEndpoint, (route) => route.fulfill({
    status: 413, contentType: "application/json",
    body: JSON.stringify({ error: { code: "SNAPSHOT_LIMIT", message: "fixture limit", retryable: false } }),
  }));
  await preview(1);
  await button("Submit batch").click();
  await writer.getByText(/^Last confirmed write committed at 6 /).waitFor();
  await page.getByRole("alert").filter({ hasText: "whole snapshot limit" }).waitFor();
  await expected(0);
  await preview(2);
  if (!await page.getByLabel("Require expected commit 6").isVisible())
    throw new Error("stale result pinned the batch to its older expected commit");
  await button("Clear preview").click();
  await page.unroute(snapshotEndpoint);
  await button("Refresh").click();
  await expected(1);

  const endpoint = "**/api/v1/transactions";
  let signal;
  const admitted = new Promise((resolve) => { signal = resolve; });
  let release;
  const delay = new Promise((resolve) => { release = resolve; });
  await page.route(endpoint, async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    signal(response.status());
    await delay;
    await route.abort("connectionreset").catch(() => {});
  });
  await preview(2);
  await button("Submit batch").click();
  const accepted = await Promise.race([admitted, new Promise((resolve) => setTimeout(() => resolve(0), 5000))]);
  if (accepted !== 200) throw new Error("the owned daemon did not commit the intercepted request");
  await button("Stop waiting").press("Enter");
  await writer.getByText(/Outcome unknown for sequence 3/).waitFor();
  await expected(1);
  const storage = await page.evaluate(() => Object.values(localStorage).map((record) => JSON.parse(record)));
  if (storage.length !== 1 || storage[0].pending.sequence !== "3" ||
      Object.keys(storage[0].pending).sort().join(",") !== "request_sha256,sequence")
    throw new Error("pending metadata was not preserved without payload");
  release();
  await page.unroute(endpoint);
  await button("Check outcome").click();
  await expected(2);
  await page.getByRole("heading", { name: "Batch preview" }).waitFor({ state: "hidden" });

  const producer = await writer.getByText(/^Producer [0-9a-f-]{36}$/).textContent();
  let droppedPosts = 0;
  await page.route(endpoint, async (route) => {
    droppedPosts++;
    const response = await route.fetch({ maxRedirects: 0 });
    if (response.status() === 200) await route.abort("connectionreset");
    else await route.fulfill({ response });
  });
  await preview(3);
  await button("Submit batch").click();
  await writer.getByText(/Outcome unknown for sequence 4/).waitFor();
  await page.reload();
  await page.getByLabel("Session capability").fill(capability);
  await button("Connect").click();
  await button("Open workspace").click();
  await writer.getByText("Confirmed sequence 4.", { exact: true }).waitFor();
  await writer.getByText(producer, { exact: true }).waitFor();
  await expected(3);
  if (droppedPosts !== 1) throw new Error("reload sent a duplicate mutation");
  await page.unroute(endpoint);

  for (const step of [4, 5]) {
    await preview(step);
    await button("Submit batch").click();
    await expected(step);
  }
  await page.setViewportSize({ width: 390, height: 844 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  const over = await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth);
  if (over) throw new Error("workspace overflows narrow viewport");
  await page.getByLabel("Source table").selectOption({ label: "orders" });
  await page.getByLabel("id int64", { exact: true }).fill("9223372036854775807");
  await page.getByLabel("customer_id int64", { exact: true }).fill("1");
  await page.getByLabel("Set amount_minor to NULL").check();
  await button("Add operation to preview").click();
  await page.locator(".batch-preview").getByText(/9223372036854775807.*"value":null/).waitFor();
  await page.setViewportSize({ width: 800, height: 900 });
  await page.evaluate(() => { document.documentElement.style.zoom = "200%"; });
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth))
    throw new Error("workspace overflows at 200% zoom");
  await button("Submit batch").waitFor();
  await page.evaluate(() => { document.documentElement.style.zoom = "100%"; });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.screenshot({ path: "output/playwright/a9b-revenue.png", fullPage: true });
  return "S0–S5 matched, one writer across tabs, stop waiting and reload resolved writes without resending";
}
