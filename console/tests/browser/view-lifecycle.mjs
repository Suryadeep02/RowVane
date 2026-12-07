async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1")
    throw new Error("Use a disposable numeric-loopback RowVane sample.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const result = page.locator(".result");
  async function count(cut, generation, expected) {
    await result.getByText(`Commit ${cut} · Generation ${generation}`, { exact: true }).waitFor();
    const rows = await result.locator("tbody tr").evaluateAll((items) =>
      items.map((row) => Array.from(row.querySelectorAll("td"), (cell) => cell.innerText)));
    if (JSON.stringify(rows) !== JSON.stringify([[expected, "1"]]))
      throw new Error("Unexpected complete result: " + JSON.stringify(rows));
  }
  await button("Use revenue query").click();
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 2", { exact: true }).waitFor();
  await button("Enable writes in this tab").click();
  await page.getByText("Confirmed sequence 0.", { exact: true }).waitFor();
  await button("Register view").click();
  await result.getByText("Commit 4 · Generation 1", { exact: true }).waitFor();
  await page.getByLabel("Revenue sample batch").selectOption("0");
  await button("Preview sample batch").click();
  await button("Submit batch").click();
  await result.getByText("Commit 5 · Generation 1", { exact: true }).waitFor();
  await page.getByLabel("View name").fill("Order count");
  await page.getByLabel("SQL draft").fill("SELECT COUNT(*) AS n FROM orders");
  await button("Validate SQL").click();
  await page.getByText(/Input rows 6\. Upper bound before filters 6\./).waitFor();
  await button("Build view from loaded data").click();
  await count("6", "1", "6");
  if (await page.getByLabel("Materialized view").locator("option:checked").innerText() !== "Order count")
    throw new Error("The built view was not selected.");

  const origin = new URL(page.url()).origin;
  const authorized = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const capability = (await (await authorized).headerValue("authorization")).slice("Bearer ".length);
  const peer = await page.context().newPage();
  await peer.goto(origin);
  await peer.getByLabel("Session capability").fill(capability);
  await peer.getByRole("button", { name: "Connect", exact: true }).click();
  await peer.getByRole("button", { name: "Open workspace", exact: true }).click();
  await peer.getByLabel("Materialized view").selectOption({ label: "Order count" });
  await peer.locator(".result").getByText("Commit 6 · Generation 1", { exact: true }).waitFor();

  await page.getByLabel("SQL draft").fill("SELECT COUNT(amount_minor) AS priced FROM orders");
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 6", { exact: true }).waitFor();
  let body;
  let replies = 0;
  const endpoint = "**/api/v1/catalog/view-replacements";
  await page.route(endpoint, async (route) => {
    const requestBody = route.request().postData();
    const response = await route.fetch({ maxRedirects: 0 });
    if (response.status() !== 200) {
      await route.fulfill({ response });
      return;
    }
    const receipt = await response.json();
    if (++replies === 1) {
      if (receipt.commit_id !== "7" || receipt.generation !== "2" || receipt.replayed_receipt)
        throw new Error("The first replacement was not published once.");
      body = requestBody;
      await route.abort("connectionreset");
    } else {
      if (!body || body !== requestBody || receipt.commit_id !== "7" || !receipt.replayed_receipt)
        throw new Error("The browser retry did not keep the exact durable identity.");
      await route.fulfill({ response });
    }
  });
  await button("Replace Order count generation 1").click();
  await page.getByRole("alert").filter({ hasText: "View operation outcome is unknown" }).waitFor();
  await peer.locator(".result").getByText("Commit 7 · Generation 2", { exact: true }).waitFor();
  await peer.locator(".result").getByRole("columnheader", { name: /priced/ }).waitFor();
  await peer.getByRole("button", { name: "Trace", exact: true }).click();
  await peer.getByText("Receiving live commits", { exact: true }).waitFor();
  await peer.close();
  await button("Retry exact view operation").click();
  await page.getByText("Generation 2 committed at 7.", { exact: true }).waitFor();
  await count("7", "2", "5");
  if (replies !== 2) throw new Error("Unexpected replacement request count.");
  await page.unroute(endpoint);
  return "Loaded-data build, atomic replacement and exact lost-reply retry passed.";
}
