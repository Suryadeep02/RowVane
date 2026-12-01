async (page) => {
  if (!["127.0.0.1", "[::1]"].includes(new URL(page.url()).hostname))
    throw new Error("Use a disposable numeric-loopback RowVane sample.");
  page.setDefaultTimeout(6_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.getByText("No materialized query yet.", { exact: true }).waitFor();
  await button("Use revenue query").click();
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 2", { exact: true }).waitFor();
  await button("Enable writes in this tab").click();
  await page.getByText("1 of 64 producer slots in use.", { exact: true }).waitFor();
  await button("Register view").click();
  await page.locator(".result").getByText("Commit 4 · Generation 1", { exact: true }).waitFor();
  await page.getByLabel("View name").fill("new_count");
  await page.getByLabel("SQL draft").fill("SELECT COUNT(*) AS n FROM orders");
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 4", { exact: true }).waitFor();
  const endpoint = "**/api/v1/catalog/views";
  await page.route(endpoint, async (route) => {
    const input = route.request().postDataJSON();
    await page.evaluate((id) => { document.body.dataset.pendingView = id; }, input.view_id);
    await route.abort("connectionreset");
  });
  await button("Register view").click();
  await button("Retry exact registration").waitFor();
  await page.getByText(/^Pending view /).waitFor();
  await page.unroute(endpoint);
  await button("Reconnect session").click();
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor();
  await page.locator(".result").getByText("Commit 4 · Generation 1", { exact: true }).waitFor();
}
