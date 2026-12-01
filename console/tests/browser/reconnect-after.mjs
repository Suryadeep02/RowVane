async (page) => {
  if (!["127.0.0.1", "[::1]"].includes(new URL(page.url()).hostname))
    throw new Error("Use a disposable numeric-loopback RowVane sample.");
  page.setDefaultTimeout(6_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Connect").click();
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor({ state: "hidden" });
  await page.locator(".result").getByText("Commit 4 · Generation 1", { exact: true }).waitFor();
  await page.getByText("1 of 64 producer slots in use.", { exact: true }).waitFor();
  if (await page.getByLabel("SQL draft").inputValue() !== "SELECT COUNT(*) AS n FROM orders")
    throw new Error("reconnect dropped the SQL draft");
  if (await page.getByLabel("View name").inputValue() !== "new_count")
    throw new Error("reconnect dropped the view registration name");
  const expected = await page.evaluate(() => document.body.dataset.pendingView);
  const retry = page.waitForRequest((request) =>
    request.url().endsWith("/api/v1/catalog/views") && request.method() === "POST");
  await button("Retry exact registration").click();
  if ((await retry).postDataJSON().view_id !== expected) throw new Error("reconnect changed the durable view identity");
  await page.getByText("View registered at commit 5.", { exact: true }).waitFor();
  await page.locator(".result").getByText("Commit 5 · Generation 1", { exact: true }).waitFor();

  const endpoint = "**/api/v1/catalog/views";
  await page.getByLabel("View name").fill("verified_count");
  await page.getByLabel("SQL draft").fill("SELECT COUNT(*) AS verified FROM orders");
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 5", { exact: true }).waitFor();
  let verifiedPosts = 0;
  await page.route(endpoint, async (route) => {
    verifiedPosts++;
    const response = await route.fetch({ maxRedirects: 0 });
    if (response.status() === 200) await route.abort("connectionreset");
    else await route.fulfill({ response });
  });
  await button("Register view").click();
  await button("Retry exact registration").waitFor();
  await button("Check registration").click();
  await page.getByText("Registration confirmed in the catalog at commit 6.", { exact: true }).waitFor();
  await page.locator(".result").getByText("Commit 6 · Generation 1", { exact: true }).waitFor();
  if (verifiedPosts !== 1) throw new Error("catalog reconciliation sent a duplicate registration");
  await page.unroute(endpoint);

  await page.getByLabel("View name").fill("another_count");
  await page.getByLabel("SQL draft").fill("SELECT COUNT(*) AS other FROM orders");
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 6", { exact: true }).waitFor();
  let refusedId;
  await page.route(endpoint, (route) => {
    refusedId = route.request().postDataJSON().view_id;
    return route.abort("connectionreset");
  });
  await button("Register view").click();
  await button("Retry exact registration").waitFor();
  await page.unroute(endpoint);
  await page.getByLabel("Revenue sample batch").selectOption("0");
  await button("Preview sample batch").click();
  await button("Submit batch").click();
  await page.getByText(/^Last confirmed write committed at 7 /).waitFor();
  await page.locator(".result").getByText("Commit 7 · Generation 1", { exact: true }).waitFor();
  await button("Retry exact registration").click();
  await page.getByRole("alert").filter({ hasText: "VIEW_REQUIRES_EMPTY_INPUT" }).waitFor();
  if (!(await button("Release pending registration").count())) throw new Error("permanent refusal locked the SQL draft");
  await button("Check registration").click();
  await page.getByText(/^The current catalog has no matching registration/).waitFor();
  await button("Release pending registration").click();
  if (!(await page.getByLabel("SQL draft").isEditable())) throw new Error("released draft remained locked");
  const finalRetry = page.waitForRequest((request) =>
    request.url().endsWith("/api/v1/catalog/views") && request.method() === "POST");
  await button("Retry released registration").click();
  if ((await finalRetry).postDataJSON().view_id !== refusedId) throw new Error("releasing a draft changed its identity");
  await page.getByRole("alert").filter({ hasText: "VIEW_REQUIRES_EMPTY_INPUT" }).waitFor();
  return "Rotated capability preserved the SQL draft, last result, producer and exact view registration; permanent refusal released safely";
}
