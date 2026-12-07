async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1")
    throw new Error("Use a disposable numeric-loopback RowVane sample.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Enable writes in this tab").click();
  await page.getByText("1 of 64 producer slots in use.", { exact: true }).waitFor();
  await page.getByLabel("View name").fill("Reconnect count");
  await page.getByLabel("SQL draft").fill("SELECT COUNT(*) AS n FROM orders");
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 3", { exact: true }).waitFor();
  const endpoint = "**/api/v1/catalog/view-builds";
  await page.route(endpoint, async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    const receipt = await response.json();
    if (response.status() !== 200 || receipt.commit_id !== "4") throw new Error("The owned build did not commit.");
    await page.evaluate((id) => { document.body.dataset.pendingOperation = id; }, receipt.operation_id);
    await route.abort("connectionreset");
  });
  await button("Build view from loaded data").click();
  await button("Retry exact view operation").waitFor();
  await page.unroute(endpoint);
  await button("Reconnect session").click();
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor();
  return "Build committed at cut 4 with its browser reply dropped.";
}
