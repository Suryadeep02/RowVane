async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback gateway.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Enable writes in this tab").click();
  await page.getByText("Client Browser · Slot 1 · Confirmed sequence 0", { exact: true }).waitFor();
  await button("Use revenue query").click();
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 3", { exact: true }).waitFor();
  await button("Register view").click();
  await page.locator(".result").getByText("Commit 4 · Generation 1", { exact: true }).waitFor();
  const endpoint = "**/api/v1/clients/1/submissions";
  await page.route(endpoint, async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    if (!response.ok() || (await response.json()).state !== "accepted") throw new Error("The owned gateway did not accept the sample.");
    await route.abort("connectionreset");
  }, { times: 1 });
  await page.getByLabel("Revenue sample batch").selectOption("0");
  await button("Preview sample batch").click();
  await button("Submit batch").click();
  await page.getByText("The outcome of submission 1 is unknown.", { exact: true }).waitFor();
  await button("Reconnect session").click();
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor();
  return "Gateway accepted the batch before its browser response was lost";
}
