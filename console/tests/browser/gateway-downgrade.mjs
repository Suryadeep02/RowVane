async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback gateway.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Connect").press("Enter");
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor({ state: "hidden" }).catch(async (error) => {
    const message = await page.locator("#connection-error").allTextContents();
    throw new Error(`Could not connect to the daemon without the gateway. ${message.join(" ")}`, { cause: error });
  });
  await page.getByText("Reconnect with the original delivery gateway to resume writes for this client.", { exact: true }).waitFor();
  if (await button("Enable writes in this tab").count() || await button("Submit batch").count()) {
    throw new Error("Browser fell back to a different writer with a gateway submission pending.");
  }
  await page.locator(".result").getByText("Commit 5 · Generation 1", { exact: true }).waitFor();
  await button("Reconnect session").click();
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor();
  return "Read access continued while the delivery gateway was unavailable";
}
