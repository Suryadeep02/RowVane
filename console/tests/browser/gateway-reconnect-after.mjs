async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback gateway.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Connect").press("Enter");
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor({ state: "hidden" }).catch(async (error) => {
    const message = await page.locator("#connection-error").allTextContents();
    throw new Error(`Could not connect to the restarted engine. ${message.join(" ")}`, { cause: error });
  });
  try {
    await page.getByText("Submission 1 committed at 5.", { exact: true }).waitFor();
  } catch (error) {
    const writer = await page.getByRole("region", { name: "Browser writer" }).innerText();
    const alerts = await page.getByRole("alert").allTextContents();
    throw new Error(`Could not recover the pending receipt. ${writer} ${alerts.join(" ")}`, { cause: error });
  }
  await page.locator(".result").getByText("Commit 5 · Generation 1", { exact: true }).waitFor();
  await button("Acknowledge result").click();
  await page.getByText("Client Browser · Slot 1 · Confirmed sequence 1", { exact: true }).waitFor();
  return "Recovered the same client and receipt after a real daemon restart and capability rotation";
}
