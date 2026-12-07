async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback gateway.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Connect").press("Enter");
  await page.getByText("Submission 1 committed at 5.", { exact: true }).waitFor();
  await page.locator(".result").getByText("Commit 5 · Generation 1", { exact: true }).waitFor();
  await button("Acknowledge result").click();
  await page.getByText("Client Browser · Slot 1 · Confirmed sequence 1", { exact: true }).waitFor();
  return "Recovered the same client and receipt after a real daemon restart and capability rotation";
}
