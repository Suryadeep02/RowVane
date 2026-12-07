async (page) => {
  if (new URL(page.url()).hostname !== "127.0.0.1")
    throw new Error("Use a disposable numeric-loopback RowVane sample.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Connect").click();
  await page.getByRole("heading", { name: "Reconnect to this engine" }).waitFor({ state: "hidden" });
  await page.getByText("1 of 64 producer slots in use.", { exact: true }).waitFor();
  const operation = await page.evaluate(() => document.body.dataset.pendingOperation);
  const reply = page.waitForResponse((response) => response.url().endsWith("/api/v1/catalog/view-builds"));
  await button("Retry exact view operation").click();
  const receipt = await (await reply).json();
  if (!receipt.replayed_receipt || receipt.operation_id !== operation || receipt.commit_id !== "4")
    throw new Error("The rotated session did not resolve the original build receipt.");
  await page.getByText("Generation 1 committed at 4.", { exact: true }).waitFor();
  return "Real daemon restart preserved the producer and the pending view operation identity.";
}
