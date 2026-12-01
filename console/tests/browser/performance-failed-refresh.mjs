async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an owned recovery lab.");
  await page.locator(".result").getByText("Commit 6 · Generation 1", { exact: true }).waitFor();
  await page.route(origin + "/api/v1/views/33333333-3333-4333-8333-333333333333/snapshot", (route) => route.fulfill({
    status: 503, contentType: "application/json",
    body: JSON.stringify({ error: { code: "NOT_READY", message: "fixture refresh failure", retryable: true } }),
  }));
  return "Installed a disposable failing snapshot response for the next refresh";
}
