async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an owned numeric-loopback fixture.");
  page.setDefaultTimeout(6_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const writer = page.locator(".writer-panel");
  await button("Enable writes in this tab").click();
  await writer.getByText("Confirmed sequence 0.", { exact: true }).waitFor();
  await writer.getByText("1 of 64 producer slots in use.", { exact: true }).waitFor();
  await button("Refresh").and(page.locator('[aria-disabled="false"]')).waitFor();
  const authorization = page.waitForRequest(origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const capability = (await (await authorization).headerValue("authorization")).slice("Bearer ".length);
  let registrations = 0;
  const observe = (request) => {
    if (request.method() === "POST" && request.url() === origin + "/api/v1/producers") registrations++;
  };
  page.on("request", observe);
  try {
    for (let reload = 0; reload < 100; reload++) {
      await page.reload({ waitUntil: "domcontentloaded" });
      await page.getByLabel("Session capability").fill(capability);
      await button("Connect").press("Enter");
      await button("Open workspace").press("Enter");
      await writer.getByText("Confirmed sequence 0.", { exact: true }).waitFor();
      await writer.getByText("1 of 64 producer slots in use.", { exact: true }).waitFor();
    }
    if (registrations !== 0) throw new Error("Producer registration grew during reloads");
  } finally {
    page.off("request", observe);
  }
  return "100 reloads retained one producer without additional registration";
}
