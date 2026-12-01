async (page) => {
  if (!["127.0.0.1", "[::1]"].includes(new URL(page.url()).hostname))
    throw new Error("Use a disposable numeric-loopback RowVane sample.");
  page.setDefaultTimeout(6_000);
  const origin = new URL(page.url()).origin;
  const button = (name) => page.getByRole("button", { name, exact: true });
  const statusPath = origin + "/api/v1/status";
  const auth = page.waitForRequest((request) => request.url() === statusPath);
  await button("Refresh").click();
  const capability = (await (await auth).headerValue("authorization")).slice("Bearer ".length);
  const streamPath = (url) => url.pathname === "/api/v1/events";
  await page.route(streamPath, (route) => route.fulfill({
    status: 409, contentType: "application/json",
    body: JSON.stringify({ error: { code: "RESNAPSHOT_REQUIRED" } }),
  }), { times: 1 });
  await page.reload();
  await page.getByLabel("Session capability").fill(capability);
  await button("Connect").click();
  await button("Trace").click();
  await page.getByText("The trace cursor expired or skipped an event.", { exact: true }).waitFor();

  let entered;
  let release;
  let settled;
  const held = new Promise((resolve) => { entered = resolve; });
  const delayed = new Promise((resolve) => { release = resolve; });
  const delivered = new Promise((resolve) => { settled = resolve; });
  await page.route(statusPath, async (route) => {
    entered();
    await delayed;
    await route.fulfill({ status: 401, contentType: "application/json", body: "{}" }).catch(() => {});
    settled();
  }, { times: 1 });
  await button("Restart trace at current commit").click();
  await held;
  try {
    await button("Reconnect session").click();
    await page.getByLabel("Session capability").fill(capability);
    await button("Connect").click();
    await page.getByText("Receiving live commits", { exact: true }).waitFor();
  } finally {
    release();
  }
  await delivered;
  await new Promise((resolve) => setTimeout(resolve, 150));
  if (!await page.getByText("Receiving live commits", { exact: true }).isVisible())
    throw new Error("an old restart response replaced the newer trace status");
  return "A late restart response could not overwrite the re-authenticated trace";
}
