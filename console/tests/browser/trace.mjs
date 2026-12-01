async (page) => {
  if (!["127.0.0.1", "[::1]"].includes(new URL(page.url()).hostname))
    throw new Error("Use a disposable numeric-loopback RowVane sample.");
  page.setDefaultTimeout(6_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const go = (name) => page.getByRole("navigation", { name: "Workspace" }).getByRole("button", { name, exact: true }).click();
  const details = page.getByRole("region", { name: "Selected commit" });
  const result = page.locator(".result");

  await go("Trace");
  await page.getByText("Receiving live commits", { exact: true }).waitFor();
  await go("Workspace");
  await page.getByText("No materialized query yet.", { exact: true }).waitFor();
  await button("Use revenue query").click();
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 2", { exact: true }).waitFor();
  await button("Enable writes in this tab").click();
  await page.getByText("1 of 64 producer slots in use.", { exact: true }).waitFor();
  await button("Register view").click();
  await result.getByText("Commit 4 · Generation 1", { exact: true }).waitFor();
  await button("Preview sample batch").click();
  await button("Submit batch").click();
  await result.getByText("Commit 5 · Generation 1", { exact: true }).waitFor();

  await go("Trace");
  await button("Commit 5 · Data batch committed").press("Enter");
  await details.getByRole("heading", { name: "Commit 5" }).waitFor();
  const fields = await details.locator("dl > div").evaluateAll((pairs) => Object.fromEntries(pairs.map(
    (pair) => [pair.querySelector("dt").textContent, pair.querySelector("dd").textContent]
  )));
  if (fields["Input operations"] !== "9" || fields["Changed source keys"] !== "9" ||
      BigInt(fields["Charged work units"]) <= 0n ||
      BigInt(fields.Synchronized.split(" ")[0]) > BigInt(fields.Published.split(" ")[0]))
    throw new Error("live commit detail disagrees with the accepted sample");
  await page.getByText("Display paused. The daemon continues processing.", { exact: true }).waitFor();

  await go("Workspace");
  await page.getByLabel("Revenue sample batch").selectOption("1");
  await button("Preview sample batch").click();
  await button("Submit batch").click();
  await result.getByText("Commit 6 · Generation 1", { exact: true }).waitFor();
  await go("Trace");
  await button("Show new commits").waitFor();
  await details.getByRole("heading", { name: "Commit 5" }).waitFor();
  if (await button("Commit 6 · Data batch committed").count()) throw new Error("paused display replaced its cut");
  await button("Show new commits").press("Enter");
  await button("Commit 6 · Data batch committed").waitFor();
  await details.getByRole("heading", { name: "Commit 5" }).waitFor();

  const stream = (url) => url.pathname === "/api/v1/events" && url.searchParams.get("after") === "4";
  const nextConnection = page.waitForRequest((request) => stream(new URL(request.url())), { timeout: 40_000 });
  await page.route(stream, (route) => route.fulfill({
    status: 409, contentType: "application/json",
    body: JSON.stringify({ error: { code: "RESNAPSHOT_REQUIRED", message: "fixture gap", retryable: false } }),
  }));
  await nextConnection;
  await page.getByText("The trace cursor expired or skipped an event.", { exact: true }).waitFor();
  await details.getByRole("heading", { name: "Commit 5" }).waitFor();
  await page.unroute(stream);
  await button("Restart trace at current commit").press("Enter");
  await page.getByText("Receiving live commits", { exact: true }).waitFor();
  await page.getByText("No commits observed in this display window.", { exact: true }).waitFor();

  await go("Workspace");
  await page.getByLabel("Revenue sample batch").selectOption("2");
  await button("Preview sample batch").click();
  await button("Submit batch").click();
  await result.getByText("Commit 7 · Generation 1", { exact: true }).waitFor();
  await go("Trace");
  await button("Commit 7 · Data batch committed").press("Enter");
  await details.getByRole("heading", { name: "Commit 7" }).waitFor();
  const origin = new URL(page.url()).origin;
  const auth = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const authorization = await (await auth).headerValue("authorization");
  const focused = button("Commit 7 · Data batch committed");
  await focused.focus();
  const producer_id = "22222222-2222-4222-8222-222222222220";
  const post = async (path, data) => {
    const response = await page.request.post(origin + "/api/v1/" + path, {
      headers: { Authorization: authorization, "X-RowVane-API-Major": "1" }, data,
    });
    if (response.status() !== 200) throw new Error("fixture writer refused a trace-buffer observation");
  };
  await post("producers", { producer_id, definition: { label: "Trace buffer fixture" } });
  for (let sequence = 1; sequence <= 129; sequence++) {
    await post("transactions", { producer_id, sequence: String(sequence), mutations: [] });
  }
  await page.getByText(/older .*observations expired in this tab/).waitFor();
  if (!await focused.isVisible() || !await focused.evaluate((element) => document.activeElement === element))
    throw new Error("collecting later commits removed the paused focus");
  await page.setViewportSize({ width: 390, height: 844 });
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth))
    throw new Error("trace panel overflows narrow view");
  return "Live metrics, paused selection, timed reconnect and explicit gap recovery passed";
}
