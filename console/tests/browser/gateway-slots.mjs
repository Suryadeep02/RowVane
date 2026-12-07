async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback gateway.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const writer = page.getByRole("region", { name: "Browser writer" });
  await button("Enable writes in this tab").click();
  await writer.getByText("Client Browser · Slot 1 · Confirmed sequence 0", { exact: true }).waitFor();
  await button("Use revenue query").click();
  await button("Validate SQL").click();
  await page.getByText("Bound plan at commit 3", { exact: true }).waitFor();
  await button("Register view").click();
  await page.locator(".result").getByText("Commit 4 · Generation 1", { exact: true }).waitFor();
  const sent = page.waitForRequest((request) => request.url() === origin + "/api/v1/clients/1/submissions");
  await page.getByLabel("Revenue sample batch").selectOption("0");
  await button("Preview sample batch").click();
  await button("Submit batch").click();
  const original = await sent;
  const authorization = await original.headerValue("authorization");
  const originalBody = original.postDataJSON();
  await writer.getByText("Submission 1 committed at 5.", { exact: true }).waitFor();
  await writer.getByText("Manage client slots", { exact: true }).click();
  await writer.getByText("Browser · Slot 1 · Generation 1 · Active", { exact: true }).waitFor();
  if (await button("Retire client").isEnabled()) throw new Error("An unacknowledged receipt allowed retirement.");
  await button("Acknowledge result").click();
  await button("Refresh client slots").click();
  await button("Retire client").click();
  await writer.getByText("Browser · Slot 1 · Generation 1 · Retired", { exact: true }).waitFor();
  await page.locator(".result").getByText("Commit 5 · Generation 1", { exact: true }).waitFor();
  if (await button("Submit batch").count() && await button("Submit batch").isEnabled()) throw new Error("The retired writer remained enabled.");

  const activationEndpoint = origin + "/api/v1/clients/1/activate";
  let firstOperation;
  await page.route(activationEndpoint, async (route) => {
    firstOperation = route.request().postDataJSON().operation_id;
    const response = await route.fetch();
    if (!response.ok() || (await response.json()).generation !== "2") throw new Error("Activation did not persist.");
    await route.abort("connectionreset");
  }, { times: 1 });
  await button("Activate next generation").click();
  await writer.getByRole("alert").getByText("The local engine is unavailable.", { exact: true }).waitFor();
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.getByLabel("Session capability").fill(authorization.slice("Bearer ".length));
  const activation = page.waitForRequest((request) => request.url() === activationEndpoint);
  await button("Connect").press("Enter");
  await button("Open workspace").press("Enter");
  if ((await activation).postDataJSON().operation_id !== firstOperation) throw new Error("Reload used a new activation identity.");
  await writer.getByText("Client Browser · Slot 1 · Confirmed sequence 0", { exact: true }).waitFor();
  const late = await page.request.post(origin + "/api/v1/clients/1/submissions", { headers: { authorization }, data: originalBody });
  if (late.status() !== 409 || (await late.json()).error.code !== "CLIENT_GENERATION_STALE") {
    throw new Error("The old generation could still submit work.");
  }
  await page.getByLabel("Revenue sample batch").selectOption("1");
  await button("Preview sample batch").click();
  await button("Submit batch").click();
  await writer.getByText("Submission 1 committed at 6.", { exact: true }).waitFor();
  const inventory = await page.request.get(origin + "/api/v1/client-slots", { headers: { authorization } });
  const { slots } = await inventory.json();
  if (!inventory.ok() || slots.length !== 1 || slots[0].generation !== "2" || slots[0].high_water !== "1") {
    throw new Error("Slot reuse created a second client or advanced the wrong generation.");
  }
  return "Retired one client, recovered its next-generation activation and rejected a delayed old-generation submission";
}
