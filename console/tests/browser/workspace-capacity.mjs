async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const panel = page.getByRole("region", { name: "Workspace capacity" });
  const stateMeter = panel.getByRole("meter", { name: "Estimated state" });
  const walMeter = panel.getByRole("meter", { name: "Active WAL" });
  const statusUrl = origin + "/api/v1/status";
  const counts = new Intl.NumberFormat("en-US");
  const decimal = (text) => counts.format(BigInt(text));

  const authenticated = page.waitForRequest((request) => request.url() === statusUrl);
  await button("Refresh").click();
  const authorization = await (await authenticated).headerValue("authorization");
  const requestStatus = async () => {
    const response = await page.request.get(statusUrl, { headers: { authorization } });
    if (!response.ok()) throw new Error("Capacity status was unavailable.");
    return response.json();
  };
  const expectCapacity = async (status) => {
    const { usage, limits, checkpoint } = status;
    await panel.getByText(`Published commit ${status.published_commit} · WAL generation ${checkpoint.generation}`, { exact: true }).waitFor();
    for (const [meter, used, budget] of [
      [stateMeter, usage.estimated_state_bytes, limits.max_state_bytes],
      [walMeter, usage.active_wal_bytes, limits.max_wal_bytes],
    ]) {
      const description = `${decimal(used)} of ${decimal(budget)} bytes`;
      await panel.getByText(description, { exact: true }).waitFor();
      if (await meter.getAttribute("aria-valuetext") !== description) {
        throw new Error("The meter's accessible description disagrees with the observed bytes.");
      }
      const amount = BigInt(used);
      const ceiling = BigInt(budget);
      const filled = amount < ceiling ? amount : ceiling;
      if (await meter.getAttribute("value") !== (filled * 1000n / ceiling).toString()) {
        throw new Error("The meter disagrees with the observed utilization.");
      }
    }
  };
  const initial = await requestStatus();
  await expectCapacity(initial);

  await button("Open workspace").click();
  await button("Enable writes in this tab").click();
  const batch = page.getByRole("heading", { name: "Batch composer" }).locator("..");
  await batch.getByLabel("id int64", { exact: false }).fill("9007199254740993");
  await batch.getByLabel("note text", { exact: false }).fill("capacity fixture after write");
  await button("Add operation to preview").click();
  const committed = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/transactions" && reply.request().method() === "POST");
  await button("Submit batch").click();
  const receipt = await (await committed).json();
  await page.getByText(`Last confirmed write committed at ${receipt.commit_id} and changed 1 source keys.`, { exact: true }).waitFor();
  await button("Overview").click();
  await button("Refresh").click();
  const grown = await requestStatus();
  if (grown.published_commit !== receipt.commit_id ||
      BigInt(grown.usage.active_wal_bytes) <= BigInt(initial.usage.active_wal_bytes)) {
    throw new Error("The real write did not advance the status and WAL usage.");
  }
  await expectCapacity(grown);

  const checkpoint = await page.request.post(origin + "/api/v1/admin/checkpoints", { headers: { authorization }, data: {} });
  if (!checkpoint.ok()) throw new Error(`The native checkpoint request was refused (${checkpoint.status()}).`);
  const rotated = await requestStatus();
  if (rotated.published_commit !== grown.published_commit ||
      rotated.checkpoint.generation === grown.checkpoint.generation ||
      BigInt(rotated.usage.active_wal_bytes) >= BigInt(grown.usage.active_wal_bytes)) {
    throw new Error("Checkpoint should rotate the reported journal while retaining the same published cut.");
  }
  await button("Refresh").click();
  await expectCapacity(rotated);

  await page.setViewportSize({ width: 390, height: 844 });
  await expectCapacity(rotated);
  const compact = await panel.boundingBox();
  if (!compact || compact.x < 0 || compact.x + compact.width > 391) {
    throw new Error("The capacity panel overflows the narrow workspace.");
  }

  const mockOnce = (update) => page.route(statusUrl, async (route) => {
    const current = await route.fetch({ maxRedirects: 0 });
    const json = update(await current.json());
    await route.fulfill({ response: current, json });
  }, { times: 1 });
  await mockOnce((status) => ({
    ...status,
    usage: { ...status.usage, active_wal_bytes: "18446744073709551615" },
    limits: { ...status.limits, max_wal_bytes: "0" },
  }));
  await button("Refresh").click();
  await walMeter.waitFor();
  await panel.getByText(`${decimal("18446744073709551615")} bytes over limit`, { exact: true }).waitFor();
  if (await walMeter.getAttribute("value") !== "1000") throw new Error("The display did not bound the meter at its maximum.");

  await mockOnce((status) => ({ ...status, usage: { ...status.usage, estimated_state_bytes: "01" } }));
  await button("Refresh").click();
  await page.getByRole("alert").getByText(/did not match this console’s expected format/i).waitFor();
  if (!await panel.isVisible()) throw new Error("A bad refresh silently discarded the last valid observation.");

  await mockOnce((status) => ({
    ...status,
    capabilities: status.capabilities.filter((capability) => capability !== "workspace_capacity"),
    usage: { registered_producers: status.usage.registered_producers },
  }));
  await button("Refresh").click();
  await panel.waitFor({ state: "hidden" });
  await button("Refresh").click();
  await expectCapacity(rotated);
  return "Exact capacity meters followed a write and checkpoint, fit at 390px, and handled over-limit, malformed, and older status";
}
