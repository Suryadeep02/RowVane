async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback sample.");
  page.setDefaultTimeout(6_000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (n) => `763a652c-69df-4f05-9912-${String(n).padStart(12, "0")}`;
  const [table, source, , , view, operation, column] = [1, 2, 3, 4, 5, 6, 7].map(id);
  const root = origin + "/api/v1/";
  const writeRoute = root + "source-batches";
  await button("Workspace").click();
  const authenticated = page.waitForRequest((request) => request.url().startsWith(root));
  await button("Refresh").click();
  const headers = { Authorization: await (await authenticated).headerValue("authorization") };
  async function api(path, data) {
    const reply = data === undefined ? await page.request.get(root + path, { headers })
      : await page.request.post(root + path, { headers, data });
    if (!reply.ok()) throw new Error(path + " returned " + reply.status());
    return reply.json();
  }
  const batch = (partition, offset, revision, value, migrated = false) => ({
    source_id: source, epoch: "1", partition, offset, ...(migrated ? { schema_version: "2" } : {}),
    events: [{ revision, change: { op: "upsert",
      row: [{ type: "int64", value: "2" }, { type: "int64", value },
        ...(migrated ? [{ type: "bool", value: null }] : [])] } }],
  });
  await page.getByText(/Confirmed sequence 0(?:\.|$)/).waitFor();
  await button("Sources").click();
  await page.locator(".source-details > summary").filter({ hasText: /^(Saved orders|Source 763a652c)/ }).click();
  await button("Check a source batch").click();
  const panel = page.getByRole("region", { name: "Check a source batch", exact: true });
  const pending = page.getByRole("region", { name: "Pending source batch", exact: true });
  const check = panel.getByRole("button", { name: "Check batch", exact: true });
  const submit = panel.getByRole("button", { name: "Submit checked batch", exact: true });
  async function review(document) {
    await panel.getByLabel("Batch JSON file").setInputFiles({
      name: "batch.json", mimeType: "application/json", buffer: Buffer.from(JSON.stringify(document)),
    });
    await check.press("Enter");
    await panel.getByRole("region", { name: "Event outcomes", exact: true }).getByText("Applied", { exact: true }).waitFor();
  }

  await review(batch(0, "2", "2", "3917"));
  let competing;
  await page.route(writeRoute, async (route) => {
    competing = await api("source-batches", batch(1, "1", "3", "5510"));
    await route.fulfill({ response: await route.fetch() });
  }, { times: 1 });
  await submit.press("Enter");
  await panel.getByRole("region", { name: "Committed event outcomes", exact: true }).getByText("Stale", { exact: true }).waitFor();
  await panel.getByText("Partition 0 · Changed keys 0", { exact: true }).waitFor();
  const stalePosition = await api(`sources/${source}/partitions/0`);
  if (stalePosition.latest_receipt.outcomes[0] !== "stale" ||
      BigInt(stalePosition.latest_receipt.commit) <= BigInt(competing.receipt.commit)) {
    throw new Error("The actual receipt did not follow the competing change.");
  }

  await review(batch(0, "3", "4", "7790"));
  await page.route(writeRoute, (route) => route.abort("connectionreset"), { times: 1 });
  await submit.press("Enter");
  await panel.getByRole("alert").getByText(/outcome is unknown/).waitFor();
  const migrated = await api("catalog/migrations", { operation_id: operation, table_id: table, expected_schema_version: "1",
    column: { column_id: column, name: "active", type: "bool", nullable: true } });
  await pending.getByRole("button", { name: "Check batch receipt", exact: true }).click();
  await pending.getByRole("alert").getByText("Use the source epoch and schema shown in the current inventory.").waitFor();
  const atMigration = await api(`sources/${source}/partitions/0`);
  if (atMigration.high_water !== "2" || atMigration.schema_version !== "2" ||
      atMigration.published_commit !== migrated.published_commit) {
    throw new Error("Recovery advanced an uncommitted batch across a schema change.");
  }
  await pending.getByRole("button", { name: "Dismiss pending receipt", exact: true }).click();
  await pending.waitFor({ state: "hidden" });
  await review(batch(0, "3", "4", "8022", true));
  await submit.press("Enter");
  await panel.getByRole("region", { name: "Committed event outcomes", exact: true }).getByText("Applied", { exact: true }).waitFor();
  const report = await api(`views/${view}/snapshot`);
  if (report.rows.length !== 1 || report.rows[0].values[1].value !== "8022" || report.rows[0].multiplicity !== "1") {
    throw new Error("The updated schema did not accept the next source batch.");
  }
  const earlier = batch(0, "4", "5", "9082", true);
  await review(earlier);
  await page.route(writeRoute, (route) => route.abort("connectionreset"), { times: 1 });
  await submit.press("Enter");
  await panel.getByRole("alert").getByText(/outcome is unknown/).waitFor();
  await pending.getByRole("button", { name: "Check batch receipt" }).click();
  await pending.getByText(/still unconfirmed/).waitFor();
  await pending.getByRole("button", { name: "Dismiss pending receipt" }).waitFor();
  await review(earlier);
  await panel.getByRole("button", { name: "Retry checked batch" }).press("Enter");
  await panel.getByText("Batch offset 4 committed", { exact: false }).waitFor();
  await pending.waitFor({ state: "hidden" });

  await review(batch(0, "5", "6", "9144", true));
  await page.route(writeRoute, (route) => route.abort("connectionreset"), { times: 1 });
  await submit.press("Enter");
  await panel.getByRole("alert").getByText(/outcome is unknown/).waitFor();
  await pending.getByText("Pending batch for partition 0 at offset 5.", { exact: true }).waitFor();
  if (await pending.getByRole("button", { name: "Dismiss pending receipt" }).count() ||
      await pending.getByText(/still unconfirmed/).count()) {
    throw new Error("A new pending batch inherited the previous batch's dismissal state.");
  }
  return "Displayed the actual competing result, reconciled a schema change, and reset the receipt controls for a new uncertain batch.";
}
