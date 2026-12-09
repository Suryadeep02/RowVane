async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an empty disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (number) => "32a6959a-7bf0-4bfd-9750-" + String(number).padStart(12, "0");
  const [table, key, producer, view] = [1, 2, 3, 4].map(id);
  await button("Workspace").press("Enter");
  const status = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").click();
  const authorization = await (await status).headerValue("authorization");
  const write = async (path, data) => {
    const reply = await page.request.post(origin + "/api/v1/" + path, { headers: { authorization }, data });
    if (!reply.ok()) throw new Error("CSV fixture refused " + path + " with " + reply.status());
    return reply.json();
  };
  await write("catalog/tables", { table_id: table, definition: { name: "readings", primary_key_column_id: key,
    columns: [{ column_id: key, name: "id", type: "int64", nullable: false },
      { column_id: id(5), name: "description", type: "text", nullable: true },
      { column_id: id(6), name: "amount", type: "decimal(28,2)", nullable: false }],
  } });
  await write("producers", { producer_id: producer, definition: { label: "CSV fixture" } });
  const row = (id, value) => ({ op: "upsert", table_id: table, row: [
    { type: "int64", value: id }, { type: "text", value }, { type: "decimal(28,2)", value: "12345678901234567890.34" },
  ] });
  await write("transactions", { producer_id: producer, sequence: "1", expected_commit: null,
    mutations: [row("1", null), row("2", null), row("3", "\\N"), row("4", 'éZürich, "a"\r\n東京')],
  });
  const saved = await write("catalog/view-builds", { view_id: view, operation_id: id(7), name: "Readings",
    sql: "SELECT description AS rowvane_multiplicity, amount FROM readings", expected_commit: null,
  });
  await button("Refresh").click();
  await button("Open paged snapshot").press("Enter");
  await page.getByText(`Pinned snapshot at commit ${saved.commit_id}, generation 1.`, { exact: true }).waitFor();
  const correction = await write("transactions", { producer_id: producer, sequence: "2", expected_commit: null,
    mutations: [row("1", "later correction")],
  });
  if (BigInt(correction.commit_id) <= BigInt(saved.commit_id)) throw new Error("The correction did not follow the pinned cut.");

  const exportRoute = origin + "/api/v1/snapshot-handles/*/export";
  await page.route(exportRoute, (route) => route.fulfill({
    contentType: "application/x-ndjson", body: '{"kind":"header"}\n',
  }), { times: 1 });
  await button("Prepare export").click();
  await page.getByRole("alert").getByText(/Export incomplete/).waitFor();
  const csv = page.getByRole("link", { name: "Download CSV", exact: true });
  if (await button("Prepare CSV").count() || await csv.count()) throw new Error("A truncated export could be converted.");
  let exportRequests = 0;
  const countExports = (request) => { if (request.url().endsWith("/export")) exportRequests++; };
  page.on("request", countExports);
  await button("Prepare export").click();
  const data = page.getByRole("link", { name: "Download result rows", exact: true });
  const manifest = page.getByRole("link", { name: "Download completion manifest", exact: true });
  await manifest.waitFor();
  if (await csv.count()) throw new Error("CSV was converted before the user asked.");
  await button("Prepare CSV").press("Enter");
  await csv.waitFor();
  await page.waitForFunction(() => document.activeElement?.textContent === "Download CSV");
  if (exportRequests !== 1) throw new Error("CSV generation performed another network export.");
  page.off("request", countExports);

  const names = [];
  for (const link of [csv, data, manifest]) {
    const pending = page.waitForEvent("download");
    if (link === csv) await link.press("Enter");
    else await link.click();
    const download = await pending;
    const name = download.suggestedFilename();
    if (!name.startsWith(`rowvane-results-${saved.commit_id}-g1.`)) throw new Error("Download used the wrong commit.");
    await download.saveAs("output/playwright/verified-csv-" + name);
    names.push(name);
  }
  const csvUrl = await csv.getAttribute("href");
  await button("Sources").click();
  await csv.waitFor({ state: "hidden" });
  if (await page.evaluate(async (url) => { try { return (await fetch(url)).ok; } catch { return false; } }, csvUrl)) {
    throw new Error("Workspace navigation retained an active CSV URL.");
  }
  return names;
}
