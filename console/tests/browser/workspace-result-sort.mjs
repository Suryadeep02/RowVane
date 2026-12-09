async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (number) => "f2f8ca57-6cf7-493f-8efe-" + String(number).padStart(12, "0");
  const authenticated = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const authorization = await (await authenticated).headerValue("authorization");
  const request = async (route, data) => {
    const url = origin + "/api/v1/" + route;
    const headers = { Authorization: authorization };
    const reply = data ? await page.request.post(url, { headers, data }) : await page.request.get(url, { headers });
    const document = await reply.json();
    if (!reply.ok()) throw new Error(route + ": " + JSON.stringify(document));
    return document;
  };
  const table = id(1), view = id(2), source = id(3), grouped = id(4);
  const definitions = [["id", "int64"], ["amount", "int64"], ["price", "decimal(28,4)"], ["label", "text"]];
  const rows = [
    ["1", "10", "2.0000", "\u{1f600}"], ["2", "2", "10.0000", "\ue000"],
    ["3", null, "-1.2500", null], ["4", "9007199254740993", "9007199254740993.0001", "A"],
    ["5", "9007199254740992", "9007199254740993.0000", "A"], ["6", "2", null, "a"],
  ];
  await request("catalog/tables", { table_id: table, definition: {
    name: "items", primary_key_column_id: id(10),
    columns: definitions.map(([name, type], index) => ({ column_id: id(10 + index), name, type, nullable: index !== 0 })),
  } });
  await request("catalog/views", { view_id: view, name: "Items", sql: "SELECT id, amount, price, label FROM items" });
  await request("catalog/views", { view_id: grouped, name: "Labels", sql: "SELECT label FROM items" });
  await request("sources", { source_id: source, definition: { table_id: table, partitions: 1, mode: "versioned" } });
  const batch = async (offset, values) => request("source-batches", {
    source_id: source, epoch: "1", partition: 0, offset,
    events: values.map((row) => ({ revision: offset, change: { op: "upsert",
      row: row.map((value, index) => ({ type: definitions[index][1], value })),
    } })),
  });
  const initial = await batch("1", rows);
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  const views = page.getByLabel("Materialized view");
  await views.selectOption({ label: "Items" });
  const result = page.locator(".result");
  const ids = async (expected) => {
    const actual = await result.locator("tbody tr td:first-child").allTextContents();
    if (actual.join(",") !== expected) throw new Error("Unexpected row order: " + actual.join(","));
  };
  await result.getByText("Commit " + initial.published_commit + " · Generation 1", { exact: true }).waitFor();
  await ids("1,2,3,4,5,6");
  let reads = 0;
  const snapshot = origin + "/api/v1/views/" + view + "/snapshot";
  page.on("request", (event) => { if (event.url() === snapshot) reads++; });
  const header = (name) => result.getByRole("button", { name, exact: true });
  const state = async (name, direction) => {
    const sorted = result.locator("th[aria-sort]");
    if (direction) {
      await result.locator(`th[aria-sort="${direction}"]`).getByRole("button", { name, exact: true }).waitFor();
      if (await sorted.count() !== 1) throw new Error("More than one column declared a sort direction.");
    } else {
      await sorted.waitFor({ state: "detached" });
    }
  };
  const amount = header("amount");
  await amount.focus();
  await amount.press("Space");
  await state("amount", "ascending");
  await ids("3,2,6,1,5,4");
  await amount.press("Enter");
  await state("amount", "descending");
  await ids("4,5,1,2,6,3");
  await amount.press("Enter");
  await state("amount");
  await ids("1,2,3,4,5,6");
  if (!(await amount.evaluate((element) => element === document.activeElement))) throw new Error("Sorting lost keyboard focus.");
  await header("price").press("Enter");
  await state("price", "ascending");
  await ids("6,3,1,2,5,4");
  await header("label").press("Enter");
  await state("label", "ascending");
  await ids("3,4,5,6,2,1");
  if (reads) throw new Error("Sorting made a snapshot request.");

  await amount.press("Enter");
  await button("Follow updates").press("Enter");
  const later = await batch("2", [[rows[0][0], "-2", ...rows[0].slice(2)]]);
  await result.getByText("Commit " + later.published_commit + " · Generation 1", { exact: true }).waitFor();
  await state("amount", "ascending");
  await ids("3,1,2,6,5,4");
  await button("Open paged snapshot").press("Enter");
  await page.getByText("Pinned snapshot at commit " + later.published_commit + ", generation 1.", { exact: true }).waitFor();
  await state("amount");
  await ids("1,2,3,4,5,6");
  if (await header("amount").count()) throw new Error("The pinned page still offered sorting.");
  await button("Prepare export").press("Enter");
  await button("Prepare CSV").press("Enter");
  const downloading = page.waitForEvent("download");
  await page.getByRole("link", { name: "Download CSV", exact: true }).press("Enter");
  const download = await downloading;
  const parts = [];
  for await (const chunk of await download.createReadStream()) parts.push(chunk);
  await download.delete();
  const csv = Buffer.concat(parts);
  const original = await request("views/" + view + "/snapshot");
  const expected = "id,amount,price,label,rowvane_multiplicity\r\n" + original.rows.map((row) =>
    [...row.values.map((cell) => cell.value === null ? "\\N" : cell.value), row.multiplicity].join(",") + "\r\n").join("");
  if (original.published_commit !== later.published_commit || csv.toString("utf8") !== expected) {
    throw new Error("The pinned CSV differed from the native report cut or order.");
  }
  await button("Close snapshot").press("Enter");
  await state("amount", "ascending");
  await ids("3,1,2,6,5,4");
  await views.selectOption({ label: "Labels" });
  await result.getByRole("columnheader", { name: "label text" }).waitFor();
  await state("label");
  const multiplicity = "Sort by row multiplicity";
  await header(multiplicity).press("Enter");
  await header(multiplicity).press("Enter");
  await state(multiplicity, "descending");
  if ((await result.locator("tbody tr").first().locator("td").allTextContents()).join(",") !== '"A",2') {
    throw new Error("Multiplicity sorting missed the duplicate report row.");
  }
  const replaced = await request("catalog/view-replacements", {
    view_id: grouped, operation_id: id(20), expected_generation: "1",
    expected_commit: later.published_commit, sql: 'SELECT amount AS "Multiplicity" FROM items',
  });
  await button("Refresh").press("Enter");
  await result.getByText("Commit " + replaced.published_commit + " · Generation 2", { exact: true }).waitFor();
  await header("Multiplicity").waitFor();
  await header(multiplicity).waitFor();
  await state(multiplicity);
  const csvSha256 = Buffer.from(await crypto.subtle.digest("SHA-256", csv)).toString("hex");
  return "Sorted exact values, followed a commit, reset on replacement, and preserved pinned CSV " + csvSha256 + ".";
}
