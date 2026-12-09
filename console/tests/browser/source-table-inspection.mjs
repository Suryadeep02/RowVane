async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const id = (number) => "6fd4f825-aef0-45bf-9138-" + String(number).padStart(12, "0");
  const authentication = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const Authorization = await (await authentication).headerValue("authorization");
  const http = async (route, data) => {
    const url = origin + "/api/v1/" + route;
    const headers = { Authorization };
    const reply = data === undefined ? await page.request.get(url, { headers }) : await page.request.post(url, { headers, data });
    if (!reply.ok()) throw new Error("Could not prepare " + route + " at status " + reply.status());
    return reply.json();
  };
  const readings = id(1), readingSource = id(2), textTable = id(3), textSource = id(4);
  const setup = async (table, source, name, keyType, first) => {
    await http("catalog/tables", { table_id: table, definition: {
      name, primary_key_column_id: id(first), columns: [
        { column_id: id(first), name: "Reading key", type: keyType, nullable: false },
        { column_id: id(first + 1), name: "Label", type: "text", nullable: true },
      ],
    } });
    await http("sources", {
      source_id: source, definition: { table_id: table, mode: "versioned", partitions: 1 },
    });
  };
  await setup(readings, readingSource, "Device reads", "int64", 10);
  await setup(textTable, textSource, "Saved labels", "text", 20);
  const cell = (type, value) => ({ type, value });
  const insert = (...row) => ({ op: "upsert", row });
  const batch = (source, offset, changes, schema_version = "1") => http("source-batches", {
    source_id: source, epoch: "1", partition: 0, offset, schema_version,
    events: changes.map((change) => ({ revision: offset, change })),
  });
  const large = "9007199254740993";
  const quoted = "North\n\"sensor\"";
  const carriage = "North\r\n\"sensor\"";
  const ascending = Array.from({ length: 21 }, (_, i) => String(i - 4));
  await batch(readingSource, "1", [large, ...ascending.toReversed()].map((key) =>
    insert(cell("int64", key), cell("text", null))));
  await batch(textSource, "1", [
    insert(cell("text", quoted), cell("text", "quoted key")),
    insert(cell("text", carriage), cell("text", "CRLF key")),
    insert(cell("text", ""), cell("text", "empty key")),
  ]);

  const requests = [];
  page.on("request", (request) => {
    if (request.method() !== "GET") requests.push({ url: request.url(), method: request.method() });
  });
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  const browser = page.getByRole("region", { name: "Source tables", exact: true });
  const selected = browser.getByLabel("Browse table", { exact: true });
  await selected.selectOption({ label: "Device reads" });
  if (requests.length) throw new Error("Selecting a table made a row-read or write request.");
  const preview = () => browser.getByRole("button", { name: "Read first rows", exact: true });
  const lookup = () => browser.getByRole("button", { name: "Find row", exact: true });
  const key = () => browser.getByLabel("Exact primary key", { exact: true });
  const values = browser.getByRole("region", { name: "Source table rows", exact: true });
  const rows = () => values.locator("tbody tr");
  const checkedRows = async (count) => {
    await values.waitFor();
    await rows().nth(count - 1).waitFor();
    if (await rows().count() !== count) throw new Error("Unexpected source row count.");
  };
  await preview().press("Enter");
  await checkedRows(20);
  if ((await rows().first().locator("td").allTextContents()).join("|") !== "-4|NULL") {
    throw new Error("The prefix did not preserve typed NULL or primary key order.");
  }
  await browser.getByText("Showing the first 20 of 22 rows by primary key.", { exact: true }).waitFor();
  await key().fill("0900");
  if (!(await lookup().isDisabled())) throw new Error("A noncanonical integer was enabled.");
  await key().fill(large);
  await key().press("Enter");
  await checkedRows(1);
  await values.getByText(large, { exact: true }).waitFor();
  await key().fill("9223372036854775807");
  await lookup().press("Enter");
  await browser.getByText("No row has that primary key.", { exact: true }).waitFor();

  const heldPath = origin + "/api/v1/tables/" + readings + "/inspect";
  let holding;
  const received = new Promise((resolve) => { holding = resolve; });
  let release;
  const hold = new Promise((resolve) => { release = resolve; });
  const routeHandler = async (route) => {
    const response = await route.fetch({ maxRedirects: 0 });
    holding(response.ok());
    await hold;
    await route.fulfill({ response }).catch(() => {});
  };
  await page.route(heldPath, routeHandler);
  await preview().press("Enter");
  if (!await received) throw new Error("Could not hold a valid source preview reply.");
  await selected.selectOption({ label: "Saved labels" });
  await lookup().press("Enter");
  await checkedRows(1);
  await values.getByText("empty key", { exact: false }).waitFor();
  release();
  await page.unroute(heldPath, routeHandler);
  await key().fill(quoted);
  await lookup().press("Enter");
  await checkedRows(1);
  await values.getByText("quoted key", { exact: false }).waitFor();
  await browser.getByRole("checkbox", { name: "Enter a JSON string" }).check();
  await key().fill(JSON.stringify(carriage));
  await lookup().press("Enter");
  await checkedRows(1);
  await values.getByText("CRLF key", { exact: false }).waitFor();

  await http("catalog/migrations", {
    operation_id: id(30), table_id: readings, expected_schema_version: "1",
    column: { column_id: id(12), name: "Accepted", type: "bool", nullable: true },
  });
  const corrected = await batch(readingSource, "2", [
    insert(cell("int64", large), cell("text", "corrected"), cell("bool", false)),
  ], "2");
  await button("Refresh").press("Enter");
  await selected.selectOption({ label: "Device reads" });
  await key().fill(large);
  await lookup().press("Enter");
  await checkedRows(1);
  await browser.getByText("Commit " + corrected.published_commit + " · Schema version 2", { exact: true }).waitFor();
  if ((await rows().first().locator("td").allTextContents()).join("|") !== large + '|"corrected"|false') {
    throw new Error("The current source row did not include the correction and added column.");
  }
  if (await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth)) {
    throw new Error("The source table exceeds the mobile viewport.");
  }
  if (requests.length !== 8 || requests.some(({ url, method }) =>
    method !== "POST" || !url.startsWith(origin + "/api/v1/tables/") || !url.endsWith("/inspect"))) {
    throw new Error("Browsing used a writer, leaked a key in a URL, or sent an extra request.");
  }
  return "Inspected bounded source rows, exact keys and a corrected schema without enabling writes. A held reply stayed with its original table.";
}
