async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback workspace.");
  page.setDefaultTimeout(8_000);
  await page.setViewportSize({ width: 390, height: 844 });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const authenticating = page.waitForRequest((request) => request.url() === origin + "/api/v1/status");
  await button("Refresh").press("Enter");
  const Authorization = await (await authenticating).headerValue("authorization");
  const http = async (route, data) => {
    const headers = { Authorization };
    const path = origin + "/api/v1/" + route;
    const reply = data === undefined ? await page.request.get(path, { headers }) : await page.request.post(path, { headers, data });
    if (!reply.ok()) throw new Error(route + " returned " + reply.status());
    return reply.json();
  };
  const encrypted = (await http("status")).capabilities.includes("encrypted_storage");
  const id = (n) => "a8056d82-6a37-42bb-becd-" + String(n).padStart(12, "0");
  await http("catalog/tables", {
    table_id: id(1), definition: { name: "items", primary_key_column_id: id(2), columns: [
      { column_id: id(2), name: "id", type: "int64", nullable: false },
      { column_id: id(3), name: "label", type: "text", nullable: false },
    ] },
  });
  await http("producers", { producer_id: id(4), definition: { label: "SQL draft fixture" } });
  await http("transactions", { producer_id: id(4), sequence: "1", expected_commit: null, mutations: [
    { op: "insert", table_id: id(1), row: [{ type: "int64", value: "1" }, { type: "text", value: "étage\r\nbox" }] },
    { op: "insert", table_id: id(1), row: [{ type: "int64", value: "2" }, { type: "text", value: "other" }] },
  ] });
  await button("Workspace").press("Enter");
  await button("Refresh").press("Enter");
  await button("Enable writes in this tab").press("Enter");
  await page.getByText("Confirmed sequence 0.", { exact: true }).waitFor();
  const editor = page.getByRole("heading", { name: "Query editor", exact: true }).locator("..");
  const draft = editor.getByLabel("SQL draft", { exact: true });
  const name = editor.getByLabel("View name", { exact: true });
  const build = button("Build view from loaded data");
  const preview = button("Preview rows");
  const output = editor.getByRole("region", { name: "Query preview rows", exact: true });
  await button("Open SQL draft").waitFor();
  const open = async (filename, buffer) => {
    await editor.locator('input[type="file"]').setInputFiles({
      name: filename, mimeType: "text/plain", buffer: Buffer.from(buffer),
    });
  };
  const validate = async (expectedSql) => {
    const sent = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/queries/validate");
    await button("Validate SQL").press("Enter");
    const reply = await sent.catch(() => { throw new Error("No validation request for the current SQL draft."); });
    if (!reply.ok() || reply.request().postDataJSON().sql !== expectedSql) throw new Error("SQL bytes changed before validation.");
    await editor.getByRole("region", { name: "Validated output columns", exact: true }).waitFor();
  };

  await name.fill("Draft file report");
  const initial = "SELECT id FROM items";
  await draft.fill(initial);
  await validate(initial);
  await preview.press("Enter");
  await output.waitFor();
  const cut = await http("catalog");
  const writes = [];
  const watchWrites = (request) => {
    if (request.method() === "POST" && request.url().startsWith(origin + "/api/v1/catalog/")) writes.push(request.url());
  };
  page.on("request", watchWrites);

  const imported = "SELECT id FROM items WHERE label = 'étage\r\nbox'\r\n";
  await open("inventory.sql", imported);
  await editor.getByText("Opened SQL draft.", { exact: true }).waitFor();
  if (await draft.inputValue() !== imported.replaceAll("\r\n", "\n") || await name.inputValue() !== "Draft file report") {
    throw new Error("Opening a SQL file changed the wrong fields.");
  }
  if (!(await draft.evaluate((input) => document.activeElement === input))) throw new Error("Focus did not return to SQL.");
  await output.waitFor({ state: "detached" });
  if (!await build.isDisabled()) throw new Error("An imported draft was able to reuse the old write validation.");

  if (encrypted) {
    await page.evaluate(() => {
      window.draftConsent = [];
      window.draftUrls = 0;
      const create = URL.createObjectURL.bind(URL);
      URL.createObjectURL = (blob) => { window.draftUrls++; return create(blob); };
      window.confirm = (message) => { window.draftConsent.push(message); return window.draftConsent.length > 1; };
    });
    await button("Download SQL draft").press("Enter");
    const refusal = await page.evaluate(() => ({ prompts: window.draftConsent, urls: window.draftUrls }));
    if (refusal.prompts.length !== 1 || !refusal.prompts[0].includes("unencrypted") || refusal.urls !== 0) {
      throw new Error("A declined encrypted draft download created a plaintext URL or skipped the prompt.");
    }
  }
  const downloading = page.waitForEvent("download");
  await button("Download SQL draft").press("Enter");
  const downloaded = await downloading;
  if (downloaded.suggestedFilename() !== "rowvane-draft.sql") throw new Error("The saved draft has the wrong extension.");
  const contents = [];
  for await (const chunk of await downloaded.createReadStream()) contents.push(chunk);
  await downloaded.delete();
  if (!Buffer.concat(contents).equals(Buffer.from(imported))) throw new Error("The draft download did not preserve the input bytes.");
  if (encrypted && await page.evaluate(() => window.draftConsent.length) !== 2) {
    throw new Error("Encrypted SQL download did not ask again after a refusal.");
  }
  await validate(imported);
  await preview.press("Enter");
  await output.getByText("1", { exact: true }).first().waitFor();
  if (await output.locator("tbody tr").count() !== 1) throw new Error("The draft did not match the exact CRLF value.");

  for (const [filename, bytes] of [["invalid.sql", [0xe2, 0x80]], ["wide.sql", "é".repeat(16 * 1024) + "x"]]) {
    await open(filename, bytes);
    await editor.getByRole("alert").getByText("Choose a readable UTF-8 SQL file within 32 KiB.", { exact: true }).waitFor();
    if (await draft.inputValue() !== imported.replaceAll("\r\n", "\n")) throw new Error("An unreadable file replaced the current draft.");
  }
  if (writes.length || (await http("catalog")).published_commit !== cut.published_commit) {
    throw new Error("Opening, validating or saving a local SQL file mutated the workspace.");
  }

  await page.evaluate(() => {
    const read = File.prototype.arrayBuffer;
    File.prototype.arrayBuffer = async function () {
      if (!this.name.startsWith("wait-")) return read.call(this);
      await new Promise((resolve) => { window.releaseDraftRead = resolve; });
      const bytes = await read.call(this);
      window.completedDraftReads = (window.completedDraftReads ?? 0) + 1;
      return bytes;
    };
  });
  const release = async (completed) => {
    await page.evaluate(() => { const release = window.releaseDraftRead; delete window.releaseDraftRead; release(); });
    await page.waitForFunction((count) => window.completedDraftReads === count, completed);
  };
  await open("wait-edit.sql", "SELECT label FROM items");
  await page.waitForFunction(() => Boolean(window.releaseDraftRead));
  await draft.fill(initial);
  await release(1);
  if (await draft.inputValue() !== initial) throw new Error("A delayed read overwrote an editor change.");

  await open("wait-pick.sql", "SELECT label FROM items");
  await page.waitForFunction(() => Boolean(window.releaseDraftRead));
  await open("inventory.sql", imported);
  await editor.getByText("Opened SQL draft.", { exact: true }).waitFor();
  await release(2);
  await validate(imported);
  await open("wait-build.sql", "SELECT label FROM items");
  await page.waitForFunction(() => Boolean(window.releaseDraftRead));
  if (await build.isDisabled()) throw new Error("The loaded SQL draft did not become ready to build after validation.");
  const building = page.waitForResponse((reply) => reply.url() === origin + "/api/v1/catalog/view-builds");
  await build.press("Enter");
  const built = await building.catch(async () => {
    throw new Error("The build request did not reach the daemon. " + (await editor.getByRole("alert").allTextContents()).join(" "));
  });
  if (!built.ok()) throw new Error("The checked imported SQL could not build a report.");
  await editor.getByText(/^Generation 1 committed at /).waitFor();
  await release(3);
  if (await draft.inputValue() !== imported.replaceAll("\r\n", "\n")) throw new Error("An old file read replaced the built query.");
  const catalog = await http("catalog");
  if (writes.length !== 1 || catalog.views.length !== 1 || catalog.views[0].sql !== imported) {
    throw new Error("The only write did not retain the prepared SQL text.");
  }
  await page.getByLabel("Materialized view").selectOption({ label: "Draft file report" });
  await draft.fill(initial);
  await name.fill("Other draft");
  await validate(initial);
  await button("Load selected view SQL").press("Enter");
  if (await name.inputValue() !== "Draft file report" || await draft.inputValue() !== imported.replaceAll("\r\n", "\n")) {
    throw new Error("Loading the selected view did not restore its saved definition.");
  }
  await editor.getByRole("region", { name: "Validated output columns", exact: true }).waitFor({ state: "detached" });
  if (!await build.isDisabled()) throw new Error("The loaded definition reused a different draft's validation.");
  await validate(imported);
  if (writes.length !== 1) throw new Error("Loading the selected saved SQL submitted another write.");

  const savedView = catalog.views[0];
  const revised = "SELECT COUNT(*) AS revised_total FROM items\r\n";
  await http("catalog/view-replacements", {
    operation_id: id(10), view_id: savedView.view_id, expected_generation: "1",
    expected_commit: catalog.published_commit, sql: revised,
  });
  await button("Refresh").press("Enter");
  const replaceLatest = button("Replace Draft file report generation 2");
  await replaceLatest.waitFor();
  const priorEdit = imported.replace("SELECT id", "SELECT id AS previous_id").replaceAll("\r\n", "\n");
  await draft.fill(priorEdit);
  await validate(priorEdit);
  if (!await replaceLatest.isDisabled()) throw new Error("A draft from generation 1 could overwrite generation 2.");
  await editor.getByText("Reload the selected view SQL before replacing it.", { exact: false }).waitFor();
  if (await draft.inputValue() !== priorEdit) throw new Error("Refresh unexpectedly rewrote the saved draft.");
  await button("Load selected view SQL").press("Enter");
  await validate(revised);
  if (!await replaceLatest.isEnabled()) throw new Error("Reloading the current generation did not enable replacement.");
  if (writes.length !== 1 || (await http("catalog")).views[0].sql !== revised) {
    throw new Error("Editing the stale draft replaced a newer saved definition.");
  }
  return "Verified exact SQL file bytes, stale reads, saved generations, and one explicitly built view.";
}
