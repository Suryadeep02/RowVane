async (page) => {
  const origin = new URL(page.url()).origin;
  if (new URL(origin).hostname !== "127.0.0.1") throw new Error("Use an isolated loopback workspace.");
  await page.setViewportSize({ width: 390, height: 844 });
  page.setDefaultTimeout(8_000);
  const nav = page.getByRole("navigation", { name: "Workspace" });
  await nav.getByRole("button", { name: "Evidence", exact: true }).press("Enter");
  const panel = page.getByRole("heading", { name: "Repeated capacity trials", exact: true }).locator("..");
  const evidence = page.getByRole("heading", { name: "Capacity rehearsal reports", exact: true }).locator("..");

  function trial(grouped, accepted, p99, seed, rate = 20) {
    const pairs = grouped ? Math.floor(accepted / 2) : 0;
    return {
      format: "rowvane-capacity-rehearsal-v3",
      platform: { system: "Darwin", architecture: "arm64" },
      profile: { rows: 1_000, writers: 2, batches_per_writer: 4, changes_per_batch: 16, group_commit: grouped, arrivals_per_second: rate },
      traffic: { scheduled: 8, offered: accepted, accepted, refused: 0, unattempted: 8 - accepted,
        refusals: [], accepted_latency_ms: { p50: p99 / 4, p95: p99 / 2, p99 } },
      cuts: { pinned: "10", checkpoint: "12", paced_end: String(10 + accepted), final: String(11 + accepted), recovered: String(11 + accepted) },
      verified: { seed_groups: 137, final_groups: 137, recovered_receipts: 2, old_lease_retired: true,
        post_checkpoint_commits: accepted - 1, replayed_frames: accepted - 1, recovery_probe_replayed: true },
      milliseconds: { seed, traffic_with_reader_and_checkpoint: 600, checkpoint: 13, restart_ready: 110 },
      native_child_peak_rss_bytes: 36_864_000,
      storage: { pinned_active_wal_bytes: 10_599, final_active_wal_bytes: 20_388, engine_bytes: 70_000 },
      checkpoint_profile: { cut: "12", generation: "2", trigger: "manual", already_current: false, elapsed_nanos: "7000000",
        phases: { prepare_nanos: "1200000", pending_retirement_nanos: null, retained_verify_nanos: "1000000",
          candidate: { write_nanos: "600000", verify_nanos: "300000", verification: "digest" },
          publish_nanos: "1000000", retire_nanos: null } },
      pacing: { missed_windows: 8 - accepted, unattempted_after_refusal: 0, max_offer_lateness_ns: 40_000,
        checkpoint_call_lateness_ns: 100_000, writer_pressure: {
          admitted: accepted, refused_full: 0, wal_data_syncs_by_width: [accepted - 2 * pairs, pairs, ...Array(14).fill(0)],
          waits: [100, 250, 500, 1_000, 2_000, 5_000, 10_000, 50_000, 100_000, 500_000, 2_000_000, null]
            .map((upper_micros, index) => ({ upper_micros, count: index === 1 ? accepted : 0 })),
        } },
    };
  }

  const file = (name, document) => ({ name, mimeType: "application/json", buffer: Buffer.from(JSON.stringify(document)) });
  const requests = [];
  page.on("request", (request) => {
    if (request.method() !== "GET" || new URL(request.url()).origin !== origin) requests.push(request.method());
  });
  const singles = [trial(false, 5, 20, 125), trial(false, 4, 40, 120)];
  const groups = [trial(true, 6, 10, 123), trial(true, 5, 12, 121), trial(true, 6, 14, 122)];
  const singlePicker = panel.getByLabel("Open single-sync runs", { exact: true });
  const groupPicker = panel.getByLabel("Open group-sync runs", { exact: true });
  const named = (prefix, reports) => reports.map((report, index) => file(`${prefix}-${index + 1}.json`, report));
  await singlePicker.setInputFiles(named("single", singles));
  await groupPicker.setInputFiles(named("group", groups));
  await panel.getByText("Loaded 2 single-sync runs.", { exact: true }).waitFor();
  await panel.getByText("Loaded 3 group-sync runs.", { exact: true }).waitFor();
  const summary = panel.getByRole("table", { name: "Totals and run-level medians with range" });
  const cells = async (name) => await summary.getByRole("row").filter({
    has: page.getByRole("rowheader", { name, exact: true }),
  }).getByRole("cell").allTextContents();
  if ((await cells("Accepted / offered")).join() !== "9 / 9,17 / 17" ||
      (await cells("Accepted / scheduled")).join() !== "9 / 16,17 / 24" ||
      (await cells("Run-level accepted p99")).join() !== "30 ms (20–40 ms),12 ms (10–14 ms)") {
    throw new Error("Trial summaries pooled latency or confused admission denominators.");
  }
  await panel.getByText("Group sync reports", { exact: true }).press("Enter");
  await panel.getByRole("rowheader", { name: "group-3.json", exact: true }).waitFor();
  if (await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)) {
    throw new Error("Trial reports overflow at phone width.");
  }

  const reordered = Object.fromEntries(Object.entries(groups[0]).reverse());
  await groupPicker.setInputFiles(named("copy", [groups[0], reordered]));
  await panel.getByRole("alert").filter({ hasText: "duplicate report contents" }).waitFor();
  if ((await cells("Recorded runs")).join() !== "2") throw new Error("A rejected file selection kept old results.");
  await groupPicker.setInputFiles(named("different-rate", [trial(true, 6, 10, 123, 22), trial(true, 5, 12, 124, 22)]));
  await panel.getByText(/same workload and arrival schedule/).waitFor();
  if (await summary.count() !== 2) throw new Error("Incompatible cohorts must be displayed separately.");
  await panel.getByRole("button", { name: "Clear group-sync runs", exact: true }).press("Enter");
  if (!(await groupPicker.evaluate((element) => element === document.activeElement))) throw new Error("Clearing lost keyboard focus.");

  await evidence.getByLabel("Open a capacity report", { exact: true }).setInputFiles(named("paced", [singles[0]]));
  const first = evidence.getByRole("region", { name: "First report", exact: true });
  await first.getByRole("table", { name: "Scheduled arrivals and writer pressure" }).waitFor();
  await first.getByText("Choose a follow-up experiment", { exact: true }).press("Enter");
  const downloading = page.waitForEvent("download");
  await first.getByRole("button", { name: "Download capacity summary", exact: true }).press("Enter");
  const download = await downloading;
  const stream = await download.createReadStream();
  const chunks = [];
  for await (const chunk of stream) chunks.push(chunk);
  const guidance = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  if (guidance.format !== "rowvane-capacity-guidance-v2" || guidance.runs[0].missed_windows !== 3 ||
      guidance.platform !== undefined || guidance.cuts !== undefined || requests.length) {
    throw new Error("Paced guidance must contain the observed counts and stay local.");
  }
  return "Repeated capacity trials and local paced guidance passed at 390 pixels.";
}
