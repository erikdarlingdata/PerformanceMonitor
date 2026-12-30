/* Runs the shipped web page script for the tiles, grid columns and legends of the Configuration, Activity and Memory tabs that said
   something other than what they hold (#7416) and prints one line of JSON:
     - the Overview tiles: Protection (what it counts) and Identity capacity (the fullest column, and what a click does)
     - the Service objective tile on a boxed server and on an Azure SQL Database
     - Health Checks: its sentence is not a stat tile
     - Alert Setup Gaps: its column headers with and without a named alert
     - Memory Pressure Events: the words in its cells, and its width
     - the Memory Grant Sizing legend: the pool names
     - Perfmon Counters: whole numbers, and the Object column when a counter and instance repeat
     - the Alert setup tile (a count of gaps) and the casing of the status words on the fleet card, the sweep and the skipped-cycles tiles (#7416 item 29)
     - the Recommendation tiles of Scheduler Pressure and Plan Cache, drawn as a sentence (item 30)
     - the Pool column of the Memory Grants grids, named
     - the Platform column of Backups and CHECKDB by Database, dropped when no row names a platform (item 33)
     - the Unrateable Rows column of Query Store Overhead, dropped when every row is zero (item 32)
     - #8865: given a JSON file (a get_database_protection reply) as the third argument, the Backups and CHECKDB grid's headers, cells and
       tooltips and the Error log tile, so a test can compare them with the Viewer's words
       node web-tile-truths-harness.mjs <path to wwwroot/js> [<get_database_protection reply as a JSON file>] */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[2];

class FakeNode {
  constructor(tag, text) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.style = { setProperty: (name, value) => { this.style[name] = value; }, removeProperty: (name) => { delete this.style[name]; } };
    this.className = "";
    this.text = text == null ? null : String(text);
    this.listeners = {};
    this.classList = { add() {}, remove() {}, toggle() {}, contains: (name) => String(this.className || "").split(/\s+/).includes(name) };
  }
  /* A height set on the node is its measure. The note slot the page creates for a tab reads the height the harness gives it in tabNoteSlotHeight. */
  get offsetHeight() { return this.measured !== undefined ? this.measured : this.className === "tab-note-slot" ? tabNoteSlotHeight : undefined; }
  set offsetHeight(px) { this.measured = px; }
  /* The page head's width is the page width the harness gives it in headWidth. */
  get clientWidth() { return this.className === "page-head" ? headWidth : undefined; }
  get firstChild() { return this.children[0] || null; }
  get parentNode() { return null; }
  appendChild(child) { this.children.push(child); return child; }
  removeChild(child) { const i = this.children.indexOf(child); if (i >= 0) this.children.splice(i, 1); return child; }
  setAttribute(name, value) { this.attrs[name] = String(value); }
  getAttribute(name) { return name in this.attrs ? this.attrs[name] : null; }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  set textContent(value) { this.children = []; this.text = String(value); }
  get textContent() { return (this.text || "") + this.children.map((c) => c.textContent).join(""); }
}

let tabNoteSlotHeight;
let headWidth;
const scrolled = [];
globalThis.Node = FakeNode;
globalThis.location = { hash: "", pathname: "/", search: "", href: "http://localhost/", origin: "http://localhost" };
globalThis.document = {
  createElement: (tag) => new FakeNode(tag),
  createElementNS: (ns, tag) => new FakeNode(tag),
  createTextNode: (text) => new FakeNode("#text", text),
  querySelector: (sel) => ({ scrollIntoView: () => scrolled.push(sel) }),
};

const EVENTS = [
  { sample_time: "2026-11-01T10:00:00", memory_notification: "RESOURCE_MEM_STEADY", memory_indicators_process: 0, memory_indicators_system: 1 },
  { sample_time: "2026-11-01T10:05:00", memory_notification: "RESOURCE_MEMPHYSICAL_LOW", memory_indicators_process: 2, memory_indicators_system: 3 },
];
const COUNTERS = [
  { counter_name: "Active requests", instance_name: "", object_name: "SQLServer:Workload Group Stats", value: 1, delta_value: 0, counter_kind: "gauge", cntr_type: 65792 },
  { counter_name: "Active Temp Tables", instance_name: "", object_name: "SQLServer:General Statistics", value: 16, delta_value: 86, counter_kind: "gauge", cntr_type: 65792 },
  { counter_name: "Average Latch Wait Time (ms)", instance_name: "", object_name: "SQLServer:Latches", value: 12.5, delta_value: 0.25, counter_kind: "average", cntr_type: 1073874176 },
  { counter_name: "Transaction Delay", instance_name: "_Total", object_name: "SQLServer:Database Replica", value: 3, delta_value: 1, counter_kind: "gauge", cntr_type: 65792 },
  { counter_name: "Transaction Delay", instance_name: "_Total", object_name: "SQLServer:Database Mirroring", value: 4, delta_value: 2, counter_kind: "gauge", cntr_type: 65792 },
];
let counters = COUNTERS;
let fleetReply = {};
let fleetGate = null;
let fleetStatus = 200;
let databaseListGate = null;
let healthReply = {};
globalThis.fetch = async (url) => {
  const u = new URL(String(url), "http://viewer.test");
  if (u.pathname === "/api/fleet" && fleetGate) await fleetGate;
  if (u.pathname === "/api/server-databases" && databaseListGate) await databaseListGate;
  const body = u.pathname === "/api/fleet"
    ? fleetReply
    : u.pathname.endsWith("/get_memory_pressure_events")
    ? { events: EVENTS }
    : u.pathname.endsWith("/get_collection_health")
    ? healthReply
    : u.pathname.endsWith("/get_perfmon_stats")
    ? { server: "srv", captured_at: "2026-11-01T10:00:00", counters }
    : u.pathname === "/api/session"
    ? { can_edit: false }
    : {};
  const status = u.pathname === "/api/fleet" ? fleetStatus : 200;
  return { status, ok: status < 400, text: async () => JSON.stringify(body) };
};
process.on("unhandledRejection", () => {});

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "tile-truths-"));
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    'import { el } from "./util.js";\nexport const SERIES_COLORS = [];\nexport const CATEGORICAL_COLORS = ["#111", "#222", "#333", "#444", "#555", "#666"];\nexport function normalizeColor(c) { return c; }\n' +
      'export function renderLineChart() { return el("div", {}); }\nexport function zoomableLineChart() { return el("div", {}); }\nexport function chartZoomScope() { return ""; }\n'
  );
  const imp = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);
  const fleet = await imp("pages/fleet.js");
  const panels = await imp("panels.js");
  const shared = await imp("pages/server-tabs/shared.js");
  const config = await imp("pages/server-tabs/sql-config.js");
  const memory = await imp("pages/server-tabs/sql-memory.js");
  const activity = await imp("pages/server-tabs/sql-activity.js");
  const grant = await imp("pages/memory-grant-charts.js");
  const cpu = await imp("pages/server-tabs/sql-cpu.js");
  const queries = await imp("pages/server-tabs/sql-queries.js");
  const tabs = await imp("pages/server-tabs.js");

  const walk = (n, f) => { f(n); n.children.forEach((c) => walk(c, f)); };
  const findAll = (n, pred) => { const out = []; walk(n, (x) => { if (pred(x)) out.push(x); }); return out; };
  const hasClass = (n, c) => String(n.className || "").split(/\s+/).includes(c);
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  const cellsOf = (root) => findAll(root, (n) => n.tag === "td").map((n) => n.textContent);
  const headersOf = (root) => findAll(root, (n) => n.tag === "th").map((n) => n.textContent);

  /* The tiles. */
  const protectionOverdue = [];
  for (const [db, kinds] of [["Sales", ["full_backup", "log_backup", "checkdb"]], ["Hr", ["full_backup", "checkdb"]], ["Ops", ["checkdb"]]]) {
    for (const kind of kinds) protectionOverdue.push({ kind, database: db, state: "overdue", age_seconds: 1, text: db + " " + kind });
  }
  const card = {
    server_name: "srv-a", display_name: "srv-a", is_online: true, database_protection_overdue: protectionOverdue,
    identity_capacity: { worst_band: "critical", columns_at_bar: 3, worst_database: "Sales", worst_table: "dbo.Orders", worst_column: "OrderId", worst_percent_used: 100, worst_values_remaining: "0" },
  };
  /* A bigint remaining count above 2^53 arrives as a digit string and must print its exact digits (Number() would round them). */
  const bigCard = { server_name: "srv-c", display_name: "srv-c", is_online: true, identity_capacity: { worst_band: "warning", columns_at_bar: 1, worst_database: "Sales", worst_table: "dbo.Orders", worst_column: "OrderId", worst_percent_used: 70, worst_values_remaining: "2767011611056432742" } };
  const bigChip = findAll(fleet.metricBands(bigCard, null), (n) => hasClass(n, "metric-chip")).find((x) => x.textContent.startsWith("Identity capacity"));
  const bands = fleet.metricBands(card, null);
  const chips = findAll(bands, (n) => hasClass(n, "metric-chip"));
  const chipText = (label) => { const c = chips.find((x) => x.textContent.startsWith(label)); return c ? c.textContent : null; };
  const identityChip = chips.find((x) => x.textContent.startsWith("Identity capacity"));
  let stopped = false;
  (identityChip.listeners.click || []).forEach((fn) => fn({ stopPropagation: () => { stopped = true; } }));
  await wait(400);
  const legacy = fleet.metricBands({ server_name: "srv-b", display_name: "srv-b", is_online: true, identity_capacity: { worst_band: "warning", columns_at_bar: 1 } }, null);
  const legacyChip = findAll(legacy, (n) => hasClass(n, "metric-chip")).find((x) => x.textContent.startsWith("Identity capacity"));

  /* Server properties. */
  const labelsFor = (data) => findAll(panels.VIZ.stat(data, { stats: shared.PROPERTY_STATS }), (n) => hasClass(n, "label")).map((n) => n.textContent);
  const boxed = labelsFor({ product_version: "16.0", engine_edition: 3, cpu_count: 8, service_objective: null });
  const azure = labelsFor({ product_version: "12.0", engine_edition: 5, cpu_count: 2, service_objective: "GP_Gen5_2", vcore_count: 2 });

  /* The Overview tab's tiles for a server whose blocking or deadlock count nothing watched. */
  const summaryTiles = (await imp("read-fields.js")).READ_FIELDS.get_server_summary.stat;
  const summaryValues = (measured) => {
    const drawn = panels.VIZ.stat({ cpu_percent: 5, memory_mb: 100, blocking_count: 0, blocking_measured: measured, deadlock_count: 0, deadlocks_measured: measured }, summaryTiles);
    return findAll(drawn, (n) => hasClass(n, "value")).slice(2, 4).map((n) => n.textContent);
  };
  const summaryUnwatched = summaryValues(false);
  const summaryWatched = summaryValues(true);

  /* Health Checks and Alert Setup Gaps. */
  const health = panels.VIZ.stat(
    { summary: { text: "11 of 13 judged databases overdue. Full backup: a, b. CHECKDB: c." }, captured_at: "2026-11-01T10:00:00" },
    config.DATABASE_PROTECTION_SPECS[0]
  );
  const gapSpec = config.AGENT_ALERT_SPECS.find((s) => s.title === "Alert Setup Gaps");
  const gapsMissing = panels.VIZ.table({ gaps: [
    { code: "no_alerts_defined", message: "No SQL Server Agent alert is defined on this instance.", alerts: [], missing: [] },
    { code: "missing_severity_alerts", message: "No alert for severity 21, 22.", alerts: [], missing: [21, 22] },
  ] }, gapSpec);
  const gapsNamed = panels.VIZ.table({ gaps: [
    { code: "no_alerts_defined", message: "No SQL Server Agent alert is defined on this instance.", alerts: [], missing: [] },
    { code: "alert_disabled", message: "An alert is disabled, so it cannot fire.", alerts: ["Sev 20"], missing: [] },
  ] }, gapSpec);

  /* Memory. */
  const [, pressureGrid] = memory.memoryPressurePanels("srv", { hours: 24, label: "24 h" });
  await wait(400);
  const pressure = { cells: cellsOf(pressureGrid), headers: headersOf(pressureGrid), wide: hasClass(pressureGrid, "span-2") };
  const entries = [1, 2, 5].map((pool) => ({ collection_time: "2026-11-01T10:00:00", pool_id: pool, available_memory_mb: 10 }));
  const legend = grant.grantChartSeries(entries, [{ key: "available_memory_mb", label: "Available MB" }]).series.map((s) => s.label);

  /* Perfmon. */
  const perfmon = async (rows) => {
    counters = rows;
    const panel = activity.perfmonPanel("srv", { hours: 24, label: "24 h" });
    await wait(400);
    return { cells: cellsOf(panel), headers: headersOf(panel) };
  };
  const perfmonRepeat = await perfmon(COUNTERS);
  const perfmonPlain = await perfmon(COUNTERS.slice(0, 4));

  /* Item 29: the Alert setup tile counts the gaps of the grid below it, and a status word has one casing wherever it is drawn. */
  const tiles = (root) => Object.fromEntries(findAll(root, (n) => hasClass(n, "stat")).map((n) => [n.children[1].textContent, n.children[0].textContent]));
  const agentSpec = config.AGENT_ALERT_SPECS[0];
  const gapRow = (message) => ({ code: "x", message, alerts: [], missing: [] });
  const alertSetup = {
    gaps3: tiles(panels.VIZ.stat({ instance_status: "gaps", gaps: [gapRow("a"), gapRow("b"), gapRow("c")] }, agentSpec))["Alert setup"],
    gaps1: tiles(panels.VIZ.stat({ instance_status: "gaps", gaps: [gapRow("a")] }, agentSpec))["Alert setup"],
    ok: tiles(panels.VIZ.stat({ instance_status: "ok", gaps: [] }, agentSpec))["Alert setup"],
  };
  const quietCard = fleet.metricBands({ server_name: "srv-q", display_name: "srv-q", is_online: true, has_memory_pressure: false, available_threads: null }, null);
  /* #8778: an idle replica holding more workers than the ceiling (pooled workers, system tasks) with nothing waiting for one. */
  const threadsChip = (card) => findAll(fleet.metricBands(card, null), (n) => hasClass(n, "metric-chip")).map((x) => x.textContent).find((t) => t.startsWith("Threads")) ?? "no chip";
  const cpuChip = (extra) => findAll(fleet.metricBands({ server_name: "pg", display_name: "pg", is_online: true, is_postgres: true, cpu_severity: "Unknown", ...extra }, null), (n) => hasClass(n, "metric-chip")).map((x) => x.textContent).find((t) => /CPU/.test(t)) ?? "no chip";
  const cpuSources = {
    noGoogleName: cpuChip({ cpu_source: "PreconditionGoogleResourceName" }), noAzureId: cpuChip({ cpu_source: "PreconditionAzureResourceId" }),
    google: cpuChip({ cpu_source: "GoogleMonitoring", total_cpu_percent: 40, cpu_severity: "Healthy" }), gap: cpuChip({ cpu_source: "NotCollected" }),
  };
  const workersPastCeiling = threadsChip({ server_name: "ag", display_name: "ag", is_online: true, has_memory_pressure: false, total_threads: 1472, current_workers: 1782, available_threads: 0, threads_waiting_for_cpu: 0, requests_waiting_for_threads: 0, threads_severity: "Healthy" });
  /* #8778: a Warning band from runnable tasks names them, the same as the Viewer's Threads value. */
  const runnableWarning = threadsChip({ server_name: "rq", display_name: "rq", is_online: true, has_memory_pressure: false, total_threads: 512, current_workers: 100, threads_waiting_for_cpu: 25, requests_waiting_for_threads: 0, threads_severity: "Warning" });
  /* #7560: a PostgreSQL card (has_memory_pressure null, blocking_count a structural 0, Unknown severities) has no Memory tile and prints -- on
     Blocking, and a SQL Server card with the same zero keeps printing it. */
  const unmeasuredChips = (card) => Object.fromEntries(
    findAll(fleet.metricBands(card, null), (n) => hasClass(n, "metric-chip"))
      .filter((x) => /^(Memory|Blocking|Deadlocks)/.test(x.textContent))
      .map((x) => [x.textContent.replace(/(Memory|Blocking|Deadlocks).*$/, "$1"), x.textContent]));
  const engineChips = {
    /* #12948: a 0 no collector watched, on both engines. */
    sqlNotWatched: unmeasuredChips({ server_name: "sn", display_name: "sn", is_online: true, is_postgres: false, window_hours: 1, has_memory_pressure: false, memory_severity: "Healthy", blocking_count: 0, blocking_measured: false, blocking_severity: "Unknown", deadlock_count: 0, deadlock_measured: false, deadlock_severity: "Unknown" }),
    postgresNotWatched: unmeasuredChips({ server_name: "pn", display_name: "pn", is_online: true, is_postgres: true, window_hours: 1, has_memory_pressure: null, memory_severity: "Unknown", blocking_count: 0, blocking_captures: 0, blocking_measured: false, blocking_severity: "Unknown", deadlock_count: 0, deadlock_measured: false, deadlock_severity: "Unknown" }),
    postgresStopped: unmeasuredChips({ server_name: "ps", display_name: "ps", is_online: true, is_postgres: true, window_hours: 1, blocking_count: 0, blocking_captures: 14, blocking_measured: false, blocking_severity: "Unknown" }),
    postgres: unmeasuredChips({ server_name: "pg", display_name: "pg", is_online: true, is_postgres: true, has_memory_pressure: null, memory_severity: "Unknown", blocking_count: 0, blocking_severity: "Unknown" }),
    sqlServer: unmeasuredChips({ server_name: "sq", display_name: "sq", is_online: true, is_postgres: false, has_memory_pressure: false, memory_severity: "Healthy", blocking_count: 0, blocking_severity: "Healthy", deadlock_count: 0, deadlock_severity: "Healthy" }),
    /* #7616 / #7654: a PostgreSQL card with captures prints the count of captures that saw blocking, a measured 0 prints 0, and only a target
       with no capture in the window prints -- with a plain sentence. */
    postgresBlocking: unmeasuredChips({ server_name: "pgb", display_name: "pgb", is_online: true, is_postgres: true, has_memory_pressure: null, memory_severity: "Unknown", blocking_count: 2, blocking_captures: 60, blocking_measured: true, blocking_severity: "Healthy" }),
    postgresQuiet: unmeasuredChips({ server_name: "pgq", display_name: "pgq", is_online: true, is_postgres: true, has_memory_pressure: null, memory_severity: "Unknown", blocking_count: 0, blocking_captures: 60, blocking_measured: true, blocking_severity: "Healthy" }),
    postgresNoCapture: unmeasuredChips({ server_name: "pgn", display_name: "pgn", is_online: true, is_postgres: true, has_memory_pressure: null, memory_severity: "Unknown", blocking_count: 0, blocking_captures: 0, blocking_measured: false, blocking_severity: "Unknown" }),
    /* #7616: 2 captures is too few to band, so the card reads Unknown and the chip says why in the service's own sentence (blocking_detail). */
    postgresYoung: unmeasuredChips({ server_name: "pgy", display_name: "pgy", is_online: true, is_postgres: true, has_memory_pressure: null, memory_severity: "Unknown", blocking_count: 2, blocking_captures: 2, blocking_measured: true, blocking_severity: "Unknown", blocking_detail: "fewer than 3 captures in this window" }),
  };
  /* #7616 / #3631: the Blocking (recent) tile adds waits and captures into one number, so its hover names the units the service sent. */
  const blockingTileTitle = (detail) => {
    const tile = findAll(fleet.rollup({ total_servers: 2, total_blocking_events: 31, total_blocking_detail: detail, total_deadlocks: 0 }), (n) => hasClass(n, "tile"))
      .find((n) => n.children[1] && n.children[1].textContent === "Blocking (past hour)");
    return tile ? tile.getAttribute("title") : "no tile";
  };
  const blockingTile = {
    both: blockingTileTitle("SQL Server blocked waits plus PostgreSQL blocking captures, in one number"),
    none: blockingTileTitle(null),
    /* #12948: the two event totals by whether any card measured them: value, class, hover. */
    totals: Object.fromEntries([["measured", true, 2], ["partly", true, 1], ["unmeasured", false, 0]].map(([key, measured, servers]) => [key,
      findAll(fleet.rollup({ total_servers: 2, total_blocking_events: 0, blocking_servers_measured: servers, deadlock_servers_measured: servers, total_blocking_measured: measured, total_blocking_severity: "Unknown", total_deadlocks: 0, total_deadlocks_measured: measured, total_deadlock_severity: "Unknown", deadlock_coverage: { servers_total: 2, servers_read: 1, note: "NOTE" } }), (n) => hasClass(n, "tile"))
        .filter((n) => /\(past hour\)/.test(n.textContent))
        .map((n) => [n.children[0].textContent, hasClass(n, "warning") ? "warning" : "", n.getAttribute("title")].join("|"))])),
  };
  const quietChips = Object.fromEntries(findAll(quietCard, (n) => hasClass(n, "metric-chip")).map((n) => [n.textContent, true]));
  /* #7507: the Blocking and Deadlocks tiles name the window the reply covered. The reply is read through the shipped apiGetFleet, so the
     window each tile names is the one the server sent, and a quiet card (no events) still names it. */
  const util = await imp("util.js");
  const detailsOf = (bands) => Object.fromEntries(
    findAll(bands, (n) => hasClass(n, "metric-chip"))
      .filter((x) => /^(Blocking|Deadlocks)/.test(x.textContent))
      .map((x) => [findAll(x, (n) => hasClass(n, "label"))[0].textContent.replace(/\W.*$/, ""), (findAll(x, (n) => hasClass(n, "detail"))[0] || { textContent: null }).textContent]),
  );
  const windowTiles = async (hours) => {
    const end = Date.parse("2026-11-01T12:00:00Z");
    const quiet = { server_name: "q", display_name: "q", is_online: true, blocking_count: 0, deadlock_count: 0, deadlock_rate_per_hour: null };
    const busy = { server_name: "b", display_name: "b", is_online: true, blocking_count: 302, max_blocking_wait_ms: 24500, deadlock_count: 50, deadlock_rate_per_hour: 50, deadlock_last_seen: "2026-11-01T11:50:00" };
    fleetReply = { window_start: new Date(end - hours * 3600000).toISOString().replace("Z", ""), window_end: new Date(end).toISOString().replace("Z", ""), cards: [quiet, busy] };
    const res = await util.apiGetFleet();
    const [q, b] = res.data.cards;
    return { quiet: detailsOf(fleet.metricBands(q, null)), busy: detailsOf(fleet.metricBands(b, null)) };
  };
  const windowChips = { hour: await windowTiles(1), day: await windowTiles(24) };
  fleetReply = { cards: [{ server_name: "n", display_name: "n", is_online: true, blocking_count: 0, deadlock_count: 0, deadlock_rate_per_hour: null }] };
  windowChips.noWindow = detailsOf(fleet.metricBands((await util.apiGetFleet()).data.cards[0], null));
  /* #8532: the Deadlocks tile's rate beside its count, for a rate one decimal place cannot show, the first it can, none, and a busy one. */
  const deadlockRateOf = (count, rate) =>
    detailsOf(fleet.metricBands({ server_name: "r", display_name: "r", is_online: true, blocking_count: 0, deadlock_count: count, deadlock_rate_per_hour: rate }, null)).Deadlocks;
  const deadlockRates = { one: deadlockRateOf(1, 1 / 24), two: deadlockRateOf(2, 2 / 24), none: deadlockRateOf(0, 0), busy: deadlockRateOf(50, 50) };
  const sweepTiles = tiles(panels.VIZ.stat({ sweep_pressure: { verdict: "ok" }, skipped_cycles: { status: "unavailable" } }, { stats: [...shared.SWEEP_STATS, ...shared.SKIPPED_CYCLES_STATS] }));

  /* #7660: the Skipped Cycles panel drawn the way the page draws it (the Collection Health tab of both products, through the real fanout): the last
     skip's sentence is a note under the tiles (never a tile), its gap in the browser's zone, the Cause tile in the sentence's words, and a server
     that skipped nothing has no note at all. */
  const skippedBlock = (extra) => ({ skipped_cycles: { status: "ok", count_24h: 1, slots_skipped_24h: 21, last_at: "2026-11-04T18:41:26Z", last_slowest_step: "running_jobs", last_slowest_step_ms: 15000,
    last_message: "Collection fell behind on this server: 21 slot(s) skipped. Cause: the previous collection pass took 73s and was still running when the next one was due (slowest: running jobs 15s). The gap ran from 2026-11-04 18:40:00 UTC to 2026-11-04 18:41:26 UTC.", ...extra } });
  const healthyBlock = { skipped_cycles: { status: "ok", count_24h: 0, slots_skipped_24h: 0, last_at: null, last_slowest_step: null, last_slowest_step_ms: null, last_message: null } };
  const drawSkipped = async (tabList, reply, tabId = "health") => {
    healthReply = reply;
    const root = new FakeNode("main");
    util.mount(root, tabList.find((t) => t.id === tabId).build("srv", { hours: 24, label: "last 24 hours" }));
    for (let i = 0; i < 25; i++) await wait(0);
    const panel = findAll(root, (n) => hasClass(n, "panel") && findAll(n, (c) => c.tag === "h3").some((h) => h.textContent.startsWith("Skipped Cycles")))[0];
    if (!panel) return { panel: false };
    const strips = findAll(panel, (n) => hasClass(n, "strip") && hasClass(n, "notice")).map((n) => n.textContent);
    const order = findAll(panel, (n) => hasClass(n, "stat") || (hasClass(n, "strip") && hasClass(n, "notice"))).map((n) => (hasClass(n, "stat") ? "stat" : "strip"));
    return { panel: true, strips, tiles: tiles(panel), order, localGap: new Date("2026-11-04T18:40:00Z").toLocaleString() };
  };
  const skippedCycles = {
    sql: await drawSkipped(tabs.SERVER_TABS, skippedBlock()),
    pg: await drawSkipped(tabs.POSTGRES_TABS, skippedBlock(), "overview"),
    healthy: await drawSkipped(tabs.SERVER_TABS, healthyBlock),
    healthyPg: await drawSkipped(tabs.POSTGRES_TABS, healthyBlock, "overview"),
    analysis: await drawSkipped(tabs.SERVER_TABS, skippedBlock({ last_slowest_step: "analysis_pass" })),
    unmeasured: await drawSkipped(tabs.SERVER_TABS, skippedBlock({ last_slowest_step: "collectors", last_slowest_step_ms: 0 })),
    /* #7660 review: the other side of the `collectors` branch, a measured time above 0 reads the step's own name, never "none measured". */
    measured: await drawSkipped(tabs.SERVER_TABS, skippedBlock({ last_slowest_step: "collectors", last_slowest_step_ms: 15000 })),
    measuredPg: await drawSkipped(tabs.POSTGRES_TABS, skippedBlock({ last_slowest_step: "collectors", last_slowest_step_ms: 15000 }), "overview"),
    gate: await drawSkipped(tabs.SERVER_TABS, skippedBlock({ last_slowest_step: "gate_wait", last_slowest_step_ms: 40000 })),
    guard: await drawSkipped(tabs.SERVER_TABS, skippedBlock({ last_slowest_step: "launch_guard_hold", last_slowest_step_ms: 40000 })),
  };

  /* Item 30: a sentence is text across the panel, never a stat tile. */
  const sentenceOf = (stats, key, text) => {
    const root = panels.VIZ.stat(key.split(".").reduceRight((v, k) => ({ [k]: v }), text), { stats });
    return { sentences: findAll(root, (n) => hasClass(n, "stat-sentence")).map((n) => n.textContent), tileLabels: Object.keys(tiles(root)) };
  };
  const recommendations = {
    scheduler: sentenceOf(cpu.SCHEDULER_STATS, "recommendation", "Scheduler pressure is low; no change needed."),
    planCache: sentenceOf(memory.PLAN_CACHE_STATS, "summary.bloat_recommendation", "Trim single-use plans with optimize for ad hoc workloads."),
  };

  /* #7416: the Pool column of the Memory Grants grids reads the pool's name. */
  const poolRow = (id) => ({ pool_id: id, resource_semaphore_id: 0, snapshots_in_window: 9 });
  const poolCells = (columns) => cellsOf(panels.VIZ.table({ rows: [poolRow(1), poolRow(2), poolRow(7)] }, { rowsKey: "rows", columns }));
  /* #7578: the Semaphore column prints the semaphore's name, and the scheduler's Runnable % tile prints 0.0 when the read answered with no share. */
  const semaphoreRow = (id) => ({ pool_id: 1, resource_semaphore_id: id });
  const semaphoreWords = {
    window: cellsOf(panels.VIZ.table({ rows: [semaphoreRow(0), semaphoreRow(1), semaphoreRow(5)] }, { rowsKey: "rows", columns: memory.SEMAPHORE_WINDOW_COLUMNS })),
    newest: cellsOf(panels.VIZ.table({ rows: [semaphoreRow(0), semaphoreRow(1)] }, { rowsKey: "rows", columns: memory.SEMAPHORE_COLUMNS })),
    /* The Resource Semaphore read of the Memory page's table (read-fields.js) names them too. */
    read: cellsOf(panels.VIZ.table({ grants: [semaphoreRow(0), semaphoreRow(1)] }, (await imp("read-fields.js")).READ_FIELDS.get_resource_semaphore.table)),
  };
  /* #7578: the date-time columns of the window grid wrap (class "wrap" and the narrow flow-cell floor), so the grid's last columns stay in the panel. */
  const stamp = "2026-11-05T10:00:00Z";
  const windowGrid = panels.VIZ.table({ rows: [{ pool_id: 1, resource_semaphore_id: 0, peak_waiters_at: stamp, peak_granted_at: stamp, first_snapshot_at: stamp, last_snapshot_at: stamp, snapshots_in_window: 9 }] }, { rowsKey: "rows", columns: memory.SEMAPHORE_WINDOW_COLUMNS });
  const windowCellClasses = Object.fromEntries(headersOf(windowGrid).map((h, i) => [h, findAll(windowGrid, (n) => n.tag === "td")[i].className || ""]));
  const windowHeaderClasses = Object.fromEntries(findAll(windowGrid, (n) => n.tag === "th").map((n) => [n.textContent, n.className || ""]));
  /* #7578: choosing a sort refreshes every header's class name, and that refresh must keep the wrap-head class. */
  const sortedGrid = panels.VIZ.table({ rows: [{ pool_id: 1, resource_semaphore_id: 0, peak_waiters_at: stamp }, { pool_id: 2, resource_semaphore_id: 0, peak_waiters_at: "2026-11-05T11:00:00Z" }] }, { rowsKey: "rows", columns: memory.SEMAPHORE_WINDOW_COLUMNS });
  const sortHeads = findAll(sortedGrid, (n) => n.tag === "th");
  const sortHead = sortHeads.find((n) => n.textContent.startsWith("Peak waiters at"));
  (sortHead.listeners.click || []).forEach((fn) => fn({}));
  const windowHeaderClassesAfterSort = Object.fromEntries(sortHeads.map((n) => [n.textContent.replace(/[ ▲▼]+$/, ""), n.className || ""]));
  const sortedState = sortHead.attrs["aria-sort"];
  const fileIo = (await imp("read-fields.js")).READ_FIELDS.get_file_io_stats.table;
  const fileIoHeaders = headersOf(panels.VIZ.table({ rows: [{}] }, { ...fileIo, rowsKey: "rows" }));
  const runnable = {
    nullPercent: tiles(panels.VIZ.stat({ pressure_level: "Low", schedulers: 4, runnable_percent: null }, { stats: cpu.SCHEDULER_STATS }))["Runnable %"],
    value: tiles(panels.VIZ.stat({ pressure_level: "Low", schedulers: 4, runnable_percent: 12.34 }, { stats: cpu.SCHEDULER_STATS }))["Runnable %"],
    tooltip: findAll(panels.VIZ.stat({ pressure_level: "Low", schedulers: 4, runnable_percent: null }, { stats: cpu.SCHEDULER_STATS }), (n) => hasClass(n, "stat") && n.children[1].textContent === "Runnable %").map((n) => n.attrs.title),
  };
  const pools = {
    grants: poolCells(memory.GRANT_COLUMNS),
    semaphores: poolCells(memory.SEMAPHORE_COLUMNS),
    semaphoreWindow: poolCells(memory.SEMAPHORE_WINDOW_COLUMNS),
  };

  /* Item 33: the Platform column of Backups and CHECKDB by Database. */
  const protectionSpec = config.DATABASE_PROTECTION_SPECS.find((s) => s.title === "Backups and CHECKDB by Database");
  const dbRow = (name, platform) => ({ database_name: name, database: name, state: "ONLINE", platform });
  const platformHeaders = (rows) => headersOf(panels.VIZ.table({ databases: rows }, protectionSpec));
  const platform = {
    boxed: platformHeaders([dbRow("a", "native"), dbRow("b", "native")]),
    managed: platformHeaders([dbRow("a", "native"), dbRow("b", "platform_managed")]),
    managedCells: cellsOf(panels.VIZ.table({ databases: [dbRow("a", "native"), dbRow("b", "platform_managed")] }, protectionSpec)),
  };

  /* Item 32: the Unrateable Rows column of Query Store Overhead. */
  const waitRow = (name, unknowable) => ({ wait_type: name, rows_observed: 4, rows_unknowable: unknowable });
  const overheadHeaders = (rows) => headersOf(panels.VIZ.table({ rows }, { rowsKey: "rows", columns: queries.QS_OVERHEAD_WAIT_COLUMNS }));
  const unrateable = {
    allZero: overheadHeaders([waitRow("QDS_A", 0), waitRow("QDS_B", 0)]),
    someSamples: overheadHeaders([waitRow("QDS_A", 0), waitRow("QDS_B", 2)]),
  };

  /* #12394: the server page's header before the card arrives holds the height of the band the card draws. Both sides come from the shipped code: the
     real head is what fillServerHead draws into the slot for a card (a Healthy card has no reason sentence, a ranked one has one), the held head is
     metricBandsPending. The reason line is held only when the server's last card drew one. fillServerHead is loaded from a copy of the scripts that
     keeps the real charts.js, which the stub above replaces. */
  const realScripts = fs.mkdtempSync(path.join(os.tmpdir(), "tile-truths-real-"));
  let serverPage;
  try {
    fs.cpSync(jsDir, realScripts, { recursive: true });
    fs.writeFileSync(path.join(realScripts, "package.json"), '{ "type": "module" }');
    serverPage = await import(pathToFileURL(path.join(realScripts, "pages", "server.js")).href);
  } finally {
    process.on("exit", () => fs.rmSync(realScripts, { recursive: true, force: true }));
  }
  const shape = (root) => ({
    tiles: findAll(root, (n) => hasClass(n, "metric-chip")).length,
    reasonLines: findAll(root, (n) => hasClass(n, "server-reason")).length,
  });
  const realHead = (isPostgres, reason, more = {}) => {
    const why = new FakeNode("div");
    const card = { server_name: "s", display_name: "s", is_online: true, collector_count: 4, band: reason ? "yellow" : "green", status: reason ? "Warning" : "Healthy", ...(isPostgres ? { is_postgres: true } : {}), ...more };
    serverPage.fillServerHead(new FakeNode("h1"), new FakeNode("span"), new FakeNode("span"), new FakeNode("span"), why, card, reason);
    return shape(why);
  };
  const reasonText = "Memory is above its warning level.";
  const pending = {
    held: hasClass(fleet.metricBandsPending("sqlserver", false), "pending"),
    sqlserverHealthy: { real: realHead(false, null), held: shape(fleet.metricBandsPending("sqlserver", false)) },
    sqlserverRanked: { real: realHead(false, reasonText), held: shape(fleet.metricBandsPending("sqlserver", true)) },
    postgresHealthy: { real: realHead(true, null), held: shape(fleet.metricBandsPending("postgres", false)) },
    postgresRanked: { real: realHead(true, reasonText), held: shape(fleet.metricBandsPending("postgres", true)) },
    unknownHealthy: { real: realHead(true, null), held: shape(fleet.metricBandsPending(null, false)) },
    sqlserverDefault: shape(fleet.metricBandsPending("sqlserver")),
  };

  /* A fresh instance of viewer-local.js over a fake browser store holding `files`, to read back what one instance stored. */
  const viewerLocalUrl = pathToFileURL(path.join(scratch, "viewer-local.js")).href;
  const loadViewerLocal = async (label, files) => {
    const data = new Map(Object.entries(files));
    const fake = { getItem: (k) => (data.has(k) ? data.get(k) : null), setItem: (k, v) => { data.set(k, String(v)); }, removeItem: (k) => { data.delete(k); } };
    Object.defineProperty(globalThis, "localStorage", { value: fake, configurable: true, writable: true });
    try {
      return { mod: await import(viewerLocalUrl + "?" + label), data };
    } finally {
      delete globalThis.localStorage;
    }
  };

  /* #12486: the header's slot holds the band's last height until the card draws the band. The hold is the shipped server.js's and the heights go through the
     shipped viewer-local.js (the real copy for the hold, its own instance over a fake browser store for the round trip). A failure in this section is
     reported as `error` so the tests that read it fail by their own assertion. */
  const headerHeight = await (async () => {
    try {
      const realLocal = await import(pathToFileURL(path.join(realScripts, "viewer-local.js")).href);
      const card = { server_name: "s", display_name: "s", is_online: true, collector_count: 4, band: "green", status: "Healthy" };
      const slotWith = (minHeight) => {
        const n = new FakeNode("div");
        n.style.minHeight = minHeight;
        return n;
      };

      realLocal.rememberHeaderHeight("srv-held", 141.4);
      const held = slotWith("");
      serverPage.holdHeaderHeight(held, realLocal.rememberedHeaderHeight("srv-held"));
      const unseen = slotWith("");
      serverPage.holdHeaderHeight(unseen, realLocal.rememberedHeaderHeight("srv-unseen"));
      const drawn = slotWith("");
      serverPage.holdHeaderHeight(drawn, 141);
      serverPage.fillServerHead(new FakeNode("h1"), new FakeNode("span"), new FakeNode("span"), new FakeNode("span"), drawn, card, null);
      const hold = { held: held.style.minHeight, unseen: unseen.style.minHeight, drawn: drawn.style.minHeight };

      /* renderServer drives the rest. The page's header slot is its second child. The page's fleet read is held with fleetGate and answered with cards for
         other servers only, so the read names no card for the route and the page ends there (showUnknownServer) without drawing panels. */
      const noCardReply = { cards: [{ server_name: "srv-other", display_name: "srv-other", is_online: true, collector_count: 4, band: "green", status: "Healthy" }], worst_servers: [] };
      const settled = async (done) => {
        for (let i = 0; i < 1000 && !done(); i++) await wait(5);
        return done();
      };
      const startPage = (name) => {
        let release;
        fleetGate = new Promise((r) => (release = r));
        const main = new FakeNode("main");
        serverPage.renderServer(main, name, null, { poll: true });
        const tabsSlot = main.children[2];
        return {
          slot: main.children[1],
          answerNoCard: async () => {
            fleetReply = noCardReply;
            release();
            await settled(() => tabsSlot.children.length === 1 && hasClass(tabsSlot.children[0], "error"));
            fleetGate = null;
          },
          /* The read answers with an error status or with a roll-up that holds no cards, and the page goes on to draw its tabs, so the wait ends when the hold is released. */
          answerFailed: async (reply, status) => {
            fleetReply = reply;
            fleetStatus = status;
            release();
            await settled(() => main.children[1].style.minHeight === "");
            fleetGate = null;
            fleetStatus = 200;
          },
        };
      };

      /* A server whose fleet read names no card gives up the height it held while the read was out, and forgets it. */
      realLocal.rememberHeaderHeight("srv-gone", 141);
      const gone = startPage("srv-gone");
      const noCard = { whileOut: gone.slot.style.minHeight };
      await gone.answerNoCard();
      noCard.afterAnswer = gone.slot.style.minHeight;
      noCard.remembered = realLocal.rememberedHeaderHeight("srv-gone");

      /* A reader's open tile keeps the band's measure out of the remembered height, and a band that has drawn keeps its height when a later read names no card. */
      realLocal.rememberHeaderHeight("srv-open", 120);
      const open = startPage("srv-open");
      const longCard = {
        server_name: "srv-open", display_name: "srv-open", is_online: true, collector_count: 4, band: "green", status: "Healthy",
        database_protection_overdue: [1, 2, 3, 4, 5, 6, 7, 8].map((i) => ({ kind: "checkdb", database: "Sales" + i, state: "overdue", age_seconds: 1, text: "Sales" + i + " checkdb" })),
      };
      serverPage.fillServerHead(new FakeNode("h1"), new FakeNode("span"), new FakeNode("span"), new FakeNode("span"), open.slot, longCard, null);
      open.slot.offsetHeight = 300;
      const clamped = () => findAll(open.slot, (n) => hasClass(n, "clamp-lines"));
      const flip = () => clamped().forEach((n) => (n.listeners.click || []).forEach((fn) => fn({ type: "click" })));
      const tileOpen = { clamped: clamped().length };
      flip();
      serverPage.rememberBandHeight(open.slot, "srv-open");
      tileOpen.whileOpen = realLocal.rememberedHeaderHeight("srv-open");
      flip();
      serverPage.rememberBandHeight(open.slot, "srv-open");
      tileOpen.afterClose = realLocal.rememberedHeaderHeight("srv-open");
      await open.answerNoCard();
      noCard.drawnKept = realLocal.rememberedHeaderHeight("srv-open");

      /* A fleet read that failed, or a roll-up with no cards yet, says nothing about the server: the hold goes and the stored height stays. */
      const failedReads = {};
      for (const [name, reply, status] of [["srv-failed", { error: "The fleet read failed." }, 500], ["srv-empty-rollup", { cards: [], worst_servers: [] }, 200]]) {
        realLocal.rememberHeaderHeight(name, 141);
        const page = startPage(name);
        const whileOut = page.slot.style.minHeight;
        await page.answerFailed(reply, status);
        failedReads[name] = { whileOut, afterAnswer: page.slot.style.minHeight, remembered: realLocal.rememberedHeaderHeight(name) };
      }

      const first = await loadViewerLocal("first", {});
      first.mod.rememberHeaderHeight("srv-a", 141.4);
      first.mod.rememberHeaderHeight("srv-b", 120);
      first.mod.rememberHeaderHeight("srv-a", 141.4);
      for (const notAHeight of [0, -5, 5000, NaN, "140", null]) first.mod.rememberHeaderHeight("srv-d", notAHeight);
      const key = first.mod.KEY_HEADER_HEIGHTS;
      const stored = first.data.get(key);
      const second = await loadViewerLocal("second", { [key]: stored });
      const roundTrip = {
        a: second.mod.rememberedHeaderHeight("srv-a"),
        b: second.mod.rememberedHeaderHeight("srv-b"),
        unseen: second.mod.rememberedHeaderHeight("srv-c"),
        notAHeight: second.mod.rememberedHeaderHeight("srv-d"),
      };
      second.mod.forgetHeaderHeight("srv-a");
      roundTrip.forgotten = second.mod.rememberedHeaderHeight("srv-a");
      roundTrip.forgottenStored = JSON.parse(second.data.get(key)).heights.length;

      const parsed = JSON.parse(stored);
      const hashes = parsed.heights.map((pair) => pair[0]);
      const withHeights = (heights) => JSON.stringify({ ...parsed, heights });
      const variants = {
        notJson: "{ not json",
        olderShape: JSON.stringify({ v: parsed.v, hashes }),
        notAnArray: withHeights("tall"),
        words: withHeights(hashes.map((h) => [h, "tall"])),
        zero: withHeights(hashes.map((h) => [h, 0])),
        negative: withHeights(hashes.map((h) => [h, -1])),
        fraction: withHeights(hashes.map((h) => [h, 140.5])),
        huge: withHeights(hashes.map((h) => [h, 5000])),
        noHeight: withHeights(hashes.map((h) => [h])),
      };
      const fallbacks = {};
      for (const [name, text] of Object.entries(variants)) {
        const loaded = await loadViewerLocal("variant-" + name, { [key]: text });
        fallbacks[name] = loaded.mod.rememberedHeaderHeight("srv-a");
      }

      return { hold, noCard, failedReads, tileOpen, roundTrip, order: parsed.heights.map((pair) => pair[1]), fallbacks };
    } catch (e) {
      return { error: String((e && e.stack) || e) };
    }
  })();

  /* #12588: the tab bar's slot reserves the height its tab's note last drew, and one line when none is remembered. The page is the shipped server.js and the heights go
     through the shipped viewer-local.js. A fleet read answered with a card for another server ends each page at showUnknownServer without drawing panels, so the slot's
     first frame is read after renderServer returns and before the answer. The note's measure is set on a note slot handed to settleNoteHeight, the call paintTabs makes. */
  const noteHeight = await (async () => {
    try {
      const realLocal = await import(pathToFileURL(path.join(realScripts, "viewer-local.js")).href);
      const otherCard = { server_name: "srv-other", display_name: "srv-other", is_online: true, collector_count: 4, band: "green", status: "Healthy" };
      const firstFrame = async (name, tabId) => {
        let release;
        fleetGate = new Promise((r) => (release = r));
        fleetReply = { cards: [otherCard], worst_servers: [] };
        const main = new FakeNode("main");
        serverPage.renderServer(main, name, tabId, { poll: true });
        const slot = main.children[2];
        const frame = { className: slot.className, held: slot.style["--tab-note-height"] ?? null };
        release();
        for (let i = 0; i < 1000 && !(slot.children.length === 1 && hasClass(slot.children[0], "error")); i++) await wait(5);
        fleetGate = null;
        return frame;
      };
      const drewNote = (px) => {
        const note = new FakeNode("div");
        note.appendChild(new FakeNode("div"));
        note.offsetHeight = px;
        return note;
      };
      const settle = (note, postgres, id = "io") => {
        const slot = new FakeNode("div");
        serverPage.settleNoteHeight(slot, note, { id }, postgres);
        return slot.style["--tab-note-height"] ?? null;
      };

      realLocal.rememberEngine("srv-note-height-pg", true);
      const firstVisit = await firstFrame("srv-note-height-pg", "io");
      const drawn = { held: settle(drewNote(96), true), stored: realLocal.rememberedNoteHeight(serverPage.noteHeightKey("io", true)) };
      const revisit = await firstFrame("srv-note-height-pg", "io");
      const changed = { held: settle(drewNote(48), true), stored: realLocal.rememberedNoteHeight(serverPage.noteHeightKey("io", true)) };
      const revisitChanged = await firstFrame("srv-note-height-pg", "io");
      const notAHeight = { held: settle(drewNote(0), true), stored: realLocal.rememberedNoteHeight(serverPage.noteHeightKey("io", true)) };
      const noNote = { held: settle(new FakeNode("div"), true), stored: realLocal.rememberedNoteHeight(serverPage.noteHeightKey("io", true)) };
      const revisitNoNote = await firstFrame("srv-note-height-pg", "io");

      /* A height drawn under the other engine's key is not the PostgreSQL tab's. */
      realLocal.rememberEngine("srv-note-height-pg-waits", true);
      settle(drewNote(130), false, "waits");
      const otherEngine = await firstFrame("srv-note-height-pg-waits", "waits");

      /* The page's own write: a card answers a page that reserved the note for a server remembered as PostgreSQL, the page draws the note slot the harness gives a measured
         height, and the height is stored under that engine and tab and held on the page's slot. */
      const startPage = (name, tabId) => {
        let release;
        fleetGate = new Promise((r) => (release = r));
        const main = new FakeNode("main");
        serverPage.renderServer(main, name, tabId, { poll: true });
        const slot = main.children[2];
        const state = () => ({ className: slot.className, held: slot.style["--tab-note-height"] ?? null });
        return {
          before: state(),
          answer: async (answerCard) => {
            fleetReply = { cards: [answerCard], worst_servers: [] };
            release();
            for (let i = 0; i < 1000 && findAll(slot, (n) => hasClass(n, "tab-note-slot")).length === 0; i++) await wait(5);
            fleetGate = null;
            return state();
          },
        };
      };
      const pgCard = { server_name: "srv-note-write", display_name: "srv-note-write", is_online: true, collector_count: 4, band: "green", status: "Healthy", is_postgres: true };
      realLocal.rememberEngine("srv-note-write", true);
      tabNoteSlotHeight = 84;
      const writePage = startPage("srv-note-write", "io");
      const written = { before: writePage.before, after: await writePage.answer(pgCard) };
      written.stored = realLocal.rememberedNoteHeight(serverPage.noteHeightKey("io", true));
      written.otherEngine = realLocal.rememberedNoteHeight(serverPage.noteHeightKey("io", false));

      /* A server remembered as PostgreSQL whose card names SQL Server draws a tab with no note, so the reserve the first frame held is given up. */
      const sqlCard = { server_name: "srv-note-flip", display_name: "srv-note-flip", is_online: true, collector_count: 4, band: "green", status: "Healthy" };
      realLocal.rememberEngine("srv-note-flip", true);
      const flipPage = startPage("srv-note-flip", "io");
      const flipped = { before: flipPage.before, after: await flipPage.answer(sqlCard) };

      return { firstVisit, drawn, revisit, changed, revisitChanged, notAHeight, noNote, revisitNoNote, otherEngine, written, flipped };
    } catch (e) {
      return { error: String((e && e.stack) || e) };
    } finally {
      fleetGate = null;
      tabNoteSlotHeight = undefined;
    }
  })();

  /* #12734: the page head holds the height it last drew at its page width until the card lands, so the badges and the database button wrapping the range control do not move the panels.
     This section has no browser store: each visit loads the shipped server.js afresh over the one in-memory viewer-local.js, which stands in for the store a reloaded tab reads, and sets the head node's measure (two lines when narrow, one when wide), the viewport width, and the head's own width, which a classic vertical scrollbar narrows.
     The section runs before noteSlot, whose fleet reads stay parked on a gate that never opens. A report here is `error` so the tests fail by their own assertion. */
  const headHeight = await (async () => {
    try {
      globalThis.window = globalThis;
      const realLocal = await import(pathToFileURL(path.join(realScripts, "viewer-local.js")).href);
      const serverUrl = pathToFileURL(path.join(realScripts, "pages", "server.js")).href;
      const otherCard = { server_name: "srv-other", display_name: "srv-other", is_online: true, collector_count: 4, band: "green", status: "Healthy" };
      let visits = 0;
      /* The answer is a card for the route, a card for another server, or a failed read, which releases the hold and is seen done once the minimum is gone.
         The width is the viewport's. The head is that wide less a vertical scrollbar's width at the first frame (atRead) and again when the card lands (atStore). */
      const visit = async (name, measure, answer, width = 1000, { atRead = 0, atStore = 0 } = {}) => {
        const page = await import(serverUrl + "?visit" + ++visits);
        globalThis.innerWidth = width;
        headWidth = width - atRead;
        let release;
        fleetGate = new Promise((r) => (release = r));
        const main = new FakeNode("main");
        page.renderServer(main, name, null, { poll: true });
        const head = main.children[0];
        const tabsSlot = main.children[2];
        const frame = { held: head.style.minHeight ?? null, band: main.children[1].style.minHeight ?? null };
        head.offsetHeight = measure;
        headWidth = width - atStore;
        const own = { server_name: name, display_name: name, is_online: true, collector_count: 4, band: "green", status: "Healthy" };
        fleetReply = answer === "failed" ? { error: "The fleet read failed." } : { cards: [answer === "card" ? own : otherCard], worst_servers: [] };
        fleetStatus = answer === "failed" ? 500 : 200;
        const answered = answer === "card"
          ? () => head.children[2].children.length > 0
          : answer === "failed" ? () => head.style.minHeight === "" : () => tabsSlot.children.length === 1 && hasClass(tabsSlot.children[0], "error");
        release();
        for (let i = 0; i < 1000 && !answered(); i++) await wait(5);
        fleetGate = null;
        fleetStatus = 200;
        return { ...frame, after: head.style.minHeight ?? null };
      };

      /* The band's own remembered height is kept apart from the head's. */
      realLocal.rememberHeaderHeight("srv-head-narrow", 141);
      const narrowFirst = await visit("srv-head-narrow", 58, "card");
      const narrowRevisit = await visit("srv-head-narrow", 58, "card");
      const bandAfter = realLocal.rememberedHeaderHeight("srv-head-narrow");

      /* A wider page no longer wraps and draws one line: the revisit at that width holds nothing, as the height held is the one drawn at the other width, and its answer
         replaces the stored pair, so the next visit at the wider width holds one line. */
      const widerRevisit = await visit("srv-head-narrow", 27, "card", 1440);
      const widerNext = await visit("srv-head-narrow", 27, "card", 1440);

      const wideFirst = await visit("srv-head-wide", 27, "card", 1440);
      const wideRevisit = await visit("srv-head-wide", 27, "card", 1440);

      /* A height stored with no width (the band's shape) holds nothing for the head. */
      realLocal.rememberHeaderHeight(serverPage.headHeightKey("srv-head-bare"), 58);
      const bareRevisit = await visit("srv-head-bare", 58, "card");

      /* A classic vertical scrollbar takes its width from the head when the page scrolls. A reload reads the head before the panels make the page scroll and stores it after, so the head's
         own width differs between the read and the store while the viewport's does not: the revisit holds. A page that already scrolls at the first frame holds too. */
      const SCROLLBAR = 17;
      const scrollFirst = await visit("srv-head-scroll", 58, "card", 1000, { atStore: SCROLLBAR });
      const scrollRevisit = await visit("srv-head-scroll", 58, "card", 1000, { atStore: SCROLLBAR });
      const scrollAlreadyScrolling = await visit("srv-head-scroll", 58, "card", 1000, { atRead: SCROLLBAR, atStore: SCROLLBAR });

      /* A measure that is not a height (no layout, zero) or a width that is not a width leaves what the store holds: nothing before a height is stored, the stored pair after. */
      const noLayoutKey = serverPage.headHeightKey("srv-head-nolayout");
      const noLayout = {};
      await visit("srv-head-nolayout", 0, "card");
      noLayout.afterZeroFirst = realLocal.rememberedHeaderHeightAt(noLayoutKey, 1000);
      await visit("srv-head-nolayout", 58, "card");
      noLayout.stored = realLocal.rememberedHeaderHeightAt(noLayoutKey, 1000);
      await visit("srv-head-nolayout", 0, "card");
      noLayout.afterZero = realLocal.rememberedHeaderHeightAt(noLayoutKey, 1000);
      await visit("srv-head-nolayout", undefined, "card");
      noLayout.afterNoMeasure = realLocal.rememberedHeaderHeightAt(noLayoutKey, 1000);
      await visit("srv-head-nolayout", 27, "card", 0);
      noLayout.afterNoWidth = realLocal.rememberedHeaderHeightAt(noLayoutKey, 1000);

      /* A fleet read that fails releases the hold and keeps the stored pair, though the head it left measures differently. */
      await visit("srv-head-failed", 58, "card");
      const failedVisit = await visit("srv-head-failed", 27, "failed");
      const failedStored = realLocal.rememberedHeaderHeightAt(serverPage.headHeightKey("srv-head-failed"), 1000);
      const failedRevisit = await visit("srv-head-failed", 58, "card");

      /* The pair goes through the browser store: a store read again returns the height only at the page width it was drawn at. */
      const storedKey = serverPage.headHeightKey("srv-head-stored");
      const persisted = await loadViewerLocal("head-persisted", {});
      persisted.mod.rememberHeaderHeightAt(storedKey, 58, 1000);
      const storeKey = persisted.mod.KEY_HEADER_HEIGHTS;
      const reloaded = await loadViewerLocal("head-reloaded", { [storeKey]: persisted.data.get(storeKey) });
      const reloadedPair = { sameWidth: reloaded.mod.rememberedHeaderHeightAt(storedKey, 1000), otherWidth: reloaded.mod.rememberedHeaderHeightAt(storedKey, 1440) };

      /* A fleet read that names no card for the route gives up the held height and forgets it. */
      await visit("srv-head-gone", 58, "card");
      const goneVisit = await visit("srv-head-gone", 58, "other");
      const goneRevisit = await visit("srv-head-gone", 58, "other");

      /* One page instance keeps its remembered card across renders, as a tab does within a session. A render answers with a card that has an id, so the head draws its database control,
         and is done once that control has been replaced by the one the answered card draws. */
      const render = async (page, name, serverId, measure) => {
        globalThis.innerWidth = 1000;
        headWidth = 1000;
        let release;
        fleetGate = new Promise((r) => (release = r));
        const main = new FakeNode("main");
        page.renderServer(main, name, null, { poll: true });
        const head = main.children[0];
        const dbSlot = head.children[6];
        const drawn = dbSlot.children[0];
        const frame = { held: head.style.minHeight ?? null };
        head.offsetHeight = measure;
        fleetReply = { cards: [{ server_name: name, display_name: name, server_id: serverId, is_online: true, collector_count: 4, band: "green", status: "Healthy" }], worst_servers: [] };
        release();
        for (let i = 0; i < 1000 && dbSlot.children[0] === drawn; i++) await wait(5);
        fleetGate = null;
        return { ...frame, head };
      };
      const click = (node) => (node.listeners.click || []).forEach((fn) => fn({ type: "click" }));
      const databaseButton = (head) => head.children[6].children[0].children[0];

      /* A revisit inside the session paints the head from the card it remembers and fetches nothing, so there is no answer to release a held height: it holds none. */
      const session = await import(serverUrl + "?session");
      const sessionFirst = await render(session, "srv-head-session", 43, 58);
      const revisitMain = new FakeNode("main");
      session.renderServer(revisitMain, "srv-head-session", null, { poll: false });
      const sessionRevisit = { held: revisitMain.children[0].style.minHeight ?? null };
      const sessionReload = await visit("srv-head-session", 58, "card");

      /* The Databases popover is part of the head, so the head measured while it is open is taller than the head itself: that measure is not remembered, and the next visit holds the last one. */
      databaseListGate = new Promise(() => {});
      const popover = await import(serverUrl + "?popover");
      const popoverFirst = await render(popover, "srv-head-popover", 42, 58);
      click(databaseButton(popoverFirst.head));
      const opened = databaseButton(popoverFirst.head).getAttribute("aria-expanded");
      const popoverOpen = await render(popover, "srv-head-popover", 42, 400);
      const keptOpen = databaseButton(popoverOpen.head).getAttribute("aria-expanded");
      const whileOpen = await visit("srv-head-popover", 58, "card");
      click(databaseButton(popoverOpen.head));
      const closed = databaseButton(popoverOpen.head).getAttribute("aria-expanded");
      await render(popover, "srv-head-popover", 42, 27);
      const afterClose = await visit("srv-head-popover", 27, "card");

      return {
        narrowFirst, narrowRevisit, bandAfter, widerRevisit, widerNext, wideFirst, wideRevisit, bareRevisit, scrollFirst, scrollRevisit, scrollAlreadyScrolling, reloadedPair, noLayout, failedVisit, failedStored, failedRevisit, goneVisit, goneRevisit,
        sessionFirst: { held: sessionFirst.held }, sessionRevisit, sessionReload,
        popover: { opened, keptOpen, whileOpen, closed, afterClose },
      };
    } catch (e) {
      return { error: String((e && e.stack) || e) };
    } finally {
      fleetGate = null;
      fleetStatus = 200;
      databaseListGate = null;
      headWidth = undefined;
      delete globalThis.innerWidth;
      delete globalThis.window;
    }
  })();

  /* #12588: the heights go through the browser store by engine and tab id. A key or value this code would not store is never stored, one that is not readable as a
     height reads as nothing remembered, and the store holds a bounded number. */
  const noteStore = await (async () => {
    try {
      const first = await loadViewerLocal("note-first", {});
      first.mod.rememberNoteHeight("postgres/waits", 96.4);
      first.mod.rememberNoteHeight("sqlserver/queries", 48);
      for (const notAHeight of [0, -5, 5000, NaN, "140", null]) first.mod.rememberNoteHeight("postgres/io", notAHeight);
      first.mod.rememberNoteHeight("mysql/waits", 50);
      first.mod.rememberNoteHeight("postgres/" + "w".repeat(50), 50);
      first.mod.rememberNoteHeight("postgres/Waits", 50);
      const key = first.mod.KEY_NOTE_HEIGHTS;
      const stored = first.data.get(key);
      const second = await loadViewerLocal("note-second", { [key]: stored });
      const roundTrip = {
        waits: second.mod.rememberedNoteHeight("postgres/waits"),
        queries: second.mod.rememberedNoteHeight("sqlserver/queries"),
        notAHeight: second.mod.rememberedNoteHeight("postgres/io"),
        otherEngine: second.mod.rememberedNoteHeight("mysql/waits"),
        longId: second.mod.rememberedNoteHeight("postgres/" + "w".repeat(50)),
        upperCase: second.mod.rememberedNoteHeight("postgres/Waits"),
      };
      second.mod.forgetNoteHeight("postgres/waits");
      roundTrip.forgotten = second.mod.rememberedNoteHeight("postgres/waits");
      roundTrip.forgottenStored = JSON.parse(second.data.get(key)).heights.length;

      const parsed = JSON.parse(stored);
      const keys = parsed.heights.map((pair) => pair[0]);
      const withHeights = (heights) => JSON.stringify({ ...parsed, heights });
      const variants = {
        notJson: "{ not json",
        olderShape: JSON.stringify({ v: parsed.v, keys }),
        notAnArray: withHeights("tall"),
        words: withHeights(keys.map((k) => [k, "tall"])),
        zero: withHeights(keys.map((k) => [k, 0])),
        negative: withHeights(keys.map((k) => [k, -1])),
        fraction: withHeights(keys.map((k) => [k, 140.5])),
        huge: withHeights(keys.map((k) => [k, 5000])),
        noHeight: withHeights(keys.map((k) => [k])),
        numberKey: withHeights(keys.map(() => [7, 96])),
      };
      const fallbacks = {};
      for (const [name, text] of Object.entries(variants)) {
        const loaded = await loadViewerLocal("note-variant-" + name, { [key]: text });
        fallbacks[name] = loaded.mod.rememberedNoteHeight("postgres/waits") ?? loaded.mod.rememberedNoteHeight("sqlserver/queries");
      }

      const crowded = await loadViewerLocal("note-crowded", {});
      for (let i = 0; i < 101; i++) crowded.mod.rememberNoteHeight("postgres/tab" + i, 50 + (i % 5));
      const capped = {
        stored: JSON.parse(crowded.data.get(key)).heights.length,
        oldest: crowded.mod.rememberedNoteHeight("postgres/tab0"),
        newest: crowded.mod.rememberedNoteHeight("postgres/tab100"),
      };

      return { roundTrip, fallbacks, capped };
    } catch (e) {
      return { error: String((e && e.stack) || e) };
    }
  })();

  /* #13667: the strips each tab's note slot holds for a server whose card carries master_figures, and for one whose card does not. */
  const masterFigures = await (async () => {
    try {
      fleetGate = null;
      const base = { is_online: true, collector_count: 4, band: "green", status: "Healthy", engine_edition: 5, is_azure_sql_db: true };
      const drawn = async (name, tabId, extra) => {
        fleetReply = { cards: [{ ...base, ...extra, server_name: name, display_name: name }], worst_servers: [] };
        const main = new FakeNode("main");
        serverPage.renderServer(main, name, tabId, { poll: true });
        const slots = () => findAll(main, (n) => hasClass(n, "tab-note-slot"));
        for (let i = 0; i < 1000 && slots().length === 0; i++) await wait(5);
        return slots()[0].children.map((n) => ({ text: n.textContent, title: findAll(n, (x) => hasClass(x, "info-tip")).map((x) => x.attrs.title)[0] ?? null }));
      };
      const marked = { master_figures: true, master_figures_line: "LINE", master_figures_note: "WHOLE" };
      const result = { marked: {}, plain: {} };
      for (const id of ["overview", "waits", "cpu", "memory", "blocking", "io", "iotrends", "activity", "queries"]) {
        result.marked[id] = await drawn("srv-master", id, marked);
        result.plain[id] = await drawn("srv-plain", id, {});
      }
      return result;
    } catch (e) {
      return { error: String((e && e.stack) || e) };
    }
  })();

  /* #12568: the tab bar's slot reserves the tab note's line before the fleet card arrives. The page is the shipped server.js, and the engine this browser remembers for a
     server goes through the shipped viewer-local.js. The fleet read is held for the whole section, so no card arrives and each class is the slot's first paint. */
  const noteSlot = await (async () => {
    try {
      const realLocal = await import(pathToFileURL(path.join(realScripts, "viewer-local.js")).href);
      realLocal.rememberEngine("srv-note-pg", true);
      realLocal.rememberServerId("srv-note-sql", 7);
      fleetGate = new Promise(() => {});
      const slotClass = (name, tabId) => {
        const main = new FakeNode("main");
        serverPage.renderServer(main, name, tabId, { poll: true });
        return main.children[2].className;
      };
      const result = {
        pgWaits: slotClass("srv-note-pg", "waits"),
        pgIo: slotClass("srv-note-pg", "io"),
        pgOverview: slotClass("srv-note-pg", "overview"),
        pgQueries: slotClass("srv-note-pg", "queries"),
        sqlIo: slotClass("srv-note-sql", "io"),
        sqlQueries: slotClass("srv-note-sql", "queries"),
        unknownIo: slotClass("srv-note-unseen", "io"),
        unknownQueries: slotClass("srv-note-unseen", "queries"),
      };
      // Lets the reads these renders start park on the held fleet read before the finally clears the gate.
      await wait(20);
      return result;
    } catch (e) {
      return { error: String((e && e.stack) || e) };
    } finally {
      fleetGate = null;
    }
  })();

  let protectionRead = null;
  if (process.argv[3]) {
    const input = JSON.parse(fs.readFileSync(process.argv[3], "utf8"));
    const grid = panels.VIZ.table(input, protectionSpec);
    protectionRead = {
      headers: headersOf(grid),
      cells: cellsOf(grid),
      tooltips: findAll(grid, (n) => n.tag === "span" && n.attrs.title).map((n) => n.attrs.title),
      errorLog: tiles(panels.VIZ.stat(input, { stats: config.DATABASE_PROTECTION_SPECS[0].stats }))["Error log"] ?? null,
    };
  }

  console.log(JSON.stringify({
    protectionRead,
    pending,
    headerHeight,
    noteSlot,
    masterFigures,
    noteHeight,
    noteStore,
    headHeight,
    alertSetup, quietChips, cpuSources, workersPastCeiling, runnableWarning, engineChips, blockingTile, windowChips, sweepTiles, skippedCycles, recommendations, pools, semaphoreWords, windowCellClasses, windowHeaderClasses, windowHeaderClassesAfterSort, sortedState, fileIoHeaders, runnable, platform, unrateable,
    deadlockRates,
    protectionChip: chipText("Protection"),
    identityChip: chipText("Identity capacity"),
    bigIdentityChip: bigChip ? bigChip.textContent : null,
    identityClickStopped: stopped,
    hashAfterClick: location.hash,
    scrolledTo: scrolled,
    legacyIdentityChip: legacyChip ? legacyChip.textContent : null,
    boxedLabels: boxed,
    azureLabels: azure,
    summaryUnwatched,
    summaryWatched,
    healthSentenceClasses: findAll(health, (n) => hasClass(n, "stat-sentence")).map((n) => n.textContent),
    healthTiles: findAll(health, (n) => hasClass(n, "stat")).map((n) => n.textContent),
    gapHeadersWithoutAlerts: headersOf(gapsMissing),
    /* #14043: a reply of an older service lacks the covered fields and keeps the panel's own words. */
    gapCoverage: [
      {},
      { covered_severities: [20, 21], covered_errors: [823], covered_alerts_without_operator: [], covered_fired_unnotified: [] },
      { covered_alerts_without_operator: ["Error 825"], covered_fired_unnotified: ["Error 825"] },
    ].map((covered) => {
      const data = { gaps: [], ...covered };
      return [gapSpec.noteFrom(data) || "", panels.VIZ.table(data, gapSpec).textContent];
    }),
    gapHeadersWithAlerts: headersOf(gapsNamed),
    pressure,
    legend,
    perfmonRepeat,
    perfmonPlain,
  }));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
