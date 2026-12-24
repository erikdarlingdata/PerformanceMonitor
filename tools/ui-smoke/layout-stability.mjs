// Rendered layout checks for the server page's Queries tab (#12019). Not part of smoke.mjs: it needs no service and no store. It serves the
// dashboard's own wwwroot from this checkout and answers every /api request with a fixed reply, so each number below is the page's own layout
// for one known answer, in a real Chrome.
//
//   1. The grid's offset is the same before and after the server card arrives (the header tiles hold their place), and the note under the tab
//      strip is the same node.
//   2. Each lower panel of the tab (Query Store Clutter, Long Query Completions, Plan Corrections, Top Procedures, Query Store and Query Store
//      Regressions) is as tall while its read is out as it is after the read answered with enough rows to fill its grid.
//   3. A panel far above the view that never read (the lazy loader skips it) reads once the reader scrolls back up to it.
//   4. On a revisit the header holds the height its band last drew, so the grid moves 2 px or less when a card with extra chips arrives (#12486).
//   5. On a first visit the header holds the engine's usual room, so the grid moves 2 px or less when a SQL Server or a PostgreSQL card arrives (#12527).
//
// UI_SMOKE_CHANNEL picks the browser (default chrome). UI_LAYOUT_ROOT overrides the wwwroot folder (to compare against another checkout).
import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright-core";

const here = path.dirname(fileURLToPath(import.meta.url));
const root = process.env.UI_LAYOUT_ROOT || path.join(here, "..", "..", "Darling", "PerformanceMonitor.Darling.Service", "wwwroot");
const channel = process.env.UI_SMOKE_CHANNEL || "chrome";
const types = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".svg": "image/svg+xml", ".json": "application/json" };

const card = {
  server_name: "SQL1", display_name: "SQL1", server_id: 1, is_online: true, is_postgres: false, status: "Healthy", band: "Healthy", engine_description: "SQL Server",
  total_cpu_percent: 41, cpu_percent: 35, cpu_severity: "Healthy", threads_severity: "Healthy", total_threads: 960, current_workers: 120, requests_waiting_for_threads: 0,
  threads_waiting_for_cpu: 0, memory_mb: 65536, buffer_pool_mb: 50000, has_memory_pressure: false, memory_severity: "Healthy", blocking_count: 2, max_blocking_wait_ms: 2000,
  blocking_severity: "Healthy", deadlock_count: 0, deadlock_severity: "Healthy", deadlock_rate_per_hour: 0, collector_count: 60, healthy_collector_count: 60,
  warning_collector_count: 0, failed_collector_count: 0, collector_severity: "Healthy", window_hours: 1,
};
const rows = (n) => Array.from({ length: n }, (_, i) => ({ database_name: "db" + i, query_text: "select " + i, executions: i, total_cpu_ms: i * 10, query_id: i, plan_id: i, recommendation: "r" + i, reason: "x" }));
const bodies = {
  get_plan_corrections: { recommendations: rows(50), automatic_tuning: [] },
  get_query_store_clutter: { databases: rows(50), window: {} },
  get_long_query_completions: { completions: rows(30) },
  get_top_procedures_by_cpu: { procedures: rows(20) },
  get_query_store_top: { queries: rows(20) },
  get_query_store_regressions: { regressions: rows(50) },
  get_server_properties: {
    engine_edition: 3, product_version: "16.0.4175.1", edition: "Enterprise Edition: Core-based Licensing (64-bit)", product_level: "RTM", product_update_level: "CU16", cpu_count: 32,
    socket_count: 2, cores_per_socket: 8, hyperthread_ratio: 16, physical_memory_mb: 262144, is_clustered: false, is_hadr_enabled: true,
  },
  get_top_queries_by_cpu: { queries: rows(20) },
};

/* #12527: the chip a SQL Server card usually carries past the standard six, with a detail that wraps to three lines. */
const usualSqlChips = {
  database_protection_overdue: [{ kind: "checkdb", database: "Sales", state: "overdue", age_seconds: 1, text: "Sales checkdb, Sales full_backup and Sales log_backup are overdue, and Orders checkdb has never run on this server" }],
};

/* A stub service: `holdReads` makes the reads wait on `release`, `holdCard` makes the fleet card wait on `releaseCard` (`holdCardAgain` re-arms it), `cardExtra` adds fields to the card. `seen` lists the tools read, in order. */
async function startStub({ holdCard = false, holdReads = false, cardExtra = {} }) {
  let release;
  const gate = new Promise((r) => (release = r));
  let releaseCard;
  let cardGate = holdCard ? new Promise((r) => (releaseCard = r)) : Promise.resolve();
  const holdCardAgain = () => { cardGate = new Promise((r) => (releaseCard = r)); };
  const seen = [];
  const server = http.createServer(async (req, res) => {
    const u = new URL(req.url, "http://x");
    if (u.pathname.startsWith("/api/")) {
      const send = (b) => { res.writeHead(200, { "content-type": "application/json" }); res.end(JSON.stringify(b)); };
      if (u.pathname === "/api/fleet") { await cardGate; return send({ cards: [{ ...card, ...cardExtra }], worst_servers: [] }); }
      if (u.pathname === "/api/session") return send({ can_edit: false });
      const m = u.pathname.match(/^\/api\/read\/(\w+)/);
      if (m) {
        seen.push(m[1]);
        if (holdReads) await gate;
        return send(bodies[m[1]] || { status: "empty", message: "none" });
      }
      return send({ status: "empty", message: "none" });
    }
    const f = path.join(root, u.pathname === "/" ? "/index.html" : u.pathname);
    if (!fs.existsSync(f)) { res.writeHead(404); res.end(); return; }
    res.writeHead(200, { "content-type": types[path.extname(f)] || "application/octet-stream" });
    res.end(fs.readFileSync(f));
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  return { url: `http://127.0.0.1:${server.address().port}/#/server/SQL1/queries`, release, releaseCard: () => releaseCard(), holdCardAgain, seen, close: () => server.close() };
}

const failures = [];
const check = (ok, text) => { console.log((ok ? "ok   " : "FAIL ") + text); if (!ok) failures.push(text); };
const browser = await chromium.launch({ channel, headless: true });

/* 1. The card arrives after the first measurement: the stub holds it until the check releases it (#12488). It is a usual SQL Server card, with the
   one extra chip a first visit holds room for (#12527). */
{
  const stub = await startStub({ holdCard: true, cardExtra: usualSqlChips });
  const page = await browser.newPage({ viewport: { width: 1280, height: 900 } });
  await page.goto(stub.url);
  await page.waitForSelector(".tab-note-slot .strip", { timeout: 10000 });
  const probe = () => page.evaluate(() => ({
    grid: document.querySelector(".panel-grid").getBoundingClientRect().top,
    slot: document.querySelector(".subtabs-slot").getBoundingClientRect().top,
    cardIn: document.querySelector(".server-why .pending") === null && document.querySelector(".server-why .metric-bands") !== null,
  }));
  await page.evaluate(() => { document.querySelector(".tab-note-slot .strip").setAttribute("data-mark", "first"); });
  const before = await probe();
  stub.releaseCard();
  await page.waitForFunction(() => document.querySelector(".server-why .pending") === null && document.querySelector(".server-why .metric-bands") !== null, null, { timeout: 10000 });
  await page.evaluate(() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r))));
  const after = await probe();
  check(!before.cardIn && after.cardIn, "the card arrived between the two measurements");
  check(Math.abs(before.grid - after.grid) < 0.5, `grid offset before ${before.grid} and after ${after.grid} the card`);
  check(Math.abs(before.slot - after.slot) < 0.5, `tab strip offset before ${before.slot} and after ${after.slot} the card`);
  check(await page.evaluate(() => document.querySelector(".tab-note-slot .strip").getAttribute("data-mark") === "first"), "the tab note is the same node after the card");
  await page.close();
  stub.close();
}

/* 2. Loading height equals filled height. */
{
  const stub = await startStub({ holdReads: true });
  const page = await browser.newPage({ viewport: { width: 1280, height: 900 } });
  await page.goto(stub.url);
  await page.waitForTimeout(1500);
  await page.evaluate(async () => { for (let y = 0; y < 30000; y += 700) { window.scrollTo(0, y); await new Promise((r) => setTimeout(r, 120)); } window.scrollTo(0, 0); });
  await page.waitForTimeout(800);
  /* Top Queries is left out: under its grid it draws the picked query's trend (a second read), so it is taller filled than its grid alone. */
  const titles = ["Query Store Clutter", "Long Query Completions", "Plan Corrections", "Top Procedures by", "Query Store", "Query Store Regressions"];
  const measure = () => page.evaluate((ts) => Object.fromEntries(ts.map((t) => {
    const all = [...document.querySelectorAll(".panel[data-title]")];
    const p = all.find((x) => x.dataset.title === t) || all.find((x) => x.dataset.title.startsWith(t));
    return [t, p ? Math.round(p.getBoundingClientRect().height * 10) / 10 : null];
  })), titles);
  const loading = await measure();
  stub.release();
  await page.waitForTimeout(2500);
  const filled = await measure();
  for (const t of titles) check(loading[t] !== null && loading[t] === filled[t], `${t}: ${loading[t]} px loading, ${filled[t]} px filled`);
  await page.close();
  stub.close();
}

/* 3. A skipped panel reads when the reader comes back to it. */
{
  const stub = await startStub({});
  const page = await browser.newPage({ viewport: { width: 1280, height: 700 } });
  await page.goto(stub.url);
  await page.waitForTimeout(1500);
  const bottom = await page.evaluate(() => document.documentElement.scrollHeight);
  await page.evaluate((y) => window.scrollTo(0, y), bottom);
  await page.waitForTimeout(1500);
  check(!stub.seen.includes("get_top_procedures_by_cpu"), "after a jump to the bottom, Top Procedures (far above the view) has not read");
  await page.evaluate(() => {
    const p = [...document.querySelectorAll(".panel[data-title]")].find((x) => x.dataset.title.startsWith("Top Procedures"));
    p.scrollIntoView({ block: "start" });
  });
  await page.waitForTimeout(1500);
  check(stub.seen.includes("get_top_procedures_by_cpu"), "after scrolling back up to it, Top Procedures reads");
  await page.close();
  stub.close();
}

/* 4. A revisit holds the header band's last height (#12486). The first visit draws a card with chips past the standard six and a Protection detail past 100
   characters, which wraps to three lines (a tile count does not hold that), and keeps the band's height in the page's storage. The second visit's card
   is held, and the grid below the header must not move by more than 2 px when it is released. */
{
  const extraChips = {
    database_protection_overdue: [{ kind: "checkdb", database: "Sales", state: "overdue", age_seconds: 1, text: "Sales checkdb, Sales full_backup and Sales log_backup are overdue, and Orders checkdb has never run on this server" }],
    identity_capacity: { worst_band: "critical", columns_at_bar: 1, worst_database: "Sales", worst_table: "dbo.Orders", worst_column: "OrderId", worst_percent_used: 100, worst_values_remaining: "0" },
  };
  const stub = await startStub({ cardExtra: extraChips });
  const page = await browser.newPage({ viewport: { width: 1280, height: 900 } });
  const cardIn = () => page.waitForFunction(() => document.querySelector(".server-why .pending") === null && document.querySelector(".server-why .metric-bands") !== null, null, { timeout: 10000 });
  const gridTop = () => page.evaluate(() => document.querySelector(".panel-grid").getBoundingClientRect().top);
  await page.goto(stub.url);
  await cardIn();
  await page.evaluate(() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r))));
  stub.holdCardAgain();
  await page.reload();
  await page.waitForSelector(".server-why .pending", { state: "attached", timeout: 10000 });
  const before = await gridTop();
  stub.releaseCard();
  await cardIn();
  await page.evaluate(() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r))));
  const after = await gridTop();
  check(Math.abs(before - after) <= 2, `revisit: grid offset before ${before} and after ${after} a card with extra chips`);
  await page.close();
  stub.close();
}

/* 5. A first visit holds the engine's usual room (#12527). Nothing is stored for the server, and each card carries the one extra chip its engine
   usually draws. The SQL Server visit is a cold link. The PostgreSQL one is a click on the sidebar, whose fleet roll-up has named the engine. */
{
  const firstVisits = [
    {
      engine: "SQL Server",
      cardExtra: usualSqlChips,
    },
    {
      engine: "PostgreSQL",
      fromFleet: true,
      cardExtra: {
        is_postgres: true, engine_description: "PostgreSQL", total_cpu_percent: null, other_process_cpu_percent: null, total_threads: null, has_memory_pressure: null, memory_mb: null,
        blocking_measured: true, blocking_captures: 2, blocking_detail: "fewer than 3 captures in this window, so this is not banded", pg_connections: 42, pg_max_connections: 100, pg_connection_percent: 42, pg_uptime_seconds: 90000,
        pg_pending_restart_count: 7, pg_pending_restart_advisory: "7 settings are waiting for a restart: autovacuum_freeze_max_age, autovacuum_max_workers, max_logical_replication_workers, max_worker_processes, shared_preload_libraries and 2 more",
      },
    },
  ];
  for (const { engine, fromFleet, cardExtra } of firstVisits) {
    const stub = await startStub({ holdCard: !fromFleet, cardExtra });
    const page = await browser.newPage({ viewport: { width: 1280, height: 900 } });
    const cardIn = () => page.waitForFunction(() => document.querySelector(".server-why .pending") === null && document.querySelector(".server-why .metric-bands") !== null, null, { timeout: 10000 });
    const measure = () => page.evaluate(() => ({ grid: document.querySelector(".panel-grid").getBoundingClientRect().top, band: document.querySelector(".server-why").getBoundingClientRect().height }));
    if (fromFleet) {
      await page.goto(stub.url.replace(/#.*/, "#/fleet"));
      await page.waitForSelector('.server-item[data-server="SQL1"]', { timeout: 10000 });
      stub.holdCardAgain();
      await page.click('.server-item[data-server="SQL1"]');
    } else {
      await page.goto(stub.url);
    }
    await page.waitForSelector(".server-why .pending", { state: "attached", timeout: 10000 });
    await page.evaluate(() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r))));
    const before = await measure();
    stub.releaseCard();
    await cardIn();
    await page.evaluate(() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r))));
    const after = await measure();
    check(Math.abs(before.grid - after.grid) <= 2, `first visit, ${engine}: grid offset before ${before.grid} and after ${after.grid} the card (header ${before.band} and ${after.band} px)`);
    await page.close();
    stub.close();
  }
}

/* 5. The Server Properties tiles keep their columns and height when a long edition name lands (#12839). */
for (const width of [600, 1280, 1440, 2560]) {
  const stub = await startStub({ holdReads: true });
  const page = await browser.newPage({ viewport: { width, height: 900 } });
  await page.goto(stub.url.replace("/queries", "/overview"));
  await page.waitForSelector('.panel[data-title="Server Properties"] .stats.loading', { timeout: 10000 });
  await page.waitForTimeout(500);
  const measure = () => page.evaluate(() => {
    const p = document.querySelector('.panel[data-title="Server Properties"]');
    return { height: p.getBoundingClientRect().height, columns: getComputedStyle(p.querySelector(".stats")).gridTemplateColumns.split(" ").length };
  });
  const loading = await measure();
  stub.release();
  await page.waitForSelector('.panel[data-title="Server Properties"] .stats:not(.loading)', { timeout: 10000 });
  const filled = await measure();
  check(loading.height === filled.height && loading.columns === filled.columns,
    `Server Properties at ${width}: ${loading.columns} columns, ${loading.height} px loading; ${filled.columns} columns, ${filled.height} px filled`);
  await page.close();
  stub.close();
}

await browser.close();
if (failures.length) {
  console.log(failures.length + " layout check(s) failed");
  process.exit(1);
}
console.log("layout-stability passed.");
