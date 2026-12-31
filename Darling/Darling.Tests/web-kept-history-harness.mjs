/* Runs the web viewer's real read path (wwwroot/js/util.js, panels.js and pages/server-tabs.js, plus editor.js for
   an editor scenario and pages/server.js for the offeredRanges scenario) against a scripted /api/read answer and
   prints what the panels fetched and drew as one line of JSON. WebRangeKeptHistoryBehaviourTests and
   WebServerPageRangeTests start it as
       node web-kept-history-harness.mjs <path to wwwroot/js> <scenario>
   The modules are copied into a scratch folder beside a recording stand-in for charts.js (the SVG renderer, which
   needs a real browser), then imported. `fetch` and the DOM are stand-ins: a node tree of plain objects, and a fetch
   that answers each URL from the scenario. Everything else is the shipped code. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { turns } from "./harness-wait.mjs";

const [jsDir, scenarioArg] = process.argv.slice(-2);
/* A scenario may carry one argument after a colon: "offeredRanges:168" is the offeredRanges scenario at 168 hours. */
const [scenario, scenarioValue] = scenarioArg.split(":");
/* A scenario whose name ends in "Local" draws a window note in the browser's zone (#4966): the zone follows the colon
   ("floorLocal:America/New_York"), and the answer the page reads is HARNESS_INPUT, the JSON the server sent. The zone
   is set before anything formats a date, so the page's own localTime renders in it. */
if (scenario.endsWith("Local") && scenarioValue) process.env.TZ = scenarioValue;
const INPUT = process.env.HARNESS_INPUT ? JSON.parse(process.env.HARNESS_INPUT) : null;

class FakeNode {
  constructor(tag, text) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.style = {};
    this.className = "";
    this.text = text == null ? null : String(text);
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
  }
  get firstChild() {
    return this.children[0] || null;
  }
  appendChild(child) {
    /* The loading strip is what a trend redraw puts in the chart slot first; __order keeps it beside the scroll (#7586). */
    if (child.className === "strip loading") (globalThis.__order ||= []).push("redraw");
    this.children.push(child);
    return child;
  }
  removeChild(child) {
    const i = this.children.indexOf(child);
    if (i >= 0) this.children.splice(i, 1);
    return child;
  }
  setAttribute(name, value) {
    this.attrs[name] = String(value);
  }
  getAttribute(name) {
    return name in this.attrs ? this.attrs[name] : null;
  }
  /* Recorded, so a scenario can fire a click or a change (#7586); nothing else in the harness calls them. */
  addEventListener(type, fn) {
    (this.listeners ||= {})[type] = (this.listeners[type] || []).concat(fn);
  }
  fire(type) {
    for (const fn of (this.listeners && this.listeners[type]) || []) fn({ preventDefault() {}, target: this });
  }
  all(pred, acc = []) {
    if (pred(this)) acc.push(this);
    for (const c of this.children) c.all && c.all(pred, acc);
    return acc;
  }
  querySelector(tag) {
    return this.all((n) => n.tag === tag)[0] || null;
  }
  scrollIntoView(opts) {
    (globalThis.__scrolled ||= []).push(opts);
    (globalThis.__order ||= []).push("scroll");
  }
  set textContent(value) {
    this.children = [];
    this.text = String(value);
  }
  get textContent() {
    return (this.text || "") + this.children.map((c) => c.textContent).join("");
  }
}

globalThis.Node = FakeNode;
globalThis.document = {
  createElement: (tag) => new FakeNode(tag),
  createElementNS: (ns, tag) => new FakeNode(tag),
  createTextNode: (text) => new FakeNode("#text", text),
};

const fetches = [];
let answer = () => ({ status: 200, body: {} });
globalThis.fetch = async (url) => {
  fetches.push(String(url));
  const reply = answer(new URL(String(url), "http://viewer.test"));
  const raw = reply.body === undefined ? "" : JSON.stringify(reply.body);
  return { status: reply.status, ok: reply.status >= 200 && reply.status < 300, text: async () => raw };
};

const rejections = [];
process.on("unhandledRejection", (e) => rejections.push(String(e && e.stack ? e.stack : e)));

/* The field config an editor scenario derived, or null. */
let vizcfg = null;

/* The offeredRanges scenario's findings: the hours the server page offers, each read it would ask for more, every
   ranged read it asked for (as "hours engine tool"), and each tab's note as the page renders it. */
let offered = null;
let beyond = null;
let observed = null;
let notes = null;
/* The custom-range scenarios' findings, whatever shape the scenario wants to report. */
let found = null;

/* The modules, unchanged, with charts.js replaced by a stand-in that records the window each chart was given. An
   editor scenario also loads the view editor (editor.js) and the modules it imports, with compose.js (the composed
   panel card, which no editor scenario draws) as a stand-in. editor.js keeps its save-path sample read in a
   module-private function, so the scratch copy appends one line exporting ensureFieldConfigs; nothing else in the
   copy changes. */
const editorScenario = scenario.startsWith("editor");
/* The offeredRanges scenario also loads the server page (pages/server.js and the fleet page it imports). The page
   keeps its Range presets, and the widest of them that it hands tabNote, in module-private constants, so the scratch
   copy appends one line exporting RANGE_OPTIONS and holdSpec, the same way the editor copy exports
   ensureFieldConfigs. */
const serverPageScenario = scenario === "offeredRanges" || scenario.startsWith("custom") || scenario.startsWith("picker") || scenario.startsWith("tabReach");
const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "kept-history-"));
const alertNotebookScenario = scenario.startsWith("alertNotebook");
let modules;
try {
  /* Copy the whole js tree (js/, js/pages/ and every subdirectory) rather than a hand-kept list (#5279): a page module that
     another PR adds then needs no edit here. Only imported files load, so the rest are inert; every stand-in below is
     written AFTER the copy, so it still replaces the real file. */
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    'import { el } from "./util.js";\n' +
      "export const SERIES_COLORS = ['#111', '#222', '#333', '#444', '#555', '#666'];\n" +
      "export const CATEGORICAL_COLORS = SERIES_COLORS;\n" +
      "export const chartCalls = [];\n" +
      "export function normalizeColor(color) { return color; }\n" +
      "export function renderLineChart(opts) {\n" +
      "  chartCalls.push({ windowStart: opts.windowStart, windowEnd: opts.windowEnd, points: (opts.points || []).length, times: (opts.points || []).map((pt) => Date.parse(pt[opts.xKey])) });\n" +
      "  return el('div', { class: 'chart-stub' });\n" +
      "}\n" +
      "export function zoomableLineChart(opts) { return renderLineChart(opts); }\n" +
      "export function chartZoomScope() { return ''; }\n"
  );
  if (editorScenario) {
    fs.writeFileSync(
      path.join(scratch, "editor.js"),
      fs.readFileSync(path.join(jsDir, "editor.js"), "utf8") + "\nexport { ensureFieldConfigs };\n"
    );
    fs.writeFileSync(path.join(scratch, "compose.js"), "export function renderComposedPanelCard() { throw new Error('not drawn here'); }\nexport function forgetStoppedCells() {}\n");
  }
  if (alertNotebookScenario) {
    /* The alert notebook page draws no composed chart here, so compose.js (and the chart renderers it needs) is a stand-in with the names the page and the notebook editor import. */
    fs.writeFileSync(
      path.join(scratch, "compose.js"),
      "export function renderComposedPanelCard() { throw new Error('not drawn here'); }\n" +
        "export function forgetStoppedCells() {}\n" +
        "export function cellRange() { return null; }\n" +
        "export function formatComposedValue(v) { return String(v); }\n" +
        'export { pinRangeLabel } from "./util.js";\n'
    );
  }
  if (serverPageScenario) {
    fs.writeFileSync(
      path.join(scratch, "pages", "server.js"),
      fs.readFileSync(path.join(jsDir, "pages", "server.js"), "utf8") + "\nexport { RANGE_OPTIONS, holdSpec };\n"
    );
  }
  const load = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);
  modules = {
    util: await load("util.js"),
    panels: await load("panels.js"),
    tabs: await load(path.join("pages", "server-tabs.js")),
    charts: await load("charts.js"),
    editor: editorScenario ? await load("editor.js") : null,
    server: serverPageScenario ? await load(path.join("pages", "server.js")) : null,
    views: alertNotebookScenario ? await load(path.join("pages", "views.js")) : null,
    timeRange: serverPageScenario ? await load("time-range.js") : null,
    pageRange: serverPageScenario ? await load("page-range.js") : null,
    pgLogs: serverPageScenario ? await load(path.join("pages", "pg-logs-link.js")) : null,
  };
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}

const refusal = (asked, kept, days) => ({
  status: 400,
  body: {
    status: "invalid",
    message: "hours_back value '" + asked + "' exceeds maximum of " + kept + " hours (" + days + " days). Use a smaller value.",
  },
});
const data = (body) => ({ status: 200, body });
const asked = (url) => url.searchParams.get("hours");
const tool = (url) => url.pathname.replace("/api/read/", "");

const CPU = { samples: [{ sample_time: "2026-01-01T00:00:00", cpu: 5 }] };
const cpuPanel = {
  title: "CPU Utilization",
  read: "get_cpu_utilization",
  params: { server: "SRV1", hours: 720 },
  viz: "line",
  rowsKey: "samples",
  xKey: "sample_time",
  series: [{ key: "cpu", label: "CPU" }],
};
const RANGE = { hours: 720, label: "last 30 days" };

/* #4966: a grid read whose table starts covering the server after the window does answers with these three fields. */
const FLOOR_NOTE =
  "partial window: this panel's data starts at 2026-01-02 00:00 UTC, after the window's start at 2025-12-26 00:00 UTC. " +
  "The panel covers 2026-01-02 00:00 to 2026-01-03 00:00 UTC.";
const WAITING_TASKS_FLOOR = {
  tasks: [{ wait_type: "LCK_M_X", wait_duration_ms: 250 }],
  window_truncated: true,
  effective_start: "2026-01-02T00:00:00.0000000",
  truncation_note: FLOOR_NOTE,
};
const waitingTasksPanel = {
  title: "Waiting Tasks",
  read: "get_waiting_tasks",
  params: { server: "SRV1", hours: 168 },
  viz: "table",
  rowsKey: "tasks",
  columns: [{ key: "wait_type", label: "Wait type" }],
  emptyText: "No waiting tasks in this window.",
};

/* The Queries tab's Query Store grid: it names `truncation_note` as its own note (#4231), so the loader draws it. */
const queryStorePanel = {
  title: "Query Store",
  read: "get_query_store_top",
  params: { server: "SRV1", hours: 168, top: 20 },
  viz: "table",
  rowsKey: "queries",
  columns: [{ key: "query_id", label: "Query" }],
  emptyText: "No Query Store rows in this window.",
  noteKey: "truncation_note",
};

/* A body for the reads whose rows start a second read (the wait, counter and query pickers), so the trend reads
   behind them are fetched too, each with a measured value to draw. Every other read answers an empty object. */
const PICKER_ROWS = {
  get_wait_stats: { waits: [{ wait_type: "LCK_M_X" }] },
  get_wait_trend: { trend: [{ time: "2026-01-01T00:00:00", wait_time_ms_per_second: 1, signal_wait_time_ms_per_second: 0 }] },
  get_perfmon_stats: { counters: [{ counter_name: "Batch Requests/sec" }] },
  get_perfmon_trend: { trend: [{ time: "2026-01-01T00:00:00", value: 100, per_second: 1 }] },
  get_top_queries_by_cpu: { queries: [{ query_hash: "0x1", database_name: "db1", query_text: "select 1" }] },
};

/* Let every read and every retry settle (each one is a few promise hops). A scenario that settles once per
   tab turns the event loop with setImmediate alone, which waits for no timer. */
const settle = async () => {
  await turns(200);
};
const settleFast = async () => {
  for (let i = 0; i < 200; i++) await new Promise((r) => setImmediate(r));
};

/* One server tab built at RANGE with one read answering `body` and every other read answering nothing. Each panel the
   tab drew is marked with its heading (the `where` the strips report), so a notice comes back naming its panel. */
const tabFloor = (tabId, read, body) => {
  answer = (url) => data(tool(url) === read ? body : {});
  const tab = modules.tabs.SERVER_TABS.find((t) => t.id === tabId);
  const panels = [].concat(tab.build("SRV1", RANGE));
  for (const panel of panels) panel.where = panel.children[0] ? panel.children[0].textContent : "";
  return panels;
};

/* The PostgreSQL tabs, the same way (#4966): one read answering `body`, every other read answering nothing. */
const pgTabFloor = (tabId, read, body) => {
  answer = (url) => data(tool(url) === read ? body : {});
  const tab = modules.tabs.POSTGRES_TABS.find((t) => t.id === tabId);
  const panels = [].concat(tab.build("SRV1", RANGE));
  for (const panel of panels) panel.where = panel.children[0] ? panel.children[0].textContent : "";
  return panels;
};

/* Enough of each PostgreSQL window read's answer for every panel of its fanout to draw (a stat tile needs one of its keys). */
const PG_WINDOW_BODIES = {
  get_pg_top_queries: { evictions: { eviction_passes_in_window: 0, max_entries: 5000 }, queries: [{ queryid: "1" }] },
  get_pg_blocking: { captures_total: 10, captures_with_blocking: 1, chains: [{ root_pid: 1 }], cycles: [{ pid: 2 }] },
  get_pg_database_stats: { database_count: 1, databases: [{ database_name: "db1", sessions_killed: 0 }] },
  get_pg_session_states: { captures_in_window: 3, sessions: [{ pid: 1 }] },
  get_pg_io_stats: { combinations_returned: 1, combinations: [{ backend_type: "client backend" }] },
  get_pg_replication_stats: { replicas: [{ application_name: "r1" }] },
  get_pg_database_trend: { points: [{ collection_time: "2026-01-01T00:00:00" }] },
  get_pg_query_duration_trend: { points: [{ collection_time: "2026-01-01T00:00:00" }] },
  get_pg_wait_trend: { points: [{ collection_time: "2026-01-01T00:00:00" }] },
  get_pg_io_trend: { points: [{ collection_time: "2026-01-01T00:00:00" }] },
  get_pg_plans: { plans: [{ query_id: 1 }] },
  get_pg_autovacuum_health: { tables_returned: 1, growing_count: 1, tables: [{ table_name: "t1" }] },
  get_pg_replication_slots: { slot_count: 1, worst_slot: "s1", slots: [{ slot_name: "s1" }] },
  get_pg_xmin_horizon: { winning_source: "session", winning_xmin_age: 5, holders: [{ source: "session" }] },
  get_pg_wraparound_risk: {
    worst_database: "db1", worst_pct_toward_wraparound: 1, thresholds: { failsafe_engages_around_pct: 74.5 }, databases: [{ database_name: "db1" }],
  },
  get_pg_write_stats: { checkpoints_timed: 4, checkpoints_requested: 1 },
  get_pg_index_usage: { indexes_returned: 1, indexes: [{ index: "ix1" }] },
};

const scenarios = {
  // #4966: every panel of a PostgreSQL window read's fanout draws the note (the value is "tab|read"), the stat tiles with the grids.
  floorPg: () => {
    const [tabId, read] = scenarioValue.split("|");
    return pgTabFloor(tabId, read, { ...PG_WINDOW_BODIES[read], window_truncated: true, truncation_note: FLOOR_NOTE });
  },
  // The page asks for 30 days; the read keeps 7 and says so; the retry at 168 hours answers.
  loaderRefused: () => {
    answer = (url) => (asked(url) === "720" ? refusal(720, 168, 7) : data(CPU));
    return [modules.panels.renderPanel(cpuPanel)];
  },
  // The retry answers the empty envelope: the notice still says which window the empty answer covers.
  loaderRefusedEmpty: () => {
    answer = (url) => (asked(url) === "720" ? refusal(720, 168, 7) : data({ status: "empty", message: "No CPU samples in this window." }));
    return [modules.panels.renderPanel(cpuPanel)];
  },
  // A read that keeps 30 days answers the first call, and nothing about the panel changes.
  loaderAccepted: () => {
    answer = () => data(CPU);
    return [modules.panels.renderPanel(cpuPanel)];
  },
  // A failure that is not a window refusal stays an error, with no second call.
  loaderOtherError: () => {
    answer = () => ({ status: 500, body: { error: "The store did not answer." } });
    return [modules.panels.renderPanel(cpuPanel)];
  },
  // A row-cap refusal says "exceeds maximum of 1000" with no hours: it is not a window refusal.
  loaderTopRefusal: () => {
    answer = () => ({ status: 400, body: { status: "invalid", message: "top value '1001' exceeds maximum of 1000. Use a smaller value." } });
    return [modules.panels.renderPanel(cpuPanel)];
  },
  // The retry is refused too (the read now keeps less than it said): there is no third call.
  loaderRefusedTwice: () => {
    answer = (url) => (asked(url) === "720" ? refusal(720, 168, 7) : refusal(asked(url), 96, 4));
    return [modules.panels.renderPanel(cpuPanel)];
  },
  // #4966: a grid whose response says its table starts covering the server after the window does shows that note.
  floorTableTruncated: () => {
    answer = () => data(WAITING_TASKS_FLOOR);
    return [modules.panels.renderPanel(waitingTasksPanel)];
  },
  // The same grid over a window the table covered: the response carries no floor fields, and the grid draws none.
  floorTableCovered: () => {
    answer = () => data({ tasks: WAITING_TASKS_FLOOR.tasks });
    return [modules.panels.renderPanel(waitingTasksPanel)];
  },
  // A chart over a response that carries the fields draws no strip: its time axis already spans the asked range.
  floorChartIgnored: () => {
    answer = () => data({ ...CPU, window_truncated: true, truncation_note: FLOOR_NOTE });
    return [modules.panels.renderPanel(cpuPanel)];
  },
  // A grid that names `truncation_note` as its own note (the Queries tab's grids) draws it once, not twice.
  floorOwnNoteOnce: () => {
    answer = () => data(WAITING_TASKS_FLOOR);
    return [modules.panels.renderPanel({ ...waitingTasksPanel, noteKey: "truncation_note" })];
  },
  // #4966: the window notes in the browser's zone. Each draws the answer the server sent (HARNESS_INPUT) through a panel
  // that shows its `truncation_note`: a grid that has none of its own (the Waiting Tasks grid), a descriptor grid that
  // names the note as its own (the Query Store grid on the Queries tab), and the hand-built Top Queries composite.
  floorLocal: () => {
    answer = () => data(INPUT);
    return [modules.panels.renderPanel(waitingTasksPanel)];
  },
  queryStoreLocal: () => {
    answer = () => data(INPUT);
    return [modules.panels.renderPanel(queryStorePanel)];
  },
  // #7586: a row's History button on the Top Queries card selects that row in the Query picker, draws its trend and scrolls to it. The
  // real closure runs: the click is fired on the second row's button, and the picker's select and the trend read are looked at.
  historyPicksRow: async () => {
    answer = (url) =>
      tool(url) === "get_top_queries_by_cpu"
        ? data({
            queries: [
              { query_hash: "0xAAA", database_name: "db1", query_text: "select 1" },
              { query_hash: "0xBBB", database_name: "db2", query_text: "select 2" },
            ],
          })
        : data({});
    const card = modules.tabs.topQueriesPanel("SRV1", RANGE);
    await settleFast();
    const buttons = card.all((n) => n.tag === "button" && n.textContent === "History");
    const select = card.all((n) => n.tag === "select" && n.attrs["aria-label"] === "Query")[0];
    const trendReads = () => fetches.filter((f) => f.includes("get_query_trend")).map((f) => Object.fromEntries(new URL(f, "http://viewer.test").searchParams));
    const before = trendReads().length;
    const startedOn = select.value;
    globalThis.__order = [];
    buttons[1].fire("click");
    const order = globalThis.__order.slice();
    await settleFast();
    found = { buttons: buttons.length, startedOn, selected: select.value, before, reads: trendReads().slice(before), scrolled: (globalThis.__scrolled || []).length, order };
    return [card];
  },
  topQueriesLocal: () => {
    answer = (url) => (tool(url) === "get_top_queries_by_cpu" ? data(INPUT) : data({}));
    return [modules.tabs.topQueriesPanel("SRV1", RANGE)];
  },
  // #7538, #7651: the Top Queries composite draws the left-out sentence from the reply's own fields, after the window note and before the grid.
  // `found.order` is every notice and grid under the card in the order the page drew them.
  topQueriesLeftOutOrder: async () => {
    answer = (url) => (tool(url) === "get_top_queries_by_cpu" ? data(INPUT) : data({}));
    const card = modules.tabs.topQueriesPanel("SRV1", RANGE);
    await settleFast();
    found = {
      order: card
        .all((n) => n.tag === "table" || /^strip notice( plain-note)?$/.test(n.className || ""))
        .map((n) => (n.tag === "table" ? "table" : "notice: " + n.textContent)),
    };
    return [card];
  },
  // The Wait Stats composite draws the note above its grid.
  floorWaitStats: () => {
    answer = (url) =>
      tool(url) === "get_wait_stats"
        ? data({ waits: [{ wait_type: "LCK_M_X" }], window_truncated: true, truncation_note: FLOOR_NOTE })
        : data({ trend: [{ time: "2026-01-01T00:00:00", wait_time_ms_per_second: 1 }] });
    return [modules.tabs.waitsPanel("SRV1", RANGE)];
  },
  // #4966: a stat tile over a windowed read draws the note too (a stat is not a chart: its figures are the window's).
  floorStatDraws: () => {
    answer = () => data({ total: 5, window_truncated: true, truncation_note: FLOOR_NOTE });
    return [modules.panels.renderPanel({ title: "Totals", read: "get_x", params: { server: "SRV1", hours: 168 }, viz: "stat", stats: [{ key: "total", label: "Total" }] })];
  },
  // A descriptor that opts out of the note draws none, over the same truncated answer.
  floorOptOut: () => {
    answer = () => data(WAITING_TASKS_FLOOR);
    return [modules.panels.renderPanel({ ...waitingTasksPanel, windowNote: false })];
  },
  // A descriptor with a floorKey reads the nested fields, and a top-level pair beside them is not what it draws.
  floorNested: () => {
    answer = () =>
      data({
        tasks: WAITING_TASKS_FLOOR.tasks,
        window: { window_truncated: true, truncation_note: "nested: the raw tier starts later" },
        window_truncated: true,
        truncation_note: "top level: not this one",
      });
    return [modules.panels.renderPanel({ ...waitingTasksPanel, floorKey: "window" })];
  },
  // The server tabs' own specs. Each scenario answers one read with the fields a truncated window carries and marks
  // every panel the tab drew with its heading, so the test can say which panels drew the note.
  floorMemoryGrants: () => tabFloor("memory", "get_memory_grants", {
    window_truncated: true, truncation_note: FLOOR_NOTE,
    window: [{ pool_id: 1, snapshots_in_window: 3 }], grants: [{ pool_id: 1, waiter_count: 0 }],
  }),
  floorResourceSemaphore: () => tabFloor("memory", "get_resource_semaphore", {
    window_truncated: true, truncation_note: FLOOR_NOTE,
    window: [{ pool_id: 1, resource_semaphore_id: 0, snapshots_in_window: 3 }], grants: [{ pool_id: 1, resource_semaphore_id: 0 }],
  }),
  floorPlanCorrections: () => tabFloor("queries", "get_plan_corrections", {
    window_truncated: true, truncation_note: FLOOR_NOTE,
    recommendations: [{ database_name: "db1", query_id: 1 }], automatic_tuning: [{ database_name: "db1" }],
  }),
  // An empty Plan Corrections answer: the note rides on the envelope. With the flag set it draws; without it, none.
  floorPlanCorrectionsEmpty: () => tabFloor("queries", "get_plan_corrections", {
    status: "empty", message: "No plan corrections in this window.", window_truncated: true, truncation_note: FLOOR_NOTE,
  }),
  floorPlanCorrectionsEmptyUntruncated: () => tabFloor("queries", "get_plan_corrections", {
    status: "empty", message: "No plan corrections in this window.",
  }),

  floorClutter: () => tabFloor("queries", "get_query_store_clutter", {
    databases: [{ database_name: "db1" }],
    qs_overhead: { wait_stats: { included: [{ wait_type: "QDS_X" }] }, memory_clerk: { latest_memory_mb: 1 } },
    window: { window_truncated: true, truncation_note: "nested: the raw tier starts later", plan_churn_effective_hours_back: 96, wait_effective_hours_back: 72 },
  }),
  // A hand-built composite over one read (File I/O).
  fileIoRefused: () => {
    answer = (url) => (asked(url) === "720" ? refusal(720, 168, 7) : data({ trend: [{ time: "2026-01-01T00:00:00", database_name: "db1", file_type: "ROWS", avg_read_latency_ms: 4 }] }));
    return [modules.tabs.fileIoPanel("SRV1", RANGE)];
  },
  fileIoAccepted: () => {
    answer = () => data({ trend: [{ time: "2026-01-01T00:00:00", database_name: "db1", file_type: "ROWS", avg_read_latency_ms: 4 }] });
    return [modules.tabs.fileIoPanel("SRV1", RANGE)];
  },
  // The Wait Stats composite: its table read keeps 7 days, the trend read beside it accepts 30 and is unchanged.
  waitsTableRefusedTrendAccepted: () => {
    answer = (url) =>
      tool(url) === "get_wait_stats"
        ? asked(url) === "720" ? refusal(720, 168, 7) : data(PICKER_ROWS.get_wait_stats)
        : data({ trend: [{ time: "2026-01-01T00:00:00", wait_time_ms_per_second: 1 }] });
    return [modules.tabs.waitsPanel("SRV1", RANGE)];
  },
  // The view editor's save path: a table panel with no fields asks its read for a sample to derive them from. The
  // panel asks for 30 days and the read keeps 7, so the sample must come from the retry, as the preview's does.
  editorSampleRefused: async () => {
    answer = (url) => (asked(url) === "720" ? refusal(720, 168, 7) : data(CPU));
    const panel = { read: "get_cpu_utilization", viz: "table", params: { server: "SRV1", hours: 720 }, vizcfg: null };
    await modules.editor.ensureFieldConfigs(
      { panels: [panel] },
      { reads: [{ name: "get_cpu_utilization", params: [{ name: "server" }, { name: "hours" }] }] }
    );
    vizcfg = panel.vizcfg;
    return [];
  },
  // Every tab of both registries at 30 days, with every read refusing it: each one is asked again at 168 hours.
  census: () => {
    answer = (url) => (asked(url) === "720" ? refusal(720, 168, 7) : data(PICKER_ROWS[tool(url)] || {}));
    const nodes = [];
    for (const registry of [modules.tabs.SERVER_TABS, modules.tabs.POSTGRES_TABS]) {
      for (const tab of registry) nodes.push(...[].concat(tab.build("SRV1", RANGE)));
    }
    return nodes;
  },
  // Every range the server page's Range offers, through every tab of both registries, against reads that refuse
  // more than the scenario's hours the way the capped reads do. Each read the page would ask for more than that is
  // listed by range, registry and tab. What each tab draws is mounted too, under a node that names its range and tab,
  // so a notice or an error the page shows at an offered range comes back saying where.
  offeredRanges: async () => {
    /* The catalog (HARNESS_INPUT, the real /api/catalog body) gives each read's reach; a read without a row, and a run without a
       catalog, take the scenario's value (the common 168 hours). A tab offers the presets within the smallest reach of its
       `reachReads` (#5562 review r1 M4), and each read refuses what its own catalog row does not take. */
    const maxHours = Number(scenarioValue);
    const catalog = INPUT || { reads: [] };
    const readReach = (name) => {
      const entry = (catalog.reads || []).find((r) => r.name === name);
      return entry ? modules.pageRange.readsReachHours(catalog, [name]) : maxHours;
    };
    answer = (url) => {
      const hours = Number(asked(url));
      const max = readReach(tool(url));
      return hours > max ? refusal(hours, max, Math.round(max / 24)) : data(PICKER_ROWS[tool(url)] || {});
    };
    const tabReach = (tab) => (catalog.reads && tab.reachReads ? modules.pageRange.readsReachHours(catalog, tab.reachReads) : maxHours);
    const allTabs = [["SQL Server", modules.tabs.SERVER_TABS], ["PostgreSQL", modules.tabs.POSTGRES_TABS]].flatMap(([engine, registry]) => registry.map((tab) => [engine, tab]));
    /* `offered` is the presets EVERY tab offers; `reaches` is each tab's own longest, and `undeclared` the windowed reads a tab made
       that its `reachReads` does not name (a list that missed one would lift the tab's reach past a read that refuses it). */
    const common = Math.min(...allTabs.map(([, tab]) => tabReach(tab)));
    offered = modules.server.RANGE_OPTIONS.filter((option) => option.hours <= common).map((option) => option.hours);
    found = { reaches: {}, undeclared: [], offeredBy: {} };
    beyond = [];
    observed = [];
    notes = [];
    const drawn = [];
    for (const option of modules.server.RANGE_OPTIONS) {
      for (const [engine, registry] of [["SQL Server", modules.tabs.SERVER_TABS], ["PostgreSQL", modules.tabs.POSTGRES_TABS]]) {
        for (const tab of registry) {
          if (option.hours > tabReach(tab)) continue;
          (found.offeredBy[engine + " " + tab.id] ||= []).push(option.hours);
          const before = fetches.length;
          const holder = new FakeNode("div");
          holder.where = option.label + ": " + engine + " " + tab.id + " tab";
          modules.util.mount(holder, tab.build("SRV1", { hours: option.hours, label: option.label }));
          drawn.push(holder);
          await settleFast();
          for (const fetched of fetches.slice(before)) {
            const url = new URL(fetched, "http://viewer.test");
            if (asked(url) !== null) {
              observed.push(option.hours + " " + engine + " " + tool(url));
              if (!(tab.reachReads || []).includes(tool(url)) && !found.undeclared.includes(engine + " " + tab.id + " " + tool(url))) {
                found.undeclared.push(engine + " " + tab.id + " " + tool(url));
              }
            }
            if (Number(asked(url)) > readReach(tool(url))) {
              beyond.push(option.label + ": " + engine + " " + tab.id + " tab, " + tool(url) + " asked for " + asked(url) + " hours");
            }
          }
        }
      }
    }
    for (const [engine, registry] of [["SQL Server", modules.tabs.SERVER_TABS], ["PostgreSQL", modules.tabs.POSTGRES_TABS]]) {
      for (const tab of registry) {
        found.reaches[engine + " " + tab.id] = tabReach(tab);
        const note = modules.tabs.tabNote(tab, tabReach(tab));
        if (note) {
          notes.push(engine + " " + tab.id + ": " + note.textContent);
        }
      }
    }
    return drawn;
  },
};

/* ── custom range (server page) ── */
const T0 = "2026-01-02T07:15:00.000Z";
const T1 = "2026-01-02T10:30:00.000Z";
const NOW = Date.parse("2026-06-01T00:00:00.000Z");
const customServerPage = async (server, opts) => {
  const holder = new FakeNode("div");
  modules.server.renderServer(holder, server, "cpu", opts);
  await settleFast();
  return holder;
};
const cpuRows = ["2026-01-02T06:00:00", "2026-01-02T07:30:00", "2026-01-02T09:00:00", "2026-01-02T10:00:00", "2026-01-02T11:00:00"].map((t) => ({ sample_time: t, cpu: 5 }));
Object.assign(scenarios, {
  // The mapping from a picked pair to as_of + whole hours, and every refusal.
  customMapping: () => {
    const r = (a, b) => modules.server.resolveCustomRange(Date.parse(a), Date.parse(b), NOW);
    found = {
      rounded: r(T0, T1),
      exact: r("2026-01-02T06:30:00.000Z", T1),
      subHour: r("2026-01-02T10:00:00.000Z", T1),
      tooShort: r("2026-01-02T10:27:00.000Z", T1),
      reversed: r(T1, T0),
      future: r("2026-05-31T00:00:00.000Z", "2026-06-02T00:00:00.000Z"),
      tooWide: r("2025-12-01T00:00:00.000Z", "2026-01-02T00:00:00.000Z"),
      live: modules.server.resolveCustomRange(NOW - 5 * 3600000, NOW - 1000, NOW),
    };
    return [];
  },
  // #12805: the address's range is read, an unreadable one gives the default, and a picked one is written back.
  customAddress: async () => {
    answer = (url) => (url.pathname === "/api/fleet" ? data({ cards: [] }) : data({ samples: cpuRows }));
    globalThis.location = { hash: "#/server/SRV1/cpu?range=fixed:2026-01-02T07:15:00Z/2026-01-02T10:30:00Z" };
    globalThis.history = { replaceState: (state, title, url) => { globalThis.location.hash = url; } };
    const holder = await customServerPage("SRV1");
    const shown = () => ({ hours: modules.server.rangeContext(NOW).hours, hash: globalThis.location.hash });
    const out = { linked: shown() };
    globalThis.location.hash = "#/server/SRV1/cpu?range=nonsense";
    await customServerPage("SRV1");
    out.unreadable = shown();
    modules.server.applyCustomRange("SRV1", Date.parse(T0), Date.parse(T1), NOW);
    await settleFast();
    out.picked = shown();
    found = out;
    return [holder];
  },
  // #13394: a visited tab at the default, a bare tab link, a wider pick there, another bare link, then Back to the first two.
  customBack: async () => {
    answer = (url) => (url.pathname === "/api/fleet" ? data({ cards: [] }) : data({ samples: cpuRows }));
    globalThis.location = { hash: "#/server/SRV1/cpu" };
    globalThis.history = { replaceState: (state, title, url) => { globalThis.location.hash = url; } };
    const open = async (hash) => {
      globalThis.location.hash = hash;
      await customServerPage("SRV1");
      return { hours: modules.server.rangeContext(NOW).hours, hash: globalThis.location.hash };
    };
    const first = await open("#/server/SRV1/cpu");
    await open("#/server/SRV1/waits");
    modules.server.holdSpec("SRV1", modules.timeRange.relativeSpec(168 * 3600000), Date.now());
    const wide = await open("#/server/SRV1/waits");
    found = { first, wide, bareLink: await open("#/server/SRV1/io"), back: await open(first.hash), forward: await open(wide.hash) };
    return [];
  },
  // #13394: the Log Events card's link carries the server page's own range, and the log page reads that range.
  customLogLink: async () => {
    answer = (url) => (url.pathname === "/api/fleet" ? data({ cards: [] }) : data({ samples: cpuRows }));
    globalThis.location = { hash: "#/server/SRV1/cpu" };
    await customServerPage("SRV1");
    const read = (spec) => {
      modules.server.holdSpec("SRV1", spec, NOW);
      const card = modules.pgLogs.withPgLogsLink(new FakeNode("section"), "SRV1", modules.server.rangeContext(NOW));
      const link = card.children[card.children.length - 1];
      return modules.pgLogs.pgLogsReadParams(modules.pgLogs.pgLogsRoute(link.href || link.attrs.href), NOW);
    };
    found = {
      live: read(modules.timeRange.relativeSpec(30 * 60000)),
      finished: read(modules.timeRange.fixedSpec(Date.parse("2026-01-02T10:00:00.000Z"), Date.parse(T1))),
      preset: read(modules.timeRange.relativeSpec(4 * 3600000)),
    };
    return [];
  },
  // #5562: a range under an hour is fetched as the whole hour that holds it and trimmed to the exact pair, and the picker's choices
  // reach the page as whole-hour presets (no trimming) or as custom ranges (trimmed).
  pickerSubHour: async () => {
    answer = (url) => (url.pathname === "/api/fleet" ? data({ cards: [] }) : data({ samples: cpuRows }));
    await customServerPage("SRV1");
    const before = fetches.length;
    const err = modules.server.holdSpec("SRV1", modules.timeRange.fixedSpec(Date.parse("2026-01-02T10:00:00.000Z"), Date.parse(T1)), NOW);
    const ctx = modules.server.rangeContext(NOW);
    const cpu = await modules.util.readTool("get_cpu_utilization", { server: "SRV1", hours: ctx.hours });
    found = { err, hours: ctx.hours, label: ctx.label, custom: ctx.custom === true, reads: fetches.slice(before), rows: cpu.data.samples.length };
    return [];
  },
  // #7932: a picked range whose end has not arrived (today's date alone, a date-box end later today) is read live up to now, so the page
  // context, the label and the chart window end at now too; the range key still names the picked pair, so a tab switch matches it.
  pickerFutureEnd: async () => {
    answer = (url) => (url.pathname === "/api/fleet" ? data({ cards: [] }) : data({ samples: cpuRows }));
    await customServerPage("SRV1");
    const start = NOW - 6 * 3600000;
    const end = NOW + 6 * 3600000;
    const err = modules.server.holdSpec("SRV1", modules.timeRange.fixedSpec(start, end), NOW);
    const ctx = modules.server.rangeContext(NOW);
    const axis = modules.util.windowFromHours(ctx.hours);
    found = { err, hours: ctx.hours, label: ctx.label, endMs: ctx.endMs, axisEnd: axis ? axis.windowEnd : null, rangeKey: ctx.rangeKey, now: NOW, pickedKey: "custom:" + start + "-" + end };
    return [];
  },
  // Every preset and calendar period the picker offers, held for a server in the browser's zone (the scenario name carries it).
  pickerPresetsLocal: async () => {
    answer = (url) => (url.pathname === "/api/fleet" ? data({ cards: [] }) : data({ samples: cpuRows }));
    await customServerPage("SRV1");
    const tr = modules.timeRange;
    const out = {};
    for (const spec of [...tr.ROLLING_PRESETS, ...tr.CALENDAR_PRESETS]) {
      const err = modules.server.holdSpec("SRV1", spec, NOW);
      const ctx = modules.server.rangeContext(NOW);
      out[tr.specId(spec)] = { err, hours: ctx.hours, label: ctx.label, custom: ctx.custom === true };
    }
    found = out;
    return [];
  },
  // A past-end custom range through the page: its reads carry as_of=end and the rounded hours.
  customPageReads: async () => {
    answer = (url) => (url.pathname === "/api/fleet" ? data({ cards: [] }) : data({ samples: cpuRows }));
    const holder = await customServerPage("SRV1");
    const before = fetches.length;
    const err = modules.server.applyCustomRange("SRV1", Date.parse(T0), Date.parse(T1), NOW);
    await settleFast();
    found = { err, reads: fetches.slice(before) };
    return [holder];
  },
  // A rebuild (the poll) of a past-end range reads nothing; a live range and a preset read again; another server resets.
  customPoll: async () => {
    answer = (url) => (url.pathname === "/api/fleet" ? data({ cards: [] }) : data({ samples: cpuRows }));
    await customServerPage("SRV1");
    modules.server.applyCustomRange("SRV1", Date.parse(T0), Date.parse(T1), NOW);
    await settleFast();
    const reads = (from) => fetches.slice(from).filter((f) => f.startsWith("/api/read/"));
    let mark = fetches.length;
    await customServerPage("SRV1", { poll: true });
    const pastPoll = reads(mark);
    mark = fetches.length;
    await customServerPage("SRV1");
    const tabClick = reads(mark);
    mark = fetches.length;
    await customServerPage("SRV2", { poll: true });
    const other = reads(mark);
    /* One clock read: three separate Date.now() calls straddled a millisecond tick on some runs, which made the span 6 h + 1 ms,
       and the page rounds a span up to whole hours, so the live read asked for hours=7 and the test never saw hours=6 (#5956). */
    const liveNow = Date.now();
    modules.server.applyCustomRange("SRV3", liveNow - 6 * 3600000, liveNow, liveNow);
    await settleFast();
    mark = fetches.length;
    await customServerPage("SRV3", { poll: true });
    const livePoll = reads(mark);
    found = { pastPoll, tabClick, other, livePoll };
    return [];
  },
  // The custom range trims a chart's rows to the exact pair, and a read with no as_of keeps the preset and says so.
  customTrimAndNotice: async () => {
    answer = (url) => data(tool(url) === "get_cpu_utilization" ? { samples: cpuRows } : { rows: [] });
    modules.util.setActiveRange({ server: "SRV1", hours: 4, startMs: Date.parse(T0), endMs: Date.parse(T1), asOf: T1 });
    const chart = modules.panels.renderPanel({ ...cpuPanel, params: { server: "SRV1", hours: 4 } });
    const latency = modules.panels.renderPanel({
      title: "Read latency", read: "get_read_latency", params: { server: "SRV1", hours: 4 }, viz: "table", rowsKey: "rows",
      columns: [{ key: "route", label: "Route" }], emptyText: "none",
    });
    const other = modules.panels.renderPanel({ ...cpuPanel, params: { server: "SRV2", hours: 4 } });
    return [chart, latency, other];
  },
  // A read wider than the store keeps is asked again for the hours it keeps: the retry keeps the range's end, draws only
  // the part of the range the store holds, and the notice says so.
  customKeptHistory: async () => {
    answer = (url) => (Number(asked(url)) > 4 ? refusal(asked(url), 4, 0) : data({ samples: cpuRows }));
    modules.util.setActiveRange({ server: "SRV1", hours: 24, startMs: Date.parse("2026-01-01T11:15:00.000Z"), endMs: Date.parse(T1), asOf: T1 });
    return [modules.panels.renderPanel({ ...cpuPanel, params: { server: "SRV1", hours: 24 } })];
  },
  // Aggregate rows stamped with their last sample survive the trim; per-point series rows do not.
  customAggregateRows: async () => {
    const latch = [{ latch_class: "A", captured_at: "2026-01-02T06:45:00" }, { latch_class: "B", captured_at: "2026-01-02T09:00:00" }];
    answer = (url) => data(tool(url) === "get_latch_stats" ? { latches: latch } : { samples: cpuRows });
    modules.util.setActiveRange({ server: "SRV1", hours: 4, startMs: Date.parse(T0), endMs: Date.parse(T1), asOf: T1 });
    const lat = await modules.util.readTool("get_latch_stats", { server: "SRV1", hours: 4 });
    const cpu = await modules.util.readTool("get_cpu_utilization", { server: "SRV1", hours: 4 });
    found = { latchRows: lat.data.latches.length, seriesRows: cpu.data.samples.length };
    return [];
  },
  // #7945: a trend read's rows are bucket starts whatever name the stamp carries (sample_time, time, collection_time, event_time, time_bucket),
  // so the bucket that starts at the range's end lies outside the range and is cut; a read of instants keeps the one stamped at the end.
  customBucketEdge: async () => {
    const stamps = [T0, new Date((Date.parse(T0) + Date.parse(T1)) / 2).toISOString(), T1];
    const rows = (field) => stamps.map((s) => ({ [field]: s, v: 1 }));
    const shapes = {
      get_cpu_utilization: ["samples", rows("sample_time")],
      get_wait_trend: ["trend", rows("time")],
      get_lock_wait_trend: ["trend", rows("collection_time")],
      get_pg_connection_trend: ["points", rows("collection_time")],
      get_health_parser_system_health: ["entries", rows("event_time")],
      get_query_heatmap: ["cells", rows("time_bucket")],
      get_memory_pressure_events: ["events", rows("sample_time")],
    };
    answer = (url) => data({ [shapes[tool(url)][0]]: shapes[tool(url)][1] });
    modules.util.setActiveRange({ server: "SRV1", hours: 4, startMs: Date.parse(T0), endMs: Date.parse(T1), asOf: T1 });
    found = {};
    for (const [read, [key]] of Object.entries(shapes)) {
      const res = await modules.util.readTool(read, { server: "SRV1", hours: 4 });
      found[read] = res.data[key].length;
    }
    return [];
  },
  // #13035: which buckets the picked range 07:15 to 10:30 keeps, by the stamps that stay. Each reply states its width the way its read does: an
  // interval_end per row (raw Query Store), a routing.raw_from (its rollup hours) or bucket_minutes.
  customBucketOverlap: async () => {
    const at = (hhmm) => "2026-01-02T" + hhmm + ":00.0000000Z";
    const span = (a, b) => ({ time: at(a), value: 1, interval_end: at(b) });
    const minutes = (field, stamps, width = 60) => ({ bucket_minutes: width, trend: stamps.map((s) => ({ [field]: at(s), value: 1 })) });
    const cases = {
      startsBefore: ["get_query_store_duration_trend", { bucket_minutes: null, trend: [span("07:00", "08:00")] }],
      coversAll: ["get_query_store_duration_trend", { bucket_minutes: null, trend: [span("06:00", "12:00")] }],
      touchesEdges: ["get_query_store_duration_trend", { bucket_minutes: null, trend: [span("06:15", "07:15"), span("08:00", "09:00"), span("10:30", "11:30")] }],
      rollupHours: ["get_query_store_duration_trend", { bucket_minutes: null, routing: { raw_from: at("08:00") }, trend: [{ time: at("06:00"), value: 1 }, { time: at("07:00"), value: 1 }] }],
      statedWidth: ["get_wait_trend", minutes("time", ["06:15", "07:00", "10:00", "10:30"])],
      shortFirst: ["get_wait_trend", minutes("time", ["06:50"], 30)],
      shortFirstInside: ["get_wait_trend", minutes("time", ["07:05"], 30)],
      oneQuery: ["get_query_trend", minutes("collection_time", ["06:15", "07:00", "10:00", "10:30"])],
      events: ["get_memory_pressure_events", { events: [{ sample_time: at("07:10") }, { sample_time: at("07:15") }, { sample_time: at("10:30") }] }],
    };
    modules.util.setActiveRange({ server: "SRV1", hours: 4, startMs: Date.parse(T0), endMs: Date.parse(T1), asOf: T1 });
    found = {};
    for (const [name, [read, body]] of Object.entries(cases)) {
      answer = () => data(body);
      const res = await modules.util.readTool(read, { server: "SRV1", hours: 4 });
      const rows = res.data.trend || res.data.events;
      found[name] = rows.map((r) => (r.time || r.collection_time || r.sample_time).slice(11, 16)).join(" ");
    }
    return [];
  },
  // #13035: the panel's sentence when no row is left. The value picks the reply: no rows at all, rows that ended before the range, or an earlier
  // row whose width the reply does not state.
  customBucketEmpty: () => {
    const row = { time: "2026-01-02T07:00:00.0000000Z", value: 1 };
    const trend = { none: [], ended: [{ ...row, interval_end: "2026-01-02T07:15:00.0000000Z" }], unknown: [{ ...row, interval_end: null }] }[scenarioValue];
    answer = () => data({ bucket_minutes: null, trend });
    modules.util.setActiveRange({ server: "SRV1", hours: 4, startMs: Date.parse(T0), endMs: Date.parse(T1), asOf: T1 });
    return [modules.panels.renderPanel({
      title: "Query Store Duration Trend", read: "get_query_store_duration_trend", params: { server: "SRV1", hours: 4 }, viz: "line",
      rowsKey: "trend", xKey: "time", series: [{ key: "value", label: "Duration" }], emptyText: "nothing ran",
    })];
  },
  // The label says where totals begin when the span is not whole hours.
  customRoundedLabel: async () => {
    answer = (url) => (url.pathname === "/api/fleet" ? data({ cards: [] }) : data({ samples: cpuRows }));
    await customServerPage("SRV1");
    const ctx = (a, b) => {
      modules.server.applyCustomRange("SRV1", Date.parse(a), Date.parse(b), NOW);
      return modules.server.rangeContext(NOW).label;
    };
    found = { rounded: ctx(T0, T1), whole: ctx("2026-01-02T06:30:00.000Z", T1) };
    return [];
  },
});

/* ── per-tab reach on the server page (#5562 review r1 M4) ──
   The answer to /api/catalog is HARNESS_INPUT, the real catalog body, so a tab's reach is the one the service serves. */
const tabReachAnswers = () => {
  const catalog = INPUT || { reads: [] };
  answer = (url) => {
    if (url.pathname === "/api/fleet") return data({ cards: [] });
    if (url.pathname === "/api/catalog") return data(catalog);
    if (url.pathname.startsWith("/api/read/")) {
      const max = modules.pageRange.readsReachHours(catalog, [tool(url)]);
      const hours = Number(asked(url));
      return hours > max ? refusal(hours, max, Math.round(max / 24)) : data({});
    }
    return data({});
  };
};
const tabPage = async (server, tabId) => {
  const holder = new FakeNode("div");
  modules.server.renderServer(holder, server, tabId);
  await settleFast();
  return holder;
};
const HOURS = 3600000;
Object.assign(scenarios, {
  // A 30 day or 20 day range held on the tab that reads 30 days, then carried to a tab that reads 7: that tab reads its own reach, says so
  // in a notice and in its label, refuses the range in its own picker, and keeps the range held for the tab that takes it.
  tabReachCarried: async () => {
    tabReachAnswers();
    const tr = modules.timeRange;
    await tabPage("SRV1", "io");
    const out = { ioFirst: modules.server.rangeContext(NOW).hours };
    out.holdTwentyDays = modules.server.holdSpec("SRV1", tr.relativeSpec(480 * HOURS), NOW);
    out.ioTwentyDays = { hours: modules.server.rangeContext(NOW).hours, note: modules.server.reachNoteText(NOW) };
    await tabPage("SRV1", "waits");
    const twenty = modules.server.rangeContext(NOW);
    out.waitsTwentyDays = { hours: twenty.hours, label: twenty.label, custom: twenty.custom === true, note: modules.server.reachNoteText(NOW) };
    out.holdThirtyOnWaits = modules.server.holdSpec("SRV1", tr.relativeSpec(720 * HOURS), NOW);
    out.holdThirtyOnWaitsRange = modules.server.resolveCustomRange(NOW - 720 * HOURS, NOW, NOW);
    await tabPage("SRV1", "io");
    out.holdThirtyOnIo = modules.server.holdSpec("SRV1", tr.relativeSpec(720 * HOURS), NOW);
    out.ioThirty = { hours: modules.server.rangeContext(NOW).hours, note: modules.server.reachNoteText(NOW) };
    const before = fetches.length;
    const holder = await tabPage("SRV1", "waits");
    const thirty = modules.server.rangeContext(NOW);
    out.waitsThirty = { hours: thirty.hours, label: thirty.label, custom: thirty.custom === true, note: modules.server.reachNoteText(NOW) };
    out.waitsReads = fetches.slice(before).filter((f) => f.startsWith("/api/read/"));
    found = out;
    return [holder];
  },
  // A wide range held on one server, then a server whose catalog is not read yet: the panels wait for the catalog and read once, at the tab's
  // reach, instead of reading 7 days and then the rest.
  tabReachWaits: async () => {
    tabReachAnswers();
    await tabPage("SRV1", "io");
    modules.server.holdSpec("SRV1", modules.timeRange.relativeSpec(720 * HOURS), NOW);
    const before = fetches.length;
    const holder = await tabPage("SRV2", "io");
    const after = fetches.slice(before);
    found = { fetches: after, firstRead: after.findIndex((f) => f.startsWith("/api/read/")), catalog: after.findIndex((f) => f.startsWith("/api/catalog")) };
    return [holder];
  },
  // Review r2 M1: a fixed range that starts in the future is refused by the server page's hold, and the range it had stays.
  tabReachHoldFutureStart: async () => {
    tabReachAnswers();
    const holder = await tabPage("SRV1", "io");
    const before = modules.server.rangeContext(NOW);
    const refused = modules.server.holdSpec("SRV1", modules.timeRange.fixedSpec(NOW + HOURS, NOW + 3 * HOURS), NOW);
    const after = modules.server.rangeContext(NOW);
    found = { refused, beforeHours: before.hours, afterHours: after.hours, custom: after.custom === true };
    return [holder];
  },
  // Review r2 L2: while the catalog is pending, another redraw of the same server (a range change or the 60 second refresh both call
  // redrawPanels) must not add a second wait, or two redraws run when the catalog arrives and the panels' reads go out twice. The catalog
  // answer is held back until the second render has happened. The batches are counted at the tab's build(): the page joins identical reads
  // that are in flight together, so two batches can still show as one set of URLs, but each batch is a full rebuild of the panels.
  tabReachWaitsRedrawn: async () => {
    tabReachAnswers();
    await tabPage("SRV1", "io");
    modules.server.holdSpec("SRV1", modules.timeRange.relativeSpec(720 * HOURS), NOW);
    const ioTab = modules.tabs.SERVER_TABS.find((t) => t.id === "io");
    const realBuild = ioTab.build;
    let builds = 0;
    ioTab.build = (...args) => { builds++; return realBuild.apply(ioTab, args); };
    const realFetch = globalThis.fetch;
    let release;
    const gate = new Promise((r) => { release = r; });
    globalThis.fetch = async (url, init) => {
      if (String(url).startsWith("/api/catalog")) await gate;
      return realFetch(url, init);
    };
    const before = fetches.length;
    const holder = await tabPage("SRV2", "io");
    const again = await tabPage("SRV2", "io");
    const readsBeforeRelease = fetches.slice(before).filter((f) => f.startsWith("/api/read/")).length;
    release();
    await settleFast();
    globalThis.fetch = realFetch;
    ioTab.build = realBuild;
    const reads = fetches.slice(before).filter((f) => f.startsWith("/api/read/"));
    found = { readsBeforeRelease, builds, reads, distinct: new Set(reads).size };
    return [holder, again];
  },
  // #8577: a read cell with an `as_of` draws the window that ends there. The value is "pinned" (two days back), "future" (15 minutes ahead,
  // an alert opened within minutes of firing) or "live" (no `as_of`); the line cell has one point an hour before the window's end.
  pinnedReadLine: () => {
    const HOUR = 3600000;
    const now = Date.now();
    const asOfMs = scenarioValue === "pinned" ? now - 48 * HOUR : scenarioValue === "future" ? now + 15 * 60000 : null;
    const endMs = asOfMs != null && asOfMs < now ? asOfMs : now;
    const params = { server: "SRV1", hours: 4 };
    if (asOfMs != null) params.as_of = new Date(asOfMs).toISOString();
    answer = () => data({ samples: [{ sample_time: new Date(endMs - HOUR).toISOString(), cpu: 5 }, { sample_time: new Date(endMs - 2 * HOUR).toISOString(), cpu: 7 }] });
    found = { asOfMs, endMs, now };
    return [modules.panels.renderPanel({ ...cpuPanel, params })];
  },
  // #8577: the empty answer's own "in the last 4 hour(s)" sentence names the pinned window when the cell carries an `as_of`.
  pinnedReadEmpty: () => {
    const asOfMs = scenarioValue === "pinned" ? Date.now() - 48 * 3600000 : null;
    const params = { server: "SRV1", hours: 4 };
    if (asOfMs != null) params.as_of = new Date(asOfMs).toISOString();
    answer = () => data({ status: "empty", message: "No active query snapshots on SRV1 in the last 4 hour(s) matched blocking_only." });
    found = { asOfMs };
    return [modules.panels.renderPanel({ ...waitingTasksPanel, params })];
  },
  // #8630: the alert notebook page (views.js) over the real panels, with a catalog that lists each read's own parameters. The alert is a day old
  // and every cell carries its `as_of`, as the templates write them. found.cells names each cell's read and the badges drawn on it.
  alertNotebookPins: async () => {
    const asOf = new Date(Date.now() - 24 * 3600000).toISOString();
    const catalog = {
      reads: [
        { name: "get_server_summary", params: [{ name: "server" }] },
        { name: "get_collection_health", params: [{ name: "server" }, { name: "collector_name" }] },
        { name: "get_cpu_utilization", params: [{ name: "server" }, { name: "hours" }, { name: "as_of" }] },
      ],
      compose: { measures: [] },
    };
    const cell = (read, viz) => ({ type: "read", read, viz, title: read, params: { server: "SRV1", as_of: asOf, hours: "24" } });
    answer = (url) => (tool(url) === "get_cpu_utilization" ? data({ samples: [{ sample_time: asOf, cpu: 5 }] }) : data({ status: "empty", message: "No rows on SRV1 in the last 24 hour(s)." }));
    globalThis.location = { hash: "#/triage" };
    const main = new FakeNode("main");
    await modules.views.renderNotebookDoc(main, {
      mode: "alert",
      definition: { kind: "notebook", cells: [cell("get_server_summary", "stat"), cell("get_collection_health", "table"), { ...cell("get_cpu_utilization", "line"), rowsKey: "samples", xKey: "sample_time", series: [{ key: "cpu", label: "CPU" }] }] },
      status: "Unknown",
      notes: [],
      canEdit: false,
      provenance: "from alert template test",
      onOpenLive: () => {},
      alert: { server_name: "SRV1", metric_name: "Client Timeouts", alert_time: asOf },
      catalog,
      scopeServer: "SRV1",
    });
    await settle();
    const cells = main.all((n) => n.getAttribute("data-panel") != null).map((n) => ({
      read: n.getAttribute("data-panel"),
      badges: n.all((c) => String(c.className).split(" ").includes("pin-badge")).map((c) => c.textContent),
    }));
    found = { cells };
    return [main];
  },
});

const chosen = scenarios[scenario];
if (!chosen) throw new Error("unknown scenario " + scenario);

const root = new FakeNode("main");
modules.util.mount(root, await chosen());
await settle();

/* The text of every strip of one kind under the root. A node the scenario marked with `where` (the offeredRanges
   scenario names the range and tab each one drew) puts that in front of the text of the strips beneath it. */
const strips = (kind) => {
  const found = [];
  const walk = (n, where) => {
    if (!n || typeof n !== "object") return;
    const here = n.where || where;
    if (n.className === "strip " + kind || n.className === "strip " + kind + " plain-note") found.push(here ? here + ": " + n.textContent : n.textContent);
    n.children.forEach((child) => walk(child, here));
  };
  walk(root, null);
  return found;
};

/* What the page's own localTime makes of each instant the answer carries (#4966), keyed by the instant as sent and by
   its UTC minute ("2026-01-02 00:00", the form the server's sentence uses), and the zone's offset at the first one, so a
   test can tell the browser's clock from UTC. Empty without an input. */
const local = {};
let tzOffset = null;
for (const key of ["data_start_utc", "window_start_utc", "window_end_utc", "oldest_shown_utc", "effective_start"]) {
  const value = INPUT && INPUT[key];
  if (typeof value !== "string") continue;
  local[value] = modules.util.localTime(value);
  local[value.slice(0, 16).replace("T", " ")] = local[value];
  const instant = modules.util.parseUtc(value);
  if (tzOffset === null && instant) tzOffset = instant.getTimezoneOffset();
}

console.log(JSON.stringify({
  local,
  tzOffset,
  fetches,
  notices: strips("notice"),
  /* #12948: an empty panel whose own line is the window note. */
  windowLines: strips("empty plain-empty watch-claim"),
  errors: strips("error"),
  /* The page's read-error count (the footer's Updated time stamps only while it holds still): a red strip counts, a notice does not. */
  readErrors: modules.util.readErrorCount(),
  empties: strips("empty"),
  loading: strips("loading").length,
  chartHours: modules.charts.chartCalls.map((c) => (c.windowStart == null ? null : Math.round((c.windowEnd - c.windowStart) / 3600000))),
  vizcfg,
  offered,
  beyond,
  observed,
  notes,
  found,
  chartPoints: modules.charts.chartCalls.map((c) => c.points),
  chartWindows: modules.charts.chartCalls.map((c) => [c.windowStart == null ? null : c.windowStart, c.windowEnd == null ? null : c.windowEnd]),
  chartPointTimes: modules.charts.chartCalls.map((c) => c.times),
  pins: root.all((n) => n.className === "pin-badge").map((n) => n.textContent),
  rejections,
}));
