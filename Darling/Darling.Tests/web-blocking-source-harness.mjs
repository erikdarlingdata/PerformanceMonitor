/* Runs the blocking panels' source line on the web viewer (#5244): wwwroot/js/panels.js (renderPanel), pages/server-tabs.js (line()
   and fanout) and util.js (sourceStrip), with a stand-in DOM and a stub fetch that answers get_blocking_trend and get_blocking_stats
   with the scenario's body. It prints, for every panel of every SQL Server tab, the source lines drawn and their text.
   WebBlockingSourceBehaviourTests starts it as
       node web-blocking-source-harness.mjs <path to wwwroot/js> <scenario>
   The whole js tree is copied into a scratch folder first, then charts.js (the SVG renderer needs a real browser) is replaced. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[2];
const scenario = process.argv[3];

class FakeNode {
  constructor(tag, text) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.style = {};
    this.className = "";
    this.listeners = {};
    this.text = text == null ? null : String(text);
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
  }
  get firstChild() {
    return this.children[0] || null;
  }
  appendChild(child) {
    child.parentNode = this;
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
  addEventListener(type, listener) {
    (this.listeners[type] = this.listeners[type] || []).push(listener);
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
globalThis.location = { hash: "#/server/SRV1" };

const rejections = [];
process.on("unhandledRejection", (e) => rejections.push(String(e && e.stack ? e.stack : e)));


const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "database-filter-chips-"));
let util;
let panels;
let tabs;
try {
  /* The whole js tree (js/, js/pages/ and every subdirectory) is copied rather than a hand-kept list (#5279); every stand-in
     below is written AFTER the copy, so it still replaces the real file. */
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    "export const SERIES_COLORS = ['#111', '#222', '#333', '#444', '#555', '#666'];\n" +
      "export const CATEGORICAL_COLORS = SERIES_COLORS;\n" +
      "export function normalizeColor(color) { return color; }\n" +
      "export function renderLineChart() { return document.createElement('div'); }\n" +
      "export function zoomableLineChart(spec) { (globalThis.__charts = globalThis.__charts || []).push({ title: spec.title, labels: (spec.series || []).map((x) => x.label), unit: spec.unit }); return document.createElement('div'); }\n" +
      "export function chartZoomScope() { return ''; }\n"
  );
  const load = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);
  util = await load("util.js");
  panels = await load("panels.js");
  tabs = await load(path.join("pages", "server-tabs.js"));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}


const ROWS = [{ time: "2026-01-01T00:00:00.0000000Z", count: 2 }];
const STAT_ROWS = [{ time: "2026-01-01T00:00:00.0000000Z", event_count: 2, total_duration_ms: 500, max_duration_ms: 300, avg_duration_ms: 250 }];
const bodiesFor = (source) => ({
  trend: { source, trend: ROWS },
  stats: { source, blocking_duration: STAT_ROWS, deadlock_severity: [] },
});
/* What each scenario's two reads answer: the trend (rows under `trend`) and the stats (rows under `blocking_duration`). */
const BODIES = {
  xe: bodiesFor("blocked-process-report"),
  dmv: bodiesFor("DMV snapshot"),
  both: bodiesFor("blocked-process-report and DMV snapshot"),
  /* #13839: the lists are narrowed to a time without events, and the trends still count a separately monitored database. */
  separate: {
    trend: { source: "blocked-process-report", separately_monitored_note: "Separate databases are included here.", trend: ROWS },
    stats: {
      source: "blocked-process-report", separately_monitored_note: "Separate databases are included here.", blocking_duration: STAT_ROWS,
      deadlock_severity: [{ time: "2026-01-01T00:00:00.0000000Z", total_wait_ms: 500, max_wait_ms: 300 }],
    },
    deadlockTrend: { separately_monitored_note: "Separate databases are included here.", trend: ROWS },
    blocking: { status: "empty", message: "No blocking." },
    deadlocks: { status: "empty", message: "No deadlocks." },
  },
  /* The tab is filtered to one database: its blocking counts hold no other database, and its deadlocks are the server's. */
  separateFiltered: {
    trend: { source: "blocked-process-report", separately_monitored_note: null, trend: ROWS },
    stats: {
      source: "blocked-process-report", database_name: "Sales", separately_monitored_note: "Separate databases are included here.", blocking_duration: STAT_ROWS,
      deadlock_severity: [{ time: "2026-01-01T00:00:00.0000000Z", total_wait_ms: 500, max_wait_ms: 300 }],
    },
  },
  /* Rows, but no source on the answer: nothing to name. */
  noSource: bodiesFor(null),
  /* A value that is neither tag is not drawn, and is never read as markup. */
  other: bodiesFor("<b>x</b>"),
  /* The read found nothing: zero rows with a null source, and the {status, message} envelope. */
  zeroRows: {
    trend: { source: null, trend: [] },
    stats: { source: null, blocking_duration: [], deadlock_severity: [] },
  },
  envelope: {
    trend: { status: "empty", message: "No blocking." },
    stats: { status: "empty", message: "No blocking." },
  },
  /* #5644 W16: every deadlock read answers the {status, message} envelope with ITS OWN wording (the trend's carries the collector-run
     count, the table's says "specified time range"); the stats read, which draws Deadlock Severity, says a third thing. */
  /* #5644 W16: the engine has no deadlock data source (not_collected), or it cannot be read right now (unavailable): neither is a quiet window. */
  deadlockNotCollected: {
    trend: { source: null, trend: [] },
    stats: { status: "not_collected", message: "This is a permanent engine capability gap: Azure SQL Database has no system_health session." },
    deadlockTrend: { status: "not_collected", message: "This is a permanent engine capability gap: Azure SQL Database has no system_health session." },
    deadlocks: { status: "unavailable", message: "Deadlock data is unavailable right now: the collector has not run." },
  },
  deadlockEmpty: {
    trend: { source: null, trend: [] },
    stats: { status: "empty", message: "No blocking or deadlock data in the specified time range." },
    deadlockTrend: { status: "empty", message: "No deadlock was recorded for SRV1 in the last 24 hour(s). 288 collector run(s) DID execute." },
    deadlocks: { status: "empty", message: "No deadlocks found in this window." },
  },
};
/* #13034: watched to the end, and one run met another capture session. The cut form has the loss after the window sentence. */
const LOSS_HINTS = { window_truncated: false, window_state: "all_clear", truncation_note: null, ring_buffer_loss: { unknown_runs: 1 } };
const CUT_NOTE = "Nothing was collected after the first hour.";
BODIES.deadlockLoss = {
  ...BODIES.deadlockEmpty,
  deadlockTrend: { status: "empty", message: "No deadlock was recorded, but a span was not counted.", hints: LOSS_HINTS },
  deadlocks: { status: "empty", message: "No deadlocks found in this window, but a span was not counted.", hints: LOSS_HINTS },
};
BODIES.deadlockLossCut = {
  ...BODIES.deadlockEmpty,
  deadlocks: {
    status: "empty",
    message: "No deadlocks found in this window. " + CUT_NOTE + " Also, a span was not counted.",
    hints: { ...LOSS_HINTS, window_truncated: true, window_state: "partly_watched", effective_start: "2026-01-01T00:00:00Z", truncation_note: CUT_NOTE },
  },
};

/* #13750: a server with the blocked process threshold at 0, where the snapshots saw nothing, and one with it on that was quiet. */
{
  const quiet = "No blocking was recorded for SRV1 in the last 24 hours. 2880 collector runs did execute over this window, so this is a genuine all-clear rather than missing data: see hints.captures for which collectors ran and when.";
  const off = "Blocked process reports are off on this server because 'blocked process threshold (s)' is 0. Blocking is still answered from DMV snapshots. To turn reports on, set the threshold with sp_configure.";
  const why = "The blocked process threshold is 0 on this server, so no blocked process report was raised and nothing was watched.";
  const clear = { window_truncated: false, window_state: "all_clear", truncation_note: null };
  const answers = (note) => ({
    trend: { status: "empty", message: quiet, hints: { ...clear, ...note }, source: null },
    stats: { source: null, blocking_duration: [], deadlock_severity: [] },
    blocking: { status: "empty", message: "No blocking events found in this window.", hints: { ...clear, ...note } },
  });
  BODIES.thresholdOn = { ...answers({}), xml: { status: "empty", message: "No blocked process report XML available in this window.", hints: clear } };
  BODIES.thresholdOff = {
    ...answers({ blocked_process_threshold_note: off }),
    xml: { status: "unavailable", message: "No blocked process report XML available in this window. " + why,
      hints: { effective_start: null, window_truncated: true, window_state: "every_run_failed", truncation_note: why, blocked_process_threshold_note: off } },
  };
  const cut = "Only 10:00 to 11:00 was watched, and nothing was found in it.";
  BODIES.thresholdOffPart = {
    ...BODIES.thresholdOff,
    xml: { status: "empty", message: "No blocked process report XML available in this window. " + cut,
      hints: { effective_start: null, window_truncated: true, window_state: "partly_watched", truncation_note: cut, blocked_process_threshold_note: off } },
  };
}

/* #7682: the CPU tab's CPU Utilization chart. A server that cannot report host CPU (SQL Server on Linux before 2025 CU1) answers null Other and Total on
   every sample plus a host_cpu_note; a server that can answers numbers and no note. */
const cpuSamples = (other) => [0, 1, 2].map((i) => ({ sample_time: "2026-01-01T0" + i + ":00:00.0000000Z", sql_server_cpu: 10 + i, other_process_cpu: other, total_cpu: other == null ? null : 10 + i + other }));
BODIES.cpuLinux = { cpu: { samples: cpuSamples(null), host_cpu_note: "Only sql_server_cpu is measured: this server cannot report host CPU." } };
BODIES.cpuMeasured = { cpu: { samples: cpuSamples(5) } };

const settle = async () => {
  for (let i = 0; i < 200; i++) await new Promise((r) => setImmediate(r));
};
const walk = (node, visit) => {
  visit(node);
  for (const c of node.children) walk(c, visit);
};
const hasClass = (node, name) => String(node.className).split(" ").includes(name);

/* Every panel under the root: its title (the h3's first child) and the source lines inside it. */
const panelsOf = (root) => {
  const found = [];
  walk(root, (node) => {
    if (!hasClass(node, "panel")) return;
    const h3 = node.children.find((c) => c.tag === "h3");
    const strips = [];
    const empties = [];
    const notices = [];
    walk(node, (x) => {
      if (hasClass(x, "notice")) notices.push(x.textContent);
      if (hasClass(x, "source")) strips.push(x.textContent);
      if (hasClass(x, "empty")) empties.push(x.textContent);
    });
    /* #7543: the heading's subtitle spans (the h3's children after the title), where the source now sits beside the window label. */
    const subtitles = h3 ? h3.children.slice(1).filter((c) => hasClass(c, "panel-sub") && c.textContent).map((c) => c.textContent) : [];
    found.push({ title: h3 && h3.children[0] ? h3.children[0].textContent : "", strips, empties, notices, subtitles });
  });
  return found;
};

const body = BODIES[scenario];
if (!body) throw new Error("unknown scenario " + scenario);
globalThis.fetch = async (url) => {
  const u = String(url);
  const answer = u.includes("/get_cpu_utilization")
    ? body.cpu || {}
    : u.includes("/get_blocking_trend")
    ? body.trend
    : u.includes("/get_blocking_stats")
      ? body.stats
      : u.includes("/get_deadlock_trend")
        ? body.deadlockTrend || {}
        : u.includes("/get_deadlocks")
          ? body.deadlocks || {}
          : u.includes("/get_blocked_process_xml")
            ? body.xml || {}
            : /\/get_blocking\b(?!_)/.test(u)
              ? body.blocking || {}
              : {};
  return { status: 200, ok: true, text: async () => JSON.stringify(answer) };
};

const out = [];
for (const tab of tabs.SERVER_TABS) {
  const holder = new FakeNode("div");
  util.mount(holder, tab.build("SRV1", { hours: 24, label: "last 24 hours" }));
  await settle();
  for (const p of panelsOf(holder)) out.push({ tab: tab.id, ...p });
}
console.log(JSON.stringify({ panels: out, charts: globalThis.__charts || [], rejections }));
