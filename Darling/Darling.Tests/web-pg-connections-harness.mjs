/* Runs the shipped PostgreSQL Activity tab (wwwroot/js/pages/server-tabs.js) against scripted connection answers and prints, as one
   line of JSON, what it drew (#12769): the two connection charts' points and series, the breakdown grid's text and the session
   endings grid's text.
       node web-pg-connections-harness.mjs <path to wwwroot/js> */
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
    this.style = {};
    this.className = "";
    this.hidden = false;
    this.parentNode = null;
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
    child.parentNode = null;
    return child;
  }
  setAttribute(name, value) {
    this.attrs[name] = String(value);
    if (name === "class") this.className = String(value);
  }
  getAttribute(name) {
    return name in this.attrs ? this.attrs[name] : null;
  }
  addEventListener() {}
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

/* One scripted answer per read name. A scenario replaces the table before it builds a tab. */
let answers = {};
globalThis.fetch = async (url) => {
  const u = new URL(String(url), "http://viewer.test");
  const name = u.pathname.split("/").pop();
  const body = answers[name] || {};
  return { status: 200, ok: true, text: async () => JSON.stringify(body) };
};
process.on("unhandledRejection", () => {});

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "pg-connections-"));
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    'import { el } from "./util.js";\nexport const SERIES_COLORS = [];\nexport const CATEGORICAL_COLORS = [];\nexport function normalizeColor(c) { return c; }\n' +
      'export function renderLineChart() { return el("div", {}); }\nexport function chartZoomScope() { return ""; }\n' +
      'export function zoomableLineChart(cfg) { globalThis.drawnCharts.push({ title: cfg.title, series: cfg.series.map((s) => s.label), points: cfg.points }); return el("div", {}); }\n'
  );
  const tabs = await import(pathToFileURL(path.join(scratch, "pages", "server-tabs.js")).href);
  const find = (node, pred) => (pred(node) ? node : node.children.map((c) => find(c, pred)).find(Boolean) || null);
  const textOf = (node) => (node.text != null ? node.text : "") + node.children.map(textOf).join(" | ");
  const tab = tabs.POSTGRES_TABS.find((t) => t.id === "activity");

  const draw = async (scripted) => {
    answers = scripted;
    globalThis.drawnCharts = [];
    const panels = tab.build("srv-a", { hours: 24, label: "24h" }).flat().filter((p) => p && p.tag);
    await new Promise((r) => setTimeout(r, 200));
    const panelTitled = (title) => panels.find((p) => find(p, (n) => n.tag === "h3" && n.textContent.startsWith(title)));
    const text = (title) => (panelTitled(title) ? textOf(panelTitled(title)) : null);
    return {
      charts: Object.fromEntries(globalThis.drawnCharts.filter((c) => c.title.startsWith("Connections by State") || c.title.startsWith("New Sessions")).map((c) => [c.title, c])),
      states: text("Connections by State"),
      rates: text("New Sessions per Minute"),
      breakdown: text("Connections by User"),
      endings: text("Session Endings by Database"),
    };
  };

  const points = (rate) => [
    { collection_time: "2026-11-01T00:00:00Z", total_connections: 9, active: 2, idle: 6, idle_in_transaction: 1, hidden: 0, other: 0, new_sessions_per_minute: rate },
    { collection_time: "2026-11-01T00:01:00Z", total_connections: 8, active: 1, idle: 7, idle_in_transaction: 0, hidden: 0, other: 0, new_sessions_per_minute: rate },
  ];
  const trend = (ceiling, rate) => ({ status: "ok", bucket_minutes: 1, usable_ceiling: ceiling, points: points(rate) });
  const breakdown = (redacted) => ({
    status: "ok",
    group_by: "user",
    state_is_redacted: redacted,
    groups: [{ name: "app_rw", connections: 7, new_connections: 2, long_idle_connections: 3, max_state_seconds: 900, peak_connections: 12, peak_time: "2026-11-01T00:00:00Z" }],
  });
  const databases = {
    status: "database_activity",
    databases: [{ database: "appdb", sessions: 40, sessions_abandoned: 3, sessions_fatal: 1, sessions_killed: 2 }],
  };

  const normal = await draw({ get_pg_connection_trend: trend(12, 1.5), get_pg_connections: breakdown(false), get_pg_database_stats: databases });
  const redacted = await draw({ get_pg_connection_trend: trend(97, 1.5), get_pg_connections: breakdown(true), get_pg_database_stats: databases });
  const noCeiling = await draw({ get_pg_connection_trend: trend(null, 1.5), get_pg_connections: breakdown(false), get_pg_database_stats: databases });
  const noRates = await draw({ get_pg_connection_trend: trend(97, null), get_pg_connections: breakdown(false), get_pg_database_stats: databases });
  console.log(JSON.stringify({ normal, redacted, noCeiling, noRates }));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
