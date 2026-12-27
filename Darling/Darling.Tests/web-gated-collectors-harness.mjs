/* Runs the shipped PostgreSQL Overview tab (wwwroot/js/pages/server-tabs.js) against a scripted get_collection_health
   answer and prints, as one line of JSON, what its Collectors panel drew: the headers, and per row the cell texts and the
   cell classes. A not_collected row (#5249) must paint in the neutral band with its sentence under "Message";
   a payload with no such row must show no such column.
       node web-gated-collectors-harness.mjs <path to wwwroot/js> */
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
    this.text = text == null ? null : String(text);
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
  }
  get firstChild() {
    return this.children[0] || null;
  }
  appendChild(child) {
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

const fetches = [];
let healthBody = {};
let healthHangs = false;
globalThis.fetch = async (url) => {
  const u = new URL(String(url), "http://viewer.test");
  fetches.push(u.pathname.replace("/api/read/", "") + "?" + u.searchParams.toString());
  if (healthHangs && u.pathname.endsWith("/get_collection_health")) return new Promise(() => {});
  const body = u.pathname.endsWith("/get_collection_health") ? healthBody : {};
  return { status: 200, ok: true, text: async () => JSON.stringify(body) };
};
process.on("unhandledRejection", () => {});

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "gated-collectors-"));
try {
  /* Copy the whole js tree (js/, js/pages/ and every subdirectory) rather than a hand-kept list (#5279): a page module
     that server-tabs.js imports and another PR adds (pages/deadlock-graph.js broke the old fixed list, #5249) then needs no
     edit here. Only imported files load, so the rest are inert; charts.js is replaced by the stub below. */
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    'import { el } from "./util.js";\nexport const SERIES_COLORS = [];\nexport const CATEGORICAL_COLORS = [];\nexport function normalizeColor(c) { return c; }\n' +
      'export function renderLineChart() { return el("div", {}); }\nexport function zoomableLineChart() { return el("div", {}); }\nexport function chartZoomScope() { return ""; }\n'
  );
  const tabs = await import(pathToFileURL(path.join(scratch, "pages", "server-tabs.js")).href);
  const TITLE = "Collectors";
  const find = (node, pred) => (pred(node) ? node : node.children.map((c) => find(c, pred)).find(Boolean) || null);
  const collect = (node, tag, out = []) => {
    if (node.tag === tag) out.push(node);
    node.children.forEach((c) => collect(c, tag, out));
    return out;
  };

  const run = async (registry, id, body) => {
    healthBody = body;
    healthHangs = false;
    fetches.length = 0;
    const tab = registry.find((t) => t.id === id);
    const panels = tab.build("srv-a", { hours: 24, label: "24h" }).flat();
    await new Promise((r) => setTimeout(r, 50));
    const panel = panels.find((p) => p && p.tag && find(p, (n) => n.tag === "h3" && n.textContent.startsWith(TITLE)));
    const heads = panel ? collect(panel, "th").map((th) => th.textContent) : [];
    const rows = panel
      ? collect(panel, "tr").slice(1).map((tr) => collect(tr, "td").map((td) => ({ text: td.textContent, cls: td.className })))
      : [];
    return { present: !!panel, heads, rows, healthReads: fetches.filter((f) => f.startsWith("get_collection_health?")) };
  };

  const logged = { collector: "pg_database_stats", status: "HEALTHY", total_runs: 12, errors: 0, rows_stored: 40, last_success: "2026-01-02T00:00:00.0000000Z" };
  const gated = { collector: "pg_wait_stats", status: "not_collected", message: "srv-a runs PostgreSQL, and the pg_wait_stats collector does not run on that engine." };
  const noRun = { collector: "index_object_stats", status: "NO_RECENT_RUN", message: "No run in the last 7 days.", last_run: "2026-01-02T00:00:00.0000000Z", run_at: "02:00", next_run_utc: "2026-01-12T02:00:00.0000000Z" };
  const out = {
    withGated: await run(tabs.POSTGRES_TABS, "overview", { collectors: [logged, gated], sweep_pressure: {} }),
    withoutGated: await run(tabs.POSTGRES_TABS, "overview", { collectors: [logged], sweep_pressure: {} }),
    onlyNoRun: await run(tabs.SERVER_TABS, "health", { status: "unavailable", message: "No collection health data available.", collectors: [noRun] }),
    sqlServerWithout: await run(tabs.SERVER_TABS, "health", { collectors: [logged], sweep_pressure: {} }),
  };
  console.log(JSON.stringify(out));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
