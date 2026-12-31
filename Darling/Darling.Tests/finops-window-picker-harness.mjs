/* Runs the shipped Optimization, High Impact and Database Resources tabs (wwwroot/js/pages/finops) against a
   recording fetch and a node-tree DOM, and prints as one line of JSON what each tab asked for: the first build, a change
   of the Window picker, a rebuild for the same server (the 60 s poll) and a build for another server.
       node finops-window-picker-harness.mjs <path to wwwroot/js> */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { pickRange, pickerText, pickerItems, popupShape, withDocumentListeners } from "./web-picker-driver.mjs";

const jsDir = process.argv[2];

class FakeNode {
  constructor(tag, text) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.style = {};
    this.className = "";
    this.value = "";
    this.handlers = {};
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
  addEventListener(type, fn) {
    this.handlers[type] = fn;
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
globalThis.document = withDocumentListeners({
  createElement: (tag) => new FakeNode(tag),
  createElementNS: (ns, tag) => new FakeNode(tag),
  createTextNode: (text) => new FakeNode("#text", text),
});

const fetches = [];
let body = "{}";
globalThis.fetch = async (url) => {
  fetches.push(String(url));
  return { status: 200, ok: true, text: async () => body };
};

const find = (node, tag) => (node.tag === tag ? node : node.children.map((c) => find(c, tag)).find(Boolean) || null);
const hoursOf = (url) => new URL(url, "http://viewer.test").searchParams.get("hours") ?? new URL(url, "http://viewer.test").searchParams.get("hours_back");

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "finops-window-"));
try {
  /* Copy the whole js tree (js/, js/pages/ and every subdirectory) rather than a hand-kept list (#5279): a page module that
     another PR adds then needs no edit here. Only imported files load, so the rest are inert; every stand-in below is
     written AFTER the copy, so it still replaces the real file. */
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    'import { el } from "./util.js";\nexport const SERIES_COLORS = [];\nexport function normalizeColor(c) { return c; }\nexport function renderLineChart() { return el("div", {}); }\n' +
      /* panels.js imports these since the line-chart zoom (#5092). */
      'export function zoomableLineChart() { return el("div", {}); }\nexport function chartZoomScope() { return ""; }\n'
  );
  const out = {};
  /* #7922: Database Resources is in the same loop, so its rebuild for the same server is held to the same pick. */
  for (const name of ["optimization", "high-impact", "database-resources"]) {
    const { tab } = await import(pathToFileURL(path.join(scratch, "pages", "finops", name + ".js")).href);
    const run = async (server, pick) => {
      fetches.length = 0;
      const root = tab.build(server, {});
      if (pick != null) pickRange(root, "Range", pick + "h");
      await new Promise((r) => setTimeout(r, 20));
      /* The catalog read the picker makes is not a FinOps read; only get_finops reads count. */
      const reads = fetches.filter((u) => u.includes("get_finops"));
      return {
        select: pickerText(root, "Range"),
        hours: reads.map(hoursOf),
        options: pickerItems(root, "Range").filter((i) => !i.disabled).map((i) => i.name),
        disabled: pickerItems(root, "Range").filter((i) => i.disabled).map((i) => i.name + ": " + i.why),
        shape: popupShape(root, "Range"),
        refused: { subHour: pickRange(root, "Range", "30m"), calendar: pickRange(root, "Range", "yesterday"), fractional: pickRange(root, "Range", "90m"), tooLong: pickRange(root, "Range", "30d") },
      };
    };
    out[name] = {
      first: await run("srv-a"),
      picked: await run("srv-a", 4),
      rebuilt: await run("srv-a"),
      other: await run("srv-b"),
    };
  }

  // The Expensive Queries notice: a window the service cut to the kept query-text days says so; an uncut one keeps the hours.
  const { tab: optimization } = await import(pathToFileURL(path.join(scratch, "pages", "finops", "optimization.js")).href);
  const noticeFor = async (windowHours, startedHoursAgo) => {
    const start = new Date(Date.now() - startedHoursAgo * 3600000).toISOString();
    body = JSON.stringify({ expensive_queries: { status: "ok", rows: [], window_hours: windowHours, effective_start: start } });
    const root = optimization.build("srv-notice-" + windowHours, {});
    await new Promise((r) => setTimeout(r, 20));
    return root.textContent;
  };
  out.expensiveNotice = { cut: await noticeFor(168, 72), uncut: await noticeFor(24, 24) };

  // The Index Analysis Collected cell: set only when exactly one listed database row has the name (ordinal comparison).
  const { tab: indexAnalysis } = await import(pathToFileURL(path.join(scratch, "pages", "finops", "index-analysis.js")).href);
  const { applyFormat } = await import(pathToFileURL(path.join(scratch, "util.js")).href);
  const stamp = (d) => applyFormat("time", d);
  const rec = (n) => ({ database_name: n, table_name: "t", index_name: "i", action: "DISABLE" });
  body = JSON.stringify({
    databases: [
      { database_name: "Shared", captured_at: "2026-03-01T10:00:00Z" },
      { database_name: "Shared", captured_at: "2026-03-05T11:00:00Z" },
      { database_name: "Solo", captured_at: "2026-03-02T12:00:00Z" },
      { database_name: "solo", captured_at: "2026-03-03T13:00:00Z" },
    ],
    recommendations: [rec("Shared"), rec("Solo"), rec("solo")],
  });
  const rootIa = indexAnalysis.build("srv-ia", {});
  await new Promise((r) => setTimeout(r, 20));
  const text = rootIa.textContent;
  out.indexCollected = {
    text,
    shared1: stamp("2026-03-01T10:00:00Z"),
    shared2: stamp("2026-03-05T11:00:00Z"),
    solo: stamp("2026-03-02T12:00:00Z"),
    lower: stamp("2026-03-03T13:00:00Z"),
  };
  // #7695: a High Impact row whose figures span several databases names the busiest one, then "+ N more" with a tooltip.
  const { tab: highImpact } = await import(pathToFileURL(path.join(scratch, "pages", "finops", "high-impact.js")).href);
  const titles = (node) => [node.attrs.title, ...node.children.flatMap(titles)].filter(Boolean);
  const hiRow = (name, count) => ({ query_hash: "0xAA", database_name: name, database_count: count, total_executions: 5, sample_query_text: "select 1" });
  body = JSON.stringify({ rows: [hiRow("Zeta", 3), { ...hiRow("Solo", 1), query_hash: "0xBB" }, { ...hiRow("Old", undefined), query_hash: "0xCC", sample_query_text: "" }], hours_back: 24 });
  const rootHi = highImpact.build("srv-hi", {});
  await new Promise((r) => setTimeout(r, 20));
  const { cellText, cellFilterText } = await import(pathToFileURL(path.join(scratch, "util.js")).href);
  const cells = (node) => (node.tag === "td" ? [node] : node.children.flatMap(cells));
  const noted = cells(rootHi).filter((td) => td.textContent.includes("not stored"));
  const clamped = (node) => (/\bclamp-text\b/.test(node.className || "") ? node : node.children.map(clamped).find(Boolean) || null);
  const names = cells(rootHi).filter((td) => /\bname-cell\b/.test(td.className || "")).map((td) => ({ text: td.textContent, title: clamped(td)?.attrs.title ?? null }));
  out.highImpactDatabases = { names, text: rootHi.textContent, titles: titles(rootHi), noted: noted.length, notedReads: noted.map((td) => cellText(td) + cellFilterText(td).text).join("") };
  console.log(JSON.stringify(out));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
