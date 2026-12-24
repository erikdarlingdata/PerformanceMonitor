/* Runs every shipped server tab (wwwroot/js/pages/server-tabs.js, the SQL Server and the PostgreSQL ones) against empty replies and prints, as one line of
   JSON, each panel whose drawn text carries a value that was never turned into words ("[object Object]", "undefined", "NaN", "Infinity"). A panel that is handed
   an object where its heading or note takes a string draws "[object Object]", and the dashboard walk flags that on every page it reaches.
       node web-tab-bad-text-harness.mjs <path to wwwroot/js> */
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
  addEventListener(type, fn) {
    (this.listeners ||= {})[type] = fn;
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

/* One scripted answer per read name. A scenario replaces the table before it builds a tab. */
let answers = {};
globalThis.fetch = async (url) => {
  const u = new URL(String(url), "http://viewer.test");
  const name = u.pathname.split("/").pop();
  const body = answers[name] || {};
  return { status: 200, ok: true, text: async () => JSON.stringify(body) };
};
process.on("unhandledRejection", () => {});


const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "tab-bad-text-"));
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    'import { el } from "./util.js";\nexport const SERIES_COLORS = [];\nexport const CATEGORICAL_COLORS = [];\nexport function normalizeColor(c) { return c; }\n' +
      'export function renderLineChart() { return el("div", {}); }\nexport function zoomableLineChart() { return el("div", {}); }\nexport function chartZoomScope() { return ""; }\n'
  );
  const tabs = await import(pathToFileURL(path.join(scratch, "pages", "server-tabs.js")).href);
  const BAD = /\[object Object\]|undefined|NaN|Infinity/;
  const bad = [];
  const built = [];
  const failed = [];
  const headings = [];
  for (const [kind, list] of [["sql", tabs.SERVER_TABS], ["pg", tabs.POSTGRES_TABS]]) {
    for (const tab of list) {
      const id = kind + ":" + tab.id;
      let panels;
      try {
        panels = tab.build("srv-a", { hours: 24, label: "24h" }).flat();
      } catch (e) {
        failed.push(id + ": " + e.message);
        continue;
      }
      await new Promise((r) => setTimeout(r, 150));
      built.push(id);
      for (const p of panels.filter((x) => x && x.tag)) {
        const text = p.textContent;
        const h3 = (function findH3(n) { return n.tag === "h3" ? n : n.children.map(findH3).find(Boolean) || null; })(p);
        if (h3) headings.push(id + ": " + h3.textContent);
        const m = BAD.exec(text);
        if (m) bad.push({ tab: id, heading: h3 ? h3.textContent : null, around: text.slice(Math.max(0, m.index - 60), m.index + 60) });
      }
    }
  }
  console.log(JSON.stringify({ built, failed, bad, headings }));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
