/* Runs a shipped FinOps tab against a scripted answer and prints what the screen says (#12842).
       node finops-aws-cost-harness.mjs <path to wwwroot/js> <recommendations|optimization> <answer JSON> */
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
    this.value = "";
    this.checked = false;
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
  get isConnected() {
    return true;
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

const answer = JSON.parse(process.argv[4]);
globalThis.fetch = async (url) => {
  const u = String(url);
  const payload = u.startsWith("/api/server-databases") ? { server: "x", databases: [], truncated: false } : answer;
  return { status: 200, ok: true, text: async () => JSON.stringify(payload) };
};

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const lines = [];
const walk = (n) => {
  if (n.tag === "#text" || (n.text && !n.children.length)) lines.push(n.text);
  if (n.attrs.title) lines.push(n.attrs.title);
  if (n.title) lines.push(n.title);
  n.children.forEach(walk);
};

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "finops-aws-cost-"));
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(
    path.join(scratch, "charts.js"),
    'import { el } from "./util.js";\nexport const SERIES_COLORS = [];\nexport function normalizeColor(c) { return c; }\nexport function renderLineChart() { return el("div", {}); }\n' +
      'export function zoomableLineChart() { return el("div", {}); }\nexport function chartZoomScope() { return ""; }\n'
  );
  const { tab } = await import(pathToFileURL(path.join(scratch, "pages", "finops", process.argv[3] + ".js")).href);
  const root = tab.build("srv-a", {});
  await wait(60);
  walk(root);
  console.log(JSON.stringify({ text: lines.join("\n") }));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
