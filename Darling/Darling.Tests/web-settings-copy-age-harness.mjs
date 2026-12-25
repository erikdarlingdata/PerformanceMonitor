/* #13188: draws the shipped SQL Server Configuration tab (wwwroot/js/pages/server-tabs.js) with a scripted answer and prints, as one line of JSON, the
   headings of the Server Configuration and Database Configuration panels for a settings copy of each age. The clock is fixed. ConfigFirstSeenTests starts it as
       node web-settings-copy-age-harness.mjs <path to wwwroot/js> */
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[2];
const NOW = Date.UTC(2026, 0, 10, 12, 0, 0);
Date.now = () => NOW;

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


let capturedAt = null;
globalThis.fetch = async (url) => {
  const name = new URL(String(url), "http://viewer.test").pathname.replace("/api/read/", "");
  const stamp = capturedAt ? { captured_at: capturedAt } : {};
  const body = name === "get_server_config" ? { ...stamp, settings: [{ name: "max degree of parallelism", value_configured: 8, value_in_use: 8 }] }
    : name === "get_database_config" ? { ...stamp, databases: [{ database_name: "Sales", state: "ONLINE" }] }
    : { status: "unavailable", message: "not scripted" };
  return { status: 200, ok: true, text: async () => JSON.stringify(body) };
};

const tabs = await import(pathToFileURL(path.join(jsDir, "pages", "server-tabs.js")).href);
const find = (node, pred) => (pred(node) ? node : node.children.map((c) => find(c, pred)).find(Boolean) || null);

/* The two headings once both panels have drawn their row. */
const headings = async (minutesOld) => {
  capturedAt = minutesOld === null ? null : new Date(NOW - minutesOld * 60000).toISOString();
  const panels = tabs.SERVER_TABS.find((t) => t.id === "config").build("srv-a", { hours: 24, label: "24h" }).flat().filter((p) => p && p.tag);
  const read = async (title) => {
    const panel = panels.find((p) => find(p, (n) => n.tag === "h3" && n.textContent.startsWith(title)));
    for (let i = 0; i < 2000 && !find(panel, (n) => n.tag === "td"); i++) await new Promise((r) => setImmediate(r));
    if (!find(panel, (n) => n.tag === "td")) throw new Error(title + " drew no row");
    return find(panel, (n) => n.className === "panel-sub").textContent.trim();
  };
  return { server: await read("Server Configuration"), database: await read("Database Configuration") };
};

console.log(JSON.stringify({
  hours3: await headings(3 * 60),
  hours25: await headings(25 * 60),
  hours27: await headings(27 * 60),
  days3: await headings(3 * 24 * 60),
  unstamped: await headings(null),
}));
process.exit(0);
