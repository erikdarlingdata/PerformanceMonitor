/* #13180: draws every panel that shows get_pg_xmin_horizon from one answer: the xmin Horizon card on the PostgreSQL Overview, the two panels on
   the Vacuum tab, and a saved custom view with a table and a stat panel of the same read. WebPgXminClearedTests starts it as
       node web-pg-xmin-cleared-harness.mjs <path to wwwroot/js>
   with HARNESS_INPUT = the tool's JSON text, and prints each panel's text by its title. Only the DOM and fetch are stand-ins. */
import { pathToFileURL } from "node:url";
import { turns } from "./harness-wait.mjs";

const jsDir = process.argv[process.argv.length - 1];

class FakeNode {
  constructor(tag, text) {
    this.style = {};
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.parent = null;
    this._text = text == null ? "" : String(text);
    this.className = "";
    this.value = "";
  }
  get parentNode() { return this.parent; }
  get isConnected() { return true; }
  closest() { return null; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  removeAttribute(k) { delete this.attrs[k]; }
  querySelector() { return null; }
  querySelectorAll() { return []; }
  appendChild(c) {
    if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c);
    c.parent = this;
    this.children.push(c);
    return c;
  }
  insertBefore(c, ref) {
    this.appendChild(c);
    const i = this.children.indexOf(ref);
    if (i >= 0) { this.children.pop(); this.children.splice(i, 0, c); }
    return c;
  }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; return c; }
  addEventListener() {}
  removeEventListener() {}
}
globalThis.Node = FakeNode;
globalThis.document = {
  body: new FakeNode("body"),
  querySelectorAll: () => [],
  querySelector: () => null,
  getElementById: () => null,
  createElement: (t) => new FakeNode(t),
  createElementNS: (ns, t) => new FakeNode(t),
  createTextNode: (t) => new FakeNode("#text", t),
  createDocumentFragment: () => new FakeNode("#fragment"),
  addEventListener() {},
  removeEventListener() {},
};
globalThis.MutationObserver = class { observe() {} disconnect() {} };
globalThis.location = { hash: "#/server/a/vacuum" };

const READ = "get_pg_xmin_horizon";
const answer = JSON.parse(process.env.HARNESS_INPUT);
globalThis.fetch = async (url) => {
  const name = new URL(String(url), "http://viewer.test").pathname.replace("/api/read/", "");
  const body = name === READ ? answer : { status: "unavailable", message: "n/a" };
  return { status: 200, ok: true, headers: { get: () => null }, text: async () => JSON.stringify(body) };
};
process.on("unhandledRejection", () => {});

const load = (rel) => import(pathToFileURL(jsDir + "/" + rel).href);
const util = await load("util.js");
const { POSTGRES_TABS } = await load("pages/server-tabs.js");
const { renderPanel } = await load("panels.js");
const { withCatalogWords, resolveReadTable } = await load("read-fields.js");
const { withEmptyText } = await load("pages/pg-index-candidates.js");

const all = (n, out = []) => { out.push(n); for (const c of n.children) all(c, out); return out; };
const root = new FakeNode("main");
const ctx = { hours: 24, label: "last 24 hours", server: "a" };
for (const id of ["overview", "vacuum"]) util.mount(root.appendChild(new FakeNode("div")), POSTGRES_TABS.find((t) => t.id === id).build("a", ctx));

/* The steps pages/views.js takes for an alert notebook's cell (fields from the catalog) and for a saved view's panel (its own fields). */
const cell = (title, more) => ({ title, read: READ, params: { server: "a", hours: 24 }, ...more });
root.appendChild(renderPanel(resolveReadTable(withEmptyText(cell("Notebook table", { viz: "table" })))));
root.appendChild(renderPanel(withCatalogWords(withEmptyText(cell("View table", { viz: "table", rowsKey: "holders", columns: [{ key: "source", label: "Source" }] })))));
root.appendChild(renderPanel(withCatalogWords(withEmptyText(cell("View stat", { viz: "stat", stats: [{ key: "winning_source", label: "Holding" }] })))));
await turns(40);

const out = {};
for (const n of all(root)) {
  if (!/\bpanel\b/.test(n.className)) continue;
  const h = all(n).find((c) => c.tag === "h3");
  const title = h && h.textContent;
  for (const want of ["xmin Horizon", "What Holds the Horizon", "Horizon Holders", "Notebook table", "View table", "View stat"]) {
    if (title && title.startsWith(want)) out[want] = n.textContent;
  }
}
console.log(JSON.stringify(out));
