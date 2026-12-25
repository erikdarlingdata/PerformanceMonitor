/* #13245: draws the panel of each reply the service gave for a range with nothing in it, through the page's own reader (util.js readTool) and panel
   (shared.js fanout), and prints each panel's visible line as one line of JSON. WebDataStartNoteLiveTests starts it as
       node web-empty-reason-harness.mjs <path to the js folder> <file with { name: reply }>
   Only the DOM and fetch are stand-ins. */
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.parent = null;
    this._text = "";
    this.className = "";
    this.dataset = {};
    this.style = {};
    const set = new Set();
    this.classList = { add: (c) => set.add(c), remove: (c) => set.delete(c), toggle: (c, on) => (on ? set.add(c) : set.delete(c)), contains: (c) => set.has(c) };
  }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k === "class") this.className = String(v); }
  getAttribute(k) { return this.attrs[k]; }
  appendChild(c) { c.parent = this; this.children.push(c); return c; }
  get firstChild() { return this.children[0] || null; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; return c; }
  addEventListener() {}
  findAll(pred, out = []) { if (pred(this)) out.push(this); this.children.forEach((c) => c.findAll(pred, out)); return out; }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { createElement: (t) => new FakeNode(t), createElementNS: (_ns, t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
globalThis.location = { hash: "#/server/a/vacuum" };

const { fanout } = await import(pathToFileURL(process.argv[2] + "/pages/server-tabs/shared.js").href);
const replies = JSON.parse(readFileSync(process.argv[3], "utf8"));
let reply;
globalThis.fetch = async () => ({ ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify(reply) });

const out = {};
let run = 0;
for (const [name, body] of Object.entries(replies)) {
  reply = body;
  const [panel] = fanout("get_probe_" + ++run, { server: "example-pg-01", hours: 24 }, [
    { title: "Panel", viz: "table", rowsKey: "rows", columns: [{ key: "name", label: "Name" }], emptyText: "PANEL ALL CLEAR" },
  ]);
  const body0 = panel.findAll((n) => String(n.className).includes("panel-body"))[0];
  for (let i = 0; i < 200 && (body0.textContent === "" || body0.textContent.startsWith("Loading")); i++) await new Promise((resolve) => setTimeout(resolve, 5));
  /* The text behind "More detail" is not what the reader sees first. */
  body0.findAll((n) => n.tag === "details").forEach((n) => n.parent.removeChild(n));
  out[name] = body0.textContent;
}
console.log(JSON.stringify(out));
process.exit(0);
