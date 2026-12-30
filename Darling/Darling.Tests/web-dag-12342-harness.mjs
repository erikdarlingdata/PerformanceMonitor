/* #12342: runs the Availability Groups page's distributed availability group section with the shipped modules and prints one line of JSON.
   WebDagSectionTests starts it as
       node web-dag-12342-harness.mjs <path to wwwroot/js>
   The whole js tree is copied into a scratch folder first (#5279). Only the DOM and fetch are stand-ins. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[2];

class FakeNode {
  constructor(tag, text) {
    this.style = {};
    this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false };
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.listeners = {};
    this.parent = null;
    this._text = text == null ? "" : String(text);
    this.className = "";
    this.value = "";
  }
  get parentNode() { return this.parent; }
  get isConnected() { let n = this; while (n.parent) n = n.parent; return n.isRoot === true; }
  closest(tag) { for (let n = this; n; n = n.parent) if (n.tag === tag) return n; return null; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  appendChild(c) {
    if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c);
    c.parent = this;
    this.children.push(c);
    return c;
  }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; return c; }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  fire(t, e = {}) { for (const fn of this.listeners[t] || []) fn({ preventDefault() {}, target: this, ...e }); }
}
globalThis.Node = FakeNode;
globalThis.document = {
  body: new FakeNode("body"),
  createElement: (t) => new FakeNode(t),
  createElementNS: (ns, t) => new FakeNode(t),
  createTextNode: (t) => new FakeNode("#text", t),
  addEventListener() {},
  removeEventListener() {},
};
globalThis.location = { hash: "#/server/a/cpu" };


process.on("unhandledRejection", () => {});
const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "web-dag-12342-"));
let modules;
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  const load = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);
  modules = { ag: await load(path.join("pages", "ag.js")) };
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}

const all = (n, out = []) => { out.push(n); for (const c of n.children) all(c, out); return out; };
const texts = (n) => all(n).map((x) => x.textContent).filter((t) => t !== "");
const fleet = [{ server_name: "east-sql", display_name: "East SQL" }];
const view = (over) => ({
  server_name: "east-sql", dag_name: "DAG1", local_group: "AG_EAST", remote_group: "AG_WEST",
  link_connected_state: "CONNECTED", link_connected_state_severity: "Healthy",
  link_synchronization_health: "HEALTHY", link_synchronization_health_severity: "Healthy",
  worst_secondary_lag_seconds: 90, latest_commit_time: "2026-12-01T11:59:00", database_count: 2, severity: "Healthy", is_stale: false, ...over,
});
const out = {};
out.noneRows = modules.ag.dagLinkRows({ availability_groups: [], distributed_ags: [] }, fleet).length;
out.missingRows = modules.ag.dagLinkRows({ availability_groups: [] }, fleet).length;
out.noneSection = modules.ag.distributedSection([], {}) === null;

const d = { distributed_ags: [view({}), view({ dag_name: "DAG2", link_connected_state: "DISCONNECTED", link_connected_state_severity: "Critical", worst_secondary_lag_seconds: null, latest_commit_time: null })] };
const rows = modules.ag.dagLinkRows(d, fleet);
out.rows = rows.map((r) => ({ dag: r.dag_name, local: r.local_group, remote: r.remote_group, connected: r.connected, sev: r.connected_severity, lag: r.worst_lag, by: r.reported_by }));
const section = modules.ag.distributedSection(rows, d);
/* A real forwarder: its own row only, no database rows, link DISCONNECTED, lag 0 reported on the global primary's idle broken link. */
const fwd = { distributed_ags: [view({ server_name: "west-sql", dag_name: "DAG3", local_group: "AG_WEST", remote_group: null, link_connected_state: "DISCONNECTED", link_connected_state_severity: "Critical", worst_secondary_lag_seconds: null, latest_commit_time: null, database_count: 0, severity: "Critical" }),
  view({ dag_name: "DAG4", link_connected_state: "DISCONNECTED", link_connected_state_severity: "Critical", worst_secondary_lag_seconds: 0 })] };
const fwdRows = modules.ag.dagLinkRows(fwd, fleet);
out.fwdText = texts(modules.ag.distributedSection(fwdRows, fwd));
out.heading = all(section).filter((n) => n.tag === "h3").map((n) => n.textContent);
out.text = texts(section);
out.truncated = texts(modules.ag.distributedSection(rows, { distributed_ags_truncated: true, distributed_ags_total: 7 })).filter((t) => t.includes("not shown"));
/* #14157: two servers share a display name. */
const sharing = [["sql-a.example.com", "Sales Reporting"], ["sql-b.example.com", "Sales Reporting"], ["sql-c.example.com", "Billing"]]
  .map(([server_name, display_name], i) => ({ server_id: i + 1, server_name, display_name }));
out.sharedLinks = modules.ag.dagLinkRows({ distributed_ags: sharing.map((s) => view({ server_name: s.server_name })) }, sharing).map((r) => r.reported_by);
out.sharedCards = sharing.map((s) => modules.ag.viewSubtitle({ server_name: s.server_name, collection_time: "2026-12-01T12:00:00Z" }, sharing));
console.log(JSON.stringify(out));
