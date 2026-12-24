/* Runs one shipped web form through a refused save and prints which nodes the page brought into view (#13014).
   Usage: node refusal-in-view.mjs <path to wwwroot/js> <form>. Only the DOM and fetch are stand-ins. Every node records scrollIntoView. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const scrolls = [];
class FakeNode {
  constructor(tag) { this.tagName = String(tag).toUpperCase(); this.nodeType = 1; this.children = []; this.attrs = {}; this.listeners = {}; this.parentNode = null; this._text = ""; this.style = {}; this.dataset = {}; this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false }; }
  get firstChild() { return this.children[0] || null; }
  get childNodes() { return this.children; }
  get isConnected() { return this === main || !!(this.parentNode && this.parentNode.isConnected); }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { for (const c of this.children) c.parentNode = null; this.children = []; this._text = String(v); }
  get className() { return this.attrs.class || ""; }
  set className(v) { this.attrs.class = String(v); }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k === "value") this.value = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  removeAttribute(k) { delete this.attrs[k]; }
  appendChild(c) { c.remove(); c.parentNode = this; this.children.push(c); return c; }
  insertBefore(c, ref) { c.remove(); c.parentNode = this; const i = this.children.indexOf(ref); this.children.splice(i < 0 ? this.children.length : i, 0, c); return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parentNode = null; return c; }
  remove() { if (this.parentNode) this.parentNode.removeChild(this); }
  replaceChildren(...nodes) { this.textContent = ""; for (const n of nodes) this.appendChild(n); }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  async fire(t) { for (const fn of this.listeners[t] || []) await fn({ type: t, target: this, preventDefault() {}, stopPropagation() {} }); }
  contains(n) { return n === this || this.children.some((c) => c.contains(n)); }
  all(pred, acc = []) { for (const c of this.children) { if (pred(c)) acc.push(c); c.all(pred, acc); } return acc; }
  querySelector() { return null; }
  querySelectorAll() { return []; }
  scrollIntoView(o) {
    const alert = [this, ...this.all(() => true)].some((n) => n.attrs.role === "alert" || n.attrs.role === "alertdialog");
    scrolls.push({ text: this.textContent, onPage: this.isConnected, alert, block: o && o.block, inline: o && o.inline });
  }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this.nodeType = 3; this._text = String(t); } }
const main = new FakeNode("main");
globalThis.Node = FakeNode;
globalThis.document = { createElement: (t) => new FakeNode(t), createElementNS: (_, t) => new FakeNode(t), createTextNode: (t) => new FakeText(t), addEventListener() {}, querySelector: () => null, querySelectorAll: () => [], getElementById: () => null, body: new FakeNode("body"), documentElement: new FakeNode("html"), activeElement: null };
globalThis.location = { hash: "", pathname: "/", search: "", origin: "http://localhost" };
globalThis.window = { location: globalThis.location, confirm: () => true, addEventListener() {}, removeEventListener() {}, matchMedia: () => ({ matches: false, addEventListener() {} }), history: { replaceState() {} } };
globalThis.localStorage = globalThis.sessionStorage = { getItem: () => null, setItem() {}, removeItem() {} };

const REFUSED = "The service refused this save.";
let answer = { status: 400, body: { error: REFUSED, message: REFUSED } };
const writes = [];
const reads = {};
globalThis.fetch = async (url, init) => {
  const write = init && init.method && init.method !== "GET";
  if (write) writes.push(init.method + " " + url);
  const u = String(url);
  const r = write ? answer : reads[u] ? { status: 200, body: reads[u] }
    : { status: 200, body: u.startsWith("/api/session") ? { can_edit: true } : u.includes("/list_query_tags") ? { tags: [] } : u.startsWith("/api/query-tag-rules") ? { rules: [] } : u.includes("fleet") ? { cards: [], tags: [] } : {} };
  return { status: r.status, ok: r.status < 300, headers: { get: () => "application/json" }, text: async () => JSON.stringify(r.body), json: async () => r.body };
};

const button = (text) => main.all((n) => n.tagName === "BUTTON" && n.textContent === text)[0];
const field = (key) => main.all((n) => n.attrs["data-field"] === key)[0];
const settle = () => new Promise((r) => setTimeout(r, 20));
const click = async (b) => { await b.fire("click"); await settle(); };
const type = async (key, value) => { const f = field(key); f.value = value; await f.fire("input"); };

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "refusal-in-view-"));
try {
  fs.cpSync(process.argv[2], scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  const load = (rel) => import(pathToFileURL(path.join(scratch, rel)).href);

  const repaints = [];
  const page = async (file, render, open) => { const m = await load("pages/" + file); await m[render](main); await settle(); await click(button(open)); };
  /* A form of an Admin tab: `draw` makes its nodes, and a repaint draws them again as the tab does. */
  const tab = (draw) => { const put = () => main.replaceChildren(...[draw(async (keep) => { repaints.push(keep === true); put(); })].flat()); put(); };
  const route = async () => { const m = await load("pages/admin-agent-setup.js"); tab((repaint) => m.routeEditorNodes({ canEdit: true, routes: [], servers: [], tags: [], scopesComplete: true, repaint })); };

  /* An Admin tab that builds itself from one read. */
  const built = async (file, build, read, data) => {
    reads[read] = data;
    const m = await load("pages/" + file);
    const ctx = { getSession: async () => ({ can_edit: true }), failure: () => null, isCurrent: () => true, repaint: () => m[build](main, 1, ctx) };
    await ctx.repaint();
  };
  const switches = (enabled) => ({ can_decide: true, servers: [{ server_id: 1, server_name: "SQL01", engine_kind: "sqlserver", actions: [{ action: "force_plan", valid: true, enabled }] }] });

  const forms = {
    muteBanner: async () => { await page("mute-rules.js", "renderMuteRules", "New rule"); await type("metric_name", "High CPU"); await click(button("Save")); await type("metric_name", "High CPU 2"); },
    muteField: async () => { answer.body.message = "'metric_name': " + REFUSED; await forms.muteBanner(); },
    muteExists: async () => { answer = { status: 409, body: { status: "already_exists", rule_id: "r1", message: REFUSED } }; await forms.muteBanner(); },
    muteEmpty: async () => { await page("mute-rules.js", "renderMuteRules", "New rule"); await click(button("Save")); await type("metric_name", "High CPU"); },
    knownPattern: async () => { await page("known-patterns.js", "renderKnownPatterns", "New known pattern"); await type("note", "A note"); await click(button("Save")); await type("note", "A note 2"); },
    queryTag: async () => { await page("manage-query-tags.js", "renderManageQueryTags", "New root tag"); await type("name", "t"); await click(button("Save")); await type("name", "t2"); },
    serverTag: async () => { await page("manage-tags.js", "renderManageTags", "New root tag"); await type("name", "t"); await click(button("Save")); await type("name", "t2"); },
    /* The server id has no box, so its refusal has no field to sit under. */
    muteServerId: async () => { answer.body.message = "'server_id': " + REFUSED; await forms.muteBanner(); },
    slackToken: async () => { const m = await load("pages/admin-slack-bot.js"); tab((repaint) => m.slackBotTokenNodes({ repaint })); await type("botToken", "abc"); await click(button("Save Slack bot tokens")); await type("botToken", "abcd"); },
    route: async () => { await route(); await type("match", "Blocking Detected"); await click(button("Add route")); await type("match", "Blocking"); },
    routeStale: async () => { answer.status = 409; await forms.route(); },
    /* The three Admin tabs whose answer is drawn above a long list: the button pressed is below it. */
    person: async () => { await built("admin-people.js", "buildPeople", "/api/people", { can_decide: true, people: [{ person_id: 7, display_name: "Pat", grants: [], identities: [] }] }); await click(button("Open")); await click(button("Add sign-in")); },
    serverAction: async () => { await built("admin-server-actions.js", "buildServerActions", "/api/server-actions", switches(true)); await click(button("Turn off")); },
    serverActionQuestion: async () => { await built("admin-server-actions.js", "buildServerActions", "/api/server-actions", switches(false)); await click(button("Turn on...")); },
    agentUndo: async () => { await built("admin-agent-changes.js", "buildAgentChanges", "/api/agent-changes", { can_decide: true, enabled: true, changes: [{ called_id: 5, kind: "mute_rule", server_name: "SQL01", can_undo: true }], refusals: [] }); await click(button("Undo")); },
    /* Cancel while the save is out, then the refusal arrives: there is no form left to draw it in. */
    muteCancelled: async () => { await page("mute-rules.js", "renderMuteRules", "New rule"); await type("metric_name", "High CPU"); const saving = button("Save").fire("click"); await button("Cancel").fire("click"); await saving; await settle(); },
    dailyReport: async () => { const m = await load("pages/admin-daily-report.js"); tab((repaint) => m.dailyReportEditor({ enabled: true, send_at: "07:00" }, repaint)); await click(button("Save")); await type("daily-report-title", "t"); },
    settingsEditor: async () => {
      const m = await load("pages/admin-settings-edit.js");
      const setting = "cpu.threshold_percent";
      tab((repaint) => m.sectionNodes({ title: "CPU", rows: [{ setting, label: "Threshold" }], raw: { [setting]: 80 }, url: "/api/alert-settings", table: () => new FakeNode("table"), repaint }));
      const retype = async (value) => { const box = main.all((n) => n.attrs["data-setting"] === setting)[0]; box.value = value; await box.fire("input"); };
      await click(button("Edit")); await retype("900"); await click(button("Save")); await retype("90");
    },
    scheduleEditor: async () => {
      reads["/api/collector-schedules"] = { can_edit: true, collectors: [{ collector: "wait_stats", enabled: true, frequency_minutes: 1, run_at: "", retention_days: 30, default_retention_days: 30, databases: "", source: "Default" }] };
      const m = await load("pages/admin-schedules.js");
      const draw = () => m.buildCollectorSchedules(main, () => true, draw);
      await draw(); await type("frequency_minutes", "5"); await click(button("Save")); await type("frequency_minutes", "6");
    },
  };
  await forms[process.argv[3]]();
  console.log(JSON.stringify({ scrolls, repaints, writes }));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
