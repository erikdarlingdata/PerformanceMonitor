/* Runs the shipped Admin "Database States" and "Collector Schedules" tabs (wwwroot/js/pages/admin-schedules.js) with the real util.js on
   a small fake DOM and a scripted fetch, changes one row, saves, and prints what was drawn and sent as one line of JSON.
   WebScheduleEditorsBehaviourTests starts it as
       node web-schedule-editors-harness.mjs <path to wwwroot/js> states|pending|schedules|databases|shorter|readonly|samename|takenname|expired */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this.listeners = {}; this._text = ""; this.className = ""; this.dataset = {}; this.value = ""; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  appendChild(c) { this.children.push(c); return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); }
  replaceChildren(...c) { this.children = c; }
  get firstChild() { return this.children[0] || null; }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  fire(t) { return Promise.all((this.listeners[t] || []).map((fn) => fn({ target: this }))); }
  every(pred, acc = []) { for (const c of this.children) { if (pred(c)) acc.push(c); c.every(pred, acc); } return acc; }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
globalThis.location = { hash: "#/admin/states" };

const [jsDir, scenario] = process.argv.slice(2);
const sent = [];
const asked = [];
let serverList = scenario === "samename"
  ? [{ server_name: "sql-a", display_name: "Orders" }, { server_name: "sql-b", display_name: "Orders" }]
  : scenario === "takenname" ? [{ server_name: "sql-a", display_name: "Prod" }, { server_name: "sql-b", display_name: "sql-a" }]
  : scenario === "expired" ? [] : [{ server_name: "SRV1", display_name: "SRV1" }];
let signedOut = false;
globalThis.window = { confirm: (text) => { asked.push(text); return !(scenario === "shorter" && asked.length === 1); }, addEventListener: () => {} };
globalThis.fetch = async (url, init) => {
  const u = String(url);
  const reply = (body) => ({ status: 200, ok: true, text: async () => JSON.stringify(body), json: async () => body, headers: { get: () => "application/json" } });
  if (init && init.method && init.method !== "GET") {
    sent.push({ method: init.method, url: u, body: JSON.parse(init.body) });
    return reply({ status: "changed" });
  }
  if (signedOut) return { ...reply({ error: "Sign in again." }), status: 401, ok: false };
  if (u.includes("list_servers")) return reply({ servers: serverList });
  if (u.includes("/api/database-states")) {
    return reply({
      can_edit: scenario !== "readonly",
      edit_note: scenario === "readonly" ? "No writes here." : null,
      allowed_states: ["ONLINE", "OFFLINE", "RESTORING", "IGNORE", "CLEAR"],
      databases: [
        { database_name: "Sales", current_state: "RESTORING", expected_state: scenario === "pending" ? null : "ONLINE", is_user_override: false },
        ...(scenario === "pending" ? [{ database_name: "Learned", current_state: "ONLINE", expected_state: "ONLINE", is_user_override: false }] : []),
      ],
    });
  }
  const collector = (name, enabled) => ({ collector: name, enabled, frequency_minutes: 1, run_at: "", retention_days: 30, default_retention_days: 30, databases: "", source: "Default" });
  if (scenario === "databases") {
    const scoped = (name, databases, inherited) => ({ ...collector(name, true), databases, databases_inherited: inherited, shared_databases: "app, crm" });
    return reply({ can_edit: true, collectors: [scoped("wait_stats", "app, crm", true), scoped("query_store", "own", false), scoped("query_stats", "", false), scoped("file_io", "app, crm", true)] });
  }
  return reply({ can_edit: scenario !== "readonly", edit_note: scenario === "readonly" ? "No writes here." : null, collectors: [collector("wait_stats", true), collector("query_store", false)] });
};

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "schedule-editors-"));
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  const mod = await import(pathToFileURL(path.join(scratch, "pages", "admin-schedules.js")).href);
  const body = new FakeNode("div");
  const build = ["states", "pending", "readonly", "samename", "takenname", "expired"].includes(scenario) ? mod.buildDatabaseStates : mod.buildCollectorSchedules;
  const draw = () => build(body, () => true, () => {});
  await draw();

  const find = (pred) => body.every(pred)[0];
  const action = (name) => find((n) => n.attrs["data-action"] === name);
  const rows = () => body.every((n) => n.tag === "tr").slice(1);
  const out = { headers: body.every((n) => n.tag === "th").map((n) => n.textContent) };

  if (scenario === "readonly") {
    const controls = () => body.every((n) => n.attrs["data-action"] || n.attrs["aria-label"]?.startsWith("Expected state of") || n.attrs["aria-label"]?.startsWith("Every (min)"));
    out.controls = controls().length;
    out.states = body.textContent;
    await mod.buildCollectorSchedules(body, () => true, () => {});
    out.controls += controls().length;
    out.schedules = body.textContent;
  } else if (scenario === "samename") {
    const picker = (label) => find((n) => n.tag === "select" && n.attrs["aria-label"] === label);
    const options = (box) => box.children.map((o) => ({ value: o.attrs.value, text: o.textContent }));
    const edit = async (label, value) => { const box = picker(label); box.value = value; await box.fire("change"); };
    out.states = options(picker("Server"));
    await edit("Server", "sql-b");
    await draw();
    await edit("Expected state of Sales", "RESTORING");
    await action("save-states").fire("click");
    /* The picked server leaves the list while an edit is open. */
    await draw();
    await edit("Expected state of Sales", "OFFLINE");
    serverList = [serverList[0]];
    await draw();
    out.left = options(picker("Server"));
    /* Another server takes its name before the edit is saved. */
    serverList = [{ server_name: "sql-c", display_name: "Orders" }];
    await draw();
    out.replaced = options(picker("Server"));
    out.leftStrips = body.every((n) => /\bstrip\b/.test(n.className || n.attrs.class || "")).map((n) => n.textContent);
    serverList = [{ server_name: "sql-a", display_name: "Orders" }, { server_name: "sql-b", display_name: "Orders" }];
    const drawSchedules = () => mod.buildCollectorSchedules(body, () => true, () => {});
    await drawSchedules();
    out.schedules = options(picker("Scope"));
    await edit("Scope", "sql-b");
    await drawSchedules();
    const frequency = find((n) => n.tag === "input" && n.attrs["aria-label"] === "Every (min) of wait_stats");
    frequency.value = "5";
    await frequency.fire("input");
    await action("save-schedules").fire("click");
  } else if (scenario === "takenname") {
    const box = find((n) => n.tag === "select" && n.attrs["aria-label"] === "Server");
    box.value = box.children.find((o) => o.textContent === "Prod").attrs.value;
    await box.fire("change");
    await draw();
    const state = find((n) => n.tag === "select" && n.attrs["aria-label"] === "Expected state of Sales");
    state.value = "RESTORING";
    await state.fire("change");
    await action("save-states").fire("click");
  } else if (scenario === "expired") {
    out.noServers = body.textContent;
    signedOut = true;
    await draw();
    out.expired = body.textContent;
  } else if (scenario === "shorter") {
    const keep = find((n) => n.tag === "input" && n.attrs["aria-label"] === "Keep (days) of wait_stats");
    keep.value = "7";
    await keep.fire("input");
    await action("save-schedules").fire("click");
    out.sentAfterNo = sent.length;
    await action("save-schedules").fire("click");
  } else if (scenario === "pending") {
    const state = (name) => find((n) => n.tag === "select" && n.attrs["aria-label"] === "Expected state of " + name);
    const choose = async (value) => { const box = state("Sales"); box.value = value; await box.fire("change"); };
    const choices = (name) => state(name).children.map((o) => o.attrs.value ?? o.value);
    out.shown = state("Sales").value;
    out.choices = { Sales: choices("Sales"), Learned: choices("Learned") };
    await choose("RESTORING");
    await choose(out.shown);
    await action("save-states").fire("click");
    out.sentAfterPutBack = sent.length;
    await choose("RESTORING");
    await action("save-states").fire("click");
  } else if (scenario === "databases") {
    const scope = find((n) => n.tag === "select" && n.attrs["aria-label"] === "Scope");
    scope.value = "SRV1";
    await scope.fire("change");
    await draw();
    const row = (name) => rows().find((r) => r.attrs["data-collector"] === name);
    const box = (name) => row(name).every((n) => n.attrs["data-field"] === "databases")[0];
    const shared = (name) => row(name).every((n) => n.attrs["data-field"] === "databases_inherited")[0];
    const type = async (name, text) => { const b = box(name); b.value = text; await b.fire("input"); };
    const tick = async (name, on) => { const b = shared(name); b.checked = on; await b.fire("change"); };
    const read = () => Object.fromEntries(["wait_stats", "query_store", "query_stats", "file_io"].map((n) => [n, (shared(n).checked ? "shared:" : "own:") + box(n).value]));
    out.read = read();
    /* Put back by hand and by the box: neither is an edit. */
    await type("file_io", "app");
    await type("file_io", "app, crm");
    await tick("query_stats", true);
    await tick("query_stats", false);
    out.putBack = read();
    await action("save-schedules").fire("click");
    out.sentAfterPutBack = sent.length;
    await type("wait_stats", "");
    await tick("query_store", true);
    /* The 60 s redraw keeps both choices. */
    await draw();
    out.edited = read();
    await action("save-schedules").fire("click");
  } else if (scenario === "states") {
    const box = find((n) => n.tag === "select" && n.attrs["aria-label"] === "Expected state of Sales");
    out.expected = box.value;
    out.cells = rows()[0].every((n) => n.tag === "td").map((n) => n.textContent).slice(0, 2);
    box.value = "RESTORING";
    await box.fire("change");
    await action("save-states").fire("click");
    await action("reset-state").fire("click");
  } else {
    const frequency = find((n) => n.tag === "input" && n.attrs["aria-label"] === "Every (min) of wait_stats");
    frequency.value = "5";
    await frequency.fire("input");
    await action("save-schedules").fire("click");
    const disabledOnly = find((n) => n.attrs["data-field"] === "schedule-disabled-only");
    disabledOnly.checked = true;
    await disabledOnly.fire("change");
    out.shown = rows().filter((r) => !r.hidden).map((r) => r.attrs["data-collector"]);
    await action("apply-default-to-all").fire("click");
  }

  out.sent = sent;
  out.asked = asked;
  console.log(JSON.stringify(out));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
