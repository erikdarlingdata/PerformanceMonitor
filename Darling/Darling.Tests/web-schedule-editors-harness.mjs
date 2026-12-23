/* Runs the shipped Admin "Database States" and "Collector Schedules" tabs (wwwroot/js/pages/admin-schedules.js) with the real util.js on
   a small fake DOM and a scripted fetch, changes one row, saves, and prints what was drawn and sent as one line of JSON.
   WebScheduleEditorsBehaviourTests starts it as
       node web-schedule-editors-harness.mjs <path to wwwroot/js> states|schedules */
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
globalThis.window = { confirm: (text) => { asked.push(text); return !(scenario === "shorter" && asked.length === 1); }, addEventListener: () => {} };
globalThis.fetch = async (url, init) => {
  const u = String(url);
  const reply = (body) => ({ status: 200, ok: true, text: async () => JSON.stringify(body), json: async () => body, headers: { get: () => "application/json" } });
  if (init && init.method && init.method !== "GET") {
    sent.push({ method: init.method, url: u, body: JSON.parse(init.body) });
    return reply({ status: "changed" });
  }
  if (u.includes("list_servers")) return reply({ servers: [{ server_name: "SRV1", display_name: "SRV1" }] });
  if (u.includes("/api/database-states")) {
    return reply({
      can_edit: scenario !== "readonly",
      edit_note: scenario === "readonly" ? "No writes here." : null,
      allowed_states: ["ONLINE", "OFFLINE", "RESTORING", "IGNORE", "CLEAR"],
      databases: [{ database_name: "Sales", current_state: "RESTORING", expected_state: "ONLINE", is_user_override: false }],
    });
  }
  const collector = (name, enabled) => ({ collector: name, enabled, frequency_minutes: 1, run_at: "", retention_days: 30, default_retention_days: 30, databases: "", source: "Default" });
  return reply({ can_edit: scenario !== "readonly", edit_note: scenario === "readonly" ? "No writes here." : null, collectors: [collector("wait_stats", true), collector("query_store", false)] });
};

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "schedule-editors-"));
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  const mod = await import(pathToFileURL(path.join(scratch, "pages", "admin-schedules.js")).href);
  const body = new FakeNode("div");
  const build = scenario === "states" || scenario === "readonly" ? mod.buildDatabaseStates : mod.buildCollectorSchedules;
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
  } else if (scenario === "shorter") {
    const keep = find((n) => n.tag === "input" && n.attrs["aria-label"] === "Keep (days) of wait_stats");
    keep.value = "7";
    await keep.fire("input");
    await action("save-schedules").fire("click");
    out.sentAfterNo = sent.length;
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
