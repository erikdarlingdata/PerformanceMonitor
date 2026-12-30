/* Runs the shipped Admin "Server actions" tab (wwwroot/js/pages/admin-server-actions.js) with the real util.js on a small fake DOM and a
   scripted fetch, and prints as one line of JSON what a person would see while a switch change is in flight (#6310).
   WebServerActionsBehaviourTests starts it as
       node web-server-actions-harness.mjs <path to wwwroot/js> <scenario>
   Stand-ins: the DOM, fetch, panels.js (its table only draws each row's Change cell) and pages/admin.js. A click on a disabled
   button is dropped by the stand-in `click`, as a browser drops it; a click on an enabled one is delivered. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this.listeners = {}; this.parent = null; this._text = ""; this.className = ""; this.dataset = {}; this.disabled = false; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
  appendChild(c) { c.parent = this; this.children.push(c); return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); c.parent = null; }
  get firstChild() { return this.children[0] || null; }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  every(pred, acc = []) { for (const c of this.children) { if (pred(c)) acc.push(c); c.every(pred, acc); } return acc; }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
globalThis.location = { hash: "#/admin/server-actions" };

const jsDir = process.argv[2];
const scenario = process.argv[3];
const settle = () => new Promise((r) => setTimeout(r, 15));

/* The store: two switches on one server. PUTs wait on a gate the scenario opens, so a change stays in flight. */
const store = { a: true, b: true };
const puts = [];
const gates = [];
globalThis.fetch = async (url, init) => {
  const u = String(url);
  const reply = (status, body) => ({ status, ok: status < 400, text: async () => JSON.stringify(body), headers: { get: () => "application/json" } });
  if (init && init.method === "PUT") {
    const key = decodeURIComponent(u.split("/").pop());
    puts.push(key);
    await new Promise((r) => gates.push(r));
    const enabled = JSON.parse(init.body).enabled;
    store[key] = enabled;
    return reply(200, { status: "set", message: "Switch " + key + " is " + (enabled ? "on" : "off") + "." });
  }
  const actions = (k) => ({ action: k, valid: true, enabled: store[k], set_by: "admin", updated_at_utc: null });
  return reply(200, { can_decide: true, servers: [{ server_id: 1, server_name: "SRV1", engine_kind: "sqlserver", actions: [actions("a"), actions("b")] }] });
};

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "server-actions-"));
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  fs.writeFileSync(path.join(scratch, "panels.js"),
    'import { el } from "./util.js";\n' +
    'export const VIZ = { table(data, opts) { const rows = data[opts.rowsKey]; (globalThis.drawn ||= {})[opts.rowsKey] = rows; (globalThis.emptyTexts ||= {})[opts.rowsKey] = opts.emptyText; const col = opts.columns.find((c) => (c.key === "change" || c.key === "undo") && c.render);\n' +
    '  return el("div", { class: "stub-table" }, rows.map((r) => el("div", { class: "stub-row", "data-key": r.action_key }, col ? [col.render(r)] : []))); } };\n');
  fs.writeFileSync(path.join(scratch, "pages", "admin.js"), "export const unused = 1;\n");

  const mod = await import(pathToFileURL(path.join(scratch, "pages", "admin-server-actions.js")).href);
  const body = new FakeNode("div");
  let generation = 0;
  const ctx = {
    isCurrent: (g) => g === generation,
    failure: (res) => (res.kind === "data" ? null : new FakeNode("div")),
    repaint: () => { void mod.buildServerActions(body, ++generation, ctx); },
  };
  ctx.repaint();
  await settle();

  const buttons = () => body.every((n) => n.tag === "button");
  const button = (label) => buttons().find((b) => b.getAttribute("aria-label") === label);
  /* The browser: a click reaches a button only while it is enabled. Reports whether it was delivered. */
  const click = (b) => { if (b.disabled) return false; for (const fn of b.listeners.click || []) fn({}); return true; };
  const strips = () => body.every((n) => n.className.startsWith("strip")).map((n) => n.textContent);
  const release = async () => { gates.splice(0).forEach((g) => g()); await settle(); };

  const out = {};
  const scenarios = {
    /* A change is in flight and the person clicks the other switch: the click must not be taken and dropped. */
    async clickWhileSaving() {
      click(button("Turn off a on SRV1"));
      await settle();
      out.putsAfterFirst = puts.length;
      out.disabledWhileSaving = buttons().every((b) => b.disabled);
      out.savingLine = strips().some((s) => s.includes(mod.SAVING_SWITCH));
      out.secondClickDelivered = click(button("Turn off b on SRV1"));
      await settle();
      out.putsAfterSecond = puts.length;
      await release();
      out.enabledAfter = buttons().every((b) => !b.disabled);
      out.savingLineAfter = strips().some((s) => s.includes(mod.SAVING_SWITCH));
      out.answerShown = strips().some((s) => s.includes("Switch a is off"));
      /* After the answer the same click goes through. */
      click(button("Turn off b on SRV1"));
      await settle();
      out.putsAfterRetry = puts.length;
      await release();
    },
    /* "Turn on..." opens a confirm panel; a change started meanwhile locks that panel's buttons too. */
    async confirmWhileSaving() {
      store.b = false;
      ctx.repaint();
      await settle();
      click(button("Turn on b on SRV1"));
      await settle();
      out.confirmShown = body.every((n) => n.getAttribute("role") === "alertdialog").length === 1;
      const turnOn = buttons().find((b) => b.textContent === "Turn it on");
      out.turnItOnPresent = !!turnOn;
      click(button("Turn off a on SRV1"));
      await settle();
      out.putsAfterOff = puts.length;
      out.turnItOnDelivered = turnOn ? click(turnOn) : null;
      await settle();
      out.putsAfterConfirm = puts.length;
      await release();
    },
  };
  /* The Agent changes tab's Kind words (#6310): the kill row reads "kill session", as the Darling Viewer words it. */
  scenarios.agentKinds = async () => {
    const page = await import(pathToFileURL(path.join(scratch, "pages", "admin-agent-changes.js")).href);
    const kinds = ["plan_force", "plan_unforce", "plan_evict", "session_kill", "something_new"];
    out.kinds = page.agentChangeRows({ changes: kinds.map((kind, i) => ({ called_id: i, kind })) }).map((r) => r.kind);
  };
  /* The Agent Identities tab (#14040): what each table is given, and that a picked server narrows the next read. */
  scenarios.agentIdentities = async () => {
    const urls = [];
    let answerSecond;
    const grant = { row_type: "database_role", description: "database role db_owner in database app", database_name: "app", administrative: true };
    const seen = { server_name: "SRV1", principal_name: "agent", identity_id: 41, kind: "user_without_login" };
    const activityUrls = [];
    const ran = (n) => ({ ...seen, activity_id: n, event_time: "2026-03-02T12:00:0" + n + "Z", event_type: "batch", database_name: "app", request_tag: "42", duration_ms: 1.5, row_count: 3, statement_text: "SELECT " + n });
    const activity = (url) => url.includes("before=") ? { window_end: "W", next_before: null, events: [ran(1)] }
      : url.includes("identity_id=") ? { status: "empty", message: "No agent activity is stored for identity 41." }
      : { window_end: "W", next_before: "T/2", events: [ran(3), ran(2)] };
    globalThis.fetch = async (url) => {
      if (String(url).includes("/api/agent-activity")) {
        activityUrls.push(String(url).slice(String(url).indexOf("/api/")));
        return { status: 200, ok: true, text: async () => JSON.stringify(activity(String(url))), headers: { get: () => "application/json" } };
      }
      urls.push(String(url));
      const answer = {
        days: 30, servers: [{ server_id: 7, server_name: "SRV1", address: "sql-a" }, { server_id: 8, server_name: "SRV1", address: "sql-b" }], mark_count: 1, captured: urls.length === 1, identity_count: 2,
        identities: [
          { ...seen, capture_time: "2026-03-02T12:00:00Z", absent: false, grant_count: 5, grants_truncated: true, grants: [grant], unread_count: 2,
            unread_databases: [{ database: null, carried: true }, { database: "hr", carried: false }] },
          { ...seen, server_name: "SRV2", capture_time: null, grant_count: 0, grants: [], unread_count: 0, unread_databases: [] },
        ],
        changes: [{ ...seen, ...grant, change: "appeared", capture_time: "2026-03-02T12:00:00Z", previous_capture_time: null }],
        alerts: [{ server_name: "SRV1", metric_name: "Agent Administrative Grant", sent: true, muted: false }],
      };
      if (urls.length === 2) await new Promise((r) => { answerSecond = r; });
      /* The third answer is a cut list whose shown identity has a capture and no grant. */
      if (urls.length === 3) Object.assign(answer, { captured: true, identity_count: 101, identities: [{ ...answer.identities[1], capture_time: "2026-03-02T12:00:00Z", grants_truncated: false, rows_truncated: true }] });
      return { status: 200, ok: true, text: async () => JSON.stringify(answer), headers: { get: () => "application/json" } };
    };
    const tables = () => body.every((n) => n.className === "stub-table").length;
    const page = await import(pathToFileURL(path.join(scratch, "pages", "admin-agent-identities.js")).href);
    const tab = { ...ctx, repaint: () => page.buildAgentIdentities(body, ++generation, tab) };
    await tab.repaint();
    out.drawn = JSON.parse(JSON.stringify(globalThis.drawn));
    out.cut = strips().join(" ");
    out.covered = { ...globalThis.emptyTexts };
    out.headings = body.every((n) => n.tag === "h3").map((n) => n.textContent);
    const more = () => body.every((n) => n.tag === "button" && n.textContent === "Load more");
    await Promise.all(more()[0].listeners.click.map((fn) => fn({})));
    out.activityPaged = JSON.parse(JSON.stringify(globalThis.drawn.activity));
    out.moreAfterLastPage = more().length;
    const who = body.every((n) => n.tag === "select")[1];
    who.value = "41";
    await Promise.all(who.listeners.change.map((fn) => fn({})));
    out.activityEmpty = globalThis.emptyTexts.activity;
    out.activityUrls = activityUrls.slice();
    const select = body.every((n) => n.tag === "select")[0];
    out.serverTexts = select.children.map((o) => o.textContent);
    select.value = "7";
    out.tablesBefore = tables();
    const picked = select.listeners.change.map((fn) => fn({}));
    await settle();
    out.tablesWhileWaiting = tables();
    out.pickedWhileWaiting = body.every((n) => n.tag === "select").map((n) => n.value);
    answerSecond();
    await Promise.all(picked);
    out.tablesAfter = tables();
    out.uncaptured = globalThis.emptyTexts.changes;
    out.urls = urls.map((u) => u.slice(u.indexOf("/api/")));
    await tab.repaint();
    out.cutGrants = globalThis.emptyTexts.grants;
    out.cutChanges = globalThis.emptyTexts.changes;
    out.cutRows = strips().join(" ");
  };
  /* #14086: the picked identity is missing from the next list, first because the list is cut and then because the picked server has no such mark. */
  scenarios.agentIdentityKept = async () => {
    const activityUrls = [];
    const identity = (id, name) => ({ server_name: "SRV1", principal_name: name, identity_id: id, capture_time: null, grants: [], unread_count: 0, unread_databases: [] });
    const lists = [
      { identity_count: 2, identities: [identity(41, "agent"), identity(42, "other")] },
      { identity_count: 101, identities: [identity(42, "other")] },
      { identity_count: 1, identities: [identity(42, "other")] },
    ];
    globalThis.fetch = async (url) => {
      const isActivity = String(url).includes("/api/agent-activity");
      if (isActivity) activityUrls.push(String(url).slice(String(url).indexOf("/api/")));
      const answer = isActivity ? { events: [] } : { days: 30, servers: [{ server_id: 7, server_name: "SRV1" }], mark_count: 1, changes: [], alerts: [], ...lists.shift() };
      return { status: 200, ok: true, text: async () => JSON.stringify(answer), headers: { get: () => "application/json" } };
    };
    const page = await import(pathToFileURL(path.join(scratch, "pages", "admin-agent-identities.js")).href);
    const tab = { ...ctx, repaint: () => page.buildAgentIdentities(body, ++generation, tab) };
    const selects = () => body.every((n) => n.tag === "select");
    const pick = async (select, value) => {
      select.value = value;
      await Promise.all(select.listeners.change.map((fn) => fn({})));
    };
    await tab.repaint();
    await pick(selects()[1], "41");
    await tab.repaint();
    out.kept = selects()[1].value;
    out.keptText = selects()[1].every((n) => n.tag === "option" && (n.value ?? n.getAttribute("value")) === "41").map((n) => n.textContent).join();
    await pick(selects()[0], "7");
    out.otherServer = selects()[1].value;
    out.activityUrls = activityUrls;
  };
  /* #14135: the picked server has no mark, and its activity answer has a note that no collector ran. */
  scenarios.agentIdentityNoMark = async () => {
    const hints = { window_truncated: true, truncation_note: "The Agent Activity collector did not run in this range, so nothing was watched." };
    globalThis.fetch = async (url) => {
      const onServer = String(url).includes("server_id=7");
      const answer = String(url).includes("/api/agent-activity")
        ? { status: "empty", message: onServer ? "No agent identity is marked on SRV1, so its capture is off. No agent activity is stored." : "No agent activity is stored.", hints: onServer ? hints : undefined }
        : { days: 30, servers: [{ server_id: 7, server_name: "SRV1" }], mark_count: 0, identity_count: 0, identities: [], changes: [], alerts: [] };
      return { status: 200, ok: true, text: async () => JSON.stringify(answer), headers: { get: () => "application/json" } };
    };
    const page = await import(pathToFileURL(path.join(scratch, "pages", "admin-agent-identities.js")).href);
    const tab = { ...ctx, repaint: () => page.buildAgentIdentities(body, ++generation, tab) };
    await tab.repaint();
    out.caption = strips()[0];
    out.all = { ...globalThis.emptyTexts };
    const select = body.every((n) => n.tag === "select")[0];
    select.value = "7";
    await Promise.all(select.listeners.change.map((fn) => fn({})));
    out.picked = { ...globalThis.emptyTexts };
  };
  /* #14157: two servers share a display name, and the second one is disabled, so the fleet read leaves it out. What each tab shows for them,
     and the text of its confirm step. */
  const cards = [
    { server_id: 1, server_name: "sql-a.example.com", display_name: "Sales Reporting" },
    { server_id: 2, server_name: "sql-b.example.com", display_name: "Sales Reporting" },
    { server_id: 3, server_name: "sql-c.example.com", display_name: "Billing" },
  ];
  const perServer = (more) => cards.map((c, i) => ({ server_id: c.server_id, server_name: c.display_name, ...more(i) }));
  const answers = (byPath) => {
    globalThis.fetch = async (url, init) => {
      const u = String(url);
      if (init && init.method === "PUT") out.putUrl = u.slice(u.indexOf("/api/"));
      const path = Object.keys(byPath).find((p) => u.includes(p));
      return { status: 200, ok: true, text: async () => JSON.stringify(path ? byPath[path] : u.includes("/api/admin/servers") ? { servers: cards } : { cards: cards.filter((c) => c.server_id !== 2) }), headers: { get: () => "application/json" } };
    };
  };
  const shown = (...tables) => { out.shown = Object.fromEntries(tables.map((t) => [t, globalThis.drawn[t].map((r) => r.server)])); };
  scenarios.sharedServerActions = async () => {
    answers({
      "/api/servers/": { status: "set", message: "Force plans on Sales Reporting is now on.", server_name: "Sales Reporting" },
      "/api/server-actions": { can_decide: true, servers: perServer(() => ({ engine_kind: "sqlserver", actions: [{ action: "a", valid: true, enabled: false }] })) },
    });
    await mod.buildServerActions(body, ++generation, ctx);
    shown("switches");
    click(buttons()[1]);
    await settle();
    out.confirm = body.every((n) => n.getAttribute("role") === "alertdialog")[0].textContent;
    click(buttons().find((b) => b.textContent === "Turn it on"));
    await settle();
    out.outcome = strips()[0];
  };
  scenarios.sharedAgentChanges = async () => {
    answers({ "/api/agent-changes": {
      can_decide: true, enabled: true,
      changes: perServer((i) => ({ called_id: i, kind: "session_kill", can_undo: true })),
      refusals: perServer(() => ({ code: "off" })),
    } });
    const page = await import(pathToFileURL(path.join(scratch, "pages", "admin-agent-changes.js")).href);
    await page.buildAgentChanges(body, ++generation, ctx);
    shown("changes", "refusals");
    globalThis.window = { confirm: (text) => { out.confirm = text; return false; } };
    click(button("Undo agent change 1"));
  };
  scenarios.sharedAgentIdentities = async () => {
    const named = (more) => perServer((i) => ({ principal_name: "agent", identity_id: i, ...more }));
    answers({
      "/api/agent-activity": { events: named({}) },
      "/api/agent-identities": {
        days: 30, mark_count: 3, identity_count: 3, servers: cards.map((c) => ({ server_id: c.server_id, server_name: c.display_name, address: c.server_name })),
        identities: named({ grants: [{ description: "role" }], unread_databases: [] }), changes: named({}), alerts: named({}),
      },
    });
    const page = await import(pathToFileURL(path.join(scratch, "pages", "admin-agent-identities.js")).href);
    await page.buildAgentIdentities(body, ++generation, ctx);
    shown("identities", "grants", "changes", "alerts", "activity");
  };
  scenarios.namesForRows = async () => {
    const { serverNamesForRows } = await import(pathToFileURL(path.join(scratch, "server-names.js")).href);
    const labels = async () => { const nameOf = await serverNamesForRows(); return cards.map((c) => nameOf(c.server_id, c.display_name)); };
    answers({});
    out.withADisabledServer = await labels();
    answers({ "/api/admin/servers": {}, "/api/fleet": { cards } });
    out.fromTheFleet = await labels();
  };
  await scenarios[scenario]();
  console.log(JSON.stringify(out));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
