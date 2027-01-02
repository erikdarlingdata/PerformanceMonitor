/* Runs the shipped Mute Rules page's decision functions (wwwroot/js/pages/mute-rules.js) under Node and prints
   the result of a scenario as one line of JSON. MuteRulesBehaviourTests starts it as
       node mute-rules-harness.mjs <path to mute-rules.js> <scenario>
   The page's import lines become stand-ins and its `export` keywords are dropped; the functions are the page as shipped. */
import fs from "node:fs";
import vm from "node:vm";
import path from "node:path";
import { pathToFileURL } from "node:url";

const [pagePath, scenario] = process.argv.slice(-2);
const source = fs.readFileSync(pagePath, "utf8").replace(/^import .*;[ \t]*\r?$/gm, "").replace(/^export /gm, "");
if (/^import /m.test(source)) throw new Error("mute-rules.js layout changed: the harness cannot strip a multi-line import");

const metricNames = fs.readFileSync(path.join(path.dirname(pagePath), "..", "metric-names.js"), "utf8").replace(/^export /gm, "");
const ctxSource = fs.readFileSync(path.join(path.dirname(pagePath), "..", "mute-context.js"), "utf8").replace(/^export /gm, "");
let expiredCalls = 0;
let nextResponse = { status: 200, text: "" };
const windowStub = { history: { replaceState() {} }, location: { hash: "" } };
/* The first node under `node`, itself included, that `test` accepts. */
const find = (node, test) => (test(node) ? node : (node.children || []).reduce((hit, n) => hit || find(n, test), null));
const context = vm.createContext({
  console, URLSearchParams, window: windowStub,
  fetch: async () => ({ status: nextResponse.status, text: async () => nextResponse.text }),
  reportSessionExpired: () => { expiredCalls++; },
  browserZoneOrBlank: () => Intl.DateTimeFormat().resolvedOptions().timeZone || "", /* util.js, same body */
  showRefusal() {},
  storeHeaders: (h) => h, /* util.js: adds X-Darling-Store behind a front door (#6840); a store is not behind one */
  el: (tag, attrs = {}, children = []) => ({
    tag, attrs: { ...attrs }, setAttribute(k, v) { this.attrs[k] = v; }, value: attrs.value, textContent: attrs.text || "", children: children.filter(Boolean),
    appendChild(c) { this.children.push(c); }, on: {}, addEventListener(type, handler) { this.on[type] = handler; },
    querySelector(t) { return find(this, (n) => n.tag === t); },
  }),
});
vm.runInContext(metricNames + "\n" + source + "\nglobalThis.__p = { openShipped: (f) => { openForm(f); return form.values; }, TEXT_FIELDS, actionOf, scheduleOf, scheduleCell, valuesOf, formToCreateBody, buildPatch, isEmptyCreate, interpretWrite, EMPTY_CREATE_WARNING, send, closeForm, parsePrefill, openForm: (f) => { form = { errors: {}, ...f }; }, setLast: (v) => { lastPrefillQuery = v; }, getLast: () => lastPrefillQuery, fieldRow, submit };", context);
const ctx2 = vm.createContext({});
vm.runInContext(ctxSource + "\nglobalThis.__c = { mutePrefillParams, parseDetailContext };", ctx2);
const c = ctx2.__c;
const utilSource = fs.readFileSync(path.join(path.dirname(pagePath), "..", "util.js"), "utf8").replace(/\r\n/g, "\n");
const buildQuerySource = /export function buildQuery[\s\S]*?\n}\n/.exec(utilSource)[0].replace(/^export /, "");
const qctx = vm.createContext({ encodeURIComponent });
vm.runInContext(buildQuerySource + "\nglobalThis.__q = buildQuery;", qctx);
const buildQuery = qctx.__q;
/* The body the page POSTs when the user clicks "Mute this alert" on a row and saves the form untouched. */
const bodyFor = (row) => j(p.formToCreateBody(p.parsePrefill(buildQuery(c.mutePrefillParams(row)))));
const p = context.__p;
const j = (x) => JSON.parse(JSON.stringify(x));

const original = { id: "r1", server_name: "SRV1", metric_name: "High CPU", reason: "noisy", database_pattern: null, expires_at_utc: null, enabled: true };
const expiring = { ...original, expires_at_utc: "2026-08-01T00:00:00.0000000Z" };
const formOf = (over) => ({ server_name: "SRV1", metric_name: "High CPU", reason: "noisy", database_pattern: "", expires_at_utc: "", ...over });

const alertRow = (over) => ({ server_id: 7, server_name: "Display Name", stored_server_name: "stored-host", metric_name: "High CPU", detail_text: null, ...over });

const scenarios = {
  bodies: () => ({
    engine: bodyFor(alertRow({})),
    engineDetail: bodyFor(alertRow({ metric_name: "Long-Running Query", detail_text: "  Database: Sales\n  Wait Type: LCK_M_X" })),
    /* #14614: the row of an ended alert, whose detail holds a job the alert's own metric does not carry. */
    ended: bodyFor(alertRow({ metric_name: "Long-Running Queries Cleared", resolves_metric_name: "Long-Running Query", detail_text: "  Database: Sales\n  Job Name: Nightly" })),
    /* #14614: an ended per-database alert, whose database is in no line of its detail. */
    endedDatabase: bodyFor(alertRow({ metric_name: "Database State Resolved", resolves_metric_name: "Database State", resolves_database: "Sales", detail_text: "stored-host: back to normal" })),
    self: bodyFor(alertRow({ server_id: 0, server_name: "Display", stored_server_name: "Monitor Store", metric_name: "Disk Pressure" })),
  }),
  prefill: () => ({
    engine: j(c.mutePrefillParams(alertRow({}))),
    self: j(c.mutePrefillParams(alertRow({ server_id: 0, server_name: "Display", stored_server_name: "Monitor Store", metric_name: "Disk Pressure" }))),
    oldPayload: j(c.mutePrefillParams(alertRow({ stored_server_name: undefined }))),
    detail: j(c.mutePrefillParams(alertRow({ metric_name: "Unlisted Alert", detail_text: "Alert\n  Database: Sales\n  Wait Type: LCK_M_X\n  Job Name: Nightly\n  Blocked Query: SELECT 1\nFROM t\n  Other: x" }))),
    custom: j(c.mutePrefillParams(alertRow({ metric_name: "Custom:abc", detail_text: "  Database: master" }))),
    longQuery: c.mutePrefillParams(alertRow({ metric_name: "Long-Running Query", detail_text: "  Query: " + "q".repeat(300) })).query_text_pattern.length,
    parsed: j(p.parsePrefill("?server_id=7&server_name=stored-host&metric_name=High%20CPU")),
    body: j(p.formToCreateBody(p.parsePrefill("?server_id=7&server_name=stored-host&metric_name=High%20CPU"))),
  }),
  /* #12952: the pattern fields "Mute this alert" fills for each metric, from a detail text that holds all five. */
  prefillByMetric: () => Object.fromEntries(JSON.parse(process.env.MUTE_METRICS).map((metric_name) => {
    const text = "Alert\n  Database: Sales\n  Wait Type: LCK_M_X\n  Job Name: Nightly\n  Client Application: App";
    /* A long-running query fills its wait type only when it has no text. */
    const texts = metric_name === "Long-Running Query" ? [text, text + "\n  Query: SELECT 1"] : [text + "\n  Query: SELECT 1"];
    const filled = texts.map((detail_text) => c.mutePrefillParams(alertRow({ metric_name, detail_text })))
      .flatMap((params) => Object.keys(params).filter((k) => k.endsWith("_pattern") && params[k] !== null));
    return [metric_name, [...new Set(filled)]];
  })),
  /* #14631: details with several items, whose values must not mix. */
  prefillItems: () => {
    const row = (metric_name, detail_text) => j(c.mutePrefillParams(alertRow({ metric_name, detail_text })));
    const later = "\r\n\r\nSession #71: 50m 0s\r\n  Database: Sales\r\n  Query: SELECT 2\r\n  Wait Type: LCK_M_X\r\n";
    return {
      sessions: row("Long-Running Query", "Session #70: 51m 0s\r\n  Query: SELECT 1\r\n  Wait Type: CXPACKET" + later),
      noText: row("Long-Running Query", "Session #70: 51m 0s\r\n  Wait Type: CXPACKET" + later),
      withheld: row("Long-Running Query", "Session #70: 51m 0s\r\n  Query: -- statement text withheld (#4348)\r\n  Wait Type: CXPACKET" + later),
      blank: row("Long-Running Query", "Session #70: 51m 0s\r\n  Query: \r\n  Wait Type: CXPACKET" + later),
      poison: row("Poison Wait", "THREADPOOL\r\n  Wait Type: THREADPOOL\r\n  Query: SELECT 1"),
      timeouts: row("Client Timeouts", "Client timeouts\r\n  Rate: 20 per minute\r\n\r\nTop pair\r\n  Client Application: service\r\n  Sampled Events: 50\r\n\r\nTop databases\r\n  Database: A\r\n  Sampled Events: 20"),
    };
  },
  /* #14637: the database "Mute this alert" fills for each given row. */
  rowDatabases: () => JSON.parse(process.env.MUTE_ROWS).map((row) => c.mutePrefillParams(alertRow(row)).database_pattern),
  /* #6286: a link fills only the fields the app's own links send; reason, external source, start and expiry are ignored. */
  linkPrefill: () => {
    const query = "?server_id=7&server_name=stored-host&metric_name=High%20CPU&database_pattern=Sales&wait_type_pattern=LCK_M_X"
      + "&query_text_pattern=SELECT%201&job_name_pattern=Nightly&client_app_pattern=App"
      + "&reason=Planned%20work&external_source=nagios&starts_at_utc=2026-01-01T00:00:00Z&expires_at_utc=2099-01-01T00:00:00Z";
    const parsed = p.parsePrefill(query);
    return { parsed: j(parsed), body: j(p.formToCreateBody(parsed)), notice: vm.runInContext("LINK_FILLED_NOTICE", context) };
  },
  expiry: async () => {
    const out = {};
    nextResponse = { status: 401, text: JSON.stringify({ error: "Session expired" }) };
    out.s401 = j(await p.send("POST", "/api/mute-rules", {})); out.after401 = expiredCalls;
    nextResponse = { status: 403, text: "{}" };
    out.s403 = j(await p.send("POST", "/api/mute-rules", {})); out.after403 = expiredCalls;
    nextResponse = { status: 200, text: "<html>sign in</html>" };
    out.html200 = j(await p.send("POST", "/api/mute-rules", {}));
    nextResponse = { status: 200, text: "" };
    out.empty200 = j(await p.send("DELETE", "/api/mute-rules/x"));
    nextResponse = { status: 201, text: JSON.stringify({ status: "created", mute_rule: { id: "n1" } }) };
    out.json201 = j(await p.send("POST", "/api/mute-rules", {}));
    out.calls = expiredCalls;
    return out;
  },
  reopen: () => {
    p.setLast("?server_id=7");
    p.openForm({ mode: "create", values: {} });
    p.closeForm();
    return { last: p.getLast() };
  },
  /* #12805: the end a form starts with, in hours from now: a new rule, one from a link, an edited rule with no end, and what a
     cleared box sends. */
  newRuleEnd: () => {
    const hours = (v) => (v ? Math.round((new Date(v).getTime() - Date.now()) / 360000) / 10 : v);
    const cleared = p.openShipped({ mode: "create", values: { metric_name: "High CPU" } });
    cleared.expires_at_utc = "";
    return {
      fresh: hours(p.openShipped({ mode: "create", values: {} }).expires_at_utc),
      link: hours(p.openShipped({ mode: "create", values: p.parsePrefill("?metric_name=High%20CPU"), fromLink: true }).expires_at_utc),
      edited: p.openShipped({ mode: "edit", id: "r1", original, values: p.valuesOf(original) }).expires_at_utc,
      cleared: j(p.formToCreateBody(cleared)),
    };
  },
  /* #13395: the expiry box after each thing a person does on the drawn form. `end` is what the box shows, `sent` what a save sends. */
  scheduleEnd: () => {
    const open = (f) => {
      p.openShipped(f);
      const tree = vm.runInContext("formNode()", context);
      const box = (key) => find(tree, (n) => n.attrs && n.attrs["data-field"] === key);
      const end = () => box("expires_at_utc").value;
      const step = () => ({ end: end(), sent: j(p.formToCreateBody(vm.runInContext("form.values", context))).expires_at_utc ?? null });
      return {
        step,
        type: (key, value) => { box(key).value = value; box(key).on.input(); return step(); },
        tick: (on) => { const day = find(tree, (n) => n.attrs && n.attrs["data-day"] === "Sat"); day.checked = on; day.on.change(); return step(); },
      };
    };
    const fresh = open({ mode: "create", values: {} });
    const untouched = {
      start: fresh.step(), time: fresh.type("recur_start", "22:00"), timeCleared: fresh.type("recur_start", ""),
      day: fresh.tick(true), dayCleared: fresh.tick(false),
    };
    const typed = open({ mode: "create", values: {} });
    typed.type("expires_at_utc", "2099-01-01T06:00");
    const blanked = open({ mode: "create", values: {} });
    blanked.type("expires_at_utc", "");
    const edited = open({ mode: "edit", id: "r1", original: expiring, values: p.valuesOf(expiring) });
    return {
      untouched,
      typed: [typed.type("recur_start", "22:00").end, typed.type("recur_start", "").end],
      blanked: [blanked.type("recur_start", "22:00").end, blanked.type("recur_start", "").end],
      edited: [edited.step().end, edited.type("recur_start", "22:00").end, edited.type("recur_start", "").end],
    };
  },
  /* #13395: which box holds the refusal when the server answers a save with MUTE_REFUSAL. */
  refusalBox: async () => {
    nextResponse = { status: 400, text: process.env.MUTE_REFUSAL };
    p.openShipped({ mode: "create", values: { metric_name: "High CPU" } });
    vm.runInContext("formNode()", context);
    await p.submit();
    const tree = vm.runInContext("formNode()", context);
    const holds = (n) => !!find(n, (x) => x.attrs && x.attrs.role === "alert");
    const fields = [];
    find(tree, (n) => { if (n.tag === "label" && holds(n)) fields.push(n.children[1].attrs["data-field"]); return false; });
    return { fields };
  },
  /* A rule without a server that loses its last filter, then a save that the server refuses because the rule changed. */
  editRefusals: async () => {
    const bodies = [];
    context.fetch = async (url, init) => {
      bodies.push(JSON.parse(init.body));
      return { status: 409, text: async () => JSON.stringify({ status: "conflict", message: "changed" }) };
    };
    const open = (over) => p.openShipped({ mode: "edit", id: "r1", original, values: { ...p.valuesOf(original), ...over } });
    const count = async () => { await p.submit(); return bodies.length; };
    open({ server_name: "", metric_name: "" });
    const emptied = [await count(), await count()];
    const before = bodies.length;
    open({ reason: "now quiet" });
    await p.submit();
    const alert = find(vm.runInContext("formNode()", context), (n) => n.attrs && n.attrs.role === "alert");
    return { emptied, keptFilterSent: bodies.length - before, body: bodies.at(-1), original, stillOpen: vm.runInContext("form !== null", context), alert: alert && alert.textContent };
  },
  metricChoices: () => {
    p.openForm({ mode: "create", values: {} });
    const row = p.fieldRow("metric_name", "Metric", "text");
    const list = row.children.find((n) => n.tag === "datalist" && n.attrs.id === row.children[1].attrs.list);
    return { choices: list ? list.children.map((o) => o.attrs.value) : [] };
  },
  untouchedTimes: () => {
    const rule = { ...original, starts_at_utc: "2026-08-01T10:15:12.0000000Z", expires_at_utc: "2026-08-02T14:30:47.0000000Z" };
    const form = p.valuesOf(rule);
    return {
      reasonOnly: j(p.buildPatch(rule, { ...form, reason: "now quiet" })),
      changedEnd: j(p.buildPatch(rule, { ...form, expires_at_utc: "2026-08-03T09:00" })),
    };
  },
  halfTypedDailyStart: async () => {
    let sent = 0;
    context.fetch = async () => { sent++; return { status: 400, text: async () => "{}" }; };
    p.openForm({ mode: "edit", id: "r1", original: expiring, values: formOf({}) });
    const row = p.fieldRow("recur_start", "From (daily start, HH:mm)", "time");
    row.children[1].validity = { badInput: true };
    await p.submit();
    return { sent, message: row.children[2] ? row.children[2].textContent : null };
  },
  halfTypedEnd: async () => {
    let sent = 0;
    context.fetch = async () => { sent++; return { status: 400, text: async () => "{}" }; };
    p.openForm({ mode: "edit", id: "r1", original: expiring, values: formOf({}) });
    const row = p.fieldRow("expires_at_utc", "Expires (local time; blank = never)", "datetime-local");
    row.children[1].validity = { badInput: true };
    await p.submit();
    await p.submit();
    return { sent, message: row.children[2] ? row.children[2].textContent : null };
  },
  patch: () => ({
    onlyChanged: j(p.buildPatch(original, formOf({ reason: "now quiet", expires_at_utc: "" }))),
    nothing: j(p.buildPatch(original, formOf({}))),
    withEnabled: Object.keys(p.buildPatch({ ...original, enabled: true }, formOf({ reason: "x" }))).includes("enabled"),
  }),
  clear: () => ({ cleared: j(p.buildPatch(original, formOf({ server_name: "   " }))), expiryCleared: j(p.buildPatch(expiring, formOf({}))) }),
  empty: () => ({
    blank: p.isEmptyCreate(p.formToCreateBody({})),
    reasonOnly: p.isEmptyCreate(p.formToCreateBody({ reason: "x" })),
    scoped: p.isEmptyCreate(p.formToCreateBody({ metric_name: "High CPU" })),
    body: j(p.formToCreateBody({ server_name: " A ", reason: "", metric_name: "M" })),
    warning: p.EMPTY_CREATE_WARNING,
  }),
  /* #5654: the external source is a plain text field, empty by default, and a source alone is a scope. */
  source: () => ({
    blank: j(p.formToCreateBody({ server_name: "A" })),
    set: j(p.formToCreateBody({ server_name: "A", external_source: " nagios " })),
    alone: p.isEmptyCreate(p.formToCreateBody({ external_source: "nagios" })),
    patchSet: j(p.buildPatch(original, formOf({ external_source: "nagios" }))),
    patchCleared: j(p.buildPatch({ ...original, external_source: "nagios" }, formOf({ external_source: "" }))),
    patchSame: j(p.buildPatch({ ...original, external_source: "nagios" }, formOf({ external_source: "nagios" }))),
    invalid: j(p.interpretWrite(400, { status: "invalid", message: "'external_source' is not a valid source name (got 'X')." })),
    fields: p.TEXT_FIELDS.map((f) => f.key),
  }),
  /* #7040: the repeating schedule travels as one unit, and a one-off rule never carries the zone the form starts with. */
  schedule: () => {
    const nightly = { ...original, recur_days: ["Mon", "Fri"], recur_start_time: "22:00", recur_end_time: "02:00", recur_time_zone: "America/New_York" };
    const same = formOf({ recur_days: ["Mon", "Fri"], recur_start: "22:00", recur_end: "02:00", recur_time_zone: "America/New_York" });
    return {
      oneOff: j(p.formToCreateBody(formOf({ recur_time_zone: "America/New_York" }))),
      oneOffPatch: j(p.buildPatch(original, formOf({ recur_time_zone: "America/New_York" }))),
      create: j(p.formToCreateBody(formOf({ recur_days: ["Sat", "Sun"], recur_start: "22:00", recur_end: "02:00", recur_time_zone: " UTC " }))),
      everyDay: j(p.formToCreateBody(formOf({ recur_start: "01:00", recur_end: "03:00", recur_time_zone: "UTC" }))),
      daysOnly: j(p.formToCreateBody(formOf({ recur_days: ["Mon"] }))),
      scheduleAloneIsNotAScope: p.isEmptyCreate(p.formToCreateBody({ recur_start: "22:00", recur_end: "02:00", recur_time_zone: "UTC" })),
      unchanged: j(p.buildPatch(nightly, same)),
      changedEnd: j(p.buildPatch(nightly, { ...same, recur_end: "03:00" })),
      cleared: j(p.buildPatch(nightly, formOf({ recur_days: [], recur_start: "", recur_end: "", recur_time_zone: "America/New_York" }))),
      added: j(p.buildPatch(original, same)),
      values: j(p.valuesOf(nightly)),
      invalid: j(p.interpretWrite(400, { status: "invalid", message: "'recur_start' and 'recur_end' go together: set both or neither." })),
      cell: [
        p.scheduleCell({}),
        p.scheduleCell({ schedule: "daily 22:00-02:00 UTC", in_window_now: true }),
        p.scheduleCell({ schedule: "daily 22:00-02:00 UTC", in_window_now: false }),
      ],
    };
  },
  /* #7083: the action travels on a create only when it is a digest, on a patch only when it changed, and the form loads it from the rule. */
  action: () => ({
    muteCreate: j(p.formToCreateBody(formOf({}))),
    muteCreateExplicit: j(p.formToCreateBody(formOf({ action: "mute" }))),
    digestCreate: j(p.formToCreateBody(formOf({ action: "digest" }))),
    toDigest: j(p.buildPatch(original, formOf({ action: "digest" }))),
    toMute: j(p.buildPatch({ ...original, action: "digest" }, formOf({ action: "mute" }))),
    unchanged: j(p.buildPatch({ ...original, action: "digest" }, formOf({ action: "digest" }))),
    olderServerRule: j(p.buildPatch(original, formOf({ action: "mute" }))),
    loadsDigest: p.valuesOf({ ...original, action: "digest" }).action,
    loadsMissing: p.valuesOf(original).action,
    stray: p.actionOf("snooze"),
  }),
  /* #14157: the list as the page draws it, with two servers that share a display name, and what a click on Delete asks. */
  sharedNames: async () => {
    const { sharedNames } = await import(pathToFileURL(path.join(path.dirname(pagePath), "..", "server-order.js")).href);
    const fleet = [["sql-a.example.com", "Sales Reporting"], ["sql-b.example.com", "Sales Reporting"], ["sql-c.example.com", "Billing"]]
      .map(([server_name, display_name], i) => ({ server_id: i + 1, server_name, display_name }));
    const rule = (server_id, server_name) => ({ id: "r" + server_id, server_id, server_name, enabled: true,
      match_summary: "High CPU, on " + server_name + ", db≈Orders" });
    const asked = [];
    windowStub.confirm = (text) => { asked.push(text); return false; };
    Object.assign(context, {
      api: { getSession: async () => ({ can_edit: true }) },
      mount: (node, kids) => { node.children = [kids].flat().filter(Boolean); },
      loadingStrip: (text) => context.el("div", { text }), localTime: String,
      readTool: async () => ({ kind: "data", data: { mute_rules: [rule(1, "Sales Reporting"), rule(3, "Billing"), rule(null, "Sales Reporting"), rule(3, "Sales Reporting"), rule(9, "Sales Reporting")] } }),
      serverNamesForRows: async () => sharedNames(fleet),
    });
    const main = context.el("main");
    await context.renderMuteRules(main, "");
    const rows = find(main, (n) => n.tag === "tbody").children;
    for (const tr of rows) find(tr, (n) => n.tag === "button" && n.textContent === "Delete").attrs.onClick();
    return { scopes: rows.map((tr) => tr.children[1].textContent), titles: rows.map((tr) => tr.children[1].attrs.title), asked };
  },
  writes: () => ({
    exists: j(p.interpretWrite(409, { status: "already_exists", message: "dup", rule_id: "abc" })),
    invalid: j(p.interpretWrite(400, { status: "invalid", message: "'expires_at_utc' must be an ISO-8601 UTC timestamp" })),
    notfound: j(p.interpretWrite(404, { status: "not_found", message: "No mute rule" })),
    readonly: j(p.interpretWrite(403, { error: "forbidden" })),
    created: j(p.interpretWrite(201, { status: "created", mute_rule: { id: "n1" } })),
  }),
};
console.log(JSON.stringify(await scenarios[scenario]()));
