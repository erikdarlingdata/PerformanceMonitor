/* #12817: runs the shipped log page pieces (wwwroot/js/pages/pg-logs-link.js and pg-logs-parts.js, with util.js) on a small fake DOM and prints
   what a scenario did as one line of JSON. PgLogsPageBehaviourTests starts it as
       node web-pg-logs-harness.mjs <path to the js folder> <scenario>
   Only the DOM and the reads are stand-ins. */
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this._text = ""; this.className = ""; this.style = {}; this.dataset = {}; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  removeAttribute(k) { delete this.attrs[k]; }
  getAttribute(k) { return this.attrs[k]; }
  appendChild(c) { this.children.push(c); return c; }
  removeChild(c) { this.children = this.children.filter((x) => x !== c); return c; }
  addEventListener() {}
  all(pred, acc = []) { if (pred(this)) acc.push(this); for (const c of this.children) c.all(pred, acc); return acc; }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { body: new FakeNode("body"), createElement: (t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };
globalThis.location = { hash: "#/fleet" };
globalThis.fetch = async () => { throw new Error("no fetch expected"); };

const root = process.argv[2];
const link = await import(pathToFileURL(root + "/pages/pg-logs-link.js").href);
const util = await import(pathToFileURL(root + "/util.js").href);
const parts = await import(pathToFileURL(root + "/pages/pg-logs-parts.js").href);

const HARD = "a b&c#d%e=f";
const out = {};
const route = { name: "pgLogs", server: "pg one", hours: "24", end: null, family: null, sqlstate: null, application: null, user: null, database: null, from: null, to: null };
const deps = { color: () => "red" };
const summary = {
  step_seconds: 3600, total_events: 4, window_start: "2026-12-19T01:00:00Z", window_end: "2026-12-19T03:30:00Z",
  buckets: [{ time: "2026-12-19T01:00:00Z", counts: {} }, { time: "2026-12-19T02:00:00Z", counts: { error: 3 } }, { time: "2026-12-19T03:00:00Z", counts: { error: 1 } }],
  families: [{ family: "error", count: 4 }],
  errors: [{ sqlstate: "23505", recorded: true, example_message: "dup", count: 3, databases: 1 }],
  applications: [{ name: "<img src=x>", recorded: true, count: 2, errors: 1 }, { name: "not recorded", recorded: false, count: 1, errors: 0 }],
  users: [], databases: [], failed_sign_ins: [], lock_waits: [], temp_files: [],
  other_groups_not_shown: { applications: 32, errors: 0 },
};
const links = (n) => n.all((x) => x.tag === "a");
const card = (n, key) => n.all((x) => x.tag === "section" && x.attrs["data-part"] === key)[0];
const draw = () => parts.buildSummary({ kind: "data", data: summary }, route, deps);

const scenarios = {
  notes() {
    const text = (extra) => parts.buildSummary({ kind: "data", data: { ...summary, ...extra } }, route, deps).textContent;
    const plain = text({});
    out.stopped = text({ log_last_read_at: "2026-12-19T02:10:00Z" }).length > plain.length;
    out.uncoded = text({ failed_sign_ins_note: "NOTE-1" }).includes("NOTE-1");
  },
  address() {
    const href = link.pgLogsHref({ server: HARD, hours: 48, end: "2026-12-19T00:00:00Z", application: HARD, user: HARD, database: HARD, sqlstate: "28P01", family: "error" });
    const r = link.pgLogsRoute(href + "&junk=1");
    out.back = { server: r.server, application: r.application, user: r.user, database: r.database, hours: r.hours, end: r.end, junk: r.junk === undefined };
    const p = link.pgLogsReadParams({ ...r, from: "2026-12-18T01:00:00Z", to: "2026-12-18T02:00:00Z" });
    out.params = p;
  },
  clicks() {
    const page = draw();
    const step = links(card(page, "chart")).filter((a) => a.className === "pg-log-step")[1];
    const s = link.pgLogsRoute(step.attrs.href);
    out.stepFrom = s.from;
    out.stepTo = s.to;
    out.stepName = step.attrs["aria-label"];
    const last = links(card(page, "chart")).filter((a) => a.className === "pg-log-step")[2];
    out.lastTo = link.pgLogsRoute(last.attrs.href).to;
    const key = links(card(page, "chart")).filter((a) => a.className !== "pg-log-step")[0];
    out.familyShown = key.textContent;
    out.familyFilter = link.pgLogsRoute(key.attrs.href).family;
    out.familyChip = parts.buildChips({ ...route, family: "lock_wait" }).textContent;
    const row = links(card(page, "errors"))[0];
    out.rowSqlstate = link.pgLogsRoute(row.attrs.href).sqlstate;
  },
  signIns() {
    const row = { user_name: "bob", database: "shop", client_address: null, count: 2 };
    const page = parts.buildSummary({ kind: "data", data: { ...summary, failed_sign_ins: [row] } }, route, deps);
    out.text = card(page, "failed_sign_ins").textContent + parts.buildChips({ ...route, client: link.NO_CLIENT }).textContent;
    out.reads = links(card(page, "failed_sign_ins")).map((a) => link.pgLogsReadParams(link.pgLogsRoute(a.attrs.href)).client || "");
  },
  missingDatabase() {
    /* A row without the flag, as a store of another build answers. */
    const rows = [
      { user_name: "bob", database: "not recorded", database_recorded: false, client_address: null, count: 2 },
      { user_name: "bob", database: "not in the log line", client_address: null, count: 2 },
      { user_name: "bob", database: "not recorded", database_recorded: true, client_address: null, count: 2 },
    ];
    const temps = rows.map((r, i) => ({ statement: i + 1, database: r.database, database_recorded: r.database_recorded, count: 1, bytes: 1 }));
    const page = parts.buildSummary({ kind: "data", data: { ...summary, failed_sign_ins: rows, temp_files: temps } }, route, deps);
    const databases = (key) => links(card(page, key)).map((a) => link.pgLogsRoute(a.attrs.href).database).filter((v) => v != null);
    out.signIns = databases("failed_sign_ins");
    out.tempFiles = databases("temp_files");
  },
  lockWaits() {
    const none = { relation_name: "not recorded", relation_recorded: false, relation_oid: null, database_oid: null };
    const rows = [
      { ...none, relation_name: "<img src=x>", relation_recorded: true, lock_mode: "ShareLock", lock_object: "transaction", count: 4 },
      { ...none, relation_oid: 16384, database_oid: 5, lock_mode: "AccessExclusiveLock", lock_object: "relation", count: 3 },
      { ...none, lock_mode: "ShareLock", lock_object: "transaction", count: 2 },
      { ...none, lock_mode: "ExclusiveLock", lock_object: "advisory lock", count: 1 },
    ];
    const list = card(parts.buildSummary({ kind: "data", data: { ...summary, lock_waits: rows } }, route, deps), "lock_waits");
    out.rows = list.all((n) => n.tag === "tr").slice(1).map((tr) => tr.children.map((td) => td.textContent).join(" | "));
    out.links = links(list).length;
    out.elements = list.all((n) => n.tag === "img").length;
  },
  numbers() {
    const page = parts.buildSummary({ kind: "data", data: {
      ...summary,
      failed_sign_ins: [{ user_name: "bob", database: "app", database_recorded: true, client_address: "10.0.0.1", count: 2 }],
      lock_waits: [{ relation_name: "t", relation_recorded: true, lock_mode: "ShareLock", lock_object: "relation", count: 1 }],
      temp_files: [{ statement: 1, database: "app", database_recorded: true, count: 1, bytes: 1 }],
    } }, route, deps);
    for (const key of ["errors", "applications", "failed_sign_ins", "lock_waits", "temp_files"]) {
      const [head, row] = card(page, key).all((n) => n.tag === "tr");
      const right = (tr) => tr.children.map((c, i) => (/(^| )num( |$)/.test(c.className) ? head.children[i].textContent : null)).filter(Boolean);
      out[key] = { head: right(head).join(), row: right(row).join() };
    }
  },
  scale() {
    const chart = (extra) => card(parts.buildSummary({ kind: "data", data: { ...summary, ...extra } }, route, deps), "chart");
    const part = (c, name) => c.all((x) => x.attrs["data-part"] === name)[0];
    const at = (s, seconds, date = false) => util.axisTime(new Date(s), date, seconds);
    const axisOf = (c) => part(c, "time-axis").children.map((x) => x.textContent);
    /* A window as the service answers it: every step from the start, one event in the first. */
    const range = (start, step, count) => ({
      step_seconds: step, window_start: start, window_end: new Date(Date.parse(start) + step * count * 1000).toISOString(),
      buckets: Array.from({ length: count }, (_, i) => ({ time: new Date(Date.parse(start) + i * step * 1000).toISOString(), counts: i ? {} : { error: 1 } })),
    });
    const plain = chart({});
    out.highest = part(plain, "highest").textContent;
    out.axis = axisOf(plain);
    out.expected = ["2026-12-19T01:00:00Z", "2026-12-19T02:15:00Z", "2026-12-19T03:30:00Z"].map((s) => at(s, false));
    out.shortAxis = axisOf(chart(range("2026-12-19T02:00:00Z", 1, 30)));
    out.shortExpected = ["2026-12-19T02:00:00Z", "2026-12-19T02:00:15Z", "2026-12-19T02:00:30Z"].map((s) => at(s, true));
    out.dayAxis = axisOf(chart(range("2026-12-19T12:00:00Z", 900, 96)));
    out.dayExpected = ["2026-12-19T12:00:00Z", "2026-12-20T00:00:00Z", "2026-12-20T12:00:00Z"].map((s) => at(s, false, true));
    const oneBar = chart(range("2026-12-19T02:00:00Z", 1, 1));
    out.oneAxis = axisOf(oneBar);
    out.oneExpected = [at("2026-12-19T02:00:00Z", true), "", at("2026-12-19T02:00:01Z", true)];
    out.lateAxis = axisOf(chart(range("2026-12-19T02:00:00.700Z", 1, 1)));
    out.one = part(oneBar, "highest").textContent;
    out.oneName = links(oneBar)[0].attrs["aria-label"];
    out.noEvents = !!chart({ buckets: [{ time: "2026-12-19T02:00:00Z", counts: {} }] });
  },
  scrollBoxes() {
    const watched = [];
    globalThis.ResizeObserver = class { constructor(fn) { this.fn = fn; } observe(n) { watched.push([n, this.fn]); } disconnect() {} };
    const box = card(draw(), "applications").all((n) => n.className === "table-wrap")[0];
    const measure = (content) => {
      Object.assign(box, { clientWidth: 100, clientHeight: 100, scrollHeight: 100, scrollWidth: content });
      watched.filter(([n]) => n === box).forEach(([, fn]) => fn([]));
      return { stop: box.attrs.tabindex ?? null, role: box.attrs.role ?? null, name: box.attrs["aria-label"] ?? null };
    };
    out.wide = measure(300);
    out.fits = measure(100);
  },
  lists() {
    const page = draw();
    const apps = card(page, "applications");
    out.links = links(apps).map((a) => a.textContent);
    out.text = apps.textContent;
    out.elements = apps.all((n) => n.tag === "img").length;
    out.users = !!card(page, "users");
    const users = [{ user_name: "carol", recorded: true, count: 1, errors: 0 }];
    const withUser = parts.buildSummary({ kind: "data", data: { ...summary, users } }, route, deps);
    out.userLinks = links(card(withUser, "users")).map((a) => a.textContent);
  },
  unwatched() {
    const filtered = { ...route, user: "app" };
    const answer = (hints) => ({ kind: "empty", status: "empty", message: "No log event was stored.", hints });
    const say = (hints) => parts.buildEvents(answer(hints), filtered).textContent;
    out.held = say({ window_truncated: false });
    out.cut = say({ window_truncated: true, truncation_note: "Nothing watched 01:00 to 02:00." });
  },
  async stale() {
    const summaryHost = new FakeNode("div");
    const eventsHost = new FakeNode("div");
    const pending = [];
    let current = 1;
    const read = (tool) => new Promise((resolve) => pending.push({ tool, resolve }));
    const answer = (name) => ({ kind: "empty", status: "empty", message: name });
    const first = parts.fillPgLogs(summaryHost, eventsHost, route, { ...deps, read }, () => current === 1);
    current = 2;
    const second = parts.fillPgLogs(summaryHost, eventsHost, route, { ...deps, read }, () => current === 2);
    pending[2].resolve(answer("new summary"));
    pending[3].resolve(answer("new events"));
    await second;
    pending[0].resolve(answer("old summary"));
    pending[1].resolve(answer("old events"));
    await first;
    out.summary = summaryHost.textContent;
    out.events = eventsHost.textContent;
  },
};

await scenarios[process.argv[3]]();
console.log(JSON.stringify(out));
