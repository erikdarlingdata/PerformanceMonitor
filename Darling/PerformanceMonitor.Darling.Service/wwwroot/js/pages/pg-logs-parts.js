/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12817: the body of the PostgreSQL log page, drawn from get_pg_log_summary and get_pg_log_events. It takes its reads and colors
   through `deps`, so it draws without the chart module. Log text reaches the page as text only. */

import { el, mount, namedWhenScrolling, errorStrip, emptyStrip, replyStrip, claimBlockedBy, claimStrip, noticeStrip, loadingStrip, windowFloorStrip, fmtInt, fmtMs, fmtBytes, localTime, axisTime, parseUtc } from "../util.js";
import { PG_LOG_FILTERS, NO_CLIENT, pgLogsHref, pgLogsReadParams } from "./pg-logs-link.js";
import { logFamilyWord } from "../pg-grid-text.js";

const CHIP_LABELS = { family: "Family", sqlstate: "SQLSTATE", application: "Application", user: "User", database: "Database", client: "Client" };
const EVENT_LIMIT = 200;
/* The text for a missing value, the same words as the reply's (#13181). Links go by the reply's flags, never by this text. */
const NOT_RECORDED = "not recorded";

const txt = (v) => (v == null || v === "" ? "—" : String(v));
const when = (v) => (v ? localTime(v) : "—");
const node = (v) => document.createTextNode(String(v));

/** A link to the page with `changes` laid over the current address. */
const filterLink = (route, changes, label, name) =>
  el("a", { href: pgLogsHref({ ...route, ...changes }), "aria-label": name, title: name }, [String(label)]);

const chipValue = (k, v) => (k === "family" ? logFamilyWord(v) : k === "client" && v === NO_CLIENT ? NOT_RECORDED : v);

/** The active filters, each with a remove link. The time step shows as one chip. */
export function buildChips(route) {
  const chips = [];
  const chip = (label, changes) =>
    chips.push(el("a", { class: "chip on", href: pgLogsHref({ ...route, ...changes }), "aria-label": "Remove filter " + label, title: "Remove this filter" }, [label + " ×"]));
  if (route.from || route.to) chip("Time " + when(route.from) + " to " + when(route.to), { from: null, to: null });
  for (const k of PG_LOG_FILTERS) if (route[k]) chip(CHIP_LABELS[k] + ": " + chipValue(k, route[k]), { [k]: null });
  return chips.length ? el("div", { class: "chip-row", "data-part": "chips" }, chips) : null;
}

const eventCount = (n) => fmtInt(n) + (n === 1 ? " event" : " events");

/** The start, middle and end of the chart's window as text below the bars (#13181), in the charts' own time format. */
function timeAxis(start, end) {
  if (!start || !end) return null;
  const from = start.getTime();
  const span = end.getTime() - from;
  const withDate = start.toDateString() !== end.toDateString();
  /* A window under two minutes would repeat a minute, and one across a clock change an hour. */
  const label = (t) => axisTime(new Date(t), withDate, span < 120000, start.getTimezoneOffset() !== end.getTimezoneOffset());
  /* A window of a second or two can give two places the same label: the middle gives way first. */
  const [first, middle, last] = [from, from + span / 2, from + span].map(label);
  const cell = (text, align) => el("span", { style: "text-align:" + align, text });
  return el("div", { class: "muted", "data-part": "time-axis", style: "display:grid;grid-template-columns:1fr auto 1fr;gap:0.5rem;margin:0.25rem 0 0.5rem" }, [
    cell(first, "left"),
    cell(middle === first || middle === last ? "" : middle, "center"),
    cell(last === first ? "" : last, "right"),
  ]);
}

/** Events over time, one link per time step, stacked by family. A step's link narrows the page to it. */
export function buildChart(d, route, deps) {
  const buckets = Array.isArray(d.buckets) ? d.buckets : [];
  const families = (Array.isArray(d.families) ? d.families : []).map((f) => f.family);
  const total = (b) => families.reduce((n, f) => n + (Number(b.counts && b.counts[f]) || 0), 0);
  const top = buckets.reduce((m, b) => Math.max(m, total(b)), 0);
  if (!top) return null;
  const stepMs = (Number(d.step_seconds) || 0) * 1000;
  /* The last step can pass the window's end, and the reads refuse an end that is later than now. */
  const windowEnd = parseUtc(d.window_end);
  const bars = buckets.map((b) => {
    const start = parseUtc(b.time);
    const n = total(b);
    const counted = families.filter((f) => b.counts && b.counts[f]);
    const name = localTime(b.time) + ", " + eventCount(n) + (counted.length ? ": " + counted.map((f) => logFamilyWord(f) + " " + fmtInt(b.counts[f])).join(", ") : "");
    const stepEnd = start ? start.getTime() + stepMs : null;
    const to = start ? new Date(windowEnd ? Math.min(stepEnd, windowEnd.getTime()) : stepEnd).toISOString() : null;
    return el(
      "a",
      {
        class: "pg-log-step",
        href: pgLogsHref({ ...route, from: start ? start.toISOString() : null, to }),
        "aria-label": name,
        title: name,
        style: "flex:1 1 0;min-width:1px;height:120px;display:flex;flex-direction:column-reverse",
      },
      counted.map((f) => el("span", { style: "display:block;height:" + ((100 * b.counts[f]) / top).toFixed(2) + "%;background:" + deps.color(families.indexOf(f)) }))
    );
  });
  const key = families.map((f, i) =>
    el("span", { style: "margin-right:1rem" }, [el("span", { style: "display:inline-block;width:0.7rem;height:0.7rem;margin-right:0.3rem;background:" + deps.color(i) }), filterLink(route, { family: f }, logFamilyWord(f), "Show only " + logFamilyWord(f) + " events")])
  );
  return el("section", { class: "card", "data-part": "chart" }, [
    el("h3", { class: "section-title", text: "Events Over Time" }),
    el("div", { class: "muted", "data-part": "highest", text: "Highest bar: " + eventCount(top) }),
    el("div", { style: "display:flex;align-items:flex-end;gap:1px" }, bars),
    timeAxis(parseUtc(d.window_start) || parseUtc(buckets[0].time), windowEnd),
    el("div", {}, key),
  ]);
}

/* A row's value links to its filter only when it was recorded: the read has no filter for a missing value. */
const linkCell = (route, changes, value, name, present) => (present ? filterLink(route, changes, value, name) : node(value));
/* A sign-in row counts one client, or the lines with none recorded. */
const clientOf = (r) => r.client_address ?? NO_CLIENT;

/* #13193: the table's name, else its number. A wait on a transaction can be for a row of a table the log did not name. */
const lockRelation = (r) =>
  r.relation_recorded ? r.relation_name : r.relation_oid != null ? r.relation_oid + " of database " + r.database_oid : !r.lock_object || r.lock_object === "transaction" ? NOT_RECORDED : "—";

function listSpecs(d, route) {
  const named = (key, filter, label, nameOf = (r) => r.name) => ({
    key,
    title: label + "s",
    columns: [
      { label, cell: (r) => linkCell(route, { [filter]: nameOf(r) }, nameOf(r), "Filter to " + filter + " " + nameOf(r), r.recorded) },
      { label: "Events", num: true, cell: (r) => node(fmtInt(r.count)) },
      { label: "Errors", num: true, error: (r) => r.errors > 0, cell: (r) => node(fmtInt(r.errors)) },
    ],
  });
  return [
    {
      key: "errors",
      title: "Errors",
      wide: true,
      columns: [
        { label: "SQLSTATE", error: () => true, cell: (r) => linkCell(route, { sqlstate: r.sqlstate }, r.sqlstate, "Filter to SQLSTATE " + r.sqlstate, r.recorded) },
        { label: "Example", wrap: true, cell: (r) => node(txt(r.example_message)) },
        { label: "Events", num: true, cell: (r) => node(fmtInt(r.count)) },
        { label: "Databases", num: true, cell: (r) => node(fmtInt(r.databases)) },
        { label: "Last", cell: (r) => node(when(r.last)) },
      ],
    },
    named("applications", "application", "Application"),
    named("users", "user", "User", (r) => r.user_name ?? NOT_RECORDED),
    named("databases", "database", "Database"),
    {
      key: "failed_sign_ins",
      title: "Failed Sign-Ins",
      wide: true,
      columns: [
        {
          label: "User",
          cell: (r) =>
            linkCell(route, { user: r.user_name ?? route.user, database: r.database_recorded ? r.database : route.database, client: clientOf(r) }, r.user_name ?? NOT_RECORDED, "Filter to user " + r.user_name + " and this client", r.user_name != null),
        },
        { label: "Database", cell: (r) => node(txt(r.database)) },
        { label: "Client", cell: (r) => filterLink(route, { client: clientOf(r) }, r.client_address ?? NOT_RECORDED, r.client_address != null ? "Filter to client " + r.client_address : "Filter to lines with no recorded client") },
        { label: "Events", num: true, error: () => true, cell: (r) => node(fmtInt(r.count)) },
        { label: "Last", cell: (r) => node(when(r.last)) },
      ],
    },
    {
      key: "lock_waits",
      title: "Lock Waits",
      columns: [
        { label: "Lock", cell: (r) => node(r.lock_mode ?? NOT_RECORDED) },
        { label: "Waited For", wrap: true, cell: (r) => node(r.lock_object ?? NOT_RECORDED) },
        { label: "Relation", wrap: true, cell: (r) => node(lockRelation(r)) },
        { label: "Events", num: true, cell: (r) => node(fmtInt(r.count)) },
      ],
    },
    {
      key: "temp_files",
      title: "Temp Files by Statement",
      columns: [
        { label: "#", cell: (r) => node(r.statement) },
        { label: "Database", cell: (r) => linkCell(route, { database: r.database }, r.database, "Filter to database " + r.database, r.database_recorded) },
        { label: "Files", num: true, cell: (r) => node(fmtInt(r.count)) },
        { label: "Size", num: true, cell: (r) => node(r.bytes == null ? "—" : fmtBytes(r.bytes)) },
      ],
    },
  ];
}

function table(name, columns, rows) {
  const wrap = el("div", { class: "table-wrap" }, [
    el("table", { class: "data" }, [
      el("thead", {}, [el("tr", {}, columns.map((c) => el("th", { class: c.num ? "num" : null, text: c.label })))]),
      el("tbody", {}, rows.map((row) => el("tr", {}, columns.map((c) => {
        /* A count of zero errors is not drawn in the error color. */
        const isError = c.error ? c.error(row) : false;
        return el("td", { class: [c.wrap && "wrap", c.num && "num", isError && "error-text"].filter(Boolean).join(" ") || null }, [c.cell(row)]);
      })))),
    ]),
  ]);
  return namedWhenScrolling(wrap, name);
}

/** The strip that says when the log was last read, when that is too long before the end of the range. */
const lastReadStrip = (d) => (d.log_last_read_at ? noticeStrip("Log last read " + when(d.log_last_read_at) + ". Later events are missing.") : null);

/** The top lists. A list with no row is left out, and a cut one says "10 of 34". */
export function buildLists(d, route) {
  const cut = d.other_groups_not_shown || {};
  const cards = listSpecs(d, route)
    .filter((s) => Array.isArray(d[s.key]) && d[s.key].length)
    .map((s) => {
      const rows = d[s.key];
      const extra = Number(cut[s.key]) || 0;
      return el("section", { class: "card", "data-part": s.key, style: s.wide ? "grid-column:1/-1" : null }, [
        el("h3", { class: "section-title", text: s.title }),
        extra > 0 ? el("div", { class: "muted", text: rows.length + " of " + (rows.length + extra) }) : null,
        table(s.title, s.columns, rows),
      ]);
    });
  const av = d.autovacuum || {};
  const checkpoints = d.checkpoints ? Number(d.checkpoints.count) || 0 : 0;
  if (checkpoints || av.runs) {
    cards.push(
      el("section", { class: "card", "data-part": "maintenance" }, [
        el("h3", { class: "section-title", text: "Maintenance" }),
        checkpoints ? el("div", {}, ["Checkpoints: " + fmtInt(checkpoints)]) : null,
        av.runs ? el("div", {}, ["Autovacuum runs: " + fmtInt(av.runs) + (av.duration_ms == null ? "" : ", " + fmtMs(av.duration_ms))]) : null,
      ])
    );
  }
  return cards.length ? el("div", { style: "display:grid;grid-template-columns:repeat(auto-fit,minmax(20rem,1fr));gap:0.75rem" }, cards) : null;
}

/** The strip for an answer that is not data: the page's own words for a filtered empty window, else the service's. */
function statusStrip(res, route) {
  if (res.kind === "error") return errorStrip(res.message);
  const filtered = route.from || route.to || PG_LOG_FILTERS.some((k) => route[k]);
  if (res.status === "empty" && filtered) {
    const claim = claimBlockedBy(res);
    return claim ? claimStrip(claim) : emptyStrip("No event matches the filters.");
  }
  if (res.status === "precondition" || res.status === "unavailable") return noticeStrip(res.message);
  return replyStrip(res, "No log event in this window.");
}

export function buildSummary(res, route, deps) {
  if (res.kind !== "data" || !res.data) return statusStrip(res, route);
  const d = res.data;
  return el("div", { style: "display:grid;grid-template-columns:minmax(0,1fr);gap:0.75rem;margin-bottom:0.75rem" }, [
    windowFloorStrip(d, { viz: "table" }),
    lastReadStrip(d),
    d.failed_sign_ins_note ? noticeStrip(d.failed_sign_ins_note) : null,
    d.collector_cap_note ? noticeStrip(d.collector_cap_note) : null,
    buildChart(d, route, deps),
    buildLists(d, route),
  ]);
}

const EVENT_COLUMNS = [
  { label: "When", cell: (r) => node(when(r.occurred_at)) },
  { label: "Family", cell: (r) => node(txt(logFamilyWord(r.family))) },
  { label: "Severity", cell: (r) => node(txt(r.severity)) },
  { label: "SQLSTATE", cell: (r) => node(txt(r.sqlstate)) },
  { label: "Message", wrap: true, cell: (r) => node(txt(r.message)) },
  { label: "Database", cell: (r) => node(txt(r.database_name)) },
  { label: "User", cell: (r) => node(txt(r.user_name)) },
  { label: "Application", cell: (r) => node(txt(r.application_name)) },
  { label: "Client", cell: (r) => node(txt(r.client_address)) },
  { label: "PID", cell: (r) => node(txt(r.pid)) },
  { label: "Detail", key: "detail", wrap: true, cell: (r) => node(txt(r.detail)) },
  { label: "Context", key: "context", wrap: true, cell: (r) => node(txt(r.context)) },
];

export function buildEvents(res, route) {
  if (res.kind !== "data" || !res.data) return statusStrip(res, route);
  const d = res.data;
  const rows = Array.isArray(d.events) ? d.events : [];
  const total = Number(d.total_events) || rows.length;
  return el("section", { class: "card", "data-part": "events" }, [
    el("h3", { class: "section-title", text: "Events" }),
    total > rows.length ? el("div", { class: "muted", title: "Newest first", text: fmtInt(rows.length) + " of " + fmtInt(total) }) : null,
    windowFloorStrip(d, { viz: "table" }),
    lastReadStrip(d),
    /* Detail and Context show only when a line has one. */
    table("Events", EVENT_COLUMNS.filter((c) => !c.key || rows.some((r) => r[c.key])), rows),
  ]);
}

/**
 * Reads the summary and the events side by side, each into its own host with its own loading and error state. `isCurrent`
 * answers false once a later load started, and an older answer is then dropped.
 */
export function fillPgLogs(summaryHost, eventsHost, route, deps, isCurrent) {
  const one = async (host, tool, params, draw) => {
    mount(host, loadingStrip("Loading…"));
    const res = await deps.read(tool, params);
    if (isCurrent() && res.kind !== "aborted") mount(host, draw(res));
  };
  const p = pgLogsReadParams(route);
  return Promise.all([
    one(summaryHost, "get_pg_log_summary", p, (res) => buildSummary(res, route, deps)),
    one(eventsHost, "get_pg_log_events", { ...p, limit: EVENT_LIMIT }, (res) => buildEvents(res, route)),
  ]);
}
