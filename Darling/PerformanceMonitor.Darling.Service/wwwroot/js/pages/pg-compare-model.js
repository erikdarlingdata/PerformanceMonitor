/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12810: the pure half of #/pg-compare, without page code so a test can run it. The page (pg-compare.js) makes the reads,
   and it and the Markdown show the same section objects, so both have the same rows in the same order.
   A cell is a string, {v, from, change} (a later value and the earlier one) or {v, more} (cut text and the whole of it). */
import { fmtBytes, fmtInt, fmtMs, fmtNum } from "../util.js";

const HOUR = 3600000;

export const WITH_OPTIONS = [
  { value: "previous", label: "Previous period", shiftHours: 0 },
  { value: "yesterday", label: "Yesterday", shiftHours: 24 },
  { value: "lastweek", label: "Last week", shiftHours: 168 },
];

export const ROW_CAP = 20;
export const QUERY_TEXT_CAP = 200;

export function clampHours(h) {
  const n = Math.round(Number(h));
  return Number.isFinite(n) ? Math.min(24, Math.max(1, n)) : 1;
}

/** The address's query string, as the page's state. `end` is null when the address names none. */
export function parseCompareQuery(query) {
  const p = new URLSearchParams(String(query || ""));
  const end = Date.parse(p.get("end") || "");
  const w = p.get("with");
  return {
    server: p.get("server") || "",
    end: Number.isFinite(end) ? new Date(end).toISOString() : null,
    hours: clampHours(p.get("hours") || 1),
    with: WITH_OPTIONS.some((o) => o.value === w) ? w : "previous",
  };
}

export function compareQueryRoute(hash) {
  const h = String(hash == null ? "" : hash);
  if (h !== "#/pg-compare" && !h.startsWith("#/pg-compare?")) return null;
  const q = h.indexOf("?");
  return { name: "pgCompare", ...parseCompareQuery(q >= 0 ? h.slice(q + 1) : "") };
}

export function compareHref(state) {
  const p = new URLSearchParams({ server: state.server });
  if (state.end) p.set("end", state.end);
  p.set("hours", String(clampHours(state.hours)));
  p.set("with", state.with || "previous");
  return "#/pg-compare?" + p.toString();
}

/** The two periods, equal in length and disjoint: "previous" ends where the later one starts. */
export function periods(endMs, hours, withPick) {
  const span = clampHours(hours) * HOUR;
  const option = WITH_OPTIONS.find((o) => o.value === withPick) || WITH_OPTIONS[0];
  const shift = option.shiftHours ? option.shiftHours * HOUR : span;
  return {
    later: { startMs: endMs - span, endMs },
    earlier: { startMs: endMs - span - shift, endMs: endMs - shift },
  };
}

/* get_pg_io_stats answers "nothing found" and "not measured" without a message, so the page's fetch layer hands them over as data. */
function asEmpty(res) {
  const d = res && res.kind === "data" ? res.data : null;
  const nothing = d && (d.status === "empty" || d.status === "unavailable") && typeof d.finding === "string";
  return nothing ? { ...res, kind: "empty", status: d.status, message: d.finding, hints: d.hints } : res;
}

/* One side of a section: the read's result as ok / partly / why not. */
export function sideOf(reply) {
  const res = asEmpty(reply);
  if (res && res.kind === "data" && res.data) {
    return { ok: true, data: res.data, partial: res.data.window_truncated === true || !!res.keptHours };
  }
  const why = res && res.message ? String(res.message).replace(/\s+/g, " ").trim() : "no data";
  return { ok: false, why, status: res && res.kind === "empty" ? res.status : "error", watched: watchedAndEmpty(res) };
}

/* True only when the reply itself says that the whole window was collected, so its "nothing found" is a measured zero. */
function watchedAndEmpty(res) {
  if (!res || res.kind !== "empty" || res.status !== "empty" || res.notHeld || res.keptHours) return false;
  if (res.data && res.data.collected_through_note) return false;
  const hints = res.hints || {};
  return hints.window_truncated === false && (hints.window_state == null || hints.window_state === "all_clear");
}

function cut(s, max) {
  const t = String(s ?? "");
  return t.length > max ? t.slice(0, max) + "..." : t;
}

const num = (v) => (typeof v === "number" && Number.isFinite(v) ? v : null);
const add = (a, b) => (b == null ? a : (a == null ? 0 : a) + b);
const dash = "—";

const percent = (v) => (v == null ? dash : fmtNum(v, 1) + "%");
const seconds = (v) => fmtMs(v == null ? null : v * 1000);

/** The change in words: "same", "about the same" (rounds to 0.0), "new" (from zero, unless a status says so) or a percent. */
export function changeWord(from, to, sayNew = true) {
  if (from == null || to == null) return "";
  if (from === to) return "same";
  if (from === 0) return sayNew ? "new" : "";
  const pct = ((to - from) / Math.abs(from)) * 100;
  if (Number(pct.toFixed(1)) === 0) return "about the same";
  return (pct > 0 ? "+" : "") + pct.toLocaleString(undefined, { maximumFractionDigits: 1 }) + "%";
}

const emptyPair = (p) => !p.from && !p.to;
const size = (p) => (p ? Math.abs((p.to ?? 0) - (p.from ?? 0)) : 0);

/* Matches the two periods' rows on `keyOf`. `sums` are added per key, and a column with `of` is made from the sums. A row missing
   from a whole list is 0, but unknown where `cutList` says the list was cut, in a made column, or in one that period did not measure.
   A row with nothing in both periods is left out. Biggest difference first. */
export function matchRows(earlierRows, laterRows, spec, cutList = {}) {
  const gather = (rows) => {
    const map = new Map();
    for (const r of Array.isArray(rows) ? rows : []) {
      if (!r || typeof r !== "object") continue;
      const id = JSON.stringify(spec.keyOf(r).map((v) => v ?? null));
      let a = map.get(id);
      if (!a) map.set(id, (a = { label: spec.labelOf(r), totals: {} }));
      for (const s of spec.sums) a.totals[s] = add(a.totals[s] ?? null, num(r[s]));
    }
    return map;
  };
  const before = gather(earlierRows);
  const after = gather(laterRows);
  const valueOf = (side, c) => (c.of ? c.of(side.totals) : side.totals[c.id] ?? null);
  const measuredIn = (map) => spec.columns.map((c) => map.size === 0 || [...map.values()].some((r) => valueOf(r, c) != null));
  const measured = { before: measuredIn(before), after: measuredIn(after) };
  const out = [];
  for (const id of new Set([...after.keys(), ...before.keys()])) {
    const b = before.get(id);
    const a = after.get(id);
    const figures = spec.columns.map((c, i) => {
      const read = (side, other, wasCut, known) => {
        if (side) return valueOf(side, c);
        return c.of || wasCut || !known || valueOf(other, c) == null ? null : 0;
      };
      return { from: read(b, a, cutList.earlier, measured.before[i]), to: read(a, b, cutList.later, measured.after[i]) };
    });
    if (figures.every(emptyPair)) continue;
    const below = "below top " + spec.limit;
    const mark = !b ? (cutList.earlier ? below : "new") : !a ? (cutList.later ? below : "gone") : "";
    out.push({ label: (a || b).label, mark, figures });
  }
  return out.sort((x, y) => size(y.figures[0]) - size(x.figures[0]));
}

/* A section of metric rows: each measure's two values, the biggest percent change first ("new" before every percent). */
export function measureRows(measures) {
  const weight = (m) => (m.from === 0 ? (m.to ? Infinity : 0) : m.from == null || m.to == null ? -1 : Math.abs((m.to - m.from) / m.from));
  return measures
    .filter((m) => !emptyPair(m))
    .sort((x, y) => (weight(x) === weight(y) ? 0 : weight(y) > weight(x) ? 1 : -1))
    .map((m) => {
      const format = m.format || fmtInt;
      return [m.label, format(m.from), format(m.to), changeWord(m.from, m.to) || dash];
    });
}

function sumOf(rows, field) {
  let t = null;
  for (const r of rows || []) t = add(t, num(r && r[field]));
  return t;
}

function activityTotals(d) {
  const rows = d.databases || [];
  const commit = sumOf(rows, "xact_commit");
  const rollback = sumOf(rows, "xact_rollback");
  const hit = sumOf(rows, "blks_hit");
  const read = sumOf(rows, "blks_read");
  return {
    "Transactions": add(commit, rollback),
    "Rows returned": sumOf(rows, "tup_returned"),
    "Rows fetched": sumOf(rows, "tup_fetched"),
    "Rows inserted": sumOf(rows, "tup_inserted"),
    "Rows updated": sumOf(rows, "tup_updated"),
    "Rows deleted": sumOf(rows, "tup_deleted"),
    "Temp files written": num(d.total_temp_bytes) ?? sumOf(rows, "temp_bytes"),
    "Cache hit": hit + read > 0 ? Math.round((hit / (hit + read)) * 1000) / 10 : null,
    "Deadlocks": num(d.total_deadlocks) ?? sumOf(rows, "deadlocks"),
  };
}

const WRITE_FIELDS = [
  ["Timed checkpoints", "checkpoints_timed"],
  ["Requested checkpoints", "checkpoints_requested"],
  ["Checkpoint write time", "checkpoint_write_time_ms", fmtMs],
  ["Checkpoint sync time", "checkpoint_sync_time_ms", fmtMs],
  ["Checkpoint buffers", "buffers_written_checkpoint"],
  ["Background writer buffers", "buffers_clean"],
  ["WAL written", "wal_bytes", fmtBytes],
  ["WAL records", "wal_records"],
  ["WAL full page images", "wal_fpi"],
];

/* The most runs get_pg_autovacuum_workers returns in longest_runs. */
const LONGEST_RUNS = 5;
const longestRuns = (side) => side.data.window?.longest_runs || [];
const runsMayBeCut = (side) => longestRuns(side).length >= LONGEST_RUNS;
const runLabel = (r) => "Longest run: " + (r.database ?? "?") + "." + (r.relation ?? "?");

/* One line per period where a run of the other period may rank below the ones read. */
function runNotes(e, l) {
  const lacks = (side, other) => {
    const held = new Set(longestRuns(side).map(runLabel));
    return runsMayBeCut(side) && longestRuns(other).some((r) => !held.has(runLabel(r)));
  };
  return [["Earlier", e, l], ["Later", l, e]]
    .map(([name, side, other]) => (lacks(side, other) ? name + " period: only the " + LONGEST_RUNS + " longest runs are read, a dash is a run not among them." : null));
}

function vacuumTotals(d) {
  const w = d.window || {};
  const share = num(w.saturated_share);
  const out = {
    "Peak workers": num(w.peak_workers),
    "All workers busy, share of samples": share == null ? null : Math.round(share * 1000) / 10,
  };
  for (const r of w.longest_runs || []) {
    const label = runLabel(r);
    const ran = num(r.running_seconds);
    out[label] = ran == null ? out[label] ?? null : Math.max(out[label] ?? 0, ran);
  }
  return out;
}

const FORMATS = { "Temp files written": fmtBytes, "Cache hit": percent, "All workers busy, share of samples": percent };
const formatOf = (label) => (label.startsWith("Longest run") ? seconds : FORMATS[label] || fmtInt);

/* Two {label: value} objects as measures. A label that only one side has is `absent.earlier` or `absent.later` on the other. */
function pair(before, after, absent = {}) {
  const gap = (side, label, none) => (label in side ? side[label] : none ?? null);
  return [...new Set([...Object.keys(after), ...Object.keys(before)])]
    .map((label) => ({ label, from: gap(before, label, absent.earlier), to: gap(after, label, absent.later), format: formatOf(label) }));
}

/* One line per period whose list was cut, so the row count under the table does not read as every row. */
const cutNotes = (limit) => (e, l) => [["Earlier", e], ["Later", l]]
  .map(([name, side]) => (side.data.truncated === true ? name + " period: only the top " + limit + " rows were read." : null));

const resetNotes = (e, l) => [["Earlier", e], ["Later", l]]
  .map(([name, side]) => ((side.data.databases || []).some((r) => r && r.counters_were_reset === true)
    ? name + " period: statistics were reset, so its totals are lower bounds." : null));

/* A statement cut for its cell keeps the whole text in `more`. */
function queryCell(r, prefix = "") {
  const text = r.query_text || "queryid " + r.queryid;
  const v = prefix + cut(text, QUERY_TEXT_CAP);
  return text.length > QUERY_TEXT_CAP ? { v, more: prefix + text } : v;
}
const queryLabel = (r) => queryCell(r, (r.database_name ?? "") + ": ");

/* A matched figure: the later value, and the earlier one with the change. */
function figureCell(f, format) {
  if (f.from == null && f.to == null) return dash;
  return { v: format(f.to), from: format(f.from), change: changeWord(f.from, f.to, false) };
}

function matched(earlierRows, laterRows, earlier, later, spec) {
  const cutList = { earlier: earlier.data.truncated === true, later: later.data.truncated === true };
  return matchRows(earlierRows, laterRows, spec, cutList)
    .map((r) => [r.label, r.mark, ...r.figures.map((f, i) => figureCell(f, spec.columns[i].format || fmtInt))]);
}

/* The queryids the top query lists hold under more than one database. A captured plan carries no database, so these mix. */
export function sharedQueryIds(...lists) {
  const seen = new Map();
  for (const r of lists.flatMap((l) => l || [])) {
    const id = String(r.queryid);
    if (!seen.has(id)) seen.set(id, new Set());
    seen.get(id).add(r.database_name);
  }
  return new Set([...seen].filter(([, databases]) => databases.size > 1).map(([id]) => id));
}

/* Queries that ran under a plan shape in the later period which the earlier one did not hold. A generic plan is an estimate that never ran. */
export function planChanges(earlierPlans, laterPlans, mixed = new Set()) {
  const byQuery = (rows) => {
    const map = new Map();
    for (const r of rows || []) {
      if (!r || r.plan_hash == null || r.plan_source === "generic") continue;
      const id = String(r.queryid);
      let q = map.get(id);
      if (!q) map.set(id, (q = { label: queryCell(r), hashes: new Set(), ms: 0 }));
      q.hashes.add(String(r.plan_hash));
      q.ms += num(r.total_duration_ms) || 0;
    }
    return map;
  };
  const before = byQuery(earlierPlans);
  const changed = [];
  for (const [id, q] of byQuery(laterPlans)) {
    const b = before.get(id);
    if (!mixed.has(id) && b && [...q.hashes].some((h) => !b.hashes.has(h))) {
      changed.push({ ms: q.ms, row: [q.label, [...b.hashes].join(" "), [...q.hashes].join(" ")] });
    }
  }
  return changed.sort((x, y) => y.ms - x.ms).map((c) => c.row);
}

const count = (id) => ({ id });
const duration = (id) => ({ id, format: fmtMs });
const MEASURE_HEADERS = ["Measure", "Earlier", "Later", "Change"];

/* The two-sided sections: the read each makes, and the table made from two good sides. `zero` is the reply that a watched
   period with nothing in it stands for. A read whose empty reply measures nothing has none. */
export const SECTIONS = [
  {
    id: "activity", title: "Activity", read: "get_pg_database_stats", limit: 1000,
    headers: MEASURE_HEADERS, textColumns: 1,
    zero: { databases: [{ xact_commit: 0, xact_rollback: 0, blks_hit: 0, blks_read: 0 }], total_temp_bytes: 0, total_deadlocks: 0 },
    rows: (e, l) => measureRows(pair(activityTotals(e.data), activityTotals(l.data))),
    note: (e, l) => [...cutNotes(1000)(e, l), ...resetNotes(e, l)],
  },
  {
    id: "queries", title: "Top queries", read: "get_pg_top_queries", limit: 100,
    headers: ["Query", "Status", "Total time", "Calls", "Time per call"], textColumns: 2, note: cutNotes(100),
    rows: (e, l) => matched(e.data.queries, l.data.queries, e, l, {
      limit: 100, keyOf: (r) => [r.database_name, r.queryid], labelOf: queryLabel, sums: ["total_exec_time_ms", "calls"],
      columns: [duration("total_exec_time_ms"), count("calls"), { of: (t) => (t.calls > 0 && t.total_exec_time_ms != null ? t.total_exec_time_ms / t.calls : null), format: fmtMs }],
    }),
  },
  {
    id: "waits", title: "Waits", read: "get_pg_wait_stats", limit: 100,
    headers: ["Wait", "Status", "Wait time", "Waits"], textColumns: 2, note: cutNotes(100),
    rows: (e, l) => matched(e.data.waits, l.data.waits, e, l, {
      limit: 100, keyOf: (r) => [r.wait_type, r.wait_event], labelOf: (r) => r.wait_type + ": " + r.wait_event,
      sums: ["total_wait_time_ms", "waits"], columns: [duration("total_wait_time_ms"), count("waits")],
    }),
  },
  {
    id: "io", title: "I/O", read: "get_pg_io_stats", limit: 100,
    headers: ["Source", "Status", "Reads", "Read time", "Writes"], textColumns: 2, zero: { combinations: [] }, note: cutNotes(100),
    rows: (e, l) => matched(e.data.combinations, l.data.combinations, e, l, {
      limit: 100, keyOf: (r) => [r.backend_type, r.object_type, r.context], labelOf: (r) => [r.backend_type, r.object_type, r.context].join(", "),
      sums: ["reads", "read_time_ms", "writes"], columns: [count("reads"), duration("read_time_ms"), count("writes")],
    }),
  },
  {
    id: "writes", title: "Checkpoints and WAL", read: "get_pg_write_stats",
    headers: MEASURE_HEADERS, textColumns: 1,
    rows: (e, l) => measureRows(WRITE_FIELDS.map(([label, f, format]) => ({ label, from: num(e.data[f]), to: num(l.data[f]), format }))),
  },
  {
    id: "vacuum", title: "Autovacuum", read: "get_pg_autovacuum_workers",
    headers: MEASURE_HEADERS, textColumns: 1,
    zero: { window: { peak_workers: 0, saturated_share: 0, longest_runs: [] } },
    rows: (e, l) => measureRows(pair(vacuumTotals(e.data), vacuumTotals(l.data), { earlier: runsMayBeCut(e) ? null : 0, later: runsMayBeCut(l) ? null : 0 })),
    note: runNotes,
  },
  {
    id: "plans", title: "Changed plans", read: "get_pg_plans", limit: 100, none: "No plan was captured",
    headers: ["Query", "Earlier plans", "Later plans"],
    rows: (e, l, mixed) => planChanges(e.data.plans, l.data.plans, mixed),
    note: (e, l, mixed) => [
      mixed && mixed.size ? "Queries in more than one database are left out." : null,
      e.data.truncated ? "Earlier period: only the top 100 plans were read, so a later plan may not be new." : null,
      l.data.truncated ? "Later period: only the top 100 plans were read, so a changed plan can be missing." : null,
    ],
  },
];

/* The waits of a server without measured wait totals: the sampled read, one row per wait and query, added up per wait. */
const sampledMs = (rows) => (rows || []).map((r) => {
  const s = num(r.session_seconds);
  return { ...r, ms: num(r.estimated_wait_ms) ?? (s == null ? null : s * 1000) };
});

export const SAMPLED_WAITS = {
  id: "waits", title: "Waits", read: "get_pg_wait_sampling", limit: 1000,
  headers: ["Wait", "Status", "Sampled wait time (estimate)"], textColumns: 2, zero: { waits: [] },
  rows: (e, l) => matched(sampledMs(e.data.waits), sampledMs(l.data.waits), e, l, {
    limit: 1000, keyOf: (r) => [r.event_type, r.wait_event], labelOf: (r) => r.event_type + ": " + r.wait_event,
    sums: ["ms"], columns: [duration("ms")],
  }),
  note: (e, l) => (e.data.truncated || l.data.truncated ? "Totals cover the top 1000 wait and query rows." : null),
};

/* The most hours get_pg_server_config_changes takes. */
const CONFIG_MAX_HOURS = 168;

export const CONFIG_SECTION = { id: "config", title: "Configuration changes", read: "get_pg_server_config_changes", none: "This span was not watched in full", headers: ["Changed at", "Setting", "Old", "New"] };

/* One two-sided section as drawn and as printed. A side that answered no data or an error is named and nothing is compared,
   but a watched period with nothing in it is compared as zero when the other one has rows. */
export function buildSection(def, earlierSide, laterSide, mixed) {
  const notes = [];
  const orZero = (name, side, other) => {
    if (!side.watched || !other.ok || !def.zero) return side;
    notes.push(name + " period: watched, with nothing recorded.");
    return { ok: true, data: def.zero };
  };
  const earlier = orZero("Earlier", earlierSide, laterSide);
  const later = orZero("Later", laterSide, earlierSide);
  if (sameReason(earlier, later)) {
    notes.push({
      text: earlier.status === "error" ? "Neither period could be read." : (def.none || "Nothing to compare") + " in either period.",
      detail: earlier.why === later.why ? later.why : "Earlier period: " + earlier.why + " Later period: " + later.why,
    });
  } else {
    for (const [name, side] of [["Earlier", earlier], ["Later", later]]) {
      if (!side.ok) notes.push(whyNote(name + " period: ", def, side));
      else if (side.partial) notes.push(name + " period: partly collected.");
    }
  }
  const rows = earlier.ok && later.ok ? def.rows(earlier, later, mixed) : null;
  if (rows && def.note) notes.push(...[def.note(earlier, later, mixed)].flat().filter(Boolean));
  return finish(def, notes, rows);
}

/* Both periods failed for one reason: their sentences differ only in figures and times. */
function sameReason(a, b) {
  const shape = (s) => s.status + " " + s.why.replace(/\d+/g, "#");
  return !a.ok && !b.ok && shape(a) === shape(b);
}

/* A short reason is shown whole. A long one is a plain sentence with the whole of it behind "More detail". */
function whyNote(prefix, def, side) {
  if (side.why.length <= 160) return prefix + side.why;
  const text = side.status === "error" ? "The read failed." : (def.none || "Nothing to compare") + ".";
  return { text: prefix + text, detail: side.why };
}

/* The reads the configuration section makes, newest first. One covers both periods. When they reach back further than the read
   does, a second one covers the earlier period, and `name` tells the two apart in a note. */
export function configReads(p) {
  const hoursOf = (w) => Math.round((w.endMs - w.startMs) / HOUR);
  const span = hoursOf({ startMs: p.earlier.startMs, endMs: p.later.endMs });
  if (span <= CONFIG_MAX_HOURS) return [{ name: "", window: p.later, hours: span }];
  return [
    { name: "After the earlier period", window: p.later, hours: CONFIG_MAX_HOURS },
    { name: "Earlier period", window: p.earlier, hours: hoursOf(p.earlier) },
  ];
}

/* `parts` holds {name, side} per read of configReads, in its order. An empty side is no finding unless its span was watched. */
export function buildConfigSection(parts, localTime) {
  const notes = [];
  const say = (name, text) => notes.push(name ? name + ": " + text : text[0].toUpperCase() + text.slice(1));
  const missing = parts.filter(({ side }) => !side.ok && !side.watched);
  if (missing.length === 2 && sameReason(missing[0].side, missing[1].side)) {
    notes.push(whyNote("", CONFIG_SECTION, missing[0].side));
  } else {
    for (const { name, side } of missing) notes.push(whyNote(name ? name + ": " : "", CONFIG_SECTION, side));
  }
  /* A change at the instant where the two reads meet is in both answers. */
  const changes = new Map();
  for (const { name, side } of parts.filter((x) => x.side.ok)) {
    const list = side.data.changes || [];
    if (side.partial) say(name, "partly collected.");
    if (side.data.truncated) say(name, "only the newest " + list.length + " changes were read.");
    for (const c of list) changes.set(JSON.stringify(c), c);
  }
  const rows = [...changes.values()].map((c) => [
    localTime(c.changed_at),
    [c.database_name, c.role_name, c.name].filter(Boolean).join(" "),
    c.old_value ?? dash,
    c.new_value ?? dash,
  ]);
  return finish(CONFIG_SECTION, notes, missing.length && !rows.length ? null : rows);
}

function finish(def, notes, rows) {
  if (rows && rows.length === 0) notes.push("No rows.");
  if (rows && rows.length > ROW_CAP) notes.push(ROW_CAP + " of " + rows.length + " rows.");
  let shown = rows ? rows.slice(0, ROW_CAP) : [];
  let headers = def.headers;
  let textColumns = def.textColumns ?? headers.length;
  /* The status column shows only when a row has a status. */
  if (headers[1] === "Status" && shown.every((r) => !r[1])) {
    headers = headers.filter((h, i) => i !== 1);
    shown = shown.map((r) => r.filter((c, i) => i !== 1));
    textColumns -= 1;
  }
  return { id: def.id, title: def.title, headers, textColumns, notes, rows: shown };
}

export function periodText(p, localTime, zone) {
  return localTime(new Date(p.startMs).toISOString()) + " to " + localTime(new Date(p.endMs).toISOString()) + " (" + zone + ")";
}

/* The line under a later value: "was 60,000 (+8%)". */
export const wasText = (c) => "was " + c.from + (c.change ? " (" + c.change + ")" : "");

function cellMarkdown(c) {
  if (c == null || typeof c !== "object") return c;
  return c.from === undefined ? c.v : c.v + " (was " + c.from + (c.change ? ", " + c.change : "") + ")";
}

const md = (v) => String(v ?? "").replace(/\\/g, "\\\\").replace(/\|/g, "\\|").replace(/</g, "\\<").replace(/\r\n|\r|\n/g, " ");

export function reportMarkdown(report) {
  const out = ["# " + md(report.server), "", "Earlier: " + md(report.earlier), "Later: " + md(report.later)];
  for (const s of report.sections) {
    out.push("", "## " + s.title, "");
    for (const n of s.notes) {
      if (typeof n === "string") out.push(md(n), "");
      else out.push(md(n.text), "", md(n.detail), "");
    }
    if (!s.rows.length) continue;
    out.push("| " + s.headers.map(md).join(" | ") + " |", "|" + s.headers.map(() => "---|").join(""));
    for (const r of s.rows) out.push("| " + r.map((c) => md(cellMarkdown(c))).join(" | ") + " |");
  }
  return out.join("\n") + "\n";
}
