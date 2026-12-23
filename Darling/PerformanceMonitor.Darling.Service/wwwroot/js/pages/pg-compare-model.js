/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12810: the pure half of #/pg-compare. The two periods, the matching, the differences, the sorting and the Markdown.
   The page (pg-compare.js) makes the reads and draws what buildReport returns, and the Markdown prints the same object,
   so the two have the same rows in the same order. No page code and no imports, so a test can run it. */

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

/* One side of a section: the read's result as ok / partly / why not. */
export function sideOf(res) {
  if (res && res.kind === "data" && res.data) {
    return { ok: true, data: res.data, partial: res.data.window_truncated === true || !!res.keptHours };
  }
  const why = res && res.message ? String(res.message).replace(/\s+/g, " ").trim() : "no data";
  return { ok: false, why: cut(why, 120), status: res && res.kind === "empty" ? res.status : "error" };
}

export function cut(s, max) {
  const t = String(s ?? "");
  return t.length > max ? t.slice(0, max) + "..." : t;
}

const num = (v) => (typeof v === "number" && Number.isFinite(v) ? v : null);
const add = (a, b) => (b == null ? a : (a == null ? 0 : a) + b);
const dash = "—";

export function formatValue(v) {
  if (v == null) return dash;
  return String(Math.round(v * 1000) / 1000);
}

/** "from, to, percent". A value that was zero before has no percent and reads "new", unless a mark column says so. */
export function changeText(from, to, sayNew = true) {
  const head = formatValue(from) + ", " + formatValue(to);
  if (from == null || to == null) return head;
  if (from === 0) return to === 0 || !sayNew ? head : head + ", new";
  const pct = ((to - from) / Math.abs(from)) * 100;
  return head + ", " + (pct >= 0 ? "+" : "") + pct.toFixed(1) + "%";
}

const emptyPair = (p) => !p.from && !p.to;
const size = (p) => (p ? Math.abs((p.to ?? 0) - (p.from ?? 0)) : 0);

/**
 * Matches the two periods' rows on `keyOf`. `spec.sums` are totals added per key, `spec.derive` makes figures from the
 * summed totals. A row whose figures are zero or unmeasured in both periods is left out. Biggest difference first.
 * `cutList` says which period's list was cut at `spec.limit`: a row missing there is unknown, neither new nor gone.
 */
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
  const out = [];
  for (const id of new Set([...after.keys(), ...before.keys()])) {
    const b = before.get(id);
    const a = after.get(id);
    const figures = spec.columns.map((c) => {
      const read = (side, wasCut) => {
        if (!side) return wasCut ? null : 0;
        return c.of ? c.of(side.totals) : side.totals[c.id] ?? null;
      };
      return { from: read(b, cutList.earlier), to: read(a, cutList.later) };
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
    .map((m) => [m.label, changeText(m.from, m.to)]);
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
    "Temporary bytes": num(d.total_temp_bytes) ?? sumOf(rows, "temp_bytes"),
    "Cache hit %": hit + read > 0 ? Math.round((hit / (hit + read)) * 1000) / 10 : null,
    "Deadlocks": num(d.total_deadlocks) ?? sumOf(rows, "deadlocks"),
  };
}

const WRITE_FIELDS = [
  ["Timed checkpoints", "checkpoints_timed"],
  ["Requested checkpoints", "checkpoints_requested"],
  ["Checkpoint write ms", "checkpoint_write_time_ms"],
  ["Checkpoint sync ms", "checkpoint_sync_time_ms"],
  ["Checkpoint buffers", "buffers_written_checkpoint"],
  ["Background writer buffers", "buffers_clean"],
  ["WAL bytes", "wal_bytes"],
  ["WAL records", "wal_records"],
  ["WAL full page images", "wal_fpi"],
];

function vacuumTotals(d) {
  const w = d.window || {};
  const share = num(w.saturated_share);
  const out = {
    "Peak workers": num(w.peak_workers),
    "All workers busy, % of samples": share == null ? null : Math.round(share * 1000) / 10,
  };
  for (const r of w.longest_runs || []) {
    const label = "Longest run s: " + (r.database ?? "?") + "." + (r.relation ?? "?");
    out[label] = Math.max(out[label] ?? 0, num(r.running_seconds) ?? 0);
  }
  return out;
}

/* Two {label: value} objects as measures. A label only one side has is 0 on the other when `absentIsZero` says so. */
function pair(before, after, absentIsZero) {
  const gap = (side, label) => (label in side ? side[label] : absentIsZero(label) ? 0 : null);
  return [...new Set([...Object.keys(after), ...Object.keys(before)])]
    .map((label) => ({ label, from: gap(before, label), to: gap(after, label) }));
}

const queryText = (r) => cut(r.query_text || "queryid " + r.queryid, QUERY_TEXT_CAP);
const queryLabel = (r) => (r.database_name ?? "") + ": " + queryText(r);

function matched(earlierRows, laterRows, earlier, later, spec) {
  const cutList = { earlier: earlier.data.truncated === true, later: later.data.truncated === true };
  return matchRows(earlierRows, laterRows, spec, cutList)
    .map((r) => [r.label, r.mark, ...r.figures.map((f) => changeText(f.from, f.to, false))]);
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

/* Queries that ran under a plan shape in the later period which the earlier one did not hold. */
export function planChanges(earlierPlans, laterPlans, mixed = new Set()) {
  const byQuery = (rows) => {
    const map = new Map();
    for (const r of rows || []) {
      if (!r || r.plan_hash == null) continue;
      const id = String(r.queryid);
      let q = map.get(id);
      if (!q) map.set(id, (q = { label: queryText(r), hashes: new Set(), ms: 0 }));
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

const FIGURES = (...ids) => ids.map((id) => ({ id }));

/* The two-sided sections: the read each makes, and the table made from two good sides. */
export const SECTIONS = [
  {
    id: "activity", title: "Activity", read: "get_pg_database_stats", limit: 1000,
    headers: ["Measure", "Value"],
    rows: (e, l) => measureRows(pair(activityTotals(e.data), activityTotals(l.data), () => false)),
  },
  {
    id: "queries", title: "Top queries", read: "get_pg_top_queries", limit: 100,
    headers: ["Query", "Mark", "Total ms", "Calls", "Ms per call"],
    rows: (e, l) => matched(e.data.queries, l.data.queries, e, l, {
      limit: 100, keyOf: (r) => [r.database_name, r.queryid], labelOf: queryLabel, sums: ["total_exec_time_ms", "calls"],
      columns: [...FIGURES("total_exec_time_ms", "calls"), { of: (t) => (t.calls > 0 ? t.total_exec_time_ms / t.calls : 0) }],
    }),
  },
  {
    id: "waits", title: "Waits", read: "get_pg_wait_stats", limit: 100,
    headers: ["Wait", "Mark", "Wait ms", "Waits"],
    rows: (e, l) => matched(e.data.waits, l.data.waits, e, l, {
      limit: 100, keyOf: (r) => [r.wait_type, r.wait_event], labelOf: (r) => r.wait_type + ": " + r.wait_event,
      sums: ["total_wait_time_ms", "waits"], columns: FIGURES("total_wait_time_ms", "waits"),
    }),
  },
  {
    id: "io", title: "I/O", read: "get_pg_io_stats", limit: 100,
    headers: ["Source", "Mark", "Reads", "Read ms", "Writes"],
    rows: (e, l) => matched(e.data.combinations, l.data.combinations, e, l, {
      limit: 100, keyOf: (r) => [r.backend_type, r.object_type, r.context], labelOf: (r) => [r.backend_type, r.object_type, r.context].join(", "),
      sums: ["reads", "read_time_ms", "writes"], columns: FIGURES("reads", "read_time_ms", "writes"),
    }),
  },
  {
    id: "writes", title: "Checkpoints and WAL", read: "get_pg_write_stats",
    headers: ["Measure", "Value"],
    rows: (e, l) => measureRows(WRITE_FIELDS.map(([label, f]) => ({ label, from: num(e.data[f]), to: num(l.data[f]) }))),
  },
  {
    id: "vacuum", title: "Autovacuum", read: "get_pg_autovacuum_workers",
    headers: ["Measure", "Value"],
    rows: (e, l) => measureRows(pair(vacuumTotals(e.data), vacuumTotals(l.data), (label) => label.startsWith("Longest run"))),
  },
  {
    id: "plans", title: "Changed plans", read: "get_pg_plans", limit: 100,
    headers: ["Query", "Earlier plans", "Later plans"],
    rows: (e, l, mixed) => planChanges(e.data.plans, l.data.plans, mixed),
    note: (e, l, mixed) => (mixed && mixed.size ? "Queries in more than one database are left out." : null),
  },
];

/* The waits of a server without measured wait totals: the sampled read, one row per wait and query, added up per wait. */
const sampledMs = (rows) => (rows || []).map((r) => ({ ...r, ms: num(r.estimated_wait_ms) ?? (num(r.session_seconds) ?? 0) * 1000 }));

export const SAMPLED_WAITS = {
  id: "waits", title: "Waits", read: "get_pg_wait_sampling", limit: 1000,
  headers: ["Wait", "Mark", "Sampled wait ms (estimate)"],
  rows: (e, l) => matched(sampledMs(e.data.waits), sampledMs(l.data.waits), e, l, {
    limit: 1000, keyOf: (r) => [r.event_type, r.wait_event], labelOf: (r) => r.event_type + ": " + r.wait_event,
    sums: ["ms"], columns: FIGURES("ms"),
  }),
  note: (e, l) => (e.data.truncated || l.data.truncated ? "Totals cover the top 1000 wait and query rows." : null),
};

export const CONFIG_SECTION = { id: "config", title: "Configuration changes", read: "get_pg_server_config_changes", headers: ["Changed at", "Setting", "Old", "New"] };

/* One two-sided section as drawn and as printed. A side that answered no data or an error is named and nothing is compared. */
export function buildSection(def, earlier, later, mixed) {
  const notes = [];
  for (const [name, side] of [["Earlier", earlier], ["Later", later]]) {
    if (!side.ok) notes.push(name + " period: " + side.why);
    else if (side.partial) notes.push(name + " period: partly collected.");
  }
  const rows = earlier.ok && later.ok ? def.rows(earlier, later, mixed) : null;
  const note = rows && def.note ? def.note(earlier, later, mixed) : null;
  if (note) notes.push(note);
  return finish(def, notes, rows);
}

export function buildConfigSection(side, localTime) {
  const notes = [];
  let rows = null;
  if (side.ok) {
    if (side.partial) notes.push("Partly collected.");
    rows = (side.data.changes || []).map((c) => [
      localTime(c.changed_at),
      [c.database_name, c.role_name, c.name].filter(Boolean).join(" "),
      c.old_value ?? dash,
      c.new_value ?? dash,
    ]);
  } else if (side.status === "empty") {
    rows = [];
  } else {
    notes.push(side.why);
  }
  return finish(CONFIG_SECTION, notes, rows);
}

function finish(def, notes, rows) {
  if (rows && rows.length === 0) notes.push("No rows.");
  if (rows && rows.length > ROW_CAP) notes.push(ROW_CAP + " of " + rows.length + " rows.");
  return { id: def.id, title: def.title, headers: def.headers, notes, rows: rows ? rows.slice(0, ROW_CAP) : [] };
}

export function periodText(p, localTime, zone) {
  return localTime(new Date(p.startMs).toISOString()) + " to " + localTime(new Date(p.endMs).toISOString()) + " (" + zone + ")";
}

const md = (v) => String(v ?? "").replace(/\\/g, "\\\\").replace(/\|/g, "\\|").replace(/\r\n|\r|\n/g, " ");

export function reportMarkdown(report) {
  const out = ["# " + md(report.server), "", "Earlier: " + md(report.earlier), "Later: " + md(report.later)];
  for (const s of report.sections) {
    out.push("", "## " + s.title, "");
    for (const n of s.notes) out.push(md(n), "");
    if (!s.rows.length) continue;
    out.push("| " + s.headers.map(md).join(" | ") + " |", "|" + s.headers.map(() => "---|").join(""));
    for (const r of s.rows) out.push("| " + r.map(md).join(" | ") + " |");
  }
  return out.join("\n") + "\n";
}
