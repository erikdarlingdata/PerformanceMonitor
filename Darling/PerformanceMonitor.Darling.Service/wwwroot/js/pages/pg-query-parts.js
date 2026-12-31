/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12273: the body of the per-query page, drawn from one get_pg_query_detail answer.

   Every part of the answer carries its own status. A part that is not `ok` shows its message and nothing else: no grid, no chart, no
   zero line, because "the collector has nothing" and "the statement did nothing" are different findings. The charts and the plan cell
   come in through `deps` so this file draws without the chart module, and a part that is not ok never calls them. */

import { el, disclosure, fmtBytes, fmtInt, fmtMs, fmtNum, localTime, windowFloorStrip } from "../util.js";
import { plainText } from "../plain-text.js";

const STATUS_WORDS = {
  empty: "Nothing was recorded for this statement in this window.",
  not_collected: "This server does not collect this.",
  precondition: "A setup step on the monitored server is in the way.",
  unavailable: "The collector recorded nothing in this window.",
  unreadable: "This part could not be read.",
};

/** The strip a part shows in place of its content: its own message, else the words for its status. */
export function partStrip(status, message) {
  const text = message ? plainText(message) : STATUS_WORDS[status] || "This part has no data.";
  const cls = status === "unreadable" ? "strip error" : status === "precondition" || status === "unavailable" ? "strip notice" : "strip empty";
  return el("div", { class: cls, "data-part-status": String(status) }, [text]);
}

const num = (v, f) => (v == null ? "—" : f(v));
const text = (v) => (v == null || v === "" ? "—" : String(v));

function table(columns, rows) {
  return el("div", { class: "table-wrap" }, [
    el("table", { class: "data" }, [
      el("thead", {}, [el("tr", {}, columns.map((c) => el("th", { text: c.label })))]),
      el("tbody", {}, rows.map((row) => el("tr", {}, columns.map((c) => el("td", { class: c.pre ? "pre" : c.mono ? "mono" : null }, [c.cell(row)]))))),
    ]),
  ]);
}

/** One section: a title, then either the part's strip (status not ok) or what `draw` builds. */
function section(title, status, message, draw) {
  return el("section", { class: "card pg-query-part", "data-part": title }, [
    el("h3", { class: "section-title", text: title }),
    status === "ok" ? draw() : partStrip(status, message),
  ]);
}

function chartsFor(d, deps) {
  const rows = Array.isArray(d.series) ? d.series : [];
  const startMs = d.window && d.window.start ? Date.parse(d.window.start) : NaN;
  const endMs = d.window && d.window.end ? Date.parse(d.window.end) : NaN;
  const axis = Number.isFinite(startMs) && Number.isFinite(endMs) ? { windowStart: startMs, windowEnd: endMs } : {};
  const bucketMs = d.window && d.window.bucket_minutes > 0 ? d.window.bucket_minutes * 60000 : null;
  const chart = (id, title, series, formatValue, unit) =>
    el("div", { class: "pg-query-chart" }, [
      el("h4", { text: title }),
      deps.lineChart({ points: rows, xKey: "collection_time", series, formatValue, unit, title, ...(bucketMs ? { bucketMs } : {}), ...axis }, "pg-query|" + id),
    ]);
  const has = (key) => rows.some((r) => r[key] != null);
  const fixed = (v) => fmtNum(v, 0);
  return [
    chart("mean", "Mean time per call", [{ key: "mean_exec_ms", label: "Mean ms/call" }], (v) => fmtMs(v), "ms"),
    chart("calls", "Calls per bucket", [{ key: "calls", label: "Calls" }], fixed, "calls"),
    has("temp_blks_read") || has("temp_blks_written")
      ? chart("temp", "Temp blocks", [{ key: "temp_blks_read", label: "Temp blocks read" }, { key: "temp_blks_written", label: "Temp blocks written" }], fixed, "blocks")
      : null,
    has("wal_bytes") ? chart("wal", "WAL bytes", [{ key: "wal_bytes", label: "WAL bytes" }], fixed, "bytes") : null,
  ];
}

/* #12805: the figures behind the charts, as the viewer's two tables list them. */
function seriesTables(d) {
  const rows = Array.isArray(d.series) ? d.series : [];
  const at = { label: "Time", cell: (r) => document.createTextNode(r.collection_time ? localTime(r.collection_time) : "—") };
  const col = (label, key, f) => ({ label, cell: (r) => document.createTextNode(num(r[key], f)) });
  const part = (title, list, columns) => (list.length ? el("div", { class: "pg-query-figures" }, [el("h4", { text: title }), table([at, ...columns], list)]) : null);
  return [
    part("Duration", rows.filter((r) => r.calls != null), [
      col("Calls", "calls", fmtInt), col("Total", "total_exec_ms", fmtMs), col("Mean", "mean_exec_ms", fmtMs),
      col("Peak mean", "peak_mean_exec_ms", fmtMs), col("Calls per second", "calls_per_second", (v) => fmtNum(v, 2)),
    ]),
    part("Rows, temp and WAL", rows.filter((r) => r.counter_resets != null), [
      col("Rows", "rows", fmtInt), col("Temp read", "temp_blks_read", fmtInt), col("Temp written", "temp_blks_written", fmtInt),
      col("WAL", "wal_bytes", fmtBytes), col("Counter resets", "counter_resets", fmtInt),
    ]),
  ];
}

function header(d) {
  const t = d.totals || {};
  const databases = Array.isArray(d.databases) ? d.databases : [];
  const kids = [
    el("h2", { class: "page-title", text: "Query " + d.queryid }),
    el("div", { class: "muted", text: d.server + (d.database ? ", database " + d.database : ", every database that ran it") }),
  ];
  if (d.statement_fingerprint) kids.push(el("div", { class: "muted" }, ["Fingerprint ", el("span", { class: "mono", text: d.statement_fingerprint })]));
  if (d.service_statement) kids.push(el("div", { class: "strip notice", text: "This statement is Performance Monitor's own sampler, not the application's." }));
  /* #12897: this card's figures are all statement statistics, and the note says when those start. Most parts below come from other collectors.
     A collector with no successful run in the window has no data to start, and `series_status` is where the answer says so. */
  if (!["precondition", "unavailable"].includes(d.series_status)) kids.push(windowFloorStrip(d, { viz: "table" }));
  if (d.status !== "ok") kids.push(partStrip(d.status, d.message));
  else if (t.calls != null) {
    kids.push(
      el("div", { class: "muted", text: fmtInt(t.calls) + " calls, " + num(t.total_exec_time_ms, fmtMs) + " total, " + num(t.mean_exec_time_ms, fmtMs) + " mean" + (t.pct_of_window_time == null ? "" : ", " + fmtNum(t.pct_of_window_time, 1) + "% of the window's statement time") })
    );
  }
  if (databases.length) {
    kids.push(
      table(
        [
          { label: "Database", cell: (r) => document.createTextNode(text(r.database)) },
          { label: "Calls", cell: (r) => document.createTextNode(num(r.calls, fmtInt)) },
          { label: "Total", cell: (r) => document.createTextNode(num(r.total_exec_time_ms, fmtMs)) },
          { label: "Mean", cell: (r) => document.createTextNode(num(r.mean_exec_time_ms, fmtMs)) },
          { label: "Max", cell: (r) => document.createTextNode(num(r.max_exec_time_ms, fmtMs)) },
          { label: "Rows", cell: (r) => document.createTextNode(num(r.rows_returned, fmtInt)) },
          { label: "Shared hit", cell: (r) => document.createTextNode(num(r.shared_blks_hit, fmtInt)) },
          { label: "Shared read", cell: (r) => document.createTextNode(num(r.shared_blks_read, fmtInt)) },
          { label: "Temp read", cell: (r) => document.createTextNode(num(r.temp_blks_read, fmtInt)) },
          { label: "Temp written", cell: (r) => document.createTextNode(num(r.temp_blks_written, fmtInt)) },
          { label: "WAL", cell: (r) => document.createTextNode(num(r.wal_bytes, fmtBytes)) },
        ],
        databases
      )
    );
  }
  if (d.query_text) kids.push(disclosure(d.query_text, el("pre", { class: "code" }, [d.query_text]), { max: 160 }));
  return el("div", { class: "card pg-query-head" }, kids);
}

/**
 * The page body for one answer: the header, then one section per part. `deps.lineChart(spec, id)` draws a chart and
 * `deps.planCell(row)` the plan viewer's cell for a captured plan row (or null when none was read for it).
 */
export function buildPgQueryBody(d, deps) {
  const w = d.waits || {};
  const k = d.kcache || {};
  const p = d.plans || {};
  const g = d.regression || {};
  const pr = d.predicates || {};
  const f = d.findings || {};
  const changes = Array.isArray(d.plan_changes) ? d.plan_changes : [];
  const sections = [
    section("Duration and calls", d.series_status, d.series_message, () => el("div", {}, [...chartsFor(d, deps), ...seriesTables(d)])),
    section("Waits", w.status, w.message, () => {
      const events = Array.isArray(w.events) ? w.events : [];
      return el("div", {}, [
        el("div", { class: "muted", text: fmtInt(w.samples || 0) + " samples of this statement" }),
        table(
          [
            { label: "Event type", cell: (r) => document.createTextNode(text(r.event_type)) },
            { label: "Event", cell: (r) => document.createTextNode(text(r.event)) },
            { label: "Samples", cell: (r) => document.createTextNode(num(r.samples, fmtInt)) },
            { label: "% of samples", cell: (r) => document.createTextNode(num(r.pct_of_statement_samples, (v) => fmtNum(v, 1))) },
          ],
          events
        ),
      ]);
    }),
    /* #12055: the waits Performance Insights stored for this queryid, its own section beside the sampler's. Absent from an answer of a service that predates it. */
    ...(d.insights_waits
      ? [section("Performance Insights waits", d.insights_waits.status, d.insights_waits.message, () => {
          const iw = d.insights_waits;
          const events = Array.isArray(iw.events) ? iw.events : [];
          return el("div", {}, [
            el("div", { class: "muted", text: fmtNum(iw.session_seconds || 0, 1) + " session-seconds of this statement" }),
            table(
              [
                { label: "Event type", cell: (r) => document.createTextNode(text(r.event_type)) },
                { label: "Event", cell: (r) => document.createTextNode(text(r.event)) },
                { label: "Session-seconds", cell: (r) => document.createTextNode(num(r.session_seconds, (v) => fmtNum(v, 1))) },
                { label: "% of statement", cell: (r) => document.createTextNode(num(r.pct_of_statement_session_seconds, (v) => fmtNum(v, 1))) },
              ],
              events
            ),
          ]);
        })]
      : []),
    section("OS CPU and device I/O", k.status, k.message, () =>
      el("div", {}, [k.message ? el("div", { class: "muted", text: k.message }) : null, table(
        [
          { label: "User CPU", cell: (r) => document.createTextNode(num(r.user_ms, fmtMs)) },
          { label: "System CPU", cell: (r) => document.createTextNode(num(r.system_ms, fmtMs)) },
          { label: "Device read bytes", cell: (r) => document.createTextNode(num(r.read_bytes, fmtInt)) },
          { label: "Device write bytes", cell: (r) => document.createTextNode(num(r.write_bytes, fmtInt)) },
        ],
        [k]
      )])
    ),
    section("Plans", p.status, p.message, () => {
      const shapes = Array.isArray(p.shapes) ? p.shapes : [];
      return el("div", {}, [
        table(
          [
            { label: "Plan hash", mono: true, cell: (r) => document.createTextNode(text(r.plan_hash)) },
            { label: "Top node", cell: (r) => document.createTextNode(text(r.top_node_type)) },
            /* #12361: Estimated is a plan from EXPLAIN (GENERIC_PLAN), with no actual rows or timings. */
            { label: "Source", cell: (r) => document.createTextNode(r.plan_source === "generic" ? "Estimated" : "Actual") },
            { label: "Nodes", cell: (r) => document.createTextNode(num(r.node_count, fmtInt)) },
            { label: "Captures", cell: (r) => document.createTextNode(num(r.captures, fmtInt)) },
            { label: "Avg", cell: (r) => document.createTextNode(num(r.avg_duration_ms, fmtMs)) },
            { label: "Max", cell: (r) => document.createTextNode(num(r.max_duration_ms, fmtMs)) },
            { label: "First seen", cell: (r) => document.createTextNode(r.first_seen ? localTime(r.first_seen) : "—") },
            { label: "Last seen", cell: (r) => document.createTextNode(r.last_seen ? localTime(r.last_seen) : "—") },
            { label: "Plan", cell: (r) => (deps.planCell && deps.planCell({ queryid: d.queryid, plan_hash: r.plan_hash })) || document.createTextNode("—") },
          ],
          shapes
        ),
        changes.length
          ? el("ul", { class: "pg-query-plan-changes" }, changes.map((c) => el("li", {}, [
            localTime(c.at) + ": " + text(c.from_plan_hash) + " to " + text(c.to_plan_hash) + " ",
            /* #12275 part 3: both hashes are needed to compare them; a change without one gets no link. */
            deps.compareHref && c.from_plan_hash && c.to_plan_hash ? el("a", { class: "btn small", href: deps.compareHref(c.from_plan_hash, c.to_plan_hash), text: "Compare plans" }) : null,
          ])))
          : null,
      ]);
    }),
    section("Plan change effect", g.status, g.message, () =>
      table(
        [
          { label: "Flip time", cell: (r) => document.createTextNode(r.flip_time ? localTime(r.flip_time) : "—") },
          { label: "Mean before", cell: (r) => document.createTextNode(num(r.mean_before_ms, fmtMs)) },
          { label: "Mean after", cell: (r) => document.createTextNode(num(r.mean_after_ms, fmtMs)) },
          { label: "Ratio", cell: (r) => document.createTextNode(num(r.ratio, (v) => fmtNum(v, 2) + "x")) },
          { label: "Calls before", cell: (r) => document.createTextNode(num(r.calls_before, fmtInt)) },
          { label: "Calls after", cell: (r) => document.createTextNode(num(r.calls_after, fmtInt)) },
        ],
        [g]
      )
    ),
    section("Predicates", pr.status, pr.message, () =>
      table(
        [
          { label: "Database", cell: (r) => document.createTextNode(text(r.database)) },
          { label: "Table", cell: (r) => document.createTextNode(text(r.schema) + "." + text(r.table)) },
          { label: "Column", cell: (r) => document.createTextNode(text(r.column)) },
          { label: "Operator", cell: (r) => document.createTextNode(text(r.operator)) },
          { label: "Samples", cell: (r) => document.createTextNode(num(r.sample_count, fmtInt)) },
          { label: "Rows evaluated", cell: (r) => document.createTextNode(num(r.rows_evaluated, fmtInt)) },
          { label: "Rows filtered", cell: (r) => document.createTextNode(num(r.rows_filtered, fmtInt)) },
          { label: "Filtered %", cell: (r) => document.createTextNode(num(r.filtered_pct, (v) => fmtNum(v, 1))) },
          { label: "Worst estimate error", cell: (r) => document.createTextNode(num(r.worst_estimate_error_ratio, (v) => fmtNum(v, 1) + "x")) },
        ],
        Array.isArray(pr.rows) ? pr.rows : []
      )
    ),
    section("Findings", f.status, f.message, () =>
      table(
        [
          { label: "Analyzed", cell: (r) => document.createTextNode(r.analysis_time ? localTime(r.analysis_time) : "—") },
          { label: "Severity", cell: (r) => document.createTextNode(num(r.severity, (v) => fmtNum(v, 2))) },
          { label: "Confidence", cell: (r) => document.createTextNode(num(r.confidence, (v) => fmtNum(v, 2))) },
          { label: "Category", cell: (r) => document.createTextNode(text(r.category)) },
          { label: "Finding", pre: true, cell: (r) => document.createTextNode(text(r.story_text)) },
        ],
        Array.isArray(f.rows) ? f.rows : []
      )
    ),
  ];
  return el("div", { class: "pg-query-body" }, [header(d), ...sections]);
}

/** The answer the page draws parts from, or null when only its message is left to show. An answer without statement statistics has a top-level
    message, so the reader calls it empty, but its waits, plans and findings still have rows (#12903). `not_collected` says one thing in every part. */
export function pgQueryDetailOf(res) {
  if (res.kind === "data") return res.data || null;
  return res.kind === "empty" && res.status !== "not_collected" && res.data && res.data.waits ? { ...res.data, message: res.message } : null;
}
