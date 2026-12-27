/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * #12276 part 4: the PostgreSQL Timeline tab. Stacked strips on ONE time axis (sampled wait load by class, CPU, transactions per second,
 * temp spill, checkpoints) and, under them, marker rows for the events that explain a bend in a strip (blocking roots, deadlocks,
 * configuration changes, restarts, log errors, autovacuum runs, instance events, alerts). A drag across any strip or row selects a range and
 * opens get_pg_top_queries for exactly that range (window_start, window_end).
 *
 * Every strip and row reads on its own and keeps its own answer: one that answers a status other than ok (empty, unavailable,
 * not_collected, precondition) or fails shows that sentence in the place of its chart, never a zero line. Nothing is computed here
 * beyond placing each read's own rows on the axis. The read names arrive from the tab registry (server-tabs.js) so the registry still
 * names every read the tab draws.
 *
 * The alerts row is get_alert_history for this server (#12339), the engine-neutral alert log; each mark names the alert and its severity.
 */
import { el, mount, axisTime, windowFromHours, readToolWithinKeptHistory, keptWindowStrip, emptyStrip, readErrorStrip, activeRangeEnd, storeHash } from "../../util.js";
import { compareHref } from "../pg-compare-model.js";
import { firstSentence } from "../../plain-text.js";
import { clipToSpan, sharedDomain } from "../overview-strips.js";
import { buildTimeline, brushWindow, TIMELINE_READ_PARAMS } from "./pg-timeline-model.js";
import { gapThresholdMs, splitAtGaps, xTickIntervals } from "../../chart-gaps.js";
import { tablePanel, withPgQueryLinks, panelShell } from "./shared.js";
import { PG_TOP_QUERY_COLUMNS } from "./pg-activity.js";

const SVG_NS = "http://www.w3.org/2000/svg";
const svg = (tag, attrs) => {
  const node = document.createElementNS(SVG_NS, tag);
  if (attrs) for (const [k, v] of Object.entries(attrs)) if (v != null) node.setAttribute(k, String(v));
  return node;
};

const M_LEFT = 54;
const M_RIGHT = 12;
const HEADER_H = 26;
const PLOT_H = 72;
const ROW_H = 34;
const GAP = 8;
const AXIS_H = 22;
const BRUSH_MIN_PX = 8;
const DEFAULT_W = 1000;

const fmtNum = (v) => (Math.abs(v) >= 100 ? Math.round(v) : Math.round(v * 10) / 10).toLocaleString();
function niceMax(v) {
  if (!(v > 0)) return 1;
  const pow = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 2, 2.5, 5, 10]) if (m * pow >= v) return m * pow;
  return 10 * pow;
}
const clip = (text, max) => (text.length > max ? text.slice(0, Math.max(1, max - 1)) + "…" : text);

/**
 * The drawn timeline: one SVG, one block per strip then one per marker row, one shared x scale. `onBrush(fromMs, toMs)` runs after a
 * drag across any block. Returns the node.
 */
export function drawTimeline(model, domain, width, onBrush) {
  const W = width > 120 ? width : DEFAULT_W;
  const plotL = M_LEFT;
  const plotR = W - M_RIGHT;
  const plotW = plotR - plotL;
  const span = domain.to - domain.from;
  const stripH = HEADER_H + PLOT_H;
  const rowsTop = model.strips.length * (stripH + GAP);
  const axisTop = rowsTop + model.rows.length * (ROW_H + GAP);
  const H = axisTop + AXIS_H;
  const x = (t) => plotL + ((t - domain.from) / span) * plotW;
  const root = svg("svg", { class: "overview-strips pg-timeline", width: W, height: H, viewBox: "0 0 " + W + " " + H, role: "img", "aria-label": "PostgreSQL timeline on a shared time axis" });
  root.style.touchAction = "pan-y";
  const chars = Math.max(20, Math.floor(plotW / 6.5));

  const sentence = (g, text, cx, cy, hover) => {
    const none = svg("text", { class: "strip-none", x: cx, y: cy, "text-anchor": "middle" });
    none.textContent = clip(text.length > chars ? firstSentence(text) : text, chars);
    const full = svg("title");
    full.textContent = hover || text;
    none.appendChild(full);
    g.appendChild(none);
  };

  model.strips.forEach((s, i) => {
    const top = i * (stripH + GAP);
    const py0 = top + HEADER_H;
    const g = svg("g", { class: "strip", "data-strip": s.key });
    const title = svg("text", { class: "strip-title", x: plotL, y: top + 12 });
    title.textContent = s.title + " (" + s.unit + ")";
    g.appendChild(title);
    if (s.capNote) {
      /* Under the title, clear of the line names on its right. */
      const note = svg("text", { class: "strip-baseline-note", x: plotL, y: top + 23 });
      note.textContent = s.capNote;
      g.appendChild(note);
    }
    g.appendChild(svg("line", { class: "grid-line", x1: plotL, x2: plotR, y1: py0 + PLOT_H, y2: py0 + PLOT_H }));
    const shown = s.series.map((ser) => ({ ...ser, shown: clipToSpan(ser.points, domain.from, domain.to) }));
    const all = shown.flatMap((c) => c.shown.filter((p) => p.t >= domain.from && p.t <= domain.to).map((p) => p.v));
    if (!all.length) {
      /* The read's sentence stands in for the chart: never a zero line. A strip with points only outside the zoomed axis says so too. */
      sentence(g, s.note || "No samples in this part of the window.", plotL + plotW / 2, py0 + PLOT_H / 2 + 4, s.status);
      root.appendChild(g);
      return;
    }
    const yMax = s.max != null ? s.max : niceMax(Math.max(...all) * 1.05);
    const y = (v) => py0 + PLOT_H - ((v - s.min) / (yMax - s.min || 1)) * PLOT_H;
    const top1 = svg("text", { x: plotL - 6, y: py0 + 9, "text-anchor": "end", class: "axis" });
    const fmtAxis = s.format || fmtNum;
    top1.textContent = fmtAxis(yMax);
    const bot = svg("text", { x: plotL - 6, y: py0 + PLOT_H, "text-anchor": "end", class: "axis" });
    bot.textContent = fmtAxis(s.min);
    g.appendChild(top1);
    g.appendChild(bot);
    let legend = plotL;
    for (const c of shown) {
      if (!c.shown.length) continue;
      /* A stretch with no samples is a break in the line (charts.js's gap rule), judged over the whole series so a zoom cannot invent one. */
      const times = c.shown.map((p) => p.t);
      const runs = splitAtGaps(times.map((_, k) => k), times, gapThresholdMs(c.points.map((p) => p.t), null, undefined));
      for (const run of runs) {
        if (run.length === 1) {
          g.appendChild(svg("circle", { cx: x(c.shown[run[0]].t), cy: y(c.shown[run[0]].v), r: 2.5, fill: c.color }));
        } else {
          const pts = run.map((k) => Math.max(plotL, Math.min(plotR, x(c.shown[k].t))).toFixed(1) + "," + y(c.shown[k].v).toFixed(1)).join(" ");
          g.appendChild(svg("polyline", { points: pts, fill: "none", stroke: c.color, "stroke-width": 1.6, "stroke-linejoin": "round" }));
        }
      }
      if (s.series.length > 1) {
        const key = svg("text", { class: "strip-key", x: plotR, y: top + 12, "text-anchor": "end", fill: c.color });
        key.textContent = c.label;
        key.setAttribute("dx", String(-(legend - plotL)));
        g.appendChild(key);
        legend += c.label.length * 7 + 12;
      }
    }
    root.appendChild(g);
  });

  model.rows.forEach((r, i) => {
    const top = rowsTop + i * (ROW_H + GAP);
    const g = svg("g", { class: "strip marker-row", "data-row": r.key });
    const title = svg("text", { class: "strip-title", x: plotL, y: top + 12 });
    title.textContent = r.title + (r.capNote ? " (" + r.capNote + ")" : "");
    g.appendChild(title);
    g.appendChild(svg("line", { class: "grid-line", x1: plotL, x2: plotR, y1: top + ROW_H, y2: top + ROW_H }));
    const inView = r.markers.filter((m) => m.t >= domain.from && m.t <= domain.to);
    if (!inView.length) {
      sentence(g, r.note || "None in this part of the window.", plotL + plotW / 2, top + ROW_H - 8, r.status);
    } else {
      for (const m of inView) {
        const tick = svg("rect", { x: x(m.t) - 1, y: top + 16, width: 2, height: ROW_H - 18, fill: r.color, opacity: 0.9 });
        const tip = svg("title");
        tip.textContent = axisTime(new Date(m.t), true, true) + "  " + m.text;
        tick.appendChild(tip);
        g.appendChild(tick);
      }
    }
    root.appendChild(g);
  });

  const axisG = svg("g", { class: "axis" });
  const label = (t) => axisTime(new Date(t), span > 36 * 3600000);
  const ticks = Math.min(8, xTickIntervals(plotW, [domain.from, domain.from + span / 2, domain.to].map(label)));
  for (let i = 0; i <= ticks; i++) {
    const t = domain.from + (ticks ? (span * i) / ticks : 0);
    const lab = svg("text", { x: x(t), y: axisTop + 15, "text-anchor": i === 0 ? "start" : i === ticks ? "end" : "middle" });
    lab.textContent = label(t);
    axisG.appendChild(lab);
  }
  root.appendChild(axisG);

  /* The brush: a drag across any block selects a span of the one axis. */
  const brush = svg("rect", { class: "brush-rect", y: 0, height: axisTop, style: "display:none" });
  root.appendChild(brush);
  const vbOf = (clientX) => {
    const rect = root.getBoundingClientRect();
    return ((clientX - rect.left) / (rect.width || W)) * W;
  };
  const timeAt = (vb) => domain.from + Math.max(0, Math.min(1, (vb - plotL) / plotW)) * span;
  let dragFrom = null;
  root.addEventListener("pointerdown", (ev) => {
    if (ev.button != null && ev.button !== 0) return;
    dragFrom = vbOf(ev.clientX);
    if (typeof root.setPointerCapture === "function") root.setPointerCapture(ev.pointerId);
  });
  root.addEventListener("pointermove", (ev) => {
    if (dragFrom == null) return;
    const now = vbOf(ev.clientX);
    const left = Math.max(plotL, Math.min(dragFrom, now));
    const right = Math.min(plotR, Math.max(dragFrom, now));
    brush.setAttribute("x", left);
    brush.setAttribute("width", Math.max(0, right - left));
    brush.style.display = "";
  });
  root.addEventListener("pointerup", (ev) => {
    if (dragFrom == null) return;
    const from = dragFrom;
    dragFrom = null;
    const to = vbOf(ev.clientX);
    if (Math.abs(to - from) < BRUSH_MIN_PX) {
      brush.style.display = "none";
      return;
    }
    /* The selection stays drawn: it is the range the top queries below answer for. */
    const left = Math.max(plotL, Math.min(from, to));
    const right = Math.min(plotR, Math.max(from, to));
    brush.setAttribute("x", left);
    brush.setAttribute("width", Math.max(0, right - left));
    brush.style.display = "";
    if (onBrush) onBrush(timeAt(Math.min(from, to)), timeAt(Math.max(from, to)));
  });
  root.addEventListener("pointercancel", () => {
    dragFrom = null;
    brush.style.display = "none";
  });
  return { node: root };
}

/** The top queries for a brushed range, as a panel over get_pg_top_queries with the window parameters. */
export function brushedTopQueriesPanel(read, server, win) {
  return tablePanel(
    "Top queries for the brushed range",
    read,
    { server, window_start: win.window_start, window_end: win.window_end, limit: 20 },
    "queries",
    withPgQueryLinks(PG_TOP_QUERY_COLUMNS, server),
    "after " + win.window_start + " up to and including " + win.window_end + " (UTC), by total execution time",
    "No query statistics in this range."
  );
}

/**
 * Fill `body` with the timeline for `server`. `tools` names the read behind each key (`TIMELINE_READ_PARAMS` has the keys) and
 * `ctx` is the tab's `{ hours, label, signal }`. Every read goes out together and a failure stays on its own strip or row.
 */
export function fillPgTimeline(body, server, ctx, tools) {
  const run = async () => {
    const keys = Object.keys(TIMELINE_READ_PARAMS);
    const heavy = new Set(["waits", "server", "checkpoints"]);
    const results = await Promise.all(keys.map((key) =>
      readToolWithinKeptHistory(tools[key], { server, hours: ctx.hours, ...TIMELINE_READ_PARAMS[key] }, ctx && ctx.signal, heavy.has(key) ? { heavy: true } : undefined)
        .catch((e) => ({ kind: "error", message: String((e && e.message) || e) }))));
    if (results.some((r) => r.kind === "aborted")) return;
    const reads = {};
    keys.forEach((key, i) => { reads[key] = results[i]; });
    if (results.every((r) => r.kind === "error")) return mount(body, readErrorStrip(results[0].message));

    const kept = results.map((r) => r.keptHours).filter(Boolean);
    const window = windowFromHours(kept.length ? Math.min(...kept) : ctx.hours);
    const model = buildTimeline(reads, window);
    const domain = sharedDomain(model.strips, window, null);
    if (!domain) return mount(body, emptyStrip("No timeline data in this window."));

    const host = el("div", { class: "chart overview-strips-host" });
    const queries = el("div", { class: "pg-timeline-queries" });
    let drawnW = 0;
    const draw = () => {
      const width = host.getBoundingClientRect ? host.getBoundingClientRect().width : 0;
      drawnW = width;
      const { node } = drawTimeline(model, domain, width, (from, to) => {
        const win = brushWindow(from, to, domain);
        mount(queries, win ? brushedTopQueriesPanel(tools.top, server, win) : null);
      });
      mount(host, [node]);
    };
    draw();
    mount(body, [keptWindowStrip(results.find((r) => r.keptHours || r.presetHours) || null), host, queries]);
    if (typeof ResizeObserver === "function") {
      new ResizeObserver(() => {
        const w = host.getBoundingClientRect().width;
        if (host.isConnected !== false && w > 0 && Math.abs(w - drawnW) > 2) draw();
      }).observe(host);
    }
  };
  /* A draw that throws (a read shaped unexpectedly) leaves its sentence, not a panel that loads forever. */
  run().catch((e) => mount(body, readErrorStrip("Could not draw the timeline: " + String((e && e.message) || e))));
  return body;
}

/** The Timeline tab's one panel: the strips and marker rows for `server` (see fillPgTimeline). */
export function pgTimelinePanel(server, ctx, tools) {
  const { panel, body } = panelShell("PostgreSQL Timeline", "drag across a strip for its top queries", 2, tools.server, null, null, null, "line");
  fillPgTimeline(body, server, ctx, tools);
  /* #12810: the report for the range shown here (the report takes at most its last 24 hours). */
  const end = activeRangeEnd(server) || new Date().toISOString();
  panel.appendChild(el("a", { href: storeHash(compareHref({ server, end, hours: ctx.hours, with: "previous" })), text: "Compare periods" }));
  return panel;
}
