/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * The Custom Views v2 render path (#1563) — the twin of panels.js's v1 renderPanel, for COMPOSED (`source`) panels.
 * A composed panel is not a GET read; it is a spec {source, measure|ratio, aggregate, unit, timeBucket|topN, filters,
 * groupBy, viz} that the composer previews and a saved view renders by POSTing to /api/compose/run (with the view's
 * server/time/variable scope) and charting the returned {sql, rows}. The compiler emits three row shapes, keyed by
 * mode (ComposeCompiler): TIME SERIES `{bucket, <groupDim>…, value}` (bucket ASC), RANKED `{<groupDim>…, value}`
 * (value DESC, LIMIT topN), and SCALAR `{value}` (one row). This module shapes those rows for charts.js and formats
 * every value in the panel's chosen unit (the value is already scaled server-side, so we format — never re-scale).
 *
 * R4 (XSS): every value — dimension values, series/category labels, the compiled SQL — reaches the DOM through
 * util.el()'s text/textContent path (never innerHTML), so an untrusted wait type / object name / server name renders
 * inert. The chart SVG lives entirely in charts.js (one SVG_NS occurrence, the air-gap allowlist); this file has no SVG.
 */

import { el, mount, pinRangeLabel, loadingStrip, waitingStrip, retryButton, retryOnceWhenBusy, busyRetryStrip, errorStrip, emptyStrip, disclosure, fmtInt, fmtMs, fmtNum, fmtSize, tickDecimals, apiSendRead, noticeStrip, parseUtc, windowNoteText } from "./util.js";
import { renderLineChart, zoomChip, getChartHidden, setChartHidden, nextHiddenKeys, chartZoomScope, renderBarChart, renderPieChart, renderScatterChart, CATEGORICAL_COLORS } from "./charts.js";
import { navigateServer, gridTable } from "./panels.js";
import { getCatalog } from "./views-api.js";
import { savedViewWarnings } from "./view-save-warnings.js";

/** The most series a time chart draws before pooling the rest into a "+N more" note (readability + palette size). */
const MAX_SERIES = 8;

/** The #2734 residual series label — MIRRORS ComposeCompiler.OtherSeriesLabel (pinned by
 *  TheOtherSeriesLabel_IsMirroredInTheFrontend). It is a display artifact of the compiler's CASE fold, NOT a value
 *  any fact row carries, which is why it is never drillable and never competes for a real winner's slot below. */
const OTHER_SERIES_LABEL = "(other)";

/* ─────────────────────────── panel card + fill ─────────────────────────── */

/**
 * A composed panel as a self-filling `.panel.card` (the saved-view grid's unit) — matches panels.js's renderPanel
 * shape (title + span-2 + a body that shows a loading strip, then the chart / a state). `scope` is the view-level
 * run context {server, hours, variables, values}; flipping it and re-rendering re-scopes every panel at once.
 */
export function renderComposedPanelCard(panelSpec, scope, onSettled, slot = null, gate = null) {
  const body = el("div", { class: "panel-body" }, [gate ? waitingStrip() : loadingStrip()]);
  const panel = el("div", { class: "panel card" + (panelSpec.span === 2 ? " span-2" : "") }, [
    el("h3", {}, [panelSpec.title || measureLabel(panelSpec), pinBadge(panelSpec)]),
    body,
  ]);
  driveComposedPanel(body, panelSpec, scope, onSettled, slot, gate);
  return panel;
}

/** A panel spec's per-cell window pin (#2735), normalized: {windowStart, windowEnd} (absolute) or {hours}
 *  (relative), or null when the spec carries no usable `range` (= live: it follows the view scope). Kept
 *  tolerant on purpose — this is the READ path, and a malformed stored range must degrade to "live", never
 *  crash the card (the write path already rejects one). */
export function cellRange(spec) {
  const r = spec && spec.range;
  if (!r || typeof r !== "object" || Array.isArray(r)) return null;
  if (typeof r.windowStart === "string" && typeof r.windowEnd === "string" && r.windowStart && r.windowEnd) {
    return { windowStart: r.windowStart, windowEnd: r.windowEnd };
  }
  if (typeof r.hours === "number" && r.hours >= 1) return { hours: r.hours };
  return null;
}

/**
 * The effective per-panel WINDOW OVERRIDE that makes a panel ignore the scope bar's time range — the single
 * thing the "Pinned" badge announces AND the thing buildRunBody() actually applies, resolved HERE so the two
 * can never drift. This closes #2788: a per-panel `hours` override pinned the rendered window (buildRunBody
 * read it) but drew NO badge, because the badge consulted only the `range` pin. Two shapes reach the read path
 * and BOTH override the scope: the #2735 per-cell `range` pin (absolute {windowStart,windowEnd} or relative
 * {hours}), authored over MCP / by import; and the composer's legacy per-panel `hours` override (editor.js's
 * "Time range" dropdown, stored top-level). The `range` pin wins when both are set, mirroring buildRunBody's
 * precedence. Null == the panel is live and follows the scope bar.
 */
function effectivePin(spec) {
  return cellRange(spec) || legacyHoursPin(spec);
}

/** The composer's per-panel `hours` override as a relative pin, or null — held to the same >=1 numeric guard
 *  cellRange applies to a nested `range.hours`, so a degenerate value reads as "live", never a zero-length
 *  window. Kept SEPARATE from cellRange on purpose: the notebook editor round-trip (cellToModel /
 *  pinnedWindowStrip in notebook.js) treats `range` as the authorable #2735 pin and `hours` as the shared
 *  panel model's own field, so folding them together there would double-store the pin and break Unpin. */
function legacyHoursPin(spec) {
  return spec && typeof spec.hours === "number" && spec.hours >= 1 ? { hours: spec.hours } : null;
}

/** The compose run endpoint's default window (hours) when a request omits one — kept in lockstep with
 *  DarlingWebEndpoints.DefaultComposeHours so a live panel's drawn axis matches the server's default window. */
const DEFAULT_COMPOSE_HOURS = 24;

/** The widest window a composed panel may query (hours) — MIRRORS ComposeLimits.MaxWindowHours (ComposeSpec.cs),
 *  the ceiling the run endpoint clamps a relative `hours` to (Math.Clamp). resolveChartWindow clamps to the SAME
 *  value, so a stored/imported `range.hours` (or a legacy per-panel `hours`) beyond it draws an axis no wider than
 *  the window the server actually serves — the "axis can never disagree with the query window" guarantee held even
 *  for an out-of-range stored value the UI's own pickers can't produce (#2802 review). 24 * 90 = 90 days. */
const MAX_COMPOSE_WINDOW_HOURS = 24 * 90;

/**
 * The x-axis DOMAIN window for a composed TIME-SERIES panel (#2802) — the window the rows were actually fetched
 * over, so a sparse series plots at its true position instead of the renderer zooming to the data's own extent
 * (which slid an old burst to the axis edge and dropped the date). MIRRORS buildRunBody's window precedence
 * EXACTLY so the drawn axis can never disagree with the query window: a brush-zoom (absolute) wins, then the
 * per-panel pin (#2735/#2788 effectivePin — absolute {windowStart,windowEnd} or relative {hours}), then the live
 * view scope's hours (default DEFAULT_COMPOSE_HOURS, mirroring the run endpoint). Relative windows end at the
 * client's render-time now: the run response echoes no window/as-of, and the endpoint anchors a relative `hours`
 * at ITS now, which the render-time now matches to within request latency (negligible at minute-granularity
 * ticks); anchoring to the last bucket instead would reintroduce the #2802 bug. Absolute windows (zoom, absolute
 * pin) carry their own explicit end. Every ISO instant is parseUtc'd (naive == UTC), matching how the buckets are
 * parsed, so the domain and the plotted points share one clock. Returns {windowStart, windowEnd} UTC-epoch ms.
 */
function resolveChartWindow(panelSpec, scope, zoom) {
  const ms = (iso) => {
    const d = parseUtc(iso);
    return d ? d.getTime() : null;
  };
  /* 1. A transient brush-zoom is the viewer's explicit request on THIS panel — it wins, exactly as it does in
        buildRunBody (an absolute window overrides the relative `hours` server-side). */
  if (zoom && zoom.startIso && zoom.endIso) {
    const a = ms(zoom.startIso);
    const b = ms(zoom.endIso);
    if (a != null && b != null && b > a) return { windowStart: a, windowEnd: b };
  }
  /* 2. The per-panel pin (the #2788 effectivePin the "Pinned" badge also reads): absolute wins with its own end;
        relative rides the now-anchored branch below. */
  const pin = effectivePin(panelSpec);
  if (pin && pin.windowStart) {
    const a = ms(pin.windowStart);
    const b = ms(pin.windowEnd);
    if (a != null && b != null && b > a) return { windowStart: a, windowEnd: b };
  }
  /* 3. Relative: a relative pin's hours, else the live view scope's hours, else the endpoint's own default —
        then CLAMPED to the same [1, MaxWindowHours] ceiling the run endpoint applies (Math.Clamp there). The
        server clamps a relative `hours` unconditionally at run time and serves at most MaxWindowHours of data, so
        an unclamped axis over a larger stored/imported `range.hours` (or legacy per-panel `hours`) would be wider
        than the window actually served — the exact axis-vs-window disagreement this fix forbids. In-range values
        (everything the UI pickers can produce) pass through unchanged. */
  const rawHours =
    pin && typeof pin.hours === "number" && pin.hours >= 1
      ? pin.hours
      : scope && typeof scope.hours === "number" && scope.hours >= 1
        ? scope.hours
        : DEFAULT_COMPOSE_HOURS;
  const hours = Math.max(1, Math.min(rawHours, MAX_COMPOSE_WINDOW_HOURS));
  const windowEnd = Date.now();
  return { windowStart: windowEnd - hours * 3600000, windowEnd };
}

/**
 * The pinned-window badge (#2735, #2788): shown in the card header of any panel that overrides the scope bar's
 * time range — a #2735 `range` pin OR a per-panel `hours` override (both resolved by effectivePin) — so it is
 * always visible WHICH panels are pinned to their own window and which are live on the scope bar; without it the
 * scope bar's time range would silently lie for pinned panels. Server scope still applies to a pinned panel (the
 * pin is a window, not a server), which the tooltip spells out.
 */
function pinBadge(panelSpec) {
  const range = effectivePin(panelSpec);
  if (!range) return null;
  const label = pinRangeLabel(range);
  return el("span", {
    class: "pin-badge",
    title:
      "This cell is pinned to its own time window (" + label + "), so the scope bar's time range does not " +
      "apply to it. The server scope still does.",
    text: "Pinned: " + label,
  });
}

/* The pin label helpers live in util.js (#8577) so panels.js can name a read's pinned window with the same text; re-exported for notebook.js. */
export { pinRangeLabel };

/* The drill and zoom each composed panel holds (#7923), at MODULE scope so the poll's rebuild of the grid draws them again.
   Keyed by composedPanelId (slot, title or id, server), so each server's panel has its own entry. Each entry remembers the
   scope (page address + preset range + the view's variable values) it was made under, and a lookup under any other scope
   drops it. So the first visit to another server starts unzoomed and undrilled, a return to an earlier server under the same
   range and variables brings back what was held there, and a range or variable change drops it. The reader's own clear
   (the chip's ×) sets null and removes the entry. */
const composedViews = new Map();

/** The view's variable values as one stable string: the same values in another key order are the same scope. */
function variableScope(values) {
  if (!values || typeof values !== "object") return "";
  return JSON.stringify(Object.keys(values).sort().map((k) => [k, values[k]]));
}

/** The { drill, zoom } held for composed panel `id` under `scope`, or null. A different scope drops the entry. */
export function getComposedView(id, scope) {
  const h = composedViews.get(id);
  if (!h) return null;
  if (h.scope !== scope) {
    composedViews.delete(id);
    return null;
  }
  return h;
}

/** Hold the drill and zoom for composed panel `id` under `scope`; both null removes the entry. */
export function setComposedView(id, scope, drill, zoom) {
  if (!drill && !zoom) composedViews.delete(id);
  else composedViews.set(id, { scope, drill, zoom });
}

/**
 * The per-card drill controller (design D6): runs the panel, and — when the viewer clicks a categorical mark —
 * re-runs it with a TRANSIENT drill filter pinning that mark's group value(s). The drill is view-state only: it is
 * never persisted (the stored definition renders verbatim), and a "clear" chip pops back to the base spec. Each new
 * selection REPLACES the drill (a simple "you are viewing X" model), so drilling never stacks into a dead end.
 */
function driveComposedPanel(body, panelSpec, scope, onSettled, slot = null, gate = null) {
  /* #7923: the drill and the brush-zoom are held at module scope under the panel's identity and the page's scope, like the
     legend's hidden series, so the poll's staged rebuild of this panel draws what the reader set instead of a full-window
     chart. A panel with no slot (the editor preview) has no stable identity, so it holds nothing. */
  const holdId = slot != null ? composedPanelId(panelSpec, scope, slot) : null;
  /* The view's variable values are part of the hold scope: a variable edit rebuilds every panel and must drop a drill that
     the variable may filter on, as it did before the hold (legend hiding keeps its own scope below). */
  const holdScope = chartZoomScope(scope ? scope.hours : null) + "|" + variableScope(scope ? scope.values : null);
  const held = holdId != null ? getComposedView(holdId, holdScope) : null;
  let drill = held ? held.drill : null; // { keys: [{dimension, value}] } or null
  let zoom = held ? held.zoom : null; // { startIso, endIso } or null (#1606 brush-zoom — view-state only, like the drill)
  let firstRun = true; // onSettled (#4222) fires once, for the initial load only — a later drill/zoom re-run is
                        // user-driven and already past whatever concurrency budget gated the first load.
  function hold() {
    if (holdId != null) setComposedView(holdId, holdScope, drill, zoom);
  }
  function onDrill(next) {
    drill = next && Array.isArray(next.keys) && next.keys.length ? next : null;
    hold();
    run(true);
  }
  function onZoomChange(next) {
    zoom = next && next.startIso && next.endIso ? next : null;
    hold();
    run(true);
  }
  function run(sendAgain = false) {
    const spec = drill ? withDrillFilters(panelSpec, drill) : panelSpec;
    const done = firstRun ? onSettled : null;
    firstRun = false;
    return renderComposedInto(body, spec, scope, { drill, onDrill, zoom, onZoomChange, panelSlot: slot, onRetry: retry, sendAgain: sendAgain === true }).finally(() => {
      if (done) done();
    });
  }
  /* #7257: the Retry button on a failed read runs this panel again through the page's gate, like its first load. */
  function retry() {
    if (!gate) {
      run(true);
      return;
    }
    mount(body, waitingStrip());
    gate(() => run(true), true);
  }
  if (gate) gate(run);
  else run();
}

/** A base panel spec + the drill's pinned filters (design D6): each key becomes an `eq` filter appended to the
 *  panel's own filters. The value is a scalar string — the run endpoint treats it as a single literal (no comma
 *  splitting server-side), so a category containing a comma pins correctly. Never mutates the base spec. */
function withDrillFilters(spec, drill) {
  const extra = drill.keys.map((k) => ({ dimension: k.dimension, op: "eq", value: k.value }));
  return { ...spec, filters: [...(Array.isArray(spec.filters) ? spec.filters : []), ...extra] };
}

/** The run's partial-window notice in the browser's zone (#4966). The server writes `notice` with its instants in UTC,
 *  which is all an MCP client can use, but every time this page prints is in the browser's zone (localTime): a notice
 *  that said "2026-01-02 00:00 UTC" above a chart on a local axis mixed two clocks. When the notice is the data-start
 *  one, the answer also carries the instants it names (`data_start_utc`, `window_start_utc`, `window_end_utc`) and the
 *  sentence itself (`data_start_note`), so the sentence is written again by windowNoteText, the composition the server
 *  page's grid notes use, and put back in place; a row-cap sentence beside it stays as sent. A field that is missing or
 *  unreadable, or a notice that does not hold the sentence (the tier notice, which names no instant), is drawn as sent. */
export function composedNoticeText(data) {
  const notice = data.notice;
  const sentence = data.data_start_note;
  if (typeof notice !== "string" || typeof sentence !== "string" || !sentence || !notice.includes(sentence)) return notice;
  const local = windowNoteText({
    window_truncated: true,
    truncation_note: sentence,
    data_start_utc: data.data_start_utc,
    window_start_utc: data.window_start_utc,
    window_end_utc: data.window_end_utc,
  });
  return typeof local === "string" && local ? notice.split(sentence).join(local) : notice;
}

/** Run a composed panel and fill `body` with the chart (or the empty/error state). Used by the card + the live
 *  preview. `opts` (design D5/D6): {drill, onDrill} drive the transient drill-down chip + mark clicks. */
export async function renderComposedInto(body, panelSpec, scope, opts = {}) {
  /* #9357: a cell the store stopped at its statement timeout is not sent again by the page's own refresh. The key is the run
     the cell would send, so a different window, server, variable, drill or zoom is a different cell and always runs. A click
     (opts.sendAgain: the Retry button, a drill or zoom change) and a manual or non-poll render (forgetStoppedCells) run it. */
  const stoppedKey = JSON.stringify(buildRunBody(panelSpec, scope, opts.zoom));
  const stopped = opts.sendAgain ? null : stoppedCells.get(stoppedKey);
  if (stopped) {
    mountComposedError(body, stopped, opts);
    return;
  }
  mount(body, loadingStrip());
  /* #7257: a read the service refuses busy (429) is sent once more after its Retry-After, as the by-tag page does (#6800). */
  const res = await retryOnceWhenBusy(() => runCompose(panelSpec, scope, opts.zoom), (seconds) => mount(body, busyRetryStrip(seconds)));
  if (res.kind === "error") {
    if (res.reason === STATEMENT_TIMEOUT_REASON) stoppedCells.set(stoppedKey, res);
    else stoppedCells.delete(stoppedKey);
    mountComposedError(body, res, opts);
    return;
  }
  stoppedCells.delete(stoppedKey);
  const data = res.data || {};
  /* Resolve annotation display names off the catalog (data-driven, not hardcoded) only when there are markers to
     draw; getCatalog is a cached promise, so this is effectively free after the first page load. */
  let annotationMeta = null;
  if (isTimeSeriesViz(panelSpec.viz) && Array.isArray(data.annotations) && data.annotations.length) {
    annotationMeta = await annotationMetaMap().catch(() => null);
  }
  /* #7668: a panel with a second line names each line from its measure's catalog display name, so it needs the catalog's names. */
  let measureNames = null;
  if (isTimeSeriesViz(panelSpec.viz) && panelSpec.overlay) {
    measureNames = await measureNameMap().catch(() => null);
  }
  try {
    /* #2802: resolve the panel's x-axis DOMAIN window from the SAME inputs buildRunBody used (zoom → pin →
       scope), so the drawn axis matches the window the rows were fetched over. renderComposedResult has no
       `scope`, so it is resolved here (where scope + zoom both live) and threaded through opts. */
    const chartWindow = resolveChartWindow(panelSpec, scope, opts.zoom);
    const nodes = [renderComposedResult(data, panelSpec, { ...opts, annotationMeta, measureNames, chartWindow, scope })];
    /* The run endpoint's partial-window notice (#1665, #4953): a caveat that the panel did not cover the whole
       requested window. The chosen tier's retention could not cover it, OR the panel's own data starts after
       the window does, OR the row cap truncated the result. Good data, honestly caveated, above the chart.
       No notice means no gap. */
    /* #7668: the validator's warnings for this panel (a /sec perfmon counter charted as its running total), the same sentences a save shows (#7565). They
       are advice about the definition, drawn as a note on the panel; the stored definition is never changed. A panel with none draws nothing extra. */
    for (const warning of savedViewWarnings(data).reverse()) nodes.unshift(noticeStrip(warning));
    if (typeof data.notice === "string" && data.notice) nodes.unshift(noticeStrip(composedNoticeText(data)));
    mount(body, nodes);
  } catch (e) {
    mount(body, errorStrip("Could not render this panel: " + (e && e.message ? e.message : String(e))));
  }
}

/** The failed-run draw: the message, the Retry button, and the drill and zoom chips above them. */
function mountComposedError(body, res, opts) {
  /* Keep the drill AND zoom chips (with their clears) above a failed run so the viewer can always pop
     back — a historical zoom can legitimately land on a window this store can't serve. */
  const nodes = [errorStrip(res.message || "Could not run this panel.")];
  if (opts.onRetry) nodes.push(retryButton(opts.onRetry));
  if (opts.zoom && opts.onZoomChange) nodes.unshift(zoomChip(opts.zoom, opts.onZoomChange));
  if (opts.drill && opts.onDrill) nodes.unshift(drillChip(opts.drill, opts.onDrill));
  mount(body, nodes);
}

/** #9357: the answers of cells the store stopped at its statement timeout, by the run each would send. The service marks that
 *  answer with `reason: "statement_timeout"` beside its unchanged 400 text. */
const STATEMENT_TIMEOUT_REASON = "statement_timeout";
const stoppedCells = new Map();

/** Drops every held statement-timeout answer, so each cell runs again. The page calls it for a render the viewer asked for. */
export function forgetStoppedCells() {
  stoppedCells.clear();
}

/** POST the composed panel to /api/compose/run with the view scope; returns the apiSendRead result ({sql, rows} on data). */
export function runCompose(panelSpec, scope, zoom = null) {
  return apiSendRead("POST", "/api/compose/run", buildRunBody(panelSpec, scope, zoom));
}

/** Build the /api/compose/run body from a panel spec + scope (a per-panel `hours` or `range` overrides the
 *  view range). */
function buildRunBody(panelSpec, scope, zoom = null) {
  const body = { panel: toRunPanel(panelSpec) };
  /* Brush-zoom (#1606): an absolute window wins over `hours` server-side; hours still rides along
     untouched so clearing the zoom needs no special casing. */
  const zoomed = !!(zoom && zoom.startIso && zoom.endIso);
  if (zoomed) {
    body.windowStart = zoom.startIso;
    body.windowEnd = zoom.endIso;
  }
  const s = scope || {};
  if (Array.isArray(s.variables) && s.variables.length) body.variables = s.variables;
  if (s.values && Object.keys(s.values).length) body.values = s.values;
  if (s.server != null) body.server = s.server;
  if (s.hours != null) body.hours = s.hours;
  /* The per-panel WINDOW OVERRIDE — the #2735 per-cell `range` pin, or the composer's legacy per-panel `hours` —
     resolved by the SAME effectivePin() the "Pinned" badge reads, so the window a panel renders on can never
     disagree with the badge that announces it (#2788). Either wins over the view scope above. A transient
     brush-zoom still wins over an absolute pin — it is the viewer's explicit request on THIS panel, and clearing
     it pops back to the pinned window, exactly the zoom-over-hours precedence a live panel has. */
  const pin = effectivePin(panelSpec);
  if (pin) {
    if (pin.windowStart) {
      if (!zoomed) {
        body.windowStart = pin.windowStart;
        body.windowEnd = pin.windowEnd;
      }
    } else {
      body.hours = pin.hours;
    }
  }
  return body;
}

/** The exact compose fields the run endpoint reads — never the frontend-only keys (kind/title/span/hours). */
function toRunPanel(p) {
  const out = { source: p.source, viz: p.viz };
  if (p.measure != null) out.measure = p.measure;
  if (p.ratio != null) out.ratio = p.ratio;
  if (p.aggregate != null && p.aggregate !== "") out.aggregate = p.aggregate;
  if (p.unit != null && p.unit !== "") out.unit = p.unit;
  if (p.timeBucket != null && p.timeBucket !== "" && p.timeBucket !== "none") out.timeBucket = p.timeBucket;
  if (p.topN != null && p.topN !== "") out.topN = p.topN;
  /* #2734 rank-then-bucket residual — forwarded or the stored "(other)" series silently vanishes here. */
  if (p.includeOther === true) out.includeOther = true;
  if (Array.isArray(p.filters) && p.filters.length) out.filters = p.filters;
  if (Array.isArray(p.groupBy) && p.groupBy.length) out.groupBy = p.groupBy;
  /* The second measure (#1606) — passed through verbatim; the run endpoint validates coherence. */
  if (p.overlay && typeof p.overlay === "object" && p.overlay.measure) out.overlay = p.overlay;
  /* Event-annotation sources (design D5) ride only on a time-series spec — the run endpoint rejects them on a
     ranked/scalar panel — so gate on the emitted timeBucket, mirroring the server's rule. */
  if (out.timeBucket && Array.isArray(p.annotations) && p.annotations.length) out.annotations = p.annotations;
  return out;
}

/* ─────────────────────────── result -> chart ─────────────────────────── */

/**
 * Shape a run result ({sql, rows}) into the panel body: the chart for the panel's viz, any partial-fleet / capped
 * note, and a folded "compiled SQL" disclosure (read-only transparency). Empty rows are the honest NO-DATA state
 * (not an error). Returns an array of nodes for the caller to mount.
 */
export function renderComposedResult(result, panelSpec, opts = {}) {
  const rows = Array.isArray(result.rows) ? result.rows : [];
  const nodes = [];
  /* The panel's identity also keys the width its chart was last measured at (#5586), so a poll's rebuild is drawn at it. Unlike the
     legend-hide state this holds nothing a collision could mix up, so a panel with no slot (the editor preview) gets a key too. */
  const widthId = composedPanelId(panelSpec, opts.scope, opts.panelSlot);
  const title = panelSpec.title || measureLabel(panelSpec);

  /* The transient drill-down chip (design D6) sits above the chart whenever a drill is active — with the pinned
     filter(s), a clear, and (for a server dimension) a jump to that server's detail page. The zoom chip (#1606)
     does the same for a brushed window — BOTH must survive the empty state (a historical zoom legitimately
     returns one coarse bucket or nothing, and the viewer must be able to pop back out). */
  const drillNode = opts.drill && opts.onDrill ? drillChip(opts.drill, opts.onDrill) : null;
  const zoomNode = opts.zoom && opts.onZoomChange ? zoomChip(opts.zoom, opts.onZoomChange) : null;

  if (!rows.length) {
    if (drillNode) nodes.push(drillNode);
    if (zoomNode) nodes.push(zoomNode);
    nodes.push(emptyStrip("No data in this window."));
    nodes.push(sqlDisclosure(result.sql));
    return nodes;
  }

  const unit = panelSpec.unit || "";
  const fmt = (v, o) => formatComposedValue(v, unit, o);
  const groupDims = Array.isArray(panelSpec.groupBy) ? panelSpec.groupBy : [];
  /* Render-only reference lines (design D3), in the panel's unit — the chart draws each in-domain value. */
  const thresholds = Array.isArray(panelSpec.thresholds) ? panelSpec.thresholds : null;
  /* A mark-click drills IN by pinning that mark's group value(s) as a filter (design D6); only offered when the
     panel groups by real declared dimensions (the chart shapers attach `drill` per mark). */
  const onSelect = opts.onDrill ? (keys) => opts.onDrill(keys && keys.length ? { keys } : null) : null;

  if (drillNode) nodes.push(drillNode);
  if (zoomNode) nodes.push(zoomNode);

  /* Brush-zoom (#1606): available on every time-series viz; the brushed range re-RUNS the panel on that
     absolute window (bucket resolution + tier routing + the partial-window notice all stay honest). */
  const onZoom = opts.onZoomChange
    ? (fromMs, toMs) => opts.onZoomChange({ startIso: new Date(fromMs).toISOString(), endIso: new Date(toMs).toISOString() })
    : null;

  /* Dual-axis overlay (#1606): an ungrouped line/area with an overlay draws the second measure against its
     own right-hand axis; the rows carry it as `value2`. */
  const overlaySeries =
    panelSpec.overlay && !groupDims.length && (panelSpec.viz === "line" || panelSpec.viz === "area")
      ? {
          key: "value2",
          /* #7668: the measure's display name, and which axis it is read on (the right axis carries the line's colour). */
          label: measureName(panelSpec.overlay.measure || "overlay", opts.measureNames) + " (right axis)",
          color: OVERLAY_COLOR,
          formatValue: (v, o) => formatComposedValue(v, panelSpec.overlay.unit || "", o),
          unit: axisUnit(panelSpec.overlay.unit || ""),
          integerTicks: panelSpec.overlay.unit === "count",
          sizeUnit: panelSpec.overlay.unit || null,
        }
      : null;

  switch (panelSpec.viz) {
    case "line":
    case "area":
    case "stacked":
    case "stacked-bar": {
      /* Only a rank-then-bucket panel with includeOther CAN contain the synthetic residual, and the pivot must
         be told so: several groupBy dimensions are free-form user text (database_name, program_name, login_name,
         host_name), so a plain grouped panel may legitimately hold a row whose value IS "(other)" — sniffing the
         string alone would strip that real member's drill and hold it out of the series cap. */
      const hasResidual = isRankedTimeSeries(panelSpec) && panelSpec.includeOther === true;
      const { points, series, hidden } = pivotTimeSeries(rows, groupDims, overlaySeries ? measureName(panelSpec.ratio || panelSpec.measure, opts.measureNames) : measureLabel(panelSpec), hasResidual);
      /* #5247: the legend hide/isolate state is held under the panel's identity and the page address + range, like the
         zoom of a built-in chart, so it survives the poll's rebuild. A panel with no slot (the editor preview) has no
         stable identity, so it gets no switch rather than a key that might collide. */
      const hiddenId = opts.panelSlot != null ? composedPanelId(panelSpec, opts.scope, opts.panelSlot) : null;
      const hiddenScope = chartZoomScope(opts.scope ? opts.scope.hours : null);
      const allKeys = series.map((x) => x.key).concat(overlaySeries ? [overlaySeries.key] : []);
      const chartHost = hiddenId != null ? el("div", { class: "zoomable-chart" }) : null;
      const drawChart = () => renderLineChart({
          title,
          widthKey: widthId,
          points,
          xKey: "bucket",
          series,
          formatValue: fmt,
          unit: axisUnit(unit),
          clampMax: unit === "percent" ? 100 : null,
          /* A count measure prints through fmtInt, so its gridlines sit on whole numbers: a fractional step on a
             small domain would repeat one label down the axis. */
          integerTicks: unit === "count",
          /* #7488: a kb / mb / gb / tb measure picks its ticks in the unit its labels step up to; any other unit is ignored by the chart. */
          sizeUnit: unit,
          mode: panelSpec.viz,
          /* #13897: the reply's bucket sizes a stacked bar. A line or area judges its gaps by the rows' own steps. */
          bucketMs: panelSpec.viz === "stacked-bar" && result.bucket_minutes > 0 ? result.bucket_minutes * 60000 : null,
          thresholds,
          annotations: annotationLayers(result.annotations, opts.annotationMeta),
          onSelect,
          series2: overlaySeries,
          onZoom,
          /* #2802: the domain window resolved in renderComposedInto (zoom → pin → scope), so a sparse composed
             series plots at its true position across the requested window. A brush-zoom re-runs the panel on its
             absolute window, and resolveChartWindow returns that same window — the zoom keeps winning. */
          windowStart: opts.chartWindow ? opts.chartWindow.windowStart : null,
          windowEnd: opts.chartWindow ? opts.chartWindow.windowEnd : null,
          ...(hiddenId != null
            ? {
                hiddenKeys: getChartHidden(hiddenId, hiddenScope),
                onLegend: (action, key) => {
                  setChartHidden(hiddenId, hiddenScope, nextHiddenKeys(allKeys, getChartHidden(hiddenId, hiddenScope), action, key));
                  mount(chartHost, drawChart());
                },
              }
            : {}),
        });
      if (chartHost) {
        mount(chartHost, drawChart());
        nodes.push(chartHost);
      } else {
        nodes.push(drawChart());
      }
      if (hidden > 0) {
        /* On a rank-then-bucket panel the hidden series are members the author explicitly ASKED to rank, not
           incidental low-priority groups, so the note has to say which promise the chart is not keeping. */
        const rankedMode = isRankedTimeSeries(panelSpec);
        nodes.push(el("div", {
          class: "chart-note",
          text: rankedMode
            ? `+${hidden} of the top ${panelSpec.topN} not shown — a chart draws at most ${MAX_SERIES} series. Lower Top N to see them all.`
            : `+${hidden} more series not shown.`,
        }));
      }
      break;
    }
    case "bar":
      nodes.push(renderBarChart({ title, items: rankedItems(rows, groupDims), formatValue: fmt, unit: axisUnit(unit), thresholds, onSelect, widthKey: widthId }));
      break;
    case "pie":
      /* #13995: the server caps topN at 1000, and says additive:false when the values do not add up. */
      nodes.push(renderPieChart({ title, items: rankedItems(rows, groupDims), formatValue: fmt, onSelect,
        topN: Number(panelSpec.topN) > 0 ? Math.min(Number(panelSpec.topN), 1000) : null, additive: result.additive !== false }));
      break;
    case "scatter": {
      /* Two-measure scatter (#1606): x = the primary (ranked) value, y = the overlay's value2, one point
         per group. Formatters/captions follow each measure's own unit. */
      const overlayUnit = panelSpec.overlay ? panelSpec.overlay.unit || "" : "";
      nodes.push(
        renderScatterChart({
          title,
          items: scatterItems(rows, groupDims),
          formatX: fmt,
          formatY: (v, o) => formatComposedValue(v, overlayUnit, o),
          unitX: axisUnit(unit),
          unitY: axisUnit(overlayUnit),
          sizeUnitX: unit,
          sizeUnitY: overlayUnit,
          onSelect,
          widthKey: widthId,
        })
      );
      break;
    }
    case "stat":
      nodes.push(renderScalar(rows, panelSpec, fmt));
      break;
    case "table":
    default:
      nodes.push(renderComposedTable(rows, unit, panelSpec, opts.scope, opts.panelSlot));
      break;
  }

  if (typeof result.partial_bucket_note === "string" && result.partial_bucket_note) {
    nodes.push(el("div", { class: "chart-note", text: result.partial_bucket_note }));
  }

  const partial = partialFleetNote(groupDims);
  if (partial) nodes.push(partial);
  nodes.push(sqlDisclosure(result.sql));
  return nodes;
}

/* ─────────────────────────── row shaping ─────────────────────────── */

/**
 * Pivot TIME SERIES rows into charts.js's {points, series} shape. With no group-by it is one series (the measure);
 * with a group-by, one series per distinct dimension combination, values re-keyed per bucket. Series are capped to
 * MAX_SERIES by total magnitude (the rest reported as `hidden`) so a high-cardinality group stays legible.
 */
export function pivotTimeSeries(rows, groupDims, label, hasResidual = false) {
  if (!groupDims.length) {
    /* value2 (#1606) rides into each point so a dual-axis overlay can read it; absent = undefined = inert. */
    const points = rows.map((r) => ({ bucket: r.bucket, value: numOrNull(r.value), value2: numOrNull(r.value2) }));
    return { points, series: [{ key: "value", label, color: CATEGORICAL_COLORS[0] }], hidden: 0 };
  }

  const totals = new Map(); // seriesKey -> running total (for the top-N cut)
  const labels = new Map(); // seriesKey -> display label
  const drills = new Map(); // seriesKey -> drill keys [{dimension, value}] (design D6)
  const byBucket = new Map(); // bucket -> point object
  const order = []; // seriesKey first-seen order; only the input to the ranking below, never the color order (#7563)
  const residual = new Set(); // seriesKeys that are the #2734 synthetic "(other)" fold

  for (const r of rows) {
    /* "s:"-prefixed so a group value equal to "bucket"/"value" can never collide with a point object's own keys. */
    const key = "s:" + JSON.stringify(groupDims.map((d) => (r[d] == null ? "" : String(r[d]))));
    if (!labels.has(key)) {
      labels.set(key, comboLabel(r, groupDims));
      drills.set(key, buildDrillKeys(r, groupDims));
      totals.set(key, 0);
      /* Read residual-ness off the ROW's dimension values, never by re-parsing the joined label — a real value
         containing the label's " / " separator would otherwise be mistaken for a residual combo. */
      if (hasResidual && isResidualRow(r, groupDims)) {
        residual.add(key);
        /* The #2734 residual is synthetic — the compiler's CASE fold, not a stored value — so an eq filter on it
           matches nothing and a drill would always land on an empty panel. Non-drillable for exactly the reason a
           "(none)" bucket already is. Suppressed HERE, not in buildDrillKeys, because only the whole-row fold is
           the residual: a real member that merely happens to be NAMED "(other)" on one of several dimensions is a
           stored value the server can filter to, and it keeps its drill. (#2737's "(ad hoc)" likewise stays
           drillable — the server COALESCEs the real column to it, so filtering to it works.) */
        drills.set(key, null);
      }
      order.push(key);
    }
    const v = numOrNull(r.value);
    totals.set(key, totals.get(key) + (v || 0));
    let pt = byBucket.get(r.bucket);
    if (!pt) {
      pt = { bucket: r.bucket };
      byBucket.set(r.bucket, pt);
    }
    pt[key] = v;
  }

  /* The #2734 residual is "everything else", so it is routinely the largest-magnitude series — under a plain
     magnitude cut it would evict a member the author EXPLICITLY ranked, replacing a real winner with a synthetic
     bucket. It is held out of the competition instead: real members fill the cap on their own merits, and the
     residual rides along in its own slot (it is what keeps the visible buckets summing to the window total, so
     dropping it would make a partial chart look complete). */
  /* #7563: the rows arrive in no set order (the statement ends ORDER BY bucket, so rows inside one bucket have none, and the oldest
     bucket moves with the window), so a color given by first-seen order moved when the page loaded again. The series are ranked
     by what the rows hold instead: largest total first, the name as the tie-break, and the colors follow that rank. The same
     ranking picks the MAX_SERIES that stay, so a tie at the cut also falls by name and not by arrival. */
  const byRank = (a, b) => totals.get(b) - totals.get(a) || compareText(labels.get(a), labels.get(b)) || compareText(a, b);
  const residualKeys = order.filter((k) => residual.has(k)).sort(byRank);
  const realKeys = order.filter((k) => !residual.has(k)).sort(byRank);

  let keptReal = realKeys;
  let hidden = 0;
  if (realKeys.length > MAX_SERIES) {
    keptReal = realKeys.slice(0, MAX_SERIES);
    hidden = realKeys.length - keptReal.length;
  }

  /* The residual goes last, so it reads as the backdrop. */
  const keptKeys = keptReal.concat(residualKeys);

  const series = keptKeys.map((key, i) => ({
    key,
    label: labels.get(key),
    color: CATEGORICAL_COLORS[i % CATEGORICAL_COLORS.length],
    drill: drills.get(key),
  }));
  return { points: [...byBucket.values()], series, hidden };
}

/** Code-unit order, the same on every machine (localeCompare follows the browser's locale, which would let two readers see two color orders). */
function compareText(a, b) {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Whether a panel spec is the #2734 rank-then-bucket mode (both keys set) — the server's own rule. */
function isRankedTimeSeries(panelSpec) {
  return !!(panelSpec && panelSpec.timeBucket && panelSpec.topN != null && panelSpec.topN !== "");
}

/** Whether a row is the #2734 synthetic residual: the compiler's CASE fold sets EVERY group dimension to the
 *  sentinel at once, so a real member that merely happens to be named "(other)" on one of several dimensions is
 *  not mistaken for it. */
function isResidualRow(row, dims) {
  return dims.length > 0 && dims.every((d) => row[d] === OTHER_SERIES_LABEL);
}

/** Shape RANKED rows into charts.js's items[] ({label, value, color, drill}); the category is the group-by combo,
 *  and `drill` (design D6) carries the row's declared group-dimension values so a click can filter to that category. */
export function rankedItems(rows, groupDims) {
  const dims = groupDims.length ? groupDims : otherColumns(rows[0]);
  return rows.map((r, i) => ({
    label: dims.length ? comboLabel(r, dims) : "value",
    value: numOrNull(r.value),
    color: CATEGORICAL_COLORS[i % CATEGORICAL_COLORS.length],
    /* Only DECLARED group-by dims are drillable — a fallback otherColumns() dim isn't a catalog dimension the run
       endpoint would accept as a filter, so it stays non-drillable. */
    drill: groupDims.length ? buildDrillKeys(r, groupDims) : null,
  }));
}

/** A group-by combo's display label — the dimension values joined by " / " (a null/empty value reads as "(none)"). */
function comboLabel(row, dims) {
  return dims
    .map((d) => {
      const v = row[d];
      return v == null || v === "" ? "(none)" : String(v);
    })
    .join(" / ");
}

/** The non-`value` columns of a row (the fallback category keys when a ranked result carries no declared group-by).
 *  `value2` (#1606, the overlay's column) is excluded the same way — it is a measure, never a category. */
function otherColumns(row) {
  return row ? Object.keys(row).filter((k) => k !== "value" && k !== "bucket" && k !== "value2") : [];
}

/** Shape scatter rows (#1606) into charts.js's items[]: x = the primary value, y = the overlay's value2, one
 *  point per ranked group; `drill` carries the declared group-dimension values exactly like rankedItems. */
function scatterItems(rows, groupDims) {
  return rows.map((r) => ({
    label: groupDims.length ? comboLabel(r, groupDims) : "value",
    x: numOrNull(r.value),
    y: numOrNull(r.value2),
    drill: groupDims.length ? buildDrillKeys(r, groupDims) : null,
  }));
}

/* ─────────────────────────── scalar + table renderers ─────────────────────────── */

/** A single-aggregate SCALAR result as one big stat tile (the same .stats/.stat markup the v1 stat viz uses). */
function renderScalar(rows, panelSpec, fmt) {
  const value = rows[0] ? rows[0].value : null;
  return el("div", { class: "stats" }, [
    el("div", { class: "stat" }, [
      el("div", { class: "value", text: fmt(value) }),
      el("div", { class: "label", text: panelSpec.title || measureLabel(panelSpec) }),
    ]),
  ]);
}

/** Any result as a table of its returned columns — bucket localized, value formatted in the unit, dims as text.
 *  Drawn through the shared grid (panels.js gridTable) so it sorts, filters, copies and exports like every other
 *  table. Sort, Copy and the CSV read the RAW row (the stored bucket instant, the value as returned); the cells show
 *  the formatted text. The grid's state is keyed by the panel's identity and the server it ran for. */
function renderComposedTable(rows, unit, panelSpec = {}, scope = null, slot = null) {
  const keys = Object.keys(rows[0] || {});
  if (!keys.length) return emptyStrip("No columns to show.");
  const columns = keys.map((c) => {
    if (c === "value") return { key: c, label: columnLabel(c), align: "right", display: (r) => formatComposedValue(r[c], unit) };
    if (c === "bucket") return { key: c, label: columnLabel(c), format: "time", display: (r) => localBucket(r[c]) };
    return { key: c, label: columnLabel(c), display: (r) => (r[c] == null || r[c] === "" ? "—" : String(r[c])) };
  });
  /* An untitled composed panel has title "" and no id, so the name alone would give every one the same key. `||`
     lets an empty title fall through to the measure, and `slot` (the panel's position on its view, from the caller)
     keeps two panels with the same title or measure apart. */
  const id = composedPanelId(panelSpec, scope, slot);
  return gridTable(rows, { id, title: panelSpec.title || measureLabel(panelSpec), columns });
}

/** The stable identity of a composed panel on its view: its position (`slot`), its own id/title/measure and the server
 *  it ran for. Nothing in it changes when the panel is rebuilt (the poll) — no row count, no timestamp, no array
 *  index of the result — so state held under it (the grid's sort, a chart's hidden legend entries) survives a repaint
 *  and cannot reach another panel. */
function composedPanelId(panelSpec, scope, slot) {
  return "composed|" + (slot ?? "") + "|" + (panelSpec.id || panelSpec.title || panelSpec.measure || panelSpec.ratio || "") + "|" + (scope && scope.server != null ? scope.server : "");
}

/** A table header for a result column: "Value" gains its unit, "bucket" -> "Time", a dim name is humanized. */
function columnLabel(c) {
  if (c === "bucket") return "Time";
  if (c === "value") return "Value";
  return humanize(c);
}

/** Localize a naive-UTC bucket timestamp for the table's Time column. */
function localBucket(s) {
  if (!s || typeof s !== "string") return "—";
  const hasZone = /[zZ]$|[+\-]\d\d:?\d\d$/.test(s);
  const d = new Date(hasZone ? s : s + "Z");
  return isNaN(d.getTime()) ? String(s) : d.toLocaleString();
}

/* ─────────────────────────── formatting ─────────────────────────── */

/**
 * Format a composed value already scaled to `unit` (the compiler did the conversion, so we FORMAT, never re-scale):
 * percent -> "n.n%", count -> integer, ratio -> a 0..1 fraction, bytes/pages -> integer + unit, any other unit
 * (ms/s/min/kb/mb/gb/…) -> "n.n unit", and a bare number when there is no unit.
 */
export function formatComposedValue(v, unit, o) {
  if (v == null || isNaN(v)) return "—";
  const n = Number(v);
  /* The second argument is the axis tick step the chart passes (#6158): enough decimals that no two ticks read alike. */
  if (unit === "percent") return fmtNum(n, tickPlaces(o, 1)) + "%";
  if (unit === "count") return fmtInt(n, o);
  if (unit === "ms") return fmtMs(n, o);
  if (unit === "ratio") return fmtNum(n, tickPlaces(o, 3));
  if (unit === "bytes" || unit === "pages") return fmtInt(n, o) + " " + unit;
  /* kb / mb / gb / tb read "MB" and step up to "GB" past 1,024, as the rest of the web writes sizes (fmtMb). */
  const sized = fmtSize(n, unit, o);
  if (sized != null) return sized;
  if (unit) return fmtNum(n, tickPlaces(o, 1)) + " " + unit;
  return fmtNum(n, tickPlaces(o, 1));
}

/* #7552: an axis tick keeps only the decimals its step needs (a 200 step reads 800 s, not 800.0 s); a tooltip or table cell (no step) keeps `min`. */
function tickPlaces(o, min) {
  return o && typeof o === "object" && o.step > 0 ? tickDecimals(o.step) : min;
}

/** The short y-axis unit caption: "%" for percent, the bare unit for a real unit, null for count/ratio (unitless-ish). */
function axisUnit(unit) {
  if (unit === "percent") return "%";
  /* A size's tick labels carry their own unit ("512 MB", "78.1 GB"), and one caption cannot name both. */
  if (!unit || unit === "count" || unit === "ratio" || unit === "ms" || fmtSize(0, unit) != null) return null;
  return unit;
}

/* ─────────────────────────── small helpers ─────────────────────────── */

/** The measure/ratio's catalog key as a fallback panel title (the composer usually sets a real title). */
function measureLabel(panelSpec) {
  return panelSpec.title || panelSpec.measure || panelSpec.ratio || "Metric";
}

/** #7668: a measure's display name from the catalog map (key -> name), else its key humanized. A panel with ONE line keeps the panel's title (measureLabel);
 *  a panel with a second line names each line, since the title belongs to neither. */
function measureName(key, names) {
  return (names && names.get(key)) || humanize(key);
}

/** snake_case -> Title Case, mirroring derive.js's humanizeKey (kept local so this module imports nothing DOM-y). */
function humanize(key) {
  return String(key == null ? "" : key)
    .replace(/_/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .replace(/\b\w/g, (c) => c.toUpperCase());
}

/** A number or null (never NaN) — the chart readers treat null as a gap. */
function numOrNull(v) {
  if (v == null || v === "") return null;
  const n = Number(v);
  return isNaN(n) ? null : n;
}

/* ─────────────────────────── D5 annotations + D6 drill-down ─────────────────────────── */

/** Whether a viz is a time-series chart (the only shape event annotations overlay). */
function isTimeSeriesViz(viz) {
  return viz === "line" || viz === "area" || viz === "stacked" || viz === "stacked-bar";
}

/** The drill keys for a row (design D6): one {dimension, value} per declared group dimension, so a click pins that
 *  exact category/combo. Returns null when any dimension value is null/empty (a "(none)" bucket can't be filtered to). */
function buildDrillKeys(row, dims) {
  if (!Array.isArray(dims) || !dims.length) return null;
  const keys = [];
  for (const d of dims) {
    const v = row[d];
    if (v == null || v === "") return null;
    keys.push({ dimension: d, value: String(v) });
  }
  return keys.length ? keys : null;
}

/**
 * Reshape the run response's `annotations` ([{source, events:[{ts,label}]}], in requested order) into the chart's
 * layer shape ([{source, displayName, events}]), resolving each source's display name off the catalog map (falling
 * back to a humanized key). Sources with no events in the window are dropped so the annotation key stays meaningful.
 */
function annotationLayers(resultAnnotations, meta) {
  if (!Array.isArray(resultAnnotations) || !resultAnnotations.length) return null;
  const layers = [];
  for (const a of resultAnnotations) {
    const events = Array.isArray(a.events) ? a.events : [];
    if (!events.length) continue;
    const m = meta && typeof meta.get === "function" ? meta.get(a.source) : null;
    layers.push({ source: a.source, displayName: (m && m.displayName) || humanize(a.source), events });
  }
  return layers.length ? layers : null;
}

/** A cached key -> {displayName} map of the catalog's annotation sources (design D5), so the chart legend/tooltip
 *  use the same display names the composer offered. getCatalog() is itself cached, so this resolves once per load. */
let _annotationMetaPromise = null;
function annotationMetaMap() {
  if (!_annotationMetaPromise) {
    _annotationMetaPromise = getCatalog().then((cat) => {
      const map = new Map();
      for (const a of ((cat && cat.compose) || {}).annotationSources || []) {
        if (a && a.key) map.set(a.key, { displayName: a.displayName || a.key });
      }
      return map;
    });
  }
  return _annotationMetaPromise;
}

/** A cached key -> display name map of the catalog's measures and ratios (#7668), for the legend of a panel with a second line. */
let _measureNamesPromise = null;
function measureNameMap() {
  if (!_measureNamesPromise) {
    _measureNamesPromise = getCatalog().then((cat) => {
      const map = new Map();
      for (const m of ((cat && cat.compose) || {}).measures || []) {
        if (m && m.key && m.displayName) map.set(m.key, m.displayName);
      }
      return map;
    });
  }
  return _measureNamesPromise;
}

/**
 * The transient drill-down chip (design D6): the pinned filter(s) as text, a "clear" that pops back to the base
 * spec, and — when a pinned dimension is `server` — a jump to that server's existing detail page. Every value is
 * textContent (R4/XSS); the chip is view-state only (the stored definition is never touched).
 */
/** The dual-axis overlay's FIXED series color (#1606) — a purple outside CATEGORICAL_COLORS (#7401), so it can never
 *  collide with the primary series' CATEGORICAL_COLORS[0] on an ungrouped chart. */
const OVERLAY_COLOR = "#ba68c8";

function drillChip(drill, onDrill) {
  const parts = drill.keys.map((k) => humanize(k.dimension) + " = " + k.value);
  const chip = el("div", { class: "drill-chip" }, [
    el("span", { class: "drill-label", text: "Filtered: " + parts.join(", ") }),
  ]);
  const serverKey = drill.keys.find((k) => k.dimension === "server");
  if (serverKey) {
    const open = el("button", { class: "btn small drill-open", type: "button", text: "Open server page →" });
    open.addEventListener("click", () => navigateServer(serverKey.value));
    chip.appendChild(open);
  }
  const clear = el("button", { class: "btn small drill-clear", type: "button", title: "Clear drill-down", "aria-label": "Clear drill-down", text: "×" });
  clear.addEventListener("click", () => onDrill(null));
  chip.appendChild(clear);
  return chip;
}

/** A soft note when a panel groups by server: a fleet-wide group only lists servers that collect the measure. */
function partialFleetNote(groupDims) {
  if (!groupDims.includes("server")) return null;
  return el("div", { class: "chart-note", text: "Only servers collecting this measure appear." });
}

/** The folded, read-only "compiled SQL" disclosure (transparency; progressive disclosure keeps it out of the way). */
function sqlDisclosure(sql) {
  if (!sql) return null;
  return disclosure("View compiled SQL", el("pre", { class: "compiled-sql", text: sql }), { max: 40 });
}
