/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #6293: the Query Heatmap as a colour grid, as the desktop Viewer draws it: time across, the 7 magnitude buckets down (the slowest at
   the top), each cell shaded by how many distinct queries fell in it. A metric picker (the Viewer's, minus logical reads), the cell's
   values on hover, and on a selected cell "Show Active Queries at This Time", which opens the Active Queries tab at that moment through
   the same chart-menu mechanism the line charts use (openServerTabAt). "Show as table" keeps the old table of the same cells, for a
   screen reader (the grid is a picture) and for a phone. The read is get_query_heatmap and has not changed. */

import { el, mount, axisTime, localTime, readTool, readErrorStrip, loadingStrip } from "../util.js";
import { renderPanel, gridTable, getPanelSignal, setPanelSignal } from "../panels.js";
import { HEATMAP_METRICS, HEATMAP_SHADES, heatmapBinMinutes, HEATMAP_CELL_LIMIT, buildHeatmap, heatmapDrillMs, heatmapCellText, heatmapTimeMs } from "./query-heatmap-model.js";

/* The picks, at module scope so the 60 s rebuild of the tab (a new card every time) keeps them. `view` is null until the reader chooses;
   until then a phone-width window opens on the table. */
/* The chart menu's own item text (charts.js CHART_MENU_LABELS.atQueries), so the two read the same. */
const AT_QUERIES_LABEL = "Show Active Queries at This Time";
const pick = { metric: HEATMAP_METRICS[0].value, view: null };

function narrowScreen() {
  return typeof window !== "undefined" && typeof window.matchMedia === "function" && window.matchMedia("(max-width: 600px)").matches;
}

/** Whether the card opens on its table: the reader's pick, or a phone-width window before any pick. */
function opensOnTable() {
  return pick.view === "table" || (pick.view == null && narrowScreen());
}

function oneLine(text, max) {
  const flat = String(text || "").replace(/\s+/g, " ").trim();
  return flat.length > max ? flat.slice(0, max) + "..." : flat;
}

/* #12018: the first read leaves out the whole-text lookup (`texts_on_demand`), and a cell that still needs it comes back with an empty text and
   `top_query_text_pending`. The grid paints from that read. The hover and selection line fills a pending cell's text from a read of the one hour
   that holds it (every pending cell of that hour is filled by it, so an hour is read once), and "Show as table" reads the full form once. */
const HOVER_DELAY_MS = 150;
const HOUR_MS = 3600000;
const cellKey = (c) => heatmapTimeMs(c.time_bucket) + "|" + c.bucket_index + "|" + c.top_query_hash;

/** The window of the small read that holds the text of a cell starting at `ms`: the hour that holds it when bins divide the hour, else the cell's own bin. */
export function heatmapTextWindow(data, ms) {
  const binMinutes = Number(data.bucket_minutes) > 0 ? Number(data.bucket_minutes) : 5;
  const winEnd = heatmapTimeMs(data.window_end);
  const cap = (end) => (Number.isFinite(winEnd) ? Math.min(end, winEnd) : end);
  if (binMinutes <= 60 && 60 % binMinutes === 0) {
    const hourEnd = (Math.floor(ms / HOUR_MS) + 1) * HOUR_MS;
    return { key: "h" + hourEnd, hours: 1, asOfMs: cap(hourEnd) };
  }
  const binEnd = ms + binMinutes * 60000;
  return { key: "b" + ms, hours: Math.ceil(binMinutes / 60), asOfMs: cap(binEnd) };
}

let drawCount = 0;

/**
 * The grid, its legend, the hover/selection detail line and the table, for one answer of get_query_heatmap.
 * `opts` is { server, columns, desc }: the table's columns and descriptor (`desc` is what renderPanel passed).
 */
export function renderHeatmapBody(data, opts) {
  const mine = ++drawCount;
  const stale = () => mine !== drawCount || (opts.signal && opts.signal.aborted);
  const grid = buildHeatmap(data);
  const metric = HEATMAP_METRICS.find((m) => m.value === data.metric) || HEATMAP_METRICS[0];
  const metricWord = metric.label.replace(/ \(ms\)$/, "");
  const spansDays = grid.empty ? false : grid.columns * grid.binMs > 20 * 3600000;
  const whenOf = (ms) => localTime(new Date(ms).toISOString());

  const hasPending = (data.cells || []).some((c) => c && c.top_query_text_pending);
  const readParams = (extra) => ({ server: opts.server, metric: data.metric, limit: HEATMAP_CELL_LIMIT, bucket_minutes: data.bucket_minutes, ...extra });
  const tableOf = (cells) => gridTable(cells, { ...(opts.desc || {}), id: "qh:" + opts.server, columns: opts.columns, emptyText: (opts.desc && opts.desc.emptyText) || "No cells." });
  const tableView = el("div", { class: "qh-table" }, hasPending ? [] : [tableOf(data.cells || [])]);
  /* Show as table with pending cells: one read of the painted grid's own window and as_of, in the full form, then the table of the painted cells with their texts. */
  let tableLoad = null;
  let tableBuilt = !hasPending;
  const ensureTable = () => {
    if (tableBuilt || tableLoad) return;
    mount(tableView, [loadingStrip()]);
    const load = readTool("get_query_heatmap", readParams({ hours: data.hours_back, as_of: data.window_end }), opts.signal).then((res) => {
      tableLoad = null;
      if (stale() || res.kind === "aborted" || res.kind === "auth") return;
      if (res.kind === "error") {
        mount(tableView, [readErrorStrip(res.message)]);
        return;
      }
      const full = new Map(((res.data && res.data.cells) || []).map((c) => [cellKey(c), c]));
      const cells = data.cells.map((c) => {
        if (!c.top_query_text_pending) return c;
        const f = full.get(cellKey(c));
        return { ...c, top_query_text: f ? f.top_query_text : "", top_query_text_truncated: f ? f.top_query_text_truncated : false, top_query_text_pending: false };
      });
      tableBuilt = true;
      mount(tableView, [tableOf(cells)]);
    });
    tableLoad = load;
  };

  const detailText = el("span", { class: "qh-detail-text", text: "Hover a cell for its values; click one to open Active Queries at that time." });
  const openButton = el("button", { type: "button", class: "btn qh-open", text: AT_QUERIES_LABEL });
  openButton.hidden = true;
  const detail = el("div", { class: "qh-detail", "aria-live": "polite" }, [detailText, openButton]);

  let gridView = null;
  if (!grid.empty) {
    let selected = null;
    let selectedTd = null;
    /* The texts the small reads gave, by cell (bin, bucket, hash), and the reads made, by window: an hour is read once. */
    const texts = new Map();
    const reads = new Map();
    const topOf = (g) => {
      if (!g.cell.top_query_text_pending) return oneLine(g.cell.top_query_text, 120);
      const got = texts.get(cellKey(g.cell));
      return got != null ? oneLine(got, 120) : g.cell.top_query_hash ? "Query hash " + g.cell.top_query_hash : "";
    };
    const textOf = (g, r) => {
      const top = topOf(g);
      return heatmapCellText(whenOf(g.ms), grid.labels[r] || g.cell.bucket_label || "bucket " + r, g.count, metricWord) + (top ? "\n" + top : "");
    };
    const loadTexts = (g) => {
      const win = heatmapTextWindow(data, g.ms);
      if (!reads.has(win.key)) {
        const params = readParams({ hours: win.hours, as_of: new Date(win.asOfMs).toISOString() });
        reads.set(win.key, readTool("get_query_heatmap", params, opts.signal).then((res) => {
          if (res.kind === "data") {
            for (const c of (res.data && res.data.cells) || []) if (c.top_query_text) texts.set(cellKey(c), c.top_query_text);
          } else {
            /* Not kept: the next hover asks again. The hash stays on the line. */
            reads.delete(win.key);
          }
        }));
      }
      return reads.get(win.key);
    };
    let hovered = null;
    const fillText = (g, r, td) => {
      if (!g.cell.top_query_text_pending || texts.has(cellKey(g.cell))) return;
      void loadTexts(g).then(() => {
        if (stale() || !texts.has(cellKey(g.cell))) return;
        td.title = textOf(g, r);
        if (hovered && hovered.g === g) detailText.textContent = textOf(g, r);
        else if (!hovered && selected && selected.g === g) showSelected();
      });
    };
    const showSelected = () => {
      detailText.textContent = selected ? textOf(selected.g, selected.r) : "Hover a cell for its values; click one to open Active Queries at that time.";
      openButton.hidden = !selected;
    };
    openButton.addEventListener("click", () => {
      /* charts.js is loaded on the click, as charts.js itself loads pages/server.js: the tabs build without it until a reader asks for a moment. */
      if (selected) void import("../charts.js").then((m) => m.openServerTabAt(opts.server, heatmapDrillMs(grid, selected.g.ms), "queries"));
    });

    const table = el("table", {
      class: "qh-grid",
      role: "img",
      "aria-label":
        "Query Heatmap by " + metricWord + ": " + grid.cellCount + " cells across " + grid.columns + " time bins of " + grid.binMinutes +
        " minutes. A picture; use Show as table for the values.",
    });
    /* #7542: the columns share the panel's width (app.css: width 100%, fixed layout). The table's minimum keeps each time column at exactly
       6 px, so a narrow window scrolls inside .qh-wrap instead of squeezing the cells away. With border-spacing 1px a row of `columns` time
       cells plus the row head has columns + 2 gaps: 6 * columns + (columns + 2) = 7 * columns + 2. The row head's width is the one
       --qh-head custom property that app.css defines on .qh-grid and also uses for the head cells. */
    table.style.minWidth = "calc(var(--qh-head) + " + (grid.columns * 7 + 2) + "px)";
    /* A label every 12 columns: hourly at the Viewer's 5 minute bins. */
    const tick = grid.columns < 12 ? 1 : 12;
    const head = el("tr", {}, [el("th", { class: "qh-corner" })]);
    for (let c = 0; c < grid.columns; c += tick) {
      const span = Math.min(tick, grid.columns - c);
      /* #7653: the last label sits over whatever columns are left after the 12-column ticks, 1 to 11 when the window starts or ends mid-bin
         or a cut read starts at any bin. A label over fewer columns than a tick has no room its text is sure to fit (a day-qualified time
         needs about a tick's width at 1280 px), and its text ran past the table's edge and gave the panel a sideways scrollbar. It is left
         blank; its columns still count in the row. app.css clips each tick cell, so no label paints past the table at any width. */
      const label = span < tick ? "" : axisTime(new Date(grid.startMs + c * grid.binMs), spansDays);
      head.appendChild(el("th", { class: "qh-tick", colspan: String(span), text: label }));
    }
    table.appendChild(head);
    for (let r = grid.rows.length - 1; r >= 0; r--) {
      const tr = el("tr", {}, [el("th", { class: "qh-rowhead", text: grid.labels[r] || "bucket " + r })]);
      for (let c = 0; c < grid.columns; c++) {
        const g = grid.rows[r][c];
        if (!g) {
          tr.appendChild(el("td", { class: "qh-cell qh-empty", title: whenOf(grid.startMs + c * grid.binMs) + " | " + (grid.labels[r] || r) + " | no query" }));
          continue;
        }
        const td = el("td", { class: "qh-cell qh-band-" + g.shade, "data-shade": String(g.shade), title: textOf(g, r) });
        let hoverTimer = null;
        td.addEventListener("mouseenter", () => {
          hovered = { g };
          detailText.textContent = textOf(g, r);
          if (g.cell.top_query_text_pending) hoverTimer = setTimeout(() => fillText(g, r, td), HOVER_DELAY_MS);
        });
        td.addEventListener("mouseleave", () => {
          if (hoverTimer) clearTimeout(hoverTimer);
          hoverTimer = null;
          hovered = null;
          showSelected();
        });
        td.addEventListener("click", () => {
          if (selectedTd) selectedTd.className = selectedTd.className.replace(" qh-selected", "");
          selected = { g, r };
          selectedTd = td;
          td.className += " qh-selected";
          showSelected();
          fillText(g, r, td);
        });
        tr.appendChild(td);
      }
      table.appendChild(tr);
    }

    const swatches = [];
    for (let s = 1; s <= HEATMAP_SHADES; s++) swatches.push(el("span", { class: "qh-cell qh-swatch qh-band-" + s, "aria-hidden": "true" }));
    const legend = el("div", { class: "qh-legend muted" }, [
      el("span", { class: "qh-cell qh-swatch qh-empty", "aria-hidden": "true" }),
      el("span", { text: " none " }),
      el("span", { text: " 1 " }),
      ...swatches,
      el("span", { text: " " + grid.max.toLocaleString("en-US") + " queries (log scale). Each column is " + grid.binMinutes + " minutes; " + metric.top + " are at the top." }),
    ]);
    gridView = el("div", { class: "qh-grid-view" }, [legend, el("div", { class: "qh-wrap" }, [table]), detail]);
  }

  const showTable = opensOnTable() || grid.empty;
  if (gridView) gridView.hidden = showTable;
  tableView.hidden = !showTable;
  if (showTable) ensureTable();
  const toggle = el("button", { type: "button", class: "btn qh-toggle", text: "Show as table", "aria-pressed": showTable ? "true" : "false" });
  toggle.addEventListener("click", () => {
    const toTable = toggle.getAttribute("aria-pressed") !== "true";
    pick.view = toTable ? "table" : "grid";
    toggle.setAttribute("aria-pressed", toTable ? "true" : "false");
    if (gridView) gridView.hidden = toTable;
    tableView.hidden = !toTable;
    if (toTable) ensureTable();
  });
  const truncatedNote = data.truncated
    ? el("p", { class: "muted", text: "The read returned only the most recent bins (" + data.cell_count + " cells); the oldest are cut. Pick a shorter range to see them." })
    : null;
  return el("div", { class: "qh" }, [grid.empty ? null : el("div", { class: "qh-bar" }, [toggle]), truncatedNote, gridView, tableView]);
}

function metricPicker(onPick) {
  const sel = el(
    "select",
    { class: "range-select-inline", "aria-label": "Metric" },
    HEATMAP_METRICS.map((m) => el("option", { value: m.value, text: m.label }))
  );
  sel.value = pick.metric;
  sel.addEventListener("change", () => onPick(sel.value));
  return el("label", { class: "range-control" }, [el("span", { text: "Metric" }), sel]);
}

/**
 * The Query Heatmap card of the Queries tab: the metric picker under the title, the grid (or table) under it. A metric pick draws the card
 * again with the new `metric`, aborting the read before it. `columns` are the table view's columns, `hours` and `label` the tab's range.
 */
export function queryHeatmapCard({ server, hours, label, columns, emptyText, emptyLine }) {
  const slot = el("div", {}, []);
  slot.style.display = "contents";
  let drawing = null;
  const draw = () => {
    if (drawing) drawing.abort();
    const mine = new AbortController();
    drawing = mine;
    const outer = getPanelSignal();
    if (outer) outer.addEventListener("abort", () => mine.abort(), { once: true });
    const bin = heatmapBinMinutes(hours);
    /* Defaults are left out so the plain request is the one the table always sent: 5 minute bins, the duration metric. */
    const params = { server, hours, limit: HEATMAP_CELL_LIMIT };
    /* #12018: a card that opens on its table prints every text, so it asks for the full form at once and a refresh keeps the drawn table until the answer. */
    if (!opensOnTable()) params.texts_on_demand = true;
    if (bin !== 5) params.bucket_minutes = bin;
    if (pick.metric !== "duration") params.metric = pick.metric;
    const control = el("div", { class: "picker-row" }, [
      metricPicker((value) => {
        pick.metric = value;
        draw();
      }),
    ]);
    setPanelSignal(mine.signal);
    const card = renderPanel({
      title: "Query Heatmap",
      subtitle: label,
      read: "get_query_heatmap",
      params,
      /* viz stays "table": the page's window note, source wording and database chip key off it. `render` draws the grid in its place. */
      viz: "table",
      /* #9116: the cut-window strip says where the heatmap starts, from effective_start to the window's end. */
      floorSpan: { subject: "The heatmap", endKey: "window_end" },
      render: (data, desc) => renderHeatmapBody(data, { server, columns, desc, signal: mine.signal }),
      /* #11981: while it loads, and when it ends empty or failed, the body holds the height of the grid it draws (app.css `.loading-heatmap`). */
      loadingViz: "heatmap",
      holdHeight: true,
      emptyText,
      emptyLine,
      span: 2,
      control,
    });
    setPanelSignal(outer);
    mount(slot, [card]);
  };
  draw();
  return slot;
}
