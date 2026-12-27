/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * #5246: the deadlock graph in the Blocking tab's Deadlock Graphs grid. get_deadlock_detail sends each row's `graph`
 * already laid out by the shared C# parser and layout (process cards with x/y, waits-for edges with lock modes, the
 * independent cycles), so this file only draws it. The browser never reads the deadlock XML.
 *
 * Every value is drawn as text (textContent / el(..., {text})). The statement text is whatever the monitored server
 * captured, so none of it is ever parsed as markup.
 */

import { el, disclosure } from "../util.js";
import { isWithheldMarker, withheldDisplayText } from "../mute-context.js";

/* The W3C namespace identifier createElementNS needs. It is never fetched, and the self-containment test allows
   it. charts.js keeps the same constant; it is repeated here so this file does not import the chart code. */
const SVG_NS = "http://www.w3.org/2000/svg";

/* One line of the handles block: position, handle, the frame's own statement range, then procedure and line. */
function frameLine(f) {
  let t = f.position + " (" + (f.position === 1 ? "running" : "caller") + ")  " + f.sql_handle +
    "  stmtstart " + f.stmt_start + ", stmtend " + f.stmt_end;
  if (f.proc_name) t += "  " + f.proc_name;
  if (f.line != null) t += " line " + f.line;
  return t;
}

/* The process's own handle, when the graph put one on the process element that no frame repeats: not a numbered frame. */
function processHandleLine(h) {
  return "process (own handle)  " + h.sql_handle + "  stmtstart " + h.stmt_start + ", stmtend " + h.stmt_end;
}

function svg(tag, attrs) {
  const node = document.createElementNS(SVG_NS, tag);
  if (attrs) for (const [k, v] of Object.entries(attrs)) if (v != null) node.setAttribute(k, String(v));
  return node;
}

function svgText(attrs, text) {
  const node = svg("text", attrs);
  node.textContent = text;
  return node;
}

/* The curve is bowed this far to the right of its direction of travel, so the two arrows of a 2-cycle separate. */
const BOW = 38;
const LOOP_RX = 20;
const LOOP_RY = 16;
const CYCLE_PAD = 22;
let markerSeq = 0;

/* Which deadlocks have their graph open, at MODULE scope so the 60 s rebuild of the tab keeps it open. */
const deadlockGraphOpen = new Set();

function graphKey(server, row) {
  return server + "\u0001" + (row.dedup_key || (row.collection_time || "") + "|" + (row.deadlock_time || ""));
}

/* The cycles worth framing: a component of two or more processes, as the desktop viewer does. */
function realCycles(graph) {
  return (Array.isArray(graph.cycles) ? graph.cycles : []).filter((c) => num(c.node_count) >= 2);
}

/* "PAGE db.schema.table" -> "table" for the canvas; the tooltip keeps the whole label. */
function shortResource(label) {
  const s = String(label || "");
  const sp = s.indexOf(" ");
  if (sp > 0 && sp < s.length - 1) {
    const rest = s.slice(sp + 1);
    const dot = rest.lastIndexOf(".");
    if (dot >= 0 && dot < rest.length - 1) return rest.slice(dot + 1);
  }
  return s;
}

/**
 * The per-process rows of a deadlock that sit in one of the chosen databases (#5244). The desktop viewers hide a process row
 * whose database is not in the selection (`selected.Contains(d.DatabaseName)`), and a process with no database is never in
 * it, so this does the same: a row with a missing, empty or non-text database is hidden while a filter is active. Names are
 * compared exactly as stored (no trim, no case folding), as the page's database filter does. The graph is never filtered.
 */
export function processRowsInDatabases(rows, names) {
  const chosen = new Set(Array.isArray(names) ? names : []);
  return (Array.isArray(rows) ? rows : []).filter((p) => p && typeof p.database_name === "string" && chosen.has(p.database_name));
}

/** The Graph cell of one get_deadlock_detail row. Draws only when the reader opens it. */
export function deadlockGraphCell(server, row) {
  const graph = row.graph;
  if (!graph) {
    /* The statement filter withheld the whole document: the row holds its marker, so there is no report to save. */
    if (isWithheldMarker(row.deadlock_graph_xml)) return document.createTextNode("This deadlock's XML was withheld by the statement filter.");
    if (row.deadlock_graph_xml_truncated === true) {
      return document.createTextNode("The graph needs the full XML, and only a preview was sent.");
    }
    /* #13780: the row has its whole XML, so the dash would read as "no graph was captured". */
    if (typeof row.deadlock_graph_xml === "string" && row.deadlock_graph_xml.trim()) {
      return document.createTextNode("The graph could not be drawn from this deadlock's XML. Use Save XML to get the whole report.");
    }
    return document.createTextNode("—");
  }
  if (graph.too_large) {
    const n = Number(graph.process_count) || 0;
    return document.createTextNode(n + " processes: too many to draw here. Use Save XML or the desktop viewer.");
  }

  const processes = Array.isArray(graph.processes) ? graph.processes : [];
  const cycles = realCycles(graph);
  const body = el("div", { class: "dlg-host" });
  const summary =
    "Graph (" + processes.length + (processes.length === 1 ? " process" : " processes") +
    (cycles.length > 1 ? ", " + cycles.length + " cycles" : "") + ")";
  const node = disclosure(summary, body);
  const key = graphKey(server, row);

  let drawn = false;
  const draw = () => {
    if (drawn) return;
    drawn = true;
    body.appendChild(drawDeadlockGraph(graph, row));
  };
  node.addEventListener("toggle", () => {
    if (node.open) {
      deadlockGraphOpen.add(key);
      draw();
    } else {
      deadlockGraphOpen.delete(key);
    }
  });
  if (deadlockGraphOpen.has(key)) {
    node.setAttribute("open", "");
    draw();
  }
  return node;
}

/* Where the ray from a card's centre toward another point leaves the card rectangle. */
function clipToRect(cx, cy, tx, ty, halfW, halfH) {
  const dx = tx - cx;
  const dy = ty - cy;
  if (Math.abs(dx) < 1e-6 && Math.abs(dy) < 1e-6) return [cx, cy];
  const sx = Math.abs(dx) > 1e-6 ? halfW / Math.abs(dx) : Infinity;
  const sy = Math.abs(dy) > 1e-6 ? halfH / Math.abs(dy) : Infinity;
  const t = Math.min(sx, sy);
  return [cx + dx * t, cy + dy * t];
}

function num(v, fallback = 0) {
  const n = Number(v);
  return Number.isFinite(n) ? n : fallback;
}

function round1(n) {
  return Math.round(n * 10) / 10;
}

/* #13781: text is measured by its characters, so it needs no drawn page. Both sizes are those of .dlg-line and .dlg-edge-label. MONO_EM is a little
   wider than any font of --mono; a character outside the alphabets those fonts hold comes from another font and counts as wide. */
const MONO_EM = 0.62;
const LINE_PX = 12;
const LABEL_PX = 11;
const LINE_INSET = 10;

function textWidth(text, px) {
  let em = 0;
  for (const ch of text) {
    const c = ch.codePointAt(0);
    em += c < 0x0530 || (c >= 0x2010 && c <= 0x2027) ? MONO_EM : c < 0x10000 ? 1.05 : 1.3;
  }
  return em * px;
}

/* `text` on one line, cut with an ellipsis where it would be wider than `room` pixels. */
function fitText(text, room, px) {
  const s = String(text == null ? "" : text).replace(/\s+/g, " ").trim();
  if (textWidth(s, px) <= room) return s;
  let out = "";
  for (const ch of s) {
    if (textWidth(out + ch + "…", px) > room) break;
    out += ch;
  }
  return out + "…";
}

/* An arrow's label in `room` pixels: the object's name is cut before the lock mode is. */
function fitLabel(name, mode, room) {
  const tail = mode ? (name ? ", " : "") + mode : "";
  const left = room - textWidth(tail, LABEL_PX);
  return name && left >= textWidth("abc…", LABEL_PX) ? fitText(name, left, LABEL_PX) + tail : fitText(name + tail, room, LABEL_PX);
}

/* 105 is what fits between two cards side by side. */
const LABEL_ROOMS = [310, 220, 160, 120, 105, 90, 60];
const LABEL_SPOTS = [0.5, 0.4, 0.6, 0.3, 0.7, 0.2, 0.8];
/* An arrow with a second one between the same two cards: its label starts nearer its own waiter, so the two sit at two heights. */
const LABEL_SPOTS_SHARED = [0.4, 0.3, 0.2, 0.5, 0.6, 0.7, 0.8];
const LABEL_GAP = 3;
const LABEL_REACH = 120;
/* The box comparisons one picture may spend on its labels. Past the first limit a label is only tried on its own curve, past the second not at all:
   the service limits the processes of a graph and not its arrows. */
const NEARBY_CHECKS = 1000000;
const ALL_CHECKS = 2000000;

function overlaps(a, b) {
  return a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;
}

/* The steps around a point, nearest first. */
const NEARBY = [];
for (let dy = -LABEL_REACH; dy <= LABEL_REACH; dy += 8) for (let dx = -LABEL_REACH; dx <= LABEL_REACH; dx += 12) NEARBY.push([dx, dy]);
NEARBY.sort((a, b) => Math.hypot(a[0], a[1]) - Math.hypot(b[0], b[1]));

/**
 * Where an arrow's label goes (#13781): the first place along its own curve where the text lies inside the picture and on no card, loop or
 * other label, cut shorter before it leaves the curve, then the nearest free place. Null when there is none or `work` is used up. `taken` gets the place.
 */
function placeLabel(name, mode, points, taken, area, work) {
  if (work.checks >= ALL_CHECKS) return null;
  const tries = [...new Set(LABEL_ROOMS.map((room) => fitLabel(name, mode, Math.min(room, area.w - 2 * LABEL_GAP))))];
  const at = (text, x, y) => {
    const w = textWidth(text, LABEL_PX);
    const cx = Math.min(Math.max(x, area.x + LABEL_GAP + w / 2), area.x + area.w - LABEL_GAP - w / 2);
    /* From the top of the letters to under the baseline, with the gap around it. */
    const box = { x: cx - w / 2 - LABEL_GAP, y: y - LABEL_PX - LABEL_GAP, w: w + 2 * LABEL_GAP, h: LABEL_PX + 3 + 2 * LABEL_GAP };
    if (box.y < area.y || box.y + box.h > area.y + area.h) return null;
    const hit = taken.findIndex((t) => overlaps(box, t));
    work.checks += hit < 0 ? taken.length : hit + 1;
    if (hit >= 0) return null;
    taken.push(box);
    return { text, x: cx, y };
  };
  for (const text of tries) {
    for (const [x, y] of points) {
      const spot = at(text, x, y);
      if (spot) return spot;
    }
  }
  for (const text of tries) {
    for (const [dx, dy] of NEARBY) {
      if (work.checks >= NEARBY_CHECKS) return null;
      const spot = at(text, points[0][0] + dx, points[0][1] + dy);
      if (spot) return spot;
    }
  }
  return null;
}

/** The drawn graph and its side panel, from one row's `graph` object. Returns a `.dlg` div. `row` is the grid row;
 * its processes[] preview supplies a statement the graph left off because it was the same text. */
export function drawDeadlockGraph(graph, row) {
  const nodeW = num(graph.node_width, 240);
  const nodeH = num(graph.node_height, 150);
  const width = Math.max(num(graph.width, 400), nodeW);
  const height = Math.max(num(graph.height, 300), nodeH);
  const processes = Array.isArray(graph.processes) ? graph.processes : [];
  const edges = Array.isArray(graph.edges) ? graph.edges : [];
  const cycles = realCycles(graph);
  const byId = new Map(processes.map((p) => [p.id, p]));
  const previews = new Map();
  for (const q of row && Array.isArray(row.processes) ? row.processes : []) if (q && q.process_id != null) previews.set(q.process_id, q.sql_text);
  for (const p of processes) if (!p.sql_text && previews.get(p.id)) p.sql_text = previews.get(p.id);

  /* A loop's label sits above the card; a card in the top row would clip it, so leave room above the canvas, a line per loop of one card. */
  const loops = new Map();
  for (const e of edges) if (e.self) loops.set(e.waiter, (loops.get(e.waiter) || 0) + 1);
  const topPad = 20 * Math.min(Math.max(0, ...loops.values()), 8);
  const markerId = "dlg-arrow-" + ++markerSeq;
  const canvas = svg("svg", {
    class: "dlg-svg",
    viewBox: "0 " + -topPad + " " + width + " " + (height + topPad),
    width: width,
    height: height + topPad,
    role: "img",
    "aria-label": "Deadlock graph: " + processes.length + " processes",
  });
  const defs = svg("defs");
  const marker = svg("marker", {
    id: markerId,
    viewBox: "0 0 10 10",
    refX: 9,
    refY: 5,
    markerWidth: 8,
    markerHeight: 8,
    orient: "auto-start-reverse",
  });
  marker.appendChild(svg("path", { d: "M 0 0 L 10 5 L 0 10 z", class: "dlg-arrowhead" }));
  defs.appendChild(marker);
  canvas.appendChild(defs);

  /* One dashed frame per independent cycle, only when there is more than one to tell apart. */
  if (cycles.length > 1) {
    let n = 0;
    for (const c of cycles) {
      n++;
      /* Past the cards, so the frame never lies on a card border and its label never covers one. */
      canvas.appendChild(
        svg("rect", {
          class: "dlg-cycle",
          x: num(c.x) - CYCLE_PAD,
          y: num(c.y) - CYCLE_PAD,
          width: num(c.width) + CYCLE_PAD * 2,
          height: num(c.height) + CYCLE_PAD * 2,
          rx: 8,
        })
      );
      canvas.appendChild(svgText({ class: "dlg-cycle-label", x: num(c.x) - CYCLE_PAD + 6, y: num(c.y) - CYCLE_PAD + 14 }, "Cycle " + n));
    }
  }

  const halfW = nodeW / 2;
  const halfH = nodeH / 2;
  const edgeLabels = [];
  const area = { x: 0, y: -topPad, w: width, h: height + topPad };
  const taken = processes.map((p) => ({ x: num(p.x), y: num(p.y), w: nodeW, h: nodeH }));
  for (const e of edges) {
    const p = byId.get(e.waiter);
    if (p && (e.self || e.waiter === e.owner)) taken.push({ x: num(p.x) + halfW - LOOP_RX, y: num(p.y) - 2 * LOOP_RY, w: 2 * LOOP_RX, h: 2 * LOOP_RY });
  }
  if (cycles.length > 1) cycles.forEach((c, i) => taken.push({ x: num(c.x) - CYCLE_PAD + 6, y: num(c.y) - CYCLE_PAD + 3, w: textWidth("Cycle " + (i + 1), LABEL_PX), h: LABEL_PX + 3 }));
  const pairOf = (e) => (e.waiter < e.owner ? [e.waiter, e.owner] : [e.owner, e.waiter]).join("\u0001");
  const work = { checks: 0 };
  const pairs = new Map();
  for (const e of edges) pairs.set(pairOf(e), (pairs.get(pairOf(e)) || 0) + 1);
  for (const e of edges) {
    const waiter = byId.get(e.waiter);
    const owner = byId.get(e.owner);
    if (!waiter || !owner) continue;
    const wx = num(waiter.x) + halfW;
    const wy = num(waiter.y) + halfH;
    const ox = num(owner.x) + halfW;
    const oy = num(owner.y) + halfH;
    let line;
    let points;
    if (e.self || waiter === owner) {
      /* A parallel thread waiting on its own exchange: a loop over the top of the card. */
      const top = num(waiter.y);
      const cy = top - LOOP_RY;
      line = svg("ellipse", { class: "dlg-edge dlg-loop", cx: round1(wx), cy: round1(cy), rx: LOOP_RX, ry: LOOP_RY });
      canvas.appendChild(line);
      /* The arrowhead at the foot of the loop, pointing down into the card. */
      canvas.appendChild(svg("path", { class: "dlg-arrowhead dlg-loop-head", d: "M " + round1(wx + 6) + " " + round1(top) + " L " + round1(wx) + " " + round1(top - 12) + " L " + round1(wx + 12) + " " + round1(top - 12) + " z" }));
      points = [[wx, top - 38]]; /* above the loop, as the desktop puts it */
    } else {
      const [sx, sy] = clipToRect(wx, wy, ox, oy, halfW, halfH);
      const [ex, ey] = clipToRect(ox, oy, wx, wy, halfW, halfH);
      let dx = ox - wx;
      let dy = oy - wy;
      const len = Math.hypot(dx, dy) || 1;
      dx /= len;
      dy /= len;
      const mx = (sx + ex) / 2 + -dy * BOW;
      const my = (sy + ey) / 2 + dx * BOW;
      const d = "M " + round1(sx) + " " + round1(sy) + " Q " + round1(mx) + " " + round1(my) + " " + round1(ex) + " " + round1(ey);
      line = svg("path", { class: "dlg-edge", d, "marker-end": "url(#" + markerId + ")" });
      canvas.appendChild(line);
      const on = (t, a, b, c) => (1 - t) * (1 - t) * a + 2 * t * (1 - t) * b + t * t * c;
      /* The baseline is under the point, so the letters are centred on the curve. */
      points = (pairs.get(pairOf(e)) > 1 ? LABEL_SPOTS_SHARED : LABEL_SPOTS).map((t) => [on(t, sx, mx, ex), on(t, sy, my, ey) + 4]);
    }
    const name = shortResource(e.resource_label) || e.resource_kind || "";
    if (name || e.request_mode) {
      const tip = svg("title");
      tip.textContent =
        (e.resource_label ? e.resource_label + "\n" : "") +
        "Waiter requests " + (e.request_mode || "?") + ", owner holds " + (e.owner_mode || "?") + (e.resource_kind ? " (" + e.resource_kind + ")" : "");
      const spot = placeLabel(name, e.request_mode || "", points, taken, area, work);
      if (spot) {
        const t = svgText({ class: "dlg-edge-label", x: round1(spot.x), y: round1(spot.y), "text-anchor": "middle" }, spot.text);
        t.appendChild(tip);
        edgeLabels.push(t);
      } else {
        /* No free place: the arrow or loop itself carries the tooltip. */
        line.appendChild(tip);
      }
    }
  }
  /* Labels last, so a card or a curve never hides one. */
  for (const t of edgeLabels) canvas.appendChild(t);

  const side = el("div", { class: "dlg-side" });
  const cards = new Map();

  const select = (p) => {
    for (const [, g] of cards) g.setAttribute("class", g.getAttribute("class").replace(" selected", ""));
    const g = cards.get(p.id);
    if (g) g.setAttribute("class", g.getAttribute("class") + " selected");
    side.textContent = "";
    side.appendChild(el("div", { class: "dlg-side-head", text: "SPID " + p.spid + (p.victim ? " (victim)" : "") }));
    const fields = [
      ["Process", p.id],
      ["ECID", p.ecid ? String(p.ecid) : null],
      ["Procedure", p.proc_name],
      ["Contended object", p.contended_object],
      ["Lock mode", p.lock_mode],
      ["Wait resource", p.wait_resource],
      ["Wait time (ms)", p.wait_time_ms != null ? String(p.wait_time_ms) : null],
      ["Priority", p.priority != null ? String(p.priority) : null],
      ["Database", p.database_name],
      ["Login", p.login_name],
      ["Host", p.host_name],
      ["App", p.client_app],
      ["Isolation", p.isolation_level],
      ["Status", p.status],
    ];
    for (const [k, v] of fields) {
      if (v == null || v === "") continue;
      side.appendChild(el("div", { class: "dlg-prop" }, [el("span", { class: "fk", text: k + ": " }), el("span", { class: "fv", text: v })]));
    }
    /* #6205: every execution-stack frame's sql_handle in stack order, with its own statement range, as selectable
       text for a plan-cache lookup. Frame 1 is the statement that was running; later frames are its callers. */
    const handleLines = [];
    if (p.sql_process_handle) handleLines.push(processHandleLine(p.sql_process_handle));
    if (Array.isArray(p.sql_frames)) for (const f of p.sql_frames) handleLines.push(frameLine(f));
    if (handleLines.length) {
      side.appendChild(el("div", { class: "dlg-prop" }, [el("span", { class: "fk", text: (handleLines.length === 1 ? "SQL handle" : "SQL handles (stack order)") + ":" })]));
      side.appendChild(el("pre", { class: "code", text: handleLines.join("\n") }));
      side.appendChild(el("div", { class: "dlg-prop", text: "A handle covers a whole batch or procedure: find the statement in sys.dm_exec_query_stats by sql_handle plus statement_start_offset / statement_end_offset." }));
    }
    if (p.sql_text) {
      side.appendChild(el("pre", { class: "code", text: withheldDisplayText(p.sql_text) }));
      if (p.sql_text_cut) side.appendChild(el("div", { class: "dlg-prop", text: "The statement is cut here; the whole text is in the XML." }));
    } else {
      side.appendChild(el("div", { class: "dlg-prop", text: "No statement text was captured for this process." }));
    }
  };

  for (const p of processes) {
    const g = svg("g", {
      class: "dlg-node" + (p.victim ? " victim" : ""),
      tabindex: 0,
      role: "button",
      transform: "translate(" + num(p.x) + " " + num(p.y) + ")",
    });
    g.appendChild(svg("rect", { class: "dlg-card", width: nodeW, height: nodeH, rx: 6 }));
    g.appendChild(svgText({ class: "dlg-spid", x: 10, y: 22 }, "SPID " + p.spid + (p.ecid ? " / " + p.ecid : "")));
    if (p.victim) g.appendChild(svgText({ class: "dlg-badge", x: nodeW - 10, y: 22, "text-anchor": "end" }, "VICTIM"));
    const lines = [
      p.proc_name || "",
      p.contended_object || "",
      [p.lock_mode ? "lock " + p.lock_mode : "", p.wait_time_ms != null ? "wait " + p.wait_time_ms + " ms" : ""].filter(Boolean).join(", "),
      withheldDisplayText(p.sql_text),
    ];
    let y = 46;
    for (const line of lines) {
      if (line) g.appendChild(svgText({ class: "dlg-line", x: LINE_INSET, y }, fitText(line, nodeW - 2 * LINE_INSET, LINE_PX)));
      y += 24;
    }
    const pick = () => select(p);
    g.addEventListener("click", pick);
    g.addEventListener("keydown", (ev) => {
      if (ev && (ev.key === "Enter" || ev.key === " ")) {
        if (ev.preventDefault) ev.preventDefault();
        pick();
      }
    });
    cards.set(p.id, g);
    canvas.appendChild(g);
  }

  const first = processes.find((p) => p.victim) || processes[0];
  if (first) select(first);

  const scroll = el("div", { class: "dlg-scroll" }, [canvas]);
  return el("div", { class: "dlg" }, [scroll, side]);
}
