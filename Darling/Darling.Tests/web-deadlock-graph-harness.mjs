/* #5246: runs the shipped deadlock graph drawing (wwwroot/js/pages/deadlock-graph.js with util.js) on a small fake DOM and
   prints what a scenario did as one line of JSON. WebDeadlockGraphBehaviourTests starts it as
       node web-deadlock-graph-harness.mjs <path to the js folder> <scenario>
   Only the DOM is a stand-in. The graph objects are shaped as DarlingWebDeadlockGraph.BuildGraph sends them. */
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.attrs = {}; this.listeners = {}; this.parent = null; this._text = ""; this.className = ""; this.style = {}; this.open = false; this.dataset = {}; }
  get firstChild() { return this.children[0] || null; }
  get textContent() { return this._text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this._text = String(v); this.children = []; }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k === "class") this.className = String(v); if (k === "open") this.open = true; }
  getAttribute(k) { return k === "class" ? this.className : (k in this.attrs ? this.attrs[k] : null); }
  appendChild(c) { if (c.parent) c.parent.children = c.parent.children.filter((x) => x !== c); c.parent = this; this.children.push(c); return c; }
  addEventListener(t, fn) { (this.listeners[t] ||= []).push(fn); }
  fire(t, ev = {}) { for (const fn of this.listeners[t] || []) fn({ preventDefault() {}, target: this, ...ev }); }
  all(pred, acc = []) { if (pred(this)) acc.push(this); for (const c of this.children) c.all && c.all(pred, acc); return acc; }
  tags(tag) { return this.all((n) => n.tag === tag); }
  hasClass(c) { return (" " + this.className + " ").includes(" " + c + " "); }
}
class FakeText extends FakeNode { constructor(t) { super("#text"); this._text = t; } }
globalThis.Node = FakeNode;
globalThis.document = { createElement: (t) => new FakeNode(t), createElementNS: (ns, t) => new FakeNode(t), createTextNode: (t) => new FakeText(t) };

const root = process.argv[2];
const mod = await import(pathToFileURL(root + "/pages/deadlock-graph.js").href);
const out = {};

const proc = (id, spid, x, y, extra = {}) => ({ id, spid, ecid: 0, victim: false, x, y, wait_time_ms: 120, priority: 0, lock_mode: "X", contended_object: "AppDb.dbo.t", sql_text: "update dbo.t set a = 1", ...extra });
const graph = () => ({
  width: 700, height: 300, node_width: 240, node_height: 150, is_parallel: false,
  processes: [proc("p1", 51, 40, 40, { victim: true, sql_text: "select 1 -- <script>alert(1)</script>" }), proc("p2", 52, 420, 40, { sql_text_cut: true })],
  edges: [
    { waiter: "p1", owner: "p2", self: false, resource_kind: "keylock", resource_label: "KEY AppDb.dbo.t", request_mode: "X", owner_mode: "U" },
    { waiter: "p2", owner: "p1", self: false, resource_kind: "keylock", resource_label: "KEY AppDb.dbo.t", request_mode: "X", owner_mode: "X" },
  ],
  cycles: [{ index: 1, node_count: 2, x: 20, y: 20, width: 660, height: 260 }],
});
const row = (extra = {}) => ({ dedup_key: "k1", deadlock_time: "2026-01-01T00:00:00Z", graph: graph(), ...extra });
const open = (cell) => { cell.open = true; cell.fire("toggle"); };

switch (process.argv[3]) {
  case "lazy": {
    const cell = mod.deadlockGraphCell("srv", row());
    out.tag = cell.tag;
    out.summary = cell.tags("summary")[0].textContent;
    out.svgBefore = cell.tags("svg").length;
    open(cell);
    out.svgAfter = cell.tags("svg").length;
    cell.open = false; cell.fire("toggle"); open(cell);
    out.svgAfterReopen = cell.tags("svg").length;
    break;
  }
  case "draws": {
    const cell = mod.deadlockGraphCell("srv", row());
    open(cell);
    out.nodes = cell.all((n) => n.hasClass("dlg-node")).length;
    out.victims = cell.all((n) => n.hasClass("dlg-node") && n.hasClass("victim")).length;
    out.paths = cell.all((n) => n.hasClass("dlg-edge")).length;
    out.markerEnds = cell.all((n) => n.attrs["marker-end"]).length;
    out.cycleFrames = cell.all((n) => n.hasClass("dlg-cycle")).length;
    out.labels = cell.all((n) => n.hasClass("dlg-edge-label")).map((n) => n.children[0] ? n._text : n._text);
    out.viewBox = cell.tags("svg")[0].attrs.viewBox;
    out.titles = cell.tags("title").map((n) => n.textContent);
    out.selectedAtOpen = cell.all((n) => n.hasClass("selected")).map((n) => n.children.find((c) => c.hasClass("dlg-spid")).textContent);
    out.head = cell.all((n) => n.hasClass("dlg-side-head"))[0].textContent;
    break;
  }
  case "click": {
    const cell = mod.deadlockGraphCell("srv", row());
    open(cell);
    const nodes = cell.all((n) => n.hasClass("dlg-node"));
    nodes[1].fire("click");
    out.head = cell.all((n) => n.hasClass("dlg-side-head"))[0].textContent;
    out.pre = cell.tags("pre")[0].textContent;
    out.cutNote = cell.all((n) => n.hasClass("dlg-prop") && n.textContent.includes("cut here")).length;
    out.selected = cell.all((n) => n.hasClass("selected")).length;
    nodes[0].fire("keydown", { key: "Enter" });
    out.headAfterEnter = cell.all((n) => n.hasClass("dlg-side-head"))[0].textContent;
    break;
  }
  case "sqlHandles": {
    const g = graph();
    g.processes[1].sql_frames = [
      { position: 1, sql_handle: "0x0300AA", stmt_start: 20, stmt_end: 140, proc_name: "dbo.Inner", line: 9 },
      { position: 3, sql_handle: "0x0300BB", stmt_start: 0, stmt_end: -1 },
    ];
    const cell = mod.deadlockGraphCell("srv", { dedup_key: "k1", deadlock_time: "2026-01-01T00:00:00Z", graph: g });
    open(cell);
    const nodes = cell.all((n) => n.hasClass("dlg-node"));
    nodes[1].fire("click");
    out.pres = cell.tags("pre").map((n) => n.textContent);
    out.labels = cell.all((n) => n.hasClass("dlg-prop")).map((n) => n.textContent).filter((t) => t.includes("handle") && t.endsWith(":"));
    nodes[0].fire("click");
    out.presNoHandles = cell.tags("pre").map((n) => n.textContent);
    out.labelsNoHandles = cell.all((n) => n.hasClass("dlg-prop")).map((n) => n.textContent).filter((t) => t.includes("handle") && t.endsWith(":"));
    break;
  }
  case "sqlProcessHandle": {
    const g = graph();
    g.processes[0].sql_process_handle = { sql_handle: "0x0300CC", stmt_start: 4, stmt_end: 88 };
    g.processes[1].sql_process_handle = { sql_handle: "0x0300DD", stmt_start: 0, stmt_end: -1 };
    g.processes[1].sql_frames = [{ position: 1, sql_handle: "0x0300AA", stmt_start: 20, stmt_end: 140 }];
    const cell = mod.deadlockGraphCell("srv", { dedup_key: "k1", deadlock_time: "2026-01-01T00:00:00Z", graph: g });
    open(cell);
    const nodes = cell.all((n) => n.hasClass("dlg-node"));
    const read = () => ({
      pres: cell.tags("pre").map((n) => n.textContent),
      labels: cell.all((n) => n.hasClass("dlg-prop")).map((n) => n.textContent).filter((t) => t.includes("handle") && t.endsWith(":")),
    });
    nodes[0].fire("click");
    out.alone = read();
    nodes[1].fire("click");
    out.withFrames = read();
    break;
  }
  case "hostile": {
    const g = graph();
    g.processes[0].sql_text = '<script>alert(1)</script><img src=x onerror=alert(1)>';
    g.processes[0].proc_name = "<b>proc</b>";
    const cell = mod.deadlockGraphCell("srv", row({ graph: g }));
    open(cell);
    out.scripts = cell.all((n) => n.tag === "script" || n.tag === "img" || n.tag === "b").length;
    out.pre = cell.tags("pre")[0].textContent;
    break;
  }
  case "twoCycles": {
    const g = graph();
    g.cycles = [{ index: 1, node_count: 2, x: 20, y: 20, width: 330, height: 260 }, { index: 5, node_count: 2, x: 380, y: 20, width: 300, height: 260 }, { index: 6, node_count: 1, x: 20, y: 300, width: 100, height: 100 }];
    const cell = mod.deadlockGraphCell("srv", row({ graph: g }));
    open(cell);
    out.cycleFrames = cell.all((n) => n.hasClass("dlg-cycle")).length;
    out.cycleLabels = cell.all((n) => n.hasClass("dlg-cycle-label")).map((n) => n._text);
    out.frameRects = cell.all((n) => n.hasClass("dlg-cycle")).map((n) => [n.attrs.x, n.attrs.y, n.attrs.width, n.attrs.height].join(","));
    out.summary = cell.tags("summary")[0].textContent;
    break;
  }
  case "selfLoop": {
    const g = {
      width: 400, height: 300, node_width: 240, node_height: 150, is_parallel: true,
      processes: [proc("p1", 60, 80, 80, { victim: true })],
      edges: [{ waiter: "p1", owner: "p1", self: true, resource_kind: "exchangeEvent", resource_label: "exchangeEvent", request_mode: "", owner_mode: "" }],
      cycles: [{ index: 1, node_count: 1, x: 20, y: 20, width: 360, height: 260 }],
    };
    const cell = mod.deadlockGraphCell("srv", row({ graph: g }));
    open(cell);
    out.paths = cell.tags("path").filter((n) => n.hasClass("dlg-edge")).length;
    out.ellipses = cell.tags("ellipse").length;
    out.arrowheads = cell.tags("path").filter((n) => n.hasClass("dlg-loop-head")).length;
    out.viewBox = cell.tags("svg")[0].attrs.viewBox;
    out.label = cell.all((n) => n.hasClass("dlg-edge-label"))[0]._text;
    out.cycleFrames = cell.all((n) => n.hasClass("dlg-cycle")).length;
    out.summary = cell.tags("summary")[0].textContent;
    break;
  }
  case "shortLabel": {
    const cell = mod.deadlockGraphCell("srv", row({ graph: { ...graph(), edges: [{ waiter: "p1", owner: "p2", self: false, resource_kind: "pagelock", resource_label: "PAGE hammerdb_tpcc.dbo.new_order", request_mode: "X", owner_mode: "U" }] } }));
    open(cell);
    out.label = cell.all((n) => n.hasClass("dlg-edge-label"))[0]._text;
    out.title = cell.tags("title")[0].textContent;
    break;
  }
  case "previewFallback": {
    const g = graph();
    delete g.processes[0].sql_text;
    const cell = mod.deadlockGraphCell("srv", row({ graph: g, processes: [{ process_id: "p1", sql_text: "from the preview" }] }));
    open(cell);
    out.pre = cell.tags("pre")[0].textContent;
    break;
  }
  case "tooLarge": {
    const cell = mod.deadlockGraphCell("srv", { graph: { too_large: true, process_count: 75 } });
    out.tag = cell.tag;
    out.text = cell.textContent;
    break;
  }
  case "truncatedXml": {
    out.preview = mod.deadlockGraphCell("srv", { deadlock_graph_xml_truncated: true }).textContent;
    out.none = mod.deadlockGraphCell("srv", {}).textContent;
    break;
  }
  case "noGraph": {
    out.whole = mod.deadlockGraphCell("srv", { deadlock_graph_xml: "<deadlock><process-list/></deadlock>" }).textContent;
    out.empty = mod.deadlockGraphCell("srv", { deadlock_graph_xml: "" }).textContent;
    out.withheld = mod.deadlockGraphCell("srv", { deadlock_graph_xml: "-- statement text withheld (#4348)", deadlock_graph_xml_truncated: false }).textContent;
    out.preview = mod.deadlockGraphCell("srv", { deadlock_graph_xml: "<deadlock>", deadlock_graph_xml_truncated: true }).textContent;
    break;
  }
  /* #13781: the boxes of the drawn text, one picture per layout the service sends and per name length. */
  case "textBoxes": {
    /* The widest a character of the page's monospace font is, and a character that font does not hold. */
    const wide = (text, px) => [...text].reduce((n, ch) => n + (ch.codePointAt(0) > 0x2fff ? 1 : 0.617), 0) * px;
    const names = { short: "KEY AppDb.dbo.t", long: "PAGE Warehouse_Reporting.sales_archive.customer_order_line_history_by_region_and_quarter", wide: "KEY AppDb.dbo." + "注文明細履歴".repeat(6), widest: "KEY AppDb.dbo." + "W".repeat(128) };
    const at = { two: [[40, 40], [40, 393]], three: [[216.5, 40], [393, 345.7], [40, 345.7]], sideBySide: [[40, 40], [393, 40]] };
    const arrows = {
      two: [[0, 1], [1, 0]], twoTwice: [[0, 1], [1, 0], [0, 1], [1, 0]], three: [[0, 1], [1, 2], [2, 0]], threeBothWays: [[0, 1], [1, 2], [2, 0], [1, 0], [2, 1], [0, 2]],
      sideBySide: [[0, 1], [1, 0]], loops: [[0, 0], [0, 0], [0, 0], [0, 1], [1, 0]],
    };
    out.pictures = [];
    for (const [shape, pairs] of Object.entries(arrows)) {
      for (const [length, name] of Object.entries(names)) {
        const xy = at[shape] || at[shape.startsWith("three") ? "three" : "two"];
        const g = {
          width: Math.max(...xy.map((p) => p[0])) + 280, height: Math.max(...xy.map((p) => p[1])) + 190, node_width: 240, node_height: 150,
          processes: xy.map(([x, y], i) => proc("p" + i, 51 + i, x, y, { proc_name: name, contended_object: name, sql_text: name + " " + name })),
          edges: pairs.map(([w, o]) => ({ waiter: "p" + w, owner: "p" + o, self: w === o, resource_kind: "keylock", resource_label: name, request_mode: "RangeS-U", owner_mode: "X" })), cycles: [],
        };
        const drawn = mod.drawDeadlockGraph(g, {});
        const [vx, vy, vw, vh] = drawn.tags("svg")[0].attrs.viewBox.split(" ").map(Number);
        const labels = drawn.all((n) => n.hasClass("dlg-edge-label")).map((n) => { const w = wide(n._text, 11); return { text: n._text, x: Number(n.attrs.x) - w / 2, y: Number(n.attrs.y) - 10, w, h: 13 }; });
        const lines = drawn.all((n) => n.hasClass("dlg-line")).map((n) => ({ text: n._text, right: Number(n.attrs.x) + wide(n._text, 12) }));
        out.pictures.push({ name: shape + "/" + length, arrows: pairs.length, view: { x: vx, y: vy, w: vw, h: vh }, labels, cards: xy.map(([x, y]) => ({ x, y, w: 240, h: 150 })), lines });
      }
    }
    break;
  }
  /* #13781: more arrows than labels fit. `crowd`: ten cards with 2,500 arrows, then one arrow between two cards with empty space around them. */
  case "fullPicture": {
    const at = (n) => [...Array(n)].map((_, i) => [40 + (i % 5) * 360, 40 + Math.floor(i / 5) * 360]);
    const draw = (xy, pairs) => {
      const g = {
        width: Math.max(...xy.map((p) => p[0])) + 280, height: Math.max(...xy.map((p) => p[1])) + 190, node_width: 240, node_height: 150, cycles: [],
        processes: xy.map(([x, y], i) => proc("p" + i, 51 + i, x, y)),
        edges: pairs.map(([w, o]) => ({ waiter: "p" + w, owner: "p" + o, self: w === o, resource_kind: "exchangeEvent", resource_label: "exchangeEvent", request_mode: "X", owner_mode: "X" })),
      };
      const drawn = mod.drawDeadlockGraph(g, {});
      const tipped = (n) => n.children.some((c) => c.tag === "title");
      const lines = drawn.all((n) => n.hasClass("dlg-edge"));
      return { arrows: pairs.length, labels: drawn.all((n) => n.hasClass("dlg-edge-label") && tipped(n)).length, tipsOnLines: lines.filter(tipped).length, lastLineHasTip: tipped(lines[lines.length - 1]) };
    };
    out.loops = draw([[40, 40], [40, 393]], [...Array(40)].map(() => [0, 0]));
    out.crowd = draw([...at(10), [40, 1600], [40, 1953]], [...[...Array(2500)].map((_, i) => [i % 10, (i + 1 + (Math.floor(i / 10) % 9)) % 10]), [10, 11]]);
    break;
  }
  case "openSurvivesRebuild": {
    const first = mod.deadlockGraphCell("srv", row());
    open(first);
    const rebuilt = mod.deadlockGraphCell("srv", row());
    out.reopened = rebuilt.open;
    out.svg = rebuilt.tags("svg").length;
    const other = mod.deadlockGraphCell("other", row());
    out.otherServerOpen = other.open;
    out.otherServerSvg = other.tags("svg").length;
    break;
  }
  default:
    throw new Error("unknown scenario " + process.argv[3]);
}
console.log(JSON.stringify(out));
