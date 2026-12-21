/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* PostgreSQL captured-plan viewer (#5229): a "Plan" cell on a Captured Plans row that opens a panel showing that
   row's stored, redacted auto_explain JSON as text - pretty-printed, with Copy and Download .json.

   - The JSON is the row's OWN `plan` field from get_pg_plans. There is no second read, so there is no fetch here.
   - This is a separate module from plan-viewer.js on purpose: that one fetches showplan XML and offers .sqlplan;
     a PostgreSQL plan has no fetch, a different format and a different file type.
   - The summary line comes from this capture's own figures; other captures of the same shape may differ.
   - A Query Identifier inside the JSON is a 64-bit number that JSON.parse rounds in the browser. The grid's string
     queryid is the exact one; the panel says so.
   - The panel opens on a Tree view (#12275 part 2, pg-plan-tree.js): one row per node with estimated and actual rows, time
     and buffers. A toggle shows the JSON text instead, Copy and Download work in both. A plan that is not JSON, or is not a
     plan, has no tree and shows the text as before.
   - XSS: everything is drawn through el() with text: or string children (textContent). Never any markup
     sink or parser. The plan is untrusted content.
 */

import { el } from "../util.js";
import { copyText, downloadText } from "../grid-tools.js";
import { dockPanelUnderRow, undockPanel } from "../plan-row.js";
import { isWithheldMarker, WITHHELD_PLAN_WORDS } from "../mute-context.js";
import { buildPgPlanTree } from "./pg-plan-tree.js";

const UNPARSED_NOTE = "This stored plan is not valid JSON (the log line may have been cut), so it is shown as stored and Download is off.";
const CAPTURE_NOTE = "This capture's figures; other captures of the same shape may differ.";
const NO_ACTUALS_NOTE = "This plan has estimates only. Actual rows, times and loops need auto_explain.log_analyze, and buffers need auto_explain.log_buffers.";
const NO_TIMING_NOTE = "This plan has no times. Times need auto_explain.log_timing.";
const NO_BUFFERS_NOTE = "This plan has no buffer counts. Buffers need auto_explain.log_buffers.";
const QUERY_ID_NOTE = "Query ID is exact in the grid; a Query Identifier inside the JSON is a 64-bit number this page may round.";

/** Which plan panels are open, keyed server|queryid|plan_hash, so a 60 s rebuild keeps them open. */
const openPlans = new Set();
/** Keys whose panel shows the JSON text; any other open panel shows the tree. Kept across the 60 s rebuild like openPlans. */
const jsonViews = new Set();

const keyOf = (server, row) => [server, row.queryid ?? "", row.plan_hash ?? ""].join("|");

export function resetPgPlanViewer() {
  openPlans.clear();
  jsonViews.clear();
}

export function openPgPlanKeys() {
  return [...openPlans];
}

/** The plan as indented text. A string that parses is re-indented; one that does not is returned as stored. */
export function prettyPrintPgPlan(plan) {
  if (plan === null || plan === undefined) return "";
  if (typeof plan === "string") {
    try {
      return JSON.stringify(JSON.parse(plan), null, 2);
    } catch {
      return plan;
    }
  }
  return JSON.stringify(plan, null, 2);
}

const fmt = (n) => n.toLocaleString(undefined, { maximumFractionDigits: 2 });

/** [{ label, value }] for the figures the plan actually carries; a missing figure is left out, never shown as 0. */
export function pgPlanSummary(plan) {
  if (!plan || typeof plan !== "object" || !plan.Plan || typeof plan.Plan !== "object") return [];
  const root = plan.Plan;
  const wanted = [
    ["Total Cost", root["Total Cost"], ""],
    ["Plan Rows", root["Plan Rows"], ""],
    ["Actual Total Time", root["Actual Total Time"], " ms"],
    ["Actual Rows", root["Actual Rows"], ""],
    ["Planning Time", plan["Planning Time"], " ms"],
    ["Execution Time", plan["Execution Time"], " ms"],
  ];
  return wanted.filter(([, v]) => typeof v === "number").map(([label, v, unit]) => ({ label, value: fmt(v) + unit }));
}

export function pgPlanFileName(row) {
  const part = (v) => {
    const s = v === null || v === undefined || v === "" ? "unknown" : String(v);
    return s.replace(/[^A-Za-z0-9._-]/g, "_");
  };
  return "pg-plan-" + part(row.queryid) + "-" + part(row.plan_hash) + ".json";
}

const nf = (n, digits = 2) => n.toLocaleString(undefined, { maximumFractionDigits: digits });
const cellOrDash = (v, f = nf) => (v === null || v === undefined ? "\u2014" : f(v));

/** The tree for one plan: a header line naming the hottest node, the notes for what the plan lacks, and one row per node. */
export function pgPlanTreeView(tree) {
  const hot = tree.hottestId === null ? null : tree.rows[tree.hottestId];
  const header = [];
  if (hot) {
    const share = hot.share === null ? "" : " (" + nf(hot.share * 100, 1) + "% of the time spent in the plan's nodes)";
    header.push(el("div", { class: "plan-tree-hot-line", text: "Most expensive node: " + hot.label + ", " + nf(hot.exclusiveMs) + " ms of its own" + share + "." }));
  }
  if (!tree.hasActuals) header.push(el("div", { class: "strip notice", text: NO_ACTUALS_NOTE }));
  else {
    if (!tree.hasTiming) header.push(el("div", { class: "strip notice", text: NO_TIMING_NOTE }));
    if (!tree.hasBuffers) header.push(el("div", { class: "strip notice", text: NO_BUFFERS_NOTE }));
  }

  const heads = [["Node", false], ["Est. rows", true]];
  if (!tree.hasActuals) heads.push(["Cost", true]);
  /* #12275 part 3: the compare pane's rows carry no loop count (the compare answer has none), so its trees drop that column. */
  else if (tree.noLoops) heads.push(["Actual rows", true], ["Off by", true]);
  else heads.push(["Actual rows", true], ["Loops", true], ["Off by", true]);
  if (tree.hasTiming) heads.push(["Own ms", true], ["% of plan", true]);
  if (tree.hasBuffers) heads.push(["Shared hit", true], ["Shared read", true], ["Temp blocks", true]);

  const body = tree.rows.map((r) => {
    const cells = [
      el("td", { class: "plan-tree-node", style: "padding-left:" + (0.6 + r.depth * 1.2).toFixed(1) + "rem" }, [
        el("span", { text: r.label }),
        r.isHottest ? el("span", { class: "badge plan-tree-badge", text: "hottest" }) : null,
        /* #12275 part 3: a compare row says whether the node is the same, changed, added or removed, and by how much it changed. */
        r.mark ? el("span", { class: "badge plan-tree-mark plan-tree-mark-" + r.mark, text: r.mark }) : null,
        r.note ? el("div", { class: "muted plan-tree-note", text: r.note }) : null,
      ]),
      el("td", { class: "num", text: cellOrDash(r.planRows) }),
    ];
    if (!tree.hasActuals) cells.push(el("td", { class: "num", text: cellOrDash(r.totalCost) }));
    else {
      cells.push(el("td", { class: "num", text: cellOrDash(r.actualRows) }));
      if (!tree.noLoops) cells.push(el("td", { class: "num", text: cellOrDash(r.loops) }));
      cells.push(el("td", { class: "num", text: r.misestimate === null ? "" : nf(r.misestimate, 0) + "x" }));
    }
    if (tree.hasTiming) {
      cells.push(
        el("td", { class: "num", text: cellOrDash(r.exclusiveMs) }),
        el("td", { class: "num", text: cellOrDash(r.share, (v) => nf(v * 100, 1) + "%") }),
      );
    }
    if (tree.hasBuffers) {
      cells.push(
        el("td", { class: "num", text: cellOrDash(r.sharedHit) }),
        el("td", { class: "num", text: cellOrDash(r.sharedRead) }),
        el("td", { class: "num", text: cellOrDash(r.tempBlocks) }),
      );
    }
    return el("tr", { class: (r.isHottest ? "plan-tree-row plan-tree-hot" : "plan-tree-row") + (r.mark ? " plan-tree-row-" + r.mark : "") }, cells);
  });

  return el("div", { class: "plan-tree" }, [
    ...header,
    el("div", { class: "table-wrap" }, [
      el("table", { class: "data plan-tree-table" }, [
        el("thead", {}, [el("tr", {}, heads.map(([label, isNum]) => el("th", { class: isNum ? "num" : "", text: label })))]),
        el("tbody", {}, body),
      ]),
    ]),
  ]);
}

function panelFor(row, key) {
  const plan = row.plan;
  /* #7548: a plan the statement filter withheld whole is stored as the marker, which is not a plan. The page says so in words. */
  if (isWithheldMarker(plan)) return el("div", { class: "plan-panel" }, [el("div", { class: "strip empty", text: WITHHELD_PLAN_WORDS })]);
  const unparsed = typeof plan === "string";
  const pretty = prettyPrintPgPlan(plan);
  const status = el("span", { class: "grid-tools-status", role: "status", "aria-live": "polite" });

  const copy = el("button", { type: "button", class: "btn grid-tool", text: "Copy" });
  copy.addEventListener("click", async () => {
    const out = await copyText(pretty);
    status.textContent = out.message;
  });

  const download = el("button", { type: "button", class: "btn grid-tool", text: "Download .json" });
  if (unparsed) {
    download.disabled = true;
    download.setAttribute("disabled", "");
  } else {
    download.addEventListener("click", () => {
      try {
        downloadText(pgPlanFileName(row), [pretty], "application/json");
        status.textContent = "Downloaded " + pgPlanFileName(row) + ".";
      } catch (e) {
        status.textContent = "Download failed: " + (e && e.message ? e.message : "the browser refused it.");
      }
    });
  }

  /* #12275: a parsed plan with at least one node opens on the tree; the JSON text is one click away. */
  const tree = unparsed ? null : buildPgPlanTree(plan);
  const bodyHost = el("div", { class: "plan-body" });
  const toggles = [];
  const showTree = () => !jsonViews.has(key);
  const drawBody = () => {
    while (bodyHost.firstChild) bodyHost.removeChild(bodyHost.firstChild);
    bodyHost.appendChild(tree && showTree() ? pgPlanTreeView(tree) : el("pre", { class: "code plan-json", text: pretty }));
    for (const [button, wantsTree] of toggles) button.setAttribute("aria-pressed", wantsTree === (tree !== null && showTree()) ? "true" : "false");
  };
  if (tree) {
    for (const [label, wantsTree] of [["Tree", true], ["JSON text", false]]) {
      const button = el("button", { type: "button", class: "btn grid-tool", text: label });
      button.addEventListener("click", () => {
        if (wantsTree) jsonViews.delete(key);
        else jsonViews.add(key);
        drawBody();
      });
      toggles.push([button, wantsTree]);
    }
  }
  drawBody();

  const items = pgPlanSummary(plan);
  const summary = items.length > 0
    ? el("div", { class: "plan-summary" }, [
        ...items.map((i) => el("span", { text: i.label + ": " + i.value })),
        el("span", { class: "muted", text: CAPTURE_NOTE }),
      ])
    : null;
  const hasQueryIdentifier = !unparsed && plan && typeof plan === "object" && Object.prototype.hasOwnProperty.call(plan, "Query Identifier");

  return el("div", { class: "plan-panel" }, [
    el("div", { class: "grid-tools" }, [...toggles.map(([b]) => b), copy, download, status]),
    unparsed ? el("div", { class: "strip notice", text: UNPARSED_NOTE }) : null,
    summary,
    hasQueryIdentifier ? el("div", { class: "muted", text: QUERY_ID_NOTE }) : null,
    bodyHost,
  ]);
}

/** The Plan cell: a toggle button and, while open, the panel under it. "—" when the row carries no plan. */
export function pgPlanCell(server, row) {
  if (row.plan === null || row.plan === undefined || row.plan === "") return document.createTextNode("—");
  const key = keyOf(server, row);
  const host = el("div", { class: "plan-cell" });
  const draw = () => {
    while (host.firstChild) host.removeChild(host.firstChild);
    const open = openPlans.has(key);
    const button = el("button", { type: "button", class: "btn grid-tool", text: open ? "Hide plan" : "Plan" });
    button.setAttribute("aria-expanded", open ? "true" : "false");
    button.setAttribute("title", "Show the captured plan JSON");
    button.addEventListener("click", () => {
      if (openPlans.has(key)) openPlans.delete(key);
      else openPlans.add(key);
      draw();
    });
    host.appendChild(button);
    /* #12361: a plan from EXPLAIN (GENERIC_PLAN) carries no actual rows or timings, and says so beside the button. */
    if (row.plan_source === "generic") {
      host.appendChild(el("span", { class: "muted", title: row.plan_note || "estimated plan (EXPLAIN GENERIC_PLAN): no actual rows or timings", text: " Estimated" }));
    }
    if (open) dockPanelUnderRow(host, panelFor(row, key));
    else undockPanel(host);
  };
  draw();
  return host;
}

export function pgPlanColumn(server) {
  return { key: "plan", label: "Plan", render: (row) => pgPlanCell(server, row), hideWhenEmpty: true, sortable: false, csv: false, filter: false, copy: false };
}
