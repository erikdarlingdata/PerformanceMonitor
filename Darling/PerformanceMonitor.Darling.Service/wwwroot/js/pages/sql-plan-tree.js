/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12805: draws the `tree` a plan read answers with view=tree (PlanTreeView in PerformanceMonitor.PlanAnalysis).
   The statement text, names and warnings in it are untrusted: text nodes only. A null figure is "--". */

import { el } from "../util.js";
import { copyText } from "../grid-tools.js";

const fmt = (n) => (typeof n === "number" ? n.toLocaleString(undefined, { maximumFractionDigits: 2 }) : "--");

/** The statements most expensive first, as [{ statement, index }] with the index in plan order. */
export function statementsByCost(tree) {
  return tree.statements.map((statement, index) => ({ statement, index })).sort((a, b) => (b.statement.cost ?? -1) - (a.statement.cost ?? -1) || a.index - b.index);
}

const section = (title, body) => el("div", { class: "plan-section" }, [el("h4", { text: title }), body]);

function summaryLine(s) {
  const parts = ["Cost " + fmt(s.cost), "DOP " + fmt(s.dop)];
  const g = s.memoryGrant;
  if (g) {
    /* #13187: an estimated plan names only the figures it carries. */
    const figures = [["requested", g.requestedKb], ["granted", g.grantedKb], ["used", g.maxUsedKb], ["desired", g.desiredKb]].filter(([, v]) => s.actual || typeof v === "number");
    if (figures.length > 0) parts.push("Memory grant KB: " + figures.map(([name, v]) => name + " " + fmt(v)).join(", "));
  }
  return el("div", { class: "muted", text: parts.join(" · ") });
}

function warningList(warnings) {
  if (warnings.length === 0) return el("div", { class: "muted", text: "No warnings." });
  return el("ul", { class: "plan-warnings" }, warnings.map((w) => el("li", { text: w.severity + ": " + w.text })));
}

function missingIndex(ix, status) {
  const copy = el("button", { type: "button", class: "btn grid-tool", text: "Copy index" });
  copy.addEventListener("click", async () => {
    status.textContent = (await copyText(ix.createStatement)).message;
  });
  return el("div", { class: "plan-index" }, [
    el("div", { class: "grid-tools" }, [el("span", { text: "Impact " + fmt(ix.impact) + "%" }), copy]),
    el("pre", { class: "code", text: ix.createStatement }),
  ]);
}

function parameterTable(parameters) {
  const head = el("tr", {}, ["Name", "Compiled value", "Runtime value"].map((t) => el("th", { text: t })));
  const rows = parameters.map((p) => el("tr", {}, [p.name, p.compiledValue ?? "--", p.runtimeValue ?? "--"].map((t) => el("td", { text: t }))));
  return el("div", { class: "table-wrap" }, [el("table", { class: "data" }, [el("thead", {}, [head]), el("tbody", {}, rows)])]);
}

function operatorTable(s) {
  const actual = s.actual;
  const titles = actual
    ? ["Operator", "Cost %", "Est. rows", "Actual rows", "Executions", "Own ms", "Own CPU ms", "Warnings"]
    : ["Operator", "Cost %", "Est. rows", "Warnings"];
  const rows = s.operators.map((o) => {
    const figures = actual
      ? [fmt(o.costPercent), fmt(o.estimatedRows), fmt(o.actualRows), fmt(o.executions), fmt(o.ownMs), fmt(o.ownCpuMs), fmt(o.warnings.length)]
      : [fmt(o.costPercent), fmt(o.estimatedRows), fmt(o.warnings.length)];
    const name = el("td", { class: "plan-tree-node", style: "padding-left:" + (0.6 + o.depth * 1.2).toFixed(1) + "rem" }, [
      el("span", { text: o.label }),
      o.hottest ? el("span", { class: "badge plan-tree-badge", text: "hottest" }) : null,
      ...o.warnings.map((w) => el("div", { class: "muted plan-tree-note", text: w.severity + ": " + w.text })),
    ]);
    return el("tr", { class: o.hottest ? "plan-tree-row plan-tree-hot" : "plan-tree-row" }, [name, ...figures.map((f) => el("td", { class: "num", text: f }))]);
  });
  return el("div", { class: "plan-tree" }, [
    s.operators.length < s.operatorsTotal
      ? el("div", { class: "strip notice", text: "Showing " + fmt(s.operators.length) + " of " + fmt(s.operatorsTotal) + " operators. The XML view has the whole plan." })
      : null,
    el("div", { class: "table-wrap" }, [
      el("table", { class: "data plan-tree-table" }, [el("thead", {}, [el("tr", {}, titles.map((t) => el("th", { text: t })))]), el("tbody", {}, rows)]),
    ]),
  ]);
}

/** The drawing for one plan. `selected` is the statement index in plan order, or null for the most expensive. */
export function sqlPlanTreeView(tree, selected, pick) {
  const ordered = statementsByCost(tree);
  const index = selected != null && tree.statements[selected] ? selected : ordered[0].index;
  const s = tree.statements[index];
  const status = el("span", { class: "grid-tools-status", role: "status", "aria-live": "polite" });
  const list =
    ordered.length < 2
      ? null
      : el("div", { class: "plan-statements" }, ordered.map(({ statement, index: i }) => {
          const button = el("button", {
            type: "button",
            class: "btn grid-tool",
            text: "Cost " + fmt(statement.cost) + ": " + (statement.text || statement.type || "statement").slice(0, 80),
            "aria-pressed": i === index ? "true" : "false",
          });
          button.addEventListener("click", () => pick(i));
          return button;
        }));
  return el("div", { class: "plan-drawing" }, [
    list,
    el("pre", { class: "code", text: s.text || "--" }),
    s.textCut ? el("div", { class: "muted", text: "Statement text is cut at 2,000 characters." }) : null,
    summaryLine(s),
    section("Warnings", warningList(s.warnings)),
    s.missingIndexes.length > 0 ? section("Missing indexes", el("div", {}, [...s.missingIndexes.map((ix) => missingIndex(ix, status)), status])) : null,
    s.parameters.length > 0 ? section("Parameters", parameterTable(s.parameters)) : null,
    section("Operators", operatorTable(s)),
  ]);
}
