/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* PostgreSQL plan compare pane (#12275 part 3): draws one compare_pg_plans answer as two trees side by side, plan A (before) on the
   left and plan B (after) on the right, with the tree drawer the plan viewer uses (pgPlanTreeView). The marks, the notes and the status
   sentences come from pg-plan-compare.js. The query page (pg-query.js) opens it for the `plan` and `vs` parameters of its address.
   Everything is drawn through el() with text: or string children (textContent): the plan and its labels are untrusted content. */

import { el, mount, readTool, loadingStrip, errorStrip, localTime } from "../util.js";
import { pgPlanTreeView } from "./pg-plan-viewer.js";
import { compareSideTree, compareCountsLine, compareStatusSentence, compareReadParams } from "./pg-plan-compare.js";
import { pgQueryHref } from "./pg-query-link.js";

const nf = (n, digits = 2) => n.toLocaleString(undefined, { maximumFractionDigits: digits });
const dash = "\u2014";

/** "12.5 ms" or a dash: a time the plan did not carry is never 0. */
const msOrDash = (v) => (typeof v === "number" ? nf(v) + " ms" : dash);

/** "A to B (+d)" for one figure of the answer, a dash for any part either plan lacks. */
function figureLine(label, f) {
  const a = msOrDash(f && f.a);
  const b = msOrDash(f && f.b);
  const d = f && typeof f.difference === "number" ? " (" + (f.difference > 0 ? "+" : f.difference < 0 ? "-" : "") + nf(Math.abs(f.difference)) + ")" : "";
  return label + ": " + a + " to " + b + d;
}

function findingsFor(side, label) {
  const list = side && Array.isArray(side.findings) ? side.findings : [];
  return el("div", { class: "pg-plan-compare-findings" }, [
    el("h4", { text: label + ": " + (list.length === 0 ? "no findings" : (side.finding_count ?? list.length) + (side.finding_count === 1 ? " finding" : " findings")) }),
    ...(list.length > 0
      ? [el("ul", {}, list.map((f) => el("li", {}, [
          el("span", { class: "badge", text: String(f.severity || "") }),
          " " + String(f.message || ""),
          f.fix ? el("div", { class: "muted", text: String(f.fix) }) : null,
        ])))]
      : []),
    side && side.truncated ? el("div", { class: "muted", text: "Only the first " + list.length + " findings are listed." }) : null,
  ]);
}

/** The candidate list of an ambiguous prefix: each is a link that re-opens the compare with that hash on that side. */
function candidateList(route, sentence) {
  return el("div", { class: "pg-plan-compare-candidates" }, sentence.candidates.map((s) =>
    el("div", {}, [
      el("div", { text: "Plan " + s.side + " (prefix " + s.prefix + ") matches" + (s.truncated ? " at least " : " ") + s.candidates.length + " plans:" }),
      el("ul", {}, s.candidates.map((c) => {
        const plan = s.side === "A" ? c.plan_hash : route.plan;
        const vs = s.side === "B" ? c.plan_hash : route.vs;
        return el("li", {}, [
          el("a", { class: "mono", href: pgQueryHref(route.server, route.queryid, route.database, plan, vs), text: String(c.plan_hash) }),
          c.last_captured_at ? el("span", { class: "muted", text: " last captured " + localTime(c.last_captured_at) }) : null,
        ]);
      })),
    ])));
}

/** The pane for one answer (the body of a read, or the empty envelope's data). */
export function buildPgPlanCompare(route, answer) {
  const sentence = compareStatusSentence(answer);
  const back = el("a", { href: pgQueryHref(route.server, route.queryid, route.database), text: "Close the compare" });
  if (sentence.kind !== "ok" && sentence.kind !== "same_shape") {
    return el("div", { class: "card pg-plan-compare" }, [
      el("div", { class: sentence.kind === "other" ? "strip error" : "strip notice", "data-compare-status": sentence.kind, text: sentence.text }),
      sentence.kind === "ambiguous_prefix" ? candidateList(route, sentence) : null,
      back,
    ]);
  }

  const sideA = compareSideTree(answer, "a");
  const sideB = compareSideTree(answer, "b");
  const titleA = "Plan A " + (answer.plan_source_a === "generic" ? "(Estimated) " : "") + String(answer.plan_hash_a || route.plan) + (answer.captured_at_a ? ", captured " + localTime(answer.captured_at_a) : "");
  const titleB = "Plan B " + (answer.plan_source_b === "generic" ? "(Estimated) " : "") + String(answer.plan_hash_b || route.vs) + (answer.captured_at_b ? ", captured " + localTime(answer.captured_at_b) : "");
  return el("div", { class: "card pg-plan-compare plan-panel" }, [
    el("h3", { text: "Plan compare" }),
    sentence.kind === "same_shape" ? el("div", { class: "strip empty", "data-compare-status": "same_shape", text: sentence.text }) : null,
    /* #12361: a compare with an estimated side says so in its header. */
    answer.plan_note ? el("div", { class: "strip notice", "data-compare-status": "estimated", text: answer.plan_note }) : null,
    el("div", { class: "muted", text: compareCountsLine(answer) }),
    el("div", { class: "muted", text: figureLine("Planning", answer.planning_ms) + ". " + figureLine("Execution", answer.execution_ms) + "." }),
    el("div", { class: "pg-plan-compare-sides" }, [
      el("div", {}, [el("h4", { text: titleA }), pgPlanTreeView(sideA), findingsFor(answer.side_a, "Plan A")]),
      el("div", {}, [el("h4", { text: titleB }), pgPlanTreeView(sideB), findingsFor(answer.side_b, "Plan B")]),
    ]),
    back,
  ]);
}

/** Reads the compare for a route that names two plans and mounts the pane into `host`. Returns the token check the caller uses to drop a stale answer. */
export async function loadPgPlanCompare(host, route, isCurrent) {
  const params = compareReadParams(route);
  if (!params) return;
  mount(host, loadingStrip("Comparing the two plans…"));
  const res = await readTool("compare_pg_plans", params);
  if (isCurrent && !isCurrent()) return;
  let pane;
  if (res.kind === "error") pane = errorStrip(res.message);
  else if (res.kind === "empty") pane = buildPgPlanCompare(route, { ...(res.data || {}), message: res.message });
  else if (res.kind === "data" && res.data) pane = buildPgPlanCompare(route, res.data);
  else pane = errorStrip("The two plans could not be compared.");
  mount(host, pane);
}
