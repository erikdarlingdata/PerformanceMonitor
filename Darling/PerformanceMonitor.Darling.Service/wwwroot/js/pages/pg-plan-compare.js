/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* PostgreSQL plan compare (#12275 part 3): pure functions that turn one compare_pg_plans answer into what the compare pane draws.
   No DOM and no fetch: pg-plan-compare-view.js draws it.

   - The answer lists the merged tree once, each node marked same, changed, added (only in B) or removed (only in A), with every figure
     as { a, b, difference }. Side A draws the nodes that are not added, side B the nodes that are not removed.
   - A figure either plan did not carry is null, and shows as a dash. It is never 0, and a difference needs both sides.
   - The same marks and sentences run in the Viewer (PgPlanCompare, PgPlanCompareText), so both show the same words. */

const FIGURES = [
  ["estimated_rows", "rows"],
  ["actual_rows", "actual rows"],
  ["exclusive_ms", "own ms"],
];

const nf = (n, digits = 2) => n.toLocaleString(undefined, { maximumFractionDigits: digits });

const figure = (n, side) => (n && typeof n[side] === "number" && Number.isFinite(n[side]) ? n[side] : null);

/** "rows 100 to 5,000 (+4,900)" for one figure that differs, or null when it does not, or when a side lacks it. */
function differenceNote(label, f) {
  if (!f || typeof f.a !== "number" || typeof f.b !== "number" || typeof f.difference !== "number" || f.difference === 0) return null;
  return label + " " + nf(f.a) + " to " + nf(f.b) + " (" + (f.difference > 0 ? "+" : "-") + nf(Math.abs(f.difference)) + ")";
}

/** The words after a changed node: its row and time differences, or "" for any other node. */
export function nodeChangeNote(node) {
  if (!node || node.status !== "changed") return "";
  return FIGURES.map(([key, label]) => differenceNote(label, node[key])).filter((n) => n !== null).join(", ");
}

/**
 * One side of the compare as a tree the plan tree drawer takes (pgPlanTreeView), each row carrying its mark and note.
 * side is "a" or "b". Returns { rows, hasActuals, hasTiming, hasBuffers, hottestId, rootInclusiveMs, noLoops }.
 */
export function compareSideTree(answer, side) {
  const gone = side === "a" ? "added" : "removed";
  const nodes = (answer && Array.isArray(answer.nodes) ? answer.nodes : []).filter((n) => n && n.status !== gone);
  const rows = nodes.map((n, id) => {
    const planRows = figure(n.estimated_rows, side);
    const actualRows = figure(n.actual_rows, side);
    const hit = figure(n.shared_hit_blocks, side);
    const read = figure(n.shared_read_blocks, side);
    const temp = figure(n.temp_blocks, side);
    const row = {
      id,
      depth: typeof n.depth === "number" ? n.depth : 0,
      label: n.label || n.node_type || "",
      totalCost: null,
      planRows,
      actualRows,
      loops: null,
      inclusiveMs: null,
      exclusiveMs: figure(n.exclusive_ms, side),
      share: null,
      sharedHit: hit,
      sharedRead: read,
      tempBlocks: temp,
      misestimate: null,
      isHottest: false,
      mark: n.status,
      note: nodeChangeNote(n),
    };
    /* The same rule as the tree: off by max(actual, estimate) / max(min(actual, estimate), 1), from 10 up. */
    if (actualRows !== null && planRows !== null) {
      const factor = Math.max(actualRows, planRows) / Math.max(Math.min(actualRows, planRows), 1);
      if (factor >= 10) row.misestimate = factor;
    }
    return row;
  });

  const timed = rows.filter((r) => r.exclusiveMs !== null);
  const total = timed.reduce((sum, r) => sum + r.exclusiveMs, 0);
  let hottestId = null;
  for (const r of timed) {
    if (total > 0) r.share = r.exclusiveMs / total;
    if (hottestId === null || r.exclusiveMs > rows[hottestId].exclusiveMs) hottestId = r.id;
  }
  if (hottestId !== null) rows[hottestId].isHottest = true;

  return {
    rows,
    hasActuals: rows.some((r) => r.actualRows !== null),
    hasTiming: timed.length > 0,
    hasBuffers: rows.some((r) => r.sharedHit !== null || r.sharedRead !== null || r.tempBlocks !== null),
    rootInclusiveMs: null,
    hottestId,
    noLoops: true,
  };
}

/** The counts line under the status: "3 same, 1 changed, 1 added, 0 removed". */
export function compareCountsLine(answer) {
  const c = answer && answer.counts ? answer.counts : null;
  if (!c) return "";
  return [["same", c.same], ["changed", c.changed], ["added", c.added], ["removed", c.removed]]
    .map(([word, n]) => (typeof n === "number" ? n : 0) + " " + word)
    .join(", ");
}

const SIDE_WORD = { a: "A", b: "B" };

/**
 * The sentence for a compare answer that is not a compare, or for one that is.
 * `answer` is the answer body (status, message, hints, ...). Returns { kind: "ok" | "same_shape" | "plan_expired" | "ambiguous_prefix" | "other", text, candidates }
 * where candidates is [{ side, prefix, candidates: [{ plan_hash, last_captured_at }], truncated }] for an ambiguous prefix.
 */
export function compareStatusSentence(answer) {
  const status = answer && typeof answer.status === "string" ? answer.status : "";
  if (status === "same_shape") {
    return { kind: "same_shape", text: "These two plans have the same shape: every node lines up and no node changed in rows or time.", candidates: [] };
  }
  if (status === "plan_expired") {
    const hints = answer.hints || answer;
    const sides = Array.isArray(hints.sides) ? hints.sides.map((s) => SIDE_WORD[s.side] || String(s.side).toUpperCase()) : [];
    const which = sides.length > 0 ? "plan " + sides.join(" and ") : "one of the plans";
    return {
      kind: "plan_expired",
      text: "The stored capture of " + which + " is gone: it is older than the plan retention or was never stored, so these two cannot be compared. The Plans list shows the hashes still held.",
      candidates: [],
    };
  }
  if (status === "ambiguous_prefix") {
    const hints = answer.hints || answer;
    const sides = Array.isArray(hints.sides) ? hints.sides : [];
    return {
      kind: "ambiguous_prefix",
      text: "A plan hash prefix matches more than one plan of this statement. Pick one of the candidates below.",
      candidates: sides.map((s) => ({
        side: SIDE_WORD[s.side] || String(s.side).toUpperCase(),
        prefix: s.prefix,
        truncated: s.truncated === true,
        candidates: Array.isArray(s.candidates) ? s.candidates : [],
      })),
    };
  }
  if (status === "ok") return { kind: "ok", text: "", candidates: [] };
  return { kind: "other", text: typeof answer?.message === "string" ? answer.message : "This compare has no answer.", candidates: [] };
}

/** The read's parameters for the compare of a route, or null when the route names no two plans. The queryid and the hashes stay text. */
export function compareReadParams(route) {
  if (!route || !route.server || !route.queryid || !route.plan || !route.vs) return null;
  return { server: route.server, query_id: String(route.queryid), plan_hash_a: String(route.plan), plan_hash_b: String(route.vs) };
}
