/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* PostgreSQL captured-plan tree (#12275 part 2): pure functions that turn one stored auto_explain plan into flat rows,
   one per node in plan order. No DOM and no fetch: pg-plan-viewer.js draws the rows.

   The same rules run in C# (PgPlanTree in Darling.Analysis, for the Viewer), so both show the same figures:
   - Rows are as PostgreSQL gives them: `Plan Rows` and `Actual Rows` are per loop, `Actual Loops` is the loop count.
   - Inclusive ms = `Actual Total Time` x loops. Below a `Gather` / `Gather Merge` (any depth) the loops are divided by
     (`Workers Launched` + 1) first, because the per-loop time there is an average over the processes that ran it.
   - Exclusive ms = inclusive minus the sum of the children's inclusive, never below 0 (an InitPlan or CTE child can run
     longer than the node it hangs from). Null when the node or any child has no timing. Share = exclusive / the sum of every node's exclusive (#12326), so the shares add up to 1 and none passes it;
     null when that sum is 0.
   - Misestimate = max(actual, estimate) / max(min(actual, estimate), 1), reported from 10 up, needing only `Actual Rows` and `Plan Rows` (both per loop).
   - The hottest node has the largest exclusive ms (the first in plan order on a tie). A plan with no timing has none.
   - A figure the plan did not carry is null, never 0.
   The plan is untrusted: every read checks the type, and nothing here builds markup. */

export const MISESTIMATE_FROM = 10;

const num = (o, k) => (o && typeof o[k] === "number" && Number.isFinite(o[k]) ? o[k] : null);
const text = (o, k) => (o && typeof o[k] === "string" && o[k] !== "" ? o[k] : null);

/** The plan object the node tree hangs from, or null. Mirrors PgPlanParser: an object with `Plan`, one that is itself a node, or an array of those. */
function rootNodeOf(plan) {
  if (Array.isArray(plan)) {
    for (const item of plan) {
      const found = rootNodeOf(item);
      if (found) return found;
    }
    return null;
  }
  if (!plan || typeof plan !== "object") return null;
  if (plan.Plan && typeof plan.Plan === "object" && !Array.isArray(plan.Plan)) return typeof plan.Plan["Node Type"] === "string" ? plan.Plan : null;
  return typeof plan["Node Type"] === "string" ? plan : null;
}

/** "Seq Scan on public.orders o", "Index Scan using ix on sales.orders o", "Hash Join (Inner)", "Aggregate (Hashed) [InitPlan 1]". Same string as PgPlanTree.Label in C#. */
export function pgPlanNodeLabel(node) {
  let label = node["Node Type"];
  const qualifiers = [text(node, "Join Type"), text(node, "Strategy")].filter((q) => q !== null);
  if (qualifiers.length > 0) label += " (" + qualifiers.join(", ") + ")";
  const index = text(node, "Index Name");
  if (index) label += " using " + index;
  const relation = text(node, "Relation Name");
  const target = relation ?? text(node, "CTE Name");
  if (target) {
    const schema = text(node, "Schema");
    label += " on " + (schema && relation ? schema + "." : "") + target;
  }
  /* PostgreSQL's own text prints the alias only when it differs from the relation. */
  const alias = text(node, "Alias");
  if (alias && alias !== target) label += " " + alias;
  const sub = text(node, "Subplan Name");
  if (sub) label += " [" + sub + "]";
  return label;
}

/**
 * The tree rows for one plan (an object or the stored text), or null when it is not a plan.
 * { rows, hasActuals, hasTiming, hasBuffers, rootInclusiveMs, hottestId }; each row
 * { id, depth, label, totalCost, planRows, actualRows, loops, inclusiveMs, exclusiveMs, share, sharedHit, sharedRead, tempBlocks, misestimate, isHottest }.
 */
export function buildPgPlanTree(plan) {
  if (typeof plan === "string") {
    try {
      plan = JSON.parse(plan);
    } catch {
      return null;
    }
  }
  const root = rootNodeOf(plan);
  if (!root) return null;

  const rows = [];
  const walk = (node, depth, divisor, children) => {
    const loops = num(node, "Actual Loops");
    const actualRows = num(node, "Actual Rows");
    const perLoopMs = num(node, "Actual Total Time");
    const planRows = num(node, "Plan Rows");
    const isGather = node["Node Type"] === "Gather" || node["Node Type"] === "Gather Merge";
    const hit = num(node, "Shared Hit Blocks");
    const read = num(node, "Shared Read Blocks");
    const tempRead = num(node, "Temp Read Blocks");
    const tempWritten = num(node, "Temp Written Blocks");
    const row = {
      id: rows.length,
      depth,
      label: pgPlanNodeLabel(node),
      totalCost: num(node, "Total Cost"),
      planRows,
      actualRows,
      loops,
      inclusiveMs: perLoopMs !== null && loops !== null ? (perLoopMs * loops) / divisor : null,
      exclusiveMs: null,
      share: null,
      sharedHit: hit,
      sharedRead: read,
      tempBlocks: tempRead === null && tempWritten === null ? null : (tempRead ?? 0) + (tempWritten ?? 0),
      misestimate: null,
      isHottest: false,
    };
    if (actualRows !== null && planRows !== null) {
      const factor = Math.max(actualRows, planRows) / Math.max(Math.min(actualRows, planRows), 1);
      if (factor >= MISESTIMATE_FROM) row.misestimate = factor;
    }
    rows.push(row);
    children.push(row);

    const below = isGather ? (num(node, "Workers Launched") ?? 0) + 1 : divisor;
    const kids = [];
    if (Array.isArray(node.Plans)) {
      for (const child of node.Plans) {
        if (child && typeof child === "object" && typeof child["Node Type"] === "string") walk(child, depth + 1, below, kids);
      }
    }
    /* Each call's list holds only its own direct children: a grandchild is already inside its parent's inclusive time. */
    row.directChildren = kids;
    return row;
  };
  const top = [];
  walk(root, 0, 1, top);

  let hasTiming = false;
  for (const r of rows) {
    if (r.inclusiveMs === null) continue;
    hasTiming = true;
    /* A child with no timing leaves this node's own time unknown (null), never "the child counted as 0" (#12326, as PgPlanTree does). */
    if (r.directChildren.some((k) => k.inclusiveMs === null)) continue;
    const kids = r.directChildren.reduce((sum, k) => sum + k.inclusiveMs, 0);
    r.exclusiveMs = Math.max(0, r.inclusiveMs - kids);
  }
  const rootInclusiveMs = rows[0].inclusiveMs;
  const totalExclusiveMs = rows.reduce((sum, r) => sum + (r.exclusiveMs ?? 0), 0);
  let hottestId = null;
  if (hasTiming) {
    for (const r of rows) {
      if (r.exclusiveMs === null) continue;
      if (totalExclusiveMs > 0) r.share = r.exclusiveMs / totalExclusiveMs;
      if (hottestId === null || r.exclusiveMs > rows[hottestId].exclusiveMs) hottestId = r.id;
    }
    if (hottestId !== null) rows[hottestId].isHottest = true;
  }
  for (const r of rows) delete r.directChildren;

  return {
    rows,
    hasActuals: rows.some((r) => r.actualRows !== null),
    hasTiming,
    hasBuffers: rows.some((r) => r.sharedHit !== null || r.sharedRead !== null || r.tempBlocks !== null),
    rootInclusiveMs,
    hottestId,
  };
}
