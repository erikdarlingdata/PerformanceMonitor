/* #12275 part 2: runs the shipped pure functions of wwwroot/js/pages/pg-plan-tree.js over a plan fixture (or the edge cases) and prints
   the result as one line of JSON. PgPlanTreeWebBehaviourTests starts it as
       node web-pg-plan-tree-harness.mjs <path to the js folder> <path to Fixtures/pg-plan-tree> <fixture name | edge>
   No DOM and no fetch: the module is pure. */
import { pathToFileURL } from "node:url";
import { readFileSync } from "node:fs";

const [, , jsRoot, fixtureRoot, what] = process.argv;
const tree = await import(pathToFileURL(jsRoot + "/pages/pg-plan-tree.js").href);

if (what === "edge") {
  const gatherMerge = { Plan: { "Node Type": "Gather Merge", "Workers Launched": 1, "Actual Rows": 1, "Actual Loops": 1, "Actual Total Time": 50, "Plan Rows": 1,
    Plans: [{ "Node Type": "Sort", "Actual Rows": 1, "Actual Loops": 2, "Actual Total Time": 40, "Plan Rows": 1 }] } };
  const neverRan = { Plan: { "Node Type": "Nested Loop", "Actual Rows": 0, "Actual Loops": 1, "Actual Total Time": 10, "Plan Rows": 1,
    Plans: [{ "Node Type": "Seq Scan", "Actual Rows": 0, "Actual Loops": 0, "Actual Total Time": 0, "Plan Rows": 1 }] } };
  const tie = { Plan: { "Node Type": "Append", "Actual Rows": 1, "Actual Loops": 1, "Actual Total Time": 25, "Plan Rows": 1,
    Plans: [{ "Node Type": "Seq Scan", "Actual Rows": 1, "Actual Loops": 1, "Actual Total Time": 10, "Plan Rows": 1 },
            { "Node Type": "Seq Scan", "Actual Rows": 1, "Actual Loops": 1, "Actual Total Time": 10, "Plan Rows": 1 }] } };
  const noTiming = { Plan: { "Node Type": "Seq Scan", "Actual Rows": 5000, "Actual Loops": 1, "Plan Rows": 10 } };
  const labels = { Plan: { "Node Type": "Index Scan", "Index Name": "ix", "Relation Name": "orders", Schema: "sales", Alias: "o", "Subplan Name": "InitPlan 1" } };
  const out = {
    gatherMerge: tree.buildPgPlanTree(gatherMerge).rows.map((r) => [r.inclusiveMs, r.exclusiveMs]),
    neverRan: tree.buildPgPlanTree(neverRan).rows.map((r) => [r.inclusiveMs, r.exclusiveMs]),
    tie: tree.buildPgPlanTree(tie).hottestId,
    noTiming: (() => { const t = tree.buildPgPlanTree(noTiming); return { hasActuals: t.hasActuals, hasTiming: t.hasTiming, hottest: t.hottestId, ms: t.rows[0].exclusiveMs, mis: t.rows[0].misestimate }; })(),
    label: tree.pgPlanNodeLabel(labels.Plan),
    notJson: tree.buildPgPlanTree("{\"Plan\": {\"Node Ty"),
    noNode: tree.buildPgPlanTree({ Plan: {} }),
    nothing: tree.buildPgPlanTree(null),
    array: tree.buildPgPlanTree([{ Plan: { "Node Type": "Result" } }]).rows.length,
    text: tree.buildPgPlanTree(JSON.stringify(tie)).rows.length,
    threshold: [9, 10].map((a) => tree.buildPgPlanTree({ Plan: { "Node Type": "Seq Scan", "Plan Rows": 1, "Actual Rows": a, "Actual Loops": 1 } }).rows[0].misestimate),
    belowOne: tree.buildPgPlanTree({ Plan: { "Node Type": "Seq Scan", "Plan Rows": 100, "Actual Rows": 0, "Actual Loops": 1 } }).rows[0].misestimate,
  };
  console.log(JSON.stringify(out));
} else {
  const plan = JSON.parse(readFileSync(fixtureRoot + "/" + what + ".json", "utf8"));
  console.log(JSON.stringify(tree.buildPgPlanTree(plan)));
}
