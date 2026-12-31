/* Runs the shipped PerfCast page (wwwroot/js/pages/perfcast.js) under Node: its limits rows over one finding per wording case, and its
   paging reader against a canned fetch. Prints one line of JSON (#12805).
       node perfcast-rows-harness.mjs <path to wwwroot/js> */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { withDocumentListeners } from "./web-picker-driver.mjs";

const jsDir = process.argv[2];
globalThis.Node = class {};
class Drawn extends Node {
  constructor() { super(); this.children = []; this.textContent = ""; this.dataset = {}; }
  appendChild(child) { this.children.push(child); return child; }
  setAttribute() {}
  addEventListener() {}
}
const texts = (node, out = []) => {
  if (Array.isArray(node)) node.forEach((child) => texts(child, out));
  else if (node) { out.push(node.textContent); texts(node.children || [], out); }
  return out;
};
globalThis.document = withDocumentListeners({ createElement: () => ({}), createElementNS: () => ({}), createTextNode: () => ({}) });

const asked = [];
globalThis.fetch = async (url) => {
  const offset = new URL(String(url), "http://x").searchParams.get("offset");
  asked.push(offset);
  const n = offset ? Number(offset) : 0;
  const page = { cpu: { hours: [{ hour: n }] }, as_of: "2026-01-01T00:00:00Z", next_offset: n < 2 ? n + 1 : null };
  return { status: 200, ok: true, headers: { get: () => "application/json" }, text: async () => JSON.stringify(page) };
};

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "perfcast-rows-"));
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  /* The view's two tables are not looked at here, only the sentences the page draws beside them. */
  fs.writeFileSync(path.join(scratch, "panels.js"), "export function gridTable() { return null; }");
  const page = await import(pathToFileURL(path.join(scratch, "pages", "perfcast.js")).href);

  const finding = (subject, used, value, unit, more) => ({
    kind: "edition_cores", subject, used, limit: { resource: "R", value, unit, basis: "B" }, state: "not_reached", sentence: "S", ...more,
  });
  const rows = page.perfcastLimitRows({
    cpu: { limit: { resource: "CPU", value: 100, unit: "percent", basis: "B" }, today_use_percent: 50, state: "not_reached", sentence: "S", queries_multiplier_applied: 2 },
    limits: {
      findings: [
        finding("close", 9999.98, 10000, "MB"),
        finding("cores needed", 12, 16, "logical CPUs", { untested: true }),
        finding("cores needed", null, 8, "cores", { use_note: "not_in_limit_unit", state: "no_data" }),
        finding("cores needed", null, 8, "logical CPUs", { use_note: "socket_size_unknown", state: "no_data" }),
        finding("stale", 5, 10, "MB", { use_note: "not_checked", state: "no_date" }),
        finding("withheld", null, null, "MB", { state: "no_data" }),
        finding("cores needed", 20, 16, "logical CPUs", { state: "reached_at_today" }),
      ],
    },
  }).slice(1);

  const read = await page.readProjection({ server: "srv-a", lookback: 28, ahead: 28, multiplier: 1, step: null });
  /* #13751: how often the whole page draws each note. */
  globalThis.document.createElement = () => new Drawn();
  const times = (findings, note) => {
    const data = {
      cpu: { limit: { resource: "CPU", value: 100, unit: "percent", basis: "B" }, state: "not_reached", sentence: "S", queries_multiplier_applied: 1 },
      limits: { findings, findings_note: "findings note" },
      plan_risk: { state: "nothing_flagged", sentence: "P", queries: [], queries_left_off: 0 },
    };
    const view = page.perfcastView({ res: { data }, hours: [], cut: false }, { multiplier: 1 }, () => {});
    return texts(view).filter((text) => text === note).length;
  };
  const drawn = [
    times([finding("close", 5, 10, "MB")], "findings note"),
    times([], "findings note"),
  ];
  /* #13875: every text the page draws for a plan risk section, with and without a limit on how far back its spills go. */
  const planTexts = (section) => {
    const data = {
      cpu: { limit: { resource: "CPU", value: 100, unit: "percent", basis: "B" }, state: "not_reached", sentence: "S", queries_multiplier_applied: 1 },
      plan_risk: { sentence: "P", queries: [], queries_left_off: 0, spills_read: true, ...section },
    };
    return texts(page.perfcastView({ res: { data }, hours: [], cut: false }, { multiplier: 1 }, () => {})).filter((text) => text);
  };
  const from = "2026-12-24T09:12:00.0000000Z";
  const spillReach = {
    listed: planTexts({ state: "plan_risk", queries: [{ query_hash: "0x01", state: "spills_today" }], spills_known_from_utc: from }),
    nothing: planTexts({ state: "nothing_flagged", spills_known_from_utc: from }),
    whole: planTexts({ state: "plan_risk", queries: [{ query_hash: "0x01", state: "spills_today" }], spills_known_from_utc: null }),
  };
  process.stdout.write(JSON.stringify({
    spillReach,
    rows: rows.map((r) => [r.use, r.limit, r.state_text]),
    asked,
    hours: read.hours.map((h) => h.hour),
    cut: read.cut,
    drawn,
  }));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
