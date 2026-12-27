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
  process.stdout.write(JSON.stringify({
    rows: rows.map((r) => [r.use, r.limit, r.state_text]),
    asked,
    hours: read.hours.map((h) => h.hour),
    cut: read.cut,
    notes: [
      page.perfcastLimitsNote({ limits: { findings: [{}], findings_note: "1 of 2 findings is listed." } }),
      page.perfcastLimitsNote({ limits: { findings: [], findings_note: "none found" } }),
      page.perfcastLimitsNote({}),
    ],
  }));
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}
