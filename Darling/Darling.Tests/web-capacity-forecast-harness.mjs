/* Runs the shipped row builders (pg-activity.js) and the fleet chip helpers (fleet.js) under Node and prints one line of JSON.
   WebCapacityForecastTests starts it as
       node web-capacity-forecast-harness.mjs <path to wwwroot/js> */
import path from "node:path";
import { pathToFileURL } from "node:url";

globalThis.window = globalThis;
globalThis.document = { createElement: () => ({}), getElementById: () => null, querySelector: () => null, querySelectorAll: () => [], addEventListener() {} };
globalThis.location = { hash: "", pathname: "/", search: "", href: "http://localhost/", origin: "http://localhost" };
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.sessionStorage = globalThis.localStorage;
globalThis.addEventListener = () => {};
globalThis.matchMedia = () => ({ matches: false, addEventListener() {}, removeEventListener() {} });

const load = (p) => import(pathToFileURL(path.join(process.argv[2], p)).href);
const activity = await load("pages/server-tabs/pg-activity.js");
const fleet = await load("pages/fleet.js");
const util = await load("util.js");

const wrap = { reason: "freeze_not_due", sentence: "freezes normally", date: null, days_left: 40, burn_per_day: 1000, ids_remaining: 40000, oldest_database: "app", oldest_age: 60000 };
const data = (disk) => ({
  disk, transaction_ids: wrap, multixacts: wrap,
  sequences: { reason: "not_growing", sentence: "no rate", sequences: [], sequences_left_out: 0 },
  connections: { reason: "more_than_a_year", sentence: "More than a year to the limit.", date: null, days_left: null, used: 10, limit: 97, growth_per_day: 0.5 },
  databases: { reason: "no_limit", sentence: "s", databases: [], databases_left_out: 0 },
});
const volume = (name, date) => ({ name, reason: date ? "dated" : "not_growing", sentence: name, date, days_left: date ? 12 : null, used: 1024, limit: 2048, growth_per_day: date ? 10 : null });

const dated = activity.pgCapacityRows(data({ reason: "dated", sentence: "s", volumes: [volume("/data", "2027-01-03"), volume("/wal", null)], volumes_left_out: 0 }));
const aurora = activity.pgCapacityRows(data({ reason: "aurora_storage_grows", sentence: "Aurora storage grows by itself, so there is no disk date.", volumes: [], volumes_left_out: 0 }));
const usedColumn = activity.PG_CAPACITY_COLUMNS.find((c) => c.key === "used");

util.setActiveRange({ server: "SRV1", hours: 4, startMs: Date.parse("2026-01-02T07:15:00.000Z"), endMs: Date.parse("2026-01-02T10:30:00.000Z"), asOf: "2026-01-02T10:30:00.000Z" });
const rangeEnd = util.activeRangeEnd("SRV1");
const otherServerEnd = util.activeRangeEnd("SRV2") ?? null;
util.setActiveRange(null);
const noRangeEnd = util.activeRangeEnd("SRV1") ?? null;

console.log(JSON.stringify({
  rangeEnd, otherServerEnd, noRangeEnd,
  dated, aurora,
  runsOutShown: activity.PG_CAPACITY_COLUMNS.find((c) => c.key === "runs_out").display(dated[0]) === new Date(2027, 0, 3).toLocaleDateString(),
  saysShown: activity.PG_CAPACITY_COLUMNS.find((c) => c.key === "says").display({ says: "Full on 2027-01-03." }) === "Full on " + new Date(2027, 0, 3).toLocaleDateString() + ".",
  nullUsed: usedColumn.display(aurora[0]),
  growth: activity.pgDatabaseGrowthRows(data({ volumes: [] })),
  chipValue: fleet.pgCapacityValue({ pg_capacity: { resource: "disk", name: "/data", date: "2027-01-03", days: 12 } }),
  chipDetail: fleet.pgCapacityDetail({ pg_capacity: { resource: "disk", name: "/data", date: "2027-01-03", days: 12 } }),
  noChip: fleet.pgCapacityValue({}),
}));
