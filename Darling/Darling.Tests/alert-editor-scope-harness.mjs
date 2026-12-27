/* Runs the shipped alert rule editor's definition <-> model mapping (wwwroot/js/alert-editor.js) under Node and prints, as one
   line of JSON, how the editor reads a saved scope and what a Save would write back for it (#8077): a servers list with no mode,
   a tagId with no mode, both keys with no mode, and an explicit mode beside a key from another mode. AlertEditorScopeBehaviourTests
   starts it as
       node alert-editor-scope-harness.mjs <path to wwwroot/js> */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[2];

/* The editor module only needs a window, a document and storage to import; nothing here renders. */
const noop = () => {};
class FakeNode {}
const element = () => Object.assign(new FakeNode(), {
  style: {}, dataset: {}, classList: { add: noop, remove: noop, toggle: noop }, children: [], attrs: {}, listeners: {},
  setAttribute(k, v) { this.attrs[k] = String(v); },
  appendChild(c) { this.children.push(c); return c; },
  addEventListener(t, fn) { this.listeners[t] = fn; },
});
globalThis.Node = FakeNode;
globalThis.window = globalThis;
globalThis.document = { createElement: element, createTextNode: (t) => ({ text: String(t) }), addEventListener: noop, body: element(), documentElement: element(), getElementById: () => null, querySelector: () => null };
const storage = { getItem: () => null, setItem: noop, removeItem: noop };
globalThis.localStorage = storage;
globalThis.sessionStorage = storage;
globalThis.location = { hash: "#/alert-rules", pathname: "/", search: "", href: "http://localhost/#/alert-rules", origin: "http://localhost" };
globalThis.fetch = async () => { throw new Error("the scope harness makes no requests"); };

/* The mapping functions are module-private, so the shipped scripts are copied aside and the copy of alert-editor.js is given one
   export line; the product file is not touched. */
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "alert-editor-scope-"));
let mod;
let editor;
try {
  fs.cpSync(jsDir, dir, { recursive: true });
  const file = path.join(dir, "alert-editor.js");
  fs.appendFileSync(file, "\nexport { definitionToModel as __scopeHarnessLoad, modelToDefinition as __scopeHarnessSave, previewRequest as __scopeHarnessPreview, hysteresisSection as __harnessSamples, advancedSection as __harnessAdvanced, alertSaveBlocker as __harnessBlocker, readyToCheck as __harnessReady, thresholdInput as __harnessThreshold, blankModel as __harnessBlank, seededModel as __harnessSeeded, storedServerNames as __harnessStoredNames };\n");
  const editorFile = path.join(dir, "editor.js");
  fs.appendFileSync(editorFile, "\nexport { measureAvailabilityNote as __harnessBadges, measureAvailabilitySummary as __harnessMeasureTitle, annotationAvailabilitySummary as __harnessAnnotationTitle };\n");
  mod = await import(pathToFileURL(file).href);
  editor = await import(pathToFileURL(editorFile).href);
} finally {
  fs.rmSync(dir, { recursive: true, force: true });
}

const metric = { source: "wait_stats", measure: "wait_time_ms", aggregate: "sum", hours: 1 };
const predicate = { op: "ge", warnThreshold: 1000 };

function roundTrip(scope) {
  const model = mod.__scopeHarnessLoad({ metric, predicate, scope }, "rule", "", true);
  return { scopeMode: model.scopeMode, scopeServers: model.scopeServers, scopeTagId: model.scopeTagId, saved: mod.__scopeHarnessSave(model).scope };
}

/* #12845: a saved grouped rule, saved again as it is and with a new threshold. */
const grouped = { metric: { ...metric, groupBy: ["wait_type"] }, predicate };

function groupedSave(warn) {
  const model = mod.__scopeHarnessLoad(grouped, "rule", "", true);
  if (warn != null) model.warn = warn;
  return mod.__scopeHarnessSave(model);
}

function groupedPreview(editingId, warn) {
  const model = mod.__scopeHarnessLoad(grouped, "rule", "", true);
  if (warn != null) model.warn = warn;
  return mod.__scopeHarnessPreview(model, editingId);
}

/* #12950: text typed into a sample or interval box, then what the save gate, the preview gate and a save make of it. */
const find = (node, label) => (node.attrs && node.attrs["aria-label"] === label ? node : (node.children || []).map((c) => find(c, label)).find(Boolean));

function typed(label, text, badInput) {
  const model = mod.__scopeHarnessLoad({ metric, predicate }, "rule", "", true);
  const root = element();
  root.appendChild(mod.__harnessSamples(model, noop));
  root.appendChild(mod.__harnessAdvanced(model, noop));
  const input = find(root, label);
  input.value = text;
  input.validity = { badInput: !!badInput };
  input.listeners.input();
  const def = mod.__scopeHarnessSave(model);
  return { blocker: mod.__harnessBlocker(model), previews: mod.__harnessReady(model), hysteresis: def.hysteresis, interval: def.evaluationIntervalSeconds ?? null };
}

/* #12950: a threshold box holding text the browser cannot read. */
function unreadableCritical() {
  const model = mod.__scopeHarnessLoad({ metric, predicate }, "rule", "", true);
  const input = mod.__harnessThreshold(model, "Critical threshold", "critical", "", noop);
  input.value = "";
  input.validity = { badInput: true };
  input.listeners.input();
  return mod.__harnessBlocker(model);
}

/* #12805: what a rule starts with, by where it came from. */
const starts = (m) => [m.windowHours, m.breachSamples, m.clearSamples];

/* #13761: the platform badge and the two hover titles of one appliesTo gate. */
function platforms(sqlServer, postgres, aurora, over) {
  const appliesTo = { onPrem: sqlServer, azureSqlDb: sqlServer, azureMi: sqlServer, awsRds: sqlServer, postgres, aurora, needsMsdb: false, ...over };
  const note = editor.__harnessBadges({ appliesTo }, null);
  return { badges: note ? note.children.map((b) => b.textContent) : [], titles: [editor.__harnessMeasureTitle({ appliesTo }), editor.__harnessAnnotationTitle({ appliesTo })] };
}

const fleet = [["host-a", "Sales"], ["host-b", "Twin"], ["host-c", "Twin"], ["host-d", "Billing"]].map(([value, label]) => ({ value, label }));

console.log(JSON.stringify({
  platformsPostgres: platforms(false, true, true),
  platformsAurora: platforms(false, false, true),
  platformsSqlServer: platforms(true, false, false),
  platformsNoAzureDb: platforms(true, false, false, { azureSqlDb: false }),
  storedNames: mod.__harnessStoredNames(["Sales", "HOST-D", "Twin", "gone"], fleet),
  operators: ["<", "<=", ">", ">=", "near"].map((op) =>
    mod.__scopeHarnessSave(mod.__scopeHarnessLoad({ metric, predicate: { op, warnThreshold: 1 } }, "rule", "", true)).predicate.op),
  startsNew: starts(mod.__harnessBlank()),
  startsSeeded: starts(mod.__harnessSeeded({ name: "x" })),
  startsStored: starts(mod.__scopeHarnessLoad({ metric: { ...metric, hours: 6 }, predicate, hysteresis: { breachSamples: 5, clearSamples: 4 } }, "rule", "", true)),
  startsStoredBare: starts(mod.__scopeHarnessLoad({ metric: { source: "wait_stats" }, predicate }, "rule", "", true)),
  critical: unreadableCritical(),
  breach: ["0", "-2", "2.5"].map((t) => typed("Breach samples", t)),
  clear: ["0", "-2", "2.5"].map((t) => typed("Clear samples", t)),
  interval: [typed("Evaluation interval, seconds", "90.5"), typed("Evaluation interval, seconds", "", true)],
  good: [typed("Breach samples", "3"), typed("Evaluation interval, seconds", "90"), typed("Evaluation interval, seconds", "")],
  groupedPreviewUnchanged: groupedPreview("12", null),
  groupedPreviewChanged: groupedPreview("12", "2000"),
  groupedStored: grouped,
  groupedUnchanged: groupedSave(null),
  groupedChanged: groupedSave("2000"),
  serversOnly: roundTrip({ servers: ["alpha", "beta"] }),
  tagOnly: roundTrip({ tagId: 7 }),
  both: roundTrip({ servers: ["alpha"], tagId: 7 }),
  explicitAllWithServers: roundTrip({ mode: "all", servers: ["alpha"] }),
}));
