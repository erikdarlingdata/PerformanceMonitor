/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12816: the Security list of the PostgreSQL Configuration tab, run as shipped. Prints one JSON line. */
import path from "node:path";
import { pathToFileURL } from "node:url";

class FakeNode {
  constructor(tag) { this.tag = tag; this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false }; this.children = []; this.text = ""; this.className = ""; this.style = {}; this.dataset = {}; }
  get textContent() { return this.text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this.text = String(v); this.children = []; }
  setAttribute(k, v) { (this.attrs ||= {})[k] = String(v); if (k === "class") this.className = String(v); }
  appendChild(c) { this.children.push(c); return c; }
  addEventListener() {}
}
const textNode = (t) => Object.assign(new FakeNode(), { text: String(t) });
globalThis.Node = FakeNode;
globalThis.document = { createElement: (t) => new FakeNode(t), createElementNS: () => new FakeNode(), createTextNode: textNode };
globalThis.location = { hash: "" };

const jsDir = process.argv[2];
const mod = await import(pathToFileURL(path.join(jsDir, "pages", "server-tabs", "pg-config.js")).href);
const panels = await import(pathToFileURL(path.join(jsDir, "panels.js")).href);

const state = (s) => ({ check: "hba_md5", state: mod.pgSecurityState({ state: s }), sev: mod.pgSecuritySev({ state: s }), found: mod.pgSecurityFound({ state: s, item_count: 0 }) });
const empty = (reason) => panels.panelEmptyStrip({ emptyText: "x", notYetLine: "not yet line", lastRunFailedLine: "failed line" },
  { kind: "empty", status: "unavailable", message: "The run ended with ERROR: boom-42", hints: reason ? { reason } : null }).textContent;
/* #13184: the shipped column lists through the shipped table; the first body row's cell of one column. */
const cellOf = (columns, row, key) => {
  const all = (n, tag) => [...(n.tag === tag ? [n] : []), ...n.children.flatMap((c) => all(c, tag))];
  const grid = panels.VIZ.table({ rows: [row] }, { rowsKey: "rows", title: "t", tools: false, columns });
  const at = columns.findIndex((c) => c.key === key);
  const td = all(all(grid, "tbody")[0], "td")[at];
  return { text: td.textContent, copied: columns[at].copyValue ? columns[at].copyValue(row) : td.textContent, clamped: td.className.split(" ").includes("clamp"), opens: td.children.some((c) => (c.attrs || {}).role === "button") };
};
/* #13246: the text of a Setting cell between the places where the browser may break the line. */
const nameCell = (columns, row) => {
  const all = (n, tag) => [...(n.tag === tag ? [n] : []), ...n.children.flatMap((c) => all(c, tag))];
  const td = all(all(panels.VIZ.table({ rows: [row] }, { rowsKey: "rows", title: "t", tools: false, columns }), "tbody")[0], "td")[columns.findIndex((c) => c.key === "name")];
  const pieces = [""];
  const walk = (n) => {
    if (n.tag === "wbr") pieces.push("");
    pieces[pieces.length - 1] += n.text;
    n.children.forEach(walk);
  };
  walk(td);
  return { text: td.textContent, pieces, wraps: td.className.split(" ").includes("wrap") };
};
const longName = "sample_shared_plan_store.idle_generic_plan_drop_timeout";
const long = "CIPHER-A:".repeat(70).slice(0, 600);
const setting = { name: "ssl_ciphers", setting: long, default_value: long };
const changed = { name: "ssl_ciphers", old_value: long, new_value: long + "B" };
/* Longer than the narrow cap at 1440 px, shorter than the length a cell opens from elsewhere. */
const middle = "pg_stat_statements,auto_explain,pg_cron";
const middleRow = { name: "shared_preload_libraries", setting: middle, default_value: middle, old_value: middle, new_value: middle };
const finding = (state) => ({ check_name: "superuser_logins", state, item_count: 2, items: [{ role: "a" }, { role: "b" }], what_it_means: "It means this.", how_to_fix: state === "ok" ? null : "Do that." });
const roles = ["a", "b", "c", "d"].map((role) => ({ role }));

console.log(JSON.stringify({
  states: ["ok", "review", "warning", "not_visible", "not_applicable"].map(state),
  more: mod.pgSecurityDetails({ check_name: "superuser_logins", state: "review", item_count: 60, items: roles }),
  rule: mod.pgSecurityDetails({ check_name: "hba_no_password", state: "warning", item_count: 1, items: [{ line: 91, type: "host", database: ["all"], user: ["all"], address: "10.0.0.0/8" }] }),
  hidden: mod.pgSecurityDetails({ check_name: "hba_md5", state: "not_visible", reason: "Grant EXECUTE." }),
  oldSev: mod.pgSecuritySev({ state: "ok", old: true }),
  oldState: mod.pgSecurityState({ state: "ok", old: true }),
  lastColumn: mod.PG_SECURITY_COLUMNS[mod.PG_SECURITY_COLUMNS.length - 1].key,
  noRun: empty("no_run"),
  failedRun: empty("last_run_failed"),
  noReason: empty(null),
  notRead: mod.pgSecurityNotReadShort({ databases_not_read: ["a", "b", "c", "d", "e"] }),
  allRead: mod.pgSecurityNotReadShort({ databases_not_read: [] }),
  long,
  longName,
  nameCells: [nameCell(mod.PG_SERVER_CONFIG_COLUMNS, { name: longName }), nameCell(mod.PG_CONFIG_CHANGE_COLUMNS, { name: longName })],
  longCells: [cellOf(mod.PG_SERVER_CONFIG_COLUMNS, setting, "setting"), cellOf(mod.PG_SERVER_CONFIG_COLUMNS, setting, "default_value"), cellOf(mod.PG_CONFIG_CHANGE_COLUMNS, changed, "old_value"), cellOf(mod.PG_CONFIG_CHANGE_COLUMNS, changed, "new_value")],
  middleCells: [cellOf(mod.PG_SERVER_CONFIG_COLUMNS, middleRow, "setting"), cellOf(mod.PG_SERVER_CONFIG_COLUMNS, middleRow, "default_value"), cellOf(mod.PG_CONFIG_CHANGE_COLUMNS, middleRow, "old_value"), cellOf(mod.PG_CONFIG_CHANGE_COLUMNS, middleRow, "new_value")],
  warningCell: cellOf(mod.PG_SECURITY_COLUMNS, finding("warning"), "details"),
  okCell: cellOf(mod.PG_SECURITY_COLUMNS, finding("ok"), "details"),
  ok: mod.pgSecurityDetails({ check_name: "hba_md5", state: "ok", items: [] }),
  okOpen: mod.pgSecurityDetails({ check_name: "hba_md5", state: "ok", items: [], when_ok: "open-42" }),
}));
