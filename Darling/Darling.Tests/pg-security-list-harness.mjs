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
  constructor() { this.children = []; this.text = ""; this.className = ""; this.style = {}; this.dataset = {}; }
  get textContent() { return this.text + this.children.map((c) => c.textContent).join(""); }
  set textContent(v) { this.text = String(v); this.children = []; }
  setAttribute() {}
  appendChild(c) { this.children.push(c); return c; }
  addEventListener() {}
}
const textNode = (t) => Object.assign(new FakeNode(), { text: String(t) });
globalThis.Node = FakeNode;
globalThis.document = { createElement: () => new FakeNode(), createElementNS: () => new FakeNode(), createTextNode: textNode };
globalThis.location = { hash: "" };

const jsDir = process.argv[2];
const mod = await import(pathToFileURL(path.join(jsDir, "pages", "server-tabs", "pg-config.js")).href);
const panels = await import(pathToFileURL(path.join(jsDir, "panels.js")).href);

const state = (s) => ({ check: "hba_md5", state: mod.pgSecurityState({ state: s }), sev: mod.pgSecuritySev({ state: s }), found: mod.pgSecurityFound({ state: s, item_count: 0 }) });
const empty = (reason) => panels.panelEmptyStrip({ emptyText: "x", notYetLine: "not yet line", lastRunFailedLine: "failed line" },
  { kind: "empty", status: "unavailable", message: "The run ended with ERROR: boom-42", hints: reason ? { reason } : null }).textContent;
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
  ok: mod.pgSecurityDetails({ check_name: "hba_md5", state: "ok", items: [] }),
}));
