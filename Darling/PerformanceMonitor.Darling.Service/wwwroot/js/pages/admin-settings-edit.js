/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* Admin > Alert Settings: editing one section in place (#12805). A section's Edit button turns its values into inputs; Save sends
   only the fields that were changed, to PUT /api/alert-settings or PUT /api/service-flags. The service validates and its
   sentence is shown; what was typed stays. */

import { el, apiWrite, showRefusal } from "../util.js";
import { databaseProtectionOutcome } from "./admin-database-protection.js";

/* Shown but not editable here: retired or computed values, the three ages (they have their own editor) and the resolution flags. */
const READ_ONLY = new Set(["poison_wait.threshold_ms", "analysis.uncorroborated_route_source", "delivery.send_resolutions",
  "backup_overdue.threshold_hours", "log_backup_overdue.threshold_minutes", "checkdb_overdue.threshold_hours", "paused"]);
/* Sent as null when the box is emptied. */
const NULLABLE = new Set(["analysis.uncorroborated_route"]);

/* One draft per section being edited, in module scope so the 60 s repaint keeps it. */
const drafts = new Map();

export function clearSectionDrafts() {
  drafts.clear();
}

export function hasSectionEdits() {
  return [...drafts.values()].some((d) => Object.keys(settingsChanges(d.base, d.typed)).length > 0);
}

export function editableSetting(setting, raw) {
  return !READ_ONLY.has(setting) && !setting.endsWith("_unit") && !setting.endsWith("_unit_postgres")
    && (raw === null ? NULLABLE.has(setting) : ["boolean", "number", "string"].includes(typeof raw) || Array.isArray(raw));
}

/* The box's starting state: a boolean for a checkbox, else text (a list is one entry per line). */
const boxValue = (raw) => (typeof raw === "boolean" ? raw : Array.isArray(raw) ? raw.join("\n") : raw === null ? "" : String(raw));

function wireValue(setting, raw, typed) {
  if (typeof raw === "boolean") return typed;
  if (Array.isArray(raw)) return typed.split("\n").map((v) => v.trim()).filter((v) => v !== "");
  if (typeof raw === "number") return typed.trim() !== "" && Number.isFinite(Number(typed)) ? Number(typed) : typed;
  return typed === "" && NULLABLE.has(setting) ? null : typed;
}

/** The PUT body: only the fields whose box differs from where it started. "group.field" nests under its group. */
export function settingsChanges(base, typed) {
  const body = {};
  for (const [setting, value] of Object.entries(typed)) {
    if (value === boxValue(base[setting])) continue;
    const wire = wireValue(setting, base[setting], value);
    const dot = setting.indexOf(".");
    if (dot < 0) body[setting] = wire;
    else (body[setting.slice(0, dot)] ||= {})[setting.slice(dot + 1)] = wire;
  }
  return body;
}

function input(row, raw, draft) {
  const setting = row.setting;
  const current = Object.hasOwn(draft.typed, setting) ? draft.typed[setting] : boxValue(draft.base[setting]);
  const attrs = { class: "tag-input", "data-setting": setting };
  const box = Array.isArray(raw)
    ? el("textarea", { ...attrs, rows: "3" })
    : el("input", typeof raw === "boolean" ? { "data-setting": setting, type: "checkbox" } : { ...attrs, type: "text", inputmode: typeof raw === "number" ? "decimal" : "text" });
  if (typeof raw === "boolean") box.checked = current;
  else box.value = current;
  const keep = () => { draft.typed[setting] = typeof raw === "boolean" ? box.checked : box.value; };
  box.addEventListener("input", keep);
  box.addEventListener("change", keep);
  const name = row.label + (Array.isArray(raw) ? ", one per line" : "");
  return el("label", { class: "tag-field" }, [el("span", { class: "mute-label", text: name }), box]);
}

/** The nodes under one section's heading. `raw` maps a row's setting to its value as read; `table` draws the read-only rows. */
export function sectionNodes({ title, rows, raw, url, table, repaint }) {
  const draft = drafts.get(title);
  const editable = rows.filter((r) => editableSetting(r.setting, raw[r.setting]));
  if (!draft) {
    if (!editable.length) return [table(rows)];
    const edit = el("button", { class: "btn settings-edit", type: "button", text: "Edit", "data-action": "edit-settings", "data-section": title, "aria-label": "Edit " + title });
    edit.addEventListener("click", () => {
      drafts.set(title, { base: Object.fromEntries(editable.map((r) => [r.setting, raw[r.setting]])), typed: {}, message: "", busy: false });
      return repaint();
    });
    return [table(rows), edit];
  }
  const shown = editable.filter((r) => Object.hasOwn(draft.base, r.setting));
  const rest = rows.filter((r) => !shown.includes(r));
  const status = el("div", { class: draft.message ? "strip error" : "mute-label", role: "alert", "data-field": "settings-status", text: draft.message });
  draft.status = status; /* the newest draw's status line */
  const say = (message) => {
    draft.message = message;
    status.className = "strip error";
    status.textContent = message;
  };
  const save = el("button", { class: "btn primary", type: "button", text: "Save", "data-action": "save-settings", "data-section": title });
  save.addEventListener("click", async () => {
    if (draft.busy) return;
    const sent = { ...draft.typed };
    const body = settingsChanges(draft.base, sent);
    if (Object.keys(body).length) {
      draft.busy = true;
      const out = databaseProtectionOutcome(await apiWrite("PUT", url, body));
      draft.busy = false;
      /* A repaint during the write drew a new status line, so the answer is kept on the draft and drawn again. */
      if (out.isError) {
        say(out.message);
        await repaint();
        showRefusal(draft.status);
        return;
      }
      /* What was typed during the write is not saved, so the section stays open with the sent values as its start. */
      for (const [setting, value] of Object.entries(sent)) {
        draft.base[setting] = wireValue(setting, draft.base[setting], value);
        if (draft.typed[setting] === value) delete draft.typed[setting];
      }
      draft.message = "";
      if (Object.keys(settingsChanges(draft.base, draft.typed)).length) return repaint();
    }
    drafts.delete(title);
    return repaint();
  });
  const cancel = el("button", { class: "btn", type: "button", text: "Cancel", "data-action": "cancel-settings", "data-section": title });
  cancel.addEventListener("click", () => {
    drafts.delete(title);
    return repaint();
  });
  return [
    el("div", { class: "tag-form", "data-settings-form": title }, [
      ...shown.map((r) => input(r, raw[r.setting], draft)),
      el("div", { class: "tag-field" }, [save, cancel]),
      status,
    ]),
    ...(rest.length ? [table(rest)] : []),
  ];
}
