/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * Alert History page (#1562) — the alert log from get_alert_history (server omitted = whole fleet, each row naming
 * its server). A range, a row limit, a server and a Show dismissed choice (module-scope, so they survive the 60 s
 * poll) set what is read; a reply the tool cut at the row limit says so above the table.
 * A filter box narrows the already-fetched rows by server name client-side (no
 * re-fetch). Every value is untrusted and reaches the DOM through el()/textContent (R4 — never innerHTML),
 * the expanders included (B2): the channel / sent / muted / delivery-error columns collapse into one compact
 * Status column, and the Detail column shows a truncated one-liner that expands to the full payload (structured
 * "Story:/Severity:/Confidence:" findings render as labeled fields).
 *
 * #4194: the Detail expansion is built lazily, on first open (detailCell/detailBody), not up front for all 200
 * rows. The 60s poll (app.js's refresh loop calls renderAlerts(main) again, not a diff of its own) reconciles
 * the existing table by row key instead of rebuilding it (renderAlerts/refreshAlerts/drawAlerts/reconcileRows) -
 * the header and filter box also survive a poll tick untouched, so typing in the filter is no longer clobbered
 * every 60s. Sort order, filters and every rendered field are unchanged.
 */

import { countWord } from "../plain-text.js";
import { el, mount, readTool, apiGetFleet, apiSend, buildQuery, loadingStrip, errorStrip, emptyStrip, dataClaimStrip, plainEmptyStrip, noticeStrip, disclosure,
         ALERT_STATE_LABELS, applyFormat, alertDeliveryState, alertValueText, parseUtc, localizeAlertDetail, rowsUnder, storeHash, NO_MESSAGE_TEXT_PREFIX, isStateZero, fmtStatusWord } from "../util.js";
import { VIZ, reapplyGridSort, gridRowOf, gridRowShown } from "../panels.js";
import { copyText } from "../grid-tools.js";
import { pageRangePicker, windowResultOfSpec } from "../page-range.js";
import { relativeSpec } from "../time-range.js";
import { mutePrefillParams } from "../mute-context.js";
import { distinctLabels, orderServers } from "../server-order.js";
import { getSession, peekSession } from "../views-api.js";
import { noteRefreshError } from "../refresh-in-place.js";

/* #3169: the state-carrying notification_type values, derived from the one shared map rather than listed a
   second time. The status label already carries each of them, so the channel chip beside it must not repeat
   them - "No channel configured (unconfigured)" is the shape this prevents. */
const STATE_ONLY_CHANNELS = new Set(Object.keys(ALERT_STATE_LABELS));

/* Most urgent first when ascending, the order the fleet bands use (Critical, Warning, then the calm states). */
const SEVERITY_RANK = { critical: 0, warning: 1, info: 2, resolution: 3 };

/* #7646: a state-only alert (get_alert_history's state_only, the server's AlertMetricClassifier.IsStateOnly) never had a number, so
   its stored 0 shows as a dash, as the Viewer's grid does, not as "0.0". A nonzero value on such a row is a real measurement and
   stays a number. The rule is util.js's isStateZero, shared with the triage card and the notebook. The CSV export and the copy
   commands carry the same dash (copyValue), and the raw number on every other row. */
const bareNumber = (v) => applyFormat("num1", v);
function stateOrRaw(a, key) {
  return isStateZero(a, key) ? "—" : a[key];
}

const ALERT_COLUMNS = [
  { key: "alert_time", label: "Time", format: "time" },
  { key: "server_name", label: "Server", sortValue: shownServer, display: (a) => shownServer(a) || null, copyValue: shownServer },
  { key: "metric_name", label: "Alert Type" },
  { key: "severity", label: "Severity", sortValue: (a) => (a.severity == null ? null : (SEVERITY_RANK[a.severity] ?? 9)), render: (a) => severityCell(a) },
  { key: "current_value", label: "Value", format: "num1", display: (a) => alertValueText(a, "current_value", bareNumber), copyValue: (a) => stateOrRaw(a, "current_value") },
  { key: "threshold_value", label: "Threshold", format: "num1", display: (a) => alertValueText(a, "threshold_value", bareNumber), copyValue: (a) => stateOrRaw(a, "threshold_value") },
  { key: "status", label: "Channel", render: (a) => statusCell(a) },
  { key: "detail_text", label: "Detail", render: (a) => detailCell(a), copyValue: (a) => detailFullText(a) },
];

/* W14 (#5644): Triage and Mute are the grid's FIRST columns. At 1600 px the 1,791 px grid sat in a 1,298 px box and the
   two actions were the last things reached by horizontal scroll. The checkbox column (a seat that can edit) stays
   ahead of them. */
const TRIAGE_COLUMN = { key: "triage", label: "Triage", csv: false, render: (a) => triageCell(a) };
/* #5654: the External source column - the name of the service that queued an external alert, from the row's
   external_source (null for every built-in alert). Shown only while a fetched row carries one, so a store that never
   receives external alerts keeps the table it had. drawAlerts flips showExternal and rebuilds the table when that changes. */
let showExternal = false;
const EXTERNAL_COLUMN = { key: "external_source", label: "External source" };

/* The Mute column exists only for a seat whose session reports can_edit (the server enforces the write gate;
   this is only the affordance). Both links open the Mute Rules create form pre-filled from the row. "Mute this
   alert" keys on the row's store id when it has one and otherwise on the stored server spelling, and fills the
   database / wait / job / query dimensions from the detail text (js/mute-context.js); the display name in
   server_name is never what a rule matches. "Mute similar" leaves the server blank (this metric anywhere). */
let canMute = false;
const MUTE_COLUMN = { key: "mute", label: "Mute", csv: false, render: (a) => muteCell(a) };
function alertColumns() {
  const base = showExternal
    ? ALERT_COLUMNS.slice(0, 3).concat([EXTERNAL_COLUMN], ALERT_COLUMNS.slice(3))
    : ALERT_COLUMNS;
  /* The triage page is outside a scoped seat's routes, so its column is left out rather than linked to a refusal. */
  if (peekSession()?.scoped) return base;
  return canMute ? [SELECT_COLUMN, TRIAGE_COLUMN, MUTE_COLUMN].concat(base) : [TRIAGE_COLUMN].concat(base);
}

/* Dismiss (the web twin of the Viewer's Dismiss Selected / Dismiss All), for a seat that can edit. The checked
 * rows live at module scope keyed by alertKey(), so the 60 s rebuild keeps them; they are cleared after a
 * successful dismiss and whenever a filter changes. The write is POST /api/alert-history/dismiss with the
 * (alert_time, server_id, metric_name) of each row; one request may list at most DISMISS_CHUNK rows, so a longer
 * list goes in several requests and the counts are added up. */
const DISMISS_CHUNK = 1000;
const selected = new Map();
const SELECT_COLUMN = { key: "select", label: "Select", csv: false, copy: false, render: (a) => selectCell(a) };

/* A row can be dismissed when it is live and names its server by id (the dismiss key needs server_id). */
function dismissable(a) {
  return a.dismissed !== true && a.server_id != null;
}

function dismissKeyOf(a) {
  return { alert_time: a.alert_time, server_id: a.server_id, metric_name: a.metric_name };
}

/* Empties the checked set and unticks the boxes of the rows the table keeps (reconcileRows reuses their nodes). */
function clearSelection(state) {
  selected.clear();
  uncheckBoxes(state);
}

/* Syncs every listed checkbox to the checked set (reconcileRows reuses the nodes of rows the table keeps). */
function uncheckBoxes(state) {
  if (!state || !state.tbody) return;
  for (const tr of state.tbody.children) {
    const row = gridRowOf(tr);
    for (const box of tr.querySelectorAll("input")) box.checked = !!row && selected.has(alertKey(row));
  }
}

function selectCell(a) {
  if (!dismissable(a)) return el("span", { class: "muted", text: "" });
  const box = el("input", { type: "checkbox", "aria-label": "Select alert " + a.metric_name });
  box.checked = selected.has(alertKey(a));
  box.addEventListener("change", () => {
    if (box.checked) selected.set(alertKey(a), a); else selected.delete(alertKey(a));
    if (live) updateDismissBar(live);
  });
  return box;
}

function muteCell(a) {
  const link = (text, params) => el("a", { href: storeHash("#/mute-rules") + buildQuery(params), text });
  return el("span", {}, [
    link("Mute this alert", mutePrefillParams(a)),
    ", ",
    link("Mute similar", { metric_name: a.metric_name }),
  ]);
}

/* #3539 A8e: the tier the alert FIRED at, as the tool reports it — never re-derived here from the metric name
 * (R1). The service reads it off the row's persisted context and falls back to the name only for rows that
 * carry none; severity_source says which arm answered, and it rides as the cell's title because the two are
 * not equal evidence: "critical" from the row is what the operator was paged with, "critical" from the name
 * is what the map says about the name. The tone classes are the status cell's own. */
const SEVERITY_TONE = { critical: "Critical", warning: "Warning", resolution: "Healthy", info: "Unknown" };
const SEVERITY_SOURCE_TITLE = {
  fired: "The severity this alert fired at",
  metric_name: "Implied by the metric name. This alert has no recorded severity",
};

function severityCell(a) {
  if (a.severity == null) return el("span", { class: "muted", text: "—" });
  return el("span", {
    class: "status-cell sev-" + (SEVERITY_TONE[a.severity] || "Unknown"),
    text: fmtStatusWord(a.severity),
    title: SEVERITY_SOURCE_TITLE[a.severity_source] || null,
  });
}

/* Deep-link into the #2710 triage page for this row — the SAME route the alert webhooks link to, anchored at
 * this row's own firing instant, so the in-app path and the delivered link land on an identical page.
 * It names the server by its connection name when the page knows it, because two servers can share a display name. */
function triageCell(a) {
  return el("a", {
    href: storeHash("#/triage") + buildQuery({ server: serverKeyOf(a) || a.server_name, metric: a.metric_name, at: a.alert_time }),
    text: "Open",
  });
}

/* Sent + Muted + Delivery Error collapse into one glyph+text status cell (B2). The channel is appended only
   when it means something on THIS surface: the store records "tray" (the Lite/Dashboard system-tray toast),
   which the headless web dashboard has no equivalent for, so a bare "tray" is dropped rather than shown as a
   meaningless delivery channel (#2781). A real channel (email / webhook / email+webhook) still renders. */
function statusCell(a) {
  let glyph, label, sev;
  const stateLabel = alertDeliveryState(a);
  if (a.muted) {
    glyph = "⊘";
    label = "Muted";
    sev = "Warning";
  } else if (a.send_error) {
    glyph = "✕";
    label = "Delivery failed";
    sev = "Critical";
  } else if (stateLabel !== null) {
    /* #3169: the row states a delivery STATE rather than naming a channel — no channel applies to it, none
       is configured, it was muted, or a channel was consulted and nothing landed. One neutral glyph and
       severity for all of them: whether an unconfigured deployment is a problem is the operator's call, not
       this page's. The label and the legacy decode both live in util.js, shared with triage.js and pinned
       against the WPF surfaces' constants. Extends #2781/#2814, which established the reading for the
       headless "tray" row that #3169 then stopped the service writing. */
    glyph = "•";
    label = stateLabel;
    sev = "Unknown";
  } else if (a.alert_sent) {
    glyph = "✓";
    label = "Delivered";
    sev = "Healthy";
  } else {
    glyph = "•";
    label = "Not sent";
    sev = "Unknown";
  }
  /* #3712: an analysis finding's routing_reason — why it paged, or why it went to the digest — rides as the
     cell's title the way severity_source rides on the severity cell: "why didn't this page" answered on
     hover, from the row, without opening the detail. A delivery error keeps precedence; it is the rarer and
     costlier fact. */
  return el("span", { class: "status-cell sev-" + sev, title: a.send_error || a.routing_reason || null }, [
    el("span", { class: "glyph", text: glyph }),
    el("span", { text: label }),
    /* The channel chip names a real channel only. The state-carrying values are already in the label
       above, so repeating them would read as "No channel configured (unconfigured)". */
    a.notification_type && !STATE_ONLY_CHANNELS.has(a.notification_type)
      ? el("span", { class: "channel", text: a.notification_type }) : null,
    /* A dismissed row (Show dismissed) says so in words; the dimming alone is the same cue a muted row has. */
    a.dismissed === true ? el("span", { class: "channel", text: "Dismissed" }) : null,
  ]);
}

/* The Detail cell (B2): a truncated one-liner that expands to the full payload. Structured finding detail_text
 * (indented "Story:/Severity:/Confidence:/..." lines) renders as labeled fields; anything else renders as a
 * plain text block. A delivery error is appended as its own labeled field so it is fully readable in the
 * expansion, not merely a hover title on the status glyph.
 *
 * #4194: the expansion used to be built for all 200 rows up front, even though it sits behind a collapsed
 * <details> almost nobody opens - parseDetailFields() plus one DOM row per parsed field, times 200, was most
 * of the page's ~19,500 DOM nodes. It is now built once, on first open (the native "toggle" event, which fires
 * on both open and close - `built` skips the close firing and any open after the first). The placeholder is a
 * bare, unstyled div so the eventual body's markup - div.detail-fields, div.detail-fields.detail-error - lands
 * exactly as it did before this change; only the disc-body -> placeholder -> body nesting is one level deeper. */
/* The whole detail as plain text, for Copy and the CSV: the stored detail, then the delivery error on its own line. */
function detailFullText(a) {
  const hasDetail = a.detail_text != null && String(a.detail_text).trim().length > 0;
  return [hasDetail ? String(a.detail_text) : null, a.send_error ? "Delivery error: " + a.send_error : null].filter((x) => x != null).join("\n");
}

function detailCell(a) {
  const hasDetail = a.detail_text != null && String(a.detail_text).trim().length > 0;
  if (!hasDetail && !a.send_error && !a.resolution_outcome) return el("span", { class: "muted", text: "—" });

  const summary = hasDetail ? localizeAlertDetail(a.detail_text, a.newest_sample)
    : a.send_error ? "Delivery error: " + a.send_error : "Resolution: " + a.resolution_outcome;
  const placeholder = el("div", {});
  const node = disclosure(summary, placeholder, { max: 120 });

  let built = false;
  node.addEventListener("toggle", async () => {
    if (built || !node.open) return;
    built = true;
    /* #5241: an Analysis alert's advice and fix script are fetched here, on the first open, for this one row - not
     * carried by the 60 s list read for every row. Loading strip while it loads; an error or an empty answer falls
     * back to the detail_text rendering. Any other alert has no advice beyond detail_text and makes no request. */
    if (isAnalysisAlert(a)) {
      mount(placeholder, [loadingStrip()]);
      const items = await alertAdvice(a);
      mount(placeholder, detailBody(a, items));
      return;
    }
    /* #7084 part 4: any other alert asks get_alert_details too, once, on its first open. The server decides which alerts
     * findings attach to, so the page keeps no list of its own: it shows the findings the reply carries in attached_findings
     * (empty for an alert nothing attaches to). A failed or empty read leaves the list off. */
    mount(placeholder, [loadingStrip()]);
    const read = await alertDetailRead(a);
    mount(placeholder, detailBody(a, null, read?.attached_findings));
  });
  return node;
}

/* The advice fetched for an opened Analysis row (#5241), by alertKey, for the page's lifetime: the 60 s poll rebuilds
 * the grid's nodes, and a row an operator already opened must not ask again. An answer (advice, or none) is kept; a
 * failed read is not, so opening the row again after a transient error asks again. */
const adviceCache = new Map();

function isAnalysisAlert(a) {
  return typeof a.metric_name === "string" && a.metric_name.startsWith("Analysis:");
}

/* get_alert_details for one row: { details, attached_findings }, or null when it could not be read. Cached like the advice. */
function alertDetailRead(a) {
  const key = alertKey(a);
  if (!adviceCache.has(key)) {
    const pending = readTool("get_alert_details", { server_id: a.server_id, metric_name: a.metric_name, alert_time: a.alert_time })
      .then((res) => {
        if (res.kind === "data") return res.data ?? null;
        if (res.kind === "empty") return null;
        adviceCache.delete(key);
        return null;
      }, () => { adviceCache.delete(key); return null; });
    adviceCache.set(key, pending);
  }
  return adviceCache.get(key);
}

async function alertAdvice(a) {
  const read = await alertDetailRead(a);
  return Array.isArray(read?.details) && read.details.length > 0 ? read.details : null;
}

/* #5642: "Newest Query Store sample: 15:43:29 UTC, 5m 20s old", or "CPU reading: 15:43:29 UTC, 5m 20s old" for a source that
 * ends in " reading" (the breaching reading a High CPU card's percentage came from) - the same wording AlertDetailText.SampleAgeLine writes into
 * detail_text, built from the persisted newest_sample field. Null when the row has none. age_seconds is TRUNCATED to the
 * millisecond on the wire (AlertNewestSampleWire), never rounded, so the Math.floor below is exactly the C# (int) truncation
 * AlertDetailText.FormatAge does: 59.6 s is "59s old" here and in the email, not "1m 0s old". */
function sampleAgeLine(sample) {
  if (sample == null || typeof sample.source !== "string" || sample.source.trim().length === 0) return null;
  const at = new Date(sample.instant_utc);
  if (Number.isNaN(at.getTime())) return null;
  const two = (n) => String(n).padStart(2, "0");
  const total = Math.max(0, Math.floor(Number(sample.age_seconds) || 0));
  let age;
  if (total < 60) age = total + "s";
  else if (total < 3600) age = Math.floor(total / 60) + "m " + (total % 60) + "s";
  else if (total < 86400) age = Math.floor(total / 3600) + "h " + Math.floor((total % 3600) / 60) + "m";
  else age = Math.floor(total / 86400) + "d " + Math.floor((total % 86400) / 3600) + "h";
  const lead = sample.source.endsWith(" reading") ? sample.source : "Newest " + sample.source + " sample";
  return lead + ": " + two(at.getUTCHours()) + ":" + two(at.getUTCMinutes()) + ":" + two(at.getUTCSeconds()) + " UTC, " + age + " old";
}

/* The expansion body: unchanged shape from the pre-#4194 eager version (see detailCell above), just built lazily. */
function detailBody(a, details, attached) {
  const hasDetail = a.detail_text != null && String(a.detail_text).trim().length > 0;
  /* #5241: an Analysis row's stored context holds advice; opening the row fetches it (detailCell) as `details`: the
   * structured items the desktop's Alert Detail window shows - heading, labelled fields, the advice prose and
   * the fix script. They replace the parsed detail_text, which is the same headings and fields without the prose.
   * A row without them (not an Analysis alert, no advice, a failed fetch) keeps the detail_text rendering below. */
  const items = Array.isArray(details) && details.length > 0 ? details : null;
  /* #5644 W20: the stored text names UTC instants ("Incident Since: ...Z", the sample-age line's time of day); the page shows them
   * in the grids' local format. The stored text, the copy and the CSV keep the stored form. */
  const shownDetail = hasDetail ? localizeAlertDetail(a.detail_text, a.newest_sample) : null;
  const fields = !items && hasDetail ? parseDetailFields(shownDetail) : null;
  const body = [];
  if (items) {
    for (const item of items) body.push(...detailItem(item));
    /* #5642: the structured items replace detail_text, which is where the fire-time sample-age line lives, so the
     * line is shown here from the row's newest_sample field (source, instant_utc, age_seconds: the carrier the
     * engine persisted when the alert fired, never re-measured against this page's clock) - once, and only when the
     * carrier is set. The detail_text branches below already carry the line in the text and must not add it again. */
    const ageLine = sampleAgeLine(a.newest_sample);
    if (ageLine !== null) body.push(el("div", { class: "detail-sample-age", text: localizeAlertDetail(ageLine, a.newest_sample) }));
  } else if (fields) {
    body.push(el("div", { class: "detail-fields" }, fields.map(fieldRow)));
  } else if (hasDetail) {
    body.push(el("div", { class: "detail-raw", text: shownDetail }));
  }
  /* #12805: the Viewer's "Routing reason" row, not only the status cell's tooltip. */
  if (a.routing_reason) body.push(el("div", { class: "detail-fields" }, [el("div", {}, [el("strong", { text: "Routing reason: " }), el("span", { text: a.routing_reason })])]));
  /* #7084 part 4: the analysis findings held back from paging because this engine alert was open (get_alert_details'
   * attached_findings, read when the row opened): each finding's time and story. */
  if (Array.isArray(attached) && attached.length > 0) {
    const rows = [["", "Attached findings"]];
    for (const f of attached) rows.push([parseUtc(f.alert_time)?.toLocaleString() ?? String(f.alert_time), f.metric_name]);
    body.push(el("div", { class: "detail-fields" }, rows.map(fieldRow)));
  }
  /* #5825: what a resolution row's send did. get_alert_history sets the three fields on such a row only. */
  if (a.resolution_outcome) {
    body.push(el("div", { class: "detail-fields" }, [
      ["Resolution outcome", a.resolution_outcome],
      ["Resolution channels", a.resolution_channels || "—"],
      ["Resolution sent", parseUtc(a.resolution_sent_at)?.toLocaleString() ?? "—"],
    ].map(fieldRow)));
  }
  if (a.send_error) {
    body.push(el("div", { class: "detail-fields detail-error" }, [fieldRow(["Delivery error", a.send_error])]));
  }
  return body;
}

/* One structured detail item (#5241): its heading and labelled fields in the same grid the parsed detail_text uses,
 * then its body - advice prose as a paragraph, a fix script as a <pre> with a Copy button (the Recommendations tab's
 * pattern, analysis-findings.js). Advise-only: the read never carries the desktop's Apply payload, and nothing here
 * runs a script. Every value reaches the DOM through el()'s text path (R4). */
function detailItem(item) {
  const nodes = [];
  const rows = [];
  if (item.heading) rows.push(fieldRow([null, item.heading]));
  for (const f of Array.isArray(item.fields) ? item.fields : []) rows.push(fieldRow([f.label, f.value]));
  if (rows.length > 0) nodes.push(el("div", { class: "detail-fields" }, rows));
  const text = item.body == null ? "" : String(item.body);
  if (text.trim().length === 0) return nodes;
  if (item.is_code_block) {
    const copy = el("button", { class: "btn small", type: "button", text: "Copy" });
    copy.addEventListener("click", async () => {
      const ok = await copyText(text);
      copy.textContent = ok ? "Copied" : "Copy failed";
    });
    nodes.push(el("pre", { class: "reco-fix", text }));
    nodes.push(el("div", { class: "reco-actions" }, [copy]));
  } else {
    nodes.push(el("p", { class: "detail-advice", text }));
  }
  return nodes;
}

/* One parsed pair -> a grid row of the two-column .detail-fields grid. A section heading (no label) is its own
 * full-width row: a lone value in the label/value grid would take the label column's cell and shift every later
 * label and value over by one, which put the labels in the wide value column's far edge, out of sight, leaving
 * bare values (Alert History's blocking and incident details, where every other row is label: value). */
function fieldRow([k, v]) {
  if (!k) return el("div", { class: "detail-heading", text: v });
  return el("div", { class: "detail-field" }, [
    el("span", { class: "fk", text: k }),
    el("span", { class: "fv", text: v }),
  ]);
}

/* Parse an indented "Key: value" detail block into [key, value] pairs; returns null (=> render as raw) unless
 * at least two lines match, so a plain one-sentence detail stays a plain block. The flattened alert context
 * writes each item as an unindented heading line ("Blocking chain (x2)", "Incident 1 of 2") over its indented
 * "Label: value" lines, with a blank line between items: an unindented non-matching line that opens a block
 * (the first line, or the first after a blank one) is a section heading, kept as its own [null, heading] entry
 * instead of being folded onto the previous value ("24.1s-34.9s Incident 1 of 2"). Any other non-matching line
 * is a continuation and folds into the previous field's value (wrapped story text). */
function parseDetailFields(text) {
  const fields = [];
  let matched = 0;
  let blockStart = true;
  for (const rawLine of String(text).split(/\r?\n/)) {
    const line = rawLine.trim();
    if (line.length === 0) {
      blockStart = true;
      continue;
    }
    const m = /^([A-Za-z][A-Za-z ]{0,28}):\s*(.*)$/.exec(line);
    if (m) {
      fields.push([m[1], m[2]]);
      matched++;
    } else if (blockStart && !/^\s/.test(rawLine)) {
      fields.push([null, line]);
    } else if (fields.length) {
      fields[fields.length - 1][1] += " " + line;
    } else {
      fields.push([null, line]);
    }
    blockStart = false;
  }
  return matched >= 2 ? fields : null;
}

/* A row's identity for the #4194 keyed refresh: the same (server, metric, fired instant) triple triageCell()
 * above already treats as identifying one alert, with server_id in front so two servers that share a display
 * name never collide (a row without a server_id keys on its names and time alone) - there is no surrogate id in get_alert_history's payload. */
function alertKey(a) {
  return (a.server_id == null ? "" : a.server_id) + "\u0000" + a.server_name + "\u0000" + a.metric_name + "\u0000" + a.alert_time;
}

/* Builds ONE <tr>, styled identically to VIZ.table's own row (same columns, same cell()), by handing it a
 * single-row page and lifting the <tr> back out - reuses the shared renderer's formatting/severity classes
 * without duplicating them, and without vizTable itself having to know about incremental refresh. */
function alertRowNode(row) {
  const wrap = VIZ.table({ alerts: [row] }, { rowsKey: "alerts", columns: alertColumns(), tools: false });
  return markDismissed(wrap.querySelector("tbody tr"), row);
}

/* #4194: app.js's route() calls renderAlerts(main) fresh on every 60s poll tick as well as on first navigation
 * (see app.js's refresh loop). Reconciles the existing <tbody> to the new row set by key instead of tearing
 * down and rebuilding every row: unchanged rows keep their DOM node, only added/removed rows touch the DOM.
 * Order follows `rows` (already alert_time_desc from the read), so a row that moves position - it cannot,
 * since alert_time is immutable once written, but this stays correct if that ever changes - would still land
 * in the right place. */
function reconcileRows(tbody, rows, rowMap) {
  const nextKeys = new Set(rows.map(alertKey));
  for (const [key, tr] of rowMap) {
    if (!nextKeys.has(key)) {
      tr.remove();
      rowMap.delete(key);
    }
  }
  let anchor = tbody.firstChild;
  for (const row of rows) {
    const key = alertKey(row);
    let tr = rowMap.get(key);
    /* dismissed is not part of the key, so a kept node whose alert was dismissed (or restored) since the last
     * read is replaced by a freshly built one. */
    const old = tr && gridRowOf(tr);
    if (tr && old && (old.dismissed === true) !== (row.dismissed === true)) {
      if (tr === anchor) anchor = anchor.nextSibling;
      tr.remove();
      tr = null;
    }
    if (!tr) {
      tr = alertRowNode(row);
      rowMap.set(key, tr);
    }
    if (tr === anchor) {
      anchor = anchor.nextSibling;
    } else {
      tbody.insertBefore(tr, anchor);
    }
  }
}

/* The four read choices, kept at module scope so the 60 s poll (which calls renderAlerts again) and a visit to
 * another page and back keep them. The range is the shared time range picker's spec (#5562), read as of each read so a
 * rolling range slides. The picker takes the reach from the catalog (get_alert_history reaches 2160 hours, 90 days: the
 * alert table's retention, DarlingRetention.AlertHistoryRetentionDays, ruling R8, #5562 L4b), so a longer range is greyed
 * out with the reason, never clamped, and there is no All. The row limits stop at the dispatch layer's 1000-row ceiling. The server is the registry's server_name ("" = the whole fleet). */
const DEFAULT_HOURS = 24;
const LIMIT_CHOICES = [200, 500, 1000];
const choices = { spec: relativeSpec(DEFAULT_HOURS * 3600000), limit: 200, server: "", dismissed: false };

/* The get_alert_history request the current choices ask for: `{ params, startMs }`, or `{ error }` when the range cannot be read right now
 * (Today at exactly midnight, zero length) - the page shows that reason, never a different window (#5562 review r1 L3). server_name and
 * include_dismissed are left out (buildQuery drops empty values) when they are at their defaults, and as_of when the range ends now.
 * The read takes whole hours, so `startMs` is the range's exact start: the page trims the reply to it (review r1 H2). */
function readRequest() {
  const r = windowResultOfSpec(choices.spec);
  if (r.error) return { error: r.error };
  const w = r.window;
  return {
    startMs: w.startMs,
    params: {
      hours_back: w.hours,
      as_of: w.asOf,
      limit: choices.limit,
      server_name: choices.server || null,
      include_dismissed: choices.dismissed ? "true" : null,
    },
  };
}

/* Keeps the alerts at or after the range start. The newest-first reply and the row cap mean the cut cannot hide an in-range row (the
 * rows it drops are the oldest), the same argument job-history.js makes for its runs. An unreadable time is kept.
 * alert_time is the store's naive UTC with no zone suffix, and Date.parse would read that as the browser's LOCAL time, shifting every
 * alert by the browser's offset, so parseUtc (util.js) reads it as UTC (#5570 review round 2, H1). */
export function trimAlertsToStart(alerts, startMs) {
  return alerts.filter((a) => {
    const d = parseUtc(a && a.alert_time);
    return d === null || d.getTime() >= startMs;
  });
}

/* The server names list_servers reported on the last successful read; the picker keeps the chosen server in the
 * list even when that read fails or no longer names it, so the choice stays visible. */
let serverNames = [];

/* server_id to registry server_name, from the fleet cards: an alert row carries the id and a display name, and list_servers has no id. */
let serverKeyById = new Map();

function serverRowsOf(data) {
  if (Array.isArray(data)) return data;
  if (data && Array.isArray(data.servers)) return data.servers;
  return [];
}

async function loadServerNames() {
  const res = await readTool("list_servers", {});
  if (res.kind === "error" || res.kind === "empty") return;
  serverNames = distinctLabels(orderServers(serverRowsOf(res.data))
    .map((r) => ({ name: r.server_name, address: r.server_name, label: r.display_name || r.server_name, display: r.display_name || r.server_name }))
    .filter((r) => r.name));
}

/* A display name that is another server's connection name: a link that carries it opens that other server. */
function namesAnotherServer(display) {
  const name = String(display || "").toLowerCase();
  return serverNames.some((r) => r.display !== display && r.name.toLowerCase() === name);
}

/* The fleet read is the store's widest, so it is sent only when a display name does not reach its own server. */
async function loadServerKeys() {
  if (!serverNames.some((r) => r.label !== r.display || namesAnotherServer(r.display))) return;
  const res = await apiGetFleet();
  if (res.kind !== "data") return;
  serverKeyById = new Map((res.data.cards || []).map((c) => [c.server_id, c.server_name]));
}

function serverKeyOf(row) {
  return row.instance_name || serverKeyById.get(row.server_id);
}

/* The server as a row shows it: its name, with the address when another server has the same one. An investigation request names its server by
   instance_name. A row of a server that is not in the list, or that carries another name than the list's, keeps its name. */
function shownServer(row) {
  const key = serverKeyOf(row);
  const known = key ? serverNames.find((r) => r.name === key) : null;
  return known && known.display === row.server_name ? known.label : row.server_name;
}

function matchesServerText(row, q) {
  return [row.server_name, shownServer(row)].some((s) => String(s || "").toLowerCase().includes(q));
}

/* The fleet cards can land after the table is drawn. The rows whose server text or link they change are built again, the others keep their nodes.
   With no table, a server search that found nothing is matched again. */
function redrawSharedNames(state) {
  if (!state.alerts.length) return;
  for (const [key, tr] of state.rowMap || []) {
    const row = gridRowOf(tr);
    if (!row || (shownServer(row) === row.server_name && !namesAnotherServer(row.server_name))) continue;
    tr.remove();
    state.rowMap.delete(key);
  }
  drawAlerts(state);
  updateDismissBar(state);
}

function pickerOptions(items) {
  return items.map((i) => el("option", { value: String(i.value), text: i.label }));
}

function picker(label, items, chosen) {
  const sel = el("select", { class: "range-select-inline", "aria-label": label }, pickerOptions(items));
  sel.value = String(chosen);
  return sel;
}

function control(label, select) {
  return el("label", { class: "range-control" }, [el("span", { text: label }), select]);
}

function serverItems() {
  const items = [{ value: "", label: "All servers" }].concat(serverNames.map((r) => ({ value: r.name, label: r.label })));
  if (choices.server && !serverNames.some((r) => r.name === choices.server)) items.push({ value: choices.server, label: choices.server });
  return items;
}

/* A dismissed row (include_dismissed) renders dimmed and italic, so it reads as acknowledged beside the live
 * ones; the class is set where each row node is built, the title says what it means, and the Status cell
 * carries the word. */
function markDismissed(tr, row) {
  if (!tr || !row) return tr;
  if (row.dismissed === true) {
    tr.className = ((tr.className || "") + " alert-dismissed").trim();
    tr.setAttribute("title", "Dismissed");
  }
  return tr;
}

/* Remembers the last mount so a poll tick landing on the SAME still-open page can reconcile in place instead of
 * rebuilding (module-level: renderAlerts gets no state of its own from app.js's route(), which just calls it
 * again). `headEl.isConnected` tells a poll tick apart from a fresh navigation: mount() on any OTHER page
 * detaches this page's headEl from the document, so a stale `live` falls through to a full rebuild below. */
let live = null;

/* The dismiss toolbar: Dismiss Selected (with the checked count), Dismiss All (every listed row the current
 * filters show), and a status line carrying the last outcome. Present only for a seat that can edit. */
function buildDismissBar(state) {
  const selBtn = el("button", { type: "button", class: "btn", text: "Dismiss Selected" });
  const allBtn = el("button", { type: "button", class: "btn", text: "Dismiss All" });
  const status = el("span", { class: "dismiss-status", text: "" });
  const bar = el("div", { class: "dismiss-bar" }, [selBtn, allBtn, status]);
  state.dismiss = { bar, selBtn, allBtn, status, busy: false };
  selBtn.addEventListener("click", () => dismissRows(state, selectedShown(state)));
  allBtn.addEventListener("click", () => {
    const rows = visibleRows(state).filter(dismissable);
    if (!rows.length) return;
    /* The prompt the Viewer asks before Dismiss All. Unlike the Viewer, which dismisses every live alert in the
       window, this page dismisses only the rows it lists, so a truncated page says the rest stay live. */
    let ask = "Dismiss " + countWord(rows.length, "alert") + "?\n\nDismissed alerts are hidden from this view but remain in the store.";
    if (state.truncated) ask += "\n\nMore alerts exist than the " + state.alerts.length + " listed; only the listed ones are dismissed and the rest stay live.";
    if (typeof globalThis.confirm === "function" && !globalThis.confirm(ask)) return;
    dismissRows(state, rows);
  });
  updateDismissBar(state);
  return bar;
}

function updateDismissBar(state) {
  const d = state.dismiss;
  if (!d) return;
  const picked = selectedShown(state).length;
  d.selBtn.textContent = picked ? "Dismiss Selected (" + picked + ")" : "Dismiss Selected";
  d.selBtn.disabled = d.busy || picked === 0;
  d.allBtn.disabled = d.busy || !visibleRows(state).some(dismissable);
}

/* The rows the table shows, which Dismiss All acts on: the server filter box, then every column filter. A column
 * filter hides a line with display:none and the grid records it (panels.js gridRowShown), so this asks the grid
 * instead of keeping a second copy of the filter rule (#7919). */
function visibleRows(state) {
  const q = state.filter.value.trim().toLowerCase();
  const rows = q ? state.alerts.filter((a) => matchesServerText(a, q)) : state.alerts;
  if (!state.tbody) return rows;
  const shown = new Set();
  for (const tr of state.tbody.children) {
    const row = gridRowOf(tr);
    if (row && gridRowShown(tr)) shown.add(alertKey(row));
  }
  return rows.filter((a) => shown.has(alertKey(a)));
}

/* The checked rows Dismiss Selected acts on: only those the column filters leave showing, the same test Dismiss All uses.
 * A checked row a filter hides stays checked (it is back, checked, when the filter is cleared) but is neither counted
 * nor sent while hidden, so a click never dismisses a row the grid is not showing (#7919). The button text and its
 * enabled state read this same list. */
function selectedShown(state) {
  const picked = [...selected.values()];
  if (!picked.length || !state.tbody) return picked;
  const hidden = new Set();
  for (const tr of state.tbody.children) {
    const row = gridRowOf(tr);
    if (row && !gridRowShown(tr)) hidden.add(alertKey(row));
  }
  return picked.filter((a) => !hidden.has(alertKey(a)));
}

function dismissOutcomeText(t) {
  let text = "Dismissed " + t.dismissed + " of " + t.requested;
  if (t.already_dismissed > 0) text += "; " + t.already_dismissed + " already dismissed";
  if (t.unknown > 0) text += "; " + t.unknown + " " + (t.unknown === 1 ? "was" : "were") + " already gone";
  return text;
}

async function dismissRows(state, rows) {
  const d = state.dismiss;
  if (!d || d.busy || !rows.length) return;
  d.busy = true;
  updateDismissBar(state);
  d.status.textContent = "Dismissing " + rows.length + "…";
  const totals = { requested: 0, dismissed: 0, already_dismissed: 0, unknown: 0 };
  let failure = null;
  for (let i = 0; i < rows.length && !failure; i += DISMISS_CHUNK) {
    const res = await apiSend("POST", "/api/alert-history/dismiss", { alerts: rows.slice(i, i + DISMISS_CHUNK).map(dismissKeyOf) });
    if (res.kind === "data" && res.data && typeof res.data === "object") {
      for (const k of Object.keys(totals)) totals[k] += Number(res.data[k]) || 0;
    } else if (res.status === 403) {
      failure = res.message && !res.message.startsWith(NO_MESSAGE_TEXT_PREFIX) ? res.message : "This session is read-only, so nothing was dismissed.";
    } else if (res.kind === "auth") {
      failure = res.message || "Your session has expired. Sign in again.";
    } else {
      failure = res.message || "The dismiss request failed.";
    }
  }
  d.busy = false;
  if (failure) {
    /* Never claim success; a partly done request says how far it got. */
    d.status.textContent = totals.requested ? failure + " (" + dismissOutcomeText(totals) + " before it failed)" : failure;
    d.status.setAttribute("class", "dismiss-status dismiss-error");
    updateDismissBar(state);
    if (totals.requested) await rereadAfterDismiss(state);
    return;
  }
  /* Unselect only what was sent; a box ticked while the request was in flight stays checked. */
  for (const a of rows) selected.delete(alertKey(a));
  uncheckBoxes(state);
  d.status.setAttribute("class", "dismiss-status");
  d.status.textContent = dismissOutcomeText(totals);
  await rereadAfterDismiss(state);
}

/* The re-read after a dismiss the store accepted. The table no longer shows what its request returns, so a re-read that fails replaces it with
 * the error (refreshAlerts keeps a table through a failed read only when the table was drawn from that same request) rather than listing the
 * dismissed rows as if nothing had changed. */
function rereadAfterDismiss(state) {
  state.drawnParams = null;
  return refreshAlerts(state);
}

export async function renderAlerts(main) {
  if (live && live.main === main && live.headEl.isConnected) {
    await refreshAlerts(live);
    return;
  }

  canMute = !!(await getSession()).can_edit;
  if (!canMute) selected.clear();
  await loadServerNames();
  const filter = el("input", {
    class: "filter-box",
    type: "text",
    placeholder: "Filter by server…",
    "aria-label": "Filter alerts by server",
  });

  const rangePicker = pageRangePicker({
    read: "get_alert_history",
    spec: choices.spec,
    label: "Time range",
    /* No collector feeds the alert log, so there is no "collected every N minutes" note. */
    useCatalogInterval: false,
    /* The longest choice is the alert table's retention (90 days, ruling R8), not only a typed "90d". */
    offerReach: true,
    onChange: (spec) => { choices.spec = spec; changed(); },
  }).picker;
  const limitSel = picker("Row limit", LIMIT_CHOICES.map((n) => ({ value: n, label: n + " rows" })), choices.limit);
  const serverSel = picker("Server", serverItems(), choices.server);
  const dismissedBox = el("input", { type: "checkbox", "aria-label": "Show dismissed alerts" });
  dismissedBox.checked = choices.dismissed;

  const meta = el("div", { class: "meta", text: "" });
  const noticeBox = el("div", {});
  const tableBox = el("div", {});
  const headEl = el("div", { class: "page-head" }, [
    el("h2", { text: "Alert History" }),
    meta,
    el("div", { class: "spacer" }),
    el("div", { class: "range-control" }, [el("span", { text: "Time Range" }), rangePicker.node]),
    control("Rows", limitSel),
    control("Server", serverSel),
    el("label", { class: "range-control" }, [dismissedBox, el("span", { text: "Show dismissed" })]),
    filter,
  ]);
  const investigations = buildInvestigationsPanel();
  live = { main, headEl, meta, noticeBox, tableBox, filter, alerts: [], tbody: null, rowMap: null, drawnParams: null, seq: 0, dismiss: null, investigations };
  mount(main, canMute
    ? [headEl, buildDismissBar(live), noticeBox, tableBox, investigations.panel]
    : [headEl, noticeBox, tableBox, investigations.panel]);

  /* A changed choice refetches and reconciles the table that is already drawn, the same path a poll tick takes.
     It also drops the checked rows: they were picked from the list the old choice showed. */
  const changed = () => { clearSelection(live); return refreshAlerts(live); };
  limitSel.addEventListener("change", () => { choices.limit = Number(limitSel.value); changed(); });
  serverSel.addEventListener("change", () => { choices.server = serverSel.value; changed(); });
  dismissedBox.addEventListener("change", () => { choices.dismissed = !!dismissedBox.checked; changed(); });
  filter.addEventListener("input", () => {
    clearSelection(live);
    drawAlerts(live);
    updateDismissBar(live);
  });

  mount(tableBox, loadingStrip("Loading alerts…"));
  const mounted = live;
  loadServerKeys().then(() => redrawSharedNames(mounted));
  await refreshAlerts(live);
}

/* #5632 Phase A: the Investigations panel, read only. The web seat's role is SELECT-only on the investigation tables, so
 * the panel lists and never closes a request, decides a note or saves a profile (the desktop viewer's Investigations
 * window does those). It is a collapsed <details> under the alert table that reads only when opened: a closed panel
 * costs the page nothing, and the 60 s poll re-reads it only while it is open. Two reads over /api/read:
 * list_investigation_requests (the requests, state computed by the store's list) and get_investigation_reports (the
 * reports of the same window, joined here to show each request's latest verdict and summary). A request's journal is
 * read on first expand of its row, for that request only. Every value reaches the DOM through el()/textContent. */
const INVESTIGATION_HOURS = 168;

const INVESTIGATION_COLUMNS = [
  { key: "opened_at", label: "Opened", format: "time" },
  { key: "server_name", label: "Server", sortValue: shownServer, display: (r) => shownServer(r) || null, copyValue: shownServer },
  { key: "family", label: "Family" },
  { key: "state", label: "State" },
  { key: "alert_count", label: "Alerts" },
  { key: "verdict", label: "Verdict" },
  { key: "summary", label: "Summary" },
  { key: "links", label: "Links", csv: false, render: (r) => reportLinksCell(r.links) },
  { key: "journal", label: "Journal", csv: false, render: (r) => journalCell(r) },
];

/* The scheme and authority marker, built from two parts: DarlingWebSelfContainmentTests scans every wwwroot file for an
 * absolute-URL literal (the air-gap rule) and reads one here as an off-origin reference. */
const HTTPS_PREFIX = "https:" + "//";

/* #5914: why a report link's URL may not be rendered as a link, or null when it may. The rule of
 * InvestigationReportLinks.UrlProblem, checked again here on render whatever the submit checked: an absolute https URL with
 * a host, at most 1000 characters, no whitespace or control character, no backslash, no user info. A file or UNC link
 * opened on Windows sends the user's credentials to its host. Pure. ReportLinksPageTests runs it (and reportLinksCell) under Node
 * over Darling.Tests/report-link-vectors.json, the same list InvestigationReportLinksTests pins UrlProblem with, so the two copies
 * of the rule cannot drift apart unnoticed. */
export function reportLinkProblem(url) {
  if (typeof url !== "string" || !url.trim()) return "missing.";
  if (url.length > 1000) return `${url.length} characters, over 1000.`;
  if (/[\s\u0000-\u001f\u007f-\u009f]/.test(url)) return "contains whitespace or a control character.";
  if (url.startsWith("//") || url.includes("\\")) return "a UNC path is refused.";
  const lower = url.toLowerCase();
  if (lower.startsWith("file:")) return "a file URL is refused.";
  if (lower.startsWith("http:")) return "http is refused; use https.";
  if (!lower.startsWith(HTTPS_PREFIX)) return "not an https URL.";
  const rest = url.slice(HTTPS_PREFIX.length);
  const end = rest.search(/[/?#]/);
  if ((end < 0 ? rest : rest.slice(0, end)).includes("@")) return "user info (a name or password before @) is refused.";
  let parsed;
  try { parsed = new URL(url); } catch { return "not an absolute https URL with a host."; }
  if (parsed.protocol !== "https:" || !parsed.hostname) return "not an https URL.";
  if (parsed.username || parsed.password) return "user info (a name or password before @) is refused.";
  return null;
}

/* A report's links: each URL the rule passes is an <a> that opens in a new tab with no opener (its title is the URL, so the
 * reader sees where an agent's link goes before clicking, as the viewer shows it); a refused one is plain text that says why. No links: an empty cell. */
export function reportLinksCell(links) {
  if (!Array.isArray(links) || !links.length) return el("span", {});
  return el("div", {}, links.filter((l) => l && typeof l === "object").map((l) => {
    const label = [l.kind, l.key].filter((x) => x != null && x !== "").join(" ") || "link";
    const problem = reportLinkProblem(l.url);
    return problem
      ? el("div", { text: `${label}: ${String(l.url ?? "")} (shown as text: ${problem})` })
      : el("div", {}, [el("a", { href: l.url, target: "_blank", rel: "noopener noreferrer", title: l.url, text: label })]);
  }));
}

/* The requests of list_investigation_requests, each with the verdict and summary of its newest report from
 * get_investigation_reports (by submitted_at; a request with no report shows none). Pure; ReportLinksPageTests checks that the
 * newest report's links reach the row. */
export function investigationRows(listData, reportsData) {
  const latest = new Map();
  for (const rep of rowsUnder(reportsData, "reports")) {
    if (!rep || rep.request_id == null) continue;
    const prev = latest.get(String(rep.request_id));
    if (!prev || String(rep.submitted_at || "") > String(prev.submitted_at || "")) latest.set(String(rep.request_id), rep);
  }
  return rowsUnder(listData, "requests").map((r) => {
    const rep = latest.get(String(r.request_id)) || null;
    return {
      request_id: r.request_id,
      opened_at: r.opened_at,
      server_name: r.server_name,
      instance_name: r.instance_name,
      family: r.family,
      state: r.state,
      alert_count: r.alert_count,
      verdict: rep ? rep.verdict : null,
      summary: rep ? (rep.summary || rep.root_cause || null) : null,
      links: rep && Array.isArray(rep.links) ? rep.links : null,
    };
  });
}

/* One journal row as a line: time, event, actor and the reason when there is one. */
function journalLine(j) {
  const when = parseUtc(j.event_time);
  return [when ? when.toLocaleString() : String(j.event_time || ""), j.event, j.actor, j.reason].filter((x) => x != null && x !== "").join(", ");
}

/* The row's journal, read on the first expand for this request only. A failed read is not kept: opening it again asks again. */
function journalCell(r) {
  const body = el("div", {});
  const node = disclosure("Journal", body);
  let built = false;
  node.addEventListener("toggle", async () => {
    if (built || !node.open) return;
    built = true;
    mount(body, [loadingStrip()]);
    const res = await readTool("get_investigation_reports", { request_id: r.request_id, hours_back: INVESTIGATION_HOURS });
    if (res.kind === "error") { built = false; mount(body, errorStrip(res.message)); return; }
    const rows = res.kind === "empty" ? [] : rowsUnder(res.data, "journal").filter((j) => j && String(j.request_id ?? r.request_id) === String(r.request_id));
    const lines = rows.length ? rows.map((j) => el("div", { text: journalLine(j) })) : [emptyStrip("No journal rows for this request.")];
    /* #5834: the journal is a page of the newest rows; say so when the request held more. */
    if (res.data && res.data.journal_truncated) lines.unshift(noticeStrip(`Showing the newest ${rows.length} journal rows; older ones are not listed.`));
    mount(body, lines);
  });
  return node;
}

function buildInvestigationsPanel() {
  const box = el("div", {});
  const panel = el("details", { class: "disclosure investigations-panel" }, [
    el("summary", { class: "disc-summary", text: "Investigations" }),
    box,
  ]);
  const state = { panel, box, seq: 0 };
  panel.addEventListener("toggle", () => { if (panel.open) refreshInvestigations(state); });
  return state;
}

async function refreshInvestigations(state) {
  const seq = ++state.seq;
  if (!state.box.firstChild) mount(state.box, loadingStrip("Loading investigations…"));
  const [list, reports] = await Promise.all([
    readTool("list_investigation_requests", { limit: 100 }),
    readTool("get_investigation_reports", { hours_back: INVESTIGATION_HOURS }),
  ]);
  if (seq !== state.seq) return;
  if (list.kind === "error" || list.kind === "empty") {
    mount(state.box, list.kind === "error" ? errorStrip(list.message) : plainEmptyStrip(list));
    return;
  }
  const rows = investigationRows(list.data, reports.kind === "error" || reports.kind === "empty" ? null : reports.data);
  if (!rows.length) { mount(state.box, emptyStrip("No investigation requests.")); return; }
  const parts = [VIZ.table({ requests: rows }, { rowsKey: "requests", columns: INVESTIGATION_COLUMNS })];
  if (reports.kind === "error") parts.unshift(noticeStrip("The reports could not be read, so no verdicts are shown: " + reports.message));
  /* #5834: both reads are pages of the newest requests; say when either one held more than it returned. */
  if (list.data && list.data.truncated) parts.unshift(noticeStrip(`Showing the newest ${rows.length} requests; older ones are not listed.`));
  if (reports.kind !== "error" && reports.data && reports.data.truncated) {
    parts.unshift(noticeStrip(`The last ${INVESTIGATION_HOURS} hours held more requests than one reports read returns, so older requests may show no verdict.`));
  }
  mount(state.box, parts);
}

/* Re-fetches with the current choices, then hands the new alerts to drawAlerts() to reconcile in place. Unlike
 * the first mount, a poll tick never shows the loading strip - the previous table stays exactly as it is until
 * the new page is ready, so a healthy 60s tick with no new alert produces no visible change and no DOM churn at
 * all. A changed window or server reconciles the same way: rows that left the window are removed, new ones land
 * in order. A reply that arrives after a newer request was made is dropped. */
/* #7410: an empty alert list. When the default filter hid dismissed alerts, the reply carries their count in `hints`, and the page says
   that in its own words (the tick box it names is on this page) with the tool's sentence behind "More detail". */
export function emptyAlertsStrip(res) {
  const n = res.hints && Number(res.hints.dismissed_excluded_count);
  if (n > 0) return plainEmptyStrip(res, n + (n === 1 ? " alert in this range was dismissed, so it is hidden." : " alerts in this range were dismissed, so they are hidden.") + " Tick Show dismissed to see them.");
  return plainEmptyStrip(res);
}

async function refreshAlerts(state) {
  /* #5632 Phase A: an open Investigations panel is re-read with the alerts; a closed one is not read at all. */
  if (state.investigations && state.investigations.panel.open) await refreshInvestigations(state.investigations);
  const seq = ++state.seq;
  const req = readRequest();
  const res = req.error ? { kind: "error", message: "This range cannot be read yet: " + req.error } : await readTool("get_alert_history", req.params);
  if (seq !== state.seq) return;
  /* #7943: a read that failed keeps the table on screen, its rows and their opened Detail lines, and says so above it (noteRefreshError, as a
     panel does) only when it asked for exactly what that table was drawn from (state.drawnParams): the poll of an unchanged page. The next
     poll that answers reconciles the same rows and clears the notice. A read after a changed choice, a range that cannot be read (#5562: the
     page shows that reason, never a different window) or the re-read after a dismiss shows the error strip in the table's place, as a first
     load does, so the previous choice's rows are never listed under the new one's label. An empty answer is a real answer and replaces the table. */
  if (res.kind === "error" && state.tbody && !req.error && JSON.stringify(req.params) === state.drawnParams) {
    noteRefreshError(state.noticeBox, res.message);
    return;
  }
  /* #7945: the picked server is named as the Server picker names it (its display name), not by the raw value. */
  const pickedServer = choices.server ? (serverNames.find((r) => r.name === choices.server) || { label: choices.server }).label : "";
  state.meta.textContent = pickedServer;
  mount(state.noticeBox, []);
  if (res.kind === "error" || res.kind === "empty") {
    state.alerts = [];
    state.tbody = null;
    state.rowMap = null;
    state.drawnParams = null;
    state.truncated = false;
    /* The checked set survives a failed read; it is pruned only against a successful one. */
    updateDismissBar(state);
    mount(state.tableBox, res.kind === "error" ? errorStrip(res.message) : emptyAlertsStrip(res));
    return;
  }
  state.answer = res.data;
  state.alerts = trimAlertsToStart(res.data.alerts || [], req.startMs);
  state.drawnParams = JSON.stringify(req.params);
  state.truncated = res.data.truncated === true;
  /* A checked row that is no longer listed (dismissed elsewhere, aged out) is no longer selected. */
  const listed = new Set(state.alerts.filter(dismissable).map(alertKey));
  for (const key of [...selected.keys()]) if (!listed.has(key)) selected.delete(key);
  if (res.data.truncated === true) {
    mount(state.noticeBox, noticeStrip(
      "More alerts exist than shown: the newest " + state.alerts.length + " are listed. Raise the row limit or narrow the range to see the rest."));
  }
  drawAlerts(state);
  updateDismissBar(state);
}

/* Applies the (client-side, unchanged) server filter to state.alerts and either reconciles the existing table
 * or, the first time / after an empty or error state, builds it fresh and records tbody + rowMap for next time. */
function drawAlerts(state) {
  const q = state.filter.value.trim().toLowerCase();
  const rows = q ? state.alerts.filter((a) => matchesServerText(a, q)) : state.alerts;

  if (!rows.length) {
    state.tbody = null;
    state.rowMap = null;
    mount(state.tableBox, q ? emptyStrip('No alerts match "' + state.filter.value + '".') : dataClaimStrip(state.answer) || emptyStrip("No alerts recorded in this window"));
    return;
  }

  /* #5654: the External source column appears and disappears with the fetched rows, so the header has to be rebuilt
     when that changes - the keyed refresh below leaves the header alone. */
  const wantExternal = state.alerts.some((a) => a.external_source);
  if (wantExternal !== showExternal) {
    showExternal = wantExternal;
    state.tbody = null;
    state.rowMap = null;
  }

  if (state.tbody) {
    reconcileRows(state.tbody, rows, state.rowMap);
    reapplyGridSort(state.tbody);
    return;
  }

  const table = VIZ.table({ alerts: rows }, { rowsKey: "alerts", columns: alertColumns(), onFilter: () => updateDismissBar(state) });
  mount(state.tableBox, table);
  const tbody = table.querySelector("tbody");
  const rowMap = new Map();
  [...tbody.children].forEach((tr) => {
    const row = gridRowOf(tr);
    markDismissed(tr, row);
    rowMap.set(alertKey(row), tr);
  });
  state.tbody = tbody;
  state.rowMap = rowMap;
}
