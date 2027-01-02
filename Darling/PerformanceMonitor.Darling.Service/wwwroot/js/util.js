/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * Shared leaf utilities for Darling Web (#1562): DOM builders, UTC->local time, value formatters, and the API
 * fetch helper. This module imports only database-filter-reads.js (pure data) and plain-text.js (pure text rules), and neither imports a
 * page module: plain-text.js imports only the tool names module the service serves beside it (so it is
 * still the base of the module DAG: app/panels/charts/pages all import it, so there is no import cycle). Two rules are
 * enforced HERE so every caller inherits them:
 *   R4 (XSS): the el() builder assigns untrusted text ONLY through textContent / text nodes; it throws if a
 *     caller ever tries to pass raw HTML, so no data path can reach innerHTML.
 *   R5 (time): every timestamp from the API is naive UTC ISO-8601 (no zone suffix) — parseUtc() appends 'Z'
 *     so the browser reads it as UTC, then formatting localizes it to the viewer's zone.
 */

import { FILTERED, readScope } from "./database-filter-reads.js";
import { plainText, shortEmptyLine, longEmptyLine, rangeCut } from "./plain-text.js";
import { MEAN_ONLY_READS, TREND_POINT_READS, withPlotPoints } from "./trend-points.js";

/* ─────────────────────────── DOM builders (textContent-only) ─────────────────────────── */

/**
 * Build an element. `props` supports: class, text (safe textContent), onClick, dataset (object), and any
 * other key set as an attribute. `children` may be nodes, strings (-> text nodes), arrays, or null/false
 * (skipped). There is deliberately NO html/innerHTML affordance — untrusted data can only ever become text.
 */
export function el(tag, props = {}, children = []) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props || {})) {
    if (v == null) continue;
    if (k === "class") node.className = v;
    else if (k === "text") node.textContent = v; // safe: text, never markup
    else if (k === "html") throw new Error("el(): the 'html' prop is banned — render data as text (R4/XSS).");
    else if (k === "onClick") node.addEventListener("click", v);
    else if (k === "onActivate") makeActivatable(node, v);
    else if (k === "dataset") Object.assign(node.dataset, v);
    else node.setAttribute(k, v);
  }
  appendChildren(node, children);
  return node;
}

/**
 * Gives `select` a tooltip with the full text of its picked option, which a closed box can cut, and keeps it current on a
 * change. Call it after the first value is set. Returns the select.
 */
export function titleFromPick(select) {
  const sync = () => {
    const picked = Array.from(select.children).find((o) => o.getAttribute("value") === String(select.value));
    select.setAttribute("title", picked ? picked.textContent : "");
  };
  select.addEventListener("change", sync);
  sync();
  return select;
}

/**
 * Make a non-button element behave like a button for keyboard users: role=button, focusable, and Enter/Space
 * activate it exactly like a click. Used by the clickable-div affordances (fleet cards, band rows, sidebar
 * servers) so they get a keyboard path + a :focus-visible ring without becoming real <button>s (a11y).
 */
export function makeActivatable(node, handler) {
  node.setAttribute("role", "button");
  node.setAttribute("tabindex", "0");
  node.addEventListener("click", handler);
  node.addEventListener("keydown", (e) => {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      handler(e);
    }
  });
}

/** True while the reader has text selected that starts inside `node`. */
export function selectionInside(node) {
  const sel = typeof window !== "undefined" && window.getSelection ? window.getSelection() : null;
  return !!sel && !sel.isCollapsed && String(sel).length > 0 && !!sel.anchorNode && node.contains(sel.anchorNode);
}

const CONTROL_TAGS = /^(a|button|input|select|summary|textarea)$/i;
const holdsControl = (node) =>
  Array.from(node.children).some((c) => CONTROL_TAGS.test(c.tagName || "") || c.getAttribute("role") === "button" || holdsControl(c));

const rowPicks = new WeakMap(); // table row -> its pick button

/** The pick button makeRowPickable gave this row, or undefined. */
export const rowPickButton = (tr) => rowPicks.get(tr);

/**
 * Makes a grid row pickable: a click anywhere on it, or Enter/Space on the one real button it gets, calls `handler`. The row stays a
 * plain table row, because a role on it hides its cells from a screen reader and must not hold buttons (#14323).
 * `cols` are the grid's columns, in cell order. Set the row's title first: it names the button when no cell can.
 */
export function makeRowPickable(tr, handler, cols = []) {
  const cells = Array.from(tr.children);
  const always = cells.filter((td, i) => !cols[i]?.group && !cols[i]?.exportOnly);
  const usable = always.filter((td) => /[\p{L}\p{N}]/u.test(td.textContent) && !holdsControl(td));
  const names = (td) => { const c = cols[cells.indexOf(td)]; return c?.name === true || c?.pin === true; };
  const named = usable.find(names) || usable[0];
  const td = named || always[0] || cells[0];
  if (td) {
    const button = el("button", { type: "button", class: named ? "row-pick" : "row-pick row-pick-alone" });
    /* The cell's content is no longer its only child, so its whole text is kept under the cell. */
    const whole = wholeOf(td);
    if (whole) wholeTexts.set(td, whole);
    if (!named) {
      /* The stylesheet draws the word "Show", so Copy and the filter do not read it as the cell's text. */
      button.setAttribute("aria-label", tr.getAttribute("title") || "Show");
      td.insertBefore(button, td.firstChild);
    } else {
      if (!td.children.length) {
        button.textContent = td.textContent;
        td.textContent = "";
      }
      while (td.firstChild) {
        const child = td.firstChild;
        td.removeChild(child);
        button.appendChild(child);
      }
      td.appendChild(button);
    }
    rowPicks.set(tr, button);
  }
  tr.style.cursor = "pointer";
  /* The button has no handler: its click bubbles to here, so a key press picks once. */
  tr.addEventListener("click", (e) => {
    const control = e && e.target && e.target.closest ? e.target.closest('button, a, summary, [role="button"]') : null;
    if (control && control !== rowPicks.get(tr)) return;
    /* A click that ends a text selection is the reader copying. A key press on the button has detail 0. */
    if (e && e.detail !== 0 && selectionInside(tr)) return;
    handler(e);
  });
}

/**
 * Makes `wrap` a named keyboard stop while its content is wider or taller than the box, so the arrow keys can scroll it.
 * A box that shows everything stays out of the tab order. Returns the box.
 */
export function namedWhenScrolling(wrap, name) {
  if (typeof ResizeObserver !== "function") return wrap;
  const observer = new ResizeObserver(() => {
    const scrolls = wrap.scrollWidth > wrap.clientWidth || wrap.scrollHeight > wrap.clientHeight;
    for (const [key, value] of [["tabindex", "0"], ["role", "region"], ["aria-label", name]]) {
      if (scrolls) wrap.setAttribute(key, value);
      else wrap.removeAttribute(key);
    }
  });
  observer.observe(wrap);
  observer.observe(wrap.firstChild);
  return wrap;
}

function appendChildren(node, children) {
  if (children == null || children === false) return;
  if (Array.isArray(children)) {
    for (const c of children) appendChildren(node, c);
    return;
  }
  if (children instanceof Node) {
    node.appendChild(children);
    return;
  }
  node.appendChild(document.createTextNode(String(children))); // safe: text node
}

/**
 * One coloured tag pill (#2020, #5987): the stored #RRGGBB when it is well formed, else the neutral pill. The hex is format-checked
 * before it reaches the style attribute. Server tags on the fleet cards and query tags on the query grids both draw through this one helper.
 */
export function tagPill(name, colour) {
  const safe = /^#[0-9a-fA-F]{6}$/.test(colour || "") ? colour : null;
  return el("span", { class: "tag-pill", text: name, title: name, style: safe ? "background:" + safe : null });
}

/** Remove all children from a node. */
export function clear(node) {
  while (node.firstChild) node.removeChild(node.firstChild);
  return node;
}

/** Replace a container's contents with `content` (a node or array of nodes). */
export function mount(container, content) {
  clear(container);
  appendChildren(container, content);
  return container;
}

/** Brings the message of a refused save into view, and scrolls nothing when it is already there (#13014). The keyboard focus stays where it is. */
export function showRefusal(node) {
  if (!node || typeof node.scrollIntoView !== "function") return;
  /* The margin keeps it clear of the narrow layout's fixed top bar and of the status bar at the bottom. */
  if (node.style) node.style.scrollMargin = "56px 0 48px";
  node.scrollIntoView({ block: "nearest", inline: "nearest" });
}

/** Text on one line: every run of whitespace is one space, none at the ends. */
export function flatText(s) {
  return String(s == null ? "" : s).replace(/\s+/g, " ").trim();
}

/** Collapse whitespace/newlines to single spaces and truncate to `max` chars with an ellipsis. */
export function truncate(s, max = 120) {
  const flat = flatText(s);
  return flat.length > max ? flat.slice(0, max - 1) + "…" : flat;
}

const wholeTexts = new WeakMap(); // disclosure node, or the cell of a row's pick button -> { text, flat }, for one drawn with `opts.whole`
const wholeOf = (td) => wholeTexts.get(td) || (td.firstChild && !td.firstChild.nextSibling ? wholeTexts.get(td.firstChild) : undefined);

const noteCells = new WeakSet(); // cells that show a note in place of a value the row does not have

/** A grid cell whose words are a note, not a value: Copy and the column filter read it as empty. */
export function noteCell(text) {
  const td = el("td", { class: "muted", text });
  noteCells.add(td);
  return td;
}

/** What a query's preview cell says when the store holds no text for it. */
export const textNotStored = (row) => "Text not stored" + (row.query_hash ? " (" + row.query_hash + ")" : "");

/** The text of a grid cell, for Copy: a disclosure's whole text once (#13252), nothing for a note, else the text shown. */
export function cellText(td) {
  if (noteCells.has(td)) return "";
  const whole = wholeOf(td);
  return whole ? whole.text : td.textContent;
}

/** The text of a grid cell, for the column filter: `whole` is true for a disclosure's whole text, which is given on one line, as its
 *  summary shows it. The line is made on the first read and kept, because the filter reads every row on each key press. */
export function cellFilterText(td) {
  if (noteCells.has(td)) return { text: "", whole: false };
  const whole = wholeOf(td);
  if (!whole) return { text: td.textContent, whole: false };
  if (whole.flat === null) whole.flat = flatText(whole.text);
  return { text: whole.flat, whole: true };
}

/**
 * A native <details> disclosure: a one-line truncated `summaryText` that expands to reveal `detail`. Built on
 * the platform <details>/<summary> so it is keyboard-accessible with no JS handlers; every piece of text goes
 * through el()/textContent (R4 — never innerHTML). `detail` may be a node, an array of nodes, or a string.
 * `opts.cell` marks the disclosure as a grid cell's detail (#6154, #7482).
 * `opts.whole` is the cell's text when the summary only repeats the start of the detail: a grid's Copy and filter read it
 * once from there (cellText), not the summary and the detail joined (#13252).
 */
export function disclosure(summaryText, detail, opts = {}) {
  const summary = el("summary", { class: "disc-summary", title: opts.title || null }, [
    truncate(summaryText, opts.max || 120),
  ]);
  const body = el("div", { class: "disc-body" }, detail);
  const box = el("details", { class: opts.cell ? "disclosure cell-detail" : "disclosure" }, [summary, body]);
  if (opts.whole != null) wholeTexts.set(box, { text: String(opts.whole), flat: null });
  /* #7482: a grid cell's detail opens in place. In a right-hand column of a grid that scrolls sideways the opened text
     started at the cell and ran past the grid's edge, so it sat out of sight until the reader scrolled. Opening it
     scrolls the grid just far enough to show the text, and does nothing when it is already in view. */
  if (opts.cell && typeof box.addEventListener === "function") {
    box.addEventListener("toggle", () => {
      if (box.open && typeof body.scrollIntoView === "function") body.scrollIntoView({ block: "nearest", inline: "nearest" });
    });
  }
  return box;
}

/* Text longer than this many characters (or holding a line break) gets the expand toggle; shorter text fits a cell as is. */
const CLAMP_MIN_CHARS = 60;

/**
 * A long text cell shown on ONE line (#5644 W11): the full text stays in the node (so a selection, the tooltip and a
 * screen reader read all of it) and the stylesheet clips it with an ellipsis (`.clamp-text`); a click, or Enter/Space,
 * opens the rest in place (`.open`) and closes it again. Long collector notes, errors and job messages made rows
 * hundreds of pixels tall. Copy and CSV export read the row data, not this node, so they still give the full text.
 * `minChars` is the length a value opens from, for a column narrower than the usual cap (#13184).
 * `expandable: false` is for a cell whose row already opens the whole text elsewhere (the Job History detail pane).
 * The toggle stops its event so a clickable row (Collectors) is not also activated.
 */
export function clampText(text, opts = {}) {
  const full = String(text == null ? "" : text);
  /* #7533 review: a file path is told apart by its END (the file name), so a path cell cuts the start: the span runs right to left, which
     puts the ellipsis at the left, and its text sits in a <bdi> so the drive letter, the backslashes and the colon keep their own order
     instead of jumping to the other end. The title and the text node still hold the whole path. */
  const node = opts.path
    ? el("span", { class: "clamp-text path-text", dir: "rtl", title: full || null }, [el("bdi", { text: full })])
    : el("span", { class: "clamp-text", title: full || null, text: full });
  const long = full.length > (opts.minChars ?? CLAMP_MIN_CHARS) || /[\r\n]/.test(full);
  if (opts.expandable === false || !long) return node;
  return makeClampToggle(node);
}

/**
 * Make `node` open and close in place on a click, or Enter/Space (`.open` and aria-expanded): the one toggle every clamped text
 * shares (clampText's one-line cell, a tile's three-line detail). The click that ends a text selection is the reader copying,
 * not opening, and the toggle stops its event so a clickable row or card around it is not also activated.
 */
export function makeClampToggle(node, onToggle) {
  node.setAttribute("role", "button");
  node.setAttribute("tabindex", "0");
  node.setAttribute("aria-expanded", "false");
  const toggle = (e) => {
    /* A click that ends a text selection inside the cell is the reader copying, not opening it. */
    if (e && e.type === "click" && typeof window !== "undefined" && window.getSelection) {
      const sel = window.getSelection();
      if (sel && !sel.isCollapsed && String(sel).length > 0 && sel.anchorNode && node.contains(sel.anchorNode)) return;
    }
    if (e && e.stopPropagation) e.stopPropagation();
    const open = node.getAttribute("aria-expanded") !== "true";
    node.setAttribute("aria-expanded", open ? "true" : "false");
    node.classList.toggle("open", open);
    if (typeof onToggle === "function") onToggle(open);
  };
  node.addEventListener("click", toggle);
  node.addEventListener("keydown", (e) => {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      toggle(e);
    }
  });
  return node;
}

/* A server page tile's detail longer than this many characters is clamped to about three lines (#7395). A tile is at least 13rem
   wide and a line holds about 36 characters there, so three lines show about 100: a shorter detail shows in full. */
const TILE_DETAIL_CLAMP_CHARS = 100;

/**
 * #7395: the server page's metric tiles let a detail wrap, so a long one (the Protection tile names every overdue backup and
 * CHECKDB, and grows with the number of databases) pushed every tab down. A detail past TILE_DETAIL_CLAMP_CHARS stops at about
 * three lines (`.clamp-lines`) and opens on demand like clampText; its title keeps the full text. A shorter detail is left as it
 * is, and so is every tile the caller does not pass through here (the fleet cards keep their one-line ellipsis). Returns `root`.
 */
export function clampTileDetails(root, minChars = TILE_DETAIL_CLAMP_CHARS, openLabels) {
  const hasClass = (n, name) => typeof n.className === "string" && (" " + n.className + " ").includes(" " + name + " ");
  const remember = openLabels instanceof Set ? openLabels : null;
  const stillOpen = [];
  const walk = (n, label) => {
    if (!n || typeof n !== "object") return;
    if (hasClass(n, "detail") && String(n.textContent || "").length > minChars) {
      n.className += " clamp-lines";
      /* #7395: a tile the reader opened stays open when the head is drawn again. The tile is told apart by its label, since its
         text changes between polls. A detail that is now short enough not to clamp is not here, so there is nothing to reopen. */
      const open = remember !== null && label !== null && remember.has(label);
      makeClampToggle(n, remember === null || label === null ? undefined : (isOpen) => (isOpen ? remember.add(label) : remember.delete(label)));
      if (open) {
        n.setAttribute("aria-expanded", "true");
        n.classList.add("open");
        stillOpen.push(label);
      }
      return;
    }
    const here = hasClass(n, "metric-chip") ? tileLabel(n) : label;
    Array.from(n.children || []).forEach((c) => walk(c, here));
  };
  walk(root, null);
  /* What is remembered is what is open on screen now: a label whose tile went short or went away is forgotten. */
  if (remember !== null) {
    remember.clear();
    stillOpen.forEach((l) => remember.add(l));
  }
  return root;
}

/** A metric tile's label (its first line, without the severity badge beside it), or null when the tile has none. */
function tileLabel(chip) {
  const first = Array.from(chip.children || [])[0];
  if (!first) return null;
  const named = Array.from(first.children || [])[0];
  const text = String((named || first).textContent || "").trim();
  return text === "" ? null : text;
}

/*
 * #3031: a stable id for one of a rollup tile's text rows, so the tile's NUMBER can point at it.
 *
 * Derived from the label rather than from a render counter so the relationship stays inspectable: whoever
 * reads the DOM — an operator, a review, a check — can tell which figure "rollup-deadlocks-recent-sub"
 * belongs to without counting siblings. `used` de-duplicates within one render, because two tiles sharing a
 * label would emit a duplicate id and aria-describedby resolves a duplicate to the FIRST match: a silent
 * mis-association rather than a visible break.
 *
 * Shared rather than per-page (#3045): both the fleet and the AG rollup wire their numbers with it. The
 * de-duplication rule above is subtle enough that a second copy of it is a copy written without the `used`
 * set — correct on a page whose labels all differ, silently wrong the day a tile repeats one. `part` names
 * the row ("lbl", "sub"); a page with only labels passes only "lbl" and needs nothing else from this.
 */
export function rollupTextId(lbl, part, used) {
  const slug = String(lbl == null ? "" : lbl).toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "");
  const base = "rollup-" + (slug || "tile") + "-" + part;
  let id = base;
  for (let n = 2; used.has(id); n++) id = base + "-" + n;
  used.add(id);
  return id;
}

/* ─────────────────────────── state strips ─────────────────────────── */

export function errorStrip(message) {
  readErrors++;
  return el("div", { class: "strip error", role: "alert" }, [message]);
}
export function emptyStrip(message) {
  return el("div", { class: "strip empty" }, [localizeIsoText(plainText(message))]);
}
/**
 * #7410: an empty reply as the page shows it. When the reply names a setup step in its structured `hints` (shortEmptyLine) the strip
 * says one plain sentence and the tool's full text sits behind a click ("More detail", the native disclosure above). A reply with no
 * such field shows a short message whole and a long one as one sentence (longEmptyLine, #12805). `line` (optional) is the sentence to use in place of the one built from `hints`.
 */
export function plainEmptyStrip(res, line) {
  const short = line === undefined ? shortEmptyLine(res) || longEmptyLine(res) : line;
  if (!short) return emptyStrip(res.message);
  const nodes = [localizeIsoText(short)];
  if (typeof res.message === "string" && res.message && localizeIsoText(res.message) !== nodes[0]) {
    nodes.push(disclosure("More detail", localizeIsoText(res.message), { title: "What the read said, in full" }));
  }
  return el("div", { class: "strip empty plain-empty" }, nodes);
}
/** #12805: a reply's own message as a strip, a long one shortened as plainEmptyStrip does. `fallback` is the page's sentence for a reply with none. */
export function replyStrip(res, fallback) {
  return res && res.message ? plainEmptyStrip(res) : emptyStrip(fallback);
}

/**
 * #12948: the text a panel shows in place of its own "nothing happened" sentence, or null when the reply supports that sentence.
 * `res` is a readTool() result. In order: the message of a reply whose status is not a true negative, the `finding` of an empty reply
 * with no message that does not say its range was held, and the server's window sentence when the range was not watched to its end. `desc.floorKey` names the arm to read.
 */
export function claimBlockedBy(res, desc) {
  const body = res && res.data && typeof res.data === "object" ? res.data : {};
  const said = (value) => (typeof value === "string" && value.trim() ? value : null);
  const status = said(res && res.status) || said(body.status);
  const message = said(res && res.message) || said(body.message);
  /* "ok" is data, whatever else the reply carries (#12912). */
  if (message && status && status !== "empty" && status !== "ok") return message;
  const hints = (res && res.hints) || body.hints;
  /* One read can answer for two collectors. `desc.windowKey` names this panel's own window (`{ state, note }`), which alone decides. */
  const own = desc && desc.windowKey ? getPath(body, desc.windowKey) || getPath(hints, desc.windowKey) : null;
  if (own && said(own.state)) return own.state === "all_clear" ? null : said(own.note) || UNWATCHED_TEXT;
  const key = desc && desc.floorKey;
  const sources = [key ? getPath(body, key) : body, key ? getPath(hints, key) : null, hints];
  const cut = sources.find(rangeCut);
  const finding = status === "empty" && !message ? said(body.finding) : null;
  if (cut) {
    /* A finding that already carries the window sentence says more than the sentence alone. One without it can be the read's own all-clear. */
    const sent = said(cut.truncation_note);
    return finding && sent && finding.includes(sent) ? finding : windowNoteText(cut) || UNWATCHED_TEXT;
  }
  /* A range watched to its end keeps the panel's own sentence. A finding from a reply that does not say so is shown. */
  const held = sources.some((s) => s && typeof s === "object" && (s.window_state === "all_clear" || s.window_truncated === false));
  return held ? null : finding;
}

/* For a reply that says its range was not watched and sends no sentence with it (the store could not be asked). */
const UNWATCHED_TEXT = "It is not known whether this whole range was watched.";
const DATA_START_LEAD = "Data starts ";
const CLAIM_LINE_MAX = 110;

/**
 * #12948: the strip for claimBlockedBy()'s text. A long text shows its first sentence, or that sentence up to ", so", and the whole
 * text is behind "More detail". The `watch-claim` class tells renderPanel the window note is already on screen. #13292: a text that says only
 * where the data starts leaves the panel's answer out, so it is said first, and `message` (the read's own) is what "More detail" opens.
 */
export function claimStrip(text, message) {
  const startOnly = text.startsWith(DATA_START_LEAD);
  const { short, full } = claimLine(answerFirst(text));
  const strip = plainEmptyStrip({ message: (startOnly && message) || full }, short);
  strip.className += " watch-claim";
  return strip;
}

/** claimBlockedBy()'s text for a panel that found nothing: a text that says only where the data starts gets the answer in front of it. */
export function answerFirst(text) {
  return text.startsWith(DATA_START_LEAD) ? "Nothing was found. " + text : text;
}

/** #12948: claimBlockedBy()'s text as one line of a panel (`short`) and in whole (`full`), its times in the page's clock. */
export function claimLine(text) {
  const full = startOfSentence(localizeIsoText(plainText(text)));
  const first = (/^.+?[.!?](?=\s|$)/s.exec(full) || [full])[0];
  const lead = first.includes(", so ") ? first.slice(0, first.indexOf(", so ")) + "." : first;
  return { short: [full, first, lead].find((s) => s.length <= CLAIM_LINE_MAX) || full, full };
}

/** #12948: claimStrip() for a reply's data body that a panel found nothing in, or null when the panel's own sentence is true. */
export function dataClaimStrip(data, desc) {
  const text = claimBlockedBy({ kind: "data", data }, desc);
  return text ? claimStrip(text) : null;
}
/** #6445: the note a page that lists only shows. The advice depends on the store: a managed store refuses postgres.webConnectionString,
    so it says only that this dashboard lists and the Viewer app makes the change; a store you brought yourself also says the web's login
    should be the web role provision-roles.sql creates, never an admin or owner login (#9894). `lists` finishes "so ..." and `toChange`
    starts the sentence that names the Viewer. The service's own 403 sentences come from DarlingWebStoreWrites and say the same. #6600: `adminWritesOff` (the session's admin_writes_off) is true on a managed
    store whose web.allowAdminWrites is off, and then the note also names that switch, in the 403's words. */
export function listOnlyNote(managedStore, lists, toChange, adminWritesOff) {
  return managedStore === true
    ? (adminWritesOff === true
      ? "Changes from this page are turned off, so " + lists + ". " + toChange + ", use the Viewer app." +
        " To let a signed-in admin make it here, set web.allowAdminWrites to true in darling.json and restart the service."
      /* #7402: with the switch on (or not known) nothing was turned off: the refusal is about the store login's privilege, so no switch is claimed. */
      : "This dashboard's store login has no write access, so " + lists + ". " + toChange + ", use the Viewer app.")
    : "This dashboard's store login cannot make changes, so " + lists + ". " + toChange +
      ", use the Viewer app. postgres.webConnectionString should name the web role provision-roles.sql creates, not an admin or owner login.";
}

/** #7558: the sentence Admin says once, under its heading, when the managed store's web.allowAdminWrites switch is off; each tab's own
    list-only note then says only what it lists. #7950: it names the changes the switch turns off, and says that adding and editing servers
    are not among them: those follow the edit seat through the web login's own grants, so the Servers tab still saves with the switch off. */
export const ADMIN_WRITES_OFF_NOTE =
  "Changes from the web to alert settings, notification routes, environment profiles, threshold overrides, people, report feedback, " +
  "practice requests, pending notes, server actions and agent changes are turned off. Adding and editing servers follow the edit seat and " +
  "still work. To let a signed-in admin make the other changes here, set web.allowAdminWrites to true in darling.json and restart the service.";

/** #7558: listOnlyNote for an Admin tab. With the switch off the heading already said so (ADMIN_WRITES_OFF_NOTE), so the tab keeps only what
    it lists and where to change it. Any other cause is a fact about this store login and stays in the tab's own words. */
export function adminListOnlyNote(managedStore, lists, toChange, adminWritesOff) {
  if (managedStore === true && adminWritesOff === true) {
    const first = typeof lists === "string" && lists ? lists.charAt(0).toUpperCase() + lists.slice(1) : lists;
    return first + ". " + toChange + ", use the Viewer app.";
  }
  return listOnlyNote(managedStore, lists, toChange, adminWritesOff);
}

/** The browser's IANA zone ("America/New_York"), or "" when the browser does not say. (time-range.js's browserZone answers "UTC" instead.) */
export function browserZoneOrBlank() {
  try {
    return Intl.DateTimeFormat().resolvedOptions().timeZone || "";
  } catch {
    return "";
  }
}

/** #7416: the service writes its window notices for an MCP client in lowercase ("partial window: ..."). A notice drawn on a page starts a
    sentence, so the opening word is capitalised here, the one place every notice strip passes through. */
function startOfSentence(text) {
  return typeof text === "string" ? text.replace(/^partial window:/, "Partial window:") : text;
}

/**
 * #7402: what a line chart says when the read returned points and not one of them holds a number to draw. A message the read itself
 * carries (its `message`) is used as the tool wrote it for a person. Without one, a read that counted points whose rate could not be
 * known (`unrated_points`, as a server just after a restart answers) says so in plain words. The read's `unrated_note` is written for a
 * tool client and is not shown.
 */
export function noValuesText(data) {
  const message = data && typeof data.message === "string" ? plainText(data.message).trim() : "";
  if (message) return message;
  if (data && Number(data.unrated_points) > 0) return "No rate can be worked out yet for this period, so there is nothing to draw.";
  return "No point in this period holds a value, so there is nothing to draw.";
}

/* #12805: long sentences a notice says short, by how each begins and ends. The whole note stays behind "More detail". */
const RESTART_HEAD = "PostgreSQL restarted in this window, so Requested";
const RESTART_SHORT = "PostgreSQL restarted in this window, so checkpoint details are blank.";
const SHORT_NOTES = [
  ["The window reaches further back than ", "so the older part of it was not read.", "Older data in this range was not read."],
  [RESTART_HEAD, "across a restart.", RESTART_SHORT],
  [RESTART_HEAD, "the same counters.", RESTART_SHORT],
];

function shortNote(text) {
  if (typeof text !== "string") return text;
  for (const [head, tail, short] of SHORT_NOTES) {
    const from = text.indexOf(head);
    const to = from < 0 ? -1 : text.indexOf(tail, from);
    if (to >= 0) return text.slice(0, from) + short + text.slice(to + tail.length);
  }
  return text;
}

/** A non-fatal caveat about otherwise-good data (e.g. the #1665 partial-window notice). The sentence may be one the service
    wrote for an MCP caller (a width note, a truncation note), so it passes through plainText like every message (#5644 W8). */
export function noticeStrip(message) {
  const text = startOfSentence(localizeIsoText(plainText(message)));
  const short = shortNote(text);
  if (short !== text) return noticeStripWithDetail(short, message);
  /* A late data start is a routine fact, so it is the quiet caption. */
  return el("div", { class: "strip notice", role: "status", ...(text.startsWith(DATA_START_LEAD) ? { "data-quiet": "1" } : {}) }, [text]);
}

/**
 * #7410: a yellow note with a long tool text behind it. `short` is the one plain sentence the strip shows. The tool's whole note sits
 * behind "More detail" (the same disclosure plainEmptyStrip uses), so nothing is lost.
 */
export function noticeStripWithDetail(short, full, quiet) {
  if (typeof full !== "string" || !full.trim() || plainText(full) === short) return quiet === true ? captionStrip(short) : noticeStrip(short);
  return el("div", { class: (quiet === true ? "strip source" : "strip notice") + " plain-note", role: "status" }, [
    localizeIsoText(short),
    disclosure("More detail", localizeIsoText(plainText(full)), { title: "What the read said, in full" }),
  ]);
}

/**
 * #7410: the strip a read's `note` draws above a grid that has rows. A panel that names `noteShort` shows that plain sentence and keeps
 * the tool's note one click away. Any other note is drawn as it always was: a caveat about the data (a cut window, a floor) is not
 * shortened by a rule, only by a sentence somebody wrote for that panel.
 */
export function noteStrip(desc, note, data) {
  /* `noteShort` is a sentence, or a function of the read's data for a note that has two cases (Statement Evictions: unknown, or a pass count). */
  const short = desc && typeof desc.noteShort === "function" ? desc.noteShort(data) : desc && desc.noteShort;
  /* #7558: a panel whose note only explains the table (what a column counts, why a column is blank) names `noteQuiet`, and its note is the
     quiet caption. Yellow stays for a note that warns about the data. #13186: `noteQuiet: "short"` is quiet only under its short sentence.
     #13270: a function of the read's data answers for itself. */
  const quiet = !!desc && (desc.noteQuiet === true || (typeof desc.noteQuiet === "function" && desc.noteQuiet(data)) || (desc.noteQuiet === "short" && !!short));
  if (typeof short === "string" && short) return noticeStripWithDetail(short, note, quiet);
  return quiet ? captionStrip(note) : noticeStrip(note);
}

/** #7402: a routine line under a tab's heading (a row count, a window, when a snapshot was taken). It is the quiet `strip source`, not the
    yellow `strip notice`, which is for a caveat about otherwise good data. `caveat` is true when the line also carries one (a cut list, a
    shortened window): it then stays yellow, so a tab's few real caveats are not lost among its captions. A tab's usage note (what the tab reads and leaves to the desktop viewer) is a caption too (#7416). */
export function captionStrip(message, caveat) {
  if (caveat) return noticeStrip(message);
  return el("div", { class: "strip source", role: "status" }, [localizeIsoText(plainText(message))]);
}

/**
 * What one point of a bucketed trend covers, from the read's own `bucket_minutes` / `bucket` fields: "covers 1 hour",
 * "is one collection", or null when the read states neither (#6359).
 */
export function bucketWidthText(d) {
  const minutes = d && typeof d.bucket_minutes === "number" && d.bucket_minutes > 0 ? d.bucket_minutes : null;
  if (minutes !== null) {
    if (minutes % 1440 === 0) return "covers " + (minutes === 1440 ? "1 day" : minutes / 1440 + " days");
    if (minutes % 60 === 0) return "covers " + (minutes === 60 ? "1 hour" : minutes / 60 + " hours");
    return "covers " + (minutes === 1 ? "1 minute" : minutes + " minutes");
  }
  return d && d.bucket === "per-collection" ? "is one collection" : null;
}

/**
 * The sentence a chart owes its reader about what a point is (#6359), said from the read's own width fields in the page's
 * words. The payload's `aggregate_note` is written for an MCP caller (it names `peak_*` fields and says to pass a
 * `bucket_minutes`), so no panel prints it. `kind` is what the PANEL's read returns, never read from the note's text:
 * "summed" for counts, waits and I/O (a bucket the window cuts short holds smaller counts; rates are true rates over the
 * time it covers), "level" for CPU, memory, tempdb and other gauges (each point averages the samples in its bucket), or
 * omitted when only the width is worth saying. One collection per point needs neither fact. Null when the read states no width.
 * `readsNewestHours` is true for a read that sums the hours the hourly rollup has not built from the raw rows (a query's
 * history, #8801): its chart reaches the window's end, so it owes no sentence about a trailing edge. A duration trend says the
 * same in its reply's `newest_hours_read` (#13401).
 */
export function chartNoteText(data, kind, readsNewestHours = false) {
  const width = bucketWidthText(data);
  if (!width) return null;
  if (width === "is one collection") return "Each point is one collection.";
  const sentence = kind === "level" ? "Each point " + width + " and is the average of the samples in it." : "Each point " + width + ".";
  return data.source === "hourly" && !readsNewestHours && data.newest_hours_read !== true ? sentence + " " + HOURLY_TRAIL_TEXT : sentence;
}

/** #12805: the part of a summed chart's note the page keeps off the line, for the title; null for any other chart. */
export function chartNoteDetail(data, kind) {
  const width = bucketWidthText(data);
  return kind === "summed" && width && width !== "is one collection"
    ? "A bucket the window cuts short holds smaller counts; rates are true rates over the time the bucket covers."
    : null;
}

/**
 * What a read served from the hourly rollup alone owes its reader: the series trails the clock by up to three hours, because
 * the current hour is never materialized and an hour is added one to two hours after it ends (DurationTrendRouting, #6359, #8801). Said when
 * the read's own `source` field is "hourly", never from the note's text; without it the empty right edge reads as missing data.
 */
const HOURLY_TRAIL_TEXT = "The newest two or three hours are not in this chart yet: an hour's totals are added one to two hours after it ends.";

/**
 * The notice for a trend read whose first point is later than the window's start (#7416 item 21): where the history begins, then the
 * one reason the read can name. A late first point alone proves nothing aged out (a query first run five hours ago, or a server that
 * was off earlier, gives the same one), so "aged out" is said only when the read's own `start_older_than_tier` is true, with how long
 * the tier keeps data from `tier_keeps_days`. Otherwise the note says only that the store holds nothing earlier at this tier.
 * `subject` is the lead ("History", "History for this query").
 */
export function trendHeadNote(d, subject) {
  return subject + " starts " + d.effective_hours_back + " hours back.";
}

/** #12805: why trendHeadNote's history starts late, for the title. */
export function trendHeadReason(d) {
  const head = "Short of the " + d.hours_back + " hours asked for. ";
  if (d.start_older_than_tier === true) {
    const days = Number(d.tier_keeps_days);
    return head + "The earlier part has aged out of this tier" + (days > 0 ? ", which keeps " + days + (days === 1 ? " day" : " days") + " of data." : ".");
  }
  return head + "The store holds nothing earlier in this window at this tier.";
}

/** The note line under a chart for a trend read (see chartNoteText), or null when the read states no width. */
export function chartNote(data, kind) {
  const text = chartNoteText(data, kind);
  return text ? el("div", { class: "mp-metric-note", text, title: chartNoteDetail(data, kind) }) : null;
}

/**
 * Rewrites every UTC instant inside a sentence (a server message, a status line, a note, an alert body) into the grids'
 * local-time format (#5644 W20): "stored at 2026-10-09T14:37:35.0158630", "since 2026-10-12T19:18:38Z", "until
 * 2026-10-11 12:48:52Z" (the alert text's space-separated form) and "2026-10-12 23:13:00 UTC" printed raw UTC beside grids
 * in local time. The separator is a "T" or a space and the fraction is 0-7 digits. A "T" stamp with no zone is UTC, as
 * parseUtc reads it everywhere; a space-separated one is rewritten ONLY with a "Z" or " UTC" after it, because the same
 * shape without one is a monitored server's own wall clock ("2026-09-27 21:32:43 (server clock)") and shifting it would
 * state the wrong hour. Text with no such stamp, and a non-string, come back as given.
 *
 * #7726: a stamp with no seconds ("2026-11-05 16:52 UTC", the unreachable-since sentence) is left alone unless the caller passes
 * `opts.minutes`, so every other sentence keeps the server's own text. Only the Server Connection sentence and the red strip under
 * the server name opt in. Such a stamp is shifted only with a zone after it. `opts.since` is the reply's own instant for the same
 * moment (it has the seconds): a stamp in that same UTC minute prints that instant, seconds included, so the sentence, the strip
 * and the tile beside it show the same time. Any other no-seconds stamp prints without seconds, never with an invented ":00".
 */
export function localizeIsoText(text, opts) {
  if (typeof text !== "string") return text;
  const minutes = !!(opts && opts.minutes);
  const exact = minutes && opts.since ? parseUtc(opts.since) : null;
  return text.replace(/(\d{4}-\d\d-\d\d)([T ])(\d\d:\d\d(?::\d\d)?)(?:\.(\d{1,7}))?(Z(?![A-Za-z])| UTC(?![A-Za-z])|[+-]\d\d:?\d\d)?/g, (m, date, sep, hm, frac, zone) => {
    if (sep === " " && !zone) return m;
    const noSeconds = hm.length === 5;
    if (noSeconds && (!minutes || !zone)) return m;
    const time = noSeconds ? hm + ":00" : hm;
    const iso = date + "T" + time + (frac ? "." + frac.slice(0, 3).padEnd(3, "0") : "") + (zone === " UTC" ? "Z" : zone || "");
    const d = parseUtc(iso);
    if (!d) return m;
    if (!noSeconds) return d.toLocaleString();
    if (exact && Math.floor(exact.getTime() / 60000) === Math.floor(d.getTime() / 60000)) return exact.toLocaleString();
    return d.toLocaleString(undefined, { year: "numeric", month: "numeric", day: "numeric", hour: "numeric", minute: "2-digit" });
  });
}

/**
 * An alert's stored body text in the grids' local-time format (#5644 W20, Alert History and Triage). The instants the alert
 * builders write ("Incident Since: 2026-10-12 23:13:00Z", "Failed At: 2026-10-12 07:00:00Z", and the Started, Snapshot, From,
 * To and Window lines) go through localizeIsoText. Only those labelled lines do: the same body carries "Blocked Query", "Query"
 * and "Victim SQL" lines, and a literal such as '2026-01-01 00:00:00Z' inside a statement is data. The sample-age line ("Newest blocked process sample: 23:12:45 UTC, 5m 20s old") carries a time of day
 * with no date, which cannot be shifted safely alone, so it takes its date from the row's own `newest_sample.instant_utc`
 * (the carrier the engine persisted when the alert fired) and only when that instant's UTC time of day IS the one written
 * on the line. The stored and emailed text is not changed (the same line feeds email, webhooks and Lite's windows); only
 * what this page shows is. A copy of the text for the clipboard or CSV keeps the stored form.
 */
export function localizeAlertDetail(text, sample) {
  if (typeof text !== "string") return text;
  /* #6649: the collection-history audit's sentence says "N source(s)"; the count is known, so the word agrees with it. The audit's
     body (CollectionHistoryAudit.Render) is ONE line of ". "-joined clauses, so the match is the sentence, up to its ". " or the
     end of the text, never the line: the clauses after it (the source names, the ranges, the "Not read" list) print as written. */
  let out = text.replace(/Retained history for .*?(?:\.(?=\s)|$)/gs, (sentence) => plainText(sentence));
  out = out.replace(/^(\s*(?:Incident Since|Started|Run Started|Failed At|Snapshot|From|To|Window): )(.*)$/gm,
    (m, lead, value) => lead + localizeIsoText(value));
  const at = sample && typeof sample.instant_utc === "string" ? parseUtc(sample.instant_utc) : null;
  if (at) {
    const two = (n) => String(n).padStart(2, "0");
    const clock = two(at.getUTCHours()) + ":" + two(at.getUTCMinutes()) + ":" + two(at.getUTCSeconds());
    out = out.replace(/^(\s*(?:Newest .+? sample|.+? reading)): (\d\d:\d\d:\d\d) UTC(?=, .* old\s*$)/gm,
      (m, lead, time) => (time === clock ? lead + ": " + at.toLocaleString() : m));
  }
  return out;
}

/**
 * The two collectors the blocking reads draw from (#5244): the blocked-process-report XE session in a minute where it holds a row for
 * the chosen databases, and the DMV snapshot in every other minute (#14516, #14539). On Azure SQL Database each database chooses for
 * itself (#13667). So an answer can hold both. The MCP answers name it in `source`; these are the same three tags. The DMV snapshot is a sample taken on
 * the collector's schedule, not a record of every event, so a trend drawn from it has a row only where a sample saw blocking.
 */
export const SAMPLED_BLOCKING_SOURCE = "DMV snapshot";
export const MIXED_BLOCKING_SOURCE = "blocked-process-report and DMV snapshot";
export const BLOCKING_SOURCES = ["blocked-process-report", SAMPLED_BLOCKING_SOURCE, MIXED_BLOCKING_SOURCE];

/**
 * Which collector answered a blocking read, as text in the panel's subtitle (#5244, moved from a row above the chart by #7543 so it
 * takes no height from the plot). A filter of [A] can draw A's DMV-only event that [A, B] drops, and nothing on the chart said which
 * collector it was reading. `desc.sourceKey` names the answer's field (`source` on get_blocking_trend and get_blocking_stats). Null
 * when the descriptor names no field, when the answer carries no source (no rows: the empty answer and the zero-row answer both
 * leave it null), or when the value is not one of the tags. The tag is text, never markup (R4).
 */
export function sourceText(data, desc) {
  if (!desc || !desc.sourceKey) return null;
  const tag = getPath(data, desc.sourceKey);
  if (!BLOCKING_SOURCES.includes(tag)) return null;
  return "Source: " + (tag === SAMPLED_BLOCKING_SOURCE ? "DMV snapshots" : tag === MIXED_BLOCKING_SOURCE ? "blocked process reports and DMV snapshots" : "blocked process reports");
}

/** The empty `.panel-source` span renderPanel puts after the subtitle of a panel that names a `sourceKey` (#7543). */
export function sourceSpan(desc) {
  if (!desc || !desc.sourceKey) return null;
  const span = el("span", { class: "panel-sub panel-source" });
  span.hidden = true; // an empty flex item would still take the heading's gap
  return span;
}

/**
 * Fills that span with the source text (#7543). It is the span's own text, set again on every answer, so a rerun cannot double it and
 * a later subtitle rewrite (applyDataSubtitle, markPartialSubtitle) leaves it alone. An answer with no recognised source leaves it empty.
 */
export function applySourceSubtitle(panel, data, desc) {
  const head = panel ? Array.from(panel.children || [])[0] : null;
  const span = head ? Array.from(head.children || []).find((c) => String(c.className).split(" ").includes("panel-source")) : null;
  if (!span) return;
  const text = sourceText(data, desc);
  span.textContent = text ? " " + text : "";
  span.hidden = !text;
}
/**
 * Render a read error, degrading the "window too wide" case to a notice (#2780). A range wider than a read can
 * serve comes back as a raw `hours_back value 'N' exceeds maximum of M hours (D days)...` validation string
 * (McpHelpers.ValidateHoursBack); that is a range choice, not a fault, so it becomes a status notice naming the
 * widest window the read takes rather than a red error carrying the API's own wording. Every other message stays an
 * error. SHARED by every read-error site — the descriptor loader AND the hand-built server-tab composites — so
 * a tab cannot show a friendly notice on one panel and the raw string on its neighbour.
 */
export function readErrorStrip(message) {
  const hours = keptHoursOf(message);
  if (hours != null) {
    return noticeStrip(readLimitText(hours) + ". Pick a shorter range.");
  }
  return errorStrip(message);
}

/** #7257: true for the "window too wide" refusal readErrorStrip shows as a notice. Running the same range again shows the same notice. */
export function isWindowTooWide(message) {
  return keptHoursOf(message) != null;
}

/* The M of a "window too wide" refusal (`... exceeds maximum of M hours ...`), or null for any other message.
   A `top` refusal (`exceeds maximum of 1000.`) carries no " hours" and so is never one. */
function keptHoursOf(message) {
  const m = /exceeds maximum of (\d+) hours/.exec(message || "");
  return m ? Number(m[1]) : null;
}

export function daysText(hours) {
  const days = Math.round(hours / 24);
  return days + " day" + (days === 1 ? "" : "s");
}

/* The read's own limit, not the store's history: most tables keep far longer than the 7 days most reads take. */
function readLimitText(hours) {
  return "This view reads at most " + hours + " hours (" + daysText(hours) + ") at a time";
}

/**
 * Run a read, and when it refuses the page's window as wider than it takes, ask it again ONCE for the widest window
 * it does take. Most reads take at most 7 days. The server page's Range stops there, but a Custom View's
 * read panel stores its own hours and can still ask for more: before this, such a panel showed only
 * readErrorStrip's "pick a shorter range" notice and no data. Now it shows the last M hours with keptWindowStrip's
 * notice saying so.
 *
 * `fetchWith(params)` is the read itself (readTool, or apiGet over a raw path), so the descriptor loader and the
 * hand-built server-tab composites share this one rule. The retry happens only for the window refusal and only
 * when `params.hours` asked for more than M, so a read that accepts the window makes one call, a second refusal
 * is never retried again, and every other error comes back unchanged. A successful retry carries
 * `keptHours: M`: the caller shows the notice and draws its chart axis over M hours, not the asked window.
 */
export async function readWithinKeptHistory(fetchWith, params) {
  const res = await fetchWith(params);
  if (res.kind !== "error") return res;
  const kept = keptHoursOf(res.message);
  const asked = Number(params && params.hours);
  if (kept == null || !(kept >= 1 && asked > kept)) return res;
  /* The narrowed ask remembers the hours it replaces (NARROWED_FROM, a symbol, so it never reaches the query string):
     a custom range on the server page carries through the retry instead of the read falling back to "ending now". */
  const retry = await fetchWith({ ...params, hours: kept, [NARROWED_FROM]: asked });
  return retry.kind === "data" || retry.kind === "empty" ? { ...retry, keptHours: kept } : retry;
}

/** readWithinKeptHistory over a read-only tool by its MCP name. `signal`: see apiGet (#4191). */
export function readToolWithinKeptHistory(tool, params, signal, options) {
  return readWithinKeptHistory((p) => readTool(tool, p, signal, options), params);
}

/** The notice for a read readWithinKeptHistory narrowed to the widest window it takes, or null for any other result. */
export function keptWindowStrip(res) {
  if (res && !res.keptHours && res.presetHours) {
    return noticeStrip("This panel shows the last " + res.presetHours + " hours, not the custom range: its read takes no end time.");
  }
  if (!res || !res.keptHours) return null;
  if (res.keptCustom) {
    return noticeStrip(readLimitText(res.keptHours) + ", so it shows the part of the custom range the store still holds.");
  }
  return noticeStrip(readLimitText(res.keptHours) + ", so it shows the last " + daysText(res.keptHours) + ".");
}

/**
 * #6654: the strip over a grid that names `databases_left_out_note` as its `noteKey` (or in `moreNoteKeys`), drawn on an EMPTY answer too. The
 * populated path already draws a named note; the empty path draws only the read's message, and "no regressions" over a read that left
 * out a dropped database is not the same statement as "nothing regressed". Null for any other panel, so a note that is not about
 * omitted databases is not pulled onto an empty answer by this.
 */
export function leftOutStrip(data, desc) {
  if (!desc || !data) return null;
  const key = LEFT_OUT_NOTE_KEY;
  if (desc.noteKey !== key && !(desc.moreNoteKeys || []).includes(key)) return null;
  return leftOutNoteStrip(data);
}

export const LEFT_OUT_NOTE_KEY = "databases_left_out_note";

/**
 * #7538, #7651: the sentence the page shows for a read that left databases out. The reply's own note is written for an MCP client
 * (it points at a `database_name` argument the page does not have), so the page says the same fact in its own words and names the
 * databases from the reply's `databases_left_out` list. The list holds at most 20 names; the reply's `databases_left_out_count` is how many were
 * left out in all (DatabasesLeftOut.Count), and the rest is counted, not named. A reply without the count (an older service) is counted by
 * its list. A reply with a note and no list keeps its note. Null when the reply carries no note.
 */
export function leftOutNoteText(data) {
  const note = data && data[LEFT_OUT_NOTE_KEY];
  if (typeof note !== "string" || !note.trim()) return null;
  const names = Array.isArray(data.databases_left_out) ? data.databases_left_out.filter((n) => typeof n === "string" && n) : [];
  if (!names.length) return note;
  const counted = data.databases_left_out_count;
  const total = Number.isInteger(counted) && counted > names.length ? counted : names.length;
  const one = total === 1;
  const rest = total - names.length;
  return (
    total.toLocaleString("en-US") + (one ? " database was" : " databases were") + " left out because the server no longer lists " + (one ? "it" : "them") + ". " +
    (one ? "It was" : "They were") + " dropped or detached: " + names.join(", ") + (rest > 0 ? ", and " + rest.toLocaleString("en-US") + " more" : "") + "."
  );
}

/** The notice strip of a reply's left-out sentence (leftOutNoteText), or null when it has none. */
export function leftOutNoteStrip(data) {
  const text = leftOutNoteText(data);
  return text ? noticeStrip(text) : null;
}

/**
 * #8929: the span a read's window floor reaches back, in the page's words ("the last 30 hours" under two days, "the last 3 days" from
 * two days), from the reply's `effective_hours_back`. Null when the value is not a positive number.
 */
export function effectiveSpanText(hours) {
  const n = Number(hours);
  if (typeof hours === "boolean" || hours === null || !Number.isFinite(n) || n <= 0) return null;
  const trim = (x) => String(Math.round(x * 10) / 10);
  if (n >= 48) {
    const days = trim(n / 24);
    return "the last " + days + (days === "1" ? " day" : " days");
  }
  const h = trim(n);
  return "the last " + h + (h === "1" ? " hour" : " hours");
}

/**
 * #9116: "The heat map covers only the last 4 days of the time range." for a window-floor read that carries `effective_start` and the window's
 * end under `desc.floorSpan.endKey`, as the Query Store clutter strips say it from `effective_hours_back`. Null when the descriptor names no
 * subject, or either instant is missing or unreadable, or the data starts at or after the window's end.
 */
function floorSpanLead(source, desc) {
  const named = desc && desc.floorSpan;
  if (!named || typeof named.subject !== "string" || typeof named.endKey !== "string" || !source) return null;
  const start = parseUtc(source.effective_start);
  const end = parseUtc(source[named.endKey]);
  if (!start || !end) return null;
  const span = effectiveSpanText((end.getTime() - start.getTime()) / 3600000);
  return span ? named.subject + " covers only " + span + " of the time range." : null;
}

/**
 * The notice for a grid whose table starts covering the server after the window does (#4966): the response says so with
 * `window_truncated: true` and a `truncation_note` naming where the data starts (in the browser's zone by the time a
 * read reaches here: readTool composes it with windowNoteText). Null for any other response,
 * which is every window the table covered, a quiet start included. `desc` is the panel's descriptor: a grid or a stat
 * tile draws the note, a chart only when its axis was trimmed inside the picked range (#13022: `drawn` is the node the chart drew, and its `trimmedWindow` is the chart's own answer)
 * or when it sets `dataStartNote` (#12836), because an untrimmed axis shows the empty span, and a grid that names
 * `truncation_note` as its own note (the Queries tab's grids, #4231) draws it there, not twice. A stat is safe to draw: a tile over a
 * snapshot read that takes no `hours` never gets the fields from the server. A panel over the NEWEST snapshot of a read that also
 * serves a window (the `grants` half of the memory reads, Automatic Tuning) sets `windowNote: false`, because its rows are a moment,
 * not the window: the note then draws only over an `empty` answer, which is a claim about the window. A read that measures its own floor in a nested block (the Query Store clutter read's `window`) names it in
 * `floorKey`, and the fields are read from there instead of from the top level. A panel over one arm of a read whose arms can be cut at
 * different points (#9382: the Query Store clutter read's plan churn and wait arms) names it in `armSpan` ({ key, subject }): the strip says
 * "<subject> covers only <that arm's span> of the time range." from the arm's own `key` in the floor block, and a panel whose arm is not
 * cut (the key is null) draws no strip, whatever the other arm's note says. The note is text, never markup (R4).
 */
export function windowFloorStrip(data, desc, drawn = null) {
  /* #12933: a tile that draws no note over its values still draws it over an all-clear, which is a claim about the window. */
  if (!desc || (desc.windowNote === false && !(data && data.status === "empty"))) return null;
  const chart = desc.viz === "line";
  if (desc.viz !== "table" && desc.viz !== "stat" && !chart) return null;
  if (desc.noteKey === "truncation_note" || (desc.moreNoteKeys || []).includes("truncation_note")) return null;
  const source = desc.floorKey ? getPath(data, desc.floorKey) : data;
  if (source && source.window_truncated === true && desc.armSpan && typeof desc.armSpan.key === "string" && typeof desc.armSpan.subject === "string") {
    const armSpan = effectiveSpanText(source[desc.armSpan.key]);
    return armSpan ? noticeStrip(desc.armSpan.subject + " covers only " + armSpan + " of the time range.") : null;
  }
  if (source && source.window_truncated === true) {
    /* #13022: the axis was trimmed, so the picture does not show that the range starts earlier. A duration trend's reply carries no note of its own. */
    if (chart && desc.dataStartNote !== true && typeof source.oldest_shown_utc !== "string") {
      const picked = drawn && (drawn.chartHost || drawn).trimmedWindow;
      const said = picked ? chartStartText(source, picked) : null;
      return said ? noticeStrip(said) : null;
    }
    /* #13303: readTool writes only the top-level note in the page's clock, so a nested one with its instants is written here. */
    const note = desc.floorKey && source.data_start_utc ? windowNoteText(source) : source.truncation_note;
    if (typeof note !== "string" || !note.trim()) return null;
    /* #8929: a note written for an MCP caller says "covers effective_hours_back"; this page says the span the reply states. */
    const span = effectiveSpanText(source.effective_hours_back);
    if (!chart || desc.dataStartNote === true) {
      if (span) return noticeStrip(note.replace(/\beffective_hours_back, not hours_back\b/g, "only " + span + " of the time range").replace(/\beffective_hours_back\b/g, span));
      /* #9116: a read that sends no `effective_hours_back` (the heat map's reply carries `effective_start` and `window_end`) names where its data starts in
         the same form, from those two instants, when the panel's descriptor says what to call itself (`floorSpan`). */
      const lead = floorSpanLead(source, desc);
      return noticeStrip(lead ? lead + " " + note : note);
    }
    /* The row-capped note (#5644 W12): a chart built from the newest N rows plots nothing before its oldest row while
       the axis and the title claim the whole window. That note names the oldest row shown (oldest_shown_utc). */
    return noticeStrip(note.replace("this grid shows", "this chart shows").replace("The grid covers", "The chart covers"));
  }
  const capped = cappedReadNote(data, desc);
  return capped ? noticeStrip(capped.text) : null;
}

/*
 * #13022: the data-start sentence over a trimmed chart, from the start the reply names and the chart's picked window, or null. A read of two
 * tables names the later of their starts, so a point plotted before it wins. With no usable start the reply's own note stands, when it has one.
 */
function chartStartText(source, picked) {
  const named = parseUtc(source.data_start_utc) || parseUtc(source.effective_start);
  const start = named ? Math.min(named.getTime(), picked.firstPoint) : NaN;
  if (start > picked.windowStart) return dataStartText(localTime(new Date(start).toISOString()));
  const note = source.truncation_note;
  return typeof note === "string" && note.trim() ? note : null;
}

/** The sentence for data that starts inside the window, from an instant already in the page's clock. */
function dataStartText(first) {
  return DATA_START_LEAD + first;
}

/**
 * #13022: the window note of the charts over one read, over the first chart that has one. Returns `(drawn, build)`, which gives the strip to mount
 * above `drawn` or null. `build` runs again when a chart redraws, so a zoom hides the note and a reset brings it back.
 */
export function chartStartNotes() {
  const charts = [];
  const settle = () => {
    let said = false;
    for (const c of charts) {
      const next = said ? null : c.build();
      said = said || !!next;
      if (c.strip) c.strip.style.display = next ? "" : "none";
      else if (next && c.drawn.parentNode) {
        c.strip = next;
        c.drawn.parentNode.insertBefore(next, c.drawn);
      }
    }
  };
  return (drawn, build) => {
    const strip = charts.some((c) => c.build()) ? null : build();
    charts.push({ drawn, build, strip });
    if (drawn) (drawn.chartHost || drawn).onRedraw = settle;
    return strip;
  };
}

/*
 * The partial-window facts of a read that stopped at its row limit (#5644 W12), or null. Two shapes carry them: the server's
 * window-floor fields (`window_truncated` with `oldest_shown_utc`: the reads WebDataStartNote lists, rewritten by readTool), and a
 * newest-first page that says it was cut (`truncated: true` with `oldest_returned_collection_time` and a time order: the
 * active-query page, whose cap of 50 rows covers about an hour of a "last 24 hours" panel). A cut that names no time (a list
 * ranked by something other than time) is not a partial window, so it gets nothing. `{ text, oldest }`: the sentence for a
 * strip above the panel, and the page's oldest instant.
 */
export function cappedReadNote(data, desc) {
  if (!data || typeof data !== "object" || Array.isArray(data)) return null;
  if (desc && (desc.windowNote === false || (desc.viz !== "table" && desc.viz !== "line"))) return null;
  if (desc && (desc.noteKey === "truncation_note" || (desc.moreNoteKeys || []).includes("truncation_note"))) return null;
  if (data.window_truncated === true) return null;
  if (data.truncated !== true) return null;
  const oldest = data.oldest_returned_collection_time;
  if (typeof oldest !== "string" || !parseUtc(oldest)) return null;
  if (!/^collection_time_desc$|newest/.test(String(data.order == null ? "" : data.order))) return null;
  const noun = desc && desc.viz === "line" ? "chart" : "grid";
  const shown = Number(data.snapshots_returned);
  const total = Number(data.total_snapshots);
  /* #13662: with every row on the page the cut is not in the rows. A lock wait's description names the snapshots its chains left out. */
  if (shown > 0 && total > 0 && total <= shown) return null;
  const counts = shown > 0 && total > shown ? shown.toLocaleString() + " of " + total.toLocaleString() + " snapshots" : "rows";
  return {
    text: "Newest " + counts + " only, back to " + localTime(oldest),
    oldest,
  };
}

/**
 * True when a panel's read was row-capped (#5644 W12), so a window label in its heading is not true: "last 24 hours" over a page
 * that reaches back one hour claims a window the data does not cover. The strip above the panel says how far back the rows go.
 */
export function isPartialWindow(data, desc) {
  if (desc && desc.windowNote === false) return false;
  if (data && typeof data === "object" && data.window_truncated === true) {
    if (typeof data.oldest_shown_utc !== "string" || !parseUtc(data.oldest_shown_utc)) return false;
    return !desc || desc.viz === "table" || desc.viz === "line";
  }
  return cappedReadNote(data, desc) !== null;
}

/** The heading's `.panel-sub` span of a panel node, or null. */
function panelSubNode(panel) {
  if (!panel) return null;
  const find = (node) => {
    for (const c of Array.from(node.children || [])) {
      const k = c.className || (typeof c.getAttribute === "function" ? c.getAttribute("class") : null);
      if (k === "panel-sub") return c;
      const deeper = find(c);
      if (deeper) return deeper;
    }
    return null;
  };
  const head = Array.from(panel.children || [])[0];
  return head ? find(head) : null;
}

/** Clears the window label in a panel's heading (its `.panel-sub` span) when the read was row-capped (#12805: the strip above the
    panel already says how far back the rows go, so the heading does not say it again). A no-op otherwise. */
export function markPartialSubtitle(panel, data, desc) {
  if (!isPartialWindow(data, desc)) return;
  const sub = panelSubNode(panel);
  if (sub) sub.textContent = "";
}

/**
 * #7662: "latest snapshot, captured 11/5/2026, 6:50:45 AM (17h ago)" for a panel whose subtitle is exactly "latest snapshot" and whose
 * answer carries `captured_at`. Null for any other subtitle or an answer with no readable `captured_at`. The time is in the browser's zone.
 */
export function snapshotAgeSubtitle(subtitle, data) {
  if (subtitle !== "latest snapshot" || !data || typeof data !== "object") return null;
  const at = parseUtc(data.captured_at);
  if (!at) return null;
  return subtitle + ", captured " + localTime(data.captured_at) + " (" + relTime(data.captured_at) + ")";
}

/**
 * A subtitle that depends on the answer (#7428). A panel's subtitle is written before its read, so it cannot name what the
 * read chose (the wait event, the backend and context, the statement, the database a trend follows). A descriptor that
 * carries `subtitleFrom(data)` gets its heading's `.panel-sub` span replaced with the string that returns once the answer is
 * in. A function that returns anything but a non-empty string leaves the static subtitle as it was.
 */
export function applyDataSubtitle(panel, data, desc) {
  if (desc && typeof desc.subtitleFrom !== "function") {
    /* #7662: a "latest snapshot" panel says how old the snapshot is. The Configuration tab's snapshots are captured on connect and once a
       day, so "latest" can be most of a day back and the heading used to give no time at all. */
    const aged = snapshotAgeSubtitle(desc.subtitle, data);
    const node = aged ? panelSubNode(panel) : null;
    if (node) node.textContent = " " + aged;
    return;
  }
  if (!desc) return;
  const text = desc.subtitleFrom(data);
  if (typeof text !== "string" || !text.trim()) return;
  const sub = panelSubNode(panel);
  if (sub) sub.textContent = " " + text;
}

/**
 * How a trend's subject is worded in its subtitle: the name, then "(chosen automatically)" when the answer's `*_source`
 * sentence says the read chose it, or "(partly chosen automatically)" when only half was (the I/O pair). The sentence is
 * the server's own ("as requested", or one that says "chosen automatically"), so a subject somebody named is not
 * labelled as a guess. An answer with no source sentence gets the bare name.
 */
export function trendSubject(name, source) {
  if (typeof name !== "string" || !name) return null;
  if (typeof source !== "string" || !source || source === "as requested") return name;
  if (source.startsWith("chosen automatically")) return name + " (chosen automatically)";
  return source.includes("chosen automatically") ? name + " (partly chosen automatically)" : name;
}

/**
 * A read's window note (`truncation_note`) in the page's own clock (#4966). The server writes the sentence with its
 * instants in UTC, which is all an MCP client can use, but every time this page prints is in the browser's zone
 * (localTime): a note above a grid that said "2026-01-02 00:00 UTC" mixed two clocks. So the answer also carries the
 * instants as fields (`data_start_utc` or `oldest_shown_utc`, with `window_start_utc` and `window_end_utc`), and this
 * composes the sentence again from them with localTime, the way keptWindowStrip composes its strip from `keptHours`.
 * The Queries tab's notes (#4231) carry no such fields: the Query Store note names an instant only as the
 * `effective_start` the answer already carries, so that instant is shown in the browser's zone inside the sentence.
 * A field that is missing or unreadable, or a note that names no instant, draws the sentence as sent. Null when the
 * answer carries no note.
 */
export function windowNoteText(data) {
  if (!data || typeof data !== "object" || Array.isArray(data)) return null;
  const sent = data.truncation_note;
  if (typeof sent !== "string" || !sent.trim()) return null;
  if (data.window_truncated !== true) return sent;

  const at = (value) => (typeof value === "string" && parseUtc(value) ? localTime(value) : null);
  const start = at(data.window_start_utc);
  const end = at(data.window_end_utc);
  const oldest = at(data.oldest_shown_utc);
  const first = at(data.data_start_utc);
  if (start && end && oldest) {
    return (
      "Newest rows only, back to " + oldest
    );
  }
  if (start && end && first) {
    return dataStartText(first);
  }

  const effective = data.effective_start;
  if (typeof effective === "string" && effective && parseUtc(effective) && sent.includes(effective)) {
    return sent.split(effective).join(localTime(effective));
  }
  return sent;
}

/* The retention notice a Top Queries or Top Procedures answer carries for the Reads ranking (#5226), or null. Reads are ranked from raw, or
   (#5329) from the io hourly rollup when that reaches the window's start or reaches further back than raw (the stitched hourly rollups keep no logical reads). When raw
   answers, over a window past what raw keeps the answer says so in `retention_notice`: the raw
   route's partial-window sentence, with the store's measured raw reach. The io route carries none; its partial window is `truncation_note`. It says what the answer's `truncation_note` says (the older part of
   the window was not read), and it carries the figures. */
function retentionNoticeOf(data) {
  if (!data || typeof data !== "object" || Array.isArray(data)) return null;
  const sent = data.retention_notice;
  return typeof sent === "string" && sent.trim() ? sent : null;
}

/* A read's answer with its window note composed in the browser's zone (windowNoteText), so every strip that draws
   `truncation_note` (the grids' floor note, the Queries tab's noteKey notes, the hand-built composites) shows one
   clock. An empty envelope carries the note too, in its `data` (#4966: a grid that looked and found nothing says where its
   data starts, so a new server's empty week does not read as a quiet one). Anything but a data or empty answer, and an answer
   whose note is already as it should be, comes back as it is.

   #5299: an answer that carries a `retention_notice` (the Reads ranking past raw's reach) has ONE window note, and it is that sentence:
   it stands in the `truncation_note`'s place, so the grid draws it once instead of two near-identical lines (the floor sentence and the
   retention notice both said the older part of the window was not read). Whoever draws `truncation_note` draws it, as text. */
function localizeWindowNote(res) {
  if (!res || (res.kind !== "data" && res.kind !== "empty")) return res;
  const note = retentionNoticeOf(res.data) ?? windowNoteText(res.data);
  return note === null || note === res.data.truncation_note ? res : { ...res, data: { ...res.data, truncation_note: note } };
}

export function loadingStrip(label) {
  return el("div", { class: "strip loading" }, [label || "Loading…"]);
}

/** #7257: the Retry button under a failed panel read. `onRetry` runs that one panel again. */
export function retryButton(onRetry) {
  const btn = el("button", { class: "btn small", type: "button", text: "Retry" });
  btn.addEventListener("click", () => onRetry());
  return btn;
}

/** #7257: what a panel shows while it waits for one of the page's long-read slots (a loading strip, so a poll waits for it too). */
export function waitingStrip() {
  return loadingStrip("Waiting for the panels above to finish…");
}

/* ─────────────────────────── time (UTC -> local) ─────────────────────────── */

/** Parse a naive-UTC ISO string (no zone) as UTC; pass through strings that already carry a zone. */
export function parseUtc(s) {
  if (!s || typeof s !== "string") return null;
  const hasZone = /[zZ]$|[+\-]\d\d:?\d\d$/.test(s);
  const d = new Date(hasZone ? s : s + "Z");
  return isNaN(d.getTime()) ? null : d;
}

/** The rows of a read's reply under `key`, or the reply itself when it is an array; [] for anything else. One definition for the pages that unwrap a tool's reply (alerts, investigations). */
export function rowsUnder(data, key) {
  if (Array.isArray(data)) return data;
  if (data && Array.isArray(data[key])) return data[key];
  return [];
}

/**
 * #12933: true when an answer with nothing in it is for a window the store does not hold, so it is no all-clear. The server says so two
 * ways under `hints`: a cut window (`window_truncated`) with no `effective_start`, or the web's own "no data for this window" answer,
 * which names `effective_start` (where the data starts, after the window) and no `window_truncated`.
 */
const NOTHING_WATCHED = ["not_watched", "every_run_failed", "not_held", "unknown"];
function windowNotHeld(body) {
  const hints = body && (body.status === "empty" || body.status === "unavailable") ? body.hints : null;
  if (!hints) return false;
  /* #12948: a range nobody watched answers "unavailable" and names why in `window_state`. */
  if (body.status === "unavailable") return NOTHING_WATCHED.includes(hints.window_state);
  if (hints.window_truncated === true) return !hints.effective_start;
  return hints.window_truncated === undefined && typeof hints.effective_start === "string";
}

/* #12933: `notHeld` stops a panel drawing its all-clear; the sentence on screen is the server's cut-window note when it wrote one (an
   offline server keeps its collected-through sentence). */
function notHeld(res, body) {
  const note = !body.collected_through_note && body.hints.truncation_note;
  /* An "unavailable" reply can name a more exact reason than the note, so its own sentence stays in front. */
  const own = body.status === "unavailable" && typeof body.message === "string" ? body.message : "";
  if (own && note) return { ...res, notHeld: true, message: own.includes(note) ? res.message : `${res.message} ${plainText(note)}` };
  return { ...res, notHeld: true, message: note ? plainText(note) : res.message };
}

/**
 * #6831: an empty answer's sentence for the page. The shared "cut window" sentence says the store's data starts at `effective_start (see
 * hints)`, which points an MCP caller at a field the page never shows, so the time itself goes in its place, in the page's own clock, from the
 * `effective_start` the same answer carries under `hints`. With no readable instant the clause says the data starts partway into the window.
 */
export function emptyMessageText(body) {
  /* #7724: an offline server's read that holds collection answers with the offline lead and then the collected-through sentence in `message`;
     `collected_through_note` is that sentence alone. The page prints it alone, because the red strip above already says the server is offline and why. */
  if (typeof body.collected_through_note === "string" && body.collected_through_note) return plainText(body.collected_through_note);
  const said = String(body.message);
  /* #13185: a sentence that dates the range is in the browser's zone wherever the page prints it. */
  if (body.hints && body.hints.range_line) return localizeIsoText(plainText(said));
  const at = body.hints && typeof body.hints.effective_start === "string" ? body.hints.effective_start : null;
  if (!(at && parseUtc(at))) return plainText(said);
  return plainText(said.replace(/\beffective_start \(see hints\)/g, localTime(at)));
}

/** Full localized date-time, or an em dash for null/unparseable. */
export function localTime(s) {
  const d = parseUtc(s);
  return d ? d.toLocaleString() : "—";
}

/**
 * A monitored server's own wall-clock stamp ("2025-12-07T13:32:48", as msdb stores it) in the grids' date-time format, with no zone
 * shift (#7243). localTime reads a naive stamp as UTC and moves it into the browser's zone, which would state the wrong hour for a
 * value that is already the server's local time, so the fields are read as written (through a UTC date, so a browser hour that a
 * clock change skips cannot move them). Null or empty is an em dash, and text that is not a stamp comes back as given.
 */
export function serverClockTime(s) {
  if (s == null || s === "") return "—";
  const m = /^(\d{4})-(\d\d)-(\d\d)[T ](\d\d):(\d\d):(\d\d)/.exec(String(s));
  if (!m) return String(s);
  const d = new Date(Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]));
  return d.toLocaleString(undefined, { timeZone: "UTC" });
}

/** Time-of-day only (HH:MM local), or an em dash — for compact "last collect" lines where the date is implied. */
export function localClock(s) {
  const d = parseUtc(s);
  return d ? d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }) : "—";
}

/** Relative time from now: "just now", "2m ago", "3h ago", "5d ago"; older than ~30d or a future instant falls
 *  back to the full local time. Null/unparseable -> em dash. */
export function relTime(s) {
  const d = parseUtc(s);
  if (!d) return "—";
  const diffMs = Date.now() - d.getTime();
  if (diffMs < 0) return d.toLocaleString();
  const sec = Math.floor(diffMs / 1000);
  if (sec < 60) return "just now";
  const min = Math.floor(sec / 60);
  if (min < 60) return min + "m ago";
  const hr = Math.floor(min / 60);
  if (hr < 24) return hr + "h ago";
  const day = Math.floor(hr / 24);
  if (day < 30) return day + "d ago";
  return d.toLocaleString();
}

/** Compact axis label for a Date: HH:MM, widening to include the calendar date when `withDate` is set (the
 *  chart passes true whenever the domain's start and end fall on different calendar days). `withSeconds` adds the
 *  seconds, for a window too short to give each tick its own minute (#5586). `withZone` adds the zone's short name ("EDT"),
 *  for a window across a clock change, where one wall-clock hour happens twice (#5586). */
export function axisTime(date, withDate, withSeconds = false, withZone = false) {
  if (!date) return "";
  const time = withSeconds ? { hour: "2-digit", minute: "2-digit", second: "2-digit" } : { hour: "2-digit", minute: "2-digit" };
  if (withZone) time.timeZoneName = "short";
  if (withDate) {
    return date.toLocaleString([], { month: "numeric", day: "numeric", ...time });
  }
  return date.toLocaleTimeString([], time);
}

/** A normalized pin's display label ("last 2 days" / "8/21/26, 12:00 AM → 8/22/26, 12:00 AM") — shared with
 *  the notebook editor's pin strip, a read cell's pinned window (#8577) and the composed cell's badge, so every surface describes a pin identically. */
export function pinRangeLabel(range) {
  return range.windowStart ? pinWindowLabel(range.windowStart, range.windowEnd) : "last " + pinHoursLabel(range.hours);
}

/** The badge's window text for an absolute pin — compact local date+time, "start → end". */
export function pinWindowLabel(startIso, endIso) {
  const from = new Date(startIso);
  const to = new Date(endIso);
  if (isNaN(from.getTime()) || isNaN(to.getTime())) return "custom window";
  const opts = { dateStyle: "short", timeStyle: "short" };
  return from.toLocaleString(undefined, opts) + " → " + to.toLocaleString(undefined, opts);
}

/** The badge's window text for a relative pin (whole days render as days, mirroring the range picker's labels). */
function pinHoursLabel(hours) {
  if (hours % 24 === 0 && hours >= 24) {
    const d = hours / 24;
    return d + (d === 1 ? " day" : " days");
  }
  return hours + (hours === 1 ? " hour" : " hours");
}

/**
 * The x-axis DOMAIN window for a "last N hours" trend chart (#2802): [now - hours, now] as UTC-epoch ms, for
 * renderLineChart's windowStart/windowEnd. windowEnd is the client's render-time now, NOT the last data point —
 * the trend reads echo only hours_back (the requested width), never a window-end/as-of timestamp, and the SPA
 * never sends as_of, so the server anchors the window at ITS request-time now, which the render-time now matches
 * to within request latency (sub-second to a couple of seconds; negligible at the charts' minute-granularity
 * tick labels). Anchoring to the last data point instead would slide an old sparse burst to the right edge and
 * read as current — the #2802 bug. Returns null for a missing/non-positive hours so the chart falls back to its
 * data-extent domain unchanged (byte-for-byte the pre-#2802 behavior). `Date.now()` is a UTC epoch, directly
 * comparable to the parseUtc'd data times. With an `asOf` in the past (a read cell pinned to the time of an alert, #8577) the window
 * ends there instead, the same end the read was asked for.
 */
export function windowFromHours(hours, asOf = null) {
  const h = Number(hours);
  if (!isFinite(h) || h < 1) return null;
  /* A custom range's own reads span the exact pair the reader picked, not the whole hours they were fetched over. */
  if (liveRange() && h === activeRange.hours) return { windowStart: activeRange.startMs, windowEnd: activeRange.endMs };
  /* A read narrowed to the kept history draws the part of the custom range that history holds. */
  if (liveRange() && h === activeRange.narrowedTo) {
    return { windowStart: Math.max(activeRange.startMs, activeRange.endMs - h * 3600000), windowEnd: activeRange.endMs };
  }
  /* #8577: a read that names an `as_of` in the past covers the `hours` ending there, so its axis ends there too. */
  const pinned = pinnedEndMs(asOf);
  const windowEnd = pinned != null ? pinned : Date.now();
  return { windowStart: windowEnd - h * 3600000, windowEnd };
}

/**
 * #8577: the end of a read's pinned window in UTC-epoch ms, or null when the read is not pinned. A read pins its window with `as_of`
 * (an alert notebook's read cells name the time of the alert). An `as_of` that is missing, unreadable, or not before now is no pin:
 * the service anchors that read at its own clock, so its window ends now and so does the axis.
 */
export function pinnedEndMs(asOf) {
  if (asOf == null || asOf === "") return null;
  const d = parseUtc(String(asOf));
  const ms = d ? d.getTime() : NaN;
  return Number.isFinite(ms) && ms < Date.now() ? ms : null;
}

/**
 * #8577: the window a read cell with an `as_of` covers, as { windowStart, windowEnd } in UTC-epoch ms, or null for a read that ends now.
 * `hours` is the width the read answered for (the cell's own, or the hours a kept-history retry narrowed it to).
 */
export function readPinWindow(params, hours) {
  const h = Number(hours != null ? hours : params && params.hours);
  const end = params ? pinnedEndMs(params.as_of) : null;
  if (end == null || !isFinite(h) || h < 1) return null;
  return { windowStart: end - h * 3600000, windowEnd: end };
}

/**
 * #8577: a read's own sentence says "in the last 4 hours", which is true of a window that ends now and false of a pinned one. With a
 * pinned window the phrase names where the window ends ("in the 4 hours ending 11/9/26, 5:33 PM"). Text with no such phrase is
 * returned as it came.
 */
export function pinnedWindowText(text, win) {
  if (typeof text !== "string" || !win) return text;
  const end = new Date(win.windowEnd).toLocaleString(undefined, { dateStyle: "short", timeStyle: "short" });
  return text.replace(/\b(in|over|during|for) the last (\d+(?:\.\d+)? hours?(?:\(s\))?)/gi, (m, prep, span) => prep + " the " + span + " ending " + end);
}

/* #7386: the shortest axis a data start may produce (two points of the slowest, 15 minute, collector cadence), and the run-in
   left before the first collection (one fiftieth of the span) so the first marker is not cut by the plot edge. The same two
   numbers as PerformanceMonitor.Ui.ChartAxisStart, which the desktop charts use. */
const MIN_AXIS_SPAN_MS = 30 * 60000;
const AXIS_RUN_IN_DIVISOR = 50;

/**
 * #7386: where the X axis of a time chart starts, in UTC-epoch ms: the LATER of the picked start and the server's data start,
 * the first time the server was collected at all. The JS twin of ChartAxisStart.XStart. Returns the picked start when the data
 * start is missing (no claim), at or before the picked start, at or after the picked end (a window the server was not collected
 * in stays as picked), or when the axis it would give is shorter than 30 minutes. Otherwise the data start less its run-in,
 * never earlier than the picked start. The picked start is the floor, so a data start never widens a window.
 */
export function xStartMs(pickedStart, pickedEnd, dataStart) {
  if (typeof dataStart !== "number" || !isFinite(dataStart) || dataStart <= pickedStart || dataStart >= pickedEnd) return pickedStart;
  const start = Math.max(pickedStart, dataStart - Math.floor((pickedEnd - dataStart) / AXIS_RUN_IN_DIVISOR));
  return pickedEnd - start < MIN_AXIS_SPAN_MS ? pickedStart : start;
}

/* The server's data start for the server page on screen (UTC-epoch ms), or null. Set by the server page when its read answers
   and dropped when the page is left, so a chart on any other page, and a chart on a server whose read failed, keeps the picked range. */
let chartDataStartMs = null;

/** #7386: tell every line chart where the server on screen was first collected (ms), or null for no claim. */
export function setChartDataStart(ms) {
  chartDataStartMs = typeof ms === "number" && isFinite(ms) ? ms : null;
}

/** #7386: the data start the charts use, or null. */
export function chartDataStart() {
  return chartDataStartMs;
}

/**
 * #6359: the window a panel draws when it reads the WHOLE hours the grid ranked over (a row's History; see readTool's
 * `wholeWindow`): [end - hours, end], where end is the custom range's end (or now), not the exact pair the reader picked.
 * Without a custom range it is windowFromHours's window.
 */
export function wholeWindowFromHours(hours) {
  const h = Number(hours);
  if (!isFinite(h) || h < 1) return null;
  if (liveRange() && h === activeRange.hours) {
    const windowEnd = activeRange.asOf ? activeRange.endMs : Date.now();
    return { windowStart: windowEnd - h * 3600000, windowEnd };
  }
  return windowFromHours(hours);
}

/**
 * #6359: the sentence a History panel owes when the window it reads is wider than the range the reader picked, or null when
 * they are the same (a preset, or a range of whole hours). The grids rank over whole hours back from the end of the range, so
 * "Past 5 minutes" ranks over an hour; History reads that same window (readTool's `wholeWindow`), and says so here.
 */
export function widenedWindowNote(hours) {
  const range = liveRange();
  const h = Number(hours);
  if (!range || !isFinite(h) || h < 1 || h !== range.hours) return null;
  if (h * 3600000 - (range.endMs - range.startMs) < 60000) return null;
  const end = range.asOf ? range.endMs : Date.now();
  const at = (ms) => localTime(new Date(ms).toISOString());
  return (
    "This history covers the window the grid ranked over, " + at(end - h * 3600000) + " to " + (range.asOf ? at(end) : "now") +
    ", which is wider than the range you picked (" + at(range.startMs) + " to " + (range.asOf ? at(range.endMs) : "now") + ")."
  );
}

/* ─────────────────────────── value formatters ─────────────────────────── */

/* Axis tick labels (#6158). A chart's tick step is a nice 1, 2 or 5 times a power of ten, so on a small range it is 0.2 or
   0.5, and a formatter that rounds to whole numbers printed one label several times over ("1 ms, 1 ms, 0 ms, 0 ms").
   The chart passes each formatter { step } as a second argument; a formatter that gets one prints enough decimals that two
   ticks one step apart never read the same. Called without it (a tooltip, a table cell) a formatter reads as it always did.
   The second argument is checked to be that object, so `array.map(fmtMs)` (which passes an index) is unaffected. */
export function tickDecimals(step) {
  const s = Number(step);
  if (!isFinite(s) || s <= 0 || s >= 1) return 0;
  return Math.min(8, Math.ceil(-Math.log10(s) - 1e-9));
}
function stepOf(o) {
  return o && typeof o === "object" && isFinite(o.step) && o.step > 0 ? Number(o.step) : null;
}
/* The decimals a tick label needs: the step's own, in the unit the label is printed in (`per` source units to one shown unit). */
function placesFor(o, min = 0, per = 1) {
  const step = stepOf(o);
  return Math.max(min, step == null ? 0 : tickDecimals(step / per));
}
/* #7552: the decimals a figure keeps. An axis tick (it has a step) keeps only what the step needs, so a 100 step reads 0, 100, 200 and not 0.00, 100.00, 200.00;
   a tooltip or table cell (no step) keeps its `min` decimals. */
export function axisPlaces(o, min) {
  const step = stepOf(o);
  return step == null ? min : tickDecimals(step);
}
function fixed(n, places) {
  return n.toLocaleString(undefined, { minimumFractionDigits: places, maximumFractionDigits: places });
}
const stepArg = (o) => (stepOf(o) == null ? null : { step: stepOf(o) });

/* A bigint arrives as a digit string because it does not fit a JSON number. BigInt groups the digits and keeps every one of them,
   where Number() rounds above 2^53. */
export function groupDigits(v) {
  const s = String(v).trim();
  return /^-?\d+$/.test(s) ? BigInt(s).toLocaleString() : fmtInt(v);
}
export function fmtInt(v, o) {
  if (v == null) return "—";
  const n = Number(v);
  if (!isFinite(n)) return "—";
  const places = placesFor(o);
  return places > 0 ? fixed(n, places) : n.toLocaleString(undefined, { maximumFractionDigits: 0 });
}
/* An alert-history row's stored zero that is not a reading: the row's alert reports a state, not a measurement (the server's
   state_only, from AlertMetricClassifier.IsStateOnly: a resolution, Database State, Agent Not Running), so Alert History, the
   triage card and the notebook header show a dash for it rather than a number. A nonzero value on such a row is a real measurement
   and stays a number, and a measured row's 0 is a reading. One rule, so the surfaces never drift apart. */
export function isStateZero(a, key) {
  return a != null && a.state_only === true && Number(a[key]) === 0;
}
export function fmtNum(v, d = 1) {
  if (v == null) return "—";
  const n = Number(v);
  return isFinite(n) ? n.toLocaleString(undefined, { minimumFractionDigits: d, maximumFractionDigits: d }) : "—";
}
/* #13324: an average of reads per execution as the desktop's AverageReadsConverter shows it: no decimals from 10 up, two from 1 up, and below 1 two
   significant digits, so a fraction of a read never reads 0. A whole number is plain, and an axis tick keeps the places its step needs. */
export function fmtAverageReads(v, o) {
  if (v == null || !isFinite(Number(v))) return "—";
  const n = Number(v);
  if (stepOf(o) != null || Math.abs(n) >= 10 || Number.isInteger(n)) return fmtInt(n, o);
  return Math.abs(n) >= 1 ? fmtNum(n, 2) : fmtRate(n);
}
/* A per-hour rate to one decimal place, for the text beside the count it was made from. A positive rate that one
   decimal place would write as zero reads "<0.1", so a count that happened never sits beside a rate of none (#8532).
   Every other rate reads as fmtNum writes it, and a true 0 reads 0.0. */
export function fmtPerHour(v) {
  const text = fmtNum(v);
  return Number(v) > 0 && text === fmtNum(0) ? "<" + fmtNum(0.1) : text;
}
/* A per-second rate. From 1 up it reads as fmtNum does without padding (66, 1,234.57). Below 1 it keeps two
   significant digits (0.22, 0.0033, 0.000012), so a real rate never reads as 0: one deadlock in a 300 s collection
   is 0.0033 a second, and one count over a day-wide bucket is 0.000012. Only a true 0 reads 0. */
export function fmtRate(v) {
  if (v == null) return "—";
  const n = Number(v);
  if (!isFinite(n)) return "—";
  return Math.abs(n) >= 1 || n === 0
    ? n.toLocaleString(undefined, { maximumFractionDigits: 2 })
    : n.toLocaleString(undefined, { maximumSignificantDigits: 2 });
}
/* #13189: milliseconds of work per second of clock time. It stays in ms/sec (1,362 ms/sec, never 1.36 s), because it is a rate and not a length of time.
   A tick takes its decimals from the axis step, a tooltip reads as fmtRate. */
export function fmtMsPerSec(v, o) {
  if (v == null || !isFinite(Number(v))) return "—";
  return (stepOf(o) == null ? fmtRate(v) : fmtInt(v, o)) + " ms/sec";
}
export function fmtPct(v, o) {
  if (v == null) return "—";
  const n = Number(v);
  if (!isFinite(n)) return "—";
  const places = placesFor(o);
  if (places > 0) return fixed(n, places) + "%";
  /* #7945: a cell or tooltip percent under 1 keeps one significant digit (0.46 reads 0.5%, 0.04 reads 0.04%), so a small share never reads 0%. */
  if (stepOf(o) == null && n !== 0 && Math.abs(n) < 1) return n.toLocaleString(undefined, { maximumSignificantDigits: 1 }) + "%";
  return Math.round(n) + "%";
}
/* #7945: the value a cell or tooltip (no axis top, no step) picks its unit by. A value that rounds, at the decimals its unit prints (none in the
   base unit, one above it), up to the next unit's base would read as that base (999.6 ms as "1,000 ms", 59.96 s as "60.0 s", 1,023.6 MB as
   "1,024 MB"), so it is treated as the next unit and reads 1.0 s, 1.0 min or 1.0 GB. `bases` are the unit edges in the base unit, ascending.
   A call with a step keeps its own value: an axis label takes its unit from the axis's top tick. */
const MS_BASES = [1000, 60000, 3600000];
const BYTE_BASES = [1024, 1024 ** 2, 1024 ** 3, 1024 ** 4];
function cellBasis(n, o, bases) {
  const abs = Math.abs(n);
  if (stepOf(o) != null) return abs;
  let basis = abs;
  let per = 1;
  for (const base of bases) {
    if (basis < base && Number((abs / per).toFixed(per === 1 ? 0 : 1)) * per >= base) basis = base;
    per = base;
  }
  return basis;
}
export function fmtMs(v, o) {
  if (v == null) return "—";
  const n = Number(v);
  if (!isFinite(n)) return "—";
  /* #7586: an axis tick is printed in the unit of the axis's largest tick (o.axisMax), so one axis never reads "500 ms, 1.0 s, 1.5 s"; a
     tooltip or grid cell (no axisMax) picks the unit from its own value. */
  const top = axisTopOf(o);
  const basis = top == null ? cellBasis(n, o, MS_BASES) : top;
  /* #7726: a positive figure under 1 ms in a cell or tooltip (no axis step, no axis top) is printed in whole microseconds, so a query that
     ran a million times at 0.03 ms reads "32 µs" and not "0 ms". Exactly 0 stays "0 ms". An axis tick keeps its decimals of ms. */
  if (top == null && stepOf(o) == null && n > 0 && n < 1) {
    const us = Math.max(1, Math.round(n * 1000));
    if (us < 1000) return us.toLocaleString(undefined, { maximumFractionDigits: 0 }) + " µs";
  }
  if (basis < 1000) return fmtInt(n, stepArg(o)) + " ms";
  const per = basis < 60000 ? 1000 : basis < 3600000 ? 60000 : 3600000;
  const unit = per === 1000 ? " s" : per === 60000 ? " min" : " h";
  if (top != null && n === 0) return "0" + unit;
  return fmtNum(n / per, placesFor(o, top == null ? 1 : wholeStepMin(o, per), per)) + unit;
}
/* A number as a chart prints it: up to two decimals, no padding, grouped (1,234.57), and as many decimals as the tick step needs when it is
   finer than that (a 0.002 step prints 0.002, 0.004, not 0, 0, 0 or 0.01 on the wrong gridline, #7587). Without a step (a tooltip) it is the
   old two-place rounding, except that a small value keeps two significant digits (0.0042) so a real rate in a tooltip never reads 0. */
export function fmtPlain(v, o) {
  const n = Number(v);
  if (!isFinite(n)) return String(n);
  if (stepOf(o) == null && n !== 0 && Math.abs(n) < 0.1) return n.toLocaleString(undefined, { maximumSignificantDigits: 2 });
  return n.toLocaleString(undefined, { maximumFractionDigits: Math.max(2, placesFor(o)) });
}
export function fmtMb(v, o) {
  if (v == null) return "—";
  const n = Number(v);
  if (!isFinite(n)) return "—";
  /* #7555: an axis tick is printed in the unit of the axis's largest tick (o.axisMax), so one axis never reads "512 MB, 1.0 GB". */
  const top = axisTopOf(o);
  const basis = top != null ? top : n < 0 ? n : cellBasis(n, o, [1024]);
  if (basis < 1024) return fmtInt(n, stepArg(o)) + " MB";
  return top != null && n === 0 ? "0 GB" : fmtNum(n / 1024, placesFor(o, wholeStepMin(o, 1024), 1024)) + " GB";
}
/* #7555: the largest tick of the axis a label belongs to, which axisTickLabels hands each formatter as o.axisMax. Null for a tooltip or a
   grid cell (no options, or the index `array.map` passes), which keep choosing a unit by their own value. */
function axisTopOf(o) {
  return o && typeof o === "object" && isFinite(o.axisMax) ? Math.abs(Number(o.axisMax)) : null;
}
/* #7488: the decimals a stepped-up axis label keeps at least. A tick step that is a whole number of the larger unit (20 GB) prints "20 GB";
   a step that is not (a 10,000 MB step is 9.77 GB) keeps one decimal, as a tooltip or table cell does. */
function wholeStepMin(o, per) {
  const step = stepOf(o);
  return step != null && Number.isInteger(Number((step / per).toPrecision(12))) ? 0 : 1;
}
/* A size in `unit` (kb, mb, gb or tb, any case) stepped up to the unit that keeps it under 1,024, written "MB", "GB": the
   same rule fmtMb applies, so 80,000 MB reads "78.1 GB" and never a cut-off "80,000.0 mb". Null when `unit` is not a size. */
const SIZE_UNITS = ["KB", "MB", "GB", "TB"];
export function fmtSize(v, unit, o) {
  const at = SIZE_UNITS.indexOf(String(unit == null ? "" : unit).toUpperCase());
  if (at < 0) return null;
  if (v == null) return "—";
  const n = Number(v);
  if (!isFinite(n)) return "—";
  /* #7555: on an axis the unit comes from the largest tick, so every label reads in one unit; otherwise from the value itself. */
  const top = axisTopOf(o);
  let basis = top == null ? Math.abs(n) : top;
  let i = at;
  let per = 1;
  while (basis >= 1024 && i < SIZE_UNITS.length - 1) {
    basis /= 1024;
    per *= 1024;
    i++;
  }
  if (top != null && n === 0 && i > at) return "0 " + SIZE_UNITS[i];
  const value = n / per;
  /* A tooltip or table cell keeps one decimal, as every composed value does; an axis tick prints as many as its step needs. */
  const places = stepOf(o) == null ? 1 : placesFor(o, i > at ? wholeStepMin(o, per) : 0, per);
  return fixed(value, places) + " " + SIZE_UNITS[i];
}
/* #7488: how many of a size axis's own units one step-up unit holds, for an axis whose largest value is `max` in `unit` (kb, mb, gb or tb):
   1 while the labels stay in `unit` (max under 1,024), 1024 once they print in the next unit up (60,000 MB reads GB), and so on, the
   same ladder fmtSize and fmtMb climb. The chart picks its ticks in that larger unit so the labels land on round numbers there
   (20 GB, 40 GB) and not on round numbers of the smaller one (58.6 GB). 1 for a unit that is not a size. */
export function sizeAxisPer(unit, max) {
  /* #7586: "ms" is a duration whose labels (fmtMs) climb ms, s, min and h on the same top-tick rule. */
  if (String(unit == null ? "" : unit).toLowerCase() === "ms") {
    const t = Math.abs(Number(max));
    return !isFinite(t) || t < 1000 ? 1 : t < 60000 ? 1000 : t < 3600000 ? 60000 : 3600000;
  }
  /* #7555: "bytes" is a count of bytes, whose labels (fmtBytes) climb B, KB, MB, GB and stop there. */
  if (String(unit == null ? "" : unit).toLowerCase() === "bytes") {
    const t = Math.abs(Number(max));
    let p = 1;
    while (isFinite(t) && t / p >= 1024 && p < 1024 ** 4) p *= 1024;
    return p;
  }
  let i = SIZE_UNITS.indexOf(String(unit == null ? "" : unit).toUpperCase());
  const top = Math.abs(Number(max));
  if (i < 0 || !isFinite(top)) return 1;
  let per = 1;
  while (top / per >= 1024 && i < SIZE_UNITS.length - 1) {
    per *= 1024;
    i++;
  }
  return per;
}
/* A byte count in human units (B to TB, 1024-based). A null is the dash, never 0 bytes: 0 is a real answer. The table sorts
   a column on the raw number, so "900 KB" sorts below "2.0 MB" whatever the text says. */
export function fmtBytes(v, o) {
  if (v == null) return "—";
  const n = Number(v);
  if (!isFinite(n)) return "—";
  /* #7555: an axis tick (o.axisMax, the largest tick) prints in the axis's one unit, with the decimals its step needs. A cell or tooltip,
     called without options, keeps one decimal in the unit that fits its own value. */
  const top = axisTopOf(o);
  const basis = top == null ? cellBasis(n, o, BYTE_BASES) : top;
  if (basis < 1024) return fmtInt(n, stepArg(o)) + " B";
  const at = basis < 1024 * 1024 ? 1 : basis < 1024 ** 3 ? 2 : basis < 1024 ** 4 ? 3 : 4;
  const per = Math.pow(1024, at);
  const unit = ["B", "KB", "MB", "GB", "TB"][at];
  if (top != null && n === 0) return "0 " + unit;
  return (stepOf(o) == null ? fmtNum(n / per, 1) : fixed(n / per, placesFor(o, wholeStepMin(o, per), per))) + " " + unit;
}
/* A size given in megabytes, written in the unit that fits it (#7410, #7564): a table that holds 140 KB read "0 MB" under fmtMb, which
   prints whole megabytes. From 1 MB up it steps through fmtBytes (1.5 MB, 2.0 GB). Under 1 MB it stays in MB and prints as many decimals
   as the input has, up to six: a service that rounded an index of 456 KB to 0.45 MB sends 0.45, and 0.45 MB x 1,048,576 is "460.8 KB",
   digits nobody measured. Where the reply has the bytes, use the "bytes" format instead. A zero reads "0 MB" and never "0 B": a rounded
   MB of 0 stands for any size under about half the input's last place (16 KB rounds to 0 at either precision), and "0 B" would claim
   an empty object. Null is the dash. */
export function fmtMbFit(v) {
  if (v == null) return "—";
  const n = Number(v);
  if (!isFinite(n)) return "—";
  if (Math.abs(n) >= 1) return fmtBytes(n * 1024 * 1024);
  const places = n.toFixed(6).replace(/0+$/, "").replace(/\.$/, "").split(".")[1];
  return fmtNum(n, places ? places.length : 0) + " MB";
}
export function fmtText(v) {
  return v == null || v === "" ? "—" : String(v);
}
/* #7676: sys.dm_exec_query_resource_semaphores keeps two semaphores per pool: id 0 serves ordinary grants and id 1 serves
   small queries (RESOURCE_SEMAPHORE_SMALL_QUERY waits). The Memory tab's semaphore panels show the name, not the bare id. */
export function fmtSemaphore(v) {
  if (v == null || v === "") return "—";
  const n = Number(v);
  if (n === 0) return "Regular";
  if (n === 1) return "Small query";
  return String(v);
}
/** A planned change window's hold on an investigation request (held_by, #9485), "—" when none stands. A hold outlasts its window's end
    until an alert or a cleared window releases it, so a past end is worded as past. */
export function fmtHeld(held) {
  if (!held || typeof held !== "object" || held.released_at) return "—";
  const ends = parseUtc(held.ends_at);
  return (ends && ends.getTime() <= Date.now() ? "Held by a change window that ended " : "Held until ") + localTime(held.ends_at) + ": " + fmtText(held.reason);
}
/** #7416: one casing for one status word. The services write some status words in lowercase for an MCP client ("ok", "gaps", "unavailable")
    and others in capitals ("OK"), so two tiles side by side spelled the same word two ways. "ok" is "OK", any other lowercase word
    starts with a capital, and a word the service already capitalised is left as it is. */
export function fmtStatusWord(v) {
  if (typeof v !== "string" || !v.trim()) return fmtText(v);
  const word = v.trim();
  if (word.toLowerCase() === "ok") return "OK";
  return /^[a-z][a-z_ ]*$/.test(word) ? word[0].toUpperCase() + word.slice(1).replace(/_/g, " ") : word;
}
/** #12805: an alert row's Value or Threshold with the unit the desktop apps show: the reply's own text (AlertMetricClassifier), else one decimal. */
export function alertValueText(a, key, bare) {
  const text = a[key + "_text"];
  if (typeof text === "string" && text) return text;
  return isStateZero(a, key) ? "—" : bare ? bare(a[key]) : fmtNum(a[key], 1);
}
export function fmtBool(v) {
  return v === true ? "yes" : v === false ? "no" : "—";
}

/** Named formatters a panel descriptor can reference (the #1563-friendly, string-keyed registry). */
export const FORMATTERS = {
  int: fmtInt,
  /* #7552: an identifier (a process id, a query id) is a name and not a quantity: no thousands separator, so it can be copied into pg_terminate_backend or sp_query_store_force_plan. */
  id: (v) => (v == null || v === "" ? "—" : String(v)),
  /* #7729: a whole value prints without the decimal (1, 309, 2,485), a fractional one keeps its one place (1.5). A value that rounds to a whole
     at one place counts as whole, so 309.04 reads 309 and never 309.0. An axis tick (it has a step) keeps the places its step needs. */
  num1: (v, o) => {
    const n = Number(v);
    return fmtNum(v, stepOf(o) == null && isFinite(n) && Number(n.toFixed(1)) % 1 === 0 ? 0 : axisPlaces(o, 1));
  },
  num2: (v, o) => fmtNum(v, axisPlaces(o, 2)),
  /* #13834: an average as num1 writes it, but one that is not 0 and would read so is "<0.1". */
  avgcount: (v, o) => (stepOf(o) == null && Number(v) > 0 && Number(v) < 0.05 ? fmtPerHour(v) : FORMATTERS.num1(v, o)),
  /* #13856: two places, but a value that is not 0 and would read so is "<0.01". */
  small2: (v, o) => (stepOf(o) == null && Number(v) > 0 && Number(v) < 0.005 ? "<" + fmtNum(0.01, 2) : FORMATTERS.num2(v, o)),
  avgreads: fmtAverageReads,
  rate: fmtRate,
  pct: fmtPct,
  ms: fmtMs,
  mspersec: fmtMsPerSec,
  mb: fmtMb,
  bytes: fmtBytes,
  mbfit: fmtMbFit,
  /* #13855: an elapsed time ("dd hh:mm:ss.fff") with a day count of one or more gets its unit; other text is drawn as it is. */
  elapsed: (v) => {
    const m = /^(\d+) +(\d\d:\d\d:\d\d)/.exec(v || "");
    return m && Number(m[1]) > 0 ? Number(m[1]) + " d " + m[2] : v || "\u2014";
  },
  time: localTime,
  reltime: relTime,
  bool: fmtBool,
  semaphore: fmtSemaphore,
  held: fmtHeld,
  text: fmtText,
  status: fmtStatusWord,
};

export function applyFormat(name, value, opts) {
  const f = (name && FORMATTERS[name]) || FORMATTERS.text;
  return f(value, opts);
}

/* ─────────────────────────── band / severity classes ─────────────────────────── */

/* The band vocabulary on the wire is ONE spelling — the PascalCase enum token (HealthSeverity / FleetHealthBand /
   DailyHealthBand: Healthy, Warning, Critical, Unknown, Offline, NoData) — and the CSS classes below are keyed on it.
   #3653 (one vocabulary) made every MCP band spell it that way; this map is the belt to that brace: a class
   builder that compares strings case-insensitively, so a band that arrives as "warning" or "WARNING" from a
   surface the census does not sweep still colours, instead of silently producing a class no rule matches.
   Anything outside the vocabulary passes through unchanged (a caller that maps "No Data" itself keeps working). */
const CANONICAL_BANDS = ["Healthy", "Warning", "Critical", "Unknown", "Offline", "NoData"];
export function canonicalBand(band) {
  if (band == null || band === "") return "Unknown";
  const wanted = String(band).toLowerCase();
  return CANONICAL_BANDS.find((b) => b.toLowerCase() === wanted) || String(band);
}
/** CSS class for a fleet band ("Healthy"/"Warning"/"Critical"/"Offline") — colors live in CSS. */
export function bandClass(band) {
  return "band-" + canonicalBand(band);
}
/** CSS class for a per-metric severity ("Unknown"/"Healthy"/"Warning"/"Critical"). */
export function sevClass(sev) {
  return "sev-" + canonicalBand(sev);
}

/* ─────────────────────────── object access ─────────────────────────── */

/** Read a possibly-dotted path out of an object; undefined-safe. */
export function getPath(obj, path) {
  if (obj == null || !path) return undefined;
  if (!path.includes(".")) return obj[path];
  return path.split(".").reduce((o, k) => (o == null ? undefined : o[k]), obj);
}

/* ─────────────────────────── API fetch ─────────────────────────── */

/** Build a query string from a params object, skipping null/undefined/empty values. An array is written as repeated keys
 *  (`database_name=A&database_name=B`), one encodeURIComponent per item, and as nothing at all when it is empty (#5245):
 *  a name that holds a comma, a bracket or a space is one key holding exactly that name, never several. Its items are
 *  written as given, with no trim and no dropping, so a value the server cannot use is refused there instead of being
 *  read as "all". An array used to serialize as ONE comma-joined value, and no caller passed one before this. */
export function buildQuery(params) {
  if (!params) return "";
  const parts = [];
  for (const [k, v] of Object.entries(params)) {
    if (Array.isArray(v)) {
      for (const item of v) parts.push(encodeURIComponent(k) + "=" + encodeURIComponent(item));
      continue;
    }
    if (v == null || v === "") continue;
    parts.push(encodeURIComponent(k) + "=" + encodeURIComponent(v));
  }
  return parts.length ? "?" + parts.join("&") : "";
}

/* In-flight read counter (#4191, per page since #6793): every apiGet/readTool call counts itself while its fetch is outstanding, so
   the poll loop (app.js refresh()) can tell whether the page it is about to re-render has already settled
   before firing a whole new set of the same reads on top of it. apiSendRead (a read that must travel as a POST,
   the composed-panel run) IS counted, so a slow panel holds the poll off and the refresh back-off measures it.
   apiGetFleet IS counted too (each caller counts its own wait on the shared request), so a render whose reads are
   fleet reads is timed for as long as it ran. apiSend is deliberately NOT counted: a mutation is not a "page read"
   a poll tick should wait out. */
let pageReads = { n: 0 };

/* The page scope (#6793). Reads are counted per page, not globally: a read counts itself on the scope that was current
   when it started and gives the count back on that same scope. beginPageScope() runs when the user goes to another page.
   It aborts the reads of the page being left through the hooks the page modules registered with onPageLeave, and it opens
   a fresh count, so a read of the page left (one that has no signal, or one that has not yet ended after its abort) never
   holds the next page's poll, Refresh button, tab-return refresh or render-time back-off. A poll or Refresh re-render of
   the same page does not call it: that page aborts its own older load, as before. One exception: readWithinKeptHistory's retry
   starts after an await, so it counts on the scope current at the retry. A read with no signal that is refused for its window
   while the user leaves holds the new page for that one round trip. */
const pageLeaveHooks = [];

/** Register what a page module aborts when the user goes to another page (its module-level AbortControllers). */
export function onPageLeave(fn) {
  pageLeaveHooks.push(fn);
}

/** Leave the current page: abort its reads and start a fresh read count for the next one. See the scope comment above. */
export function beginPageScope() {
  for (const fn of pageLeaveHooks) fn();
  pageReads = { n: 0 };
}

/* How many red error strips the page has drawn since it loaded (errorStrip counts each one). The page scheduler compares it before
   and after a render, so the footer's "Updated" time moves only when the render ended without a red strip. It is counted where
   the strip is drawn, not where a read fails: a read refused for a window wider than it takes (readWithinKeptHistory) is asked
   again for the widest window, and a retry that answers draws data and a notice, so that first refusal is no fault of the page.
   readErrorStrip turns the same refusal into a notice and does not call errorStrip. Aborted reads and a signed-out session
   draw no strip and never count. */
let readErrors = 0;

/** The running count of red error strips drawn — see the counter comment above. */
export function readErrorCount() {
  return readErrors;
}

/** True while at least one apiGet/readTool call is outstanding — see the counter comment above. */
export function hasInFlightReads() {
  return pageReads.n > 0;
}

/* ─────────────────────────── front door (#6840) ───────────────────────────
   A front door fronts several Darling stores. The page then works inside ONE store at a time: every /api/* request
   carries X-Darling-Store naming it, and every link to a store-local id carries #/s/{store}/ so a bookmark or a pasted link
   opens in the same store. With no front door (frontDoor() false) none of this runs: no header, no prefix, and every request
   and link is exactly what it was before. */
const STORE_HEADER = "X-Darling-Store";
const STORE_HASH_PREFIX = "#/s/";
let frontDoorOn = false;
let pickedStore = null;

/** True when /api/session said front_door: true (app.js sets it once, at start). */
export function frontDoor() {
  return frontDoorOn;
}

export function setFrontDoor(on) {
  frontDoorOn = on === true;
}

/** The store the page is working in, or null when none is picked (or there is no front door). */
export function currentStore() {
  return frontDoorOn ? pickedStore : null;
}

export function setStore(name) {
  pickedStore = typeof name === "string" && name !== "" ? name : null;
}

/** `hash` ("#/server/x") with #/s/{store}/ in front of its route. With no store, or no front door and no explicit store, it
    comes back unchanged. `store` defaults to the current one. */
export function storeHash(hash, store) {
  const s = store != null && store !== "" ? store : currentStore();
  const h = String(hash == null ? "" : hash);
  if (!s || !h.startsWith("#/")) return h;
  return STORE_HASH_PREFIX + encodeURIComponent(s) + "/" + h.slice(2);
}

/** Splits a location hash into the store it names and the route after it: "#/s/use1/server/x" gives { store: "use1",
    hash: "#/server/x" }. A hash with no #/s/ prefix gives store null and the hash as it came. */
export function splitStoreHash(hash) {
  const h = String(hash == null ? "" : hash);
  if (!h.startsWith(STORE_HASH_PREFIX)) return { store: null, hash: h };
  const rest = h.slice(STORE_HASH_PREFIX.length);
  const slash = rest.indexOf("/");
  const name = slash < 0 ? rest : rest.slice(0, slash);
  let store = null;
  try {
    store = decodeURIComponent(name);
  } catch {
    store = null;
  }
  if (store === null || store === "") return { store: null, hash: h };
  const route = slash < 0 ? "" : rest.slice(slash + 1);
  return { store, hash: route === "" ? "#/fleet" : "#/" + route };
}

/** The route part of location.hash: the same text with any #/s/{store}/ prefix taken off, for code that reads the hash. */
export function routeHash() {
  const raw = typeof location !== "undefined" && location && typeof location.hash === "string" ? location.hash : "";
  return splitStoreHash(raw).hash;
}

/** Headers for a request to /api/*: `headers` plus X-Darling-Store when the front door is on and a store is picked (or
    `store` is given). Without a front door it returns `headers` itself, so a request is byte-for-byte what it was. */
export function storeHeaders(headers, store) {
  if (!frontDoorOn) return headers;
  const s = store != null && store !== "" ? store : pickedStore;
  if (!s) return headers;
  return { ...headers, [STORE_HEADER]: s };
}

/** The text for a request that got no answer at all (the service is down, the address is wrong, the network dropped).
    The browser's own words ("Failed to fetch") go in parentheses, since they say nothing about what to do next. */
export function networkErrorText(e) {
  const reason = e && e.message ? e.message : String(e);
  return "Could not reach the Darling service (" + reason + "). Check that the service is running and that you can open this address, then reload.";
}

/**
 * GET a same-origin API path and classify the response into one of four kinds, mirroring the service's
 * response shapes (DarlingWebEndpoints):
 *   { kind: "data",  data }                 — a data object/array (HTTP 200 JSON passthrough)
 *   { kind: "empty", status, message, ... } — the {status,message[,hints]} empty envelope (HTTP 200)
 *   { kind: "error", message, status }      — { "error": ... } (HTTP 400/500) or a transport failure
 *   { kind: "auth",  message, login }       — the session is gone (#4187); see classifyResponse
 * `signal` (#4191) is an optional AbortSignal for a superseded render's reads — see panels.js's setPanelSignal
 * and server.js's redrawPanels, which own creating and aborting it. A caller with no render to supersede (the
 * sidebar, the view list) simply omits it, exactly as before.
 */
export async function apiGet(path, signal) {
  const scope = pageReads;
  scope.n++;
  try {
    /* #11444: the guard covers the fetch and the one read of the body, so an abort that lands after the headers arrive
       (resp.text() rejects with AbortError) returns "aborted" rather than rejecting out of apiGet. Classifying the body
       already read stays outside it: a throw from a session-expired listener is not a network failure and is not reported as one. */
    let resp;
    let raw;
    try {
      resp = await fetch(path, { headers: storeHeaders({ Accept: "application/json" }), signal });
      raw = await resp.text();
    } catch (e) {
      if (e && e.name === "AbortError") return { kind: "aborted" };
      return { kind: "error", message: networkErrorText(e) };
    }
    return await classifyResponse({ ok: resp.ok, status: resp.status, url: resp.url, text: async () => raw, retryAfter: retryAfterOf(resp) });
  } finally {
    scope.n--;
  }
}

/* The /api/read/ requests in flight right now, by path - see apiGetJoined. */
const joinedReads = new Map();

/* #11848: the three duration trends a Queries tab chart and the time-slicer strip over its Top card both read (#7941). A lazy card (lazy-panels.js)
   loads after the chart answered, so the join above, which lasts only while a read is in flight, no longer meets them. These reads keep their
   answer for the rest of the pass that asked: `passReads` holds it per pass signal (the batch's abort signal, a new one each build), by the same
   key as joinedReads. A later caller of the same pass with the same path takes it without a request; a new pass has a new signal and reads
   again, so nothing is shared across polls or range changes. Only a successful answer is kept, so a failed read is asked again. */
const PASS_SHARED_READS = new Set(["get_query_duration_trend", "get_procedure_duration_trend", "get_query_store_duration_trend"]);
const passReads = new WeakMap();

/* #8452: the page's read gate. A browser opens about six connections to one origin over HTTP/1.1, so long reads sent all at once
   would hold them and queue the page's own ping, store size and alert badge. The gate keeps at most GATED_READ_CAP long reads in
   flight per page. The rest wait in the order asked, and one whose caller aborts while it waits is dropped without a request. Over
   HTTP/2 one connection carries every request, so there the gate only limits how many run side by side. The server's own long-read
   limit is per store, across every visitor; this one is the page's share of it.
   These are the Queries tab's four Query Store reads, one per panel. They take the combined cap only (#11970), so a panel in view
   does not wait for another panel's read while a slot is free. */
const HEAVY_PAGE_READS = new Set(["get_query_store_clutter", "get_query_store_regressions", "get_query_heatmap", "get_plan_corrections"]);
/* #8554: the tighter cap inside the gate, for reads a caller marks `options.heavy` (readTool), such as the Overview's 24 h trends,
   baseline and daily summary. Cold, they scan enough that four at once share the store's disk and CPU and hold each other back, so
   they go two at a time, in the order asked. */
const HEAVY_READ_CAP = 2;
/* #8632, #8681: the Queries tab's other data reads. Every data read the tab makes goes through the gate, under one cap on the connections
   the gate holds, GATED_READ_CAP. It stays below the six a browser opens, for the page's own reads. A read marked
   `options.heavy` also counts against HEAVY_READ_CAP, and one that is next in line but not allowed yet does not hold back one behind it
   that is.
   #11999: the cap is five, the Queries tab's five long Query Store reads (top, clutter, regressions, heatmap, plan corrections) asked together, which
   leaves one of the six connections for the page's short reads (ping, store size, alert badge) while no sidebar fleet read is out. The sidebar's fleet
   reads go outside this gate: while one is out, all six can be busy and the short reads wait for the first to end. */
const LONG_TAB_READS = new Set(["get_query_duration_trend", "get_procedure_duration_trend", "get_query_store_duration_trend", "get_active_queries", "get_query_store_top"]);
const LONG_TOP_READS = new Set(["get_top_queries_by_cpu", "get_top_procedures_by_cpu"]);
const GATED_READ_CAP = 5;
let heavyInFlight = 0;
let gatedInFlight = 0;
const gateWaiting = [];

/** True for the Queries tab's four Query Store reads, which go through the read gate under its combined cap (#8452, #11970). */
export function isHeavyPageRead(tool) {
  return HEAVY_PAGE_READS.has(tool);
}

/** True for one of the Queries tab's other data reads (#8632, #8681), which go through the gate beside the Query Store ones: the three duration
 *  trends, the active-query snapshots, the Query Store top list, and the two top lists when asked at detail=full (the CPU tab's plain
 *  top list is small and goes at once). */
export function isLongTabRead(tool, params) {
  return LONG_TAB_READS.has(tool) || (LONG_TOP_READS.has(tool) && !!params && params.detail === "full");
}

const canTakeGateSlot = (heavy) => gatedInFlight < GATED_READ_CAP && (!heavy || heavyInFlight < HEAVY_READ_CAP);

function grantGateSlot(heavy) {
  gatedInFlight++;
  if (heavy) heavyInFlight++;
}

/* Resolves true when a slot is this request's, in the order asked, or false if `signal` aborted while it waited. */
function takeGateSlot(signal, heavy) {
  /* A read that can take a slot now goes at once unless a waiter ahead of it could take one too: waiters held back only by the heavy cap
     (four `options.heavy` reads asked first leave two waiting) do not hold back a read with a free slot and room under its own cap. */
  if (canTakeGateSlot(heavy) && !gateWaiting.some((w) => canTakeGateSlot(w.heavy))) {
    grantGateSlot(heavy);
    return Promise.resolve(true);
  }
  return new Promise((resolve) => {
    const waiter = { resolve, heavy };
    gateWaiting.push(waiter);
    if (signal) {
      signal.addEventListener("abort", () => {
        const i = gateWaiting.indexOf(waiter);
        if (i >= 0) {
          gateWaiting.splice(i, 1);
          resolve(false);
        }
      }, { once: true });
    }
  });
}

function releaseGateSlot(heavy) {
  gatedInFlight--;
  if (heavy) heavyInFlight--;
  for (let i = 0; i < gateWaiting.length && gatedInFlight < GATED_READ_CAP; ) {
    const waiter = gateWaiting[i];
    if (canTakeGateSlot(waiter.heavy)) {
      gateWaiting.splice(i, 1);
      grantGateSlot(waiter.heavy);
      waiter.resolve(true);
    } else {
      i++;
    }
  }
}

/* fetchBody for a gated read: the request is sent when a slot is free and the slot is given back when the body has landed.
   `gate` is "heavy" or "long". */
async function gatedFetchBody(path, signal, gate) {
  const heavy = gate === "heavy";
  if (!(await takeGateSlot(signal, heavy))) return { aborted: true };
  try {
    return await fetchBody(path, signal);
  } finally {
    releaseGateSlot(heavy);
  }
}

/**
 * apiGet for a tool read, with ONE request shared by every caller that asks for the same path while it is in flight
 * (#5489, the apiGetFleet idea for the tool reads). The Wait Stats tab asked for get_spinlock_stats twice in one load:
 * the Spinlock Stats grid, and the Spinlock Trend picker that lists the same top spinlocks (the latch pair did the
 * same). At 7 days on a large store that read took 3.0 s and 5.7 s, so the page paid for it twice. The second caller
 * of a load now joins the first's request instead of sending its own.
 *
 * Nothing outlives the response: a caller that starts after it landed sends a fresh request, so no page renders an
 * older answer than it would have. Each caller classifies (so parses) the shared body for itself, so every panel owns
 * the rows it was handed. A caller's `signal` (#4191) cancels only that caller: it gets { kind: "aborted" } at once,
 * and the request itself is cancelled only when no caller is left waiting on it. A `gate` ("heavy" for a read
 * marked `options.heavy`, #8554, or "long" for isHeavyPageRead and isLongTabRead, #8452 and #8632) sends the read through the read gate above, once per joined request rather than once per caller. `passShare` (#11848, PASS_SHARED_READS) also keeps the
 * successful answer for the caller's signal, so a caller of the same pass that asks after it landed takes it instead of sending the read again.
 */
export async function apiGetJoined(path, signal, gate, passShare) {
  if (signal && signal.aborted) return { kind: "aborted" };
  const scope = pageReads;
  scope.n++;
  let entry = null;
  let onAbort = null;
  /* The same path in two stores is two reads (#6840): the key carries the store the request will name. */
  const key = frontDoorOn && pickedStore ? pickedStore + "\n" + path : path;
  const kept = passShare && signal ? passReads.get(signal) : null;
  try {
    let shared = kept ? kept.get(key) : null;
    if (!shared) {
      entry = joinedReads.get(key);
      if (!entry) {
        const controller = new AbortController();
        const joined = { controller, waiters: 0, body: null };
        joined.body = (gate ? gatedFetchBody(path, controller.signal, gate) : fetchBody(path, controller.signal)).finally(() => {
          if (joinedReads.get(key) === joined) joinedReads.delete(key);
        });
        joinedReads.set(key, joined);
        entry = joined;
      }

      entry.waiters++;
      const cancelled = new Promise((resolve) => {
        if (!signal) return;
        onAbort = () => resolve(null);
        signal.addEventListener("abort", onAbort, { once: true });
      });
      shared = await Promise.race([entry.body, cancelled]);
      if (!shared || shared.aborted) return { kind: "aborted" };
      if (passShare && signal && shared.ok && !signal.aborted) {
        let mine = passReads.get(signal);
        if (!mine) passReads.set(signal, (mine = new Map()));
        mine.set(key, shared);
      }
    }
    if (shared.transportError) return { kind: "error", message: shared.transportError };
    /* #7945: the answer's url rides along so a failure with no message of its own can name the path (noMessageText). */
    return await classifyResponse({ ok: shared.ok, status: shared.status, url: shared.url, text: async () => shared.raw, retryAfter: shared.retryAfter });
  } finally {
    if (signal && onAbort) signal.removeEventListener("abort", onAbort);
    if (entry) {
      entry.waiters--;
      if (entry.waiters === 0 && joinedReads.get(key) === entry) {
        /* Nobody is waiting: stop the fetch, and let the next caller start a fresh one. */
        joinedReads.delete(key);
        entry.controller.abort();
      }
    }
    scope.n--;
  }
}

/* The /api/fleet requests in flight, one per store (one key without a front door), each shared by every caller that asks
   while it is in flight — see apiGetFleet. */
const fleetRequests = new Map();

/**
 * GET /api/fleet, classified exactly like apiGet, with ONE request shared by every caller that asks while it is
 * in flight (#3895). The 60s poll re-renders the sidebar and the current page in one synchronous pass, and the
 * sidebar, the fleet page, the server page and a saved view each read the fleet roll-up — the store's widest
 * read — so every visible tab computed the whole overview twice a minute. The second caller of a tick now joins
 * the first's request instead of sending its own.
 *
 * Nothing outlives the response, except the one case apiGetFleetShell keeps for the poll (#8633): a caller that
 * starts after it has landed sends a fresh request, exactly as before, so no page renders an older roll-up than it
 * would have — only the duplicate is gone. And each caller classifies (so parses) the shared body for itself, so
 * every page still owns the cards it was handed.
 */
export async function apiGetFleet(store) {
  return readFleet(store, false);
}

/* #8633: the request the shell's sidebar sent for each store on its last refresh, kept after it lands for the page's own
   poll re-render to take (once), with the time it started. See apiGetFleetShell. */
const shellFleets = new Map();

/* How old the sidebar's kept roll-up may be when the page's poll takes it. The page's re-render trails the sidebar's
   refresh by the length of its last render (its next poll is counted from where that render settled, the sidebar's from
   where its refresh started), a few seconds on a store that answers quickly. A page that trails further reads for itself. */
const SHELL_FLEET_SHARE_MS = 20000;

/* Whether the page render in progress is the poll's (or the Refresh button's) re-render of the page already on screen, as
   against a navigation. app.js sets it from the render's start to its settle. */
let pollRender = false;
export function setPollRender(on) {
  pollRender = on === true;
}

/**
 * The shell's own fleet read (the sidebar, one per store). Same request, same sharing as apiGetFleet, and the request is
 * kept for the page. The page's poll re-render starts about two seconds after the shell's refresh: its next poll is
 * counted from where its last render settled, the shell's from where its refresh began, so the two never meet in the
 * same synchronous pass and the page sent the store a second roll-up a moment after the first landed (#8633, the idle
 * Fleet Overview behind three stores read it six times a minute).
 *
 * The page's poll render takes the kept request ONCE, and only while it is no older than SHELL_FLEET_SHARE_MS: the next
 * poll (a 15 second page interval, say) reads for itself. A read that is not a poll's, a navigation or an action on the
 * page, never takes it, so it never gets a roll-up older than its own request, the #3895 rule. A read that failed is not kept.
 */
export async function apiGetFleetShell(store) {
  return readFleet(store, true);
}

/* #11998: the shell's fleet reads (one per store, the sidebar's) are not the page's reads, so they are not in the page's read count: a page
   settles when its own reads end, however long the sidebar's slowest store takes. The page's own fleet read (apiGetFleet, which may join
   the shell's request) still counts. */

/* #11998: a browser opens six connections to one origin over HTTP/1.1. The sidebar sends one fleet read per store at once, so three stores hold
   three of the six, and with a page's own three reads (Store Health sends three at open) none is left for the alert badge, the store size and the
   ping, which then wait for the first read to end. At most SHELL_FLEET_CAP of the sidebar's fleet reads are in flight; the rest wait in the order asked. */
const SHELL_FLEET_CAP = 2;
let shellFleetInFlight = 0;
const shellFleetWaiting = [];

/* A request that waits for a slot can be sent at once, past the cap, by sendNow (#11998): a page's own read of that store joins the request,
   and it must not wait behind two other stores' reads before its own is sent. That request never took a slot, so it frees none. */
function withShellFleetSlot(send) {
  const entry = {};
  const run = (async () => {
    let tookSlot = true;
    if (shellFleetInFlight >= SHELL_FLEET_CAP) tookSlot = await new Promise((resolve) => { entry.go = resolve; shellFleetWaiting.push(entry); });
    else shellFleetInFlight++;
    try {
      return await send();
    } finally {
      if (tookSlot) {
        const next = shellFleetWaiting.shift();
        if (next) next.go(true);
        else shellFleetInFlight--;
      }
    }
  })();
  run.sendNow = () => {
    const at = shellFleetWaiting.indexOf(entry);
    if (at < 0) return;
    shellFleetWaiting.splice(at, 1);
    entry.go(false);
  };
  return run;
}

async function readFleet(store, shell) {
  const scope = pageReads;
  if (!shell) scope.n++;
  try {
    /* #6840: `store` reads another store's roll-up (the front door's fleet page and sidebar read every store); with none it
       is the current store's, and without a front door the one key and the one request it always was. */
    const key = frontDoorOn ? (store != null && store !== "" ? store : pickedStore || "") : "";
    let request = fleetRequests.get(key);
    if (!shell && pollRender) {
      const kept = shellFleets.get(key);
      shellFleets.delete(key);
      if (!request && kept && Date.now() - kept.at <= SHELL_FLEET_SHARE_MS) request = kept.request;
    }
    if (!request) {
      if (shell) {
        const slot = withShellFleetSlot(() => fetchBody("/api/fleet", undefined, frontDoorOn ? key : undefined));
        request = slot.finally(() => {
          if (fleetRequests.get(key) === request) fleetRequests.delete(key);
        });
        request.sendNow = slot.sendNow;
      } else {
        request = fetchBody("/api/fleet", undefined, frontDoorOn ? key : undefined).finally(() => {
          if (fleetRequests.get(key) === request) fleetRequests.delete(key);
        });
      }
      request.startedAt = Date.now();
      fleetRequests.set(key, request);
    }
    if (shell) shellFleets.set(key, { request, at: request.startedAt ?? Date.now() });
    /* #11998: the page's read joins the sidebar's request for this store, which may still wait for a slot: send it now, so the page is not
       behind two other stores' reads. One request per store stays the rule, nothing is fetched twice. */
    if (!shell && request.sendNow) request.sendNow();

    const shared = await request;
    if (shell && !shared.ok && shellFleets.get(key)?.request === request) shellFleets.delete(key);
    if (shared.transportError) return { kind: "error", message: shared.transportError };
    const res = await classifyResponse({ ok: shared.ok, status: shared.status, url: shared.url, text: async () => shared.raw });
    if (res.kind === "data") stampFleetWindow(res.data);
    return res;
  } finally {
    if (!shell) scope.n--;
  }
}

/** #7507: the roll-up carries its window once (window_start / window_end), but the Blocking and Deadlocks tiles sit on each card, so
    every card is stamped with the window length in hours. The tile then names the window the SERVER read, whatever it was, and no page
    hardcodes "past hour". A reply with no usable window leaves the cards unstamped and their tiles as they were. */
export function stampFleetWindow(data) {
  if (!data || !Array.isArray(data.cards)) return data;
  const start = parseUtc(data.window_start);
  const end = parseUtc(data.window_end);
  const minutes = start && end ? Math.round((end.getTime() - start.getTime()) / 60000) : 0;
  if (minutes > 0) for (const c of data.cards) if (c && typeof c === "object") c.window_hours = minutes / 60;
  return data;
}

/** #7507: a window length in hours as the words a tile uses: "past hour", "past 6 hours", "past day", "past 3 days", "past 90 minutes". */
export function windowPhrase(hours) {
  if (!(hours > 0)) return null;
  if (hours === 1) return "past hour";
  if (hours >= 24 && hours % 24 === 0) return hours === 24 ? "past day" : "past " + hours / 24 + " days";
  if (Number.isInteger(hours)) return "past " + hours + " hours";
  return "past " + Math.round(hours * 60) + " minutes";
}

/** Fetch a path and read its whole body once, for a response several callers classify. A failure comes back as a
    value rather than a rejection, so one lost request cannot surface as an unhandled rejection per caller. */
async function fetchBody(path, signal, store) {
  try {
    const resp = await fetch(path, { headers: storeHeaders({ Accept: "application/json" }, store), signal });
    return { ok: resp.ok, status: resp.status, url: resp.url, raw: await resp.text(), retryAfter: retryAfterOf(resp) };
  } catch (e) {
    if (e && e.name === "AbortError") return { aborted: true };
    return { transportError: networkErrorText(e) };
  }
}

/**
 * Send a MUTATING request (POST / PUT / DELETE) with an optional JSON body, classified exactly like apiGet
 * (#1563 custom-view CRUD). A 204/empty body yields { kind: "data", data: null }; an { "error": ... } body on a
 * non-2xx yields { kind: "error", message, status } — the status is preserved so a caller can branch on it
 * (409 = a duplicate name or a stale optimistic-concurrency version, 415 = a non-JSON write was refused, ...).
 * Every mutation ALWAYS declares Content-Type: application/json — the server rejects a mutation without it (415),
 * which is what forces a CORS preflight on any cross-origin write and thereby kills the simple-request CSRF
 * vector; a bodyless DELETE carries the header too (it sends no body, but must still satisfy that gate).
 */
export async function apiSend(method, path, body) {
  const hasBody = body !== undefined && body !== null;
  let resp;
  try {
    resp = await fetch(path, {
      method,
      headers: storeHeaders({ Accept: "application/json", "Content-Type": "application/json" }),
      body: hasBody ? JSON.stringify(body) : undefined,
    });
  } catch (e) {
    return { kind: "error", message: networkErrorText(e) };
  }
  return classifyResponse(resp);
}

/**
 * Send a MUTATING request and hand back what the server said, the HTTP status and the parsed body both, for a caller
 * that branches on the status AND the body's status word (#5240: the Admin page's server edit answers a stale token
 * and a taken address with the same 409 and tells them apart by the word; apiSend drops a non-2xx body, so it cannot).
 * It is the transport Manage Tags' write always had, lifted here with its behaviour unchanged:
 *   { status, body }                    - the answer. `body` is the parsed JSON, or null when the text is not JSON (an
 *                                         empty body included). A 400, 404, 409, 429, 500 and the rest come back this way.
 *   { status: 0, body: null, message }  - no answer at all (a network error); `message` is networkErrorText(e)
 *   { status, body, expired: true }     - the session is gone: a 401, or a 2xx whose text is not JSON at all (a sign-in
 *                                         page in front of the API, or an empty body). The shell has been told once
 *                                         (reportSessionExpired, with the house message and "/", never the body's own
 *                                         login), so the caller drops what it has open and shows no success. This is
 *                                         stricter than apiGet, which reads an empty 2xx as data.
 *   { status, body, unexpected: true }  - a 2xx whose text IS JSON but not a JSON object (an array, a string, a number, null).
 *                                         A sign-in page is never valid JSON, so this is not the session going; it is an
 *                                         answer no write of this service gives (#5356). The shell is NOT told: the caller
 *                                         keeps what it has open and says so, and shows no success.
 * Like apiSend it ALWAYS declares Content-Type: application/json, which the server demands of a mutation (a 415
 * otherwise; it is what forces a CORS preflight on a cross-origin write), and it counts as no in-flight read.
 * An undefined body sends none.
 */
export async function apiWrite(method, path, body) {
  let resp;
  try {
    resp = await fetch(path, {
      method,
      headers: storeHeaders({ Accept: "application/json", "Content-Type": "application/json" }),
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch (e) {
    return { status: 0, body: null, message: networkErrorText(e) };
  }
  let parsed = null;
  let isJson = false;
  try {
    parsed = JSON.parse(await resp.text());
    isJson = true;
  } catch {
    parsed = null;
  }
  const succeeded = resp.status >= 200 && resp.status < 300;
  if (resp.status === 401 || (succeeded && !isJson)) {
    reportSessionExpired(SESSION_EXPIRED_TEXT, "/");
    return { status: resp.status, body: parsed, expired: true };
  }
  if (succeeded && (parsed === null || typeof parsed !== "object" || Array.isArray(parsed))) return { status: resp.status, body: parsed, unexpected: true };
  return { status: resp.status, body: parsed };
}

/** #4666: a READ that has to travel as a POST (the composed-panel run, /api/compose/run). Counted in the page's read count
    exactly like apiGet, so the poll's overlap guard (#4191) waits it out and the refresh back-off measures the render
    that contains it. Mutations (saves, deletes, alert validate/test) keep using apiSend, uncounted. */
export async function apiSendRead(method, path, body) {
  const scope = pageReads;
  scope.n++;
  try {
    return await apiSend(method, path, body);
  } finally {
    scope.n--;
  }
}

/* Session-expired takeover (#4187). A module-level one-shot latch: the FIRST read that reports the session is
   gone rewrites the whole shell into a sign-in prompt (app.js registers the one listener that does it) rather
   than leaving every open panel to separately render its own "signed out" guess as an unrelated-looking error.
   One-shot because the only way out is the sign-in link, which reloads the page — nothing here ever un-latches
   it, and a page reload starts every module fresh anyway. */
let sessionExpired = false;
const sessionExpiredListeners = [];

/** True once a read has reported the session is gone — see classifyResponse's 401 / non-JSON-200 arms. */
export function isSessionExpired() {
  return sessionExpired;
}

/** Register a callback for the FIRST detected session expiry. Fired at most once per page load. */
export function onSessionExpired(fn) {
  sessionExpiredListeners.push(fn);
}

export function reportSessionExpired(message, login) {
  if (sessionExpired) return;
  sessionExpired = true;
  for (const fn of sessionExpiredListeners) fn(message, login);
}

/**
 * Classify a completed Response into the same shape apiGet returns (shared by apiGet + apiGetFleet + apiSend):
 * a 401 -> "auth" (#4187: the network-mode auth gate's answer to an /api/* call with no valid session — a
 * service restart rotates the cookie signing key, so an open tab's every read starts failing this way); a
 * non-2xx -> "error", with the message read from an { "error": ... } body (the 500 arm and the bare-string
 * 400 arm) or from the {status:"invalid", message} envelope (#3739: a REFUSAL — a parameter the tool cannot
 * honor, a server name that resolves to nothing — is the envelope itself as a 400 body on /api/read/*, exactly
 * as the mute-rule write routes have always answered invalid; its `message` is the sentence readErrorStrip and
 * the tab error strips render, so the "window too wide" degrade keeps working); the {status, message[, hints]}
 * envelope under 2xx -> "empty" for the four miss words and "error" for status "error" or "invalid" (#3653 Q11:
 * every tool's caught exception is that envelope on the MCP wire; the service maps error to a 500 and invalid to
 * a 400 before either reaches this page, so the 2xx arm below is the belt-and-braces for a body that arrived
 * unmapped — a failure or a refusal must never render as a quiet "nothing here" card); a 200 whose body is NOT
 * JSON -> also "auth" (#4187: before the server could tell an /api/* call apart from a page load, an expired
 * session answered every /api/* call with the 200 HTML login form — this is that shape, kept as a second, belt-
 * and-braces detector in case a future gate answers the same way again); anything else (including a 204/empty
 * body -> data:null) -> "data".
 */
/** The Retry-After header of a response, or null when it has none (or no headers at all). */
function retryAfterOf(resp) {
  return resp && resp.headers && typeof resp.headers.get === "function" ? resp.headers.get("Retry-After") : null;
}

/** Whole seconds from a Retry-After header in its delta-seconds form, or null for none or any other form. */
function retryAfterSecondsOf(header) {
  const seconds = Number(header);
  return header != null && String(header).trim() !== "" && Number.isInteger(seconds) && seconds >= 0 ? seconds : null;
}

/** #6800: when a read was refused busy (HTTP 429), the seconds to wait before trying again (the reply's Retry-After, at least 1). */
export function busyRetryAfter(res) {
  return res && res.kind === "error" && res.status === 429 ? Math.max(1, res.retryAfterSeconds || 5) : null;
}

/** The strip a page shows while it waits to send a read refused busy again. `busy-retry` marks it as a panel that has not drawn yet, so
 *  a poll's in-place refresh (refresh-in-place.js) keeps the panel's current content until the second read answers (#7942). */
export function busyRetryStrip(seconds) {
  const strip = noticeStrip("The service is running as many long reads as it allows. Retrying in " + seconds + (seconds === 1 ? " second…" : " seconds…"));
  strip.className += " busy-retry";
  return strip;
}

/** #8417: the timer the Retry-After wait of retryOnceWhenBusy runs on. The page's own setTimeout and clearTimeout; a test harness puts
 *  its own in their place and advances the wait itself, so nothing in a test waits on wall-clock time. */
export const busyRetryClock = {
  setTimeout: (fn, ms) => setTimeout(fn, ms),
  clearTimeout: (timer) => clearTimeout(timer),
};

/**
 * #6800: runs `read`, and when the service refuses it busy (429) calls `onBusy(seconds)`, waits the Retry-After the reply named and
 * runs it once more. The second answer is the caller's, whatever it is, so a second refusal shows as the error it is. An abort of
 * `signal` during the wait returns { kind: "aborted" } without the second read.
 * #7942: the wait counts as a read of the page, on the scope current when it starts, so the poll loop neither stamps the page updated
 * nor plans the next poll while the second read has not run. The hold ends as the second read starts and counts itself.
 */
export async function retryOnceWhenBusy(read, onBusy, signal) {
  const first = await read();
  const seconds = busyRetryAfter(first);
  if (seconds === null) return first;
  if (signal && signal.aborted) return { kind: "aborted" };
  if (onBusy) onBusy(seconds);
  const scope = pageReads;
  scope.n++;
  let waited;
  try {
    waited = await new Promise((resolve) => {
      let onAbort = null;
      const timer = busyRetryClock.setTimeout(() => {
        if (signal && onAbort) signal.removeEventListener("abort", onAbort);
        resolve(true);
      }, seconds * 1000);
      if (signal) {
        onAbort = () => {
          busyRetryClock.clearTimeout(timer);
          resolve(false);
        };
        signal.addEventListener("abort", onAbort, { once: true });
      }
    });
  } finally {
    scope.n--;
  }
  return waited ? read() : { kind: "aborted" };
}

/** The one sentence for a 401 or a signed-out page, wherever the transport finds it. */
const SESSION_EXPIRED_TEXT = "Your session has expired. Sign in again.";

/** The start of the sentence noMessageText builds. A caller that tests whether a message is that fallback (alerts.js)
    matches on this constant, so the two cannot drift apart. */
export const NO_MESSAGE_TEXT_PREFIX = "The Darling service answered HTTP";

/** A failed answer that carried no sentence of its own: say which status it was and for which address. The address is
    the path only, never the query string. */
function noMessageText(resp) {
  let path = "";
  try {
    path = new URL(resp.url).pathname;
  } catch {
    path = "";
  }
  return NO_MESSAGE_TEXT_PREFIX + " " + resp.status + (path ? " for " + path : "") + " with no message. Check the service log.";
}

async function classifyResponse(resp) {
  const raw = await resp.text();
  let body = null;
  if (raw) {
    try {
      body = JSON.parse(raw);
    } catch {
      body = null;
    }
  }

  if (resp.status === 401) {
    const message = body && typeof body.error === "string" ? body.error : SESSION_EXPIRED_TEXT;
    const login = body && typeof body.login === "string" ? body.login : "/";
    reportSessionExpired(message, login);
    return { kind: "auth", message, login };
  }

  const isEnvelope = body && !Array.isArray(body) && typeof body.status === "string" && typeof body.message === "string";

  if (!resp.ok) {
    const msg = body && typeof body.error === "string" ? body.error
      : isEnvelope ? plainText(body.message)
      : noMessageText(resp);
    /* #6800: a read refused busy (429) carries the seconds its Retry-After names, for retryOnceWhenBusy. */
    const retryAfterSeconds = resp.status === 429 ? retryAfterSecondsOf(resp.retryAfter !== undefined ? resp.retryAfter : retryAfterOf(resp)) : null;
    const result = retryAfterSeconds === null ? { kind: "error", message: msg, status: resp.status } : { kind: "error", message: msg, status: resp.status, retryAfterSeconds };
    /* #8323: an answer that put a plain sentence in front of the engine's own text (a composed cell the store stopped at its
       statement timeout) carries that text as `detail`; the panel shows it behind "More detail". */
    if (body && typeof body.detail === "string" && body.detail) result.detail = body.detail;
    /* #9357: the service's own name for why a composed cell was refused (`statement_timeout`), so the page does not match its sentence. */
    if (body && typeof body.reason === "string" && body.reason) result.reason = body.reason;
    return result;
  }

  /* An answer without data is {status, message[, hints]}: a top-level string status AND string message.
     #12912: status "ok" is data, whatever else it carries. */
  if (isEnvelope && body.status !== "ok") {
    if (body.status === "error" || body.status === "invalid") {
      return { kind: "error", message: plainText(body.message), status: resp.status };
    }
    /* The message is the one the page shows: the service wrote it for an MCP client, so its internal names are put into
       words here (click-through 3 and 4). The envelope itself, in `data`, stays as the service sent it. */
    const empty = { kind: "empty", status: body.status, message: emptyMessageText(body), hints: body.hints || null, data: body };
    return windowNotHeld(body) ? notHeld(empty, body) : empty;
  }

  /* #12933: some reads answer "empty" with a finding and no message, which the pages read as data; over a window the store does not hold
     that is an empty answer. */
  if (resp.ok && windowNotHeld(body)) {
    return notHeld({ kind: "empty", status: body.status, message: "", hints: body.hints, data: body }, body);
  }

  if (resp.ok && raw && body === null) {
    const message = SESSION_EXPIRED_TEXT;
    reportSessionExpired(message, "/");
    return { kind: "auth", message, login: "/" };
  }

  return { kind: "data", data: body };
}

/* ── alert delivery state (#3169) ──────────────────────────────────────────────────────────────────
 * A config_alert_log row's notification_type either NAMES A CHANNEL (email / webhook / email+webhook)
 * or STATES A DELIVERY STATE. The state values are listed here once, with the label every surface owes
 * them, because there are three surfaces: this web dashboard, the WPF Darling Viewer and Lite's grid.
 * The other two share PerformanceMonitor.Notifications.AlertDeliveryStatus; JS cannot call it, so this is
 * the restatement, and Darling.Tests.AlertTrayStatusLoggedTests parses THIS OBJECT and compares it to
 * those constants rather than scanning the branch text it used to.
 *
 * "tray" is a state here rather than a channel because this surface is HEADLESS - no system tray, no toast
 * code - so a stored tray row records nothing that happened. #2781/#2814 established that and chose
 * "Logged"; #3169 stopped the service writing it at all, so only rows recorded before then reach it.
 *
 * "digest" (#3712) is an analysis finding the corroboration gate routed to the daily digest and this surface
 * instead of a paging channel - reported, not paged; the row's routing_reason says why.
 */
export const ALERT_STATE_LABELS = {
  none: "No channel",
  unconfigured: "No channel configured",
  muted: "Muted",
  undelivered: "Not sent",
  tray: "Logged",
  throttled: "Throttled",
  folded: "Reported elsewhere",
  failed: "Failed",
  digest: "Digest",
};

/**
 * The delivery state of an alert-history row, or null when its notification_type names a real channel and
 * the caller should fall through to its own sent/failed handling.
 *
 * Carries the one legacy signature that decodes: alert_sent true alongside "tray" is unreachable for a row
 * written after #3169 - a row that delivered names its channel - so it can only be the resolution builder's
 * old hardcoded true, which meant "no send channel applies" and never meant a delivery.
 *
 * "throttled", "folded" and "failed" are the three conditions a stored "undelivered" cannot tell apart
 * (#3427). A retained "undelivered" row is all three at once and keeps its outcome-only "Not sent" label -
 * relabelling it "Throttled" would assert the likeliest of the three as the certain one.
 */
export function alertDeliveryState(a) {
  if (a.alert_sent && a.notification_type === "tray") return ALERT_STATE_LABELS.none;
  if (a.alert_sent) return null;
  return ALERT_STATE_LABELS[a.notification_type] || null;
}

/** GET a read-only tool by its MCP name with query-string params. `signal` — see apiGet (#4191). `options.heavy` (#8554) sends the
 *  read through the heavy-read gate, as the Queries tab's four Query Store reads always go. The tab's duration trends and detail=full
 *  top lists (isLongTabRead, #8632) go through the same gate on their own, under the gate's combined cap. `options.wholeWindow` (#6359): under
 *  a custom range the read is still anchored at the range's end, but its rows are NOT cut to the exact picked pair, so a read
 *  that answers over the whole hours the grid ranked over (a row's History) shows all of that window. */
export function readTool(tool, params, signal, options) {
  const plan = planCustomRange(tool, params, !!(options && options.wholeWindow));
  const selection = params ? params[TRIM_TO] : undefined;
  const bucketStarts = stampsBucketStarts(tool);
  /* #7661: a line chart over a rate read asks for about one point per 2 px of its plot (trend-points.js), so a day does not come back as 1-minute
     buckets the plot cannot show. Only a caller that draws that line says so, with `options.plotPx` (the measured or estimated plot of the panel);
     a table, a stat or any other caller passes none and its read keeps the old budget, and so does a read of a level (withPlotPoints). */
  const plotPx = options && options.plotPx > 0 ? options.plotPx : 0;
  const sized = withPlotPoints(tool, plan.params, plotPx);
  return apiGetJoined("/api/read/" + tool + buildQuery(withDatabaseFilter(tool, sized)), signal, options && options.heavy ? "heavy" : isHeavyPageRead(tool) || isLongTabRead(tool, params) ? "long" : null, PASS_SHARED_READS.has(tool))
    .then(localizeWindowNote)
    .then((res) => finishCustomRange(res, plan, bucketStarts))
    .then((res) => (selection && res && res.kind === "data" ? { ...res, data: trimToRange(res.data, selection.startMs, selection.endMs, 0, bucketStarts) } : res));
}

/** #6301: a read of an event list (blocking, deadlocks, active snapshots) that carries this key, as `{ startMs, endMs }`, has its rows cut to
 *  that exact pair afterwards. A narrowed read is whole hours back from the selection's end, so without the cut the grid would list events from
 *  before the selection. A symbol, so it never reaches the query string. Totals and rankings do not carry it: they aggregate. */
export const TRIM_TO = Symbol("trimTo");

/* ─────────────────────────── custom range (server page) ─────────────────────────── */

/* The server page's custom start/end, or null for a preset. The page sets it before it builds a tab and clears it for
   a preset and when the reader leaves the server page. It is applied here, to every read, so the ~100 `hours: ctx.hours`
   call sites on the server tabs need no change: a read of the active server whose `hours` is the range's own whole-hour
   count and that names no `as_of` is anchored at the range's end (`as_of`), and its rows are trimmed to the exact pair
   afterwards. The window the read covers is then [end - hours, end], which starts at or before the picked start. */
let activeRange = null;

/** `{ server, hours, startMs, endMs, asOf }` for the page's custom range, or null to go back to the presets. `asOf` is
 *  null for a range that ends now: its reads then name no `as_of` and the server anchors them at its own clock, and only
 *  the start of the trim applies. */
export function setActiveRange(range) {
  activeRange = range || null;
}

/** #6300: where server `server`'s current window ends, in ms: the custom range's end, or now for a live range. A read that
 *  looks at an earlier period (the Compare picker) shifts this end back and names it as `as_of`. */
export function windowEndMs(server) {
  const range = liveRange();
  const end = range && range.server === server && range.asOf ? Date.parse(range.asOf) : NaN;
  return Number.isFinite(end) ? end : Date.now();
}

/* The wait the Active Queries grid is filtered to, per server (#5235): set when a wait row or the wait trend chart opens
   Active Queries at that wait. In memory only, like activeRange: not persisted and not in the URL, so a reload or a pasted
   link shows every active query. A blank wait deletes the entry. */
const queryWaitFilters = new Map();

/** The wait type server `server`'s Active Queries grid is filtered to, or "" when it shows every query. */
export function queryWaitFilter(server) {
  return queryWaitFilters.get(server) || "";
}

/** Filter server `server`'s Active Queries to wait `w`; a blank (or non-text) `w` clears the filter. */
export function setQueryWaitFilter(server, w) {
  const v = typeof w === "string" ? w.trim() : "";
  if (v === "") queryWaitFilters.delete(server);
  else queryWaitFilters.set(server, v);
}

/** Whether wait `w` gets a link to Active Queries (#5235): any named wait except Query Store's QDS_* waits, which are the
 *  background tasks' own and never a request's wait at a capture. The wait rows and the wait trend chart's menu item both
 *  ask this, so the two cannot disagree. */
export function waitIsLinked(w) {
  const v = typeof w === "string" ? w.trim() : "";
  return v !== "" && !/^QDS_/i.test(v);
}

/* The windowed reads that take no `as_of` (the catalog's `hours` without an `as_of`): they keep answering "the last N
   hours ending now", and say so. Every other windowed read takes `as_of`. WebServerPageRangeTests pins this list
   against the read catalog. */
const READS_WITHOUT_AS_OF = new Set(["get_fleet_overview", "get_investigation_reports", "get_read_latency", "get_slow_reads", "get_finops", "get_store_query_history"]);

/* The row fields that stamp one sample, event or run at an instant. A list under a read's answer whose rows carry one of
   these is cut to the exact range. Fields that say when something last happened (last_execution_time and its kin, and
   the captured_at / measured_at that some aggregate reads stamp with their LAST sample) are left alone: those rows are
   totals over the window, not points in it. */
const INSTANT_FIELDS = ["sample_time", "time", "collection_time", "event_time", "occurred_at", "deadlock_time", "change_time", "time_bucket", "run_time"];

/* The range belongs to the server page: a read from any other page is never anchored by it. */
function liveRange() {
  const hash = routeHash();
  return activeRange && (hash === "" || hash.startsWith("#/server/")) ? activeRange : null;
}

/** A string that changes when the page's custom range does (its end and span), for a panel that caches a read per window. */
export function activeRangeStamp() {
  const range = liveRange();
  return range ? [range.server, range.hours, range.asOf || ""].join("|") : "";
}

/** The end of the page's custom range for `server`, or undefined with none. For a read that takes `as_of` and no `hours`: planCustomRange adds the
 *  end only to a read that asks for the range's hours. */
export function activeRangeEnd(server) {
  const range = liveRange();
  return range && range.server === server ? range.asOf || undefined : undefined;
}

/* Marks the retry readWithinKeptHistory sends for fewer hours, with the hours the read first asked for. */
const NARROWED_FROM = Symbol("narrowedFrom");

function planCustomRange(tool, params, wholeWindow) {
  const range = liveRange();
  const narrowedFrom = params ? params[NARROWED_FROM] : undefined;
  const asked = narrowedFrom != null ? Number(narrowedFrom) : Number(params && params.hours);
  if (!range || !params || params.server !== range.server || asked !== range.hours || params.as_of != null) {
    return { params, range: null, ignored: false };
  }
  if (READS_WITHOUT_AS_OF.has(tool)) return { params, range: null, ignored: true };
  const withEnd = range.asOf ? { ...params, as_of: range.asOf } : params;
  if (wholeWindow) return { params: withEnd, range: null, ignored: false };
  if (narrowedFrom == null) return { params: withEnd, range, ignored: false };
  /* The kept-history retry: the same end, the hours the store keeps, and only the part of the range those hours reach. */
  const kept = Number(params.hours);
  range.narrowedTo = kept;
  return { params: withEnd, range: { ...range, startMs: Math.max(range.startMs, range.endMs - kept * 3600000) }, ignored: false, narrowed: true };
}

/* #7945: the reads whose rows are time buckets, each stamped at its bucket's START: the trend reads the charts draw and the heatmap's cells. The
   stamp's name does not say so (get_cpu_utilization stamps its buckets under sample_time, the trends under time or collection_time, system_health
   under event_time, the heatmap under time_bucket), so the read's name decides. A bucket that starts at a range's end lies wholly outside the range
   and is cut; a row stamped at an instant (an event, a sample, a run) that lands on the end is inside it and kept.
   #13035: the Query Store trend and the one-query trend take no chart budget, so they are in neither set and are named here. */
const OTHER_BUCKET_READS = new Set(["get_query_heatmap", "get_query_store_duration_trend", "get_query_trend"]);
function stampsBucketStarts(tool) {
  return TREND_POINT_READS.has(tool) || MEAN_ONLY_READS.has(tool) || OTHER_BUCKET_READS.has(tool);
}

/* #13035: where a bucket ends, in ms, or NaN when the reply does not say: the row's `interval_end`, else the next line of the `bucket_minutes`
   grid (all grids fit the epoch's), else one hour for a Query Store rollup point, which lies before `routing.raw_from`. A first bucket cut short
   by the read's window is stamped with the window's start, so stamp plus width would be too late. */
function bucketEndMs(row, at, reply) {
  const end = parseUtc(row.interval_end);
  if (end) return end.getTime();
  const width = Number(reply.bucket_minutes) * 60000;
  if (width > 0) return (Math.floor(at / width) + 1) * width;
  const rawFrom = reply.routing ? parseUtc(reply.routing.raw_from) : null;
  return rawFrom && at < rawFrom.getTime() ? at + 3600000 : NaN;
}

/* The row lists the trim emptied while a cut row may have reached into the range (its bucket's width is not known). */
const cutWithoutWidth = new WeakSet();

/** #13035: the sentence for a chart whose rows were all cut by the range although one of them may reach into it, or null for any other rows. */
export function cutWithoutWidthText(rows) {
  return Array.isArray(rows) && cutWithoutWidth.has(rows)
    ? "No point of this chart starts inside the chosen range. An earlier point may cover part of it, but the read does not say how long that point covers."
    : null;
}

function finishCustomRange(res, plan, bucketStarts) {
  if (plan.ignored) return res && (res.kind === "data" || res.kind === "empty") ? { ...res, presetHours: Number(plan.params.hours) } : res;
  if (plan.narrowed && res && (res.kind === "data" || res.kind === "empty")) res = { ...res, keptCustom: true };
  if (!plan.range || !res || res.kind !== "data") return res;
  return { ...res, data: trimToRange(res.data, plan.range.startMs, plan.range.asOf ? plan.range.endMs : Infinity, 0, bucketStarts) };
}

/* `bucketStarts` (#7945, stampsBucketStarts): the rows are bucket starts, so the end is exclusive and a bucket that starts before the range is kept
   when it ends inside or after it (#13035); otherwise a row at either end is inside the range. `reply` is the whole answer, which states the width. */
function trimToRange(node, startMs, endMs, depth, bucketStarts, reply = node) {
  if (!node || typeof node !== "object" || Array.isArray(node) || depth > 2) return node;
  let out = node;
  for (const [key, value] of Object.entries(node)) {
    let next = value;
    if (Array.isArray(value)) {
      const first = value.find((r) => r && typeof r === "object");
      const field = first ? INSTANT_FIELDS.find((f) => f in first) : null;
      if (field) {
        let widthUnknown = false;
        next = value.filter((r) => {
          const stamp = r && parseUtc(r[field]);
          if (!stamp) return true;
          const at = stamp.getTime();
          if (!bucketStarts) return at >= startMs && at <= endMs;
          if (at >= startMs) return at < endMs;
          const end = bucketEndMs(r, at, reply);
          if (Number.isNaN(end)) widthUnknown = true;
          return end > startMs;
        });
        if (next.length === value.length) next = value;
        else if (!next.length && widthUnknown) cutWithoutWidth.add(next);
      }
    } else {
      next = trimToRange(value, startMs, endMs, depth + 1, bucketStarts, reply);
    }
    if (next !== value) {
      if (out === node) out = { ...node };
      out[key] = next;
    }
  }
  return out;
}

/* ─────────────────────────── database filter (server page) ─────────────────────────── */

/* The server page's database filter (#5244, #5245), or null for none: `{ server, databases }`. The page sets it before it
   redraws a panel and clears it when the reader leaves the server page, as it does the custom range. It is applied here, to
   every FILTERED read of the active server (database-filter-reads.js), so the page's ~100 `readTool` call sites need no
   change: readTool adds one `database_name` key per chosen database. dbScopeChip below says, per panel, whether it applied. */
let activeDatabaseFilter = null;

/** `{ server, databases }` for the page's database filter. `databases` is a list of names, kept exactly as given (never
 *  trimmed, case-folded or split on commas: a name may hold a comma). No list, an empty list or no server is no filter. */
export function setActiveDatabaseFilter(filter) {
  const databases = filter && Array.isArray(filter.databases) ? filter.databases.slice() : [];
  const server = filter && typeof filter.server === "string" ? filter.server : "";
  activeDatabaseFilter = databases.length > 0 && server !== "" ? { server, databases } : null;
}

/** A copy of the filter set by setActiveDatabaseFilter, or null for none. It does not look at the page: the server page's
 *  own code asks it for the chosen names (readTool and dbScopeChip also need the page to be a server page). */
export function getActiveDatabaseFilter() {
  return activeDatabaseFilter ? { server: activeDatabaseFilter.server, databases: activeDatabaseFilter.databases.slice() } : null;
}

/* The filter belongs to the server page: a read or a panel on any other page is never touched by it. */
function liveDatabaseFilter() {
  const hash = routeHash();
  return activeDatabaseFilter && hash.startsWith("#/server/") ? activeDatabaseFilter : null;
}

/* Whether a read's own `database_name` names anything the query string would carry (buildQuery skips null, undefined, "" and
   an empty array). */
const namesADatabase = (value) => (Array.isArray(value) ? value.length > 0 : value != null && value !== "");

/* The params a read goes out with: the chosen databases are added as an array (buildQuery writes it as repeated keys) only
   when the page is a server page, the read is in FILTERED, `params.server` is the active server and the params name no
   database of their own, so an explicit name wins. The caller's object is never changed. */
function withDatabaseFilter(tool, params) {
  const filter = liveDatabaseFilter();
  if (!filter || !params || params.server !== filter.server || !FILTERED.has(tool) || namesADatabase(params.database_name)) return params;
  return { ...params, database_name: filter.databases.slice() };
}

/* The deadlock reads are unfiltered by design: a deadlock spans several databases, and they are inside each graph. */
const DEADLOCK_READS = new Set(["get_deadlock_trend", "get_deadlocks", "get_deadlock_detail"]);

/**
 * What a panel's database scope chip says, or null for no chip (#5244 D4). Only while a filter is active on the server page:
 * an empty filter shows no chip anywhere. `read` is the panel's main read; `override` is the panel's own `dbScope` when one
 * read feeds panels of different kinds ("server", "unfiltered" or "process-rows"), and wins over the read's class.
 *   "filtered"     the read takes the filter
 *   "unfiltered"   a database-scoped read that cannot take it, so it shows every database
 *   "server"       the data has no database
 *   "process-rows" the Deadlock Graphs panel: each graph whole, its process rows filtered in the browser
 *   null           an identity read (the query drill and the seven plan-viewer reads), or a read no class names
 */
export function dbScopeState(read, override) {
  if (!liveDatabaseFilter()) return null;
  if (override === "server" || override === "unfiltered" || override === "process-rows") return override;
  const scope = readScope(read);
  return scope === "identity" ? null : scope;
}

/* Reads whose "no row" text names a missing snapshot: a filter that matches no database leaves the snapshot in place with an
   empty `databases` list, so that text would be false. database-filter-reads.js stays pure data, so the sentence lives here. */
const FILTERED_NO_ROW_READS = new Set(["get_database_config", "get_database_scoped_config", "get_query_store_health"]);

/**
 * The text a table panel shows when its read answered with no rows (#5244). Normally the panel's own `emptyText`. While a database
 * filter is active and the read takes it, a snapshot-state text (get_database_config, get_database_scoped_config and
 * get_query_store_health) is replaced by one that says the chosen databases have no row, because the snapshot itself exists:
 * a server with no snapshot answers through the read's empty envelope instead, which never reaches this text.
 */
export function dbFilteredEmptyText(read, emptyText, override) {
  if (!FILTERED_NO_ROW_READS.has(read) || dbScopeState(read, override) !== "filtered") return emptyText;
  return "No database in the chosen databases has a row in this snapshot.";
}

/**
 * The chip for dbScopeState(read, override), or null. It reuses the badge look (warning for "unfiltered", muted for "server")
 * and tags itself with `data-db-scope`. A database name is only ever text here: the label is `el(..., { text })` and the
 * title, which lists the names one per line, is set as an attribute, so no name is read as markup (R4).
 */
export function dbScopeChip(read, override) {
  const state = dbScopeState(read, override);
  if (state === null) return null;
  const names = liveDatabaseFilter().databases;
  const countText = (n) => (n === 1 ? "1 database" : n + " databases");
  let text;
  let title;
  let look = "";
  if (state === "filtered") {
    text = names.length === 1 ? names[0] : countText(names.length);
    title = names.join("\n");
  } else if (state === "unfiltered") {
    text = "All databases";
    title =
      "This panel's read cannot take the database filter, so it shows every database." +
      (DEADLOCK_READS.has(read) ? " The databases are inside each deadlock graph." : "");
    look = " band-Warning";
  } else if (state === "process-rows") {
    text = "Graphs: all; process rows: " + countText(names.length);
    title = "Each graph is whole; process rows outside the chosen databases are hidden.";
  } else {
    text = "Server-wide";
    title = "This data has no database, so the filter does not apply.";
    look = " engine";
  }
  return el("span", { class: "badge db-scope db-scope-" + state + look, title, text, dataset: { dbScope: state } });
}

/**
 * #7578: whether an axis's tick labels already print the unit (400 MB, 200 ms, 0.3 MB/s: a number, a space and a unit word). The unit is
 * then not printed again as a caption over the axis, so every chart says its unit once, on the ticks or in the caption, never both.
 * A bare number ("150") or a compact one ("1.5K") carries no unit, so its axis keeps the caption.
 */
export function ticksCarryUnit(labels) {
  return labels.some((l) => /\d\s+[A-Za-z%][A-Za-z%/]*$/.test(String(l).trim()));
}
