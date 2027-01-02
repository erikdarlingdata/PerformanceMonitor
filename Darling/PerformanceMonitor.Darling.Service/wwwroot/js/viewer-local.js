/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * The desktop viewer's per-machine conveniences (#4843), kept per BROWSER in localStorage: favourite servers,
 * alert acknowledgements, the alert-count badge that respects them, the per-severity colours and the collapsed
 * sidebar and the sidebar's tag grouping, and the server page's database filter (#5245). Nothing here reaches the store: like the desktop's own per-PC files, a favourite or an acknowledgement
 * does not follow a user to another browser or machine, and an acknowledgement quiets only this browser's badge
 * (alert delivery is untouched).
 *
 * Storage discipline: every key is namespaced under "darling.local." and carries a version, so a later shape can
 * change without misreading an old value. A stored value that is absent, corrupt, from another version or hand-edited
 * reads as the default and never throws; the page still works. Only server ids, instants, booleans and #rrggbb
 * literals are stored - never a name, a connection string or a token. The exceptions are the database filter and the Custom Views
 * sidebar's collapsed folders (#6214: a folder has no id, only its name; that set is kept in sessionStorage, not localStorage). The database filter IS a
 * set of database names per server (the reads filter by name, and the store has no stable database id). They are names the
 * page already shows, and they leave the browser only as the reads' own `database_name` parameter.
 *
 * The live state is held at module scope (the 60 s poll rebuilds the sidebar and the fleet page); localStorage is
 * the durable copy, read once at load and rewritten on every change.
 *
 * Pure: no imports and no DOM, so the rules run under Node with a stubbed Storage (setStorage).
 */

export const KEY_FAVORITES = "darling.local.favorites.v1";
export const KEY_ACKS = "darling.local.acks.v1";
export const KEY_SEVERITY_COLORS = "darling.local.severityColors.v1";
export const KEY_SIDEBAR = "darling.local.sidebar.v1";
export const KEY_DB_FILTER = "darling.local.dbFilter.v1";
export const KEY_VIEW_GROUPS = "darling.local.viewGroups.v1";
/** The PostgreSQL servers this browser has opened (#8554), as hashes of the route's server name (a name is never stored): the server page
 *  starts a server's first reads before its fleet card arrives, on the SQL Server tabs, unless the server is in this set. */
export const KEY_PG_SERVERS = "darling.local.pgServers.v1";
/** The servers whose last fleet card drew a reason sentence in the page header (#12394), as hashes of the route's server name (a name is never stored). Only a
 *  server that needs attention has a reason, so the header's placeholder holds that line only for a server in this set. */
export const KEY_REASON_SERVERS = "darling.local.reasonServers.v1";
/** The height in pixels the server header's band (tiles and reason line) last drew for each server this browser has opened (#12486), by hash of the
 *  route's server name (a name is never stored). The header holds that height while its fleet card loads. */
export const KEY_HEADER_HEIGHTS = "darling.local.headerHeights.v1";
/** The height in pixels the server page's tab note last drew for each tab and engine (#12588), under a key of the engine and the tab id. The tab slot holds that
 *  height while the fleet card loads. */
export const KEY_NOTE_HEIGHTS = "darling.local.tabNoteHeights.v1";
/** The server id a fleet card gave each server this browser has opened (#8554), by hash of the route's server name (a name is never stored).
 *  A saved database filter is keyed by that id, so with it the server page can apply the filter before the card arrives. */
export const KEY_SERVER_IDS = "darling.local.serverIds.v1";
/** The engine edition a fleet card gave each server this browser has opened (#12569), by hash of the route's server name (a name is never stored).
 *  The server page draws a loading stat panel's tiles from it before the card arrives. */
export const KEY_ENGINE_EDITIONS = "darling.local.engineEditions.v1";
/** The collapsed sidebar groups of ONE store at a front door (#6840), under this key plus "/" and the store's name. A tag id is
 *  handed out by each store on its own, so tag 5 in one store is not tag 5 in another. Server ids are not scoped this way: they
 *  are a hash of the server's name, the same server has the same id in every store, and favourites, acknowledgements and the
 *  database filters follow the server. With no front door the groups stay in KEY_SIDEBAR exactly as they were. */
export const KEY_SIDEBAR_GROUPS = "darling.local.sidebarGroups.v1";
const VERSION = 1;
const MAX_IDS = 5000;

/** The database filter's bounds (#5245): the web route refuses more than 50 names, a name over 128 characters (sysname), or an
 *  encoded `database_name` query part over 4,096 bytes, so the page never stores or sends a set it would refuse. */
export const MAX_DB_NAMES = 50;
export const MAX_DB_NAME_LENGTH = 128;
export const MAX_DB_QUERY_BYTES = 4096;
const DB_PAIR_OVERHEAD = "&database_name=".length;
const MAX_PG_SERVERS = 500;
const MAX_REASON_SERVERS = 500;
const MAX_HEADER_HEIGHTS = 1000;
/** The tallest height a stored value may name, for a header band or a page head: either is a few rows, well under it, so a larger number is not one this code wrote. */
export const MAX_HEADER_HEIGHT_PX = 600;
/** The widest page, in pixels, a stored page head height may name: a larger number is not one a browser window gave. */
export const MAX_HEADER_WIDTH_PX = 20000;
const MAX_NOTE_HEIGHTS = 100;
/** The tallest tab note height a stored value may name: a note of several lines is well under it, so a larger number is not one this code wrote. */
export const MAX_NOTE_HEIGHT_PX = 400;
const MAX_SERVER_IDS = 500;
const MAX_ENGINE_EDITIONS = 500;

/** The severities with a colour choice, in the order the settings list them, and the palette each falls back to. */
export const SEVERITIES = ["critical", "warning", "info"];
export const DEFAULT_SEVERITY_COLORS = { critical: "#e57373", warning: "#ffd54f", info: "#a8aeba" };
const HEX = /^#[0-9a-fA-F]{6}$/;

let storage = null;
try {
  storage = typeof localStorage === "undefined" ? null : localStorage;
} catch {
  storage = null;
}

/** The Custom Views folder-collapse set lives in sessionStorage, not localStorage (#6214): a folder's name can be one person's
 *  private wording, the web UI has no sign-out control, and the sign-in page does not load this module, so a localStorage copy
 *  would stay in the browser after the session ends. sessionStorage goes with the tab. */
let sessionStore = null;
try {
  sessionStore = typeof sessionStorage === "undefined" ? null : sessionStorage;
} catch {
  sessionStore = null;
}

let favorites = new Set();
let acks = new Map(); // server_id -> epoch ms of the acknowledgement
let colors = {}; // severity -> "#rrggbb" (only valid choices)
let sidebarCollapsed = false;
let navCollapsed = false; // the sidebar's page links folded away so the server list gets the height (#8578)
let sidebarGrouped = false;
let dbFilters = new Map(); // server_id -> the chosen database names (1 to MAX_DB_NAMES, kept exactly as chosen)
let viewGroups = new Set(); // collapsed Custom Views sidebar groups (#6214): "my", or "folder:" + the folder's name
let sidebarGroups = new Set(); // collapsed sidebar groups: tag ids, plus the fixed ids "favourites" and "untagged"
let pgServers = new Set(); // hashes of the route names of servers a fleet card called PostgreSQL (#8554), oldest first
let reasonServers = new Set(); // hashes of the route names of servers whose last card drew a reason line (#12394), oldest first
let headerHeights = new Map(); // hash of the route's server name (band, #12486) or its page head's key (#12734) -> { height in pixels last drawn, page width it was drawn at (a head only, else null) }, oldest first
let noteHeights = new Map(); // note key (engine and id) -> the height in pixels the note last drew (#12588), oldest first
let serverIds = new Map(); // hash of the route's server name -> the server id its fleet card gave (#8554), oldest first
let engineEditions = new Map(); // hash of the route's server name -> the engine edition its fleet card gave (#12569), oldest first
let storeScope = null; // the front door's picked store, or null (store mode: the keys are what they always were)
let attention = new Map(); // server_id -> { count, critical, latestMs } from the last alert read
const listeners = new Set();

function readJson(key, store = storage) {
  try {
    const raw = store && store.getItem(key);
    if (typeof raw !== "string") return null;
    const v = JSON.parse(raw);
    return v && typeof v === "object" && !Array.isArray(v) && v.v === VERSION ? v : null;
  } catch {
    return null;
  }
}

function writeJson(key, value, store = storage) {
  try {
    if (store) store.setItem(key, JSON.stringify({ v: VERSION, ...value }));
  } catch {
    /* private mode or a full quota: the choice holds for this page load only */
  }
}

/** A server id is a 32-bit hash of the server's name (ServerIdHelper.GetDeterministicHashCode): any whole number from
 *  -2,147,483,648 to 2,147,483,647 except 0, negative for about half the servers. 0 is no server: the store's own alerts and
 *  an external source's alert that names no registered server carry server_id 0, and they get no badge, star or filter. */
const MIN_SERVER_ID = -2147483648;
const MAX_SERVER_ID = 2147483647;

function isServerId(n) {
  return Number.isInteger(n) && n !== 0 && n >= MIN_SERVER_ID && n <= MAX_SERVER_ID;
}

/** A stored object key as a server id, or NaN: an optional minus sign and up to ten digits, which isServerId then bounds. */
function serverIdFromKey(k) {
  return /^-?\d{1,10}$/.test(k) ? Number(k) : NaN;
}

/** A tag id is handed out by the store, counting up from 1. */
function isTagId(g) {
  return Number.isSafeInteger(g) && g > 0;
}

/** The fixed sidebar group ids that are not tags. */
const FIXED_GROUPS = ["favourites", "untagged"];

function isGroupId(g) {
  return isTagId(g) || FIXED_GROUPS.includes(g);
}

/** The Custom Views sidebar's group ids (#6214): the fixed "my" group, or "folder:" + a folder name (a name the store holds to 100
 *  characters with no control characters; the same bound keeps a hand-edited value out). */
const MAX_VIEW_GROUPS = 500;
const VIEW_GROUP_NAME_MAX = 100;
function isViewGroupId(g) {
  if (g === "my") return true;
  if (typeof g !== "string" || !g.startsWith("folder:")) return false;
  const name = g.slice(7);
  return name.length > 0 && name.length <= VIEW_GROUP_NAME_MAX && !/[\u0000-\u001f\u007f]/.test(name);
}

/** Re-reads every value from storage (the page load, and the tests' stand-in for a rebuilt page). */
export function reload() {
  const f = readJson(KEY_FAVORITES);
  favorites = new Set(f && Array.isArray(f.ids) ? f.ids.filter(isServerId).slice(0, MAX_IDS) : []);

  acks = new Map();
  const a = readJson(KEY_ACKS);
  if (a && a.acks && typeof a.acks === "object" && !Array.isArray(a.acks)) {
    for (const [k, t] of Object.entries(a.acks)) {
      const id = serverIdFromKey(k);
      if (isServerId(id) && typeof t === "number" && Number.isFinite(t) && t > 0 && acks.size < MAX_IDS) acks.set(id, t);
    }
  }

  colors = {};
  const c = readJson(KEY_SEVERITY_COLORS);
  if (c && c.colors && typeof c.colors === "object" && !Array.isArray(c.colors)) {
    for (const sev of SEVERITIES) {
      const v = c.colors[sev];
      if (typeof v === "string" && HEX.test(v)) colors[sev] = v.toLowerCase();
    }
  }

  dbFilters = new Map();
  const d = readJson(KEY_DB_FILTER);
  if (d && d.servers && typeof d.servers === "object" && !Array.isArray(d.servers)) {
    for (const [k, names] of Object.entries(d.servers)) {
      const id = serverIdFromKey(k);
      const kept = isServerId(id) && dbFilters.size < MAX_IDS ? cleanDatabaseNames(names) : null;
      if (kept) dbFilters.set(id, kept);
    }
  }

  const pg = readJson(KEY_PG_SERVERS);
  pgServers = new Set(pg && Array.isArray(pg.hashes) ? pg.hashes.filter(Number.isInteger).slice(-MAX_PG_SERVERS) : []);

  const rs = readJson(KEY_REASON_SERVERS);
  reasonServers = new Set(rs && Array.isArray(rs.hashes) ? rs.hashes.filter(Number.isInteger).slice(-MAX_REASON_SERVERS) : []);

  headerHeights = new Map();
  const hh = readJson(KEY_HEADER_HEIGHTS);
  if (hh && Array.isArray(hh.heights)) {
    for (const pair of hh.heights.slice(-MAX_HEADER_HEIGHTS)) {
      if (Array.isArray(pair) && Number.isInteger(pair[0]) && isHeaderHeight(pair[1])) headerHeights.set(pair[0], { height: pair[1], width: isHeaderWidth(pair[2]) ? pair[2] : null });
    }
  }

  noteHeights = new Map();
  const nh = readJson(KEY_NOTE_HEIGHTS);
  if (nh && Array.isArray(nh.heights)) {
    for (const pair of nh.heights.slice(-MAX_NOTE_HEIGHTS)) {
      if (Array.isArray(pair) && isNoteKey(pair[0]) && isNoteHeight(pair[1])) noteHeights.set(pair[0], pair[1]);
    }
  }

  serverIds = new Map();
  const si = readJson(KEY_SERVER_IDS);
  if (si && Array.isArray(si.ids)) {
    for (const pair of si.ids.slice(-MAX_SERVER_IDS)) {
      if (Array.isArray(pair) && Number.isInteger(pair[0]) && isServerId(pair[1])) serverIds.set(pair[0], pair[1]);
    }
  }

  engineEditions = new Map();
  const ee = readJson(KEY_ENGINE_EDITIONS);
  if (ee && Array.isArray(ee.editions)) {
    for (const pair of ee.editions.slice(-MAX_ENGINE_EDITIONS)) {
      if (Array.isArray(pair) && Number.isInteger(pair[0]) && isEngineEdition(pair[1])) engineEditions.set(pair[0], pair[1]);
    }
  }

  const s = readJson(KEY_SIDEBAR);
  sidebarCollapsed = !!(s && s.collapsed === true);
  navCollapsed = !!(s && s.navCollapsed === true);
  sidebarGrouped = !!(s && s.grouped === true);
  const g0 = storeScope === null ? s : readJson(sidebarGroupsKey());
  sidebarGroups = new Set(g0 && Array.isArray(g0.collapsedGroups) ? g0.collapsedGroups.filter(isGroupId).slice(0, MAX_IDS) : []);

  const g = readJson(KEY_VIEW_GROUPS, sessionStore);
  viewGroups = new Set(g && Array.isArray(g.collapsed) ? g.collapsed.filter(isViewGroupId).slice(0, MAX_VIEW_GROUPS) : []);
}

function sidebarGroupsKey() {
  return KEY_SIDEBAR_GROUPS + "/" + encodeURIComponent(storeScope);
}

/** Names the store the front door picked (null for store mode), so the values keyed by a store-local id are kept per store, and
 *  re-reads. store-picker.js calls it wherever it picks a store. */
export function setStoreScope(name) {
  storeScope = typeof name === "string" && name !== "" ? name : null;
  reload();
}

/** Test seam: replaces the session Storage (the view-group collapse set) and re-reads. */
export function setSessionStorage(s) {
  sessionStore = s;
  reload();
}

/** Test seam: replaces the Storage and re-reads. */
export function setStorage(s) {
  storage = s;
  attention = new Map();
  reload();
}

export function onChange(fn) {
  listeners.add(fn);
}

function changed() {
  for (const fn of listeners) {
    try {
      fn();
    } catch {
      /* one listener's failure must not stop the others */
    }
  }
}

/* ─────────────────────────── favourites ─────────────────────────── */

export function isFavorite(serverId) {
  return favorites.has(serverId);
}

export function toggleFavorite(serverId) {
  if (!isServerId(serverId)) return false;
  if (favorites.has(serverId)) favorites.delete(serverId);
  else if (favorites.size < MAX_IDS) favorites.add(serverId);
  writeJson(KEY_FAVORITES, { ids: [...favorites] });
  changed();
  return favorites.has(serverId);
}

/** Wraps a card comparator so favourites sort ahead of everything else, the comparator ordering each side. */
export function favoritesFirst(cmp) {
  return (a, b) => (isFavorite(b.server_id) ? 1 : 0) - (isFavorite(a.server_id) ? 1 : 0) || cmp(a, b);
}

/* ─────────────────────────── database filter ─────────────────────────── */

/** The bytes one chosen database adds to the query string: `&database_name=` plus the encoded name. */
export function databaseQueryBytes(name) {
  return DB_PAIR_OVERHEAD + encodeURIComponent(name).length;
}

/**
 * The characters .NET's `char.IsWhiteSpace` counts, which is what the service's `string.IsNullOrWhiteSpace` (DatabaseFilter's
 * one blank-name rule) tests: U+0009 to U+000D, space, U+0085, U+00A0, U+1680, U+2000 to U+200A, U+2028, U+2029, U+202F,
 * U+205F and U+3000. Written out rather than `trim()` or `\s`, because JavaScript's set differs on two characters: it counts
 * U+FEFF (byte order mark) and not U+0085 (next line). A name the page kept that the service then dropped (or the reverse)
 * would make the chip count differ from the read.
 */
const BLANK_NAME = /^[\t-\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]*$/;

/** True for text that is empty or only whitespace by the service's rule (see BLANK_NAME). */
export function isBlankDatabaseName(name) {
  return BLANK_NAME.test(name);
}

/** A name the filter can hold: text, not blank, at most 128 characters. It is never trimmed or case-folded. */
export function isDatabaseName(name) {
  return typeof name === "string" && !isBlankDatabaseName(name) && name.length <= MAX_DB_NAME_LENGTH;
}

/** Whether `names` (de-duplicated, valid) fits both bounds: at most 50 names and at most 4,096 encoded query bytes. */
export function databaseSetFits(names) {
  if (names.length > MAX_DB_NAMES) return false;
  let bytes = 0;
  for (const n of names) bytes += databaseQueryBytes(n);
  return bytes <= MAX_DB_QUERY_BYTES;
}

/** A stored or offered list as a clean set: valid names only, de-duplicated (ordinal, order kept). A list over a bound is
 *  null, never a truncated set (a truncated filter would quietly show other databases than the reader chose). */
function cleanDatabaseNames(names) {
  if (!Array.isArray(names) || names.length > MAX_DB_NAMES * 2) return null;
  const seen = new Set();
  const out = [];
  for (const n of names) {
    if (isDatabaseName(n) && !seen.has(n)) {
      seen.add(n);
      out.push(n);
    }
  }
  return out.length > 0 && databaseSetFits(out) ? out : null;
}

/** The databases chosen for a server, as a new array, or [] for none (all databases). */
export function getDatabaseFilter(serverId) {
  const names = dbFilters.get(serverId);
  return names ? names.slice() : [];
}

/** Stores the exact set chosen for a server. An empty (or absent) list clears it. A set over a bound is refused (returns
 *  false) and changes nothing. Returns true when the set was taken. */
export function setDatabaseFilter(serverId, names) {
  if (!isServerId(serverId)) return false;
  const empty = !Array.isArray(names) || names.length === 0;
  const kept = empty ? null : cleanDatabaseNames(names);
  if (!empty && !kept) return false;
  if (kept) {
    if (!dbFilters.has(serverId) && dbFilters.size >= MAX_IDS) return false;
    dbFilters.set(serverId, kept);
  } else {
    dbFilters.delete(serverId);
  }
  const servers = {};
  for (const [id, list] of dbFilters) servers[id] = list;
  writeJson(KEY_DB_FILTER, { servers });
  return true;
}

/** True when at least one server has a saved database filter. A filter is keyed by the fleet card's server id, so a page that
 *  starts reading before the card arrives (#8554) cannot apply one and only starts when there is none to apply. */
export function hasDatabaseFilter() {
  return dbFilters.size > 0;
}

/* ─────────────────────────── PostgreSQL servers seen (#8554) ─────────────────────────── */

/** FNV-1a over the route's server name: a number to remember, never the name itself. A collision can skip or add an early start, hold the wrong
 *  reason line or hold the wrong band height for one server, which shifts the layout and nothing else. */
function nameHash(name) {
  let h = 0x811c9dc5;
  const text = String(name);
  for (let i = 0; i < text.length; i++) {
    h ^= text.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h;
}

/** True when a fleet card has called the server named by the route PostgreSQL in this browser before. */
export function isRememberedPostgres(routeName) {
  return pgServers.has(nameHash(routeName));
}

/** Notes what a fleet card said about the server named by the route: PostgreSQL adds it to the set, anything else takes it out. */
export function rememberEngine(routeName, isPostgres) {
  const h = nameHash(routeName);
  if (pgServers.has(h) === (isPostgres === true)) return;
  if (isPostgres === true) {
    pgServers.add(h);
    if (pgServers.size > MAX_PG_SERVERS) pgServers.delete(pgServers.values().next().value);
  } else {
    pgServers.delete(h);
  }
  writeJson(KEY_PG_SERVERS, { hashes: [...pgServers] });
}

/** True when the last fleet card this browser drew for the server named by the route had a reason sentence under the title (#12394). */
export function isRememberedReason(routeName) {
  return reasonServers.has(nameHash(routeName));
}

/** Notes whether the card just drawn for the server named by the route had a reason sentence: one that did adds it to the set, one that did not takes it out. */
export function rememberReason(routeName, hasReason) {
  const h = nameHash(routeName);
  if (reasonServers.has(h) === (hasReason === true)) return;
  if (hasReason === true) {
    reasonServers.add(h);
    if (reasonServers.size > MAX_REASON_SERVERS) reasonServers.delete(reasonServers.values().next().value);
  } else {
    reasonServers.delete(h);
  }
  writeJson(KEY_REASON_SERVERS, { hashes: [...reasonServers] });
}

/** True for a height this code could have stored: a whole number of pixels from 1 to MAX_HEADER_HEIGHT_PX. */
export function isHeaderHeight(n) {
  return Number.isInteger(n) && n > 0 && n <= MAX_HEADER_HEIGHT_PX;
}

/** True for a page width this code could have stored beside a page head's height: a whole number of pixels from 1 to MAX_HEADER_WIDTH_PX. */
export function isHeaderWidth(n) {
  return Number.isInteger(n) && n > 0 && n <= MAX_HEADER_WIDTH_PX;
}

/** The height in pixels the header band last drew for the server named by the route in this browser (#12486), or null when none is remembered. */
export function rememberedHeaderHeight(routeName) {
  const entry = headerHeights.get(nameHash(routeName));
  return entry === undefined ? null : entry.height;
}

/** The height the page head last drew at this page width (#12734), or null when none is remembered, it was drawn at another width, or it was stored with no width. */
export function rememberedHeaderHeightAt(routeName, width) {
  const entry = headerHeights.get(nameHash(routeName));
  return entry !== undefined && isHeaderWidth(width) && entry.width === width ? entry.height : null;
}

/** Notes the height the header band just drew, in whole pixels. A value that is not a height (no band on screen reads 0, or past the cap) leaves what was there.
 *  Every call moves the server to the newest end, so the entry dropped at the cap is the server opened longest ago. */
export function rememberHeaderHeight(routeName, px) {
  setHeaderHeight(routeName, px, null);
}

/** Notes the height the page head just drew with the page width it drew it at (#12734), replacing the pair held. A height or a width that is not one leaves what was there. */
export function rememberHeaderHeightAt(routeName, px, width) {
  if (isHeaderWidth(width)) setHeaderHeight(routeName, px, width);
}

function setHeaderHeight(routeName, px, width) {
  const height = typeof px === "number" ? Math.round(px) : NaN;
  if (!isHeaderHeight(height)) return;
  const h = nameHash(routeName);
  headerHeights.delete(h);
  headerHeights.set(h, { height, width });
  if (headerHeights.size > MAX_HEADER_HEIGHTS) headerHeights.delete(headerHeights.keys().next().value);
  writeHeaderHeights();
}

/** Drops the height remembered for the server named by the route, so its next visit holds none. */
export function forgetHeaderHeight(routeName) {
  if (!headerHeights.delete(nameHash(routeName))) return;
  writeHeaderHeights();
}

/** A band's entry is [hash, height]; a page head's is [hash, height, width]. */
function writeHeaderHeights() {
  writeJson(KEY_HEADER_HEIGHTS, { heights: [...headerHeights].map(([h, v]) => (v.width === null ? [h, v.height] : [h, v.height, v.width])) });
}

/** True for a tab note key this code could have stored: the engine, a slash and a tab id (#12588). */
export function isNoteKey(key) {
  return typeof key === "string" && /^(postgres|sqlserver)\/[a-z0-9_-]{1,40}$/.test(key);
}

/** True for a height this code could have stored: a whole number of pixels from 1 to MAX_NOTE_HEIGHT_PX. */
export function isNoteHeight(n) {
  return Number.isInteger(n) && n > 0 && n <= MAX_NOTE_HEIGHT_PX;
}

/** The height in pixels the tab note last drew for the engine and tab in this browser (#12588), or null when none is remembered. */
export function rememberedNoteHeight(key) {
  const h = noteHeights.get(key);
  return h === undefined ? null : h;
}

/** Notes the height the tab note just drew, in whole pixels, replacing the one remembered. A key or value this code would not store leaves what was there.
 *  A changed height moves the tab to the newest end, so the entry dropped at the cap is the one changed longest ago. */
export function rememberNoteHeight(key, px) {
  const height = typeof px === "number" ? Math.round(px) : NaN;
  if (!isNoteKey(key) || !isNoteHeight(height) || noteHeights.get(key) === height) return;
  noteHeights.delete(key);
  noteHeights.set(key, height);
  if (noteHeights.size > MAX_NOTE_HEIGHTS) noteHeights.delete(noteHeights.keys().next().value);
  writeJson(KEY_NOTE_HEIGHTS, { heights: [...noteHeights] });
}

/** Drops the height remembered for the engine and tab, so its next visit reserves one note line. */
export function forgetNoteHeight(key) {
  if (!noteHeights.delete(key)) return;
  writeJson(KEY_NOTE_HEIGHTS, { heights: [...noteHeights] });
}

/** The server id a fleet card gave the server named by the route when this browser last saw one, or null. */
export function rememberedServerId(routeName) {
  const id = serverIds.get(nameHash(routeName));
  return id === undefined ? null : id;
}

/** Notes the id a fleet card gave the server named by the route (#8554). A card with no usable id leaves what was there. */
export function rememberServerId(routeName, serverId) {
  if (!isServerId(serverId)) return;
  const h = nameHash(routeName);
  if (serverIds.get(h) === serverId) return;
  serverIds.delete(h);
  serverIds.set(h, serverId);
  if (serverIds.size > MAX_SERVER_IDS) serverIds.delete(serverIds.keys().next().value);
  writeJson(KEY_SERVER_IDS, { ids: [...serverIds] });
}

/** True for an engine edition a fleet card names (#12569): a whole number above 0. A SQL Server that never connected reports 0, which is no edition. */
export function isEngineEdition(n) {
  return Number.isInteger(n) && n > 0;
}

/** The engine edition a fleet card gave the server named by the route when this browser last saw one, or null. */
export function rememberedEngineEdition(routeName) {
  const e = engineEditions.get(nameHash(routeName));
  return e === undefined ? null : e;
}

/** Notes the engine edition a fleet card gave the server named by the route (#12569). A card with none, or with 0, leaves what was there. */
export function rememberEngineEdition(routeName, edition) {
  if (!isEngineEdition(edition)) return;
  const h = nameHash(routeName);
  if (engineEditions.get(h) === edition) return;
  engineEditions.delete(h);
  engineEditions.set(h, edition);
  if (engineEditions.size > MAX_ENGINE_EDITIONS) engineEditions.delete(engineEditions.keys().next().value);
  writeJson(KEY_ENGINE_EDITIONS, { editions: [...engineEditions] });
}

/* ─────────────────────────── alert count and acknowledgement ─────────────────────────── */

/** The instant of a stored alert_time in epoch ms. The store's instants are naive UTC, so a value with no zone is read as UTC. */
export function alertMs(value) {
  if (typeof value !== "string") return NaN;
  return Date.parse(/(Z|[+-]\d\d:?\d\d)$/.test(value) ? value : value + "Z");
}

/**
 * Per-server attention from a get_alert_badge_summary answer (#8551): one entry per server with at least one actionable
 * alert in the last 24 hours, { server_id, count, critical, latest_alert_time }. The store has already left out muted
 * rows (a mute rule suppressed them), dismissed rows, rows held for the digest and resolution rows (good news), the desktop badge's own rule, so
 * nothing is filtered or counted here and no row cap can cut a count short.
 */
export function summarizeBadges(servers) {
  const out = new Map();
  for (const r of Array.isArray(servers) ? servers : []) {
    if (!r || !isServerId(r.server_id) || !Number.isSafeInteger(r.count) || r.count < 1) continue;
    const t = alertMs(r.latest_alert_time);
    out.set(r.server_id, { count: r.count, critical: r.critical === true, latestMs: Number.isFinite(t) ? t : 0 });
  }
  return out;
}

/** Applies a fresh summary: an acknowledgement is cleared by an alert newer than it (ack-until-worse). */
export function updateAttention(servers) {
  attention = summarizeBadges(servers);
  let cleared = false;
  for (const [id, ackMs] of [...acks]) {
    const s = attention.get(id);
    if (s && s.latestMs > ackMs) {
      acks.delete(id);
      cleared = true;
    }
  }
  if (cleared) persistAcks();
  changed();
}

/** What a server's badge shows: { count, critical, show } - show is false while acknowledged or with nothing to show. */
export function attentionFor(serverId) {
  const s = attention.get(serverId);
  if (!s) return { count: 0, critical: false, show: false };
  return { count: s.count, critical: s.critical, show: s.count > 0 && !acks.has(serverId) };
}

export function isAcknowledged(serverId) {
  return acks.has(serverId);
}

function persistAcks() {
  const obj = {};
  for (const [id, t] of acks) obj[String(id)] = t;
  writeJson(KEY_ACKS, { acks: obj });
}

export function acknowledge(serverId, nowMs = Date.now()) {
  if (!isServerId(serverId)) return;
  acks.set(serverId, nowMs);
  persistAcks();
  changed();
}

const ATTENTION_TTL_MS = 30000;
let attentionRead = null;
let attentionReadAt = 0;

/**
 * Refreshes the badge counts with ONE get_alert_badge_summary read for the whole fleet (#8551: a few bytes per server,
 * where the page used to download the newest 1,000 alert rows and count them). Callers within the TTL share the one
 * request, so the sidebar poll and the fleet page cost the store one read per tick, not one each. A failed read leaves
 * the last counts in place.
 */
export function refreshAttention(readTool, now = Date.now()) {
  if (attentionRead && now - attentionReadAt < ATTENTION_TTL_MS) return attentionRead;
  attentionReadAt = now;
  attentionRead = Promise.resolve(readTool("get_alert_badge_summary", {}))
    .then((res) => {
      if (res && res.kind === "data" && res.data && Array.isArray(res.data.servers)) updateAttention(res.data.servers);
    })
    .catch(() => {
      attentionReadAt = 0;
    });
  return attentionRead;
}

/* ─────────────────────────── severity colours ─────────────────────────── */

/** The stored choice for a severity, or null for the palette default. Always a #rrggbb literal when not null. */
export function severityColor(severity) {
  return Object.prototype.hasOwnProperty.call(colors, severity) ? colors[severity] : null;
}

/** Sets one severity's colour. Anything but a #rrggbb literal clears the choice (the palette default). */
export function setSeverityColor(severity, value) {
  if (!SEVERITIES.includes(severity)) return;
  if (typeof value === "string" && HEX.test(value)) colors[severity] = value.toLowerCase();
  else delete colors[severity];
  writeJson(KEY_SEVERITY_COLORS, { colors });
  changed();
}

export function resetSeverityColors() {
  colors = {};
  writeJson(KEY_SEVERITY_COLORS, { colors });
  changed();
}

/** Puts the choices on a style declaration as --sev-* custom properties; a severity with no choice is removed. */
export function applySeverityColors(style) {
  if (!style || typeof style.setProperty !== "function" || typeof style.removeProperty !== "function") return;
  for (const sev of SEVERITIES) {
    const v = severityColor(sev);
    if (v) style.setProperty("--sev-" + sev, v);
    else style.removeProperty("--sev-" + sev);
  }
}

/* ─────────────────────────── sidebar ─────────────────────────── */

export function isSidebarCollapsed() {
  return sidebarCollapsed;
}

export function setSidebarCollapsed(collapsed) {
  sidebarCollapsed = collapsed === true;
  writeSidebar();
  changed();
}

/** Whether the sidebar's page links are folded away (#8578). Per browser, default expanded. */
export function isNavCollapsed() {
  return navCollapsed;
}

export function setNavCollapsed(collapsed) {
  navCollapsed = collapsed === true;
  writeSidebar();
  changed();
}

/** One writer for the sidebar key, so a change to one field never drops the others. */
function writeSidebar() {
  if (storeScope === null) {
    writeJson(KEY_SIDEBAR, { collapsed: sidebarCollapsed, navCollapsed, grouped: sidebarGrouped, collapsedGroups: [...sidebarGroups] });
    return;
  }
  /* At a front door the collapsed/grouped choices stay shared, the legacy groups stay as store mode left them, and this
     store's groups go under its own key. */
  const legacy = readJson(KEY_SIDEBAR);
  writeJson(KEY_SIDEBAR, { collapsed: sidebarCollapsed, navCollapsed, grouped: sidebarGrouped, collapsedGroups: legacy && Array.isArray(legacy.collapsedGroups) ? legacy.collapsedGroups : [] });
  writeJson(sidebarGroupsKey(), { collapsedGroups: [...sidebarGroups] });
}

/** Whether the sidebar lists servers grouped by tag (false: the flat list). */
export function isSidebarGrouped() {
  return sidebarGrouped;
}

export function setSidebarGrouped(grouped) {
  sidebarGrouped = grouped === true;
  writeSidebar();
  changed();
}

/** Whether a sidebar group (a tag id, "favourites" or "untagged") is collapsed. */
export function isSidebarGroupCollapsed(id) {
  return sidebarGroups.has(id);
}

/** Collapses or expands one sidebar group; an id that is neither a tag id nor a fixed group id is ignored. */
export function toggleSidebarGroup(id) {
  if (!isGroupId(id)) return;
  if (sidebarGroups.has(id)) sidebarGroups.delete(id);
  else if (sidebarGroups.size < MAX_IDS) sidebarGroups.add(id);
  writeSidebar();
  changed();
}

/** Whether a Custom Views sidebar group ("my" or "folder:" + name) is collapsed (#6214). */
export function isViewGroupCollapsed(id) {
  return viewGroups.has(id);
}

/** Collapses or expands one Custom Views sidebar group; an id that is neither "my" nor a "folder:" id is ignored. */
export function toggleViewGroup(id) {
  if (!isViewGroupId(id)) return;
  if (viewGroups.has(id)) viewGroups.delete(id);
  else if (viewGroups.size < MAX_VIEW_GROUPS) viewGroups.add(id);
  writeJson(KEY_VIEW_GROUPS, { collapsed: [...viewGroups] }, sessionStore);
  changed();
}

/**
 * Forgets which Custom Views folders were collapsed (#6214). A folder's name is the key, and a name can be one person's private
 * wording, so it is kept in sessionStorage only and an expired session clears it too. Quiet: no repaint (the
 * page is showing its signed-out state).
 */
export function clearViewGroups() {
  viewGroups = new Set();
  try {
    if (sessionStore) sessionStore.removeItem(KEY_VIEW_GROUPS);
  } catch {
    /* private mode: nothing was stored */
  }
}

reload();
