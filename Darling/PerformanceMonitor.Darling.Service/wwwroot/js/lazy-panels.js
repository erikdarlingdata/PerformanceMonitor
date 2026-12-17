/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { el, mount, loadingStrip } from "./util.js";
import { getPanelSignal, setPanelSignal, loadingBodyClass } from "./panels.js";
import { keepScroll, refreshUnit, replaceNodes, settled } from "./refresh-in-place.js";

/* #11848: a panel starts its first read only when it comes within one screen height of the viewport. The Queries tab sent about 18 reads on
   open and again on every poll, and its slowest panels (Query Store) sit several screens down, so a reader who never scrolls paid for them,
   and so did the store and the read gate. A tab wraps each panel's factory in lazyPanel() or lazyPanels(): the page gets a placeholder that
   holds the panel's loading height (part B, panels.js loadingBodyClass) and no read is sent. The factory runs, and so the reads start, when
   the placeholder comes near, and the panel replaces the placeholder.
   A poll builds the tab again off screen, which costs nothing now (placeholders). A panel that has drawn and is near is read again and
   swapped in as before. One that is far away is only marked stale and is read again when it comes back near. A panel still waiting keeps
   waiting, and its read will use this poll's build. Without IntersectionObserver every factory runs at once, as it always did. */

const MARGIN = "100% 0px";

/* node -> { key, group, index } for a placeholder and for the node that replaced it. A group is the panels one factory makes (a fanout is one
   read for several panels), so they come in together. */
const origin = new WeakMap();
/* a drawn panel, far away at the last poll -> the group (built off screen, no read sent) that refreshes it when it comes near */
const stale = new WeakMap();
/* groups with placeholders on the page that still wait, for printing and for the UI smoke check, which need every panel */
const waiting = new Set();

const keyOf = (spec) => [spec.viz || "", spec.title || "", spec.span ?? 2].join("|");

function placeholder(spec) {
  const title = spec.title || "";
  /* #11930: the placeholder holds what its panel's loading shell holds, so the panel does not grow when it comes in: the height of its viz
     and of the note under a chart (`noteKind`, as panels.js loadingBodyClass reads it), and, for a panel with a picker row under its title
     (`pickerReserve`), that row (app.css `.picker-row-reserve`). */
  const body = el("div", { class: loadingBodyClass({ viz: spec.viz, noteKind: spec.noteKind }) }, [loadingStrip()]);
  const picker = spec.pickerReserve ? el("div", { class: "picker-row picker-row-reserve" }) : null;
  return el("div", { class: "panel card" + ((spec.span ?? 2) === 2 ? " span-2" : ""), "data-title": title }, [el("h3", {}, [title]), picker, body]);
}

/**
 * `factory` returns the panels (one node each, in the order of `specs`: `{ title, viz, noteKind, pickerReserve, span }`). With IntersectionObserver this returns a
 * placeholder for each and runs `factory` when one comes near. Without it, this is `factory()`.
 */
export function lazyPanels(specs, factory) {
  if (typeof globalThis.IntersectionObserver !== "function") return factory();
  /* A build that a newer one has aborted never runs. */
  Array.from(waiting).forEach((g) => { if (g.signal && g.signal.aborted) waiting.delete(g); });
  const group = { factory, signal: getPanelSignal(), keys: specs.map(keyOf), nodes: null, placeholders: null, grid: null };
  group.placeholders = specs.map((spec, index) => {
    const ph = placeholder(spec);
    origin.set(ph, { key: group.keys[index], group, index });
    return ph;
  });
  waiting.add(group);
  return group.placeholders;
}

/** lazyPanels for a factory that returns one node. */
export function lazyPanel(spec, factory) {
  const made = lazyPanels([spec], () => [factory()]);
  return Array.isArray(made) ? made[0] : made;
}

/** True when `nodes` (a tab's build) holds placeholders. */
export function hasLazyPanels(nodes) {
  return (Array.isArray(nodes) ? nodes : [nodes]).some((n) => origin.has(n));
}

/* Run the factory with the signal of the build it belongs to: it runs later, after a newer build may have set another. */
function realize(group) {
  if (group.nodes) return group.nodes;
  const prior = getPanelSignal();
  setPanelSignal(group.signal);
  try {
    group.nodes = group.factory();
  } finally {
    setPanelSignal(prior);
  }
  waiting.delete(group);
  group.nodes.forEach((n, index) => origin.set(n, { key: group.keys[index], group, index }));
  return group.nodes;
}

/* The placeholders become their panels, where they stand. */
function showInPlace(group) {
  if (group.nodes || !group.grid) return;
  const grid = group.grid;
  const fresh = realize(group);
  const kids = Array.from(grid.children);
  group.placeholders.forEach((ph, i) => {
    if (kids.includes(ph)) replaceNodes(grid, [ph], [fresh[i]]);
  });
}

/* The first node at or under `node` that has a box. A wrapper with `display: contents` has no box of its own, and a child the panel hid
   (`display: none`, as the empty time-slicer panel of Top Queries and Top Procedures does, #7416) measures zero, as does everything under it.
   Either one measured as the card would read as "at the top of the page" and the card would always count as near (#11848). */
function boxed(node) {
  if (node.getBoundingClientRect().height > 0) return node;
  if (node.style && node.style.display === "none") return null;
  for (const child of node.children || []) {
    const found = boxed(child);
    if (found) return found;
  }
  return null;
}

/* What stands for a panel's position: its first descendant with a box, the node itself when none has one. */
function measurable(node) {
  return boxed(node) || node;
}

function isNear(node) {
  const r = measurable(node).getBoundingClientRect();
  const h = globalThis.innerHeight || 0;
  return r.bottom >= -h && r.top <= 2 * h;
}

let observer = null;
const watching = new Map();

function unwatch(box) {
  if (watching.delete(box)) observer.unobserve(box);
}

/* Call `fn` once when `node` comes within a screen height of the viewport. Returns a function that stops the watch. */
function watch(node, fn) {
  const box = measurable(node);
  if (!observer) {
    observer = new IntersectionObserver(
      (entries) => entries.forEach((e) => {
        const f = e.isIntersecting ? watching.get(e.target) : null;
        if (f) f();
      }),
      { rootMargin: MARGIN }
    );
  }
  watching.set(box, fn);
  observer.observe(box);
  return () => unwatch(box);
}

/* A waiting group: its panels come in now when one is near, else when one comes near. */
function armWaiting(grid, group, near, cancels) {
  group.grid = grid;
  if (near) {
    showInPlace(group);
    return;
  }
  const stops = [];
  const go = () => {
    stops.forEach((s) => s());
    showInPlace(group);
  };
  group.placeholders.forEach((ph) => stops.push(watch(ph, go)));
  cancels.push(() => stops.forEach((s) => s()));
}

const groupsOf = (units) => Array.from(new Set(units.map((n) => origin.get(n).group)));

/**
 * Start the placeholders `grid` was just given: those near the viewport read at once, the others when they come near. Returns a cancel
 * function, which a newer render calls.
 */
export function watchLazyGrid(grid) {
  const kids = Array.from(grid.children).filter((n) => origin.has(n));
  const cancels = [];
  if (!kids.length) return () => {};
  /* Every position is read before any panel is swapped in, so the page lays out once. */
  const near = new Map(kids.map((n) => [n, isNear(n)]));
  groupsOf(kids).forEach((g) => armWaiting(grid, g, g.placeholders.some((p) => near.get(p)), cancels));
  return () => cancels.forEach((c) => c());
}

/**
 * The poll for a tab built from placeholders (`staged`, no read sent): `live` is the grid on screen. A panel that has drawn and is near,
 * or has not finished drawing, is read again and swapped in (refreshUnit). A panel that has drawn and is far away is marked stale, and read
 * again when it comes near. A placeholder still on the page stays, and takes this build's factory. Returns a cancel function.
 */
export function refreshLazyGrid(live, staged) {
  const olds = Array.from(live.children);
  const alike = staged.length === olds.length && staged.every((n, i) => origin.has(olds[i]) && origin.get(n).key === origin.get(olds[i]).key);
  if (!alike) {
    keepScroll(() => mount(live, staged));
    return watchLazyGrid(live);
  }
  const near = new Map(olds.map((n) => [n, isNear(n)]));
  const cancels = [];
  groupsOf(staged).forEach((g) => {
    const members = g.placeholders.map((p) => olds[staged.indexOf(p)]);
    const was = origin.get(members[0]).group;
    if (!was.nodes) {
      waiting.delete(was);
      g.placeholders = members;
      members.forEach((n, index) => origin.set(n, { key: g.keys[index], group: g, index }));
      armWaiting(live, g, members.some((n) => near.get(n)), cancels);
      return;
    }
    const refresh = () => {
      const fresh = realize(g);
      members.forEach((old, i) => {
        stale.delete(old);
        cancels.push(refreshUnit(live, old, fresh[i]));
      });
    };
    if (members.some((n) => near.get(n) || !settled(n))) {
      refresh();
      return;
    }
    waiting.delete(g);
    members.forEach((n) => stale.set(n, g));
    const stops = [];
    const go = () => {
      stops.forEach((s) => s());
      if (members.every((n) => stale.get(n) === g)) refresh();
    };
    members.forEach((n) => stops.push(watch(n, go)));
    cancels.push(() => stops.forEach((s) => s()));
  });
  return () => cancels.forEach((c) => c());
}

/* Printing, and the UI smoke check, need every panel: a placeholder still waiting reads now. */
if (typeof globalThis.addEventListener === "function") {
  globalThis.addEventListener("beforeprint", () => Array.from(waiting).forEach(showInPlace));
}
