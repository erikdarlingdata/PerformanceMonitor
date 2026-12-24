/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * Keeps typed work in the view, notebook and alert-rule editors (#12975). An editor has unsaved edits while what it would save
 * differs from what it loaded or last saved. One editor is open at a time, so its state is module-level.
 */

import { el, isSessionExpired } from "./util.js";

let open = null;

const isDirty = (e) => (e.discard ? e.hasEdits() : e.form.isConnected && JSON.stringify(e.snapshot()) !== e.baseline);

function close(e) {
  if (open !== e) return;
  removeAsk(e);
  open = null;
  window.onbeforeunload = null;
}

function removeAsk(e) {
  if (e.ask && e.ask.parentNode) e.ask.parentNode.removeChild(e.ask);
  e.ask = null;
}

function showAsk(e, { text, leaveLabel, stayLabel, onLeave, onStay }) {
  removeAsk(e);
  const prior = document.activeElement;
  const stay = el("button", { class: "btn small", type: "button", text: stayLabel });
  const leave = el("button", { class: "btn small danger", type: "button", text: leaveLabel });
  stay.addEventListener("click", () => {
    removeAsk(e);
    if (onStay) onStay();
    if (prior && prior.isConnected && typeof prior.focus === "function") prior.focus();
  });
  leave.addEventListener("click", () => {
    if (e.discard) {
      /* The page can stay (its server picker), so it stays watched. An address change closes it, as it is clean. */
      removeAsk(e);
      e.discard();
    } else {
      close(e);
    }
    onLeave();
  });
  e.ask = el("div", { class: "strip notice", role: "alertdialog", "aria-label": "Unsaved edits" }, [
    el("div", { text }),
    el("div", { class: "editor-footer" }, [stay, leave]),
  ]);
  e.main.insertBefore(e.ask, e.main.firstChild);
  stay.focus(); /* also scrolls the question into view */
}

/* The router draws nothing once the session has expired, so leaving a kept editor then reloads into the sign-in page. */
function goTo(hash) {
  location.hash = hash;
  if (isSessionExpired()) location.reload();
}

const historyLength = () => (typeof history === "undefined" ? 0 : history.length);

function watch(e) {
  if (open) close(open);
  open = e;
  window.onbeforeunload = (event) => {
    if (!isDirty(e)) return;
    event.preventDefault();
    event.returnValue = "";
  };
}

/**
 * Watches a page that keeps its typed work in module drafts and redraws its body (#12805). `hasEdits()` says whether a draft holds
 * unsaved work and `discard()` drops every draft. `samePage(hash)`, when given, says whether another address shows this same page, so
 * going there loses nothing. A repeat call for the page already watched changes nothing.
 */
export function watchDrafts(main, hasEdits, discard, samePage) {
  if (open && open.discard === discard && open.main === main && open.hash === location.hash) {
    dropSettledAsk();
    return;
  }
  watch({ main, hasEdits, discard, samePage, hash: location.hash, historyLength: historyLength(), ask: null });
}

/** Takes the question away once the edits it asks about are gone. */
export function dropSettledAsk() {
  if (open && open.ask && !isDirty(open)) removeAsk(open);
}

/**
 * Starts watching the editor just drawn in `main`. `snapshot()` returns what a save would send now. Call it once the form is
 * built, since drawing a form fills in missing defaults.
 */
export function watchUnsavedEdits(main, snapshot) {
  const e = { main, form: main.firstChild, snapshot, baseline: JSON.stringify(snapshot()), hash: location.hash, historyLength: historyLength(), ask: null };
  watch(e);
  return {
    /** False once the person has left the editor, so a save that lands later does not move them. */
    isOpen: () => open === e,
    /** The text to hand to `saved` when the save that sends it succeeds. */
    capture: () => JSON.stringify(snapshot()),
    /** Records a successful save. Returns true when more was typed while it ran. */
    saved: (sent) => {
      e.baseline = sent;
      return isDirty(e);
    },
    /** Goes to another page without asking: the work is saved or deleted. */
    leaveTo: (hash) => {
      close(e);
      goTo(hash);
    },
    /** Runs `reload` (which draws the editor again from the store), asking first when that loses typed work. */
    confirmReload: (reload) => {
      if (!isDirty(e)) {
        close(e);
        reload();
        return;
      }
      showAsk(e, {
        text: "Reloading the latest version removes the edits you have not saved.",
        leaveLabel: "Reload without saving",
        stayLabel: "Stay",
        onLeave: reload,
      });
    },
  };
}

/** Asks before `go` when the open editor has unsaved edits. Returns true when it asked, so the caller must stop. */
export function askBeforeLeaving(go, onStay) {
  if (!open || !isDirty(open)) return false;
  showAsk(open, { text: "This page has unsaved edits.", leaveLabel: "Leave without saving", stayLabel: "Stay", onLeave: go, onStay });
  return true;
}

/**
 * The router's first question on every address change and poll. Returns true when the open editor must stay as it is: a changed
 * address is put back and the person is asked.
 */
export function holdForUnsavedEdits() {
  const e = open;
  if (!e) return false;
  const target = location.hash;
  if (!isDirty(e)) {
    if (target !== e.hash) {
      close(e);
      if (isSessionExpired()) location.reload();
    }
    return false;
  }
  if (target !== e.hash && e.samePage && e.samePage(target)) {
    e.hash = target;
    e.historyLength = history.length;
    return false;
  }
  if (target !== e.hash) {
    /* A link added a history entry, which takes the editor's address. Back did not, so the entry it reached is kept. */
    if (history.length > e.historyLength) history.replaceState(null, "", e.hash);
    else history.pushState(null, "", e.hash);
    e.historyLength = history.length;
    askBeforeLeaving(() => goTo(target));
    return true;
  }
  /* A page with drafts draws them again, so its poll goes on. */
  return !e.discard;
}

/** The session expired. Returns true when the open editor has unsaved edits and stays on the page, with a strip that says so. */
export function keepEditsAfterSessionExpiry() {
  if (!open || !isDirty(open)) {
    if (open) close(open);
    return false;
  }
  const strip = el("div", { class: "strip error", role: "alert" }, [
    "Your session has expired. Your unsaved edits are still on this page. ",
    el("a", { href: location.pathname + location.search + location.hash, target: "_blank", rel: "noopener", text: "Sign in again in a new tab" }),
    ", then save here.",
  ]);
  open.main.insertBefore(strip, open.main.firstChild);
  return true;
}

/** The strip an editor shows when a save succeeded but more was typed while it ran. */
export function savedWithNewerEditsStrip() {
  return el("div", { class: "strip notice", role: "status", text: "Saved. What you typed during the save is not saved yet." });
}
