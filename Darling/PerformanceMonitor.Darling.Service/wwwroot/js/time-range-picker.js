/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * The web time range picker (#5562): a button naming the range, the resolved start, end and zone beside it, and a popup with the
 * short presets, the calendar periods (each with its current length), a text box that shows the parsed range BEFORE Apply (or
 * why it was refused), and a date and time pick. The grammar and every rule live in time-range.js (the twin of the desktop
 * model, pinned by the shared fixture); this file is only the DOM.
 *
 *   const picker = timeRangePicker({ spec, zone, reachHours, onChange: (spec, range) => redraw() });
 *   host.appendChild(picker.node);
 *   picker.window();      // { hours, asOf, live, startMs, endMs } for the reads, or null when the range cannot be resolved now
 *   picker.resolve();     // the resolved range at the current clock (a live range slides), or null
 *   picker.setSpec(spec); // hold a range without raising onChange
 *
 * Keyboard: Enter in the text box applies, Esc closes the popup and returns focus to the button. Presets and periods are real
 * buttons. A period longer than the reach (hours) or shorter than 5 minutes is disabled and says why. Nothing here touches the
 * document until the popup opens, and the popup's own listeners are removed when it closes.
 */

import { el } from "./util.js";
import {
  ROLLING_PRESETS,
  CALENDAR_PRESETS,
  browserZone,
  specId,
  specName,
  specFromId,
  relativeSpec,
  resolveSpec,
  parseRange,
  readWindow,
  reachRefusal,
  rollingOnlyRefusal,
  minSpanRefusal,
  reachText,
  sampleIntervalNote,
  wallText,
  displayRange,
  displayLabel,
} from "./time-range.js";

export const DEFAULT_REACH_HOURS = 168;

const DAY_MS = 86400000;
let pickerCount = 0;

/**
 * @param {object} [opts]
 * @param {object} [opts.spec] the range to start on (default the past day)
 * @param {string} [opts.zone] the IANA zone times are typed and shown in (default the browser's)
 * @param {string} [opts.locale] the BCP 47 locale the start and end are shown in beside the button, in the tooltip and in the
 *   preview (#10570; default the browser's). Typed text keeps the English grammar.
 * @param {() => number} [opts.now] the clock, epoch ms (default Date.now); tests give their own
 * @param {number} [opts.reachHours] the longest range the page's reads take, in hours (default 168); longer ones are greyed out
 * @param {number|null} [opts.sampleIntervalMs] the main collector's interval; a span with fewer than 3 samples shows a note
 * @param {object[]} [opts.extraPresets] quick choices added after the shared list (a read that reaches past 30 days offers its reach)
 * @param {(hours: number) => string} [opts.reachMessage] the reason a range past the reach is greyed out, for a page that is not "this page"
 *   (the server page says "This tab reads up to 7 days.")
 * @param {boolean} [opts.compact] hide the detail beside the button (it moves into the tooltip)
 * @param {boolean} [opts.rollingOnly] offer only "this long back from now" (#5562 R5, the FinOps pages): no calendar periods, no
 *   custom end, whole hours, at least one hour. A range outside that is greyed out or refused with the reason, never clamped.
 * @param {number} [opts.minSpanMs] a floor above the global 5 minutes for a page whose read cannot answer a shorter range
 * @param {number} [opts.stepMs] with rollingOnly, the unit a length must be a whole number of (default one hour; a daily read passes a day)
 * @param {string} [opts.label] the accessible name (default "Time range")
 * @param {(spec: object, range: object) => void} [opts.onChange] raised when the reader picks or applies a range
 */
export function timeRangePicker(opts = {}) {
  const zone = opts.zone || browserZone();
  const locale = opts.locale || undefined;
  const now = opts.now || (() => Date.now());
  const name = opts.label || "Time range";
  const previewId = "trp-preview-" + ++pickerCount;
  let spec = opts.spec || relativeSpec(DAY_MS);
  /* Longer quick choices a page adds when its read reaches past the 30 days the shared list stops at (#5562 review r1 M5): the longest
     choice a page offers is its reach. */
  let extraPresets = Array.isArray(opts.extraPresets) ? opts.extraPresets : [];
  let reach = opts.reachHours > 0 ? opts.reachHours : DEFAULT_REACH_HOURS;
  let sampleIntervalMs = opts.sampleIntervalMs || null;
  const onChange = opts.onChange || (() => {});
  let open = false;
  let popup = null;
  let textBox = null;
  let preview = null;
  let applyButton = null;
  let pending = null;
  let fromBox = null;
  let toBox = null;
  /* The end box's prefilled value while the held range is live; an end left at it still means "now" (#5562 review r1 M3). */
  let prefilledLiveEnd = null;
  /* The start box's prefilled value and the held start instant it came from. The box shows whole minutes and cannot say which pass of
     a repeated hour it means, so a start left at it keeps that instant, seconds and pass included (#10688). */
  let prefilledStart = null;
  /* The end box's prefilled value and the held end instant it came from, kept the way the start's is: a fixed range's end left at it
     keeps that instant, seconds and pass included (#10715). */
  let prefilledEnd = null;
  /* Whether the end box was ever moved off the value the popup filled in. A live range's end is "now" only while it never was: moved away
     and back to the opening minute it is a typed end, a fixed one (#10715). */
  let endEdited = false;
  /* The text the date boxes last wrote into the text box, so clearing a box clears that text and its preview, not a range typed since,
     and the held start and end instants that text's bounds stand for (null when that box was moved, or the end is "now"). While the text
     box still holds that text, every read of it (the preview, Enter, Apply) takes its bounds as those instants. Typing or pasting into
     the text box hands the range back to the text, so text typed over it, or pasted back as it was, is read as typed and a cleared box
     leaves it alone (#10715). */
  let pickedText = null;
  let pickedStartMs = null;
  let pickedEndMs = null;
  /* Why Apply is off when a cleared date box left the text box empty ("Enter a start time."), or null. It is shown in the preview and on
     the Apply button's title until the text box is typed in or both boxes hold a value again (#11227). */
  let boxReason = null;
  let removeDocumentListeners = null;

  const button = el("button", { type: "button", class: "trp-button", "aria-haspopup": "dialog", "aria-expanded": "false" });
  const detail = el("span", { class: "trp-detail" });
  const note = el("span", { class: "trp-note" });
  const popupSlot = el("div", { class: "trp-popup-slot" });
  const node = el("div", { class: "time-range-picker" + (opts.compact ? " trp-compact" : "") }, [button, detail, note, popupSlot]);

  /* The range as it resolves right now, or the error that stops it (a calendar period at exactly its start, say). */
  function current() {
    return resolveSpec(spec, now(), zone);
  }

  function draw() {
    const r = current();
    if (!r.ok) {
      button.textContent = specName(spec);
      button.setAttribute("aria-label", name + ": " + specName(spec) + ". " + r.error.message);
      detail.textContent = r.error.message;
      node.setAttribute("title", r.error.message);
      note.textContent = "";
      return;
    }
    const range = r.range;
    const text = spec.kind === "fixed" || spec.kind === "since" ? "Custom (" + range.length + ")" : specName(spec);
    const where = displayRange(range, locale);
    button.textContent = text;
    button.setAttribute("aria-label", name + ": " + text + ", " + where);
    detail.textContent = opts.compact ? "" : where;
    node.setAttribute("title", opts.compact ? text + ", " + where : "");
    const notes = [sampleIntervalNote(range.spanMs, sampleIntervalMs)].filter(Boolean);
    note.textContent = notes.join(" ");
  }

  function hold(next) {
    spec = next;
    draw();
  }

  /* Why this page cannot read the range, or null: past the reach, outside a rolling-only page's shape, or under its own floor. */
  function refusalFor(next, range) {
    const rolling = opts.rollingOnly ? rollingOnlyRefusal(next, range.spanMs, opts.minSpanMs || undefined, opts.stepMs || undefined) : null;
    if (rolling) return rolling;
    const tooShort = minSpanRefusal(range.spanMs, opts.minSpanMs);
    if (tooShort) return tooShort;
    const tooLong = reachRefusal(range.spanMs, reach);
    return tooLong && opts.reachMessage ? opts.reachMessage(reach) : tooLong;
  }

  function choose(next) {
    const r = resolveSpec(next, now(), zone);
    if (!r.ok) return r.error.message;
    const tooLong = refusalFor(next, r.range);
    if (tooLong) return tooLong;
    hold(next);
    close(true);
    onChange(next, r.range);
    return null;
  }

  /* One row of the popup lists: the name, the length it is right now, and why it is greyed out when it is. */
  function item(next, nowMs) {
    const r = resolveSpec(next, nowMs, zone);
    const why = !r.ok ? r.error.message : refusalFor(next, r.range);
    const selected = specId(next) === specId(spec);
    const children = [el("span", { class: "trp-item-name", text: specName(next) })];
    if (r.ok) children.push(el("span", { class: "trp-item-length", text: r.range.length }));
    if (why) children.push(el("span", { class: "trp-item-why", text: why }));
    const props = { type: "button", class: "trp-item" + (selected ? " trp-selected" : "") + (why ? " trp-disabled" : ""), "aria-pressed": selected ? "true" : "false" };
    if (why) {
      props["aria-disabled"] = "true";
      props.title = why;
    }
    const b = el("button", props, children);
    b.addEventListener("click", () => {
      if (why) return;
      choose(next);
    });
    return b;
  }

  /* Shows what the text box means, or why it does not mean anything, before Apply. */
  function showPreview() {
    pending = null;
    /* Only a cleared date box gives Apply a title (see boxReason), so every other read of the text starts with an empty one, which shows no
       tooltip (#11227). */
    applyButton.setAttribute("title", "");
    const text = textBox.value;
    if (text.trim() === "") {
      /* A cleared date box is why Apply is off: say so in the preview, which is announced, and on the button's title, not the generic hint
         (#11227). Enter on the empty text box reads the preview again, so the reason is kept in boxReason, not only drawn once. */
      preview.textContent = boxReason || "Type a range, or pick one on the left.";
      preview.className = boxReason ? "trp-preview trp-error" : "trp-preview";
      if (boxReason) applyButton.setAttribute("title", boxReason);
      applyButton.disabled = true;
      return;
    }
    const nowMs = now();
    let r = parseRange(text, nowMs, zone);
    const fromBoxes = pickedText !== null && text === pickedText;
    const keptStartMs = fromBoxes ? pickedStartMs : null;
    const keptEndMs = fromBoxes && r.ok && r.spec.kind === "fixed" ? pickedEndMs : null;
    if (r.ok && (keptStartMs !== null || keptEndMs !== null) && (r.spec.kind === "fixed" || r.spec.kind === "since")) {
      const kept = { ...r.spec };
      if (keptStartMs !== null) kept.startMs = keptStartMs;
      if (keptEndMs !== null) kept.endMs = keptEndMs;
      const k = resolveSpec(kept, nowMs, zone);
      r = k.ok ? { ok: true, range: k.range, spec: kept, error: null } : { ok: false, error: k.error.message };
    }
    let error = r.ok ? null : r.error;
    if (r.ok) {
      const tooLong = refusalFor(r.spec, r.range);
      if (tooLong) error = tooLong;
    }
    if (error) {
      preview.textContent = error;
      preview.className = "trp-preview trp-error";
      applyButton.disabled = true;
      return;
    }
    pending = r;
    const notes = [sampleIntervalNote(r.range.spanMs, sampleIntervalMs)].filter(Boolean);
    preview.textContent = [displayLabel(r.range, locale), ...notes].join(" ");
    preview.className = "trp-preview trp-ok";
    applyButton.disabled = false;
  }

  function apply() {
    if (!pending) {
      showPreview();
      if (!pending) return;
    }
    /* A draft can age between its preview and Apply (a since range grows with the clock, so it can pass the page's reach): the refusal shows in
       the preview and Apply goes off, so the click never does nothing without saying why (#10715). */
    const refused = choose(pending.spec);
    if (refused) {
      pending = null;
      preview.textContent = refused;
      preview.className = "trp-preview trp-error";
      applyButton.disabled = true;
    }
  }

  /* The date and time boxes write the typed form (in the picker's zone), so one path parses, previews and applies. */
  function pickChanged(fromEndBox) {
    if (fromEndBox && (prefilledEnd === null || toBox.value !== prefilledEnd.value)) endEdited = true;
    if (!fromBox.value || !toBox.value) {
      /* A cleared box names no range: the text it wrote, the preview of that text and Apply go with it (#10688). */
      if (pickedText !== null && textBox.value === pickedText) textBox.value = "";
      pickedText = null;
      pickedStartMs = null;
      pickedEndMs = null;
      /* With no text of its own to read, the cleared box is why Apply is off. Text typed or pasted over the boxes' own is still read as
         typed and keeps its own preview and Apply (#11227). */
      boxReason = textBox.value.trim() !== "" ? null : !fromBox.value && !toBox.value ? "Enter a start and an end time." : !fromBox.value ? "Enter a start time." : "Enter an end time.";
      showPreview();
      return;
    }
    boxReason = null;
    /* A live range stays live when only the start moves: the end box still holding the value the popup filled in is "now", not a typed end,
       so the text reads "<start> - now" (a since-range, kept refreshing by the page's poll) instead of freezing at the popup-open minute. */
    const endIsNow = prefilledLiveEnd !== null && !endEdited && toBox.value === prefilledLiveEnd;
    const endKept = !endIsNow && prefilledLiveEnd === null && prefilledEnd !== null && toBox.value === prefilledEnd.value;
    const endText = endIsNow ? "now" : endKept ? wallText(prefilledEnd.ms, zone) : toBox.value.replace("T", " ");
    const startKept = prefilledStart !== null && fromBox.value === prefilledStart.value;
    const startText = startKept ? wallText(prefilledStart.ms, zone) : fromBox.value.replace("T", " ");
    textBox.value = startText + " - " + endText;
    pickedText = textBox.value;
    pickedStartMs = startKept ? prefilledStart.ms : null;
    pickedEndMs = endKept ? prefilledEnd.ms : null;
    showPreview();
  }

  function buildPopup() {
    const nowMs = now();
    const r = current();
    textBox = el("input", { type: "text", class: "trp-text", "aria-label": "Type a time range", "aria-describedby": previewId, placeholder: opts.rollingOnly ? "6h, 3d, 2w" : "45m, last month, Oct 1 - Oct 2", autocomplete: "off", spellcheck: "false" });
    preview = el("div", { class: "trp-preview", id: previewId, role: "status", "aria-live": "polite" });
    applyButton = el("button", { type: "button", class: "btn trp-apply", text: "Apply" });
    fromBox = el("input", { type: "datetime-local", class: "trp-pick", "aria-label": "Range start", step: "60" });
    toBox = el("input", { type: "datetime-local", class: "trp-pick", "aria-label": "Range end", step: "60" });
    if (r.ok) {
      fromBox.value = wallText(r.range.startMs, zone).replace(" ", "T").slice(0, 16);
      toBox.value = wallText(r.range.endMs, zone).replace(" ", "T").slice(0, 16);
      prefilledLiveEnd = r.range.live ? toBox.value : null;
      prefilledStart = { value: fromBox.value, ms: r.range.startMs };
      prefilledEnd = { value: toBox.value, ms: r.range.endMs };
    } else {
      prefilledLiveEnd = null;
      prefilledStart = null;
      prefilledEnd = null;
    }
    endEdited = false;
    boxReason = null;
    pickedText = null;
    pickedStartMs = null;
    pickedEndMs = null;
    textBox.addEventListener("input", () => {
      boxReason = null;
      pickedText = null;
      pickedStartMs = null;
      pickedEndMs = null;
      showPreview();
    });
    textBox.addEventListener("keydown", (e) => {
      if (e.key === "Enter") {
        e.preventDefault();
        apply();
      }
    });
    applyButton.addEventListener("click", apply);
    fromBox.addEventListener("change", () => pickChanged(false));
    toBox.addEventListener("change", () => pickChanged(true));

    const quick = el("div", { class: "trp-column" }, [
      el("div", { class: "trp-heading", text: "Quick ranges" }),
      ...ROLLING_PRESETS.concat(extraPresets.filter((x) => !ROLLING_PRESETS.some((p) => specId(p) === specId(x)))).map((s) => item(s, nowMs)),
    ]);
    const periods = el("div", { class: "trp-column" }, [
      el("div", { class: "trp-heading", text: "Calendar periods" }),
      ...CALENDAR_PRESETS.map((s) => item(s, nowMs)),
    ]);
    /* A rolling-only page (#5562 R5) has no calendar periods and no start-and-end pick: its reads are "hours back from now". */
    const custom = el(
      "div",
      { class: "trp-column trp-custom" },
      opts.rollingOnly
        ? [el("div", { class: "trp-heading", text: "Type a length" }), textBox, preview, applyButton]
        : [
            el("div", { class: "trp-heading", text: "Type a range" }),
            textBox,
            preview,
            el("div", { class: "trp-heading", text: "Or pick a start and an end" }),
            el("div", { class: "trp-picks" }, [fromBox, el("span", { text: "to" }), toBox]),
            el("div", { class: "trp-zone", text: "Times are in " + zone.replace(/_/g, " ") + "." }),
            applyButton,
          ]
    );
    popup = el("div", { class: "trp-popup", role: "dialog", "aria-label": name + " options" }, opts.rollingOnly ? [quick, custom] : [quick, periods, custom]);
    popup.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        e.stopPropagation();
        close(true);
      }
    });
    showPreview();
  }

  function openPopup() {
    if (open) return;
    open = true;
    buildPopup();
    popupSlot.appendChild(popup);
    button.setAttribute("aria-expanded", "true");
    /* A click anywhere else closes the popup. The listener exists only while the popup is open. */
    const outside = (e) => {
      if (!node.contains || !node.contains(e.target)) close(false);
    };
    document.addEventListener("mousedown", outside);
    removeDocumentListeners = () => document.removeEventListener("mousedown", outside);
    if (textBox.focus) textBox.focus();
  }

  function close(refocus) {
    if (!open) return;
    open = false;
    if (removeDocumentListeners) removeDocumentListeners();
    removeDocumentListeners = null;
    if (popup) popupSlot.removeChild(popup);
    popup = null;
    button.setAttribute("aria-expanded", "false");
    if (refocus && button.focus) button.focus();
  }

  button.addEventListener("click", () => (open ? close(true) : openPopup()));
  button.addEventListener("keydown", (e) => {
    if (e.key === "Escape") close(true);
  });
  draw();

  return {
    node,
    /** The range as it resolves now, or null when it cannot be (a live range slides with the clock). */
    resolve() {
      const r = current();
      return r.ok ? r.range : null;
    },
    /** The window the reads take for the range now ({ hours, asOf, live, startMs, endMs }), or null. */
    window() {
      const r = current();
      return r.ok ? readWindow(r.range, now()) : null;
    },
    spec() {
      return spec;
    },
    /** Hold a range without raising onChange (a stored choice, a deep link). A spec the grammar can read back by id works too. */
    setSpec(next) {
      const s = typeof next === "string" ? specFromId(next) : next;
      if (s) hold(s);
    },
    /** Pick a range as if the reader had: holds it, closes the popup and raises onChange. Returns the refusal, or null. */
    select(next) {
      return choose(next);
    },
    /** Redraw the label and detail (a live range slides; call on a refresh tick). */
    refresh: draw,
    setReach(hours) {
      reach = hours > 0 ? hours : DEFAULT_REACH_HOURS;
      if (open) {
        close(false);
        openPopup();
      }
    },
    setSampleInterval(ms) {
      sampleIntervalMs = ms || null;
      draw();
    },
    /** Add quick choices longer than the shared list (the page's own reach); a popup that is open redraws. */
    setExtraPresets(specs) {
      extraPresets = Array.isArray(specs) ? specs : [];
      if (open) {
        close(false);
        openPopup();
      }
    },
    /** The longest range the page takes, in hours. */
    reachHours: () => reach,
    openPopup,
    close: () => close(true),
    isOpen: () => open,
    /** The longest range the page takes, in words ("7 days"). */
    reachText: () => reachText(reach),
  };
}
