/* Drives the web time range picker (wwwroot/js/time-range-picker.js, #5562) in a small stand-in DOM and prints what it did as one
   line of JSON. WebTimeRangePickerTests starts it as
       node time-range-picker-harness.mjs <path to wwwroot/js>
   The js tree is copied into a scratch folder (so util.js's `el` builder, the picker's one import beside time-range.js, loads as an
   ES module) and imported. The DOM is a node tree of plain objects that can fire events up through their parents; the clock and the
   zone are the picker's own options, so the run does not depend on the machine's. The process runs at UTC (#10688), so a display
   zone the picker ignored shows as UTC wall times, not as the New York ones a host in New York would print anyway. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

process.env.TZ = "UTC";

const jsDir = process.argv[process.argv.length - 1];

class FakeEl {
  constructor(tag, text) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.dataset = {};
    this.style = {};
    this.listeners = {};
    this.parentNode = null;
    this.className = "";
    this.value = "";
    this.disabled = false;
    this.text = text == null ? null : String(text);
  }
  get firstChild() {
    return this.children[0] || null;
  }
  appendChild(child) {
    child.parentNode = this;
    this.children.push(child);
    return child;
  }
  removeChild(child) {
    const i = this.children.indexOf(child);
    if (i >= 0) this.children.splice(i, 1);
    child.parentNode = null;
    return child;
  }
  contains(other) {
    for (let n = other; n; n = n.parentNode) if (n === this) return true;
    return false;
  }
  setAttribute(name, value) {
    this.attrs[name] = String(value);
  }
  removeAttribute(name) {
    delete this.attrs[name];
  }
  getAttribute(name) {
    return name in this.attrs ? this.attrs[name] : null;
  }
  addEventListener(type, fn) {
    (this.listeners[type] ||= []).push(fn);
  }
  focus() {
    document.activeElement = this;
  }
  set textContent(value) {
    this.children = [];
    this.text = String(value);
  }
  get textContent() {
    return (this.text || "") + this.children.map((c) => c.textContent).join("");
  }
}

const documentListeners = {};
globalThis.Node = FakeEl;
globalThis.document = {
  activeElement: null,
  createElement: (tag) => new FakeEl(tag),
  createElementNS: (ns, tag) => new FakeEl(tag),
  createTextNode: (text) => new FakeEl("#text", text),
  addEventListener: (type, fn) => (documentListeners[type] ||= []).push(fn),
  removeEventListener: (type, fn) => {
    const list = documentListeners[type] || [];
    const i = list.indexOf(fn);
    if (i >= 0) list.splice(i, 1);
  },
};

/* Fire an event at a node and let it bubble up through its parents, unless a listener stops it. */
function fire(target, type, extra = {}) {
  let stopped = false;
  const event = { type, target, key: extra.key, preventDefault() {}, stopPropagation() { stopped = true; }, ...extra };
  for (let n = target; n && !stopped; n = n.parentNode) for (const fn of n.listeners[type] || []) fn(event);
  return event;
}
const walkAll = (root, test, out = []) => {
  if (test(root)) out.push(root);
  root.children.forEach((c) => walkAll(c, test, out));
  return out;
};
const byClass = (root, cls) => walkAll(root, (n) => (n.className || "").split(" ").includes(cls));
/* Intl writes a narrow or no-break space before AM and PM on some ICU versions; the run reads either as a plain space. */
const flat = (s) => (s == null ? s : String(s).replace(/[  ]/g, " "));
const text = (node) => (node ? flat(node.textContent) : null);

const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "time-range-picker-"));
let picker;
let tr;
/* Two more instances of time-range.js, each with its own empty formatter cache: a cold module, as a page's first call finds it. */
let coldEmpty;
let coldNull;
try {
  fs.cpSync(jsDir, scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, "package.json"), '{ "type": "module" }');
  picker = await import(pathToFileURL(path.join(scratch, "time-range-picker.js")).href);
  tr = await import(pathToFileURL(path.join(scratch, "time-range.js")).href);
  coldEmpty = await import(pathToFileURL(path.join(scratch, "time-range.js")).href + "?cold-empty");
  coldNull = await import(pathToFileURL(path.join(scratch, "time-range.js")).href + "?cold-null");
} finally {
  fs.rmSync(scratch, { recursive: true, force: true });
}

const NOW = Date.parse("2026-10-08T11:01:00Z");
const ZONE = "America/New_York";
const make = (extra = {}) => {
  documentListeners.mousedown = [];
  const changes = [];
  const p = picker.timeRangePicker({ zone: ZONE, locale: "en-US", now: () => NOW, onChange: (spec, range) => changes.push({ id: tr.specId(spec), label: range.label }), ...extra });
  const root = new FakeEl("div");
  root.appendChild(p.node);
  return { p, root, changes, button: byClass(p.node, "trp-button")[0] };
};
const items = (root) => byClass(root, "trp-item").map((b) => ({ name: text(byClass(b, "trp-item-name")[0]), length: text(byClass(b, "trp-item-length")[0]), why: text(byClass(b, "trp-item-why")[0]), disabled: b.attrs["aria-disabled"] === "true", pressed: b.attrs["aria-pressed"] }));
const itemNamed = (root, name) => byClass(root, "trp-item").find((b) => text(byClass(b, "trp-item-name")[0]) === name);
const typeInto = (root, value) => {
  const box = byClass(root, "trp-text")[0];
  box.value = value;
  fire(box, "input");
  return { preview: text(byClass(root, "trp-preview")[0]), previewClass: byClass(root, "trp-preview")[0].className, applyDisabled: byClass(root, "btn")[0].disabled };
};

const found = {};

/* 1. The closed picker: the button names the range, the detail has the resolved start, end and zone. */
{
  const { p, button } = make();
  const detail = byClass(p.node, "trp-detail")[0];
  found.closed = { button: text(button), detail: text(detail), ariaLabel: flat(button.attrs["aria-label"]), expanded: button.attrs["aria-expanded"], haspopup: button.attrs["aria-haspopup"], windowHours: p.window().hours, windowAsOf: p.window().asOf };
}

/* 2. Opening: presets, calendar periods with their current lengths, the reach greying the long ones out with the reason. */
{
  const { p, root, button } = make();
  fire(button, "click");
  const popup = byClass(root, "trp-popup")[0];
  found.open = {
    disabled: items(root).filter((i) => i.disabled).map((i) => i.name + ' | ' + i.why),
    expanded: button.attrs["aria-expanded"],
    role: popup.attrs.role,
    dialogLabel: popup.attrs["aria-label"],
    items: items(root),
    textLabel: byClass(root, "trp-text")[0].attrs["aria-label"],
    pickLabels: byClass(root, "trp-pick").map((b) => b.attrs["aria-label"]),
    documentMousedownListeners: (documentListeners.mousedown || []).length,
    focusedText: document.activeElement === byClass(root, "trp-text")[0],
    from: byClass(root, "trp-pick")[0].value,
    to: byClass(root, "trp-pick")[1].value,
  };
  void p;
}

/* 3. Typing shows the parsed range before Apply; Enter applies it. */
{
  const { p, root, changes, button } = make();
  fire(button, "click");
  found.typedOk = typeInto(root, "45m");
  const box = byClass(root, "trp-text")[0];
  fire(box, "keydown", { key: "Enter" });
  found.typedApplied = { changes, button: text(button), open: p.isOpen(), expanded: button.attrs["aria-expanded"], docListeners: (documentListeners.mousedown || []).length, window: p.window() };
}

/* 4. Refusals are shown and Enter does nothing: under 5 minutes, past the reach, nonsense. */
{
  const { p, root, changes, button } = make();
  fire(button, "click");
  found.tooShort = typeInto(root, "3m");
  fire(byClass(root, "trp-text")[0], "keydown", { key: "Enter" });
  found.tooLong = typeInto(root, "last month");
  fire(byClass(root, "trp-text")[0], "keydown", { key: "Enter" });
  found.nonsense = typeInto(root, "banana");
  found.empty = typeInto(root, "");
  found.refusedChanges = changes.length;
  found.stillOpen = p.isOpen();
}

/* 5. Esc closes and returns focus to the button, from the text box (the key bubbles) and from the button. */
{
  const { p, root, button } = make();
  fire(button, "click");
  fire(byClass(root, "trp-text")[0], "keydown", { key: "Escape" });
  found.escape = { open: p.isOpen(), focusOnButton: document.activeElement === button, expanded: button.attrs["aria-expanded"], popups: byClass(root, "trp-popup").length, docListeners: (documentListeners.mousedown || []).length };
}

/* 6. A press outside closes the popup without raising a change; one inside does not. */
{
  const { p, root, changes, button } = make();
  fire(button, "click");
  const inside = (documentListeners.mousedown || [])[0];
  inside({ target: byClass(root, "trp-text")[0] });
  const stillOpen = p.isOpen();
  inside({ target: new FakeEl("div") });
  found.outside = { stillOpenAfterInside: stillOpen, openAfterOutside: p.isOpen(), changes: changes.length, docListeners: (documentListeners.mousedown || []).length };
}

/* 7. A preset applies at once; a greyed-out one does nothing; a calendar period holds its spec. */
{
  const { p, root, changes, button } = make();
  fire(button, "click");
  fire(itemNamed(root, "Past 15 minutes"), "click");
  const afterPreset = { changes: [...changes], button: text(button), open: p.isOpen() };
  fire(button, "click");
  fire(itemNamed(root, "Past 30 days"), "click");
  const afterDisabled = { changes: changes.length, open: p.isOpen() };
  fire(itemNamed(root, "Previous Week"), "click");
  found.presets = { afterPreset, afterDisabled, afterPeriod: { changes: [...changes], button: text(button), detail: text(byClass(p.node, "trp-detail")[0]), window: p.window() } };
}

/* 8. The date and time boxes write the typed form and preview it. */
{
  const { root, button } = make();
  fire(button, "click");
  const [from, to] = byClass(root, "trp-pick");
  from.value = "2026-10-01T13:00";
  fire(from, "change");
  const afterOne = byClass(root, "trp-text")[0].value;
  to.value = "2026-10-01T15:00";
  fire(to, "change");
  found.picked = { afterOne, text: byClass(root, "trp-text")[0].value, preview: text(byClass(root, "trp-preview")[0]) };
}

/* 9. Compact hides the detail (it moves to the tooltip); the sample-interval and data-start notes appear; select() refuses what is not allowed. */
{
  const compact = make({ compact: true });
  const detail = byClass(compact.p.node, "trp-detail")[0];
  found.compact = { detail: text(detail), title: flat(compact.p.node.attrs.title) };
  const shortOne = make({ spec: tr.relativeSpec(5 * 60000), sampleIntervalMs: 5 * 60000 });
  found.notes = { short: text(byClass(shortOne.p.node, "trp-note")[0]) };
  const m = make();
  found.select = { tooLong: m.p.select(tr.relativeSpec(30 * 86400000)), tooShort: m.p.select(tr.relativeSpec(60000)), ok: m.p.select(tr.relativeSpec(3600000)), changes: m.changes.map((c) => c.id) };
}

/* 10. The reach comes from a catalog entry's max_hours when it carries one; a picker with that reach offers the long periods. */
{
  const entry = { name: "get_x", params: [{ name: "hours", type: "int", max_hours: 2160 }] };
  const reach = tr.reachHours(entry);
  const { root, button } = make({ reachHours: reach });
  fire(button, "click");
  const interval = tr.collectorIntervalMs({ params: [{ name: "hours", collector_interval_minutes: 5 }] });
  found.reach = { interval, noInterval: tr.collectorIntervalMs({ params: [] }), reach, none: tr.reachHours({ name: "y", params: [] }), absent: tr.reachHours(null), items: items(root).filter((i) => i.disabled).map((i) => i.name) };
}

/* 11. A live range slides: refresh() redraws at the clock it is given. setSpec reads an id back. */
{
  let clock = NOW;
  const { p, button } = make({ now: () => clock, spec: tr.relativeSpec(3600000) });
  const first = text(byClass(p.node, "trp-detail")[0]);
  clock = NOW + 3600000;
  p.refresh();
  const second = text(byClass(p.node, "trp-detail")[0]);
  p.setSpec("previous-month");
  found.slides = { first, second, afterSetSpec: text(button), specId: tr.specId(p.spec()) };
}

/* 12. Review r1 M3: on a live range, editing only the start box keeps the end as "now"; typing an end makes it a fixed pair. */
{
  const { root, button, p } = make({ spec: tr.relativeSpec(4 * 3600000) });
  fire(button, "click");
  const [from, to] = byClass(root, "trp-pick");
  const original = from.value;
  from.value = "2026-10-08T05:00";
  fire(from, "change");
  const startOnly = byClass(root, "trp-text")[0].value;
  to.value = "2026-10-08T07:00";
  fire(to, "change");
  found.liveEnd = { original, startOnly, edited: byClass(root, "trp-text")[0].value };
}

/* 13. Review r1 M2: a fixed range whose end is at or after now is a live range ending now (no as_of); one that has ended keeps its as_of. */
{
  const { p } = make({ spec: tr.fixedSpec(NOW - 3 * 3600000, NOW + 3600000) });
  const past = make({ spec: tr.fixedSpec(NOW - 3 * 3600000, NOW - 3600000) });
  found.futureEnd = { future: p.window(), past: past.p.window() };
}

/* 14. Review r2 M1: a fixed range that starts in the future is refused with its reason, and Apply stays off; nothing is held or sent. */
{
  const { root, button, changes } = make();
  fire(button, "click");
  const typed = typeInto(root, "Dec 25 2030 - Dec 26 2030");
  found.futureStart = { ...typed, changes: changes.length };
}

/* 15. #10570: a German picker shows its start and end in German beside the button, in the tooltip and in the preview, with the year only
   when the range reaches into another year and the seconds on a fixed range that has them. The range it raises keeps the fixed label. */
{
  const { p, root, button, changes } = make({ locale: "de-DE" });
  const closed = { detail: text(byClass(p.node, "trp-detail")[0]), ariaLabel: flat(button.attrs["aria-label"]) };
  const compact = make({ locale: "de-DE", compact: true });
  fire(button, "click");
  const typed = typeInto(root, "45m");
  fire(byClass(root, "trp-text")[0], "keydown", { key: "Enter" });
  fire(button, "click");
  const otherYear = typeInto(root, "Dec 30 2025 - Jan 2 2026").preview;
  const seconds = typeInto(root, "Oct 1 1:00:30 pm - 3:00 pm").preview;
  const us = make();
  fire(us.button, "click");
  const usOtherYear = typeInto(us.root, "Dec 30 2025 - Jan 2 2026").preview;
  found.german = { ...closed, title: flat(compact.p.node.attrs.title), preview: typed.preview, applied: changes.map((c) => c.label), afterApply: text(byClass(p.node, "trp-detail")[0]), otherYear, seconds, usOtherYear };
}

const detailOf = (made) => text(byClass(made.p.node, "trp-detail")[0]);
const previewState = (root) => ({ text: byClass(root, "trp-text")[0].value, preview: text(byClass(root, "trp-preview")[0]), previewClass: byClass(root, "trp-preview")[0].className, applyDisabled: byClass(root, "btn")[0].disabled, applyTitle: byClass(root, "btn")[0].getAttribute("title") });

/* 16. #10688: seconds show only on a fixed range. At a now with seconds (07:01:30 in New York) a live range's bounds carry them, and
   the text still shows whole minutes. */
{
  const now30 = () => NOW + 30000;
  found.liveSeconds = {
    relative: detailOf(make({ now: now30, spec: tr.relativeSpec(3600000) })),
    /* The since start sits at :30 seconds, so a start that showed its seconds would show in this text (#10715). */
    since: detailOf(make({ now: now30, spec: tr.sinceSpec(NOW - 3600000 + 30000) })),
    today: detailOf(make({ now: now30, spec: tr.calendarSpec("today") })),
  };
}

/* 17. #10688: the year shows when the range crosses the locale's own calendar's year line. Jan 5 2026 is in the Persian year 1404 and
   the now (Oct 8 2026) in 1405, so a Persian-calendar picker shows the year where a Gregorian one does not. */
{
  const persian = make({ locale: "en-US-u-ca-persian" });
  fire(persian.button, "click");
  const gregorian = make();
  fire(gregorian.button, "click");
  found.otherCalendar = { persian: typeInto(persian.root, "Jan 5 2026 - Jan 6 2026").preview, gregorian: typeInto(gregorian.root, "Jan 5 2026 - Jan 6 2026").preview };
}

/* 18. #10688: a bound in the fall-back hour carries its offset in the locale text: the first 01:10 and the second 01:50. */
{
  const us = make();
  fire(us.button, "click");
  const de = make({ locale: "de-DE" });
  fire(de.button, "click");
  found.fallBack = { us: typeInto(us.root, "Nov 2 2025 1:10 am - 1:50 am").preview, de: typeInto(de.root, "Nov 2 2025 1:10 am - 1:50 am").preview };
}

/* 19. #10688: clearing a date box before Apply clears the text it wrote, its preview and Apply; Enter and Apply then raise nothing. A
   range typed after that is not the boxes' text, so clearing a box again leaves it and its preview alone. */
{
  const { p, root, button, changes } = make();
  fire(button, "click");
  /* The popup's nodes are held here, so a popup an old build closes on Enter still reads back. */
  const popup = byClass(root, "trp-popup")[0];
  const [from, to] = byClass(popup, "trp-pick");
  const box = byClass(popup, "trp-text")[0];
  from.value = "2026-10-01T13:00";
  fire(from, "change");
  to.value = "2026-10-01T15:00";
  fire(to, "change");
  const picked = previewState(popup);
  to.value = "";
  fire(to, "change");
  const cleared = previewState(popup);
  fire(box, "keydown", { key: "Enter" });
  fire(byClass(popup, "btn")[0], "click");
  const afterEnterAndApply = { changes: changes.length, open: p.isOpen(), ...previewState(popup) };
  box.value = "45m";
  fire(box, "input");
  from.value = "";
  fire(from, "change");
  found.clearedBox = { picked, cleared, afterEnterAndApply, typedThenCleared: previewState(popup) };
}

/* 20. #10688: editing only the end keeps the held start instant. The held range starts at the second 01:30:15 of the fall-back night
   (06:30:15Z, -05:00); the start box shows 01:30, which read back would be the first pass (05:30Z, -04:00) without its seconds. */
{
  const start = Date.parse("2025-11-02T06:30:15Z");
  const { p, root, button, changes } = make({ spec: tr.fixedSpec(start, Date.parse("2025-11-02T08:00:00Z")) });
  fire(button, "click");
  const popup = byClass(root, "trp-popup")[0];
  const [from, to] = byClass(popup, "trp-pick");
  const box = byClass(popup, "trp-text")[0];
  const opened = { from: from.value, to: to.value };
  /* An end at the second 01:30 is before the kept start: refused, and Enter does not fall back to the box's wall minutes. */
  to.value = "2025-11-02T01:30";
  fire(to, "change");
  const endBeforeKept = previewState(popup);
  fire(box, "keydown", { key: "Enter" });
  const refusedChanges = changes.length;
  if (!p.isOpen()) fire(button, "click");
  const reopened = byClass(root, "trp-popup")[0];
  const [, to2] = byClass(reopened, "trp-pick");
  to2.value = "2025-11-02T04:00";
  fire(to2, "change");
  const endOnly = previewState(reopened);
  fire(byClass(reopened, "trp-text")[0], "keydown", { key: "Enter" });
  found.keptStart = { opened, endBeforeKept, refusedChanges, endOnly, applied: changes.map((c) => c.id) };
}

/* 21. #10688: a picker given no locale shows the browser's own, in the picker's zone. Node runs at UTC and its default locale is made
   German here, so a hardcoded English default or a display zone left to the host shows in the text. On a cold module an empty or
   null locale is the browser's too, not Intl's refusal. */
{
  const RealDateTimeFormat = Intl.DateTimeFormat;
  const germanDefault = function DateTimeFormat(locales, options) {
    return new RealDateTimeFormat(locales === undefined ? "de-DE" : locales, options);
  };
  germanDefault.prototype = RealDateTimeFormat.prototype;
  germanDefault.supportedLocalesOf = RealDateTimeFormat.supportedLocalesOf.bind(RealDateTimeFormat);
  const host = { zone: new RealDateTimeFormat().resolvedOptions().timeZone, offsetMinutes: new Date(NOW).getTimezoneOffset() };
  const attempt = (fn) => {
    try {
      return flat(fn());
    } catch (e) {
      return e.name + ": " + e.message;
    }
  };
  Intl.DateTimeFormat = germanDefault;
  try {
    const { p, root, button } = make({ locale: undefined });
    const closed = { detail: detailOf({ p }), ariaLabel: flat(button.attrs["aria-label"]) };
    fire(button, "click");
    const day = tr.relativeSpec(86400000);
    found.defaultLocale = {
      host,
      defaultLocale: new Intl.DateTimeFormat().resolvedOptions().locale,
      ...closed,
      preview: typeInto(root, "45m").preview,
      coldEmpty: attempt(() => coldEmpty.displayRange(coldEmpty.resolveSpec(day, NOW, ZONE).range, "")),
      coldNull: attempt(() => coldNull.displayRange(coldNull.resolveSpec(day, NOW, ZONE).range, null)),
      coldNullLabel: attempt(() => coldNull.displayLabel(coldNull.resolveSpec(day, NOW, ZONE).range, null)),
    };
  } finally {
    Intl.DateTimeFormat = RealDateTimeFormat;
  }
}

/* 22. #10715: changing only the start of a fixed range keeps the untouched end's instant. The end 01:30:15 is on the first pass of the
   fall-back hour (05:30:15Z, -04:00); the end box shows 01:30, which read back would be the second pass (06:30Z) without its seconds. */
{
  const { root, button, changes } = make({ spec: tr.fixedSpec(Date.parse("2025-11-02T04:00:00Z"), Date.parse("2025-11-02T05:30:15Z")) });
  fire(button, "click");
  const popup = byClass(root, "trp-popup")[0];
  const [from, to] = byClass(popup, "trp-pick");
  const opened = { from: from.value, to: to.value };
  from.value = "2025-11-02T00:30";
  fire(from, "change");
  const startOnly = previewState(popup);
  fire(byClass(popup, "trp-text")[0], "keydown", { key: "Enter" });
  found.keptEnd = { opened, startOnly, applied: changes.map((c) => c.id) };
}

/* 23. #10715: pasting the text the boxes wrote back into the text box hands the range to the text, so clearing a box afterwards leaves it
   and its Apply alone. */
{
  const { root, button, changes } = make();
  fire(button, "click");
  const popup = byClass(root, "trp-popup")[0];
  const [from, to] = byClass(popup, "trp-pick");
  const box = byClass(popup, "trp-text")[0];
  from.value = "2026-10-01T13:00";
  fire(from, "change");
  to.value = "2026-10-01T15:00";
  fire(to, "change");
  const written = box.value;
  box.value = written;
  fire(box, "input");
  to.value = "";
  fire(to, "change");
  const afterClear = previewState(popup);
  fire(byClass(popup, "btn")[0], "click");
  found.pastedRange = { written, afterClear, applied: changes.map((c) => c.id) };
}

/* 24. #10715: moving a live range's end away and back to the minute the popup opened on leaves an edited end, a fixed one, not "now": a
   later clock does not slide it. */
{
  let clock = NOW;
  const { p, root, button, changes } = make({ now: () => clock, spec: tr.relativeSpec(4 * 3600000) });
  fire(button, "click");
  const popup = byClass(root, "trp-popup")[0];
  const [, to] = byClass(popup, "trp-pick");
  const opening = to.value;
  to.value = "2026-10-08T07:00";
  fire(to, "change");
  to.value = opening;
  fire(to, "change");
  clock = NOW + 600000;
  const restored = previewState(popup);
  fire(byClass(popup, "trp-text")[0], "keydown", { key: "Enter" });
  found.restoredEnd = { opening, restored, applied: changes.map((c) => c.id), live: p.window().live };
}

/* 25. #10715: a since draft that was inside a two-hour page's reach when previewed and is past it by Apply is refused with the reason in the
   preview, and Apply goes off, instead of doing nothing. */
{
  let clock = NOW;
  const { p, root, button, changes } = make({ now: () => clock, reachHours: 2 });
  fire(button, "click");
  const popup = byClass(root, "trp-popup")[0];
  const drafted = typeInto(root, "since 5:02 am");
  clock = NOW + 120000;
  fire(byClass(popup, "btn")[0], "click");
  found.agedSince = { drafted, afterApply: previewState(popup), changes: changes.length, open: p.isOpen() };
}

/* 26. #10715: with both boxes picked, a range typed over their text stays when a box is then cleared. */
{
  const { root, button } = make();
  fire(button, "click");
  const popup = byClass(root, "trp-popup")[0];
  const [from, to] = byClass(popup, "trp-pick");
  from.value = "2026-10-01T13:00";
  fire(from, "change");
  to.value = "2026-10-01T15:00";
  fire(to, "change");
  typeInto(root, "45m");
  to.value = "";
  fire(to, "change");
  found.typedOverPick = previewState(popup);
}

/* 27. #10715: with a picked start held (the second 01:30:15 of the fall-back night), a different fixed range typed in keeps the start it
   was typed with. */
{
  const { root, button } = make({ spec: tr.fixedSpec(Date.parse("2025-11-02T06:30:15Z"), Date.parse("2025-11-02T08:00:00Z")) });
  fire(button, "click");
  const popup = byClass(root, "trp-popup")[0];
  const [, to] = byClass(popup, "trp-pick");
  to.value = "2025-11-02T04:00";
  fire(to, "change");
  const held = previewState(popup);
  found.typedOverKeptStart = { held, typed: typeInto(root, "2025-11-02 01:20 - 2025-11-02 04:00") };
}

/* 28. #11227: clearing a date box turns Apply off with the reason in the announced preview and on the button's title, and filling the box
   again with a valid value takes the reason away and brings Apply back. One run per box. */
for (const [key, index, reason] of [["clearedStart", 0, "Enter a start time."], ["clearedEnd", 1, "Enter an end time."]]) {
  const { root, button } = make();
  fire(button, "click");
  const popup = byClass(root, "trp-popup")[0];
  const box = byClass(popup, "trp-pick")[index];
  const filled = box.value;
  const opened = previewState(popup);
  box.value = "";
  fire(box, "change");
  const cleared = previewState(popup);
  box.value = filled;
  fire(box, "change");
  found[key] = { reason, opened, cleared, refilled: previewState(popup), role: byClass(popup, "trp-preview")[0].getAttribute("role") };
}

console.log(JSON.stringify(found));
