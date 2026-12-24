// Bombadil specification for the Darling web dashboard (#11448). Run by .github/workflows/darling-explore.yml.
import { always, now, eventually } from "@antithesishq/bombadil";
import { extract, weighted } from "@antithesishq/bombadil/browser";
import { isAction } from "@antithesishq/bombadil/actions";
import {
  clicks,
  inputs,
  scroll,
  navigation,
  reload,
  back,
  forward,
  waitOnce,
} from "@antithesishq/bombadil/browser/defaults/actions";

// Default properties: uncaught exceptions, unhandled rejections, console errors, HTTP 4xx and 5xx.
export {
  noUncaughtExceptions,
  noUnhandledPromiseRejections,
  noConsoleErrors,
  noHttpErrorCodes,
} from "@antithesishq/bombadil/browser/defaults/properties";

// The run signs in once with a cookie, so two kinds of link are never clicked:
// - "Sign out" (/auth/logout) ends the session and turns the rest of the run into a test of the login page.
// - Any link into the Admin page (#/admin...) is where server registrations and web access change, and a
//   random click there could remove the server or the token the run depends on.
// Clicks inside the rectangle of one of those links are dropped from the click generator.
const blockedRects = extract((state) => {
  const out: { left: number; top: number; right: number; bottom: number }[] = [];
  for (const el of Array.from(state.document.querySelectorAll('a[href^="/auth/logout"], a[href*="#/admin"]'))) {
    const r = el.getBoundingClientRect();
    out.push({ left: r.left, top: r.top, right: r.right, bottom: r.bottom });
  }
  return out;
});

function inBlockedLink(point: { x: unknown; y: unknown }): boolean {
  const { x, y } = point;
  if (typeof x !== "number" || typeof y !== "number") return false;
  return blockedRects.current.some((r) => x >= r.left && x <= r.right && y >= r.top && y <= r.bottom);
}

const safeClicks = clicks.filter((action) => !(isAction(action, "Click") && inBlockedLink(action.Click.point as any)));

export const dashboardActions = weighted([
  [100, safeClicks],
  [40, inputs],
  [20, scroll],
  [10, navigation],
  [5, waitOnce],
  [3, reload],
  [3, back],
  [1, forward],
]);

// 1. Bad text in the rendered page: what a person reads in the main area.
const badText = extract((state) => {
  const root = (state.document.querySelector("main") ?? state.document.body) as HTMLElement;
  const text = root.innerText ?? "";
  const m = text.match(/\bNaN\b|\bundefined\b|\bInfinity\b|\[object Object\]/);
  return m ? m[0] : null;
});
export const noBadText = always(() => badText.current === null);

// 4. Loading indicator: a "strip loading" element that appears must be gone within 15 s.
const loadingShown = extract((state) => state.document.querySelectorAll(".strip.loading").length > 0);
export const loadingEnds = always(
  now(() => loadingShown.current).implies(eventually(() => !loadingShown.current).within(15, "seconds")),
);
