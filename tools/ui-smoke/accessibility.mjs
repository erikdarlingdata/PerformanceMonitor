// The accessibility scan (#14303): axe-core's WCAG 2.0 and 2.1 A and AA rules on every page at 1280 px.
//
// The layout pass hands over each page it has open (its onPage callback), so no page is loaded again for this.
// It is a report: nothing here fails the run, and a page that could not be scanned is one row with its error.
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";

const WIDTH = 1280;
const TAGS = ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa"];
const SELECTORS = 3;
const MAX_SELECTOR = 200;

/* Runs in the page. Only the rule and the selectors leave it, never an element's text or HTML. */
async function scanPage({ tags, selectors, maxSelector }) {
  const found = await window.axe.run(document, { runOnly: { type: "tag", values: tags }, resultTypes: ["violations"] });
  return found.violations.map((v) => ({
    rule: v.id,
    impact: v.impact || "",
    elements: v.nodes.length,
    selectors: v.nodes.slice(0, selectors).map((n) => n.target.flat().join(" ").slice(0, maxSelector)),
  }));
}

export function createAccessibilityScan() {
  const pages = [];
  let ms = 0;
  let source = null;
  return {
    /* The layout pass's onPage callback. */
    async onPage(page, spec, width) {
      if (width !== WIDTH) return;
      const started = Date.now();
      try {
        source ??= readFileSync(createRequire(import.meta.url).resolve("axe-core/axe.min.js"), "utf8");
        /* evaluate, not a script tag: the page's content security policy blocks an injected tag. */
        await page.evaluate(source);
        pages.push({ page: spec.name, rules: await page.evaluate(scanPage, { tags: TAGS, selectors: SELECTORS, maxSelector: MAX_SELECTOR }) });
      } catch (e) {
        pages.push({ page: spec.name, rules: [], error: String(e && e.message ? e.message : e).split("\n")[0] });
      }
      ms += Date.now() - started;
    },
    /* A page the layout pass never handed over (it did not settle, or the pass stopped) is a row with the reason. */
    result(names, layoutFailures) {
      const missing = names.filter((name) => !pages.some((p) => p.page === name)).map((name) => {
        const failure = layoutFailures.find((f) => f.page === name && f.width === WIDTH && f.check === "did-not-settle");
        return { page: name, rules: [], error: failure ? `did not settle: ${failure.detail}` : "the layout pass did not reach it" };
      });
      return { width: WIDTH, tags: TAGS, seconds: Number((ms / 1000).toFixed(1)), pages: [...pages, ...missing] };
    },
  };
}
