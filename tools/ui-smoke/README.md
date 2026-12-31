# Web UI smoke check (#5701)

Loads every Darling web page and Web Admin tab in a real Chrome against a service running on a throwaway, seeded
PostgreSQL store. It fails the job on a console error, a page error, a failed request, an answer of 400 or more, an
error strip, or a panel or grid that the seed says must have data and does not. A screenshot and a trace are kept for a
page that failed. Four pages are also compared with screenshot baselines (see "Screenshot baselines" below).

It runs in `.github/workflows/darling-ui-smoke.yml` ("Darling web UI smoke") by manual dispatch, in the nightly
(`nightly.yml`, outside `publish`'s `needs`, so a red reports and does not stop publishing) and on pull requests that change
web pages ("Pictures on a pull request" below). It is not a required check.

## Files

| File | What it is |
| --- | --- |
| `run-ui-smoke.ps1` | The entry, in CI and locally: builds the service, starts it on the store, waits for `/api/ping` and the config seed, applies `seed.sql`, runs `smoke.mjs`, stops the service. |
| `darling.ui-smoke.json` | The service config. Six servers, `ui-sql` (SQL Server), `ui-pg` (PostgreSQL), a SQL Server with a 70-character name (#7479), `ui-down-sql` (seeded as unreachable), `ui-cloud-pg` (Aurora PostgreSQL) and `ui-cloud-sql` (SQL Server on Amazon RDS), all at addresses nothing listens on (`127.0.0.1` to `127.0.0.5`, port 1), so they fail to connect at once and the service never collects over the seeded rows. (`servers: []` is refused by config validation.) The web host asks for its token on loopback too, so `web.network` holds only a token. `run-ui-smoke.ps1` makes a fresh one per run, signs in once, and passes the session cookie to `smoke.mjs` and `shots.mjs`, so the pages render as a signed-in editor sees them. |
| `seed.sql` | The rows. Every time is relative to the store's own clock and every count is fixed, so the assertions are exact. |
| `pages.json` | The pages and what each must show. |
| `smoke.mjs` | The browser walk (`playwright-core`, the installed Chrome or Edge). |
| `layout.mjs` | The layout pass ("The layout pass" below): every page at 600, 1280 and 2560 px wide. |
| `accessibility.mjs` | The accessibility scan ("The accessibility scan" below), on the layout pass's pages at 1280 px. |
| `memory.mjs` | The memory pass ("The memory pass" below): every page refreshed 15 times. |
| `shots.mjs` | The screenshot step (`playwright-core`'s own Chromium, `pixelmatch`, `pngjs`). |
| `baselines/*.png` | The baseline screenshots, one per page marked `screenshot` in `pages.json`. |

## What it checks, per page

1. No browser console error, page error, failed request, or response of 400 or more (`/api/*` or an asset; the URL is
   printed with the problem).
2. `#main` fills; the sidebar lists both servers; the route's nav link (or the server) is active.
3. No `.strip.error` or `[role=alert]` in `#main`, no panel still loading or in error.
4. Panels and grids named in `pages.json` have the state and rows the seed guarantees.
5. Panels the seed leaves empty show their documented empty text (`state: empty`).
6. Waits are for state (no loading strip, network idle, two identical panel reads in a row), never fixed sleeps.

A page that fails is retried once; a retry that passes is printed as a `FLAKE` line and never hidden.

## Run it locally

You need Node, Chrome or Edge, the .NET SDK, and the PostgreSQL runtime (`Darling/artifacts/pg-runtime.zip`, built by
`Darling/tools/fetch-pg-runtime.ps1`, extracted to a folder).

```powershell
$bin = '<extracted pg-runtime>\pgsql\bin'
& $bin\initdb.exe -D C:\scratch\ui-pg -U darling -A trust --encoding=UTF8
# postgresql.conf: shared_preload_libraries = 'timescaledb,pg_stat_statements', port = 55401, listen_addresses = '127.0.0.1',
#                  timezone = 'UTC', log_timezone = 'UTC'   (CI's workflow lists the worker numbers)
& $bin\pg_ctl.exe -D C:\scratch\ui-pg -l C:\scratch\ui-pg.log -w start
& $bin\createdb.exe -h 127.0.0.1 -p 55401 -U darling darling
tools/ui-smoke/run-ui-smoke.ps1 -PgBin $bin -PgPort 55401 -Channel msedge     # chrome is the default
& $bin\pg_ctl.exe -D C:\scratch\ui-pg -m fast stop
```

Logs, `report.json`, failure screenshots and traces land in `-WorkDir` (default `%TEMP%\darling-ui-smoke`). Open a
trace with `npx playwright show-trace <page>.trace.zip`. `UI_SMOKE_PAGES=ui-pg-waits,alerts` runs only those pages,
both through the script and when you call `node smoke.mjs` yourself.

## The layout pass (#7479)

After the walk, `layout.mjs` loads every page again at 600, 1280 and 2560 px wide (the window is 800 px tall) and measures it in the
page. It fails the job and lists every failure with the page, width, check, selector and numbers, not only the first. A full-page PNG of
every page at every width is written to `<out>/layout/<page>@<width>.png` and uploaded in the `darling-ui-smoke` artifact. The job summary
lists the failures. `UI_SMOKE_LAYOUT=off` skips the pass.

| Check | Fails when |
| --- | --- |
| `page-scrolls-sideways` | `documentElement.scrollWidth > clientWidth` |
| `content-past-edge` | an element reaches past the right edge of `#main`, of a panel or of a card that holds it. An element inside a box that scrolls or clips sideways (a grid's `.table-wrap`, a chart's SVG) is not measured against what is outside that box, but the box is |
| `text-clipped` | an element with `overflow: hidden` has text wider than its box (`scrollWidth > clientWidth`) and no `title` to read the rest. Cells of a grid are not measured: they clamp by design |
| `chart-size` | a `.chart` plot is under 60 px tall or 120 px wide, or sticks out of its panel |
| `width-unused` | at 2560 only: the right-most panel, card, tile, chart or grid ends before 80% of the width `#main` has. A page with none of those (an empty state, a form) has nothing to measure |

A page can exempt one check with `"layoutExempt": [{ "check": "...", "reason": "..." }]` in `pages.json`. The pass prints every exempted
failure as a `LAYOUT-EXEMPT` line with its reason. Fix the page first: an exemption is for a layout that is wanted (the fleet's server cards
are capped and left-aligned on purpose, #2772 and #7402).

Time added: about 1.7 s for each page and width, on top of the walk.

The seed has hard names and a long grid for this pass: a database with a 77-character name (two queries and its files), a third server with
a 70-character name, and 300 queries in `BulkDb` that give the Queries grid several hundred rows.

## The accessibility scan (#14303)

While the layout pass has a page open at 1280 px, `accessibility.mjs` runs `axe-core`'s WCAG 2.0 and 2.1 A and AA rules on it. The job
summary lists the rules with findings and their pages, the most serious first. `report.json` has them per page under `accessibility`: the rule, its impact,
the number of elements and the first three selectors. It is a report and fails nothing. A page that could not be scanned is a row with its
error. `UI_SMOKE_LAYOUT=off` skips the scan too, and the layout pass's seconds include it.

## Pictures on a pull request (#14303)

A pull request that changes the service's `wwwroot`, this folder or the workflow file runs the job. Its summary starts with a link to the
artifact `web-page-pictures`: the full-page pictures at 1280 and 600 px, kept for 7 days, and says how many of the expected ones it has. A
smoke check or a Queries tab layout check that fails there leaves the job green, with a warning and a line in the summary. In the nightly and a manual run it fails the job.

## The memory pass (#13107)

After the layout pass, `memory.mjs` opens every page again, presses the shell's Refresh button 15 times and, after 5, 10 and 15 refreshes,
forces a garbage collection and asks the browser how many page elements and event listeners are left. It prints one line per page:

`memory ui-sql-queries          elements 9399, 9399, 9399  listeners 1378, 1378, 1378`

A page fails when one of its counts rises between every two points by more than 40 elements or 8 listeners for each refresh. A step that
happens once passes. The window is 6000 px tall, because a refresh redraws only the panels near the window. A failure usually means a
module-level list, or a listener on something that outlives the page, still points at a grid that the page has dropped. To find which, take a
heap snapshot in the browser's developer tools and look at what retains a detached element.

The pass leaves out the pages that Refresh does not redraw (`triage`, `query-tag-usage`, `store-health`, `perfcast`) and names them in its last line.
It does not cover growth from visiting a page again and again. Three pages are measured at a time. The counts are also in
`<out>/memory-report.json`. A page can be exempted with `"memoryExempt": "<reason and issue>"` in `pages.json`, and the pass prints each one
as a `MEMORY-EXEMPT` line. `UI_SMOKE_MEMORY=off` skips the pass.

## Screenshot baselines

Four pages have a baseline PNG in `baselines/`: `fleet`, `ui-sql-overview`, `ui-sql-queries` and `admin-servers`. After the
smoke walk, `shots.mjs` renders each one at 1280 by 800 and compares it with its baseline. A pixel counts as different when
it differs by more than a small color threshold. The renders are the same from run to run, so there is no allowance.
A page is marked by a `screenshot` key in `pages.json`. The key lists CSS selectors to paint over, for text that changes
from run to run.

The compare is advisory (#5931). A page that differs from its baseline prints one `NOTICE screenshot <page>: <n> pixels differ`
line and writes its baseline, actual and diff images. It does not fail the job. The last lines of the run say how many
pages matched, how many differ and how many had problems. The workflow also writes a table of the per-page pixel counts to
the job summary.

What still fails the job:

- A page that does not load, or a console or page error.
- A panel or grid that the page's `expect` entry requires and that is missing or empty.
- A step that fails (the stage that shoots the pages throws, the seed cannot be applied, the service does not start).
- A screenshot problem that is not a pixel difference: no baseline for a page, a size that differs from the baseline, a
  page that never settles, or a fleet that never turns collection stale.

How the page is kept the same on every run:

- The browser is Playwright's own Chromium, pinned by the `playwright-core` version. It is not the runner's Chrome, which
  updates with the runner image.
- The viewport, scale (1), color scheme, locale (en-US), time zone (UTC) and reduced motion are fixed. Animations are off and
  the caret is hidden.
- The seed dates every row from one anchor, the minute `run-ui-smoke.ps1` ran it. The service must keep its real clock, so the
  browser is moved instead. Every `/api` answer has its timestamps shifted to a fixed date. Every windowed read gets an
  `as_of` of anchor plus one minute. The page clock is pinned to the same fixed date plus one minute.
- A screenshot is taken again until two in a row are identical. If that does not happen in 8 tries, the page fails.
- The service marks the servers seeded with a collection at the anchor "collection stale" a couple of minutes after it, and
  "offline" after 30. `ui-down-sql` is seeded as unreachable (#7590) and reads Offline from the first poll; `pages.json`
  names it under `expectedOffline`. The shots wait until `/api/fleet` shows every other card stale and each expected-Offline card
  Offline (`fleet-stale.mjs`, #8069). They give up after 4 minutes with one message if the cards never got there, and stop at once
  with another if a card not seeded down is already Offline (30 minutes after the anchor, or from the first poll when seed.sql gave
  its server no `collection_log` row), or if an expected-Offline card does not read Offline.
- The database size in the status bar is not the same on every run. Its width changes when it gains a digit (99 MB to 100 MB).
  In one run the item was missing, because the read of the size had not finished. A mask hides the text, not the box. For the
  shots, `shots.mjs` adds a style that hides the item and the separator before it, so the bar is the same either way.
- `report.json` is `{ pages, screenshotProblems, screenshots }`. `screenshots` has the name, pixel count and percentage of
  each compared page. The page walk is written first, then rewritten with the screenshot results, so a failure in the
  screenshot step cannot lose the walk.
- Playwright's Chromium lives in the folder named by `PLAYWRIGHT_BROWSERS_PATH`. The workflow sets it and caches that folder.

To refresh the baselines (after a change to the page that you want to keep):

1. Start the workflow "Darling UI smoke" by hand on your branch with `update_baselines=true`. For example:
   `gh workflow run darling-ui-smoke.yml --ref <branch> -f update_baselines=true`.
2. Download the artifact `darling-ui-smoke-new-baselines` from that run.
3. Copy the PNGs into `tools/ui-smoke/baselines/` and commit them on the pull request.
4. Review GitHub's image diff of each PNG. Never commit a PNG that you rendered on your own machine. Fonts and the browser
   differ, so most pixels differ in CI.

Every run, pass or fail, uploads the artifact `darling-ui-smoke`. For each page that differs, its `ui-smoke/out/shot-failures` folder
holds `<page>.baseline.png`, `<page>.actual.png` and `<page>.diff.png` (the changed pixels). If the change is wanted, refresh
the baselines as above. If a runner image update moved the pixels, refresh them the same way. A drift that nobody refreshes
does not fail anything, so look at the NOTICE lines on a pull request that changes a page.

## The nightly random exploration (#11448)

`bombadil/spec.ts` drives the same dashboard with Bombadil 0.8.1 (random clicks, typing, scrolling and navigation) for 30
minutes in `.github/workflows/darling-explore.yml`, nightly at 06:30 UTC and by manual dispatch. It runs on a throwaway
seeded store (it writes views and notebooks to it), signed in once with a cookie. The checks are Bombadil's defaults
(uncaught exceptions, unhandled promise rejections, console errors, HTTP 4xx and 5xx) plus text that shows `NaN`,
`undefined`, `Infinity` or `[object Object]`, and a loading strip that stays up past 15 seconds. Clicks on the sign-out link
and on any link into `#/admin` are dropped from the click generator, because the first ends the session and the second is
where server registrations and web access change. A red run keeps the trace and the logs for 3 days. A race it finds does
not always replay, so read the trace (`npx bombadil trace`) before you write the bug up.

## Add a page or a seeded table

- A page: one entry in `pages.json` (`name`, `hash`, and `nav` for a shell route or `server` for a server tab). Add
  `expect.panels` (by `title` or by `panel`, the read name) with `state` and `minRows`, or `expect.grids` for a page
  with no panel cards, or `expect.strips` (`key`, `state`) for a strip inside the Overview timeline panel's one SVG. Take the panel names from a run's log: it prints every panel with its state and row count.
  A `panel` key is unambiguous only for a read that feeds one card; key a fanout panel (several cards sharing one read) by `title`.
- A table: one more section in `seed.sql`, in the same shape, with its own `collection_id` range (the ranges are in
  each section's comment). `UiSmokeSeedAppliesLiveTests` (Darling.Tests) applies the seed to a freshly migrated store
  and asserts its row counts, so a schema change that breaks the seed fails the PG shards on that pull request; add the
  new table's count there too.

## The allow-list

`pages.json` `allowList` starts empty and stays that way unless a message is known and harmless and cannot be fixed in
the product. Each entry needs a `match` substring and the `issue` number that tracks it; `smoke.mjs` refuses an entry
without both. Fix the product first: the first-load 404 this check found (the page had no icon link, so the browser
asked for `/favicon.ico`) was fixed in `index.html`, not allow-listed.
