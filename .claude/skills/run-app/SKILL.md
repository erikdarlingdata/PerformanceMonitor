---
name: run-app
description: Use when you need to start, open or take pictures of the Darling web dashboard, the Darling Viewer or Lite with test data, to check a change on screen.
---

# Running the apps with test data

No route here needs a real SQL Server or a real store. Each one fills a new store with made-up rows and opens the app on it.

| App | In CI | Time | Artifact with the pictures |
| --- | --- | --- | --- |
| Web dashboard | `darling-ui-smoke.yml` | 10 to 13 minutes | `darling-ui-smoke`, folder `ui-smoke/out/layout` |
| Viewer and Lite, the main tabs | `wpf-smoke.yml` with `skip_ui_walk=true` | 14 to 26 minutes | `wpf-smoke` |
| Viewer and Lite, every tab scrolled to its end | `wpf-smoke.yml` | about 65 minutes | `ui-walk`, folders `lite`, `viewer-1280x800` and `viewer-max` |

If you need one web page again and again, run it on your machine. For everything else, use CI. To change or test a dialog, read the `desktop-dialogs` skill too.

## Run it in CI

Push your branch, then start one of these:

```
gh workflow run darling-ui-smoke.yml --repo erikdarlingdata/PerformanceMonitor --ref <branch>
gh workflow run wpf-smoke.yml --repo erikdarlingdata/PerformanceMonitor --ref <branch> -f skip_ui_walk=true
```

Download the pictures into a new folder:

```
gh run download <run id> --repo erikdarlingdata/PerformanceMonitor -n darling-ui-smoke -D <new folder>
```

- A second run of the same workflow on the same branch cancels the first one. Do not start one on `dev` while a nightly runs, because it cancels the nightly's own check.
- The web run saves each page at 600, 1280 and 2560 px wide, as `<page>@<width>.png`.
- A green run shows that nothing broke. Open the pictures of your page to see your change.
- To compare with `dev`, download the artifact of the newest nightly or `dev` run. Artifacts are kept for 7 days.

## Run the web dashboard on your machine

1. Start a throwaway PostgreSQL. `tools/ui-smoke/README.md`, "Run it locally", has the commands.
2. Name your pages. The names are in `tools/ui-smoke/pages.json`:

   ```powershell
   $env:UI_SMOKE_PAGES = 'ui-sql-queries,ui-pg-waits'
   ```

3. Run the check:

   ```powershell
   tools/ui-smoke/run-ui-smoke.ps1 -PgBin <pgsql\bin> -PgPort <port> -WorkDir <new folder> -Channel msedge -NoShots
   ```

4. Open `<new folder>\out\layout\<page>@1280.png`.
5. Stop the PostgreSQL that you started.

- The script needs Node, and Chrome or Edge. It builds the service, starts it, signs in, and stops it at the end.
- `-NoShots` skips the compare with the baseline pictures. It does not skip the pictures in `out\layout`.
- `-NoBuild` runs the Release service that you built last. Leave it out after a change.
- The dashboard is on port 5153. If a service already uses that port, pass another one with `-WebPort`.
- Port 5152 is the MCP server. It has no web pages, and the test config turns it off.

## Run the Viewer on your machine

The Viewer reads the store directly, so it needs no running service.

1. Start a throwaway PostgreSQL as above.
2. Fill the store. The script then stops the service and keeps the config:

   ```powershell
   tools/ui-smoke/run-ui-smoke.ps1 -PgBin <pgsql\bin> -PgPort <port> -WorkDir <new folder> -SeedOnly
   ```

3. Build the Viewer in Release.
4. Close every running Viewer, also one in the tray. If you did not start it, ask first. A second copy hands over to the running one and exits. You then see the store of the running one.
5. Set `DARLING_CONFIG` to `<new folder>\cfg\darling.json` and start the Viewer from the same shell. Without that variable, the Viewer can open the store of an installed Darling service.
6. For pictures, close that Viewer and run UiWalk from the same shell. UiWalk starts its own copy. Name the two servers that have data. `tools/ui-smoke-wpf/walk/README.md` says where to get the exe and lists every option:

   ```
   UiWalk.exe --app viewer --exe <Viewer exe> --servers ui-sql,ui-pg --tabs "Queries" --out <new folder>
   ```

## Lite

Run Lite in CI, or on a throwaway machine. Nothing moves its data folder or its server list. On a machine where someone uses Lite, a run changes their data. The seed refuses a data folder that already exists, except when the `CI` variable is set.

## The test data

- `ui-sql` is the SQL Server and `ui-pg` is the PostgreSQL server. `ui-cloud-pg` (Aurora PostgreSQL) and `ui-cloud-sql` (SQL Server on Amazon RDS) fill the cloud panels. Two more servers have a very long name (`ui-long-name-...`) and no connection (`ui-down-sql`).
- The rows are in `tools/ui-smoke/seed.sql` for the web dashboard and the Viewer, and in `tools/ui-smoke-wpf/LiteSeed.cs` for Lite.
- Nothing is collected. The servers show as stale about 2 minutes after the seed, and as offline after 30 minutes. This is expected.
- If your panel is empty, add its rows to the seed and its expected state to `pages.json`.
