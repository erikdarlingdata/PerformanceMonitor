# Darling: agent notes

## Projects
- `PerformanceMonitor.Darling.Service`: the collector service, the MCP tools and the web dashboard host.
- `PerformanceMonitor.Darling.Viewer`: the WPF viewer.
- `PerformanceMonitor.Darling.Storage`: the PostgreSQL store, its migrations and its reads.
- `PerformanceMonitor.Darling.Analysis`: anomaly detection and findings.
- `PerformanceMonitor.Darling.Remediation`: the executors for approved server actions.
- `Darling.Tests`: the tests. It targets `net10.0-windows` because it references the Viewer. `-p:DarlingTestsWithoutViewer=true` builds it as `net10.0` without the Viewer files.
- `Darling.Tests.Standin`: a stand-in process the tests start. Not a product.

## Where things live
- MCP tools: `PerformanceMonitor.Darling.Service/Mcp/DarlingMcp*.cs`. Each tool's `Description(...)` is one long line, so pipe grep through `cut -c1-200`.
- Web pages: `PerformanceMonitor.Darling.Service/wwwroot/` (`index.html`, `js/`, `js/pages/`). Its endpoints are `PerformanceMonitor.Darling.Service/DarlingWebEndpoints*.cs`.
- `darling.json` options: `docs/darling/configuration.md`, `docs/darling/install.md` and the page for each block in `docs/darling/`.

## Store migrations
- They are the `Scripts` list in `PerformanceMonitor.Darling.Storage/PgMigrations.Ladder.cs`.
- Never edit an existing migration. Append a new one.
- A new migration takes the id reserved for it at dispatch. V1 to V375 are dense. From V376 on an id is unique and rungs merge in any order (#12180). A rung that changes an object (a view, a function or a table definition) that an already-merged higher id also changes takes a new id above the current top, because a fresh store and an upgraded store would otherwise run the two in different orders and end with different definitions. `MigrationLadderPins` in `Darling.Tests` checks the ladder and names the top rung.
- A version bump has follow-on edits. `.claude/skills/lane-orders/migrations.md` lists them.

## Tests
- Live test classes need `DARLING_TEST_PG` set to a PostgreSQL connection string. Without it they don't run.
- `ScratchPostgres` gives each class its own database. A test that reads a store through it does not share rows with another class.
- PostgreSQL keeps microseconds. A descending sort puts NULLs first, so a read that sorts descending names `NULLS LAST` when NULL rows should trail.

## Parity with Lite
- A fix to a read or pattern that exists in both products lands in both, in the same PR. A new enterprise feature is Darling only.
