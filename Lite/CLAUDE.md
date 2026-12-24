# Lite: agent notes

## What Lite is
- A WPF desktop app (`PerformanceMonitorLite.csproj`, `net10.0-windows`) that collects from SQL Server into a local DuckDB store.
- `Services/`: the collectors (`RemoteCollectorService*.cs`) and the store reads (`LocalDataService*.cs`).
- `Database/`: the DuckDB schema, initializer and archive readers.
- `Windows/`, `Controls/`, `Themes/`: the WPF UI.
- `Analysis/`, `Investigations/`: findings and investigation notes.

## Where things live
- The DuckDB store is `monitor.duckdb` under the user's local app data. The `duckdb` skill (`.claude/skills/duckdb/SKILL.md`) has the path and the read-only rule for querying it while Lite is closed. A running Lite holds the file, so use its MCP tools then.
- MCP tools: `Mcp/Mcp*Tools.cs`. Each tool's `Description(...)` is one long line, so pipe grep through `cut -c1-200`.

## Tests
- `Lite.Tests/` at the repository root (not under `Lite/`) holds them. Run `Lite.Tests.exe` from `Lite.Tests/bin/Debug/net10.0-windows/` with `-class "*Name*"`.
- Layout test classes (for example `PageLayoutLooksWrongTests`) open real WPF windows on an STA thread. They need an interactive desktop session.

## Parity with Darling
- A fix to a read or pattern that exists in both products lands in both, in the same PR. A new enterprise feature is Darling only.
