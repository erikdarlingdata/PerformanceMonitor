# Time bars

One table of the product's time bars. Every row names the check that enforces it, or says "not enforced yet". A bar with a number and no check is a wish. A perf change names the row it moves in its PR body. This file is not in `SKILL.md`, so a lane does not load it on every run: read it when the work touches a time.

Every check below logs or records a slow read. None of them fails a build. Use the check to see the bar and to prove a fix.

| Bar | Value | Check | Set in |
|---|---|---|---|
| Viewer tab load (store reads plus the client's render) | 2 s | `ViewerLoadTimer.SlowLoadThresholdMs` writes one slow-load line naming each read. Tests: `ViewerFirstOpenSlowLoadTests`, `ViewerQueryTabLoadTests`. | #9426 |
| Darling MCP read | 5 s | `SlowReadLog.DefaultThresholdMs` keeps a row per read at or over it (read with `get_slow_reads`). Tests: `SlowReadLogTests`, `McpToolLatencyRecordingTests`. | #5163 |
| Lite MCP call | 2 s | `McpCallTimingRecorder.DefaultSlowThreshold` writes a row to `mcp_slow_calls`. Tests: `McpCallTimingTests`. | #9453 |
| Page open | 10 s | not enforced yet | #10029 |

The 5, 10 and 15 s constants in `ViewerCommandDeadlines.cs` (`CommandPlaneSeconds`, `ConnectGateSeconds`, `InteractiveReadSeconds`) and `StorageCommandDeadlines.McpReadSeconds` are give-up deadlines, each with its own reason. They are not bars. Never move one to meet a bar.

## Measured, not yet enforced

A number someone measured, with the direction it must go. Add a row when you measure one. A row leaves this table when a check holds it.

| Read | Measured | Direction |
|---|---|---|
| Query Store regressions, 24 h, MCP, 210 servers, one reader | p95 17.7 to 40.9 s (`docs/darling-store-sizing.md`) | must not grow |
