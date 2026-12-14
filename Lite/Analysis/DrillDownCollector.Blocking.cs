using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Analysis;

public partial class DrillDownCollector
{
    /// <summary>The characters of a statement a drill-down prints. The reads return the WHOLE text, the statement filter
    /// judges it, and the cut to this length comes after (#5320): a cut made in SQL first leaves the filter a prefix.</summary>
    internal const int StatementPreviewLength = 500;

    private async Task CollectTopDeadlocks(AnalysisFinding finding, AnalysisContext context)
    {
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        /* On an Azure SQL Database master target the evidence matches the count: a deadlock wholly inside a
           separately monitored database is skipped. The newest 200 deadlocks stream until three qualify; a row
           whose database (the event's database on the telemetry arm) is set, not master and outside the list
           is kept without parsing its graph, and the other rows are checked by their graph. */
        var scopeList = context.SeparatelyMonitoredDatabases is { Count: > 0 } l ? l : null;
        using var cmd = connection.CreateCommand();
        cmd.CommandText = (@"
SELECT collection_time, deadlock_time, victim_process_id,
       victim_sql_text AS victim_sql,
       deadlock_graph_xml{FLAG}
FROM " + StoredEventCopies.Deadlocks("server_id = $1 AND deadlock_time >= $2 AND deadlock_time <= $3") + @" AS dl
ORDER BY deadlock_time DESC
LIMIT {LIMIT}")
            .Replace("{FLAG}", scopeList == null ? "" : ",\r\n       CASE WHEN " + SeparatelyMonitoredScope.DeadlockOutsideSql(scopeList, 4) + " THEN 1 ELSE 0 END")
            .Replace("{LIMIT}", scopeList == null ? "3" : "200");

        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        if (scopeList != null) SeparatelyMonitoredScope.AddParameters(cmd, scopeList);

        var items = new List<object>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            if (items.Count >= 3) break;
            var outsideTheList = scopeList != null && Convert.ToInt32(reader.GetValue(5)) == 1;
            if (scopeList != null && !outsideTheList && DeadlockGraphDatabases.AllIn(reader.IsDBNull(4) ? null : reader.GetString(4), scopeList))
                continue;
            /* #1140: parse the involved objects from the graph for the dedup fingerprint + a readable
               Objects field. The raw graph XML is NOT surfaced (it would bloat the alert detail). */
            var objects = DeadlockObjectExtractor.FromGraphXml(reader.IsDBNull(4) ? null : reader.GetString(4));
            items.Add(new
            {
                time = reader.IsDBNull(0) ? "" : McpHelpers.FormatUtcInstant(reader.GetDateTime(0)),
                /* #11469: the XE timestamp is naive UTC, so it prints with the Z like time beside it. */
                deadlock_time = reader.IsDBNull(1) ? "" : McpHelpers.FormatUtcInstant(reader.GetDateTime(1)),
                victim = reader.IsDBNull(2) ? "" : reader.GetString(2),
                victim_sql = reader.IsDBNull(3) ? "" : McpHelpers.StatementPreview(reader.GetString(3), StatementPreviewLength),
                objects = string.Join(", ", objects)
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["top_deadlocks"] = items;
    }

    private async Task CollectTopBlockingChains(AnalysisFinding finding, AnalysisContext context)
    {
        var plan = await _duckDb.PlanArchiveReadAsync("dmv_blocking_snapshots", "collection_time", context.TimeRangeStart, context.CancellationToken);
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using var cmd = connection.CreateCommand();
        /* BPR + always-on DMV blocking snapshot, so the flat top-blocking list isn't empty when the
           blocked-process-report XE captured nothing (AWS RDS). Worst-by-wait surfaces regardless of
           source; on a box with both, each may contribute (this is a top-5 list, not a count).

           #9340: both arms leave out a pair whose two sessions are both the monitor's own, as the BLOCKING_EVENTS fact does,
           so the evidence under a finding never shows the monitor blocking itself.

           #7892: each arm is folded to WAITS through BlockingWaits.WaitsCteSql, the definition the BLOCKING_EVENTS
           fact counts with. SQL Server writes a report for a still-blocked session every blocked process threshold
           seconds, each with a longer wait_time_ms, and a DMV snapshot sees a wait once per sample, so a list of
           reports ordered by wait time was five escalating reports of one wait under a finding that counted it once.
           A row is the wait's longest report, and wait_reports is how many reports it collapsed. */
        cmd.CommandText = (@"
WITH " + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.DuckDb, "xe_waits",
            @"SELECT collection_time, database_name, blocked_spid, blocking_spid, event_time,
           wait_time_ms, lock_mode,
           blocked_sql_text AS blocked_sql,
           blocking_sql_text AS blocking_sql,
           contentious_object
    FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time >= $2 AND event_time <= $3 AND " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate + "{SCOPE}") + @" AS ev", reportCount: true) + "," + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.DuckDb, "dmv_waits",
            @"SELECT collection_time, database_name, blocked_spid, blocking_spid, event_time,
           wait_time_ms, lock_mode,
           blocked_sql_text AS blocked_sql,
           blocking_sql_text AS blocking_sql,
           contentious_object
    FROM v_dmv_blocking_snapshots
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3 AND " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate + "{SCOPE}", reportCount: true) + @"
SELECT collection_time, database_name, blocked_spid, blocking_spid,
       wait_time_ms, lock_mode, blocked_sql, blocking_sql, contentious_object, wait_reports
FROM
(
    SELECT collection_time, database_name, blocked_spid, blocking_spid,
           wait_time_ms, lock_mode, blocked_sql, blocking_sql, contentious_object, wait_reports
    FROM xe_waits

    UNION ALL

    SELECT collection_time, database_name, blocked_spid, blocking_spid,
           wait_time_ms, lock_mode, blocked_sql, blocking_sql, contentious_object, wait_reports
    FROM dmv_waits
) AS combined
ORDER BY wait_time_ms DESC
LIMIT 5").Replace("{SCOPE}", SeparatelyMonitoredScope.BprFilter(context.SeparatelyMonitoredDatabases, 4));

        cmd.CommandText = plan.Apply(cmd.CommandText);
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        SeparatelyMonitoredScope.AddParameters(cmd, context.SeparatelyMonitoredDatabases);

        var items = new List<object>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            items.Add(new
            {
                time = reader.IsDBNull(0) ? "" : McpHelpers.FormatUtcInstant(reader.GetDateTime(0)),
                database = reader.IsDBNull(1) ? "" : reader.GetString(1),
                blocked_spid = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2)),
                blocking_spid = reader.IsDBNull(3) ? 0 : Convert.ToInt32(reader.GetValue(3)),
                wait_time_ms = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)),
                lock_mode = reader.IsDBNull(5) ? "" : reader.GetString(5),
                blocked_sql = reader.IsDBNull(6) ? "" : McpHelpers.StatementPreview(reader.GetString(6), StatementPreviewLength),
                blocking_sql = reader.IsDBNull(7) ? "" : McpHelpers.StatementPreview(reader.GetString(7), StatementPreviewLength),
                contentious_object = reader.IsDBNull(8) ? "" : reader.GetString(8),
                /* #7892: the blocked-process reports, or DMV samples, this one wait collapsed. */
                report_count = reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9))
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["top_blocking_chains"] = items;
    }

    /// <summary>
    /// Reconstructs blocking chains (same logic as the collector) and surfaces the top 3
    /// by magnitude — apex, depth, victim count, and the level-by-level structure that the
    /// flat top_blocking_chains list cannot show.
    /// </summary>
    private async Task CollectReconstructedBlockingChains(AnalysisFinding finding, AnalysisContext context)
    {
        /* #7256: the snapshot reads (the window fetch and the by-key text fetch, whose keys come from that window) read the
           hot table alone for a window newer than the archive. The blocked-process-report reads stay on the view. */
        var plan = await _duckDb.PlanArchiveReadAsync("dmv_blocking_snapshots", "collection_time", context.TimeRangeStart, context.CancellationToken);
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using var cmd = connection.CreateCommand();
        /* #9346: a master target leaves out the pairs of databases monitored as their own targets, cut inside both reads before their 5,000-row cap. */
        var separate = context.SeparatelyMonitoredDatabases is { Count: > 0 } scopedList ? scopedList : null;
        // SpidFilter keeps Lite's drill-down, fact collector, and viewer fetch in lockstep on the apex
        // (Lite maps a missing blocker to spid 0 — see BlockingPairRowQuery). #9340: like the BLOCKING_CHAIN fact, both reads cut a pair
        // whose two sessions are both the monitor's own, before the cap, so the evidence never shows the monitor's own chain.
        // The pair-rows come back WITHOUT statement
        // text (#5361): up to 5,000 rows of whole text, 131 times the bytes of the 500-character cut this read carried
        // before #5320, to print the levels of three chains. The reconstruction picks the rows, and
        // BlockingPairRowQuery.ReadChainLevelTextAsync then reads the whole text of only the levels shown, by event key;
        // the drill-down payload judges it and cuts it in C# (#5320). The shared reader mapping is unaffected (same
        // column order, empty text in the two text columns).
        cmd.CommandText = $@"
SELECT
    {BlockingPairRowQuery.LeadingColumns},
    ''::VARCHAR AS blocked_sql,
    ''::VARCHAR AS blocking_sql,
    {BlockingPairRowQuery.IdentityColumns},
    contentious_object,
    {BlockingPairRowQuery.TrailingIdentityColumns}
FROM {StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time >= $2 AND event_time <= $3 " + BlockingPairRowQuery.SpidFilter + " " + BlockingPairRowQuery.NotMonitorOnlyPairFilter + SeparatelyMonitoredScope.BprFilter(separate, 4))} AS ev
ORDER BY event_time DESC
LIMIT 5000";

        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        SeparatelyMonitoredScope.AddParameters(cmd, separate);

        var rows = new List<BlockingPairRow>();
        using (var reader = await cmd.ExecuteReaderAsync(context.CancellationToken))
        {
            while (await reader.ReadAsync(context.CancellationToken))
                rows.Add(BlockingPairRowQuery.Read(reader));
        }

        var bprRowCount = rows.Count;

        // Always-on DMV blocking snapshot fallback. Merge BEFORE the empty check so DMV-only blocking
        // (blocked-process-report unavailable, e.g. AWS RDS) still reconstructs.
        await BlockingPairRowQuery.AppendDmvSnapshotRowsAsync(
            connection.CreateCommand, rows, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd,
            context.CancellationToken, includeText: false, plan, excludeMonitorOnlyPairs: true, separateDatabases: separate);

        /* #5361: the merge appends every DMV row after the report
           rows, so every row past the report count is DMV-sourced: the source of each level's text read below. */
        var dmvKeys = rows.Skip(bprRowCount).Select(r => r.Key).ToHashSet();

        if (rows.Count == 0) return;

        var reconstruction = BlockingChainReconstructor.Reconstruct(
            rows, maxDepth: 50, maxPairs: 5000, stepBudget: 100_000, scopeByMonitorLoop: true);

        var shownChains = BlockingChainFactBuilder.DrillDownChains(
            reconstruction, 3,
            context.BlockingCollectionIntervalMinutes ?? CollectorScheduleDefaults.DefaultBlockingIntervalMinutes);

        /* #5361: whole statement text for the levels that print, by event key, one read per source. A level whose row
           is gone by now reads as empty text. The text is judged and cut below, as before. */
        var shownKeys = shownChains.SelectMany(c => c.Levels).Select(l => l.Key).Distinct().ToList();
        var bprText = await BlockingPairRowQuery.ReadChainLevelTextAsync(
            connection.CreateCommand, dmvSource: false, context.ServerId,
            shownKeys.Where(k => !dmvKeys.Contains(k)).ToList(), context.CancellationToken);
        var dmvText = await BlockingPairRowQuery.ReadChainLevelTextAsync(
            connection.CreateCommand, dmvSource: true, context.ServerId,
            shownKeys.Where(dmvKeys.Contains).ToList(), context.CancellationToken, plan);
        (string BlockedSql, string BlockingSql) TextOf(ChainLevel l) =>
            (dmvKeys.Contains(l.Key) ? dmvText : bprText).GetValueOrDefault(l.Key, (string.Empty, string.Empty));

        var items = new List<object>();
        foreach (var chain in shownChains)
        {
            items.Add(new
            {
                apex_spid = chain.ApexSpid,
                apex_sleeping = chain.ApexSleeping,
                depth = chain.Depth,
                // Distinct sessions blocked under this apex in its worst single scan (#6931).
                victim_count = chain.VictimCount,
                max_wait_ms = chain.MaxWaitMs,
                levels = chain.Levels.Select(l => new
                {
                    level = l.Level,
                    blocking_spid = l.BlockingSpid,
                    blocked_spid = l.BlockedSpid,
                    lock_mode = l.LockMode,
                    wait_time_ms = l.WaitTimeMs,
                    blocking_sql = McpHelpers.StatementPreview(TextOf(l).BlockingSql, StatementPreviewLength),
                    blocked_sql = McpHelpers.StatementPreview(TextOf(l).BlockedSql, StatementPreviewLength)
                }).ToList()
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["reconstructed_blocking_chains"] = items;
    }

    private async Task CollectLockModeBreakdown(AnalysisFinding finding, AnalysisContext context)
    {
        var plan = await _duckDb.PlanArchiveReadAsync("wait_stats", "collection_time", context.TimeRangeStart, context.CancellationToken);
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
SELECT wait_type,
       SUM(delta_wait_time_ms)::BIGINT AS total_wait_ms,
       SUM(delta_waiting_tasks)::BIGINT AS total_count
FROM v_wait_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
AND   wait_type ILIKE 'LCK%'
AND   delta_wait_time_ms > 0
GROUP BY wait_type
ORDER BY total_wait_ms DESC
LIMIT 10";

        cmd.CommandText = plan.Apply(cmd.CommandText);
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

        var items = new List<object>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            items.Add(new
            {
                lock_type = reader.IsDBNull(0) ? "" : reader.GetString(0),
                total_wait_ms = reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1)),
                waiting_tasks = reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2))
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["lock_mode_breakdown"] = items;
    }
}
