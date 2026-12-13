/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgDrillDownCollector
{
    /// <summary>The window's newest deadlocks by when they HAPPENED, the order and window the deadlock grid uses, so the
    /// exemplars are events the fact counted. $4 is the <see cref="PerformanceMonitor.Darling.Storage.EventWindowFloor"/>
    /// for $2 (no upper bound on <c>collection_time</c>: a late-collected deadlock is still in the window).</summary>
    public const string TopDeadlocksSql = @"
SELECT collection_time, deadlock_time, victim_process_id,
       victim_sql_text AS victim_sql,
       deadlock_graph_xml
FROM v_deadlocks
WHERE server_id = $1 AND deadlock_time >= $2 AND deadlock_time <= $3 AND collection_time >= $4
ORDER BY deadlock_time DESC
LIMIT 3";

    /// <summary>The same read for an Azure SQL Database master target: the databases monitored as their
    /// own targets are applied by the reader. $4 is the list; windowed and ordered on the event time with the floor in $5, as
    /// <see cref="TopDeadlocksSql"/>. A deadlock is left out only when EVERY process is in one of them, which only the graph shows, so the
    /// read takes a wider page than it shows and the reader applies the rule.</summary>
    public const string TopDeadlocksSkippingSeparateSql = @"
SELECT collection_time, deadlock_time, victim_process_id,
       victim_sql_text AS victim_sql,
       deadlock_graph_xml,
       CASE WHEN database_name IS NOT NULL
             AND lower(database_name) <> 'master'
             AND NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x))
            THEN 1 ELSE 0 END AS outside
FROM v_deadlocks
WHERE server_id = $1 AND deadlock_time >= $2 AND deadlock_time <= $3 AND collection_time >= $5
ORDER BY deadlock_time DESC
LIMIT 200";

    private async Task CollectTopDeadlocks(AnalysisFinding finding, AnalysisContext context)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        var separate = context.SeparatelyMonitoredDatabases is { Count: > 0 } list ? list.ToArray() : null;
        using var cmd = new NpgsqlCommand(separate is null ? TopDeadlocksSql : TopDeadlocksSkippingSeparateSql, connection) { CommandTimeout = DrillDownCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        if (separate is not null) cmd.Parameters.AddWithValue(separate);
        cmd.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(context.TimeRangeStart));

        var items = new List<object>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (items.Count < 3 && await reader.ReadAsync(context.CancellationToken))
        {
            /* A row whose database is outside the list cannot be all-in: it shows without its graph being parsed. */
            if (separate is not null && reader.GetInt32(5) == 0
                && PerformanceMonitor.Common.DeadlockGraphDatabases.AllIn(reader.IsDBNull(4) ? null : reader.GetString(4), separate))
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
                victim_sql = reader.IsDBNull(3) ? "" : StatementPreview(reader.GetString(3)),
                objects = string.Join(", ", objects)
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["top_deadlocks"] = items;
    }

    /* BPR + always-on DMV blocking snapshot, so the flat top-blocking list isn't empty when the
       blocked-process-report XE captured nothing (AWS RDS). Worst-by-wait surfaces regardless of
       source; on a box with both, each may contribute (this is a top-5 list, not a count).
       #9340: both arms leave out a pair whose two sessions are both the monitor's own, as the BLOCKING_EVENTS fact does, so the
       evidence under a finding never shows the monitor blocking itself.
       The BPR arm windows on event_time with the EventWindowFloor ($4) beside it, like the fact it explains;
       the DMV arm stays on collection_time because a snapshot's event_time IS its collection time.

       #7892: each arm is folded to WAITS through BlockingWaits.WaitsCteSql, the definition the BLOCKING_EVENTS
       fact counts with. SQL Server writes a report for a still-blocked session every blocked process threshold
       seconds, each with a longer wait_time_ms, and a DMV snapshot sees a wait once per sample, so a list of
       reports ordered by wait time was five escalating reports of one wait under a finding that counted it once.
       A row is the wait's longest report, and wait_reports is how many reports it collapsed. */
    private const string NotMonitorOnlyPair = @"
    AND   " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate;

    private static string BuildTopBlockingChainsSql(string bprWhere, string dmvWhere) => @"
WITH " + BlockingWaits.WaitsCteSql(
        BlockingWaits.SqlDialect.Postgres, "xe_waits",
        @"SELECT collection_time, database_name, blocked_spid, blocking_spid, event_time,
           wait_time_ms, lock_mode,
           blocked_sql_text AS blocked_sql,
           blocking_sql_text AS blocking_sql,
           contentious_object
    FROM v_blocked_process_reports
    WHERE server_id = $1 AND event_time >= $2 AND event_time <= $3" + NotMonitorOnlyPair + bprWhere, reportCount: true) + "," + BlockingWaits.WaitsCteSql(
        BlockingWaits.SqlDialect.Postgres, "dmv_waits",
        @"SELECT collection_time, database_name, blocked_spid, blocking_spid, event_time,
           wait_time_ms, lock_mode,
           blocked_sql_text AS blocked_sql,
           blocking_sql_text AS blocking_sql,
           contentious_object
    FROM v_dmv_blocking_snapshots
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3" + NotMonitorOnlyPair + dmvWhere, reportCount: true) + @"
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
LIMIT 5";

    public static readonly string TopBlockingChainsSql = BuildTopBlockingChainsSql(@"
    AND   collection_time >= $4", string.Empty);

    /// <summary>The same read for an Azure SQL Database master target: $4 is the databases monitored as their own
    /// targets, whose pairs are skipped on both arms (a NULL database still counts), and $5 the event-window floor
    /// (the list keeps its scoped number, so the floor is $4 in <see cref="TopBlockingChainsSql"/> and $5 here).</summary>
    public static readonly string TopBlockingChainsSkippingSeparateSql = BuildTopBlockingChainsSql(@"
    AND   collection_time >= $5
    AND   (database_name IS NULL OR NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x)))", @"
    AND   (database_name IS NULL OR NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x)))");

    private async Task CollectTopBlockingChains(AnalysisFinding finding, AnalysisContext context)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        var separate = context.SeparatelyMonitoredDatabases is { Count: > 0 } list ? list.ToArray() : null;
        using var cmd = new NpgsqlCommand(separate is null ? TopBlockingChainsSql : TopBlockingChainsSkippingSeparateSql, connection) { CommandTimeout = DrillDownCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        /* The scoped read keeps its list at $4 and takes the floor as $5; the plain read has the floor at $4. */
        if (separate is not null) cmd.Parameters.AddWithValue(separate);
        cmd.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(context.TimeRangeStart));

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
                blocked_sql = reader.IsDBNull(6) ? "" : StatementPreview(reader.GetString(6)),
                blocking_sql = reader.IsDBNull(7) ? "" : StatementPreview(reader.GetString(7)),
                contentious_object = reader.IsDBNull(8) ? "" : reader.GetString(8),
                /* #7892: the blocked-process reports, or DMV samples, this one wait collapsed. */
                report_count = reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9))
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["top_blocking_chains"] = items;
    }

    // SpidFilter keeps the drill-down, fact collector, and viewer fetch in lockstep on the apex
    // (a missing blocker maps to spid 0 — see PgBlockingPairRowQuery). The pair-rows come back WITHOUT statement
    // text (#5361): up to 5,000 rows of whole text, 131 times the bytes of the 500-character cut this read carried
    // before #5320, to print the levels of three chains. The reconstruction picks the rows, and
    // PgBlockingPairRowQuery.BprChainLevelTextSql / DmvChainLevelTextSql then read the whole text of only the
    // levels shown, by event key; the drill-down payload judges it and cuts it in C# (#5320). The shared reader
    // mapping is unaffected (same column order, empty text in the two text columns).
    public const string ReconstructedChainsSql = $@"{ReconstructedChainsHead}
ORDER BY event_time DESC
LIMIT 5000";

    /// <summary>#9346: <see cref="ReconstructedChainsSql"/> with a master target's separately monitored databases cut before the cap too; the list is $5.</summary>
    public const string ReconstructedChainsSkippingSeparateSql = $@"{ReconstructedChainsHead}
{PgBlockingPairRowQuery.SeparateDatabasesBprFilter}
ORDER BY event_time DESC
LIMIT 5000";

    private const string ReconstructedChainsHead = $@"
SELECT
    {PgBlockingPairRowQuery.LeadingColumns},
    ''::text AS blocked_sql,
    ''::text AS blocking_sql,
    {PgBlockingPairRowQuery.IdentityColumns},
    contentious_object,
    {PgBlockingPairRowQuery.TrailingIdentityColumns}
FROM v_blocked_process_reports
WHERE server_id = $1 AND event_time >= $2 AND event_time <= $3
AND   collection_time >= $4
{PgBlockingPairRowQuery.SpidFilter}
{PgBlockingPairRowQuery.NotMonitorOnlyPairFilter}";

    /// <summary>
    /// Reconstructs blocking chains (same logic as the collector) and surfaces the top 3
    /// by magnitude — apex, depth, victim count, and the level-by-level structure that the
    /// flat top_blocking_chains list cannot show.
    /// </summary>
    private async Task CollectReconstructedBlockingChains(AnalysisFinding finding, AnalysisContext context)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        /* #9346: a master target leaves out the pairs of databases monitored as their own targets, cut inside both reads before their 5,000-row cap. */
        var separate = context.SeparatelyMonitoredDatabases is { Count: > 0 } list ? list.ToArray() : null;
        using var cmd = new NpgsqlCommand(separate is null ? ReconstructedChainsSql : ReconstructedChainsSkippingSeparateSql, connection) { CommandTimeout = DrillDownCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(context.TimeRangeStart));
        if (separate is not null) cmd.Parameters.AddWithValue(separate);

        var rows = new List<BlockingPairRow>();
        using (var reader = await cmd.ExecuteReaderAsync(context.CancellationToken))
        {
            while (await reader.ReadAsync(context.CancellationToken))
                rows.Add(PgBlockingPairRowQuery.Read(reader));
        }

        var bprRowCount = rows.Count;

        // Always-on DMV blocking snapshot fallback. Merge BEFORE the empty check so DMV-only blocking
        // (blocked-process-report unavailable, e.g. AWS RDS) still reconstructs.
        /* A FACTORY that stamps the deadline, not the bare `connection.CreateCommand` method group
           (#2874) - same shape and same reason as the fact collector's sibling call. The command is
           built inside AppendDmvSnapshotRowsAsync, which sets only its CommandText, so this is the
           only place its ceiling can come from.

           DrillDownCommandTimeoutSeconds, which is what every other command in this pass already
           carries. It equals Npgsql's inherited default, so this changes no timing - the point is that
           30 is now CHOSEN here rather than arrived at, which is the whole claim of that constant's
           own doc comment ("pinning it here makes the bound explicit and independent of any global
           default"). It is also why a shared floor inside the helper could not have fixed this: the
           helper cannot tell a caller that deliberately wants 30 from one that never chose. */
        await PgBlockingPairRowQuery.AppendDmvSnapshotRowsAsync(
            () =>
            {
                var dmvCommand = connection.CreateCommand();
                dmvCommand.CommandTimeout = DrillDownCommandTimeoutSeconds;
                return dmvCommand;
            },
            rows, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd,
            context.CancellationToken, includeText: false, excludeMonitorOnlyPairs: true, separateDatabases: separate);

        /* #5361: the merge appends every DMV row after the report
           rows, so every row past the report count is DMV-sourced: the source of each level's text read below. */
        var dmvKeys = rows.Skip(bprRowCount).Select(r => r.Key).ToHashSet();

        /* Both reads above leave out the pairs of databases monitored as their own targets (#9346) and a pair whose two sessions are both
           the monitor's own (#9340), inside the query before the cap: the same rules the BLOCKING_CHAIN fact applies, so the evidence does not show chains the other targets own. */

        if (rows.Count == 0) return;

        var reconstruction = BlockingChainReconstructor.Reconstruct(
            rows, maxDepth: 50, maxPairs: 5000, stepBudget: 100_000, scopeByMonitorLoop: true);

        var shownChains = BlockingChainFactBuilder.DrillDownChains(
            reconstruction, 3,
            context.BlockingCollectionIntervalMinutes ?? CollectorScheduleDefaults.DefaultBlockingIntervalMinutes);

        /* #5361: whole statement text for the levels that print, by event key, one read per source. A level whose
           row is gone by now (retention) reads as empty text. The text is judged and cut below, as before. */
        var shownKeys = shownChains.SelectMany(c => c.Levels).Select(l => l.Key).Distinct().ToList();
        var bprText = await PgBlockingPairRowQuery.ReadChainLevelTextAsync(
            connection, PgBlockingPairRowQuery.BprChainLevelTextSql, context.ServerId,
            shownKeys.Where(k => !dmvKeys.Contains(k)).ToList(),
            PerformanceMonitor.Darling.Storage.EventWindowFloor.For(context.TimeRangeStart),
            DrillDownCommandTimeoutSeconds, context.CancellationToken);
        var dmvText = await PgBlockingPairRowQuery.ReadChainLevelTextAsync(
            connection, PgBlockingPairRowQuery.DmvChainLevelTextSql, context.ServerId,
            shownKeys.Where(dmvKeys.Contains).ToList(), null,
            DrillDownCommandTimeoutSeconds, context.CancellationToken);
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
                    blocking_sql = StatementPreview(TextOf(l).BlockingSql),
                    blocked_sql = StatementPreview(TextOf(l).BlockedSql)
                }).ToList()
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["reconstructed_blocking_chains"] = items;
    }

    public const string LockModeBreakdownSql = @"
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

    private async Task CollectLockModeBreakdown(AnalysisFinding finding, AnalysisContext context)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        using var cmd = new NpgsqlCommand(LockModeBreakdownSql, connection) { CommandTimeout = DrillDownCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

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
