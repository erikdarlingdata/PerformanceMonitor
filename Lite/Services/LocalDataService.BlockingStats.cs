/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// One per-minute bucket of blocking severity (the Blocking Stats sub-tab): the count of blocked-process events plus the
/// total, max and avg blocking duration (ms), the Lite equivalent of the Dashboard's <c>collect.blocking_deadlock_stats</c>,
/// computed from the raw <c>blocked_process_reports</c> rows. The duration is each blocked process's <c>wait_time_ms</c>.
/// </summary>
public sealed record BlockingDurationStatsPoint(
    DateTime Time, int EventCount, long TotalDurationMs, long MaxDurationMs, double AvgDurationMs, string? Source = null);

/* The DeadlockSeverityStatsPoint record moved to PerformanceMonitor.Common (#2484), because the headless
   service needed the same shape and a third identical copy is how three surfaces end up disagreeing about
   one deadlock. Only the RECORD is shared; the aggregation below stays here, since Lite parses graphs into
   DeadlockProcessDetail where Darling uses DeadlockProcessNode -- unifying those is a separate question. */

public partial class LocalDataService
{
    /// <summary>
    /// Blocking duration per minute, the companion to <see cref="GetBlockingTrendAsync"/> over the same two sources. This read
    /// chooses between them for the window, the trend for each minute: XE reports, or the DMV snapshots of a scope with no report in the window (no double count, #13667). Both arms
    /// honor the #1319 database filter.
    /// </summary>
    public async Task<List<BlockingDurationStatsPoint>> GetBlockingDurationStatsAsync(
        int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null)
    {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);

        /* The same source rule as the count trend, so the severity chart and the count chart draw from the same rows. A session counts once in each snapshot. */
        command.CommandText = ApplySessionScope(@"
WITH bpr AS (
    SELECT
        DATE_TRUNC('minute', event_time) AS bucket,
        /*SCOPE:*/ AS session_scope,
        COUNT(*) AS event_count,
        CAST(COALESCE(SUM(wait_time_ms), 0) AS BIGINT) AS total_duration_ms,
        CAST(COALESCE(MAX(wait_time_ms), 0) AS BIGINT) AS max_duration_ms,
        COUNT(wait_time_ms) AS timed_count,
        '" + BlockingWaits.ReportSource + @"' AS source
    FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time > $2 AND event_time <= $3 AND " + BlockingWaits.NotSelfWaitSql + dbClause) + @" AS ev
    GROUP BY 1, 2
),
dmv AS (
    SELECT
        DATE_TRUNC('minute', event_time) AS bucket,
        session_scope,
        COUNT(*) AS event_count,
        CAST(COALESCE(SUM(wait_time_ms), 0) AS BIGINT) AS total_duration_ms,
        CAST(COALESCE(MAX(wait_time_ms), 0) AS BIGINT) AS max_duration_ms,
        COUNT(wait_time_ms) AS timed_count,
        '" + BlockingWaits.SnapshotSource + @"' AS source
    FROM (
        SELECT event_time, wait_time_ms, /*SCOPE:*/ AS session_scope,
            " + BlockingWaits.SnapshotSessionRowSql("event_time", "/*SCOPE:*/") + @" AS session_row
        FROM v_dmv_blocking_snapshots
        WHERE server_id = $1 AND event_time > $2 AND event_time <= $3 AND " + BlockingWaits.NotSelfWaitSql + dbClause + @"
    ) AS session_rows
    WHERE session_row = 1
    GROUP BY 1, 2
)
SELECT
    bucket,
    CAST(SUM(event_count) AS BIGINT) AS event_count,
    CAST(SUM(total_duration_ms) AS BIGINT) AS total_duration_ms,
    MAX(max_duration_ms) AS max_duration_ms,
    COALESCE(CAST(SUM(total_duration_ms) AS DOUBLE) / NULLIF(CAST(SUM(timed_count) AS DOUBLE), 0), 0) AS avg_duration_ms,
    " + BlockingWaits.CombinedSourceSql + @" AS source
FROM (
    SELECT bucket, event_count, total_duration_ms, max_duration_ms, timed_count, source FROM bpr
    UNION ALL
    SELECT bucket, event_count, total_duration_ms, max_duration_ms, timed_count, source FROM dmv
    WHERE session_scope NOT IN (SELECT session_scope FROM bpr)
) AS arms
GROUP BY bucket
ORDER BY bucket", perDatabase);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<BlockingDurationStatsPoint>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new BlockingDurationStatsPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
                reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                reader.IsDBNull(5) ? null : reader.GetString(5)));
        }

        return items;
    }

    /// <summary>
    /// Deadlock severity per minute (victims, total, max and avg wait). Reads <c>StoredEventCopies.Deadlocks</c> on
    /// <c>deadlock_time</c> like <see cref="GetDeadlockTrendAsync"/>, with no LIMIT, so the counts reconcile.
    /// The graph parse runs off the UI thread (#1193).
    /// </summary>
    public async Task<List<DeadlockSeverityStatsPoint>> GetDeadlockSeverityStatsAsync(
        int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        var rows = new List<DeadlockRow>();

        using (var connection = await OpenConnectionAsync())
        using (var command = connection.CreateCommand())
        {
            var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

            command.CommandText = @"
SELECT
    deadlock_time,
    deadlock_graph_xml
FROM " + StoredEventCopies.Deadlocks("server_id = $1 AND deadlock_time > $2 AND deadlock_time <= $3") + @" AS dl
ORDER BY deadlock_time";

            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = startTime });
            command.Parameters.Add(new DuckDBParameter { Value = endTime });

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                rows.Add(new DeadlockRow
                {
                    DeadlockTime = reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                    DeadlockGraphXml = reader.IsDBNull(1) ? "" : reader.GetString(1)
                });
            }
        }

        /* Parse each graph + aggregate on the thread pool (Lite's #1193 discipline): deadlocks are low-volume,
           but the sp_BlitzLock-style walk is still CPU-bound, so it never runs on the dispatcher. */
        return await Task.Run(() => AggregateDeadlockSeverity(rows));
    }

    /// <summary>
    /// Parses deadlock graphs like the Deadlocks grid and rolls processes up per minute of <c>deadlock_time</c>: victim count is
    /// the sum of <see cref="DeadlockProcessDetail.IsVictim"/>, waits cover every process (avg is total / processes). A null
    /// <c>deadlock_time</c> contributes nothing. Re-sorted because the dictionary loses read order.
    /// </summary>
    internal static List<DeadlockSeverityStatsPoint> AggregateDeadlockSeverity(List<DeadlockRow> rows)
    {
        var details = DeadlockProcessDetail.ParseFromRows(rows);
        var buckets = new Dictionary<DateTime, DeadlockSeverityAccumulator>();

        foreach (var detail in details)
        {
            if (detail.DeadlockTime is not { } dt)
                continue;

            var bucket = TruncateToMinute(dt);
            if (!buckets.TryGetValue(bucket, out var acc))
            {
                acc = new DeadlockSeverityAccumulator();
                buckets[bucket] = acc;
            }

            if (detail.IsVictim)
                acc.VictimCount++;
            acc.TotalWaitMs += detail.WaitTime;
            if (detail.WaitTime > acc.MaxWaitMs)
                acc.MaxWaitMs = detail.WaitTime;
            acc.ProcessCount++;
        }

        return buckets
            .OrderBy(kvp => kvp.Key)
            .Select(kvp => new DeadlockSeverityStatsPoint(
                kvp.Key,
                kvp.Value.VictimCount,
                kvp.Value.TotalWaitMs,
                kvp.Value.MaxWaitMs,
                kvp.Value.ProcessCount > 0 ? (double)kvp.Value.TotalWaitMs / kvp.Value.ProcessCount : 0.0))
            .ToList();
    }

    /// <summary>Mutable per-bucket accumulator for <see cref="AggregateDeadlockSeverity"/> (a reference type so
    /// the <c>TryGetValue</c> handle mutates the stored instance in place — one alloc per populated minute,
    /// which is negligible at deadlock volumes).</summary>
    private sealed class DeadlockSeverityAccumulator
    {
        public int VictimCount;
        public long TotalWaitMs;
        public long MaxWaitMs;
        public int ProcessCount;
    }

    /// <summary>Truncates to the minute to match DuckDB <c>DATE_TRUNC('minute', …)</c> (the count trend's
    /// bucketing), preserving the value's <see cref="DateTimeKind"/> (naive UTC from the store).</summary>
    private static DateTime TruncateToMinute(DateTime value) =>
        new(value.Ticks - (value.Ticks % TimeSpan.TicksPerMinute), value.Kind);
}
