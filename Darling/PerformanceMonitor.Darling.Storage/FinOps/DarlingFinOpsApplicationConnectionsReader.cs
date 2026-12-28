/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// One application's connection counts and collected resource figures over the window. The times are naive UTC, as
/// stored; the caller converts them for display.
/// </summary>
public sealed record ApplicationConnectionUsage(
    string ApplicationName, decimal AvgConnections, int MaxConnections, decimal AvgRunning, int MaxRunning, decimal AvgSleeping,
    int MaxSleeping, decimal AvgDormant, int MaxDormant, long AvgCpuTimeMs, long MaxCpuTimeMs, double AvgReads, long MaxReads,
    long AvgWrites, long MaxWrites, double AvgLogicalReads, long MaxLogicalReads, long SampleCount,
    DateTime FirstSeenUtc, DateTime LastSeenUtc);

/// <summary>
/// The FinOps Application Connections read, shared by the viewer and the service so there is one copy of the SQL.
/// It returns naive-UTC records; the viewer keeps the clock and the display conversion.
/// </summary>
public static class DarlingFinOpsApplicationConnectionsReader
{
    /// <summary>
    /// Per-application connection counts plus the per-app resource and session-status metrics from session_stats (last 24h). The average over
    /// every capture of the window and the MAX for the connection, running, sleeping and dormant counts and the CPU, reads, writes and logical-reads
    /// columns (nullable, so both yield NULL until populated). $1 server_id, $2 cutoff.
    /// </summary>
    public const string ApplicationConnectionsSql = @"
WITH samples AS MATERIALIZED (
    SELECT program_name, collection_time, connection_count, running_count, sleeping_count, dormant_count,
           total_cpu_time_ms, total_reads, total_writes, total_logical_reads
    FROM v_session_stats
    WHERE server_id = $1
    AND   collection_time >= $2
),
/* #13431: a capture stores no row for a program without a session, and none at all when no program has one. So every average divides by the
   stored captures and the collector's good runs with no row, and a missing row counts as 0. A run whose rows were purged had rows, so it does
   not count. A row whose figure was not collected (NULL) leaves its capture out of that figure's average. */
captures AS (
    SELECT (SELECT COUNT(DISTINCT collection_time) FROM samples)
        + (SELECT COUNT(*)
           FROM v_collection_log
           WHERE server_id = $1
           AND   collector_name = 'session_stats'
           AND   status = 'SUCCESS'
           AND   rows_collected = 0
           AND   collection_time >= $2) AS n
)
SELECT
    s.program_name,
    CAST(SUM(s.connection_count) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.connection_count), 0) AS DECIMAL(18,4)) AS avg_connections,
    MAX(s.connection_count) AS max_connections,
    CAST(SUM(s.running_count) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.running_count), 0) AS DECIMAL(18,4)) AS avg_running,
    MAX(s.running_count) AS max_running,
    CAST(SUM(s.sleeping_count) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.sleeping_count), 0) AS DECIMAL(18,4)) AS avg_sleeping,
    MAX(s.sleeping_count) AS max_sleeping,
    CAST(SUM(s.dormant_count) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.dormant_count), 0) AS DECIMAL(18,4)) AS avg_dormant,
    MAX(s.dormant_count) AS max_dormant,
    CAST(SUM(s.total_cpu_time_ms) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.total_cpu_time_ms), 0) AS BIGINT) AS avg_cpu_time_ms,
    MAX(s.total_cpu_time_ms) AS max_cpu_time_ms,
    CAST(SUM(s.total_reads) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.total_reads), 0) AS DOUBLE PRECISION) AS avg_reads,
    MAX(s.total_reads) AS max_reads,
    CAST(SUM(s.total_writes) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.total_writes), 0) AS BIGINT) AS avg_writes,
    MAX(s.total_writes) AS max_writes,
    CAST(SUM(s.total_logical_reads) * 1.0 / NULLIF(MAX(w.n) - COUNT(*) + COUNT(s.total_logical_reads), 0) AS DOUBLE PRECISION) AS avg_logical_reads,
    MAX(s.total_logical_reads) AS max_logical_reads,
    COUNT(*) AS sample_count,
    MIN(s.collection_time) AS first_seen,
    MAX(s.collection_time) AS last_seen
FROM samples AS s
CROSS JOIN captures AS w
GROUP BY s.program_name
ORDER BY max_connections DESC";

    /// <summary>Reads the per-application connection figures since <paramref name="cutoffUtc"/> (naive UTC).</summary>
    public static async Task<List<ApplicationConnectionUsage>> GetApplicationConnectionsAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(ApplicationConnectionsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(cutoffUtc, DateTimeKind.Unspecified) });

        var items = new List<ApplicationConnectionUsage>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new ApplicationConnectionUsage(
                ApplicationName: reader.IsDBNull(0) ? "" : reader.GetString(0),
                AvgConnections: reader.IsDBNull(1) ? 0m : SmallNumber.Rounded(Convert.ToDecimal(reader.GetValue(1)), 1),
                MaxConnections: reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2)),
                AvgRunning: reader.IsDBNull(3) ? 0m : SmallNumber.Rounded(Convert.ToDecimal(reader.GetValue(3)), 1),
                MaxRunning: reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4)),
                AvgSleeping: reader.IsDBNull(5) ? 0m : SmallNumber.Rounded(Convert.ToDecimal(reader.GetValue(5)), 1),
                MaxSleeping: reader.IsDBNull(6) ? 0 : Convert.ToInt32(reader.GetValue(6)),
                AvgDormant: reader.IsDBNull(7) ? 0m : SmallNumber.Rounded(Convert.ToDecimal(reader.GetValue(7)), 1),
                MaxDormant: reader.IsDBNull(8) ? 0 : Convert.ToInt32(reader.GetValue(8)),
                AvgCpuTimeMs: reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9)),
                MaxCpuTimeMs: reader.IsDBNull(10) ? 0L : Convert.ToInt64(reader.GetValue(10)),
                AvgReads: reader.IsDBNull(11) ? 0d : Convert.ToDouble(reader.GetValue(11)),
                MaxReads: reader.IsDBNull(12) ? 0L : Convert.ToInt64(reader.GetValue(12)),
                AvgWrites: reader.IsDBNull(13) ? 0L : Convert.ToInt64(reader.GetValue(13)),
                MaxWrites: reader.IsDBNull(14) ? 0L : Convert.ToInt64(reader.GetValue(14)),
                AvgLogicalReads: reader.IsDBNull(15) ? 0d : Convert.ToDouble(reader.GetValue(15)),
                MaxLogicalReads: reader.IsDBNull(16) ? 0L : Convert.ToInt64(reader.GetValue(16)),
                SampleCount: reader.IsDBNull(17) ? 0 : Convert.ToInt64(reader.GetValue(17)),
                FirstSeenUtc: reader.GetDateTime(18),
                LastSeenUtc: reader.GetDateTime(19)));
        }
        return items;
    }
}
