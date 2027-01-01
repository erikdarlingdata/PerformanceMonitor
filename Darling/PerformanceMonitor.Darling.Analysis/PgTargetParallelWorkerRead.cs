/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12134: per-database increase of <c>pg_database_stats.parallel_workers_to_launch</c> and <c>parallel_workers_launched</c>.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC). Differencing is <see cref="PgTargetChecksumFailuresSql"/>'s:
    /// <c>LAG</c> over filled rows only (<c>tup_returned IS NOT NULL</c>, as the V367 and V386 counters fill on only some
    /// captures), reset detected by <c>stats_reset</c>. An interval counts only when not a reset and both differences are present
    /// and non-negative. A reset (or crash restart) or fallen counter is dropped whole, never clamped, or a restarted pair that
    /// passed its old value reads as that many workers. A step to another node is dropped like a reset (#14506). PostgreSQL 18 keeps
    /// counters over a clean restart. A NULL pair (before PostgreSQL 18 or V386) is not counted.
    /// </summary>
    public const string PgTargetParallelWorkersSql = @"
WITH " + PostmasterRestart.NodeChangesCte + @",
differenced AS (
    SELECT
        database_name,
        parallel_workers_to_launch - LAG(parallel_workers_to_launch) OVER series AS raw_to_launch,
        parallel_workers_launched  - LAG(parallel_workers_launched)  OVER series AS raw_launched,
        (ROW_NUMBER() OVER series > 1
         AND stats_reset IS DISTINCT FROM LAG(stats_reset) OVER series)
        OR " + PostmasterRestart.OtherNodeDatabaseSql + @"
        OR " + PostmasterRestart.AcrossNodesSql + @" AS reset_here
    FROM pg_database_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    /* The V367 filter of PgTargetChecksumFailuresSql: tup_returned is NULL on the captures the collector did not fill and on no filled
       one, so the LAG runs across filled rows only. Without it every difference sees a NULL predecessor and the fact never fires. */
    AND   tup_returned IS NOT NULL
    WINDOW series AS (
        PARTITION BY database_name
        ORDER BY collection_time
    )
),
judged AS (
    SELECT
        database_name,
        reset_here,
        raw_to_launch,
        raw_launched,
        (NOT reset_here AND raw_to_launch >= 0 AND raw_launched >= 0) AS usable,
        (NOT reset_here AND (raw_to_launch < 0 OR raw_launched < 0)) AS rewound_here
    FROM differenced
)
SELECT
    database_name,
    CAST(coalesce(SUM(raw_to_launch) FILTER (WHERE usable), 0) AS bigint) AS to_launch,
    CAST(coalesce(SUM(raw_launched) FILTER (WHERE usable), 0) AS bigint) AS launched,
    CAST(count(*) FILTER (WHERE usable) AS integer) AS intervals,
    CAST(count(*) FILTER (WHERE reset_here OR rewound_here) AS integer) AS stats_reset_count
FROM judged
GROUP BY database_name";

    /// <summary>
    /// #12134: the three worker settings of the newest config snapshot, server-wide rows only. <c>$1</c> server, <c>$2</c> window end, <c>$3</c> the lower
    /// bound <see cref="ConfigSnapshotLowerBounds"/> hands it. Same shape as <see cref="PgTargetWalSettingsSql"/>.
    /// </summary>
    public const string PgTargetParallelSettingsSql = @"
SELECT
    c.name,
    c.setting,
    c.unit,
    c.collection_time
FROM pg_server_config AS c
WHERE c.server_id = $1
AND   c.collection_time >= $3
AND   c.collection_time = (
          SELECT MAX(collection_time)
          FROM pg_server_config
          WHERE server_id = $1
          AND   collection_time >= $3
          AND   collection_time <= $2)
AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
AND   coalesce(c.source, '') NOT IN ('user', 'database', 'database user')
AND   c.database_name IS NULL
AND   c.role_name IS NULL
AND   c.name IN ('max_parallel_workers', 'max_worker_processes', 'max_parallel_workers_per_gather')";

    /// <summary>
    /// #12134: <c>PG_PARALLEL_WORKER_STARVATION</c>, one server fact: <c>Value</c> is the window's unlaunched share over all
    /// databases' usable intervals, and <see cref="Fact.DatabaseName"/> the database with the most unlaunched (NULL when none, or
    /// shared catalogs). Current <c>max_parallel_workers</c>, <c>max_worker_processes</c> and
    /// <c>max_parallel_workers_per_gather</c> ride along for the advice. No fact with no usable interval, nothing planned or all
    /// launched: an unmeasured share is never zero. Runs before the rate families' early returns as it needs only two samples.
    /// </summary>
    private async Task AddParallelWorkerStarvationFactAsync(AnalysisContext context, List<Fact> facts)
    {
        long planned = 0, launched = 0, topUnlaunched = 0;
        int intervals = 0, resets = 0;
        string? topDatabase = null;
        var settings = new Dictionary<string, (string? Setting, string? Unit)>(StringComparer.Ordinal);

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            using (var cmd = new NpgsqlCommand(PgTargetParallelWorkersSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
            {
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    var name = reader.IsDBNull(0) ? null : reader.GetString(0);
                    var rowPlanned = ToInt64(reader.GetValue(1));
                    var rowLaunched = ToInt64(reader.GetValue(2));
                    intervals += Convert.ToInt32(reader.GetValue(3));
                    resets += Convert.ToInt32(reader.GetValue(4));

                    planned += rowPlanned;
                    launched += rowLaunched;
                    var rowUnlaunched = rowPlanned - rowLaunched;
                    if (rowUnlaunched > topUnlaunched)
                    {
                        topUnlaunched = rowUnlaunched;
                        topDatabase = name;
                    }
                }
            }

            /* The settings are read only when there is a finding to put them on. */
            if (intervals > 0 && planned > launched)
                (settings, _) = await ReadWalSettingsAsync(context, connection, PgTargetParallelSettingsSql);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
            return;
        }

        if (intervals <= 0 || planned <= 0 || planned <= launched) return;

        var unlaunched = planned - launched;
        var fact = new Fact
        {
            Source = PgTargetSources.DatabaseSource,
            Key = PgTargetFactKeys.ParallelWorkerStarvation,
            Value = unlaunched / (double)planned,
            ServerId = context.ServerId,
            DatabaseName = topDatabase,
            Metadata =
            {
                ["workers_planned"] = planned,
                ["workers_launched"] = launched,
                ["workers_unlaunched"] = unlaunched,
                ["intervals"] = intervals,
                ["stats_reset_count"] = resets,
                ["window_hours"] = (context.TimeRangeEnd - context.TimeRangeStart).TotalHours,
            },
        };

        foreach (var setting in ParallelWorkerSettings)
        {
            if (settings.TryGetValue(setting, out var row) && PgSettingValue.ToNumber(row.Setting) is { } value && value >= 0)
                fact.Metadata[setting] = value;
        }

        facts.Add(fact);
    }

    private static readonly string[] ParallelWorkerSettings = ["max_parallel_workers", "max_worker_processes", "max_parallel_workers_per_gather"];
}
