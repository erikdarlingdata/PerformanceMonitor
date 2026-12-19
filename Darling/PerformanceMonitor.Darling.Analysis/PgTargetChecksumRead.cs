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
    /// #12130: the increase of <c>pg_database_stats.checksum_failures</c> per database over the window. <c>$1</c> server_id,
    /// <c>$2</c>/<c>$3</c> window (naive UTC). The differencing is <see cref="PgTargetDatabaseCountersSql"/>'s (per-series
    /// <c>LAG</c> over the filled rows only, the explicit reset as <c>ROW_NUMBER() &gt; 1 AND stats_reset IS DISTINCT FROM LAG(stats_reset)</c>), with one
    /// difference in policy: this is a COUNT of failures, not a rate, so the gap policy that drops a difference spanning a collector
    /// outage does not apply (a failure counted between two samples happened inside the window), and a reset interval is dropped
    /// rather than clamped, because a counter that restarted from zero and climbed past its old value would otherwise read as that
    /// many failures. A NULL counter (PostgreSQL older than 12, or checksums off) on either side makes the difference NULL, which
    /// the <c>raw_failures &gt; 0</c> test leaves out, so it never fires. A negative difference (a restart the timestamp cannot see)
    /// is left out by the same test. <c>stats_reset_count</c> counts the reset intervals so the advice can say the figure may be low.
    /// </summary>
    public const string PgTargetChecksumFailuresSql = @"
WITH differenced AS (
    SELECT
        database_name,
        checksum_failures - LAG(checksum_failures) OVER series AS raw_failures,
        (ROW_NUMBER() OVER series > 1
         AND stats_reset IS DISTINCT FROM LAG(stats_reset) OVER series) AS reset_here
    FROM pg_database_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    /* V367 (#12053): the collector fills checksum_failures on one capture in fifteen minutes and writes NULL on the rest, and a
       row stored before V367 has none. tup_returned is NULL on exactly those rows and on no filled row (every supported major
       has it), so the LAG runs across filled rows only, as DarlingPgDatabaseReader.PgDatabaseCountersSql's does (#12130). Without
       it every difference sees a NULL predecessor and the fact never fires. A filled row whose counter is NULL (PostgreSQL older
       than 12, or checksums off) still makes its difference NULL. */
    AND   tup_returned IS NOT NULL
    WINDOW series AS (
        PARTITION BY database_name
        ORDER BY collection_time
    )
)
SELECT
    database_name,
    CAST(coalesce(SUM(raw_failures) FILTER (WHERE NOT reset_here AND raw_failures > 0), 0) AS bigint) AS failures,
    CAST(count(*) FILTER (WHERE reset_here) AS integer) AS stats_reset_count
FROM differenced
GROUP BY database_name";

    /// <summary>
    /// #12130: <c>PG_CHECKSUM_FAILURES</c>, one fact for the server: the window's increase summed over every database
    /// (<see cref="PgTargetChecksumFailuresSql"/>), <see cref="Fact.DatabaseName"/> the database with the most (NULL when the
    /// shared catalogs have the most), <c>databases_affected</c> and <c>top_database_count</c> beside it, <c>window_hours</c> the
    /// analysis window and <c>stats_reset_count</c> the reset intervals left out. No fact when nothing increased. Runs before
    /// the rate families' early returns because it needs two samples, not observed seconds.
    /// </summary>
    private async Task AddChecksumFailuresFactAsync(AnalysisContext context, List<Fact> facts)
    {
        long total = 0, topCount = 0;
        int affected = 0, resets = 0;
        string? topDatabase = null;

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            using var cmd = new NpgsqlCommand(PgTargetChecksumFailuresSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var name = reader.IsDBNull(0) ? null : reader.GetString(0);
                var failures = ToInt64(reader.GetValue(1));
                resets += Convert.ToInt32(reader.GetValue(2));
                if (failures <= 0) continue;

                total += failures;
                affected++;
                if (failures > topCount)
                {
                    topCount = failures;
                    topDatabase = name;
                }
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
            return;
        }

        if (total <= 0) return;

        facts.Add(new Fact
        {
            Source = PgTargetSources.DatabaseSource,
            Key = PgTargetFactKeys.ChecksumFailures,
            Value = total,
            ServerId = context.ServerId,
            DatabaseName = topDatabase,
            Metadata =
            {
                ["databases_affected"] = affected,
                ["top_database_count"] = topCount,
                ["window_hours"] = (context.TimeRangeEnd - context.TimeRangeStart).TotalHours,
                ["stats_reset_count"] = resets,
            },
        });
    }
}
