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
    /// Database growth trend over <c>pg_database_size_stats</c> (V136): per database with a sized sample in the lookback, the latest sample
    /// beside the earliest, top <c>$7</c> by growth, each row carrying server-wide counts and the instance total's trend. One row of counts
    /// with NULL database columns when none qualified (the <c>LEFT JOIN</c> to the summary).
    /// Sized means <c>size_bytes IS NOT NULL</c>: NULL is "could not measure" (no CONNECT or <c>pg_read_all_stats</c>), never zero.
    /// The instance total trends from <c>total_bytes</c>, never a sum, because the collector writes it NULL on every row when any
    /// database is unsized (R5). <c>databases_over_line</c> uses the scorer's two-arm line so count and grade agree.
    /// Window functions run before the <c>LIMIT</c>.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> lookback (naive UTC, <see cref="PgTargetScorer.GrowthLookbackDays"/>, not the pass window),
    /// <c>$4</c> minimum samples, <c>$5</c> growth line bytes, <c>$6</c> growth line fraction, <c>$7</c> row limit.
    /// </summary>
    public const string PgTargetDatabaseGrowthSql = @"
WITH rows_in AS (
    SELECT database_name, collection_time, size_bytes, total_bytes
    FROM pg_database_size_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
),
summary AS (
    SELECT
        COUNT(DISTINCT collection_time) AS samples_in_lookback,
        COUNT(DISTINCT database_name)   AS databases_seen,
        COUNT(DISTINCT database_name) - COUNT(DISTINCT database_name) FILTER (WHERE size_bytes IS NOT NULL) AS databases_unsized
    FROM rows_in
),
totals AS (
    SELECT DISTINCT ON (collection_time) collection_time, total_bytes
    FROM rows_in
    WHERE total_bytes IS NOT NULL
    ORDER BY collection_time
),
total_trend AS (
    SELECT
        COUNT(*)                                                     AS total_samples,
        MIN(collection_time)                                         AS total_first_at,
        (SELECT total_bytes FROM totals ORDER BY collection_time ASC  LIMIT 1) AS total_first_bytes,
        MAX(collection_time)                                         AS total_latest_at,
        (SELECT total_bytes FROM totals ORDER BY collection_time DESC LIMIT 1) AS total_latest_bytes
    FROM totals
),
sized AS (
    SELECT r.*, COUNT(*) OVER per_database AS samples
    FROM rows_in AS r
    WHERE r.size_bytes IS NOT NULL
    WINDOW per_database AS (PARTITION BY database_name)
),
latest AS (
    SELECT DISTINCT ON (database_name) database_name, collection_time, size_bytes, samples
    FROM sized
    ORDER BY database_name, collection_time DESC
),
earliest AS (
    SELECT DISTINCT ON (database_name) database_name, collection_time AS first_at, size_bytes AS first_bytes
    FROM sized
    ORDER BY database_name, collection_time ASC
),
graded AS (
    SELECT
        l.database_name,
        e.first_at,
        e.first_bytes,
        l.collection_time AS latest_at,
        l.size_bytes      AS latest_bytes,
        l.samples,
        l.size_bytes - e.first_bytes AS growth_bytes,
        COUNT(*) OVER () AS databases_considered,
        COUNT(*) FILTER (
            WHERE l.size_bytes - e.first_bytes >= $5
            AND   (l.size_bytes - e.first_bytes)::double precision >= e.first_bytes * $6
        ) OVER () AS databases_over_line
    FROM latest AS l
    JOIN earliest AS e ON e.database_name = l.database_name
    WHERE l.samples >= $4
),
placed AS (
    /* The grade of a database over the line, on GrowthGrade's ramps: the weaker of the bytes and the fraction position. 0 under the line. */
    SELECT
        g.*,
        CASE WHEN g.growth_bytes >= $5 AND g.growth_bytes::double precision >= g.first_bytes * $6
             THEN 1 + LEAST(
                 1,
                 (g.growth_bytes - $5) / ($8 - $5),
                 CASE WHEN g.first_bytes > 0 THEN (g.growth_bytes::double precision / g.first_bytes - $6) / ($9 - $6) ELSE 1 END)
             ELSE 0 END AS grade_position
    FROM graded AS g
),
ranked AS (
    SELECT
        p.*,
        ROW_NUMBER() OVER (ORDER BY p.grade_position DESC, p.growth_bytes DESC NULLS LAST, p.latest_bytes DESC, p.database_name) AS subject_rank,
        ROW_NUMBER() OVER (ORDER BY p.growth_bytes DESC NULLS LAST, p.latest_bytes DESC, p.database_name) AS growth_rank
    FROM placed AS p
)
SELECT
    s.samples_in_lookback,
    s.databases_seen,
    s.databases_unsized,
    t.total_samples,
    t.total_first_at,
    t.total_first_bytes,
    t.total_latest_at,
    t.total_latest_bytes,
    g.databases_considered,
    g.databases_over_line,
    g.database_name,
    g.first_at,
    g.first_bytes,
    g.latest_at,
    g.latest_bytes,
    g.samples,
    g.growth_bytes
FROM summary AS s
CROSS JOIN total_trend AS t
LEFT JOIN ranked AS g ON g.subject_rank = 1 OR g.growth_rank <= $7
ORDER BY g.subject_rank";

    /// <summary>
    /// <c>PG_DATABASE_GROWTH</c>: the fastest-growing database across the lookback, with the largest gainers and the instance total's trend.
    /// One read behind its own degrade so a pre-V136 store costs only this fact. No rows means no fact. Rows mean one fact, which names the
    /// withholding gate (<see cref="PgTargetScorer.GrowthUnavailableReasonKey"/>) when nothing could grade.
    /// Growth is a level, so nothing divides by <see cref="AnalysisContext.ObservedDurationMs"/>.
    /// </summary>
    private async partial Task CollectGrowthFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetDatabaseGrowthSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd).AddDays(-PgTargetScorer.GrowthLookbackDays));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(PgTargetScorer.GrowthMinimumSamples);
            cmd.Parameters.AddWithValue(PgTargetScorer.GrowthConcerningBytes);
            cmd.Parameters.AddWithValue(PgTargetScorer.GrowthConcerningFraction);
            cmd.Parameters.AddWithValue(PgTargetScorer.GrowthTopDatabases);
            cmd.Parameters.AddWithValue((double)PgTargetScorer.GrowthCriticalBytes);
            cmd.Parameters.AddWithValue(PgTargetScorer.GrowthCriticalFraction);

            Fact? fact = null;
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var samplesInLookback = ToInt64(reader.GetValue(0));
                /* The summary CTE aggregates over an empty set into one row of zeros: no row in the lookback is "no
                   data", and no data is no fact — never a zero. */
                if (samplesInLookback == 0) return;

                var databasesSeen = ToInt64(reader.GetValue(1));
                var databasesUnsized = ToInt64(reader.GetValue(2));
                var totalSamples = ToInt64(reader.GetValue(3));
                var hasDatabase = !reader.IsDBNull(10);

                if (fact is null)
                {
                    fact = new Fact
                    {
                        Source = PgTargetSources.GrowthSource,
                        Key = PgTargetFactKeys.DatabaseGrowth,
                        ServerId = context.ServerId,
                        Metadata =
                        {
                            [PgTargetScorer.GrowthLookbackDaysKey] = PgTargetScorer.GrowthLookbackDays,
                            [PgTargetScorer.GrowthSamplesInLookbackKey] = samplesInLookback,
                            [PgTargetScorer.GrowthDatabasesSeenKey] = databasesSeen,
                            [PgTargetScorer.GrowthDatabasesUnsizedKey] = databasesUnsized,
                            [PgTargetScorer.GrowthDatabasesConsideredKey] = hasDatabase ? ToInt64(reader.GetValue(8)) : 0,
                            [PgTargetScorer.GrowthDatabasesOverLineKey] = hasDatabase ? ToInt64(reader.GetValue(9)) : 0,
                            [PgTargetScorer.GrowthTotalSamplesKey] = totalSamples,
                        },
                    };

                    /* The instance total's trend, where the collector could write one: at least the sample minimum of
                       non-NULL totals. Fewer → unavailable, and the advice says why (an unsized database NULLs it). */
                    if (totalSamples >= PgTargetScorer.GrowthMinimumSamples && !reader.IsDBNull(5) && !reader.IsDBNull(7))
                    {
                        var totalFirstAt = reader.GetDateTime(4);
                        var totalFirst = ToInt64(reader.GetValue(5));
                        var totalLatestAt = reader.GetDateTime(6);
                        var totalLatest = ToInt64(reader.GetValue(7));
                        var totalGrowth = totalLatest - totalFirst;
                        var totalSpanHours = (totalLatestAt - totalFirstAt).TotalHours;
                        fact.Metadata[PgTargetScorer.GrowthTotalAvailableKey] = 1;
                        fact.Metadata[PgTargetScorer.GrowthTotalBytesKey] = totalGrowth;
                        fact.Metadata[PgTargetScorer.GrowthTotalFirstBytesKey] = totalFirst;
                        fact.Metadata[PgTargetScorer.GrowthTotalLatestBytesKey] = totalLatest;
                        fact.Metadata[PgTargetScorer.GrowthTotalSpanHoursKey] = totalSpanHours;
                        if (totalFirst > 0)
                            fact.Metadata[PgTargetScorer.GrowthTotalPctKey] = 100.0 * totalGrowth / totalFirst;
                        StampSlope(fact, PgTargetScorer.GrowthTotalBytesPerDayKey, null, PgTargetScorer.GrowthTotalDaysToDoubleKey, totalGrowth, totalLatest, totalSpanHours, totalFirst);
                    }
                    else
                    {
                        fact.Metadata[PgTargetScorer.GrowthTotalAvailableKey] = 0;
                    }

                    if (!hasDatabase)
                    {
                        /* Nothing qualified. Which honesty gate withheld it is the whole content of the fact: every
                           database unsized (the role can size nothing), or sized databases without three samples yet.
                           The total alone cannot carry the fact — it has the same sample gate. */
                        fact.Metadata[PgTargetScorer.GrowthAvailableKey] = 0;
                        fact.Metadata[PgTargetScorer.GrowthUnavailableReasonKey] = databasesUnsized >= databasesSeen
                            ? PgTargetScorer.GrowthReasonAllUnsized
                            : PgTargetScorer.GrowthReasonInsufficientSamples;
                        break;
                    }

                    /* The first row is the database with the best grade, or the largest gainer when none crossed the line: it is the fact's subject. */
                    var databaseName = reader.GetString(10);
                    var firstAt = reader.GetDateTime(11);
                    var first = ToInt64(reader.GetValue(12));
                    var latestAt = reader.GetDateTime(13);
                    var latest = ToInt64(reader.GetValue(14));
                    var samples = ToInt64(reader.GetValue(15));
                    var growth = ToInt64(reader.GetValue(16));
                    var spanHours = (latestAt - firstAt).TotalHours;

                    fact.Value = growth;
                    fact.DatabaseName = databaseName;
                    fact.ObjectName = databaseName;
                    fact.Metadata[PgTargetScorer.GrowthAvailableKey] = 1;
                    fact.Metadata[PgTargetScorer.GrowthBytesKey] = growth;
                    fact.Metadata[PgTargetScorer.GrowthFirstBytesKey] = first;
                    fact.Metadata[PgTargetScorer.GrowthLatestBytesKey] = latest;
                    fact.Metadata[PgTargetScorer.GrowthSamplesKey] = samples;
                    fact.Metadata[PgTargetScorer.GrowthSpanHoursKey] = spanHours;
                    if (first > 0)
                    {
                        fact.Metadata[PgTargetScorer.GrowthPctKey] = 100.0 * growth / first;
                        fact.Metadata[PgTargetScorer.GrowthPctComputableKey] = 1;
                    }
                    else
                    {
                        fact.Metadata[PgTargetScorer.GrowthPctComputableKey] = 0;
                    }
                    StampSlope(fact, PgTargetScorer.GrowthBytesPerDayKey, PgTargetScorer.GrowthPctPerDayKey, PgTargetScorer.GrowthDaysToDoubleKey, growth, latest, spanHours, first);
                }

                /* Every returned row — the worst included — rides by name, so the advice can list the largest gainers and
                   the graph can intersect on the database. The earliest-zero case carries no percentage. */
                var rowName = reader.GetString(10);
                var rowFirst = ToInt64(reader.GetValue(12));
                var rowGrowth = ToInt64(reader.GetValue(16));
                fact.Metadata[PgTargetScorer.GrowthNamedBytesPrefix + rowName] = rowGrowth;
                if (rowFirst > 0)
                    fact.Metadata[PgTargetScorer.GrowthNamedPctPrefix + rowName] = 100.0 * rowGrowth / rowFirst;
            }

            if (fact is not null)
                facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_database_size_stats arrived in V136 — a pre-migration store raises 42P01, classified quiet. An
               abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// Slope and straight-line extrapolation: bytes per day over the subject's span, percent per day when the earliest size allows,
    /// days-to-double as latest size over bytes per day. Nothing is stamped for a zero span or a non-positive slope.
    /// </summary>
    private static void StampSlope(Fact fact, string perDayKey, string? pctPerDayKey, string doublingKey, long growth, long latest, double spanHours, long first)
    {
        if (spanHours <= 0) return;
        var spanDays = spanHours / 24.0;
        var perDay = growth / spanDays;
        fact.Metadata[perDayKey] = perDay;
        if (pctPerDayKey is not null && first > 0)
            fact.Metadata[pctPerDayKey] = 100.0 * growth / first / spanDays;
        if (perDay > 0 && latest > 0)
            fact.Metadata[doublingKey] = latest / perDay;
    }
}
