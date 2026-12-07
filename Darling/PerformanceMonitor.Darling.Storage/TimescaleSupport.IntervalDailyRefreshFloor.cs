/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #10684: the floor a slice or repair refresh of the Query Store interval daily or the day-grain daily is clamped to.
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>
    /// The first instant a refresh of <paramref name="view"/> may start from, or null when the range needs no clamp: the view is neither
    /// <see cref="QueryStoreStatsIntervalDailyView"/> nor <see cref="QueryStoreStatsDayGrainDailyView"/>, or <paramref name="fromUtc"/>
    /// is already at or above the floor.
    /// <para>The interval daily keeps 12 days and its source, the interval hourly, keeps 7. The day-grain daily keeps every day and its
    /// source, the interval daily, keeps 12. A refresh over a range its source holds no row in deletes the rows the aggregate holds
    /// there, so a forced repair from a range start below the source's oldest row empties days that nothing can put back. The floor is
    /// the first midnight at or after the source's oldest bucket. The day that bucket falls in is held only in part when the bucket is
    /// not a midnight, and a refresh over it would replace the whole day the aggregate holds with the sums of the hours the source
    /// still holds, so that day is skipped. It is skipped only when the aggregate holds a row for it: with none there (a rebuilt
    /// aggregate) nothing whole can be overwritten, so the floor is that day's midnight and the refresh builds it from what the source
    /// holds. A source that holds no row at all gives <see cref="DateTime.MaxValue"/> when the aggregate holds rows, so nothing runs.</para>
    /// <para>#10720 item 6: the source's own retention job can drop a source chunk under a forced repair that runs for hours, and the
    /// repair would then recompute the aggregate's days over that chunk from nothing. The floor also moves past every source chunk the
    /// retention could drop within a day, by the rule the Query Store corrected daily's floor uses
    /// (<see cref="RaiseFloorPastDroppableSourceChunksAsync"/>), on the same condition: only when the aggregate holds a row in the part of
    /// those days that [<paramref name="fromUtc"/>, <paramref name="toUtc"/>) covers. The interval hourly keeps
    /// <see cref="IntervalRetentionSpan"/> and the interval daily keeps <see cref="IntervalDailyRetentionSpan"/>.</para>
    /// </summary>
    public static async Task<DateTime?> ReadIntervalDailyRefreshFloorAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, CancellationToken cancellationToken,
        DateTime? utcNow = null, DateTime? toUtc = null)
    {
        string source;
        TimeSpan sourceRetention;
        if (string.Equals(view, QueryStoreStatsIntervalDailyView, StringComparison.Ordinal))
        {
            source = QueryStoreStatsIntervalHourlyView;
            sourceRetention = IntervalRetentionSpan;
        }
        else if (string.Equals(view, QueryStoreStatsDayGrainDailyView, StringComparison.Ordinal))
        {
            source = QueryStoreStatsIntervalDailyView;
            sourceRetention = IntervalDailyRetentionSpan;
        }
        else
        {
            return null;
        }

        /* The oldest bucket is read from the materialization's oldest chunk, not a min(bucket) over the view planned over every chunk;
           a view that is not a continuous aggregate, or whose materialization holds no row, reads the view itself. */
        var oldestSource = await ReadOldestBucketOfAsync(connection, source, cancellationToken);
        var aggregateMaterialization = await ReadMaterializationFromCatalogAsync(connection, view, cancellationToken);
        if (oldestSource is not DateTime oldest)
        {
            var oldestHeld = aggregateMaterialization is { } held
                ? await ReadMaterializationOldestBucketAsync(connection, held, cancellationToken)
                : await ReadOldestBucketAsync(connection, view, cancellationToken);
            return oldestHeld is null ? null : DateTime.MaxValue;
        }

        var floor = CeilDay(oldest);
        if (oldest > oldest.Date)
        {
            var relation = aggregateMaterialization is { } mat ? $"\"{mat.Schema}\".\"{mat.Name}\"" : $"collect.{view}";
            var at = oldest.Date.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
            if (await ScalarAsync(connection, $"SELECT EXISTS (SELECT 1 FROM {relation} WHERE bucket = '{at}'::timestamp)", cancellationToken) is not true)
            {
                floor = oldest.Date;
            }
        }

        floor = await RaiseFloorPastDroppableSourceChunksAsync(connection, source, sourceRetention, view, floor, fromUtc, toUtc, utcNow, cancellationToken);
        return fromUtc < floor ? floor : null;
    }

    private static async Task<DateTime?> ReadOldestBucketOfAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        DateTime? oldest = null;
        if (await ReadMaterializationFromCatalogAsync(connection, view, cancellationToken) is { } materialization)
        {
            oldest = await ReadMaterializationOldestBucketAsync(connection, materialization, cancellationToken);
        }

        return oldest ?? await ReadOldestBucketAsync(connection, view, cancellationToken);
    }
}
