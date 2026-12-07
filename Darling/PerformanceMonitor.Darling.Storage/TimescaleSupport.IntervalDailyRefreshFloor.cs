/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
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
    /// The first instant a refresh of <paramref name="view"/> may start from, or null when the range needs no clamp: the view is not one of
    /// the four below, or <paramref name="fromUtc"/> is already at or above the floor.
    /// <para>The interval daily keeps 12 days and its source, the interval hourly, keeps 7. The day-grain daily keeps every day and its
    /// source, the interval daily, keeps 12. A refresh over a range its source holds no row in deletes the rows the aggregate holds
    /// there, so a forced repair from a range start below the source's oldest row empties days that nothing can put back. The floor is
    /// the first midnight at or after the source's oldest bucket. The day that bucket falls in is held only in part when the bucket is
    /// not a midnight, and a refresh over it would replace the whole day the aggregate holds with the sums of the hours the source
    /// still holds, so that day is skipped. It is skipped only when the aggregate holds a row for it: with none there (a rebuilt
    /// aggregate) nothing whole can be overwritten, so the floor is that day's midnight and the refresh builds it from what the source
    /// holds. A source that holds no row at all gives <see cref="DateTime.MaxValue"/> when the aggregate holds rows, so nothing runs.</para>
    /// <para>#10720: the corrected hourly (90 days) and the corrected daily (no retention) read the same 7-day interval hourly, so the
    /// same floor applies to them. The corrected hourly's buckets are the interval hourly's, so its floor is the oldest bucket itself,
    /// with no partial day to skip. The corrected daily is clamped here only when it has no copy marker: with a marker
    /// <see cref="ReadQueryStoreDailyRefreshFloorAsync"/> sets its floor.</para>
    /// <para>#10720 item 6: the source's own retention job can drop a source chunk under a forced repair that runs for hours, and the
    /// repair would then recompute the aggregate's days over that chunk from nothing. The floor also moves past every source chunk the
    /// retention could drop within a day, by the rule the Query Store corrected daily's floor uses
    /// (<see cref="RaiseFloorPastDroppableSourceChunksAsync"/>), on the same condition: only when the aggregate holds a row in the part of
    /// those days that [<paramref name="fromUtc"/>, <paramref name="toUtc"/>) covers. The result is the higher of the two edges, the
    /// source's oldest day (above) and the droppable chunk's end. The interval hourly keeps <see cref="IntervalRetentionSpan"/> and the
    /// interval daily keeps <see cref="IntervalDailyRetentionSpan"/>.</para>
    /// </summary>
    public static async Task<DateTime?> ReadIntervalDailyRefreshFloorAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, CancellationToken cancellationToken,
        DateTime? utcNow = null, DateTime? toUtc = null, Func<Task>? betweenChunkAndBucketReads = null)
    {
        string source;
        TimeSpan sourceRetention;
        var dayGrain = true;
        if (string.Equals(view, QueryStoreStatsIntervalDailyView, StringComparison.Ordinal)
            || string.Equals(view, QueryStoreStatsCorrectedDailyView, StringComparison.Ordinal))
        {
            source = QueryStoreStatsIntervalHourlyView;
            sourceRetention = IntervalRetentionSpan;
        }
        else if (string.Equals(view, QueryStoreStatsDayGrainDailyView, StringComparison.Ordinal))
        {
            source = QueryStoreStatsIntervalDailyView;
            sourceRetention = IntervalDailyRetentionSpan;
        }
        else if (string.Equals(view, QueryStoreStatsCorrectedHourlyView, StringComparison.Ordinal))
        {
            source = QueryStoreStatsIntervalHourlyView;
            sourceRetention = IntervalRetentionSpan;
            dayGrain = false;
        }
        else
        {
            return null;
        }

        /* #10830: the droppable-chunk bound is read before the oldest bucket, so a chunk the retention job drops between the two reads
           shows in the oldest-bucket read (see ReadQueryStoreDailyRefreshFloorAsync). */
        var droppable = await ReadDroppableSourceChunkEndAsync(connection, source, sourceRetention, utcNow, cancellationToken);
        if (betweenChunkAndBucketReads is not null)
        {
            await betweenChunkAndBucketReads();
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

        if (!dayGrain)
        {
            /* The corrected hourly's source is the interval hourly, so its retention job can drop a chunk under a long repair here as it
               does under the dailies' (#10720 item 6): the floor is the higher of the oldest bucket and the droppable chunk's end. */
            var hourlyFloor = await RaiseFloorPastDroppableSourceChunksAsync(connection, droppable, view, oldest, fromUtc, toUtc, cancellationToken);
            return fromUtc < hourlyFloor ? hourlyFloor : null;
        }

        var floor = CeilDay(oldest);
        if (oldest > oldest.Date)
        {
            /* The probe is store-wide on purpose, not per server (#10676): a day any server holds a row for is a day the aggregate
               holds, and the refresh is store-wide too, so one server's row is enough to keep the day. */
            if (!await AggregateHoldsDayAsync(connection, view, aggregateMaterialization, oldest.Date, cancellationToken))
            {
                floor = oldest.Date;
            }
        }

        floor = await RaiseFloorPastDroppableSourceChunksAsync(connection, droppable, view, floor, fromUtc, toUtc, cancellationToken);
        return fromUtc < floor ? floor : null;
    }

    /// <summary>
    /// #10720, #10775: the days the day-grain daily's refresh must leave alone, oldest first. The interval hourly's oldest bucket is not a
    /// midnight and that day D is held in part by it. With no interval daily row for D the interval daily's own repair builds D from the
    /// part (the floor above allows it), so the interval daily's D is partial, and a forced refresh of the day-grain daily over D would read
    /// that partial day as whole and replace the totals the day-grain daily holds for D. Once the interval hourly's retention moves on, its
    /// oldest bucket is on a later day and D is no longer found there, so every day the interval daily built from part of a day is also
    /// read from the record <see cref="RecordIntervalDailyPartialDayAsync"/> keeps (#10775). A day is skipped only when the day-grain
    /// daily holds a row for it: with none there nothing whole can be overwritten, and the refresh builds the day from the interval
    /// daily's row. Only the day-grain daily is asked: the interval daily's own D is handled by
    /// <see cref="ReadIntervalDailyRefreshFloorAsync"/>. A day-grain refresh over a D the interval daily holds whole is skipped too,
    /// because the interval daily's row can't be told apart from a partial one, and a skipped day keeps its retained totals.
    /// </summary>
    public static async Task<IReadOnlyList<DateTime>> ReadDayGrainDailyPartialDaysAsync(
        NpgsqlConnection connection, string view, CancellationToken cancellationToken, DateTime? utcNow = null)
        => (await ReadDayGrainDailyPartialDaySourcesAsync(connection, view, cancellationToken, utcNow)).Days;

    /// <summary>
    /// <see cref="ReadDayGrainDailyPartialDaysAsync"/> with each day's source (#10775 review): <c>Recorded</c> holds the days the record
    /// names, which the interval daily built from part of the day, and a day not in it is the interval hourly's own non-midnight oldest
    /// day, which the interval hourly holds in part whether or not the interval daily built it partial. A caller's notice words the two
    /// apart.
    /// </summary>
    internal static async Task<(IReadOnlyList<DateTime> Days, IReadOnlySet<DateTime> Recorded)> ReadDayGrainDailyPartialDaySourcesAsync(
        NpgsqlConnection connection, string view, CancellationToken cancellationToken, DateTime? utcNow = null)
    {
        var none = (Array.Empty<DateTime>() as IReadOnlyList<DateTime>, new HashSet<DateTime>() as IReadOnlySet<DateTime>);
        if (!string.Equals(view, QueryStoreStatsDayGrainDailyView, StringComparison.Ordinal))
        {
            return none;
        }

        var recorded = await ReadIntervalDailyPartialDaysAsync(connection, cancellationToken, utcNow);
        var candidates = new SortedSet<DateTime>(recorded);
        if (await ReadOldestBucketOfAsync(connection, QueryStoreStatsIntervalHourlyView, cancellationToken) is DateTime oldest && oldest > oldest.Date)
        {
            candidates.Add(oldest.Date);
        }

        if (candidates.Count == 0)
        {
            return none;
        }

        var materialization = await ReadMaterializationFromCatalogAsync(connection, view, cancellationToken);
        var relation = materialization is { } mat ? $"\"{mat.Schema}\".\"{mat.Name}\"" : $"collect.{view}";
        var held = new HashSet<DateTime>();
        using var read = new NpgsqlCommand($"SELECT DISTINCT bucket FROM {relation} WHERE bucket = ANY($1::timestamp[])", connection) { CommandTimeout = SetupTimeoutSeconds };
        read.Parameters.AddWithValue(candidates.ToArray());
        using (var reader = await read.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                held.Add(reader.GetDateTime(0));
            }
        }

        return (candidates.Where(held.Contains).ToList(), recorded.Where(held.Contains).ToHashSet());
    }

    private static async Task<bool> AggregateHoldsDayAsync(
        NpgsqlConnection connection, string view, (string Schema, string Name)? materialization, DateTime day, CancellationToken cancellationToken)
    {
        var relation = materialization is { } mat ? $"\"{mat.Schema}\".\"{mat.Name}\"" : $"collect.{view}";
        var at = day.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
        return await ScalarAsync(connection, $"SELECT EXISTS (SELECT 1 FROM {relation} WHERE bucket = '{at}'::timestamp)", cancellationToken) is true;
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
