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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>One size series of the store: the whole store or one object. <see cref="Sizes"/>[k] is the mean of the hourly sizes in the 24 hours
/// that end k days before the newest whole-store sample (index 0 is the last 24 hours), or null when that day has fewer than
/// <see cref="StoreGrowthJudge.MinDaySamples"/> samples. A mean does not depend on where one sample lands on a compressed table's sawtooth (#10789).
/// <see cref="LastDayRise"/> is the mean of the last day's newest 12 hours less the mean of its oldest 12 (see
/// <see cref="StoreGrowthJudge.LastDayRise"/>), or null when either half has no sample.</summary>
internal sealed record StoreGrowthSeries(string Name, bool IsStore, long?[] Sizes, long? LastDayRise = null);

/// <summary>What one read of <c>collect.store_metrics</c> found: the whole store and each object, one mean size per day.</summary>
internal sealed record StoreGrowthReading(IReadOnlyList<StoreGrowthSeries> Series);

/// <summary>One line the Store Growth alert judged: the last day's growth and the object's own typical day, both in bytes.
/// <see cref="BaselineBytes"/> is null when fewer than <see cref="StoreGrowthJudge.MinBaselineDays"/> daily values exist. <see cref="TakingIn"/>
/// is true when the line crossed and its growth is not shown to be a daily rate yet: unless the day before grew too (see
/// <see cref="StoreGrowthJudge.GrewTheDayBefore"/>) and by at least half the last day's growth, and, below an older high, the last day is
/// known to climb (#10881). A usual day before, a smaller unrelated one, or one with no growth value leaves it taking in (#10868, #10871). A day mean takes a change in over the 24 hours after it, so the last
/// day's mean then may hold only part of the change. <see cref="Held"/> is true when the line did not cross
/// but would have on every test except the day before, and that day has no growth value: the rate is unknown, not usual (#10871).</summary>
internal sealed record StoreGrowthLine(string Name, bool IsStore, long GrowthBytes, long? BaselineBytes, bool Crossed, bool TakingIn = false, bool Held = false);

/// <summary>The verdict of one judgment: the whole store's line, and the objects that crossed their own line, largest growth first.
/// <see cref="HeldObjects"/> counts the objects whose line is <see cref="StoreGrowthLine.Held"/>.</summary>
internal sealed record StoreGrowthVerdict(StoreGrowthLine? Store, IReadOnlyList<StoreGrowthLine> Objects, int HeldObjects = 0)
{
    public bool Crossed => Store is { Crossed: true } || Objects.Count > 0;

    /// <summary>The most objects the alert text lists, largest growth first.</summary>
    internal const int ListedObjects = 5;

    /// <summary>The objects the alert text lists.</summary>
    public IEnumerable<StoreGrowthLine> Listed => Objects.Take(ListedObjects);

    /// <summary>A crossed line the alert lists has a growth not shown to be a daily rate yet. The store's growth holds every object's, so
    /// the store figure is then not a daily rate either.</summary>
    public bool TakingIn => Store is { Crossed: true, TakingIn: true } || Listed.Any(o => o.TakingIn);

    /// <summary>The store line or an object would cross but for a day before with no growth value, so this reading cannot say the store
    /// is back to its usual rate (#10871).</summary>
    public bool Held => Store is { Held: true } || HeldObjects > 0;
}

/// <summary>The Store Growth settings read at each judgment: the switch and the two daily growth floors in GB (0 removes a floor).</summary>
internal sealed record StoreGrowthSettings(bool Enabled, int StoreFloorGb, int ObjectFloorGb);

/// <summary>The pure judgment behind the Store Growth alert (#9000). The rule was chosen by a replay over 17 days of a store's hourly sizes (#10789).</summary>
internal static class StoreGrowthJudge
{
    /// <summary>A line fires when the last day's growth is at least this many times its own baseline.</summary>
    internal const double BaselineMultiple = 3.0;

    /// <summary>The number of daily changes before the last 24 hours that make the baseline.</summary>
    internal const int BaselineDays = 14;

    /// <summary>Fewer daily values than this and there is no baseline, so no alert.</summary>
    internal const int MinBaselineDays = 7;

    /// <summary>A day with fewer hourly samples than this (half of 24) is a missing day: its mean would rest on too few points.</summary>
    internal const int MinDaySamples = 12;

    /// <summary>Below an older high, a line still climbs when its <see cref="StoreGrowthSeries.LastDayRise"/> is at least this share of the
    /// last day's growth. A steady climb shows half (its newest 12 hours sit half a day's growth over its oldest 12), and a step that ended
    /// before the last day began shows none (#10881).</summary>
    internal const double ClimbRiseShare = 0.25;

    private const double BytesPerGb = 1024.0 * 1024.0 * 1024.0;

    /// <summary>One day's size from the mean and the count of its hourly samples, or null when the day has fewer than
    /// <see cref="MinDaySamples"/> samples.</summary>
    internal static long? DaySize(double meanBytes, long samples) =>
        samples >= MinDaySamples ? (long)Math.Round(meanBytes, MidpointRounding.AwayFromZero) : null;

    /// <summary>The last day's rise: the mean of its samples in the 12 hours up to the newest whole-store sample less the mean of its samples
    /// in the 12 hours before, or null when either half has no sample. Means, so a sawtooth's teeth cancel as in <see cref="DaySize"/>.</summary>
    internal static long? LastDayRise(double? newestHalfMeanBytes, double? oldestHalfMeanBytes) =>
        newestHalfMeanBytes is double newest && oldestHalfMeanBytes is double oldest
            ? (long)Math.Round(newest - oldest, MidpointRounding.AwayFromZero)
            : null;

    /// <summary>The signed change over one day: the size at <paramref name="day"/> days back minus the size one day further back. Null when
    /// either day is missing.</summary>
    internal static long? DayChange(long?[] sizes, int day) =>
        day + 1 < sizes.Length && sizes[day] is long now && sizes[day + 1] is long before ? now - before : null;

    /// <summary>Growth over one day: <see cref="DayChange"/> with a shrinking day (pruning, vacuum, compression) as zero.</summary>
    internal static long? DayGrowth(long?[] sizes, int day) => DayChange(sizes, day) is long change ? Math.Max(0, change) : null;

    /// <summary>The typical day: the median of the signed daily changes before the last 24 hours, floored at zero, or null with fewer than
    /// <see cref="MinBaselineDays"/> values. Signed, so a table that shrinks about as often as it grows has a typical day near its real net
    /// rate rather than the median of a series with every shrinking day counted as 0.</summary>
    internal static long? Baseline(long?[] sizes)
    {
        var days = new List<long>();
        for (var day = 1; day <= BaselineDays; day++)
        {
            if (DayChange(sizes, day) is long change)
            {
                days.Add(change);
            }
        }

        if (days.Count < MinBaselineDays)
        {
            return null;
        }

        days.Sort();
        var mid = days.Count / 2;
        var median = days.Count % 2 == 1 ? days[mid] : (days[mid - 1] + days[mid]) / 2;
        return Math.Max(0, median);
    }

    /// <summary>The largest day size of the <see cref="BaselineDays"/> days before the last 24 hours, or null when every one is missing.</summary>
    internal static long? PriorHigh(long?[] sizes)
    {
        long? high = null;
        for (var day = 1; day <= BaselineDays && day < sizes.Length; day++)
        {
            if (sizes[day] is long size && (high is null || size > high))
            {
                high = size;
            }
        }

        return high;
    }

    /// <summary>A line crosses when the last day grew by at least <see cref="BaselineMultiple"/> times its typical day and by at least the floor,
    /// and either the last day's size is above every day of the <see cref="BaselineDays"/> before it or the day before also grew (see
    /// <see cref="GrewTheDayBefore"/>) while the last day still climbs (see <see cref="ClimbRiseShare"/>). A table that climbs and drops on a
    /// sawtooth is back at a size it has held before and does not grow two days running, so it does not fire. A table that runs away is at a
    /// new high, or, when it starts below an older high (after a purge, a truncate or a cut in retention), grows two days running and is
    /// still growing.</summary>
    internal static StoreGrowthLine? Judge(StoreGrowthSeries series, int floorGb)
    {
        if (DayGrowth(series.Sizes, 0) is not long growth)
        {
            return null;
        }

        var baseline = Baseline(series.Sizes);
        var overLine = baseline is long b
            && growth > 0
            && growth >= BaselineMultiple * b
            && (floorGb <= 0 || growth >= floorGb * BytesPerGb);
        var atNewHigh = PriorHigh(series.Sizes) is long high && series.Sizes[0] > high;
        var grewBefore = baseline is long gb && GrewTheDayBefore(series.Sizes, gb, floorGb);
        /* #10881: a one-off step that straddles a day boundary puts part of itself in the day before's mean and the rest in the last day's,
           so day means alone read it as growth two days running. Its last day is flat, while a climb's newest 12 hours sit over its oldest
           12. Null when a half of the last day has no sample: the line crosses as before, but its growth is not shown to be a daily rate. */
        bool? climbing = series.LastDayRise is long rise ? rise > 0 && rise >= ClimbRiseShare * growth : null;
        var crossed = overLine && (atNewHigh || (grewBefore && climbing != false));
        var dayBefore = DayGrowth(series.Sizes, 1);
        /* #10871: below an older high the line crosses only on the day before, so with no growth value for that day the rate is unknown,
           not usual. The evaluator keeps its state, as it does for a missing last day or baseline. A last day known to be flat would not
           cross whatever the day before did, so it is not held (#10881). */
        var held = overLine && !crossed && dayBefore is null && climbing != false;
        /* A day mean takes in a change over the 24 hours after it. The growth is a daily rate only when the day before grew too and carried
           at least half of the last day's growth (a steady climb that starts at a day's edge shows half its rate in that first day). A usual
           day before, a smaller unrelated one, or one with no growth value leaves the growth as possibly the part taken in so far (#10868,
           #10871). Below an older high it also needs a last day known to climb (#10881). */
        var settled = grewBefore && dayBefore is long before && before * 2 >= growth && (atNewHigh || climbing == true);
        var takingIn = crossed && !settled;
        return new StoreGrowthLine(series.Name, series.IsStore, growth, baseline, crossed, takingIn, held);
    }

    /// <summary>The day before the last grew by at least <see cref="BaselineMultiple"/> times the typical day and by at least half the floor.
    /// Half, because a steady climb that starts at a day's edge shows half its daily rate in that first day's mean. With the last day over the
    /// floor this is growth two days running, which a sawtooth's late compression day does not make: the day after it is lower.</summary>
    internal static bool GrewTheDayBefore(long?[] sizes, long baseline, int floorGb) =>
        DayGrowth(sizes, 1) is long before
        && before > 0
        && before >= BaselineMultiple * baseline
        && (floorGb <= 0 || before >= floorGb * BytesPerGb / 2);

    internal static StoreGrowthVerdict Judge(StoreGrowthReading reading, StoreGrowthSettings settings)
    {
        StoreGrowthLine? store = null;
        var objects = new List<StoreGrowthLine>();
        var held = 0;
        foreach (var series in reading.Series)
        {
            if (series.IsStore)
            {
                store = Judge(series, settings.StoreFloorGb);
            }
            else if (Judge(series, settings.ObjectFloorGb) is { } line)
            {
                if (line.Crossed)
                {
                    objects.Add(line);
                }
                else if (line.Held)
                {
                    held++;
                }
            }
        }

        objects.Sort((a, b) => b.GrowthBytes.CompareTo(a.GrowthBytes));
        return new StoreGrowthVerdict(store, objects, held);
    }
}

/// <summary>The one read behind the Store Growth self-alert (#9000): the hourly sizes <see cref="StoreSelfMetrics"/> records, averaged per
/// day (16 days, the 24 hours up to the newest sample and every 24 hours back from it) for the whole store and for each object that carries
/// a size.</summary>
internal static class StoreGrowthReader
{
    private const int Points = StoreGrowthJudge.BaselineDays + 2;

    /// <summary>Anchors are the newest whole-store sample and every 24 hours before it. Each anchor's day is the samples after the anchor
    /// before it and up to the anchor itself, read through <c>idx_store_metrics_time</c> and grouped per object (name and kind) into a mean and a count.
    /// The days tile the 16 days with no overlap, so every row is read once. The lump kinds ('other', 'system') are not objects. The last
    /// day (k = 0) also gives the mean of its newest 12 hours and of its oldest 12, two filtered aggregates over the same rows, for
    /// <see cref="StoreGrowthSeries.LastDayRise"/> (#10881).</summary>
    internal static readonly string Sql = $@"
WITH latest AS (
    SELECT metric_time AS t0
    FROM collect.store_metrics
    WHERE object_kind = '{StoreSelfMetrics.StoreObjectKind}' AND total_bytes IS NOT NULL
    ORDER BY metric_time DESC
    LIMIT 1
), anchors AS (
    SELECT k, t0 - k * interval '24 hours' AS t
    FROM latest, generate_series(0, {Points - 1}) AS k
)
SELECT a.k,
       m.object_kind = '{StoreSelfMetrics.StoreObjectKind}' AS is_store,
       CASE WHEN m.object_kind = '{StoreSelfMetrics.StoreObjectKind}' THEN NULL ELSE m.object_name END AS object_name,
       avg(m.total_bytes)::double precision AS mean_bytes,
       count(*) AS samples,
       m.object_kind,
       (avg(m.total_bytes) FILTER (WHERE a.k = 0 AND m.metric_time > a.t - interval '12 hours'))::double precision AS newest_half_mean,
       (avg(m.total_bytes) FILTER (WHERE a.k = 0 AND m.metric_time <= a.t - interval '12 hours'))::double precision AS oldest_half_mean
FROM anchors a
JOIN collect.store_metrics m
  ON m.metric_time > a.t - interval '24 hours' AND m.metric_time <= a.t
WHERE m.object_kind IN ('{StoreSelfMetrics.StoreObjectKind}', '{StoreSelfMetrics.HypertableObjectKind}', '{StoreSelfMetrics.DimensionObjectKind}', '{StoreSelfMetrics.ContinuousAggregateObjectKind}', 'table')
  AND m.total_bytes IS NOT NULL
GROUP BY 1, 2, 3, 6";

    /// <summary>Reads the store. Throws on a failed read, so the caller can leave every piece of alert state alone.</summary>
    internal static async Task<StoreGrowthReading> ReadAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(Sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        /* Keyed by kind as well as name, so two objects of different kinds that share a name are two series, never one blended mean. */
        var series = new Dictionary<(string Name, bool IsStore, string Kind), long?[]>();
        var rises = new Dictionary<(string Name, bool IsStore, string Kind), long?>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var k = reader.GetInt32(0);
            var isStore = reader.GetBoolean(1);
            var name = isStore ? "store" : reader.GetString(2);
            var key = (name, isStore, reader.GetString(5));
            if (!series.TryGetValue(key, out var sizes))
            {
                sizes = new long?[Points];
                series[key] = sizes;
            }

            sizes[k] = StoreGrowthJudge.DaySize(reader.GetDouble(3), reader.GetInt64(4));
            if (k == 0)
            {
                rises[key] = StoreGrowthJudge.LastDayRise(
                    reader.IsDBNull(6) ? null : reader.GetDouble(6),
                    reader.IsDBNull(7) ? null : reader.GetDouble(7));
            }
        }

        return new StoreGrowthReading(series
            .Select(e => new StoreGrowthSeries(e.Key.Name, e.Key.IsStore, e.Value, rises.GetValueOrDefault(e.Key)))
            .ToList());
    }

    /// <summary>A size in GB to one decimal. A size above zero that would round to 0 reads "under 0.1 GB", so a typical day that is not 0
    /// never prints as 0 GB.</summary>
    internal static string FormatGb(long bytes)
    {
        var gb = bytes / (1024.0 * 1024.0 * 1024.0);
        return bytes > 0 && gb < 0.05 ? "under 0.1 GB" : gb.ToString("0.#", CultureInfo.InvariantCulture) + " GB";
    }
}
