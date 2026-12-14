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
/// <see cref="LastDayRise"/> is the mean of the last day's newest <see cref="StoreGrowthJudge.RiseHours"/> hours less the mean of the same
/// hours of the day before (see <see cref="StoreGrowthJudge.LastDayRise"/>), or null when either span has fewer than
/// <see cref="StoreGrowthJudge.MinRiseSamples"/> samples. <see cref="Kind"/> is the object's kind in <c>collect.store_metrics</c>, so two
/// objects of different kinds that share a name are two lines with two marks (#10897).</summary>
internal sealed record StoreGrowthSeries(string Name, bool IsStore, long?[] Sizes, long? LastDayRise = null, string Kind = "");

/// <summary>What one read of <c>collect.store_metrics</c> found: the whole store and each object, one mean size per day.</summary>
internal sealed record StoreGrowthReading(IReadOnlyList<StoreGrowthSeries> Series);

/// <summary>One line the Store Growth alert judged: the last day's growth and the object's own typical day, both in bytes.
/// <see cref="BaselineBytes"/> is null when fewer than <see cref="StoreGrowthJudge.MinBaselineDays"/> daily values exist. <see cref="TakingIn"/>
/// is true when the line crossed and its growth is not shown to be a daily rate yet: unless the day before grew too (see
/// <see cref="StoreGrowthJudge.GrewTheDayBefore"/>) and by at least half the last day's growth, and, below an older high, the last day is
/// known to climb (#10881). A usual day before, a smaller unrelated one, or one with no growth value leaves it taking in (#10868,
/// #10871). A day mean takes a change in over the 24 hours after it, so the last day's mean then may hold only part of the change.
/// <see cref="Held"/> is true when the line did not cross but would have on every test except the day before, and that day has no growth
/// value, or, below an older high, it grew two days running and its last day's rise is unknown: the rate is unknown, not usual (#10871,
/// #10897). <see cref="Stepped"/> is true when, below an older high, the line grew two days running
/// over its line but its last day is known not to climb and no open alert holds it: a change that has ended, still being taken into the day
/// mean, so its growth is not a daily rate either (#10881). An open line in that state stays crossed, as taking in (#10897). Nothing in
/// the product reads <see cref="Stepped"/>: it is kept for the judge tests (#10915).
/// <see cref="Kept"/> is true when the line crossed only as an open line: below an older high, with its last day not known to climb, so
/// it is not shown to be still climbing (#10897). <see cref="Kind"/> is its series' kind.
/// <see cref="NotSteady"/> is true unless the last day is a known steady climb, at a new high or below one, whether or not its growth
/// passes its line or the floor (see <see cref="StoreGrowthJudge.Judge(StoreGrowthSeries, int, bool)"/>): a finished step, a step still
/// being taken in, an unknown rise and a store held level all have a growth that is not shown to be a daily rate (#10900, #10915). Every
/// stepped and every held line is one.</summary>
internal sealed record StoreGrowthLine(string Name, bool IsStore, long GrowthBytes, long? BaselineBytes, bool Crossed, bool TakingIn = false, bool Held = false, bool Stepped = false, bool Kept = false, string Kind = "", bool NotSteady = false);

/// <summary>The verdict of one judgment: the whole store's line, and the objects that crossed their own line, largest growth first.
/// <see cref="HeldObjects"/> counts the objects whose line is <see cref="StoreGrowthLine.Held"/>. <see cref="Ended"/> holds the
/// <see cref="StoreGrowthJudge.LineKey"/> of each open line this reading judged against its typical day that neither crossed nor was held:
/// its growth two days running over its line has ended, so it is no longer open (#10897).</summary>
internal sealed record StoreGrowthVerdict(StoreGrowthLine? Store, IReadOnlyList<StoreGrowthLine> Objects, int HeldObjects = 0, IReadOnlyList<string>? Ended = null)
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
    /// last day's growth. A steady climb shows all of it (its newest hours sit a whole day's growth over the same hours a day before), and a
    /// step that ended <see cref="RiseHours"/> hours or more before the last day began shows none. The bar is under the whole day so that a
    /// climb's sample noise does not drop it out of crossing (#10881).</summary>
    internal const double ClimbRiseShare = 0.72;

    /// <summary>The hours at the end of the last day, and the same hours at the end of the day before, whose means give
    /// <see cref="StoreGrowthSeries.LastDayRise"/>. The same hours of the day, a day apart, so a table that climbs and drops once a day as
    /// compression runs is at the same point of that tooth in both, and a runaway that grows in one burst a day shows a day's growth at
    /// every hour (#10881).</summary>
    internal const int RiseHours = 4;

    /// <summary>Fewer samples than this (half of <see cref="RiseHours"/>) in either span and the rise is unknown, not a mean of one point.</summary>
    internal const int MinRiseSamples = RiseHours / 2;

    private const double BytesPerGb = 1024.0 * 1024.0 * 1024.0;

    /// <summary>One day's size from the mean and the count of its hourly samples, or null when the day has fewer than
    /// <see cref="MinDaySamples"/> samples.</summary>
    internal static long? DaySize(double meanBytes, long samples) =>
        samples >= MinDaySamples ? (long)Math.Round(meanBytes, MidpointRounding.AwayFromZero) : null;

    /// <summary>The last day's rise: the mean of its samples in the <see cref="RiseHours"/> hours up to the newest whole-store sample less the
    /// mean of the day before's samples in the same hours 24 hours earlier, or null when either span has fewer than
    /// <see cref="MinRiseSamples"/> samples.</summary>
    internal static long? LastDayRise(double? lastDayEndMeanBytes, long lastDayEndSamples, double? dayBeforeEndMeanBytes, long dayBeforeEndSamples) =>
        lastDayEndMeanBytes is double last && lastDayEndSamples >= MinRiseSamples
        && dayBeforeEndMeanBytes is double before && dayBeforeEndSamples >= MinRiseSamples
            ? (long)Math.Round(last - before, MidpointRounding.AwayFromZero)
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

    /// <summary>The key of one line's mark in the evaluator: the store line, or one object by kind and name, so two objects of different
    /// kinds that share a name never share a mark (#10897). A kind holds no colon, so the key reads back one way.</summary>
    internal static string LineKey(bool isStore, string name, string kind = "") => isStore ? "store" : "object:" + kind + ":" + name;

    /// <summary>A line crosses when the last day grew by at least <see cref="BaselineMultiple"/> times its typical day and by at least the floor,
    /// and either the last day's size is above every day of the <see cref="BaselineDays"/> before it or the day before also grew (see
    /// <see cref="GrewTheDayBefore"/>) while the last day still climbs (see <see cref="ClimbRiseShare"/>). A table that climbs and drops on a
    /// sawtooth is back at a size it has held before and does not grow two days running, so it does not fire. A table that runs away is at a
    /// new high, or, when it starts below an older high (after a purge, a truncate or a cut in retention), grows two days running and is
    /// still growing. The climb check starts a below-high alert and does not end one (#10897): an <paramref name="open"/> line (one that
    /// crossed on the alert still standing, and no reading since judged it neither crossed nor held) stays crossed while it grows two days
    /// running over its line, as every line did before #10881, so it never crosses where that rule would not. Its growth then is not shown
    /// to be a daily rate, so it is taking in. An unknown rise below an older high keeps the line's state: crossed when open, held otherwise.</summary>
    internal static StoreGrowthLine? Judge(StoreGrowthSeries series, int floorGb, bool open = false)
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
           so day means alone read it as growth two days running. Its newest hours sit where they sat a day before, while a climb's sit a
           day's growth higher. Null when either span has too few samples: the line is held (#10897). Limit: a large step that lands in
           the first hours of a day (under RiseHours before the last day began) can still cross, as taking in, with no days-until-full
           figure. It is then open, so it stays crossed until its growth stops being two days running over its line, which can be most of
           a day. */
        bool? climbing = series.LastDayRise is long rise ? rise > 0 && rise >= ClimbRiseShare * growth : null;
        /* #10897: the climb check reads a 4-hour rise against a day-mean growth that still carries yesterday's rate, and one sample that
           jitters across a span edge moves the rise. On an open line it would end the alert while the line still grows two days running,
           and page again when the check passes. An open line keeps the rule it crossed under without the climb check: overLine and
           grewBefore, never more than the rule before #10881. A rise that is unknown (a span with too few samples) neither starts nor
           ends one: a line with no open alert is held, not crossed, so a finished step with a sweep gap at a span does not page. */
        var crossed = overLine && (atNewHigh || (grewBefore && (climbing == true || open)));
        var stepped = overLine && !atNewHigh && grewBefore && climbing == false && !open;
        var dayBefore = DayGrowth(series.Sizes, 1);
        /* #10900, #10915: whether the growth is a daily rate for the days until full does not depend on the floor or on a new high. A
           finished step's remainder falls under the floor while the last day's growth is still mostly the step, at a new high as below
           one. A known steady climb needs three readings of the rate to agree. The climb check: the newest hours sit at least
           ClimbRiseShare of the growth over the same hours a day before (an unknown rise is not known). No more than the growth over
           ClimbRiseShare: a step inside the newest RiseHours hours counts at a quarter per hour there and at a twenty-fourth per hour in
           the day mean, so its rise is up to six times its share of the growth, while a climb's rise is one day's growth. The day
           before grew by at least half the growth, as a settled rate needs: a step that began in the last day has a usual day before. */
        var steadyClimb = climbing == true
            && series.LastDayRise is long climbRise
            && climbRise * ClimbRiseShare <= growth
            && dayBefore is long priorGrowth
            && priorGrowth * 2 >= growth;
        /* #10871: below an older high the line crosses only on the day before, so with no growth value for that day the rate is unknown,
           not usual. The evaluator keeps its state, as it does for a missing last day or baseline. A last day known to be flat would not
           cross whatever the day before did, so it is not held (#10881), unless the line is open, which the climb check does not end (#10897).
           A line that grew two days running with an unknown rise is held too (#10897). */
        var held = overLine && !crossed && ((dayBefore is null && (climbing != false || open)) || (grewBefore && climbing is null));
        /* A day mean takes in a change over the 24 hours after it. The growth is a daily rate only when the day before grew too and carried
           at least half of the last day's growth (a steady climb that starts at a day's edge shows half its rate in that first day). A usual
           day before, a smaller unrelated one, or one with no growth value leaves the growth as possibly the part taken in so far (#10868,
           #10871). Below an older high it also needs a last day known to climb (#10881). */
        var settled = grewBefore && dayBefore is long before && before * 2 >= growth && (atNewHigh || climbing == true);
        var takingIn = crossed && !settled;
        var kept = crossed && !atNewHigh && climbing != true;
        return new StoreGrowthLine(series.Name, series.IsStore, growth, baseline, crossed, takingIn, held, stepped, kept, series.Kind, !steadyClimb);
    }

    /// <summary>The day before the last grew by at least <see cref="BaselineMultiple"/> times the typical day and by at least half the floor.
    /// Half, because a steady climb that starts at a day's edge shows half its daily rate in that first day's mean. With the last day over the
    /// floor this is growth two days running, which a sawtooth's late compression day does not make: the day after it is lower.</summary>
    internal static bool GrewTheDayBefore(long?[] sizes, long baseline, int floorGb) =>
        DayGrowth(sizes, 1) is long before
        && before > 0
        && before >= BaselineMultiple * baseline
        && (floorGb <= 0 || before >= floorGb * BytesPerGb / 2);

    /// <summary>Judges every series of one reading. <paramref name="openKeys"/> holds the <see cref="LineKey"/> of each line that crossed on
    /// the alert still standing (#10897). An open line judged against its typical day that neither crosses nor is held goes in
    /// <see cref="StoreGrowthVerdict.Ended"/>. One with no growth value or no typical day this reading has no verdict, so it keeps its state.</summary>
    internal static StoreGrowthVerdict Judge(StoreGrowthReading reading, StoreGrowthSettings settings, IReadOnlySet<string>? openKeys = null)
    {
        StoreGrowthLine? store = null;
        var objects = new List<StoreGrowthLine>();
        var held = 0;
        var ended = new List<string>();
        foreach (var series in reading.Series)
        {
            var key = LineKey(series.IsStore, series.Name, series.Kind);
            var open = openKeys?.Contains(key) == true;
            var line = Judge(series, series.IsStore ? settings.StoreFloorGb : settings.ObjectFloorGb, open);
            if (open && line is { Crossed: false, Held: false, BaselineBytes: not null })
            {
                ended.Add(key);
            }

            if (series.IsStore)
            {
                store = line;
            }
            else if (line is { Crossed: true })
            {
                objects.Add(line);
            }
            else if (line is { Held: true })
            {
                held++;
            }
        }

        objects.Sort((a, b) => b.GrowthBytes.CompareTo(a.GrowthBytes));
        return new StoreGrowthVerdict(store, objects, held, ended);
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
    /// day (k = 0) and the day before (k = 1) also give the mean and the count of their newest <see cref="StoreGrowthJudge.RiseHours"/> hours,
    /// two filtered aggregates over the same rows, for <see cref="StoreGrowthSeries.LastDayRise"/> (#10881).</summary>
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
       (avg(m.total_bytes) FILTER (WHERE a.k <= 1 AND m.metric_time > a.t - interval '{StoreGrowthJudge.RiseHours} hours'))::double precision AS end_mean,
       count(*) FILTER (WHERE a.k <= 1 AND m.metric_time > a.t - interval '{StoreGrowthJudge.RiseHours} hours') AS end_samples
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
        var ends = new Dictionary<(string Name, bool IsStore, string Kind, int K), (double? Mean, long Samples)>();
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
            if (k <= 1)
            {
                ends[(key.Item1, key.Item2, key.Item3, k)] = (reader.IsDBNull(6) ? (double?)null : reader.GetDouble(6), reader.GetInt64(7));
            }
        }

        StoreGrowthSeries ToSeries(KeyValuePair<(string Name, bool IsStore, string Kind), long?[]> e)
        {
            var last = ends.GetValueOrDefault((e.Key.Name, e.Key.IsStore, e.Key.Kind, 0));
            var before = ends.GetValueOrDefault((e.Key.Name, e.Key.IsStore, e.Key.Kind, 1));
            return new StoreGrowthSeries(e.Key.Name, e.Key.IsStore, e.Value, StoreGrowthJudge.LastDayRise(last.Mean, last.Samples, before.Mean, before.Samples), e.Key.Kind);
        }

        return new StoreGrowthReading(series.Select(ToSeries).ToList());
    }

    /// <summary>A size in GB to one decimal. A size above zero that would round to 0 reads "under 0.1 GB", so a typical day that is not 0
    /// never prints as 0 GB.</summary>
    internal static string FormatGb(long bytes)
    {
        var gb = bytes / (1024.0 * 1024.0 * 1024.0);
        return bytes > 0 && gb < 0.05 ? "under 0.1 GB" : gb.ToString("0.#", CultureInfo.InvariantCulture) + " GB";
    }
}
