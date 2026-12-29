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

namespace PerformanceMonitor.Common;

/// <summary>
/// What a trend read may hand back: the total points it aims for when the caller leaves the width to it (<see cref="AutoPoints"/>),
/// and the most it serves when the caller names a width (<see cref="MaxPoints"/>). Points count across every series, because payload
/// size is what the budget protects.
/// </summary>
internal readonly record struct TrendBudget(int AutoPoints, int MaxPoints, bool PerSeries = false)
{
    /// <summary>An MCP answer: sized for a model's context, capped at the read's own ceiling.</summary>
    public static TrendBudget Mcp(int maxPoints) => new(TrendBuckets.McpPointBudget, maxPoints);

    /// <summary>An MCP answer for a read whose point is too wide for the shared <see cref="TrendBuckets.McpPointBudget"/>
    /// auto target to stay under <see cref="McpResponseBudget.DefaultBytes"/> (#4198): its own narrower auto
    /// target, still capped at the read's own ceiling for an explicit width.</summary>
    public static TrendBudget Mcp(int autoPoints, int maxPoints) => new(autoPoints, maxPoints);

    /// <summary>The web viewer's charts over <c>/api/read</c>: a browser draws far more points than a model should
    /// read, and a chart at the MCP budget would plot a day of file I/O as a couple of dozen hourly dots. Still a
    /// bound, so a week-long chart no longer ships every collection.</summary>
    public static readonly TrendBudget Chart = new(TrendBuckets.ChartPointBudget, TrendBuckets.ChartPointBudget);

    /// <summary>
    /// The web chart sized to its plot (#7661): about one point per 2 px of the plot, so a narrow window gets fewer points.
    /// <paramref name="points"/> is one series' share, clamped between <see cref="TrendBuckets.ChartFloorPoints"/> and the chart budget,
    /// so a bad or absent ask never draws finer than <see cref="Chart"/>. The explicit-width cap stays the chart budget. Null is
    /// <see cref="Chart"/>.
    /// </summary>
    public static TrendBudget ChartFor(int? points) =>
        points is int asked
            ? new TrendBudget(
                Math.Clamp(asked, TrendBuckets.ChartFloorPoints, TrendBuckets.ChartPointBudget), TrendBuckets.ChartPointBudget, PerSeries: true)
            : Chart;

    /// <summary>The total points the ladder aims for across <paramref name="seriesCount"/> series: the budget as it
    /// is, or for a plot-sized ask the per-series count times the series, never past the cap.</summary>
    public int AutoFor(int seriesCount) =>
        PerSeries ? Math.Min(MaxPoints, AutoPoints * Math.Max(1, seriesCount)) : AutoPoints;
}

/// <summary>
/// How the windowed trend reads size their points on both SKUs (#3897): one fixed-width bucket each, near <see cref="McpPointBudget"/>
/// points, or the caller's <c>bucket_minutes</c>.
///
/// <para>Widths come from <see cref="LadderMinutes"/> and each divides a day, so no bucket straddles UTC midnight. Both SKUs bucket from
/// <see cref="OriginSql"/>, so a width that does not divide a day still bins alike.</para>
///
/// <para><see cref="PointsFor"/> counts the edge bucket, so the width choice and the cap check match the payload.</para>
///
/// <para>A width out of range or over the cap is refused, not clamped, naming the width that fits (#3541).</para>
/// </summary>
internal static class TrendBuckets
{
    /// <summary>The widths auto-sizing chooses from, in minutes. Each divides 1,440, so buckets tile a UTC day.</summary>
    public static readonly int[] LadderMinutes = { 1, 2, 5, 10, 15, 30, 60, 120, 180, 240, 360, 720, 1440 };

    /// <summary>The widest bucket a caller may ask for: one day. The same bound <c>get_query_heatmap</c> puts on its bins.</summary>
    public const int MaxBucketMinutes = 1440;

    /// <summary>The total points an MCP answer aims for when the caller leaves the width to the read: a day is
    /// 10-minute points on a single series, a week hourly ones.</summary>
    public const int McpPointBudget = 200;

    /// <summary>The web charts' budget (<see cref="TrendBudget.Chart"/>): a day stays per-minute on one series.</summary>
    public const int ChartPointBudget = 1500;

    /// <summary>The fewest points per series a plot-sized web ask (<see cref="TrendBudget.ChartFor"/>) may be cut to,
    /// so a very narrow panel still draws a line (#7661).</summary>
    public const int ChartFloorPoints = 60;

    /* Each read's cap on an explicitly requested width, sized so the largest answer the read can give stays under
       256 KB (the bytes per point differ fourfold across the reads). The light single-series reads can serve a
       whole day at one-minute points; the wide ones cannot. Darling.Tests' TrendPayloadBudgetLiveTests measures
       every read's largest answer on a week of one-minute collections and pins it under 320 KB. */

    /// <summary><c>get_file_io_trend</c>: about 220 bytes a point.</summary>
    public const int FileIoMaxPoints = 1000;

    /// <summary><c>get_file_io_trend</c>'s own MCP auto-sizing target (#8568), narrower than the shared <see cref="McpPointBudget"/> for the
    /// same reason as <see cref="PgIoMcpAutoPoints"/>: with its envelope a point is wide enough that the shared target over several
    /// databases passes <see cref="McpResponseBudget.DefaultBytes"/>. An hour or less still auto-sizes to one-minute points for one database.</summary>
    public const int FileIoMcpAutoPoints = 120;

    /// <summary><c>get_lock_wait_trend</c>: about 120 bytes a point.</summary>
    public const int LockWaitMaxPoints = 2000;

    /// <summary><c>get_query_duration_trend</c> / <c>get_procedure_duration_trend</c>: about 170 bytes a point.</summary>
    public const int DurationMaxPoints = 1500;

    /// <summary><c>get_pg_io_trend</c>: about 400 bytes a point, the widest of the five.</summary>
    public const int PgIoMaxPoints = 650;

    /// <summary><c>get_pg_io_trend</c>'s own MCP auto-sizing target (#4198), narrower than the shared <see cref="McpPointBudget"/> because
    /// its point is the widest of the trend family (<c>Darling.Tests.PgIoTrendDefaultBudgetLiveTests</c> holds the measurement), so the
    /// shared target put a default 24-hour call over <see cref="McpResponseBudget.DefaultBytes"/>. <c>TrendPayloadBudgetLiveTests</c>
    /// covers 1h to 168h. Windows of an hour or less still auto-size to one-minute points.</summary>
    public const int PgIoMcpAutoPoints = 70;

    /// <summary><c>get_pg_database_trend</c>: about 270 bytes a point.</summary>
    public const int PgDatabaseMaxPoints = 1000;

    /// <summary><c>get_pg_database_trend</c>'s own MCP auto-sizing target (#8568), narrower than the shared <see cref="McpPointBudget"/> for
    /// the same reason as <see cref="PgIoMcpAutoPoints"/>: a day at the shared target's points passes
    /// <see cref="McpResponseBudget.DefaultBytes"/>. An hour or less still auto-sizes to one-minute points.</summary>
    public const int PgDatabaseMcpAutoPoints = 90;

    /// <summary><c>get_pg_database_trend</c> with <c>include_sessions</c> true (#12053): the eight session fields take a point
    /// to about 600 bytes (measured 548 with them null), so the cap is 540 to keep a week under the 320 KB ceiling
    /// <c>TrendPayloadBudgetLiveTests</c> holds the widest answer to. The default read keeps <see cref="PgDatabaseMaxPoints"/>.</summary>
    public const int PgDatabaseSessionsMaxPoints = 540;

    /// <summary>The MCP auto-sizing target with <c>include_sessions</c> true: a 168-hour answer at the default read's 90 was
    /// 46 KB with the session fields, so it is 50 (a day is 30-minute points, four hours 5-minute ones, an hour or less
    /// one-minute ones). The default read keeps <see cref="PgDatabaseMcpAutoPoints"/>.</summary>
    public const int PgDatabaseSessionsMcpAutoPoints = 50;

    /* The rest of the trend family (#3960), sized the same way. */

    /// <summary><c>get_wait_trend</c>: about 170 bytes a point.</summary>
    public const int WaitMaxPoints = 1500;

    /// <summary><c>get_cpu_utilization</c>: about 190 bytes a point.</summary>
    public const int CpuMaxPoints = 1300;

    /// <summary><c>get_tempdb_trend</c>: about 300 bytes a point.</summary>
    public const int TempDbMaxPoints = 800;

    /// <summary><c>get_tempdb_trend</c>'s own MCP auto-sizing target (#8568), narrower than the shared <see cref="McpPointBudget"/> for the
    /// same reason as <see cref="PgIoMcpAutoPoints"/>: a day at the shared target's points passes
    /// <see cref="McpResponseBudget.DefaultBytes"/>. An hour or less still auto-sizes to one-minute points.</summary>
    public const int TempDbMcpAutoPoints = 90;

    /// <summary><c>get_memory_trend</c>: about 200 bytes a point.</summary>
    public const int MemoryMaxPoints = 1200;

    /// <summary><c>get_memory_grants</c> with <c>chart: true</c> (#6299): about 250 bytes a point, one per resource pool per bucket.</summary>
    public const int MemoryGrantChartMaxPoints = 1000;

    /// <summary>The MCP auto-sizing target of that chart over two or more pools (#12829): total points that stay under
    /// <see cref="McpResponseBudget.DefaultBytes"/>. One pool keeps <see cref="McpPointBudget"/>.</summary>
    public const int MemoryGrantMcpMultiPoolAutoPoints = 90;

    /// <summary><c>get_perfmon_trend</c>: about 140 bytes a point.</summary>
    public const int PerfmonMaxPoints = 1800;

    /// <summary><c>get_pg_query_duration_trend</c>: about 170 bytes a point.</summary>
    public const int PgQueryDurationMaxPoints = 1500;

    /// <summary><c>get_pg_wait_trend</c> (#8319): about 170 bytes a point (a stamp, a count, a rate and its peak, a nullable
    /// backend count and a flag), so a day at one-minute points stays under 256 KB.</summary>
    public const int PgWaitTrendMaxPoints = 1500;

    /// <summary><c>get_pg_wait_trend</c>'s own MCP auto-sizing target (#8319), narrower than the shared <see cref="McpPointBudget"/> for the
    /// same reason as <see cref="PgIoMcpAutoPoints"/>: with its envelope (the two instrument notes run to about 3 KB) a window whose ladder
    /// rung lands near 200 points (33 hours at 10-minute buckets is 199) would pass <see cref="McpResponseBudget.DefaultBytes"/>.
    /// An hour or less still auto-sizes to one-minute points.</summary>
    public const int PgWaitTrendMcpAutoPoints = 120;

    /// <summary><c>get_pg_wait_load_trend</c> (#12276): about 450 bytes a point (a stamp, the interval count and up to five wait classes with
    /// a count, a rate and a peak each), so a week at 30-minute points stays under 256 KB.</summary>
    public const int PgWaitLoadMaxPoints = 500;

    /// <summary><c>get_pg_wait_load_trend</c>'s own MCP auto-sizing target, narrower than the shared <see cref="McpPointBudget"/> for the
    /// same reason as <see cref="PgIoMcpAutoPoints"/>: at about 450 bytes a point 50 keeps the answer under about 28 KB at any window (a day
    /// is 30-minute points, four hours 5-minute ones, an hour or less one-minute ones).</summary>
    public const int PgWaitLoadMcpAutoPoints = 50;

    /// <summary><c>get_pg_cpu_utilization</c> (#4193): about 500 bytes a point, the widest of the family — the
    /// CPU/ACU pair (each with its own peak), the capacity trio and the six V136 host-memory columns.</summary>
    public const int PgCpuMaxPoints = 500;

    /// <summary><c>get_pg_cpu_utilization</c>'s own MCP auto-sizing target (#8568), narrower than the shared <see cref="McpPointBudget"/> for
    /// the same reason as <see cref="PgIoMcpAutoPoints"/>: its default four hours at the shared target's two-minute points passes
    /// <see cref="McpResponseBudget.DefaultBytes"/>.</summary>
    public const int PgCpuMcpAutoPoints = 55;

    /// <summary>Lite's <c>get_query_trend</c> (#7907): about 330 bytes a point, sixteen fields of one query's summed
    /// deltas, weighted averages, DOP pair and plan facts.</summary>
    public const int QueryTrendMaxPoints = 750;

    /// <summary><c>get_query_trend</c>'s own MCP auto-sizing target (#8812), narrower than the shared <see cref="McpPointBudget"/> for the
    /// same reason as <see cref="PgIoMcpAutoPoints"/>: at about 345 bytes a point the shared target's hourly points over a week (169) answered
    /// 58 KB, over <see cref="McpResponseBudget.DefaultBytes"/> (32 KB). 70 keeps the answer under about 28 KB: a day is 30-minute points,
    /// four days 2-hour ones and a week 3-hour ones. A width the caller names is still cut to the budget by the read.</summary>
    public const int QueryTrendMcpAutoPoints = 70;

    /// <summary>
    /// The fixed origin every bucketing read aligns to, as a SQL literal both dialects accept (PostgreSQL
    /// <c>date_bin</c>, DuckDB <c>time_bucket</c>). A midnight, so every ladder width lands on round clock times.
    /// </summary>
    public const string OriginSql = "TIMESTAMP '2000-01-01 00:00:00'";

    /// <summary><see cref="OriginSql"/> as a value, parsed from that literal so the two cannot drift, for a read that
    /// buckets rows it has already fetched. Unspecified kind, as the statements' naive timestamps are.</summary>
    public static readonly DateTime Origin = DateTime.ParseExact(
        OriginSql, @"'TIMESTAMP '\'yyyy-MM-dd HH:mm:ss\'", CultureInfo.InvariantCulture, DateTimeStyles.None);

    /// <summary>
    /// The bucket <paramref name="at"/> falls in, as the SQL statements compute it: <c>time_bucket</c> / <c>date_bin</c> of a
    /// <paramref name="bucketMinutes"/>-wide grid from <see cref="Origin"/>, clamped to <paramref name="windowStart"/> so the first bucket is
    /// stamped where the window starts (#7907). Kinds are ignored in the arithmetic. The result carries <paramref name="at"/>'s kind, or
    /// <paramref name="windowStart"/>'s when the clamp applies.
    /// </summary>
    public static DateTime BucketStart(DateTime at, int bucketMinutes, DateTime windowStart)
    {
        var width = TimeSpan.FromMinutes(bucketMinutes).Ticks;
        var sinceOrigin = at.Ticks - Origin.Ticks;
        var floored = sinceOrigin >= 0 ? sinceOrigin / width : -((-sinceOrigin + width - 1) / width);
        var start = DateTime.SpecifyKind(Origin.AddTicks(floored * width), at.Kind);
        return start < windowStart ? windowStart : start;
    }

    /// <summary>The <c>bucket_minutes</c> parameter's description, shared VERBATIM by every bucketed trend on both
    /// SKUs, and short on purpose: descriptions are paid for on every turn (#3898), and the payload's
    /// <c>aggregate_note</c> carries the reading guidance where it is used.</summary>
    public const string BucketMinutesDescription = "Minutes per point (1-1440). Omit to size to the window.";

    /// <summary>
    /// The most points a window can put on the wire at <paramref name="bucketMinutes"/> across <paramref name="seriesCount"/> series: the
    /// window's length in buckets plus the one its unaligned start cuts into, per series.
    /// </summary>
    public static int PointsFor(int windowMinutes, int bucketMinutes, int seriesCount)
    {
        var buckets = (windowMinutes + bucketMinutes - 1) / bucketMinutes + 1;
        return buckets * Math.Max(1, seriesCount);
    }

    /// <summary>Whether every bucket holds one collection, the same one for all its series, so a chart can stamp a bucket at that
    /// collection's own time without splitting a stack (#13858).</summary>
    public static bool OneCollectionPerBucket(IEnumerable<(DateTime BucketStart, DateTime FirstCollectionTime, long CollectionCount)> rows)
    {
        var timeOf = new Dictionary<DateTime, DateTime>();
        foreach (var (bucketStart, firstCollectionTime, collectionCount) in rows)
        {
            if (collectionCount != 1 || (!timeOf.TryAdd(bucketStart, firstCollectionTime) && timeOf[bucketStart] != firstCollectionTime))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>The narrowest ladder width that keeps the window within <paramref name="budget"/> points; a day when
    /// even that does not (unreachable inside the seven-day window cap at any sane series count).</summary>
    public static int AutoMinutes(int windowMinutes, int seriesCount, int budget)
    {
        foreach (var width in LadderMinutes)
        {
            if (PointsFor(windowMinutes, width, seriesCount) <= budget)
            {
                return width;
            }
        }

        return MaxBucketMinutes;
    }

    /// <summary>The narrowest whole-minute width, at or above <paramref name="floor"/>, that fits under
    /// <paramref name="maxPoints"/> — what a cap refusal names as the width that would be served.</summary>
    public static int NarrowestFitting(int windowMinutes, int seriesCount, int maxPoints, int floor = 1)
    {
        for (var width = Math.Max(1, floor); width < MaxBucketMinutes; width++)
        {
            if (PointsFor(windowMinutes, width, seriesCount) <= maxPoints)
            {
                return width;
            }
        }

        return MaxBucketMinutes;
    }

    /// <summary>
    /// Resolves the bucket width for one read. Returns null when <paramref name="bucketMinutes"/> is usable, else the refusal envelope.
    /// </summary>
    /// <param name="hoursBack">The window length (already validated by <see cref="McpHelpers.ValidateWindow"/>).</param>
    /// <param name="requested">The caller's <c>bucket_minutes</c>; null to size automatically.</param>
    /// <param name="seriesCount">How many series the answer will carry.</param>
    /// <param name="budget">The auto target and the explicit cap.</param>
    /// <param name="bucketMinutes">The resolved width, meaningful only when this returns null.</param>
    /// <param name="narrowHint">What the refusal says to change when even a day-wide bucket is over the cap (#7877).</param>
    public static string? Resolve(
        int hoursBack, int? requested, int seriesCount, TrendBudget budget, out int bucketMinutes,
        string narrowHint = "Narrow hours_back or move as_of to a shorter window.")
    {
        var windowMinutes = hoursBack * 60;

        if (requested is not int width)
        {
            bucketMinutes = AutoMinutes(windowMinutes, seriesCount, budget.AutoFor(seriesCount));
            /* AutoMinutes gives up at the top rung. Inside a seven-day window cap that rung always fits the cap, but a read with no
               hours_back ceiling (get_current_waits_trend) can hold a window no width serves, and serving it would break the cap. */
            return bucketMinutes == MaxBucketMinutes && PointsFor(windowMinutes, MaxBucketMinutes, seriesCount) > budget.MaxPoints
                ? WidestOverCapRefusal(hoursBack, windowMinutes, seriesCount, budget, narrowHint)
                : null;
        }

        bucketMinutes = width;
        var rangeError = ValidateWidth(width);
        if (rangeError != null)
        {
            return rangeError;
        }

        var points = PointsFor(windowMinutes, width, seriesCount);
        if (points > budget.MaxPoints)
        {
            /* No width remedies it: say so, rather than name a width that is itself refused. */
            if (PointsFor(windowMinutes, MaxBucketMinutes, seriesCount) > budget.MaxPoints)
            {
                return WidestOverCapRefusal(hoursBack, windowMinutes, seriesCount, budget, narrowHint);
            }

            var fits = NarrowestFitting(windowMinutes, seriesCount, budget.MaxPoints, width);
            var across = seriesCount > 1 ? $" across {seriesCount} series" : string.Empty;
            return McpHelpers.Refusal(
                "bucket_minutes",
                $"bucket_minutes {width} over {CountText.Plural(hoursBack, "hour")}{across} is up to {points.ToString(CultureInfo.InvariantCulture)} points, over this read's {budget.MaxPoints.ToString(CultureInfo.InvariantCulture)}-point cap. Use bucket_minutes {fits} or wider, or narrow hours_back (as_of moves the window) for finer points.");
        }

        return null;
    }

    /// <summary>The refusal for a window that is over the cap even at the widest bucket (#7877): the remedy is a smaller
    /// window or fewer series, never a width.</summary>
    private static string WidestOverCapRefusal(int hoursBack, int windowMinutes, int seriesCount, TrendBudget budget, string narrowHint) =>
        McpHelpers.Refusal(
            "hours_back",
            $"{CountText.Plural(hoursBack, "hour")} across {seriesCount} series is up to {PointsFor(windowMinutes, MaxBucketMinutes, seriesCount).ToString(CultureInfo.InvariantCulture)} points even at the widest bucket ({MaxBucketMinutes} minutes), over this read's {budget.MaxPoints.ToString(CultureInfo.InvariantCulture)}-point cap, so no bucket_minutes can serve it. {narrowHint}");

    /// <summary>The most points an automatic width can serve when even the widest bucket may hold more than <paramref name="autoTarget"/>,
    /// else null (#7877). An upper bound worked out before the read: the payload counts the points it holds (#12988).</summary>
    public static int? PointsOverTarget(int hoursBack, int bucketMinutes, int seriesCount, int autoTarget, bool requested)
    {
        if (requested)
        {
            return null;
        }

        var points = PointsFor(hoursBack * 60, bucketMinutes, seriesCount);
        return points > autoTarget ? points : null;
    }

    /// <summary>
    /// The range half of <see cref="Resolve"/>: the refusal for a width outside one minute to one day, null for one inside it or none. A
    /// read that learns its series count from the data (<c>get_file_io_trend</c>) calls this before reading, because an unusable width is a
    /// fault in the request whatever the window holds, then <see cref="Resolve"/> once it knows how many lines it will draw, so a cap
    /// refusal names the width that fits those lines.
    /// </summary>
    public static string? ValidateWidth(int? requested) =>
        requested is int width && (width < 1 || width > MaxBucketMinutes)
            ? McpHelpers.Refusal(
                "bucket_minutes",
                $"Invalid bucket_minutes value '{width}'. Must be between 1 and {MaxBucketMinutes} (one day), or omitted to size the points to the window.")
            : null;

    /// <summary>
    /// The refusal for a width the hourly rollup cannot serve: that tier's points are whole hours, so a finer or fractional-hour width
    /// would be a different series than the one asked for. Null when <paramref name="bucketMinutes"/> is a whole number of hours or was
    /// not requested.
    /// </summary>
    public static string? RequireWholeHours(int? requested, int rawRetentionDays)
    {
        if (requested is not int width || width % 60 == 0)
        {
            return null;
        }

        return McpHelpers.Refusal(
            "bucket_minutes",
            $"bucket_minutes {width} cannot be served for this window: it reaches past the raw tier's {rawRetentionDays}-day retention, so the hourly rollup answers it, and that rollup's points are whole hours. Use a multiple of 60, or a window inside the last {rawRetentionDays} days for finer points.");
    }

    /// <summary>
    /// The width an hourly-tier read serves: the caller's own (already refused by <see cref="RequireWholeHours"/> unless a whole number of
    /// hours), or the automatic width raised to the rollup's hour, because a finer one would ask the rollup for points it does not hold.
    /// </summary>
    public static int OnHourlyTier(int? requested, int resolved) => requested ?? Math.Max(60, resolved);

    /// <summary>
    /// The sentence a trend read ends its budget cut note with (#8812): the first point the reply starts at (the oldest points are left off),
    /// then the bucket width whose points fit in <paramref name="keptPoints"/> over <paramref name="hoursBack"/> hours, at least
    /// <paramref name="floorMinutes"/> (the hourly rollup's hour), or only the earlier <c>as_of</c> when even the widest bucket holds more.
    /// <c>as_of</c> is the window's END, so setting it to <paramref name="firstKept"/> ends the next read where this one begins.
    /// </summary>
    public static string BudgetCutRemedy(int hoursBack, int keptPoints, int floorMinutes, DateTime firstKept)
    {
        var windowMinutes = hoursBack * 60;
        var width = Math.Max(floorMinutes, AutoMinutes(windowMinutes, 1, keptPoints));
        var stamp = firstKept.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
        return PointsFor(windowMinutes, width, 1) <= keptPoints
            ? $"The oldest points were left off and the first point returned is at {stamp}. Use bucket_minutes {width.ToString(CultureInfo.InvariantCulture)} to read the whole window in one reply, or set as_of to {stamp} to read the points before it."
            : $"The oldest points were left off and the first point returned is at {stamp}. Set as_of to {stamp} to read the points before it.";
    }

    /// <summary>
    /// <see cref="BudgetCutRemedy"/> for a trend with no <c>bucket_minutes</c> (#11223, get_query_store_duration_trend): the first point the
    /// reply starts at, then an earlier <c>as_of</c>. It never offers a wider bucket.
    /// </summary>
    public static string BudgetCutRemedyWithoutBucket(DateTime firstKept)
    {
        var stamp = firstKept.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
        return $"The oldest points were left off and the first point returned is at {stamp}. Set as_of to {stamp} to read the points before it.";
    }

    /// <summary>The width as a word for the payload's <c>bucket</c> key: <c>1 minute</c>, <c>10 minutes</c>,
    /// <c>1 hour</c>, <c>6 hours</c>, <c>1 day</c>. The hourly tier's existing spelling (<c>1 hour</c>) is the same
    /// word, so an hourly answer reads as it always did.</summary>
    public static string Word(int bucketMinutes) => bucketMinutes switch
    {
        1 => "1 minute",
        1440 => "1 day",
        60 => "1 hour",
        _ when bucketMinutes % 60 == 0 => $"{bucketMinutes / 60} hours",
        _ => $"{bucketMinutes} minutes",
    };

    /// <summary>The width as the adjective the prose needs (<c>a 10-minute bucket</c>, <c>a 6-hour bucket</c>).</summary>
    public static string Adjective(int bucketMinutes) => bucketMinutes switch
    {
        1440 => "1-day",
        _ when bucketMinutes % 60 == 0 => $"{bucketMinutes / 60}-hour",
        _ => $"{bucketMinutes}-minute",
    };

    /// <summary>
    /// The sentence every bucketed trend of counts and rates owes its reader about what a point is, shared by both SKUs so the words cannot
    /// drift. It leads with the grain, so a rolled-up series is not read as raw, then how figures were rolled up (counts summed, rates and
    /// ratios recomputed from the sums, never an average of averages), what survives (the extreme single collection), and how to get finer
    /// points. A read of levels says <see cref="LevelNote"/> instead.
    /// </summary>
    public static string AggregateNote(int bucketMinutes, bool requested, int budgetPoints) =>
        $"Each point summarizes the collections in one {Adjective(bucketMinutes)} bucket and is stamped at the bucket's start (a point in the window's first bucket at the window's start). "
        + "Counts are summed across the bucket, and rates and ratios are recomputed from those sums over the seconds the collections covered, never averaged from per-collection values, so a bucket the window cuts short holds smaller counts but a true rate. "
        + "peak_* and worst_* are the single most extreme collection inside the bucket, so a spike survives the rollup. "
        + Sizing(requested, budgetPoints);

    /// <summary>
    /// <see cref="AggregateNote"/>'s twin for a read of levels (memory, tempdb space, CPU percentages, a gauge counter, #3960), where
    /// summing is meaningless: each level is averaged over the bucket's samples and the highest sample kept as the peak. CPU's first point is
    /// stamped at the window's start too (#11218).
    /// </summary>
    public static string LevelNote(int bucketMinutes, bool requested, int budgetPoints) =>
        $"Each point averages the samples in one {Adjective(bucketMinutes)} bucket and is stamped at the bucket's start (a point in the window's first bucket at the window's start). "
        + "A level is averaged, never summed, and peak_* is the highest single sample inside the bucket, so a spike survives the rollup. "
        + Sizing(requested, budgetPoints);

    /// <summary>What a point of <c>get_pg_connection_trend</c> is (#13898): one capture, the one with the most connections, not a sum.</summary>
    public static string PeakCaptureNote(int bucketMinutes, bool requested, int budgetPoints) =>
        $"Each point is the capture with the most connections in one {Adjective(bucketMinutes)} bucket and is stamped at the bucket's start (a point in the window's first bucket at the window's start). "
        + "Its state counts are that capture's, never summed or averaged. new_sessions_per_minute is the rate over the intervals that end at the bucket's captures, without those that hold a gap or a restart. "
        + Sizing(requested, budgetPoints);

    /// <summary>
    /// What a point of <c>get_query_trend</c> is, on both SKUs (#7907, #8063): the collections of one bucket, counts summed, averages
    /// weighted by executions, the DOP pair and the plan facts from the plans that ran. Its own sentence, because its figures are sums and
    /// execution-weighted averages, not rates over seconds, and it has no peak fields.
    /// </summary>
    public static string QueryTrendNote(int bucketMinutes, bool requested, int budgetPoints) =>
        $"Each point holds the collections in one {Adjective(bucketMinutes)} bucket and is stamped at the bucket's start (a point in the window's first bucket at the window's start); collection_count says how many. "
        + "execution_count, cpu_ms, elapsed_ms, logical_reads, logical_writes, physical_reads, rows and spills are summed across those collections, and avg_cpu_ms and avg_elapsed_ms are those sums divided by the summed executions, so a busy collection weighs more than a quiet one. "
        + "min_dop and max_dop are the extremes across the plans that ran in the bucket, query_plan_hash is null when more than one plan ran in it, and plan_count counts its distinct plans. "
        + Sizing(requested, budgetPoints);

    /// <summary>The closing sentence the notes share: where the width came from, and how to ask for another.
    /// <paramref name="servedAtWidest"/> is the reply's point count when the window forced the widest bucket, else null (#12988).</summary>
    public static string Sizing(bool requested, int budgetPoints, int? servedAtWidest = null) =>
        servedAtWidest <= budgetPoints
            ? $"The width is the widest bucket ({MaxBucketMinutes} minutes), chosen for this window's length and number of series. Narrow hours_back for finer points."
        : servedAtWidest is int served
            ? $"The width is the widest bucket ({MaxBucketMinutes} minutes), and even that could not bring this answer near {budgetPoints.ToString("N0", CultureInfo.InvariantCulture)} points: it serves {served.ToString("N0", CultureInfo.InvariantCulture)}. Narrow hours_back for fewer points."
        : requested
            ? "The width is the bucket_minutes you passed."
            : $"The width was chosen to keep this answer near {budgetPoints.ToString("N0", CultureInfo.InvariantCulture)} points; pass bucket_minutes (1-{MaxBucketMinutes}) for another width, or narrow hours_back for finer points.";
}
