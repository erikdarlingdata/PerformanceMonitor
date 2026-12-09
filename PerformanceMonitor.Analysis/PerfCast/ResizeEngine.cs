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

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>One lookback hour the resize engine reads (#10534): its UTC hour, its sampled CPU minutes and the mean and 95th percentile
/// of SQL Server CPU percent of that hour's box (a <see cref="CpuHourSample"/>), and the query CPU seconds and executions collected in
/// the hour over <paramref name="QueryCollectedMinutes"/>, the minutes of the hour the query stats intervals cover. A query figure is
/// null when it was not collected for the hour, and 0 is a measured zero. A negative or non-finite query figure, or a null or
/// non-positive <paramref name="QueryCollectedMinutes"/>, is read as not collected. Collected minutes over 60 are read as 60.
/// <paramref name="QueryFromUtc"/> is the earliest time the hour's query stats cover: a delta collected in the hour covers the time since
/// the collection before it, so it can start before the hour. Null reads as the hour's own start.</summary>
public sealed record ResizeLookbackHour(
    DateTime HourUtc,
    int SampledMinutes,
    double MeanPercent,
    double P95Percent,
    double? QueryCpuSeconds = null,
    double? Executions = null,
    double? QueryCollectedMinutes = null,
    DateTime? QueryFromUtc = null);

/// <summary>What the resize engine is asked for (#10534). <paramref name="Hours"/> are the lookback's UTC hours and
/// <paramref name="CpuCounts"/> the CPU count readings with their times, oldest first, that the projection read
/// (<see cref="CpuProjectionRequest.CpuCounts"/>). <paramref name="TodayCpuCount"/> is the projection's count at the as-of time
/// (<see cref="CpuProjection.TodayCpuCount"/>). <paramref name="QueriesMultiplier"/> is the multiplier the gap is asked at: the one the
/// projection applied when the load check passed, else the one asked for, since the projection is then at 1x.
/// <paramref name="ProjectedPeakPercent"/> is the projection's highest hourly 95th percentile over the lookahead at the multiplier it
/// applied, unrounded (<see cref="CpuProjection.UnroundedPeakPercent"/>), in percent of today's CPUs, or null with no projection.
/// <paramref name="TodayPeakPercent"/> is the same peak at today's queries (<see cref="CpuProjection.UnroundedTodayPeakPercent"/>), or
/// null: it sizes <see cref="ResizeResult.TodayGap"/> when the gap at a multiplier other than 1 cannot be sized. Both are judged against
/// <paramref name="LimitPercent"/>. <paramref name="LoadCheckPassed"/> and <paramref name="P95FitHolds"/> are v1's per-server load check
/// (<see cref="QueriesMultiplierCheck.Passed"/>) and its 95th percentile fit (<see cref="QueriesMultiplierCheck.P95FitHolds"/>).
/// <paramref name="ProjectionLowConfidence"/> is the projection's low-confidence flag (<see cref="PerfCastSummary.LowConfidence"/>).
/// <paramref name="LoadLabel"/> names the load the projection's fit is against (<see cref="CpuProjectionRequest.LoadLabel"/>), batch
/// requests when null. <paramref name="P95FitFailure"/> is the part of the 95th percentile fit's check that failed
/// (<see cref="QueriesMultiplierCheck.P95FitFailure"/>), which the not-sized sentence names, and None gives the busiest hours' words.</summary>
public sealed record ResizeRequest(
    IReadOnlyList<ResizeLookbackHour> Hours,
    IReadOnlyList<CpuCountSample> CpuCounts,
    int? TodayCpuCount,
    double? ProjectedPeakPercent,
    double QueriesMultiplier,
    double LimitPercent,
    bool LoadCheckPassed,
    bool P95FitHolds,
    bool ProjectionLowConfidence,
    int LookaheadDays = CpuHeadroomEngine.MaxLookaheadDays,
    double? TodayPeakPercent = null,
    CpuLoadLabel? LoadLabel = null,
    P95FitFailure P95FitFailure = P95FitFailure.None);

/// <summary>
/// One side of a CPU count change (#10534), from its own counted hours only. <paramref name="FirstHourUtc"/> and
/// <paramref name="LastHourUtc"/> are the starts of its first and last counted hours, so the window runs through the end of the last.
/// <paramref name="P95Percent"/> is the continuous 95th percentile of the side's hourly 95th percentiles and <paramref name="MeanPercent"/>
/// the mean over its sampled minutes, both in percent of the side's own box, over all <paramref name="Hours"/>.
/// <paramref name="QueryHours"/> count the hours that collected both query CPU and executions, and <paramref name="QueryMinutes"/> their
/// collected minutes. <paramref name="QueryCpuSecondsPerHour"/>, <paramref name="ExecutionsPerHour"/> and
/// <paramref name="CpuMsPerExecution"/> are over those hours only, per 60 collected minutes, so the three describe the same time. Each is
/// null with no such hour, never 0, and CPU per execution is null with no execution. An hour that collected only one of the two is not in
/// them: <paramref name="QueryCpuOnlyHours"/> and <paramref name="QueryCpuOnlySecondsPerHour"/> (query CPU with no executions), and
/// <paramref name="ExecutionsOnlyHours"/> and <paramref name="ExecutionsOnlyPerHour"/> (executions with no query CPU), are given apart.
/// </summary>
public sealed record ResizeSide(
    int CpuCount,
    DateTime FirstHourUtc,
    DateTime LastHourUtc,
    int Hours,
    double P95Percent,
    double MeanPercent,
    int QueryHours,
    double QueryMinutes,
    double? QueryCpuSecondsPerHour,
    double? ExecutionsPerHour,
    double? CpuMsPerExecution,
    int QueryCpuOnlyHours,
    double? QueryCpuOnlySecondsPerHour,
    int ExecutionsOnlyHours,
    double? ExecutionsOnlyPerHour);

/// <summary>The newest CPU count change in the lookback, measured (#10534). <paramref name="ChangedAtUtc"/> is the first counted hour on
/// the new count. An hour that holds a change is never counted, so the change itself happened at or before it.
/// <paramref name="OlderChanges"/> are the earlier changes, oldest first, which are not compared.</summary>
public sealed record ResizeComparison(
    DateTime ChangedAtUtc,
    ResizeSide Before,
    ResizeSide After,
    IReadOnlyList<CpuCountChange> OlderChanges);

/// <summary>The capacity gap in cores at the projected load (#10534), a best case. <paramref name="CoresNeeded"/> is the larger of today's
/// count and the fewest whole cores at which <paramref name="ProjectedPeakPercent"/>, the highest projected hourly 95th percentile of SQL
/// Server CPU at <paramref name="QueriesMultiplier"/> in percent of today's CPUs (shown to 2 places), stays at or under the limit at
/// today's CPU per batch, since the engine never sizes a shrink. <paramref name="GapCores"/> is that less today's count, never below 0.</summary>
public sealed record CoresGap(
    int TodayCpuCount,
    double QueriesMultiplier,
    double ProjectedPeakPercent,
    int CoresNeeded,
    int GapCores);

/// <summary>The lookback hours the resize engine left out (#10534), each hour once, by reason. <paramref name="CpuNotCounted"/>: no row
/// of the hour had at least <see cref="CpuHeadroomEngine.MinimumSampledMinutes"/> sampled minutes and a finite mean and 95th percentile.
/// <paramref name="NoCpuCount"/>: no CPU count reading places the hour. <paramref name="CpuCountChange"/>: the readings around or inside
/// the hour differ, so the hour holds a change and ran on no one count. <paramref name="QueryCrossesChange"/>: the hour ran on one count,
/// but its query figures, which a side reads (collected minutes above 0 and query CPU or executions collected), reach back
/// (<see cref="ResizeLookbackHour.QueryFromUtc"/>) across a reading of another count, so they hold the other count's work.</summary>
public sealed record ResizeHoursLeftOut(int CpuNotCounted, int NoCpuCount, int CpuCountChange, int QueryCrossesChange = 0)
{
    /// <summary>Every hour left out.</summary>
    public int Total => CpuNotCounted + NoCpuCount + CpuCountChange + QueryCrossesChange;
}

/// <summary>The resize answer (#10534). <paramref name="State"/> is one of the <c>State*</c> constants on <see cref="ResizeEngine"/>.
/// <paramref name="Resize"/> is set on <see cref="ResizeEngine.StateResizeMeasured"/> only, <paramref name="Gap"/> on
/// <see cref="ResizeEngine.StateCoresGap"/> and <see cref="ResizeEngine.StateNoGap"/> only. <paramref name="CountedHours"/> are the
/// lookback hours placed on one CPU count, and with none the history could not be read for a change. <paramref name="TodayGap"/> is set
/// on <see cref="ResizeEngine.StateCannotBeSized"/> only, when the gap at a multiplier other than 1 cannot be sized (a failed load check,
/// or a weak 95th percentile fit at a multiplier other than 1) and today's queries' peak and CPU count size one: it is the gap at 1x
/// (<see cref="CoresGap.QueriesMultiplier"/> 1), never the asked multiplier's. <paramref name="LowConfidence"/> is true when a gap or a
/// today's gap was sized on a low-confidence projection.</summary>
public sealed record ResizeResult(
    string State,
    string Sentence,
    ResizeComparison? Resize,
    CoresGap? Gap,
    int CountedHours,
    ResizeHoursLeftOut HoursLeftOut,
    bool LowConfidence,
    CoresGap? TodayGap = null);

/// <summary>
/// PerfCast v2 resize (#10534): what a past CPU count change bought, and with none in the lookback, the capacity gap in cores at the
/// projected load. Capacity only, never cost. Pure: the caller reads the store and runs the projection. Every CPU figure is SQL Server
/// CPU, never the whole host's.
/// <para>Lookback hours are taken the way <see cref="CpuHeadroomEngine"/> takes them: a row counts with at least
/// <see cref="CpuHeadroomEngine.MinimumSampledMinutes"/> sampled minutes and a finite mean and 95th percentile, a time not on the hour
/// falls in the UTC hour that holds it, and of two counting rows for one hour the first is kept. Each counted hour is then placed on a
/// CPU count from the readings: the newest at or before the hour's start, every one inside it and the first at or after its end. When
/// they all agree the hour ran on that count. When they differ the hour holds a change and is left out, so a change and its way back
/// inside one hour, or a switch part way through an hour, never put a mixed hour on either side. With no reading at all the hour is
/// left out. An hour whose query figures a side reads (collected minutes above 0 and query CPU or executions collected) and that reach
/// back past its start is placed the same way over the whole time they cover, and left out when the readings there differ. An hour
/// whose query figures are not read adds only its CPU, so its own hour places it.</para>
/// <para>A newest CPU count reading that differs from the last counted hour's count means the newest change has no counted hour after
/// it: the change from that count to the newest reading's is named, timed at the first reading of the newest count's last run, the
/// newest change is said to be not measured, and the gap is sized, so no older change and no count passed through on the way is shown
/// as the newest.</para>
/// </summary>
public static class ResizeEngine
{
    /// <summary>The counted lookback hours ran on two or more CPU counts, and the newest change is measured.</summary>
    public const string StateResizeMeasured = "resize_measured";

    /// <summary>The newest CPU count change in the lookback is not measured, or there is none, and the projected SQL Server CPU peak needs more cores than today's.</summary>
    public const string StateCoresGap = "cores_gap";

    /// <summary>The newest CPU count change in the lookback is not measured, or there is none, and the projected SQL Server CPU peak stays at or under the limit on today's cores.</summary>
    public const string StateNoGap = "no_gap";

    /// <summary>The newest CPU count change in the lookback is not measured, or there is none, and the gap cannot be sized: the load check failed at a multiplier other
    /// than 1, the 95th percentile fit fails its own check (its slope, its busiest hours or both) at a multiplier other than 1, no CPU count was collected, or the cores needed
    /// are past any whole count. In the first two the gap at today's queries is given beside it when it can be sized
    /// (<see cref="ResizeResult.TodayGap"/>).</summary>
    public const string StateCannotBeSized = "cannot_be_sized";

    /// <summary>The newest CPU count change in the lookback is not measured, or there is none, and no usable projected peak, limit or queries multiplier.</summary>
    public const string StateProjectionUnavailable = "projection_unavailable";

    private const int MinutesPerHour = 60;

    /// <summary>The resize answer for one server.</summary>
    public static ResizeResult Compute(ResizeRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.Hours);
        ArgumentNullException.ThrowIfNull(request.CpuCounts);

        // Each hour once: the first counting row of an hour is kept, and an hour with no counting row is left out once.
        var byHour = request.Hours
            .GroupBy(h => CpuHeadroomEngine.HourOf(h.HourUtc))
            .OrderBy(g => g.Key)
            .ToList();
        var readings = request.CpuCounts
            .Where(c => c.CpuCount > 0)
            .Select(c => (TimeUtc: ToUtc(c.SampleTimeUtc), c.CpuCount))
            .OrderBy(c => c.TimeUtc)
            .ToList();
        int cpuNotCounted = 0, noCount = 0, change = 0, queryCrosses = 0;
        var counted = new List<(ResizeLookbackHour Hour, int CpuCount)>();
        foreach (var g in byHour)
        {
            var row = g.FirstOrDefault(Countable);
            if (row is null)
            {
                cpuNotCounted++;
                continue;
            }

            DateTime end = g.Key.AddHours(1);
            switch (CountFor(readings, g.Key, end))
            {
                case null:
                    noCount++;
                    break;
                // A delta collected in the hour covers the time since the collection before it, so the hour's query stats can hold
                // work from before its start: an hour whose query figures a side reads (QueryRead) counts only when that whole time ran
                // on the same count. An hour whose query figures are not read adds only its CPU to a side, so its own count places it
                // (#10836).
                case int c when c > 0 && QueryRead(row) && row.QueryFromUtc is DateTime from && ToUtc(from) < g.Key && CountFor(readings, ToUtc(from), end) != c:
                    queryCrosses++;
                    break;
                case int c when c > 0:
                    counted.Add((row with { HourUtc = g.Key }, c));
                    break;
                default:
                    change++;
                    break;
            }
        }

        var leftOut = new ResizeHoursLeftOut(cpuNotCounted, noCount, change, queryCrosses);

        // Runs of one CPU count, oldest first. A change starts a new run.
        var runs = new List<List<(ResizeLookbackHour Hour, int CpuCount)>>();
        foreach (var hour in counted)
        {
            if (runs.Count == 0 || runs[^1][0].CpuCount != hour.CpuCount)
            {
                runs.Add(new());
            }

            runs[^1].Add(hour);
        }

        // A newest reading on another count than the last counted hour's means the newest change has no counted hour after it, so it is
        // not measured and the older pair is not shown as the newest. The change named is from the last counted hour's count to the
        // newest reading's, timed at the first reading of the newest count's last run, so a count passed through on the way is never
        // named as the newest (#10836). A newest reading back on the last counted hour's count leaves the measured comparison standing.
        (DateTime TimeUtc, int CpuCount)? late = null;
        if (counted.Count > 0 && readings[^1].CpuCount != counted[^1].CpuCount)
        {
            DateTime lastEnd = counted[^1].Hour.HourUtc.AddHours(1);
            int first = readings.Count - 1;
            while (first > 0 && readings[first - 1].CpuCount == readings[^1].CpuCount && readings[first - 1].TimeUtc >= lastEnd)
            {
                first--;
            }

            late = readings[first];
        }

        if (late is null && runs.Count >= 2)
        {
            return Measured(runs, counted.Count, leftOut);
        }

        return Gap(request, counted.Count, leftOut, late is { } l ? (l.TimeUtc, counted[^1].CpuCount, l.CpuCount) : null);
    }

    /// <summary>A row counts with enough sampled minutes and a finite mean and 95th percentile.</summary>
    private static bool Countable(ResizeLookbackHour h) =>
        h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes
        && double.IsFinite(h.MeanPercent) && double.IsFinite(h.P95Percent);

    /// <summary>The CPU count the time from <paramref name="hour"/> to <paramref name="end"/> ran on: null with no reading, -1 when the
    /// readings around or inside it differ (it holds a change), else the count. The readings taken are the newest at or before its start,
    /// every one inside it and the first at or after its end.</summary>
    private static int? CountFor(List<(DateTime TimeUtc, int CpuCount)> readings, DateTime hour, DateTime end)
    {
        if (readings.Count == 0)
        {
            return null;
        }

        int? seen = null;
        bool differs = false;
        void Take(int c)
        {
            if (seen is int s && s != c)
            {
                differs = true;
            }

            seen ??= c;
        }

        int lastAtOrBefore = -1;
        for (int i = 0; i < readings.Count; i++)
        {
            var (t, c) = readings[i];
            if (t <= hour)
            {
                lastAtOrBefore = i;
            }
            else if (t < end)
            {
                Take(c);
            }
            else
            {
                Take(c);
                break;
            }
        }

        if (lastAtOrBefore >= 0)
        {
            Take(readings[lastAtOrBefore].CpuCount);
        }

        return differs ? -1 : seen;
    }

    private static DateTime ToUtc(DateTime time) => time.Kind == DateTimeKind.Local ? time.ToUniversalTime() : time;

    /// <summary>The minutes of the hour its query stats cover, capped at 60, or 0 when they are not collected.</summary>
    private static double Covered(ResizeLookbackHour h) =>
        h.QueryCollectedMinutes is double m && double.IsFinite(m) && m > 0 ? Math.Min(m, MinutesPerHour) : 0;

    /// <summary>A query figure is collected when finite and not negative.</summary>
    private static bool Valid(double? v) => v is double d && double.IsFinite(d) && d >= 0;

    /// <summary>True when a side reads the hour's query figures: collected minutes above 0 and query CPU or executions collected. Only
    /// then does their reach back before the hour matter (#10836).</summary>
    private static bool QueryRead(ResizeLookbackHour h) => Covered(h) > 0 && (Valid(h.QueryCpuSeconds) || Valid(h.Executions));

    private static ResizeResult Measured(List<List<(ResizeLookbackHour Hour, int CpuCount)>> runs, int countedHours, ResizeHoursLeftOut leftOut)
    {
        // Only the newest change is compared: the run before it and the run after it, each from its own hours.
        var beforeRun = runs[^2];
        var afterRun = runs[^1];
        var before = Side(beforeRun);
        var after = Side(afterRun);
        var older = new List<CpuCountChange>();
        for (int i = 1; i < runs.Count - 1; i++)
        {
            older.Add(new CpuCountChange(runs[i][0].Hour.HourUtc, runs[i - 1][0].CpuCount, runs[i][0].CpuCount));
        }

        DateTime changedAt = afterRun[0].Hour.HourUtc;
        string sentence = string.Create(CultureInfo.InvariantCulture,
            $"CPU count went from {before.CpuCount} to {after.CpuCount}, first counted on {after.CpuCount} CPUs at {changedAt:MM-dd HH:mm} UTC. {SideSentence(before)} {SideSentence(after)} The two windows' workloads can differ, so each side's figures are shown at its own load.");
        if (older.Count > 0)
        {
            string counts = string.Join(", ", older.Select(c => string.Create(CultureInfo.InvariantCulture, $"{c.From} to {c.To} by {c.ChangedAtUtc:MM-dd HH:mm} UTC")));
            sentence += string.Create(CultureInfo.InvariantCulture,
                $" {older.Count} older CPU count change{(older.Count == 1 ? "" : "s")} ({counts}) {(older.Count == 1 ? "is" : "are")} not compared: only the newest is.");
        }

        sentence += ChangeHoursLeftOut(leftOut) + QueryHoursLeftOut(leftOut);
        return new ResizeResult(StateResizeMeasured, sentence, new ResizeComparison(changedAt, before, after, older), null, countedHours, leftOut, false);
    }

    private static string ChangeHoursLeftOut(ResizeHoursLeftOut leftOut) => leftOut.CpuCountChange == 0
        ? ""
        : string.Create(CultureInfo.InvariantCulture,
            $" {leftOut.CpuCountChange} hour{(leftOut.CpuCountChange == 1 ? " holds" : "s hold")} a CPU count change and {(leftOut.CpuCountChange == 1 ? "is" : "are")} left out, so no hour is read on a mix of two counts.");

    private static string QueryHoursLeftOut(ResizeHoursLeftOut leftOut) => leftOut.QueryCrossesChange == 0
        ? ""
        : string.Create(CultureInfo.InvariantCulture,
            $" {leftOut.QueryCrossesChange} hour{(leftOut.QueryCrossesChange == 1 ? " has" : "s have")} query stats that reach back across a CPU count change and {(leftOut.QueryCrossesChange == 1 ? "is" : "are")} left out, so no side holds the other count's work.");

    private static ResizeSide Side(List<(ResizeLookbackHour Hour, int CpuCount)> run)
    {
        var hours = run.Select(r => r.Hour).ToList();
        var p95s = hours.Select(h => h.P95Percent).OrderBy(v => v).ToArray();
        double minutes = hours.Sum(h => (double)h.SampledMinutes);
        double mean = hours.Sum(h => h.MeanPercent * h.SampledMinutes) / minutes;

        // Rates are per 60 collected minutes, so a half hour of query stats is a half hour, not a whole one.
        var read = hours.Where(QueryRead).ToList();
        var both = read.Where(h => Valid(h.QueryCpuSeconds) && Valid(h.Executions)).ToList();
        var cpuOnly = read.Where(h => Valid(h.QueryCpuSeconds) && !Valid(h.Executions)).ToList();
        var execOnly = read.Where(h => Valid(h.Executions) && !Valid(h.QueryCpuSeconds)).ToList();
        static double? PerHour(List<ResizeLookbackHour> set, Func<ResizeLookbackHour, double> value)
        {
            double covered = set.Sum(Covered);
            return set.Count == 0 ? null : Round(set.Sum(value) * MinutesPerHour / covered);
        }

        double bothExecutions = both.Sum(h => h.Executions!.Value);
        double? msPerExecution = both.Count == 0 || !(bothExecutions > 0)
            ? null
            : Round(both.Sum(h => h.QueryCpuSeconds!.Value) * 1000.0 / bothExecutions);

        return new ResizeSide(
            run[0].CpuCount,
            hours[0].HourUtc,
            hours[^1].HourUtc,
            hours.Count,
            Round(CpuHeadroomEngine.PercentileSorted(p95s, 0.95)),
            Round(mean),
            both.Count,
            both.Sum(Covered),
            PerHour(both, h => h.QueryCpuSeconds!.Value),
            PerHour(both, h => h.Executions!.Value),
            msPerExecution,
            cpuOnly.Count,
            PerHour(cpuOnly, h => h.QueryCpuSeconds!.Value),
            execOnly.Count,
            PerHour(execOnly, h => h.Executions!.Value));
    }

    private static string SideSentence(ResizeSide side)
    {
        // The query rates cover only the hours that collected both, so when that is less than the side's hours the sentence says over
        // how much, and a rate from an hour that collected only one of the two is given apart, never paired with the other.
        bool whole = side.QueryHours == side.Hours && side.QueryMinutes == side.Hours * MinutesPerHour;
        string over = whole ? "" : string.Create(CultureInfo.InvariantCulture,
            $" (over {side.QueryMinutes:#,0.#} collected minutes in {side.QueryHours} of its {side.Hours} hours)");
        string load = side.ExecutionsPerHour is double e
            ? string.Create(CultureInfo.InvariantCulture, $"at {e:#,0.#} executions per hour{over}")
            : "at a load not measured (no hour collected both query CPU and executions)";
        // The window is in whole UTC hours, and the last can hold as_of, so its end is named as an hour's end, not as a time read up to
        // (#11073).
        string window = string.Create(CultureInfo.InvariantCulture,
            $"{side.FirstHourUtc:MM-dd HH:mm} through the hour ending {side.LastHourUtc.AddHours(1):MM-dd HH:mm} UTC, {side.Hours} hour{(side.Hours == 1 ? "" : "s")}");
        string cpu = string.Create(CultureInfo.InvariantCulture,
            $"SQL Server CPU was {side.P95Percent:0.#}% of the box at the 95th percentile and {side.MeanPercent:0.#}% on average");
        string query = side.QueryCpuSecondsPerHour is double q
            ? side.CpuMsPerExecution is double m
                ? string.Create(CultureInfo.InvariantCulture, $", and query CPU {q:#,0.#} seconds per hour and {m:#,0.##} ms per execution")
                : string.Create(CultureInfo.InvariantCulture, $", and query CPU {q:#,0.#} seconds per hour with no CPU per execution measured")
            : "";
        string apart = "";
        string apartFrom = side.QueryHours > 0 ? "Apart from those, " : "Of its hours, ";
        if (side.QueryCpuOnlySecondsPerHour is double qo)
        {
            apart += string.Create(CultureInfo.InvariantCulture,
                $" {apartFrom}{side.QueryCpuOnlyHours} hour{(side.QueryCpuOnlyHours == 1 ? "" : "s")} collected query CPU only, {qo:#,0.#} seconds per hour, with no executions to pair it with.");
        }

        if (side.ExecutionsOnlyPerHour is double eo)
        {
            apart += string.Create(CultureInfo.InvariantCulture,
                $" {apartFrom}{side.ExecutionsOnlyHours} hour{(side.ExecutionsOnlyHours == 1 ? "" : "s")} collected executions only, {eo:#,0.#} per hour, with no query CPU to pair it with.");
        }

        return string.Create(CultureInfo.InvariantCulture, $"On {side.CpuCount} CPUs ({window}), {load}, {cpu}{query}.{apart}");
    }

    private static ResizeResult Gap(ResizeRequest request, int countedHours, ResizeHoursLeftOut leftOut, (DateTime AtUtc, int From, int To)? late)
    {
        // What the history says before the gap: no change, a change with no whole hour on both sides, a newest change after the last
        // counted hour, or a history no hour of which could be placed on a CPU count, which is not read as "no change".
        string lead = countedHours == 0
            ? "No lookback hour could be placed on one CPU count, so the history could not be read for a CPU count change."
            : late is { } newest
                ? string.Create(CultureInfo.InvariantCulture,
                    $"The CPU count changed after the last counted CPU hour, from {newest.From} to {newest.To} CPUs by {newest.AtUtc:MM-dd HH:mm} UTC, so the newest change has no counted hours after it and what it bought is not measured.") + ChangeHoursLeftOut(leftOut) + QueryHoursLeftOut(leftOut)
                : leftOut.CpuCountChange > 0
                    ? string.Create(CultureInfo.InvariantCulture,
                        $"No CPU count change in the lookback has counted hours on both sides: {leftOut.CpuCountChange} hour{(leftOut.CpuCountChange == 1 ? " holds" : "s hold")} a change and {(leftOut.CpuCountChange == 1 ? "is" : "are")} left out.") + QueryHoursLeftOut(leftOut)
                    : leftOut.QueryCrossesChange > 0
                        ? "No CPU count change in the lookback has counted hours on both sides:" + QueryHoursLeftOut(leftOut)
                        : "No CPU count change is in the lookback.";
        ResizeResult Answer(string state, string body, CoresGap? gap = null, bool lowConfidence = false, CoresGap? todayGap = null) =>
            new(state, lead + " " + body, null, gap, countedHours, leftOut, lowConfidence, todayGap);

        double limit = request.LimitPercent;
        double multiplier = request.QueriesMultiplier;
        if (request.ProjectedPeakPercent is not double rawPeak || !double.IsFinite(rawPeak) || !double.IsFinite(limit) || limit <= 0
            || !double.IsFinite(multiplier) || multiplier <= 0)
        {
            return Answer(StateProjectionUnavailable, "The CPU projection is unavailable, so the capacity gap in cores is not sized.");
        }

        string atLoad = multiplier == 1.0 ? "at today's queries" : string.Create(CultureInfo.InvariantCulture, $"at {Times(multiplier)}x queries");
        string atLoadLead = multiplier == 1.0 ? "At today's queries" : string.Create(CultureInfo.InvariantCulture, $"At {Times(multiplier)}x queries");
        int? today = request.TodayCpuCount is int count && count > 0 ? count : null;
        string within = CeilingsEngine.LookaheadWords(Math.Clamp(request.LookaheadDays, 1, CpuHeadroomEngine.MaxLookaheadDays));
        bool low = request.ProjectionLowConfidence;

        // With the load check failed the projection is at 1x, so the gap at any other multiplier cannot be sized, while the gap at today's
        // queries can. The headroom engine gives no reach with growth when the 95th percentile's own fit fails its check, so a peak at
        // any multiplier other than 1, over or under, comes from a rejected slope and sizes nothing, while today's peak does not use that
        // slope, and the sentence names the part of the check that failed (#10852). In both the asked multiplier's gap is withheld and
        // today's gap, when it can be sized, is given beside it as its own figure (TodayGap), never as the multiplier's. At 1x with the
        // check failed the gap is the answer's own.
        string? notSized = !request.LoadCheckPassed && multiplier != 1.0
            ? string.Create(CultureInfo.InvariantCulture,
                $"The capacity gap in cores {atLoad} cannot be sized from this data: the server did not pass the per-server load check, so CPU is not known to scale with its load.")
            : multiplier != 1.0 && !request.P95FitHolds
                ? string.Create(CultureInfo.InvariantCulture,
                    $"The capacity gap in cores {atLoad} cannot be sized from this data: {P95FitFailureWords.Words(request.P95FitFailure, request.LoadLabel ?? CpuLoadLabel.BatchRequests)}, so its projected peak {atLoad} is not known.")
                : null;
        if (notSized is not null)
        {
            if (today is int todayCount && request.TodayPeakPercent is double rawTodayPeak && double.IsFinite(rawTodayPeak)
                && Size(Math.Max(0, rawTodayPeak), todayCount, limit, 1.0) is CoresGap todayGap)
            {
                var (_, todayBody) = Sized(todayGap, Math.Max(0, rawTodayPeak), "at today's queries", "At today's queries", within, limit, low);
                return Answer(StateCannotBeSized, notSized + " " + todayBody, null, low, todayGap);
            }

            return Answer(StateCannotBeSized, notSized);
        }

        if (today is not int cpus)
        {
            return Answer(StateCannotBeSized, "The capacity gap in cores cannot be sized from this data: no CPU count was collected for the server.");
        }

        double peak = Math.Max(0, rawPeak);
        if (Size(peak, cpus, limit, multiplier) is not CoresGap gapNode)
        {
            return Answer(StateCannotBeSized, string.Create(CultureInfo.InvariantCulture,
                $"The capacity gap in cores {atLoad} cannot be sized from this data: the cores needed to keep the projected SQL Server CPU peak at or under the {limit:0.##}% limit are past any whole count."));
        }

        var (state, body) = Sized(gapNode, peak, atLoad, atLoadLead, within, limit, low);
        return Answer(state, body, gapNode, low);
    }

    /// <summary>The gap at the unrounded <paramref name="peak"/> on <paramref name="today"/> CPUs against <paramref name="limit"/>, or null
    /// when the cores needed are past any whole count.</summary>
    private static CoresGap? Size(double peak, int today, double limit, double multiplier)
    {
        // Cores used at the peak stay the same at today's CPU per batch, so the share of the box falls as one over the core count. The
        // fewest whole cores at or under the limit is that ratio rounded up, less a hair so a whole ratio is not lifted by float error.
        // The peak is the projection's unrounded one, so a peak a hair over the limit is over it.
        double neededExact = Math.Ceiling(peak * today / limit - 1e-9);
        if (!double.IsFinite(neededExact) || neededExact > int.MaxValue)
        {
            return null;
        }

        int needed = Math.Max((int)neededExact, today);
        return new CoresGap(today, multiplier, Round(peak), needed, needed - today);
    }

    /// <summary>The state and sentence of a sized gap: <see cref="StateNoGap"/> at a zero gap, else <see cref="StateCoresGap"/>.</summary>
    private static (string State, string Body) Sized(CoresGap node, double peak, string atLoad, string atLoadLead, string within, double limit, bool low)
    {
        const string LowWords = "the CPU projection is low confidence (for example after a collection gap)";
        int today = node.TodayCpuCount, needed = node.CoresNeeded, gap = node.GapCores;
        if (gap == 0)
        {
            // A zero gap is a peak under the limit, at it, or over it by less than the float hair in Size, which reads as at it.
            string where = peak < limit ? "under" : "at";
            string peakText = PeakText(Math.Min(peak, limit), limit);
            string body = low
                ? string.Create(CultureInfo.InvariantCulture,
                    $"The projected SQL Server CPU peak within {within} {atLoad} is {peakText} of today's {today} CPUs, {where} the {limit:0.##}% limit, but {LowWords}, so it does not show that no more cores are needed.")
                : string.Create(CultureInfo.InvariantCulture,
                    $"Projected SQL Server CPU needs no more cores {atLoad}: its peak within {within} is {peakText} of today's {today} CPUs, {where} the {limit:0.##}% limit. CPU used by other processes on the host is not in it.");
            return (StateNoGap, body);
        }

        string gapBody = string.Create(CultureInfo.InvariantCulture,
            $"{atLoadLead}, projected SQL Server CPU needs about {gap} more core{(gap == 1 ? "" : "s")}, {needed} in all against today's {today}, to keep its peak within {within} ({PeakText(peak, limit)} of today's box) at or under the {limit:0.##}% limit at today's CPU per batch. This is a best case: CPU rarely scales linearly with cores, because of parallelism and memory.");
        if (low)
        {
            gapBody += " " + char.ToUpperInvariant(LowWords[0]) + LowWords[1..] + ", so the gap is too.";
        }

        return (StateCoresGap, gapBody);
    }

    /// <summary>The peak to 2 places, or "just over" or "just under" the limit when 2 places would put the peak on the wrong side of it.</summary>
    private static string PeakText(double peak, double limit) =>
        peak > limit && Round(peak) <= limit
            ? string.Create(CultureInfo.InvariantCulture, $"just over {limit:0.##}%")
            : peak < limit && Round(peak) >= limit
                ? string.Create(CultureInfo.InvariantCulture, $"just under {limit:0.##}%")
                : string.Create(CultureInfo.InvariantCulture, $"{peak:0.##}%");

    private static double Round(double value) => Math.Round(value, 2, MidpointRounding.AwayFromZero);

    /// <summary>A multiplier as <see cref="CpuHeadroomEngine.ShownMultiplierText"/> writes it (to 2 places, or a positive one under 0.005 to two
    /// significant digits, #11073), or in full when 2 places show 1.0, so a multiplier other than 1 never reads as today's queries.</summary>
    private static string Times(double multiplier) =>
        CpuHeadroomEngine.ShownMultiplierText(multiplier, 1) switch { "1.0" => multiplier.ToString("R", CultureInfo.InvariantCulture), var s => s };
}
