/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Analysis.PerfCast;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10534: the PerfCast v2 resize engine on seeded hours. The lookback starts at <see cref="Start"/>, every hour is whole (60 sampled
/// minutes) unless a test says otherwise, and the lookahead is the 28 days from <see cref="AsOf"/>. Every series is deterministic.
/// </summary>
public sealed class PerfCastResizeEngineTests
{
    private static readonly DateTime Start = new(2026, 11, 2, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private const double Limit = 80.0;

    /// <summary><paramref name="count"/> whole hours from <paramref name="from"/> on <paramref name="cpus"/> CPUs.</summary>
    private static IEnumerable<ResizeLookbackHour> Run(
        DateTime from, int count, int cpus, double mean, double p95, double? cpuSeconds, double? executions) =>
        Enumerable.Range(0, count).Select(i => new ResizeLookbackHour(from.AddHours(i), cpus, 60, mean, p95, cpuSeconds, executions));

    /// <summary>The lookahead's hours, every one at <paramref name="peak"/> at Wednesday 14:00 and at 40% otherwise.</summary>
    private static List<CpuProjectionHour> Projected(double peak) =>
        Enumerable.Range(0, 28 * 24).Select(i => AsOf.AddHours(i)).Select(h =>
        {
            double p = h.DayOfWeek == DayOfWeek.Wednesday && h.Hour == 14 ? peak : 40.0;
            return new CpuProjectionHour(h, p, p - 10, p - 5, p + 5, p - 8, p + 8);
        }).ToList();

    private static T Present<T>(T? value) where T : class
    {
        Assert.NotNull(value);
        return value;
    }

    private static ResizeResult Compute(
        IEnumerable<ResizeLookbackHour> hours, int? today = 8, List<CpuProjectionHour>? projected = null, double multiplier = 1.0,
        bool loadCheckPassed = true) =>
        ResizeEngine.Compute(new ResizeRequest(hours.ToList(), today, projected ?? Projected(50.0), multiplier, Limit, loadCheckPassed, 28));

    [Fact]
    public void ACountChange_SplitsTheHistoryIntoTwoBoxes_AndEachSideReadsOnlyItsOwnHours()
    {
        /* 101 hours on 8 CPUs, then 50 hours on 16 CPUs, each side at its own load. The 8 CPU side's hourly 95th percentiles run 0 to
           100, so its continuous 95th percentile is 95. Any hour read on the wrong side moves a count, a percentile or a rate. */
        var small = Enumerable.Range(0, 101).Select(i => new ResizeLookbackHour(Start.AddHours(i), 8, 60, 60.0, i, 1000.0, 10000.0));
        var big = Run(Start.AddHours(101), 50, 16, 30.0, 35.0, 1100.0, 20000.0);

        var result = Compute(small.Concat(big), today: 16);

        Assert.Equal(ResizeEngine.StateResizeMeasured, result.State);
        Assert.Null(result.Gap);
        var resize = Present(result.Resize);
        Assert.Equal(Start.AddHours(101), resize.ChangedAtUtc);
        Assert.Empty(resize.OlderChanges);
        Assert.Equal(new ResizeSide(8, Start, Start.AddHours(100), 101, 95.0, 60.0, 101, 1000.0, 101, 10000.0, 100.0), resize.Before);
        Assert.Equal(new ResizeSide(16, Start.AddHours(101), Start.AddHours(150), 50, 35.0, 30.0, 50, 1100.0, 50, 20000.0, 55.0), resize.After);
        Assert.Equal(
            "CPU count went from 8 to 16 at 11-06 05:00 UTC. "
            + "On 8 CPUs (11-02 00:00 to 11-06 05:00 UTC, 101 hours), at 10000 executions per hour, SQL Server CPU was 95% of the box at the 95th percentile and 60% on average, and query CPU 1000 seconds per hour and 100 ms per execution. "
            + "On 16 CPUs (11-06 05:00 to 11-08 07:00 UTC, 50 hours), at 20000 executions per hour, SQL Server CPU was 35% of the box at the 95th percentile and 30% on average, and query CPU 1100 seconds per hour and 55 ms per execution. "
            + "The two windows' workloads can differ, so each side's figures are shown at its own load.",
            result.Sentence);
    }

    [Fact]
    public void ThreeCounts_CompareOnlyTheNewestChange_AndReportTheOlderCount()
    {
        var history = Run(Start, 30, 4, 90.0, 95.0, 500.0, 5000.0)
            .Concat(Run(Start.AddHours(30), 40, 8, 50.0, 60.0, 600.0, 6000.0))
            .Concat(Run(Start.AddHours(70), 20, 16, 25.0, 30.0, 700.0, 7000.0));

        var result = Compute(history, today: 16);

        Assert.Equal(ResizeEngine.StateResizeMeasured, result.State);
        var resize = Present(result.Resize);
        Assert.Equal(Start.AddHours(70), resize.ChangedAtUtc);
        Assert.Equal(8, resize.Before.CpuCount);
        Assert.Equal(40, resize.Before.Hours);
        Assert.Equal(Start.AddHours(30), resize.Before.FirstHourUtc);
        Assert.Equal(60.0, resize.Before.P95Percent);
        Assert.Equal(6000.0, resize.Before.ExecutionsPerHour);
        Assert.Equal(16, resize.After.CpuCount);
        Assert.Equal(20, resize.After.Hours);
        var older = Assert.Single(resize.OlderChanges);
        Assert.Equal(new CpuCountChange(Start.AddHours(30), 4, 8), older);
        Assert.EndsWith(" 1 older CPU count change (4 to 8 at 11-03 06:00 UTC) is not compared: only the newest is.", result.Sentence);
    }

    [Fact]
    public void NoResize_AndAFailedLoadCheck_CannotBeSized_WithNoNumber()
    {
        // The projected peak is 120% of today's 8 CPUs, so a gap would be sized if the load check were not read.
        var result = Compute(Run(Start, 200, 8, 50.0, 60.0, 1000.0, 10000.0), projected: Projected(120.0), multiplier: 1.3, loadCheckPassed: false);

        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Null(result.Gap);
        Assert.Null(result.Resize);
        Assert.Contains("cannot be sized from this data", result.Sentence, StringComparison.Ordinal);
        Assert.False(result.Sentence.Any(c => char.IsDigit(c)), result.Sentence);
    }

    [Fact]
    public void NoResize_AndNoCpuCount_CannotBeSized()
    {
        var result = Compute(Run(Start, 200, 8, 50.0, 60.0, null, null), today: null, projected: Projected(120.0));

        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Null(result.Gap);
        Assert.Equal("The capacity gap in cores cannot be sized from this data: no CPU count was collected for the server.", result.Sentence);
    }

    /// <summary>The gap is the fewest whole cores at which peak times today's count over the limit stays at or under it, rounded up,
    /// less today's count. Today is 8 CPUs and the limit 80%.</summary>
    [Theory]
    [InlineData(85.0, ResizeEngine.StateCoresGap, 9, 1)]   // 8.5 cores rounds up to 9
    [InlineData(90.0, ResizeEngine.StateCoresGap, 9, 1)]   // exactly 9 stays 9
    [InlineData(100.0, ResizeEngine.StateCoresGap, 10, 2)]
    [InlineData(120.01, ResizeEngine.StateCoresGap, 13, 5)] // 12.001 rounds up to 13
    [InlineData(80.0, ResizeEngine.StateNoGap, 8, 0)]      // at the limit, not over it
    [InlineData(79.99, ResizeEngine.StateNoGap, 8, 0)]     // no projected hour reaches the limit
    [InlineData(40.0, ResizeEngine.StateNoGap, 8, 0)]      // 4 cores would do, the gap is still 0, never -4
    public void CoresGap_RoundsUp_IsNeverBelowZero_AndIsZeroWhenNoLimitIsReached(double peak, string state, int needed, int gap)
    {
        var result = Compute(Run(Start, 200, 8, 30.0, 40.0, 1000.0, 10000.0), projected: Projected(peak), multiplier: 1.3);

        Assert.Equal(state, result.State);
        Assert.Null(result.Resize);
        var node = Present(result.Gap);
        Assert.Equal(8, node.TodayCpuCount);
        Assert.Equal(1.3, node.QueriesMultiplier);
        Assert.Equal(Math.Max(peak, 40.0), node.ProjectedPeakPercent);
        Assert.Equal(needed, node.CoresNeeded);
        Assert.Equal(gap, node.GapCores);
    }

    [Fact]
    public void CoresGap_SentenceGivesTheGap_AsABestCase()
    {
        var result = Compute(Run(Start, 200, 8, 30.0, 40.0, 1000.0, 10000.0), projected: Projected(104.5), multiplier: 1.3);

        Assert.Equal(ResizeEngine.StateCoresGap, result.State);
        Assert.Equal(
            "At 1.3x queries, CPU needs about 3 more cores, 11 in all against today's 8, to keep the projected CPU peak within 4 weeks (104.5% of today's box) at or under the 80% limit at today's CPU per batch. This is a best case: CPU rarely scales linearly with cores, because of parallelism and memory.",
            result.Sentence);
    }

    [Fact]
    public void ASideWithNoQueryCpuCollected_GivesNullFigures_NotZero()
    {
        /* The 8 CPU side collected no query CPU and no executions. The 16 CPU side collected both and measured 0: its figures are 0,
           and its CPU per execution, with nothing to divide by, is null. */
        var history = Run(Start, 50, 8, 60.0, 70.0, null, null).Concat(Run(Start.AddHours(50), 50, 16, 30.0, 35.0, 0.0, 0.0));

        var result = Compute(history, today: 16);

        var resize = Present(result.Resize);
        Assert.Equal(0, resize.Before.QueryCpuHours);
        Assert.Null(resize.Before.QueryCpuSecondsPerHour);
        Assert.Equal(0, resize.Before.ExecutionHours);
        Assert.Null(resize.Before.ExecutionsPerHour);
        Assert.Null(resize.Before.CpuMsPerExecution);
        Assert.Equal(70.0, resize.Before.P95Percent);
        Assert.Equal(0.0, resize.After.QueryCpuSecondsPerHour);
        Assert.Equal(0.0, resize.After.ExecutionsPerHour);
        Assert.Null(resize.After.CpuMsPerExecution);
        Assert.Contains("On 8 CPUs (11-02 00:00 to 11-04 02:00 UTC, 50 hours), at a load not measured (no executions collected), SQL Server CPU was 70% of the box at the 95th percentile and 60% on average, and query CPU was not collected.", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void ASideWithSomeHoursCollected_ReadsOnlyThoseHours_AndCountsThem()
    {
        // Half the 8 CPU side's hours collected query CPU and executions: its rates are over those 25 hours, not diluted by the rest.
        var small = Enumerable.Range(0, 50).Select(i => new ResizeLookbackHour(
            Start.AddHours(i), 8, 60, 60.0, 70.0, i % 2 == 0 ? 800.0 : null, i % 2 == 0 ? 4000.0 : null));
        var history = small.Concat(Run(Start.AddHours(50), 50, 16, 30.0, 35.0, 900.0, 9000.0));

        var resize = Present(Compute(history, today: 16).Resize);

        Assert.Equal(25, resize.Before.QueryCpuHours);
        Assert.Equal(800.0, resize.Before.QueryCpuSecondsPerHour);
        Assert.Equal(25, resize.Before.ExecutionHours);
        Assert.Equal(4000.0, resize.Before.ExecutionsPerHour);
        Assert.Equal(200.0, resize.Before.CpuMsPerExecution);
    }

    [Fact]
    public void HoursOffTheHour_DuplicateHours_AndThinHours_AreTakenAsTheHeadroomEngineTakesThem()
    {
        /* Every 8 CPU row is 17 minutes past its hour, and falls in that hour. The 16 CPU side's first hour has a second row at 99% that
           is not kept, since the first row of an hour is. An hour with 29 sampled minutes, a NaN one and one with no CPU count are left
           out and counted. */
        var small = Run(Start.AddMinutes(17), 50, 8, 60.0, 70.0, 1000.0, 10000.0);
        var big = Run(Start.AddHours(50), 50, 16, 30.0, 35.0, 1100.0, 20000.0).ToList();
        var extra = new[]
        {
            new ResizeLookbackHour(Start.AddHours(50).AddMinutes(30), 16, 60, 99.0, 99.0, 1.0, 1.0),
            new ResizeLookbackHour(Start.AddHours(100), 16, 29, 99.0, 99.0, 1.0, 1.0),
            new ResizeLookbackHour(Start.AddHours(101), 16, 60, double.NaN, 99.0, 1.0, 1.0),
            new ResizeLookbackHour(Start.AddHours(102), null, 60, 99.0, 99.0, 1.0, 1.0),
        };

        var result = Compute(small.Concat(big).Concat(extra), today: 16);

        var resize = Present(result.Resize);
        Assert.Equal(3, result.HoursLeftOut);
        Assert.Equal(Start, resize.Before.FirstHourUtc);
        Assert.Equal(Start.AddHours(49), resize.Before.LastHourUtc);
        Assert.Equal(50, resize.Before.Hours);
        Assert.Equal(Start.AddHours(50), resize.ChangedAtUtc);
        Assert.Equal(50, resize.After.Hours);
        Assert.Equal(Start.AddHours(99), resize.After.LastHourUtc);
        Assert.Equal(35.0, resize.After.P95Percent);
        Assert.Equal(30.0, resize.After.MeanPercent);
        Assert.Equal(20000.0, resize.After.ExecutionsPerHour);
    }

    [Fact]
    public void TheMean_IsOverSampledMinutes()
    {
        // A 30 minute hour at 20% and a 60 minute hour at 50%: the mean over their 90 minutes is 40%, not the hours' 35%.
        var small = new[]
        {
            new ResizeLookbackHour(Start, 8, 30, 20.0, 25.0),
            new ResizeLookbackHour(Start.AddHours(1), 8, 60, 50.0, 55.0),
        };
        var big = Run(Start.AddHours(2), 10, 16, 30.0, 35.0, null, null);

        var resize = Present(Compute(small.Concat(big), today: 16).Resize);

        Assert.Equal(40.0, resize.Before.MeanPercent);
    }

    [Fact]
    public void AnEmptyLookback_IsNoResize_AndSizesTheGapFromTheProjection()
    {
        var result = Compute(Array.Empty<ResizeLookbackHour>(), today: 8, projected: Projected(100.0), multiplier: 1.3);

        Assert.Equal(ResizeEngine.StateCoresGap, result.State);
        Assert.Null(result.Resize);
        Assert.Equal(2, result.Gap!.GapCores);
        Assert.Equal(0, result.HoursLeftOut);
    }

    [Fact]
    public void NoResize_AndNoUsableProjection_IsProjectionUnavailable()
    {
        var hours = Run(Start, 200, 8, 50.0, 60.0, 1000.0, 10000.0).ToList();
        var nan = Projected(90.0);
        nan[3] = nan[3] with { ProjectedP95 = double.NaN };

        Assert.Equal(ResizeEngine.StateProjectionUnavailable, Compute(hours, projected: new List<CpuProjectionHour>()).State);
        Assert.Equal(ResizeEngine.StateProjectionUnavailable, Compute(hours, projected: nan).State);
        Assert.Equal(ResizeEngine.StateProjectionUnavailable,
            ResizeEngine.Compute(new ResizeRequest(hours, 8, Projected(90.0), 1.0, double.NaN, true)).State);
        Assert.Null(Compute(hours, projected: nan).Gap);
    }

    [Fact]
    public void NoGap_AtTodaysQueries_SaysSo()
    {
        var result = Compute(Run(Start, 200, 8, 30.0, 40.0, 1000.0, 10000.0), projected: Projected(60.0));

        Assert.Equal(ResizeEngine.StateNoGap, result.State);
        Assert.Equal("No more cores are needed at today's queries: the projected CPU peak within 4 weeks is 60% of today's 8 CPUs, under the 80% limit.", result.Sentence);
    }
}
