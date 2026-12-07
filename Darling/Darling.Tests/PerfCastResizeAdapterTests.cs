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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10534: v1's CPU projection and the resize read, through <see cref="DarlingMcpHeadroomResize.BuildRequest"/>, into the resize engine.
/// The lookback is the 28 days before <see cref="AsOf"/>, every CPU hour has 60 sampled minutes, and every series is deterministic.
/// </summary>
public sealed class PerfCastResizeAdapterTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Start = AsOf.AddDays(-28);

    private static CpuProjectionRequest ProjectionRequest(
        IReadOnlyList<CpuHourSample> cpu, IReadOnlyList<CpuCountSample> counts, double multiplier = 1.0, IReadOnlyList<LoadHourSample>? load = null) =>
        new(cpu, counts, load ?? Array.Empty<LoadHourSample>(), AsOf, LookaheadDays: 28, QueriesMultiplier: multiplier, AllowQuiet: false);

    /// <summary>Batch requests per second by hour of the day, 10 to 125, with one 160/sec hour on day 16 so the load check offers up to 1.28x.</summary>
    private static double Load(DateTime hour) => hour == Start.AddDays(16).AddHours(23) ? 160.0 : 10.0 + 5.0 * hour.Hour;

    /// <summary>A server whose mean CPU is 14.8 + 0.4 x load and whose 95th percentile is 5.204 over it, so the 95th percentile and the
    /// mean both move 0.4 points per batch request/sec: 70.004% at 1x for the 23:00 hour (load 125), 80.004% at 1.2x and 84.004% at 1.28x.</summary>
    private static (List<CpuHourSample> Cpu, List<LoadHourSample> Load) LoadDrivenServer()
    {
        var hours = Enumerable.Range(0, 28 * 24).Select(i => Start.AddHours(i)).ToList();
        return (
            hours.Select(h => new CpuHourSample(h, 60, 14.8 + 0.4 * Load(h), 14.8 + 0.4 * Load(h) + 5.204)).ToList(),
            hours.Select(h => new LoadHourSample(h, Load(h))).ToList());
    }

    private static PerfCastResizeRead Read(IReadOnlyList<QueryStatsHour> queryHours, IReadOnlyList<CpuCountSample> counts) =>
        new(queryHours, counts, "test", "raw");

    private static ResizeResult Through(CpuProjectionRequest projectionRequest, PerfCastResizeRead read, out ResizeRequest request, out CpuProjection projection)
    {
        projection = CpuHeadroomEngine.Project(projectionRequest);
        request = DarlingMcpHeadroomResize.BuildRequest(projectionRequest, projection, read);
        return ResizeEngine.Compute(request);
    }

    [Fact]
    public void APeakJustOverTheLimit_ByLessThanTheRoundingStep_IsACoresGap_ThroughV1()
    {
        // Every hour's 95th percentile is 80.004% of 4 CPUs: the projection shows 80%, and its unrounded peak needs 4.0002 cores at an 80% limit.
        var cpu = Enumerable.Range(0, 28 * 24).Select(i => new CpuHourSample(Start.AddHours(i), 60, 70.0, 80.004)).ToList();
        var counts = new List<CpuCountSample> { new(Start, 4) };

        var result = Through(ProjectionRequest(cpu, counts), Read(Array.Empty<QueryStatsHour>(), counts), out var request, out var projection);

        Assert.Equal(80.0, projection.ProjectedWeeklyPeak);
        Assert.Equal(80.004, Value(projection.UnroundedPeakPercent), 9);
        Assert.Equal(80.004, Value(projection.UnroundedTodayPeakPercent), 9);
        Assert.Equal(ResizeEngine.StateCoresGap, result.State);
        Assert.Equal(new CoresGap(4, 1.0, 80.0, 5, 1), result.Gap);
        Assert.Contains("(just over 80% of today's box)", result.Sentence, StringComparison.Ordinal);

        // The rounded peak alone reads as at the limit.
        Assert.Equal(ResizeEngine.StateNoGap, ResizeEngine.Compute(request with { ProjectedPeakPercent = projection.ProjectedWeeklyPeak }).State);
    }

    [Fact]
    public void AHistoryEndingTwoDaysBeforeTheAsOfTime_GivesALowConfidenceResizeAnswer_ThroughV1()
    {
        // The collector stopped two days before the as-of time (stale_history): the 60% peak is under the limit, but sizes no all-clear.
        var cpu = Enumerable.Range(0, 26 * 24).Select(i => new CpuHourSample(Start.AddHours(i), 60, 50.0, 60.0)).ToList();
        var counts = new List<CpuCountSample> { new(Start, 8) };

        var result = Through(ProjectionRequest(cpu, counts), Read(Array.Empty<QueryStatsHour>(), counts), out var request, out var projection);

        Assert.Contains(projection.Summary.Assumptions, a => a.Key == "stale_history");
        Assert.True(request.ProjectionLowConfidence);
        Assert.Equal(ResizeEngine.StateNoGap, result.State);
        Assert.True(result.LowConfidence);
        Assert.EndsWith(
            "The projected SQL Server CPU peak within 4 weeks at today's queries is 60% of today's 8 CPUs, under the 80% limit, but the CPU projection is low confidence (for example after a collection gap), so it does not show that no more cores are needed.",
            result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AFailedLoadCheck_AtAMultiplier_AsksTheGapAtThatMultiplier_AndGivesTodaysGapBesideIt_ThroughV1()
    {
        // No load hours, so the load check fails and the projection is at 1x: the 1.3x gap is withheld and the 100% peak on 8 CPUs sizes today's.
        var cpu = Enumerable.Range(0, 28 * 24).Select(i => new CpuHourSample(Start.AddHours(i), 60, 90.0, 100.0)).ToList();
        var counts = new List<CpuCountSample> { new(Start, 8) };

        var result = Through(ProjectionRequest(cpu, counts, multiplier: 1.3), Read(Array.Empty<QueryStatsHour>(), counts), out var request, out var projection);

        Assert.Equal(1.0, projection.QueriesMultiplierApplied);
        Assert.False(request.LoadCheckPassed);
        Assert.Equal(1.3, request.QueriesMultiplier);
        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Null(result.Gap);
        Assert.Equal(new CoresGap(8, 1.0, 100.0, 10, 2), result.TodayGap);
        Assert.Contains("The capacity gap in cores at 1.3x queries cannot be sized from this data: the server did not pass the per-server load check", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void APassedLoadCheck_ShiftsTheUnroundedPeakByTheNinetyFifthPercentileSlope_AndSizesTheGapOnIt_ThroughV1()
    {
        // 1x peaks at 70.004%, under the 80% limit. At 1.2x the 23:00 hour moves 0.4 x 0.2 x 125 = 10 points to 80.004%, which shows as 80%
        // (the limit) but is over it by a hair, so it needs 4.0002 cores. The shift is what puts it over: without it the peak is 70.004%.
        var (cpu, load) = LoadDrivenServer();
        var counts = new List<CpuCountSample> { new(Start, 4) };

        var result = Through(ProjectionRequest(cpu, counts, multiplier: 1.2, load: load), Read(Array.Empty<QueryStatsHour>(), counts), out var request, out var projection);

        Assert.True(projection.Multiplier!.Passed, projection.Multiplier.Sentence);
        Assert.Equal(1.2, projection.QueriesMultiplierApplied);
        Assert.Equal(80.004, Value(projection.UnroundedPeakPercent), 6);
        Assert.Equal(70.004, Value(projection.UnroundedTodayPeakPercent), 6);
        Assert.Equal(80.0, projection.Hours.Where(h => h.HourUtc.Hour == 23).Max(h => h.ProjectedP95));
        Assert.Equal(1.2, request.QueriesMultiplier);
        Assert.Equal(ResizeEngine.StateCoresGap, result.State);
        Assert.Equal(new CoresGap(4, 1.2, 80.0, 5, 1), result.Gap);
    }

    [Fact]
    public void AMultiplierAboveTheHighestOffered_SizesTheGapAtTheClampedMultiplier_NotTheAskedOne_ThroughV1()
    {
        // 2x is asked and the load check offers up to 1.28x (the busiest hour, 160/sec, is 1.28 times the 125/sec the 23:00 hour usually runs), so the
        // projection is at 1.28x with a peak of 70.004 + 0.4 x 0.28 x 125 = 84.004%. The gap is that peak's, asked at 1.28x. At 2x it would
        // read as the gap of a peak the projection never made.
        var (cpu, load) = LoadDrivenServer();
        var counts = new List<CpuCountSample> { new(Start, 4) };

        var result = Through(ProjectionRequest(cpu, counts, multiplier: 2.0, load: load), Read(Array.Empty<QueryStatsHour>(), counts), out var request, out var projection);

        Assert.True(projection.Multiplier!.Passed, projection.Multiplier.Sentence);
        Assert.Equal(1.28, projection.Multiplier.HighestMultiplier);
        Assert.Equal(1.28, projection.QueriesMultiplierApplied);
        Assert.Equal(84.004, Value(projection.UnroundedPeakPercent), 6);
        Assert.True(request.LoadCheckPassed);
        Assert.Equal(1.28, request.QueriesMultiplier);
        Assert.Equal(ResizeEngine.StateCoresGap, result.State);
        Assert.Equal(new CoresGap(4, 1.28, 84.0, 5, 1), result.Gap);
    }

    [Fact]
    public void ACountChangeInsideAnHour_LeavesThatHourOut_AndEachSideReadsOnlyItsOwnHours()
    {
        /* 336 hours on 8 CPUs, a switch to 16 at 40 minutes into hour 336, then 335 hours on 16. The switch hour's CPU and query figures
           are far off both sides, so reading it on either moves a figure. On the 8 CPU side, hour 10's query hour has no collected
           minutes (not measured), hour 20 has no query hour at all, and hour 30 collected 30 minutes at half the rate's figures. */
        const int SwitchHour = 336;
        var cpu = Enumerable.Range(0, 28 * 24).Select(i =>
            i < SwitchHour ? new CpuHourSample(Start.AddHours(i), 60, 60.0, 70.0)
            : i == SwitchHour ? new CpuHourSample(Start.AddHours(i), 60, 99.0, 99.0)
            : new CpuHourSample(Start.AddHours(i), 60, 30.0, 35.0)).ToList();
        DateTime switchAt = Start.AddHours(SwitchHour).AddMinutes(40);
        var counts = Enumerable.Range(0, 28 * 24 * 4).Select(i => Start.AddMinutes(15 * i))
            .Select(t => new CpuCountSample(t, t < switchAt ? 8 : 16)).ToList();
        var queryHours = Enumerable.Range(0, 28 * 24).Where(i => i != 20).Select(i => i switch
        {
            10 => new QueryStatsHour(Start.AddHours(i), 5000.0, 5000.0, null),
            30 => new QueryStatsHour(Start.AddHours(i), 500.0, 5000.0, 30.0),
            < SwitchHour => new QueryStatsHour(Start.AddHours(i), 1000.0, 10000.0, 60.0),
            SwitchHour => new QueryStatsHour(Start.AddHours(i), 9999.0, 99999.0, 60.0),
            _ => new QueryStatsHour(Start.AddHours(i), 1100.0, 20000.0, 60.0),
        }).ToList();

        var result = Through(ProjectionRequest(cpu, counts), Read(queryHours, counts), out _, out _);

        Assert.Equal(ResizeEngine.StateResizeMeasured, result.State);
        Assert.Equal(new ResizeHoursLeftOut(0, 0, 1), result.HoursLeftOut);
        var resize = Present(result.Resize);
        Assert.Equal(Start.AddHours(SwitchHour + 1), resize.ChangedAtUtc);
        Assert.Equal(new ResizeSide(8, Start, Start.AddHours(SwitchHour - 1), 336, 70.0, 60.0, 334, 333 * 60 + 30, 1000.0, 10000.0, 100.0, 0, null, 0, null), resize.Before);
        Assert.Equal(new ResizeSide(16, Start.AddHours(SwitchHour + 1), Start.AddHours(28 * 24 - 1), 335, 35.0, 30.0, 335, 335 * 60, 1100.0, 20000.0, 55.0, 0, null, 0, null), resize.After);
    }

    [Fact]
    public void PartMinutesCollected_AreKept_SoNinetySecondsIsOneAndAHalfMinutes_AndFifteenSecondsIsMeasured()
    {
        /* The count switch of the test above. On the 8 CPU side every query hour runs at 1200 CPU seconds and 12000 executions per hour:
           hour 10 collected 90 seconds (30 seconds and 300 executions) and hour 11 collected 15 seconds (5 seconds and 50 executions).
           Read as whole minutes, hour 10 is 2 minutes and hour 11 is 0, not measured, and the rates fall under 1200 and 12000. */
        const int SwitchHour = 336;
        var cpu = Enumerable.Range(0, 28 * 24).Select(i =>
            i < SwitchHour ? new CpuHourSample(Start.AddHours(i), 60, 60.0, 70.0)
            : i == SwitchHour ? new CpuHourSample(Start.AddHours(i), 60, 99.0, 99.0)
            : new CpuHourSample(Start.AddHours(i), 60, 30.0, 35.0)).ToList();
        DateTime switchAt = Start.AddHours(SwitchHour).AddMinutes(40);
        var counts = Enumerable.Range(0, 28 * 24 * 4).Select(i => Start.AddMinutes(15 * i))
            .Select(t => new CpuCountSample(t, t < switchAt ? 8 : 16)).ToList();
        var queryHours = Enumerable.Range(0, 28 * 24).Select(i => i switch
        {
            10 => new QueryStatsHour(Start.AddHours(i), 30.0, 300.0, 1.5),
            11 => new QueryStatsHour(Start.AddHours(i), 5.0, 50.0, 0.25),
            <= SwitchHour => new QueryStatsHour(Start.AddHours(i), 1200.0, 12000.0, 60.0),
            _ => new QueryStatsHour(Start.AddHours(i), 1100.0, 20000.0, 60.0),
        }).ToList();

        var result = Through(ProjectionRequest(cpu, counts), Read(queryHours, counts), out var request, out _);

        Assert.Equal(1.5, request.Hours[10].QueryCollectedMinutes);
        Assert.Equal(0.25, request.Hours[11].QueryCollectedMinutes);
        Assert.Equal(ResizeEngine.StateResizeMeasured, result.State);
        Assert.Equal(new ResizeSide(8, Start, Start.AddHours(SwitchHour - 1), 336, 70.0, 60.0, 336, 334 * 60 + 1.75, 1200.0, 12000.0, 100.0, 0, null, 0, null), Present(result.Resize).Before);
        Assert.Contains(" collected minutes in 336 of its 336 hours)", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void TheCpuCountReadings_AreTheProjectionsOwn_SoACountSampleOnlyTheLaterReadHolds_SplitsNoHistory()
    {
        // The projection read 8 CPUs throughout. The resize read, taken later, holds a switch to 16 that the projection never saw: today's
        // count and the peak are the projection's, so the hours are placed on its counts too, and no resize is read from the later sample.
        var cpu = Enumerable.Range(0, 28 * 24).Select(i => new CpuHourSample(Start.AddHours(i), 60, 60.0, 70.0)).ToList();
        var projectionCounts = new List<CpuCountSample> { new(Start, 8) };
        DateTime switchAt = Start.AddHours(336).AddMinutes(40);
        var readCounts = Enumerable.Range(0, 28 * 24 * 4).Select(i => Start.AddMinutes(15 * i))
            .Select(t => new CpuCountSample(t, t < switchAt ? 8 : 16)).ToList();

        var result = Through(ProjectionRequest(cpu, projectionCounts), Read(Array.Empty<QueryStatsHour>(), readCounts), out var request, out var projection);

        Assert.Same(projectionCounts, request.CpuCounts);
        Assert.Equal(8, projection.TodayCpuCount);
        Assert.Null(result.Resize);
        Assert.Equal(new ResizeHoursLeftOut(0, 0, 0), result.HoursLeftOut);
        Assert.Equal(ResizeEngine.StateNoGap, result.State);
        Assert.Equal(new CoresGap(8, 1.0, 70.0, 8, 0), result.Gap);
    }

    /// <summary>28 days of hours on 4 CPUs with real load: 100 to 330 batch requests/sec over each day's hours, and one hour on day 3 at
    /// 495, so the highest multiplier offered is 1.5 (495 over the typical weekly peak of 330). Mean CPU is 10 + 0.1 x load, so its fit
    /// passes, and the hourly 95th percentile 20 + 0.15 x load, plus <paramref name="busyP95Over"/> at loads of 300 and over, which are
    /// among the busiest 20% the fit is judged on.</summary>
    private static CpuProjectionRequest LoadedProjectionRequest(double busyP95Over, double multiplier)
    {
        const int SpikeHour = 3 * 24 + 23;
        var load = Enumerable.Range(0, 28 * 24)
            .Select(i => new LoadHourSample(Start.AddHours(i), i == SpikeHour ? 495.0 : 100.0 + 10.0 * (i % 24))).ToList();
        var cpu = load.Select(l => new CpuHourSample(l.HourUtc, 60, 10.0 + 0.1 * l.BatchRequestsPerSecond,
            20.0 + 0.15 * l.BatchRequestsPerSecond + (l.BatchRequestsPerSecond >= 300.0 ? busyP95Over : 0.0))).ToList();
        return new(cpu, new List<CpuCountSample> { new(Start, 4) }, load, AsOf, LookaheadDays: 28, QueriesMultiplier: multiplier, AllowQuiet: false);
    }

    [Fact]
    public void AProjectionOnTheCpuTiedToDatabases_NamesThatLoad_InTheWeakFitSentence_ThroughV1()
    {
        // #10836: the tenants' request carries the CPU tied to databases as its load, and the resize sentence names the fit against it.
        var projectionRequest = LoadedProjectionRequest(busyP95Over: 10.0, multiplier: 1.3) with { LoadLabel = CpuLoadLabel.DatabaseCpu };

        var result = Through(projectionRequest, Read(Array.Empty<QueryStatsHour>(), projectionRequest.CpuCounts), out var request, out _);

        Assert.Same(CpuLoadLabel.DatabaseCpu, request.LoadLabel);
        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Contains("the hourly 95th percentile's own fit against the CPU tied to databases misses the busiest 20%", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AQueryHoursCoveredStart_IsCarriedOntoItsCpuHour()
    {
        // #10836: a delta collected at 05:30 over 60 minutes covers from 04:30, and the engine places the hour over that whole time.
        var projectionRequest = LoadedProjectionRequest(busyP95Over: 10.0, multiplier: 1.0);
        var hour = Start.AddHours(5);
        var read = Read(new[] { new QueryStatsHour(hour, 10.0, 100.0, 60.0, hour.AddMinutes(-30)) }, projectionRequest.CpuCounts);

        Through(projectionRequest, read, out var request, out _);

        Assert.Equal(hour.AddMinutes(-30), request.Hours.Single(h => h.HourUtc == hour).QueryFromUtc);
        Assert.Null(request.Hours.Single(h => h.HourUtc == hour.AddHours(1)).QueryFromUtc);
    }

    [Fact]
    public void TheMeanFitPasses_AndThe95thPercentileFitFails_At1Point3x_WithholdsTheShiftedPeak_AndGivesTodaysGapBesideIt_ThroughV1()
    {
        // The busiest hours' 95th percentile runs 10 points over its line, so its own fit fails and it moves by the larger slope, 0.15:
        // today's 79.5% peak (load 330) becomes 79.5 + 0.15 x 0.3 x 330 = 94.35% at 1.3x. That peak comes from the rejected slope, so the
        // 1.3x gap is withheld, and today's 79.5% on 4 CPUs is sized beside it.
        var projectionRequest = LoadedProjectionRequest(busyP95Over: 10.0, multiplier: 1.3);

        var result = Through(projectionRequest, Read(Array.Empty<QueryStatsHour>(), projectionRequest.CpuCounts), out var request, out var projection);

        var check = Present(projection.Multiplier);
        Assert.True(check.Passed);
        Assert.False(check.P95FitHolds);
        Assert.Equal(1.3, projection.QueriesMultiplierApplied);
        Assert.True(request.LoadCheckPassed);
        Assert.False(request.P95FitHolds);
        Assert.Equal(1.3, request.QueriesMultiplier);
        Assert.Equal(79.5, Value(request.TodayPeakPercent), 6);
        Assert.Equal(94.35, Value(request.ProjectedPeakPercent), 6);
        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Null(result.Gap);
        Assert.Equal(new CoresGap(4, 1.0, 79.5, 4, 0), result.TodayGap);
        Assert.Contains("The capacity gap in cores at 1.3x queries cannot be sized from this data: the hourly 95th percentile's own fit against batch requests misses the busiest 20%", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AFlat95thPercentile_NamesItsSlope_InTheNotSizedSentence_ThroughV1()
    {
        // #10852: the mean rises with load and its fit passes, while the hourly 95th percentile sits at 70% at every load, so its own fit
        // predicts its busiest hours and fails only on its slope. The request carries that reason, and the resize sentence names it.
        var load = Enumerable.Range(0, 28 * 24)
            .Select(i => new LoadHourSample(Start.AddHours(i), i == 3 * 24 + 23 ? 495.0 : 100.0 + 10.0 * (i % 24))).ToList();
        var cpu = load.Select(l => new CpuHourSample(l.HourUtc, 60, 10.0 + 0.1 * l.BatchRequestsPerSecond, 70.0)).ToList();
        var projectionRequest = new CpuProjectionRequest(
            cpu, new List<CpuCountSample> { new(Start, 4) }, load, AsOf, LookaheadDays: 28, QueriesMultiplier: 1.3, AllowQuiet: false);

        var result = Through(projectionRequest, Read(Array.Empty<QueryStatsHour>(), projectionRequest.CpuCounts), out var request, out var projection);

        var check = Present(projection.Multiplier);
        Assert.True(check.Passed);
        Assert.False(check.P95FitHolds);
        Assert.Equal(P95FitFailure.Slope, request.P95FitFailure);
        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Contains(
            "The capacity gap in cores at 1.3x queries cannot be sized from this data: the hourly 95th percentile does not rise with batch requests, so its projected peak at 1.3x queries is not known.",
            result.Sentence,
            StringComparison.Ordinal);
        Assert.DoesNotContain("busiest 20%", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void TheMeanFitPasses_AndThe95thPercentileFitFails_At0Point5x_GivesTodaysPeakAsTheProjectedPeak_ThroughV1()
    {
        // The same weak 95th percentile fit at 0.5x (#10796): the rejected 0.15 slope would drop today's 79.5% peak to
        // 79.5 - 0.15 x 0.5 x 330 = 54.75%. Below 1x the 95th percentile does not move on a weak fit, so the adapter reads today's 79.5%
        // as the projected peak, the 0.5x gap is withheld and today's gap is sized beside it.
        var projectionRequest = LoadedProjectionRequest(busyP95Over: 10.0, multiplier: 0.5);

        var result = Through(projectionRequest, Read(Array.Empty<QueryStatsHour>(), projectionRequest.CpuCounts), out var request, out var projection);

        var check = Present(projection.Multiplier);
        Assert.True(check.Passed);
        Assert.False(check.P95FitHolds);
        Assert.Equal(0.5, projection.QueriesMultiplierApplied);
        Assert.Equal(0.5, request.QueriesMultiplier);
        Assert.Equal(79.5, Value(request.TodayPeakPercent), 6);
        Assert.Equal(79.5, Value(request.ProjectedPeakPercent), 6);
        Assert.Equal(79.5, projection.ProjectedWeeklyPeak);
        Assert.Equal(ResizeEngine.StateCannotBeSized, result.State);
        Assert.Null(result.Gap);
        Assert.Equal(new CoresGap(4, 1.0, 79.5, 4, 0), result.TodayGap);
        Assert.Contains("The capacity gap in cores at 0.5x queries cannot be sized from this data", result.Sentence, StringComparison.Ordinal);
    }

    private static double Value(double? value)
    {
        Assert.NotNull(value);
        return value.Value;
    }

    private static T Present<T>(T? value) where T : class
    {
        Assert.NotNull(value);
        return value;
    }
}
