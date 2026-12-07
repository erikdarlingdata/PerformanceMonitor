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

    private static CpuProjectionRequest ProjectionRequest(IReadOnlyList<CpuHourSample> cpu, IReadOnlyList<CpuCountSample> counts, double multiplier = 1.0) =>
        new(cpu, counts, Array.Empty<LoadHourSample>(), AsOf, LookaheadDays: 28, QueriesMultiplier: multiplier, AllowQuiet: false);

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
    public void ACountChangeInsideAnHour_LeavesThatHourOut_AndEachSideReadsOnlyItsOwnHours()
    {
        /* 336 hours on 8 CPUs, a switch to 16 at 40 minutes into hour 336, then 335 hours on 16. The switch hour's CPU and query figures
           are far off both sides, so reading it on either moves a figure. On the 8 CPU side, hour 10's query hour has no collected
           minutes (not measured), hour 20 has no query hour at all, and hour 30 collected 30.4 minutes at half the rate's figures. */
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
            30 => new QueryStatsHour(Start.AddHours(i), 500.0, 5000.0, 30.4),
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
