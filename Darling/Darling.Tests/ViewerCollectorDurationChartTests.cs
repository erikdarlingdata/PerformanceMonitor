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
using System.Reflection;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The Collection Health tab's Duration Trends chart draws its own read over the whole toolbar range (#4966), not the Collection Log
/// grid's page. The grid keeps the newest <see cref="ViewerDataService.CollectionLogRowCap"/> runs, so on a server logging about 20
/// runs a minute the chart drew the newest ~25 minutes of "Last 24 hours" and left the rest of its axis empty. These are the pins that
/// need no store (the read's shape, the bucket width held to the shared helper, the chart's feed and the lines it draws); the
/// store-backed cases are <see cref="ViewerCollectorDurationChartLiveTests"/>. The web server page draws no chart from the Collection
/// Log, which one pin holds.
/// </summary>
public sealed class ViewerCollectorDurationChartTests
{
    private static readonly DateTime Origin = new(2026, 9, 1, 12, 0, 0, DateTimeKind.Unspecified);






    private static CollectorDurationBucket Bucket(string collector, int minute, int max, double avg = 0, long runs = 1) =>
        new(collector, Origin.AddMinutes(minute), max, avg, runs);

    // ── The bucket width: the shared helper's, as the other viewer trend reads size theirs ──

    [Fact]
    public void TheBucketWidth_ForA24HourAndA7DayRange_IsTheSharedHelpers()
    {
        var end = new DateTime(2026, 9, 1, 12, 0, 0, DateTimeKind.Utc);

        foreach (var hours in new[] { 24, 7 * 24 })
        {
            var start = end.AddHours(-hours);
            Assert.Equal(
                TrendBuckets.AutoMinutes(hours * 60, 1, TrendBudget.Chart.AutoPoints),
                ViewerDataService.CollectorDurationBucketMinutes(start, end));
        }

        /* The wider the range, the wider the bucket: a week does not read at a day's width. */
        Assert.True(
            ViewerDataService.CollectorDurationBucketMinutes(end.AddDays(-7), end) > ViewerDataService.CollectorDurationBucketMinutes(end.AddDays(-1), end));
    }

    [Fact]
    public void TheBucketWidth_RoundsAPartialMinuteUp_AndNeverGoesBelowOne()
    {
        var end = new DateTime(2026, 9, 1, 12, 0, 0, DateTimeKind.Utc);

        /* A range is sized in whole minutes, rounding up, as the CPU and blocking trend reads size theirs. */
        Assert.Equal(
            TrendBuckets.AutoMinutes(1441, 1, TrendBudget.Chart.AutoPoints),
            ViewerDataService.CollectorDurationBucketMinutes(end.AddHours(-24).AddSeconds(-30), end));

        /* A range of nothing (a pinned custom range with equal ends) still has a width. */
        Assert.Equal(TrendBuckets.AutoMinutes(1, 1, TrendBudget.Chart.AutoPoints), ViewerDataService.CollectorDurationBucketMinutes(end, end));
    }


    // ── The lines the chart draws: each collector's bucket maxima ──

    [Fact]
    public void TheLines_AreEachCollectorsBucketMaxima_InCollectorThenTimeOrder_WithTheAverageAndCountAlongside()
    {
        /* Out of order on purpose: two collectors, buckets shuffled. The average is below the maximum in every bucket. */
        var lines = CollectorDurationSeries.Build(
        [
            Bucket("wait_stats", 20, max: 900, avg: 300.5, runs: 4),
            Bucket("cpu_utilization", 10, max: 50, avg: 40, runs: 10),
            Bucket("wait_stats", 0, max: 120, avg: 60, runs: 10),
            Bucket("wait_stats", 10, max: 5000, avg: 590, runs: 10),
            Bucket("cpu_utilization", 0, max: 70, avg: 45, runs: 9),
        ]);

        Assert.Equal(new[] { "cpu_utilization", "wait_stats" }, lines.Select(l => l.Collector).ToArray());

        var cpu = lines[0];
        Assert.Equal(new[] { Origin.ToOADate(), Origin.AddMinutes(10).ToOADate() }, cpu.Times);
        Assert.Equal(new[] { 70d, 50d }, cpu.MaxMs);
        Assert.Equal(new[] { 45d, 40d }, cpu.AvgMs);
        Assert.Equal(new[] { 9L, 10L }, cpu.Runs);

        /* The slow bucket plots its maximum, not its average: a slow run shows however wide the bucket is. */
        var wait = lines[1];
        Assert.Equal(new[] { Origin.ToOADate(), Origin.AddMinutes(10).ToOADate(), Origin.AddMinutes(20).ToOADate() }, wait.Times);
        Assert.Equal(new[] { 120d, 5000d, 900d }, wait.MaxMs);
        Assert.Equal(new[] { 60d, 590d, 300.5d }, wait.AvgMs);
        Assert.Equal(new[] { 10L, 10L, 4L }, wait.Runs);
    }

    [Fact]
    public void ACollectorWithOneBucket_DrawsNoLine_AsOneRunDidNot()
    {
        var lines = CollectorDurationSeries.Build(
        [
            Bucket("latch_stats", 5, max: 7),
            Bucket("wait_stats", 0, max: 100),
            Bucket("wait_stats", 10, max: 110),
        ]);

        Assert.Equal(new[] { "wait_stats" }, lines.Select(l => l.Collector).ToArray());
        Assert.Empty(CollectorDurationSeries.Build([]));
    }


    // ── The web: its Collection Log is a table, so there is no chart to feed ──

}
