/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13667: on Azure SQL Database (edition 5) the Viewer's blocking charts take reports or snapshots per database, and the labels name
/// both. On any other engine one report in the window keeps every snapshot row out. Gated on DARLING_TEST_PG.
/// </summary>
/* #1776 own-store: each case works in its own scratch database. */
[Collection("live-postgres")]
public sealed class ViewerBlockingSourcePerDatabaseLiveTests
{
    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public async Task TheViewerCharts_TakeReportsOrSnapshotsPerDatabase(int edition) => await BlockingCountsPerDatabaseLiveTests.WithChartsAsync(edition, async (cs, at, ct) =>
    {
        await using var viewer = new ViewerDataService(cs);
        const int Charts = BlockingCountsPerDatabaseLiveTests.Charts;
        var start = at.AddMinutes(-20);
        var end = at.AddMinutes(5);
        var minute = BlockingCountsPerDatabaseLiveTests.ChartMinute(at);

        var trend = await viewer.GetBlockingTrendAsync(Charts, start, end, cancellationToken: ct);
        Assert.Equal(BlockingCountsPerDatabaseLiveTests.ExpectedTrend(edition), trend.Select(p => $"{(p.Time - minute).TotalMinutes:0}|{p.Count}|{p.Source}"));

        var stats = await viewer.GetBlockingDurationStatsAsync(Charts, start, end, cancellationToken: ct);
        Assert.Equal(BlockingCountsPerDatabaseLiveTests.ExpectedStats(edition), stats.Select(p =>
            $"{(p.Time - minute).TotalMinutes:0}|{p.EventCount}|{p.TotalDurationMs}|{p.MaxDurationMs}|{p.AvgDurationMs:0.##}|{p.Source}"));

        /* minute | rows | seconds | blockers | blocked | databases | from snapshots. A row that names no database is a scope, not a database. */
        var slicer = await viewer.GetBlockingSlicerDataAsync(Charts, start, end, cancellationToken: ct);
        Assert.Equal(
            edition == 5
                ? ["0|2|8|2|2|1|True", "1|3|24|2|2|2|True", "2|1|6|1|1|1|False", "3|1|9|1|1|1|True"]
                : new[] { "0|1|4|1|1|1|True", "1|2|12|1|1|1|False", "2|1|6|1|1|1|False", "3|1|9|1|1|1|True" },
            slicer.Select(b => $"{(b.BucketTime - minute).TotalMinutes:0}|{b.SessionCount}|{b.TotalCpu:0.##}|{b.TotalElapsed}|{b.TotalReads}|{b.TotalLogicalReads}|{b.FromSnapshots}"));

        /* Snapshot minutes beside report minutes: the wording claims neither alone. */
        var sources = trend.Select(p => p.Source).ToList();
        Assert.Equal("rows", BlockingTrendLabels.UnitFor(sources));
        Assert.Contains("DMV", BlockingSourceLabel.For("", sources), System.StringComparison.Ordinal);
        Assert.Contains("DMV", ViewerServerTab.BlockingSourceNote(stats.Select(p => p.Source)), System.StringComparison.Ordinal);
        Assert.Contains("report", ViewerServerTab.BlockingSourceNote(sources), System.StringComparison.Ordinal);
    });

    /// <summary>A session that waits for several blockers counts once in each snapshot. Every blocker stays in the slicer's count.</summary>
    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public async Task TheViewerCharts_CountAWaitingSessionOncePerSnapshot(int edition) => await BlockingCountsPerDatabaseLiveTests.WithSharedWaitsAsync(edition, async (cs, at, ct) =>
    {
        await using var viewer = new ViewerDataService(cs);
        const int Charts = BlockingCountsPerDatabaseLiveTests.Charts;
        var start = at.AddMinutes(-20);
        var end = at.AddMinutes(5);
        var minute = BlockingCountsPerDatabaseLiveTests.ChartMinute(at);

        var trend = await viewer.GetBlockingTrendAsync(Charts, start, end, cancellationToken: ct);
        var stats = await viewer.GetBlockingDurationStatsAsync(Charts, start, end, cancellationToken: ct);
        var slicer = await viewer.GetBlockingSlicerDataAsync(Charts, start, end, cancellationToken: ct);

        Assert.Multiple(
            () => Assert.Equal(BlockingCountsPerDatabaseLiveTests.ExpectedSharedTrend(edition), trend.Select(p => $"{(p.Time - minute).TotalMinutes:0}|{p.Count}")),
            () => Assert.Equal(BlockingCountsPerDatabaseLiveTests.ExpectedSharedStats(edition), stats.Select(p =>
                $"{(p.Time - minute).TotalMinutes:0}|{p.EventCount}|{p.TotalDurationMs}|{p.MaxDurationMs}|{p.AvgDurationMs:0.##}")),
            /* minute | sessions | seconds | blockers | blocked | databases */
            () => Assert.Equal(
                ["0|3|39|4|2|1", edition == 5 ? "1|2|4|2|2|2" : "1|1|2|1|1|2", "2|4|2|2|1|1"],
                slicer.Select(b => $"{(b.BucketTime - minute).TotalMinutes:0}|{b.SessionCount}|{b.TotalCpu:0.##}|{b.TotalElapsed}|{b.TotalReads}|{b.TotalLogicalReads}")));
    });
}
