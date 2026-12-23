/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.QueryStoreShortOldWindowLiveTests;

namespace Darling.Tests;

/// <summary>
/// #12998: the Viewer's Query Store grid, its slicer and its comparison baseline keep their answer for a short window raw has
/// dropped. A custom range's literal end is always before <c>applied_through</c> here, as on a server still being collected.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test works inside its own ScratchPostgres database. */
[Collection("gap-cache-serial")]
[Trait("Cost", "Slow")]
public sealed class ViewerQueryStoreShortOldWindowLiveTests
{
    private static readonly DateTime End = S.AddHours(6);

    [Theory]
    [InlineData(6)]
    [InlineData(18)]
    public async Task Grid_KeepsACustomRange_AfterRawDropsIt(int hours)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        async Task<(string[] Rows, bool FromTable)> ReadAsync()
        {
            var (rows, plan) = await viewer.GetQueryStoreTopQueriesWithReachAsync(
                ServerId, S, S.AddHours(hours), literalEndUtc: S.AddHours(hours), cancellationToken: ct);
            return (rows.Select(r => $"{r.DatabaseName}/{r.QueryId}/{r.PlanId}/{r.ExecutionTypeDesc}/{r.TotalExecutions}").OrderBy(k => k, StringComparer.Ordinal).ToArray(), plan is not null);
        }

        var before = await ReadAsync();
        Assert.NotEmpty(before.Rows);
        await DropDaySFromRawAsync(rig, ct);

        var after = await ReadAsync();
        Assert.True(after.FromTable);
        Assert.Equal(before.Rows, after.Rows);
    }

    [Fact]
    public async Task Slicer_KeepsAShortRange_AfterRawDropsIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        async Task<(DateTime, double, double)[]> ReadAsync() =>
            (await viewer.GetQueryStoreSlicerDataAsync(ServerId, S, End, cancellationToken: ct)).Select(b => (b.BucketTime, b.TotalCpu, b.TotalElapsed)).ToArray();

        var before = await ReadAsync();
        Assert.Contains(before, b => b.Item2 > 0);
        await DropDaySFromRawAsync(rig, ct);

        Assert.Equal(before, await ReadAsync());
    }

    [Fact]
    public async Task Comparison_KeepsAShortBaseline_AfterRawDropsIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        async Task<string[]> ReadAsync() =>
            (await viewer.GetQueryStoreComparisonAsync(ServerId, S.AddDays(5), S.AddDays(5).AddHours(6), S, End, cancellationToken: ct))
                .Select(r => $"{r.DatabaseName}/{r.QueryHash}/{r.BaselineExecutionCount}").OrderBy(k => k, StringComparer.Ordinal).ToArray();

        var before = await ReadAsync();
        Assert.NotEmpty(before);
        await DropDaySFromRawAsync(rig, ct);

        Assert.Equal(before, await ReadAsync());
    }
}
