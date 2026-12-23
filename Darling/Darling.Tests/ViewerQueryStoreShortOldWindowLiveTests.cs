/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.QueryStoreShortOldWindowLiveTests;

namespace Darling.Tests;

/// <summary>
/// #12998: the Viewer's Query Store grid, its history window, its slicer and its comparison baseline keep their answer for a short window raw has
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

    /// <summary>A custom range raw still holds keeps its literal end, so it reads raw however long it is.</summary>
    [Fact]
    public async Task Grid_ReadsRaw_ForARecentCustomRangeOverItsMinimumWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        var (start, end) = (S.AddDays(3), S.AddDays(3).AddHours(18));
        await WriteAsync(rig, 8, start.AddHours(1), ct);

        var open = await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, start, end, literalEndUtc: null, cancellationToken: ct);
        Assert.True(open.Plan is not null, "the table must be able to answer, or this shows nothing");

        var custom = await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, start, end, literalEndUtc: end, cancellationToken: ct);
        Assert.Null(custom.Plan);
        Assert.Equal(8, Assert.Single(custom.Rows).QueryId);
    }

    /// <summary>The history window's two tiers: raw lists every snapshot while it holds the range, then the table lists each interval's newest.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task History_KeepsAShortRange_AfterRawDropsIt(bool timescale)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: timescale);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        await WriteAsync(rig, 4, S.AddHours(3), ct);
        await WriteAsync(rig, 4, S.AddHours(3), ct, collectedAfterMinutes: 20, executions: 9);

        /* A plain store cannot say what raw still holds, so its old range asks the table from the start. */
        var before = await viewer.GetQueryStoreHistoryAsync(ServerId, "qsA", 4, S, End, ct);
        Assert.Equal(timescale ? [3L, 9L] : [9L], before.Select(r => r.ExecutionCount));
        await DropDaySFromRawAsync(rig, ct);

        var after = Assert.Single(await viewer.GetQueryStoreHistoryAsync(ServerId, "qsA", 4, S, End, ct));
        Assert.Equal(9, after.ExecutionCount);
        Assert.Equal(JsonSerializer.Serialize(before[^1]), JsonSerializer.Serialize(after));
    }

    [Fact]
    public async Task History_ReadsRaw_ForALiveRange_ThoughTheTableHoldsItToo()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        var at = S.AddDays(3).AddHours(1);
        await WriteAsync(rig, 4, at, ct);
        await WriteAsync(rig, 4, at, ct, collectedAfterMinutes: 20, executions: 9);

        var rows = await viewer.GetQueryStoreHistoryAsync(ServerId, "qsA", 4, S.AddDays(3), S.AddDays(5), ct);
        Assert.Equal([3L, 9L], rows.Select(r => r.ExecutionCount));
    }

    /// <summary>The table tier places an interval by its start, as the grid does, so one collected after the range's end is in both.</summary>
    [Fact]
    public async Task History_HasTheGridsExecutions_ForEveryQueryTheGridListsFromTheTable()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        await WriteAsync(rig, 5, End.AddMinutes(-5), ct);
        await DropDaySFromRawAsync(rig, ct);

        var grid = await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, S, End, literalEndUtc: End, cancellationToken: ct);
        Assert.Equal([1L, 2L, 5L], grid.Rows.Select(r => r.QueryId).Order());
        foreach (var row in grid.Rows)
        {
            var history = await viewer.GetQueryStoreHistoryAsync(ServerId, row.DatabaseName, row.QueryId, S, End, ct);
            Assert.Equal(row.TotalExecutions, ViewerQueryStoreHistoryRow.TotalExecutions(history));
        }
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
