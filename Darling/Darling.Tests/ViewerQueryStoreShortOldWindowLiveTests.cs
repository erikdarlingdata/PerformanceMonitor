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
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.QueryStoreShortOldWindowLiveTests;

namespace Darling.Tests;

/// <summary>
/// #12998, #13005: the Viewer's Query Store grid, its regressions, its history window, its slicer and its comparison baseline keep their answer for a short window raw has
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

    /// <summary>#13005: the regressions grid over a fixed old range. The baseline starts 7 days before the range, so the read reaches further back than it.</summary>
    [Theory]
    [InlineData(6)]
    [InlineData(18)]
    public async Task Regressions_KeepACustomRange_AfterRawDropsIt(int hours)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        await SetCoverageSinceAsync(rig, S.AddDays(-20), ct);
        await WriteAsync(rig, 6, S.AddDays(-2), ct, executions: 1000);
        await WriteAsync(rig, 6, S.AddHours(3), ct, executions: 1000, avgCpuUs: 4000, intervalId: 601);
        async Task<ViewerQueryStoreRegressionsRead> ReadAsync() =>
            await viewer.GetQueryStoreRegressionsWithScopeAsync(ServerId, S, S.AddHours(hours), literalEndUtc: S.AddHours(hours), cancellationToken: ct);

        /* Query 2 is a second row: its one failed run has none in the baseline. */
        var before = await ReadAsync();
        Assert.Equal([2L, 6L], before.Rows.Select(r => r.QueryId).Order());
        await DropDaySFromRawAsync(rig, ct);

        var after = await ReadAsync();
        Assert.Equal(JsonSerializer.Serialize(before.Rows), JsonSerializer.Serialize(after.Rows));
        Assert.Equal("interval_table", after.Source);
    }

    /// <summary>#13005: once raw has dropped the snapshot as of the range's end, the later one answers and the read counts it for the banner.</summary>
    [Fact]
    public async Task Regressions_CountTheIntervalsCollectedAfterTheRange()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        await SetCoverageSinceAsync(rig, S.AddDays(-20), ct);
        await WriteAsync(rig, 6, S.AddDays(-2), ct, executions: 1000);
        await WriteAsync(rig, 6, S.AddHours(5), ct, executions: 1000, avgCpuUs: 4000, intervalId: 601);
        await WriteAsync(rig, 6, S.AddHours(5), ct, collectedAfterMinutes: 90, executions: 1100, avgCpuUs: 4000, intervalId: 601);
        async Task<(long Executions, int AfterEnd, bool HasNote)> ReadAsync()
        {
            var read = await viewer.GetQueryStoreRegressionsWithScopeAsync(ServerId, S, End, literalEndUtc: End, cancellationToken: ct);
            var json = JsonSerializer.SerializeToElement(read);
            return (read.Rows.Single(r => r.QueryId == 6).RecentExecCount,
                json.TryGetProperty("AfterEndIntervals", out var count) ? count.GetInt32() : 0,
                json.TryGetProperty("AfterEndNote", out var note) && note.ValueKind == JsonValueKind.String);
        }

        Assert.Equal((1000L, 0, false), await ReadAsync());
        await DropDaySFromRawAsync(rig, ct);
        Assert.Equal((1100L, 1, true), await ReadAsync());
    }

    /// <summary>#13005: an answer with no regressed query has no row to carry the count, and the banner still says that a later snapshot answered.</summary>
    [Fact]
    public async Task Regressions_CountTheIntervalsCollectedAfterTheRange_WhenNoQueryRegressed()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        await SetCoverageSinceAsync(rig, S.AddDays(-20), ct);
        await WriteAsync(rig, 6, S.AddDays(-2), ct, executions: 1000);
        await WriteAsync(rig, 6, S.AddHours(5), ct, executions: 1000, intervalId: 601);
        await WriteAsync(rig, 6, S.AddHours(5), ct, collectedAfterMinutes: 90, executions: 1100, intervalId: 601);

        /* The range starts after query 2's failed run, which is a row of its own. */
        var start = S.AddHours(4);
        var held = await viewer.GetQueryStoreRegressionsWithScopeAsync(ServerId, start, End, literalEndUtc: End, cancellationToken: ct);
        Assert.Empty(held.Rows);
        Assert.Null(held.AfterEndNote);

        await DropDaySFromRawAsync(rig, ct);
        var later = await viewer.GetQueryStoreRegressionsWithScopeAsync(ServerId, start, End, literalEndUtc: End, cancellationToken: ct);
        Assert.Empty(later.Rows);
        Assert.Equal(1, later.AfterEndIntervals);
        Assert.NotNull(later.AfterEndNote);
    }

    /// <summary>#13005: resource use by tag prints the MCP section's sentence about the interval still being collected at a past window's end.</summary>
    [Fact]
    public async Task TagRollup_SaysHowAPastWindowCountsItsLastInterval()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);

        Assert.True((await viewer.GetQueryTagRollupDataAsync([ServerId], S, End, ct)).Notes.ContainsKey("query_store"));
        await SetAppliedThroughAsync(rig, End, ct);
        Assert.False((await viewer.GetQueryTagRollupDataAsync([ServerId], S, End, ct)).Notes.ContainsKey("query_store"));
    }

    /// <summary>#13005: the age is the range's own start's, so a recent range stays on raw though its baseline starts over 4 days back.</summary>
    [Fact]
    public async Task Regressions_ReadRaw_ForARecentCustomRange()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        await SetCoverageSinceAsync(rig, S.AddDays(-20), ct);
        var (start, end) = (S.AddDays(4).AddHours(12), S.AddDays(5).AddHours(6));
        await WriteAsync(rig, 6, S.AddDays(1).AddHours(2), ct, executions: 1000);
        await WriteAsync(rig, 6, start.AddHours(1), ct, executions: 1000, avgCpuUs: 4000, intervalId: 601);
        await WriteAsync(rig, 9, S.AddDays(5).AddHours(20), ct);

        var open = await viewer.GetQueryStoreRegressionsWithScopeAsync(ServerId, start, end, literalEndUtc: null, cancellationToken: ct);
        Assert.Equal("interval_table", open.Source);

        var custom = await viewer.GetQueryStoreRegressionsWithScopeAsync(ServerId, start, end, literalEndUtc: end, cancellationToken: ct);
        Assert.NotEqual("interval_table", custom.Source);
        Assert.Equal(6, Assert.Single(custom.Rows).QueryId);
    }

    /// <summary>A custom range raw still holds keeps its literal end, so it reads raw however long it is.</summary>
    [Fact]
    public async Task Grid_ReadsRaw_ForARecentCustomRangeOverItsMinimumWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        var (start, end) = (S.AddDays(4), S.AddDays(4).AddHours(18));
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

        var before = await viewer.GetQueryStoreHistoryAsync(ServerId, "qsA", 4, S, End, ct);
        Assert.Equal([3L, 9L], before.Select(r => r.ExecutionCount));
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

    /// <summary>#13010: a failed table read or source decision is the answer where raw holds none of the range. Raw answers where it holds any of it, and its start is named.</summary>
    [Theory]
    [InlineData(BrokenRead)]
    [InlineData(BrokenDecision)]
    [InlineData(BrokenConnection)]
    public async Task AFailedTableRead_ReachesTheCaller_OnlyWhereRawHoldsNoneOfTheRange(string fault)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(OneConnection(rig));
        await SetCoverageSinceAsync(rig, S.AddDays(-20), ct);
        await WriteAsync(rig, 6, S.AddDays(-2), ct, executions: 1000);
        await WriteAsync(rig, 6, S.AddHours(3), ct, executions: 1000, avgCpuUs: 4000, intervalId: 601);
        await ExecAsync(rig, fault, null, ct);
        var reads = new Dictionary<string, Func<DateTime, Task<string>>>
        {
            ["regressions"] = async end => Ids((await viewer.GetQueryStoreRegressionsWithScopeAsync(ServerId, S, end, literalEndUtc: end, cancellationToken: ct)).Rows.Select(r => r.QueryId)),
            ["grid"] = async end => Ids((await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, S, end, literalEndUtc: end, cancellationToken: ct)).Rows.Select(r => r.QueryId)),
            ["slicer"] = async end => (await viewer.GetQueryStoreSlicerDataAsync(ServerId, S, end, cancellationToken: ct)).Any(b => b.TotalCpu > 0).ToString(),
            ["history"] = async end => (await viewer.GetQueryStoreHistoryAsync(ServerId, "qsA", 1, S, end, ct)).Count.ToString(),
            ["comparison"] = async end => (await viewer.GetQueryStoreComparisonAsync(ServerId, S.AddDays(5), S.AddDays(5).AddHours(6), S, end, cancellationToken: ct))
                .Any(r => r.BaselineExecutionCount > 0).ToString(),
            ["trend"] = async end => (await viewer.GetQueryStoreDurationTrendAsync(ServerId, S.AddDays(-2), end, literalEndUtc: end, cancellationToken: ct)).Points.Count > 0 ? "True" : "False",
        };

        var held = await AnswersAsync(reads, End);
        /* ViewerQueryStoreRawStartLiveTests covers the comparison that raw answers: its rows need Windows. */
        Assert.Multiple(
            () => Assert.Equal("2,6", held["regressions"]),
            () => Assert.Equal("1,2,6", held["grid"]),
            () => Assert.Equal("1", held["history"]),
            () => Assert.DoesNotContain(held["comparison"], new[] { nameof(PostgresException), nameof(InvalidOperationException), nameof(NpgsqlException) }),
            () => Assert.Equal(("True", "True"), (held["slicer"], held["trend"])));

        await DropDaySFromRawAsync(rig, ct);
        Assert.All(await AnswersAsync(reads, End), answer => Assert.Equal((answer.Key, nameof(PostgresException)), (answer.Key, answer.Value)));

        /* Query 3, collected at S + 25 h 10 min, is all raw holds of the longer range. */
        var (partEnd, rawStart) = (S.AddHours(30), S.AddHours(25).AddMinutes(10));
        Assert.Equal("3", (await AnswersAsync(reads, partEnd))["grid"]);
        Assert.Equal(rawStart, await viewer.GetQueryStoreWindowFloorAsync(ServerId, S, partEnd, ct));
        Assert.Equal(rawStart, await viewer.GetQueryStoreRegressionsDataStartAsync(ServerId, S, partEnd, ct));
        var trend = await viewer.GetQueryStoreDurationTrendAsync(ServerId, S.AddDays(-2), partEnd, literalEndUtc: partEnd, cancellationToken: ct);
        Assert.Contains(ViewerTimeHelper.FormatForDisplay(rawStart, "yyyy-MM-dd HH:mm"), ViewerServerTab.DescribeQueryStoreTrendCoverage(trend), StringComparison.Ordinal);
    }

    /// <summary>#13010: the probe for where raw starts only words a note, so raw still answers when it fails.</summary>
    [Fact]
    public async Task History_IsAnswered_WhenTheProbeForRawsStartFails()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        async Task<int> RowsAsync() => (await viewer.GetQueryStoreHistoryAsync(ServerId, "qsA", 1, S, End, _ => { }, ct)).Count;
        Assert.Equal(1, await RowsAsync());

        /* The probe names the collect schema. The history read finds the table on the search path, in either schema. */
        await ExecAsync(rig, "ALTER TABLE collect.query_store_stats SET SCHEMA config", null, ct);
        await Assert.ThrowsAsync<PostgresException>(() => viewer.GetQueryStoreWindowFloorAsync(ServerId, S, End, ct));

        Assert.Equal(1, await RowsAsync());
    }

    /// <summary>#13062: the duration trend on a store with no hourly rollup draws the same points after raw drops the range.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Trend_KeepsAShortRange_AfterRawDropsIt(bool timescale)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: timescale);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        async Task<(DateTime, double)[]> ReadAsync() =>
            (await viewer.GetQueryStoreDurationTrendAsync(ServerId, S, End, literalEndUtc: End, cancellationToken: ct)).Points.Select(p => (p.CollectionTime, p.Value)).ToArray();

        var before = await ReadAsync();
        Assert.Equal([S.AddHours(1), S.AddHours(2)], before.Select(p => p.Item1));
        await DropDaySFromRawAsync(rig, ct);

        Assert.Equal(before, await ReadAsync());
    }

    /// <summary>#13950: the range's one interval was read only at its start, so it has no rate. The chart still counts it after raw drops the range.</summary>
    [Fact]
    public async Task Trend_KeepsTheCountOfPartlyReadPoints_AfterRawDropsTheRange()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        var (start, end) = (S.AddHours(3), S.AddHours(4));
        await WriteAsync(rig, 7, start, ct, collectedAfterMinutes: 0, lastRunAfterMinutes: 0);
        /* No run was logged in the pause: one that began in it would have read on from there. */
        await ExecAsync(rig, $"DELETE FROM collect.collection_log WHERE server_id = @server_id AND collection_time > '{start:s}'::timestamp AND collection_time <= @at", end.AddHours(3), ct);
        var hole = PerformanceMonitor.Collectors.QueryStoreBackfillState.EncodeHole(start.AddSeconds(30), end.AddHours(1));
        await ExecAsync(rig, $"INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (@server_id, '{PerformanceMonitor.Collectors.QueryStoreBackfillState.StateCollectorName}', '{PerformanceMonitor.Collectors.QueryStoreBackfillState.HoleKeyPrefix}qsA', '{hole}', @at)", end, ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        async Task<(int Drawn, int Partial)> ReadAsync()
        {
            var trend = await viewer.GetQueryStoreDurationTrendAsync(ServerId, start, end, literalEndUtc: end, cancellationToken: ct);
            return (trend.Points.Count, trend.PartialPoints);
        }

        Assert.Equal((0, 1), await ReadAsync());
        await DropDaySFromRawAsync(rig, ct);

        Assert.Equal((0, 1), await ReadAsync());
    }

    /// <summary>#13062: a table row with no interval start has no place in the trend, so where raw no longer holds the range the table does not answer.</summary>
    [Theory]
    [InlineData("")]
    [InlineData(", collection_time = @at")]
    public async Task Trend_LeavesTheTableAlone_WhenARowHasNoIntervalStart(string collectedLater)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, timescale: false);
        await DropDaySFromRawAsync(rig, ct);
        await ExecAsync(rig, $"UPDATE collect.query_store_interval_wide SET interval_start_time_utc = NULL{collectedLater} WHERE server_id = @server_id AND query_id = 1", End.AddHours(1), ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);

        var trend = await viewer.GetQueryStoreDurationTrendAsync(ServerId, S, End, literalEndUtc: End, cancellationToken: ct);

        Assert.False(trend.FromTable);
        Assert.Empty(trend.Points);
    }

    /// <summary>#13062: query 6's interval is collected in two hours, at 10 executions and then at 25. The hourly rollup counts it in both, and the chart says so.</summary>
    [Fact]
    public async Task Trend_FromTheHourlyRollup_SaysThatAnIntervalCountsInEachHour()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await WriteAsync(rig, 6, S.AddHours(3), ct, collectedAfterMinutes: 30, executions: 10);
        await WriteAsync(rig, 6, S.AddHours(3), ct, collectedAfterMinutes: 70, executions: 25);
        await ExecAsync(rig, "SELECT _timescaledb_functions.stop_background_workers()", null, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(rig.Connection, null, ct);
        foreach (var view in new[] { TimescaleSupport.QueryStoreStatsIntervalHourlyView, TimescaleSupport.QueryStoreStatsCorrectedHourlyView })
        {
            await ExecAsync(rig, $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, '{S.AddDays(-1):s}'::timestamp, '{S.AddDays(2):s}'::timestamp)", null, ct);
        }

        await DropDaySFromRawAsync(rig, ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);

        var trend = await viewer.GetQueryStoreDurationTrendAsync(ServerId, S, End, literalEndUtc: End, cancellationToken: ct);

        /* Queries 1 and 2 ran 3 times each. Every run takes 0.8 ms and every point covers an hour. */
        Assert.Equal((10 + 25 + 6) * 0.8, trend.Points.Sum(p => p.Value) * 3600, 6);
        Assert.True(trend.Route.UseRollup);
        Assert.Contains(ViewerServerTab.StraddlingIntervalNote, ViewerServerTab.DescribeQueryStoreTrendCoverage(trend), StringComparison.Ordinal);
        Assert.Contains(ViewerServerTab.StraddlingIntervalNote, ViewerServerTab.ShortTrendCoverage(trend, null), StringComparison.Ordinal);
    }

    /// <summary>#13117: the interval table's coverage begins inside the range and raw no longer holds it. The table answers from there, and the chart says where data begins.</summary>
    [Fact]
    public async Task Trend_ThatStartsBeforeTheTablesCoverage_SaysWhereDataBegins()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await DropDaySFromRawAsync(rig, ct);
        await SetCoverageSinceAsync(rig, S.AddHours(5), ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);

        var trend = await viewer.GetQueryStoreDurationTrendAsync(ServerId, S, S.AddHours(30), literalEndUtc: S.AddHours(30), cancellationToken: ct);

        Assert.True(trend.FromTable);
        Assert.NotEmpty(trend.Points);
        Assert.NotNull(trend.RawStartUtc);
        Assert.Contains("Data begins " + ViewerTimeHelper.FormatForDisplay(trend.RawStartUtc.Value, "yyyy-MM-dd HH:mm"), ViewerServerTab.DescribeQueryStoreTrendCoverage(trend), StringComparison.Ordinal);
    }

    /// <summary>#13117: with the hourly rollup present, the chart and the tool draw the same exact points once the interval totals hold the range.</summary>
    [Fact]
    public async Task Trend_FromTheIntervalTotals_CountsAnIntervalOnce_AndEqualsTheTools()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await QueryStoreTrendHourlyReadLiveTests.ArrangeRollupAndTotalsAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);

        var trend = await viewer.GetQueryStoreDurationTrendAsync(ServerId, S, End, literalEndUtc: End, cancellationToken: ct);

        Assert.True(trend.FromIntervalTotals);
        Assert.Equal((25 + 6) * 0.8, trend.Points.Sum(p => p.Value) * 3600, 6);
        foreach (var text in new[] { ViewerServerTab.DescribeQueryStoreTrendCoverage(trend), ViewerServerTab.ShortTrendCoverage(trend, null) })
        {
            Assert.DoesNotContain(ViewerServerTab.StraddlingIntervalNote, text, StringComparison.Ordinal);
            Assert.DoesNotContain("Data begins", text, StringComparison.Ordinal);
        }

        var tool = await QueryStoreTrendHourlyReadLiveTests.ToolAsync(rig.Postgres, "qs-short-old-window", 6, End, null, ct);
        Assert.Contains(tool.GetProperty("source").GetString()!, ViewerServerTab.DescribeQueryStoreTrendCoverage(trend), StringComparison.Ordinal);
        Assert.Equal(
            trend.Points.Select(p => Math.Round(p.Value, 6)),
            tool.GetProperty("trend").EnumerateArray().Select(p => Math.Round(p.GetProperty("value").GetDouble(), 6)));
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
