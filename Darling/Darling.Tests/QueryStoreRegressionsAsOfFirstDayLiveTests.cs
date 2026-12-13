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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11358: an as-of read that starts its window inside a day reads that first partial day (D) from D's whole daily build less the rows the baseline's live ranges
/// already read for it, in place of D's interval rows, and builds its late set as a join. The statement with the cut and the same statement without it
/// (<see cref="QueryStoreRegressionBaseline.Plan.FirstDayCut"/> cleared) run on one seeded store and must return the same rows, column for column. The window starts at 10:30,
/// so the seed holds, on D, plans with a last execution on both sides of the start (the regression and the filler), a plan whose newest execution on D is before the start
/// (the late query's pre-end rows, which must not be listed as recent from D), and the late interval, whose table row was stored after the end.
/// Each guard that sends the read to the statement without the cut is checked: its plan carries no cut.
/// </summary>
[Collection("gap-cache-serial")]
public sealed class QueryStoreRegressionsAsOfFirstDayLiveTests
{
    private const int ServerId = QueryStoreRegressionsAsOfRecentDaysLiveTests.ServerId;
    private const int Limit = 500;
    private static readonly TimeSpan s_midMorning = TimeSpan.FromHours(10) + TimeSpan.FromMinutes(30);

    /// <summary>The plan an anchored table read resolves for the rig's window, ending at <paramref name="end"/> (the rig's end by default).</summary>
    private static async Task<QueryStoreRegressionBaseline.Plan> ResolveAsync(QueryStoreRegressionsAsOfRecentDaysLiveTests.Rig rig, CancellationToken ct, DateTime? end = null)
    {
        await using var transaction = await rig.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var plan = await QueryStoreRegressionBaseline.ResolveAsync(
            rig.Connection, transaction, ServerId, rig.BaselineStart, rig.WindowStart, 60, null, ct, windowEnd: end ?? rig.AsOf, anchored: true, takeBlocks: true);
        await transaction.RollbackAsync(ct);
        return plan;
    }

    /// <summary>One as-of statement for <paramref name="plan"/>, bound as the product binds it, over the rig's window.</summary>
    private static async Task<List<DarlingQueryStoreRegressionReader.RegressionRow>> ReadAsync(
        QueryStoreRegressionsAsOfRecentDaysLiveTests.Rig rig, QueryStoreRegressionBaseline.Plan plan, DateTime end, CancellationToken ct)
    {
        await using var transaction = await rig.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        await using var command = new NpgsqlCommand(DarlingQueryStoreRegressionReader.TableSqlFor(plan, splitAtEnd: true), rig.Connection, transaction);
        DarlingQueryStoreRegressionReader.AddParameters(command, ServerId, rig.WindowStart, end, DatabaseFilter.All, Limit, rig.BaselineStart, plan, rig.BaselineStart);
        List<DarlingQueryStoreRegressionReader.RegressionRow> rows;
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            rows = await DarlingQueryStoreRegressionReader.ReadRowsAsync(reader, ct);
        }

        await transaction.RollbackAsync(ct);
        return rows;
    }

    /// <summary>The statement with the cut and the same plan without it return the same rows, in the same order, every column.</summary>
    private static async Task AssertCutEqualsNoCutAsync(QueryStoreRegressionsAsOfRecentDaysLiveTests.Rig rig, QueryStoreRegressionBaseline.Plan plan, CancellationToken ct)
    {
        Assert.True(QueryStoreRegressionBaseline.CutsFirstDay(plan), "the plan takes the first-day cut");
        var withCut = await ReadAsync(rig, plan, rig.AsOf, ct);
        var withoutCut = await ReadAsync(rig, plan with { FirstDayCut = null }, rig.AsOf, ct);
        Assert.NotEmpty(withoutCut);
        Assert.Equal(withoutCut.Count, withCut.Count);
        for (var i = 0; i < withoutCut.Count; i++)
        {
            Assert.Equal(withoutCut[i], withCut[i]);
        }

        Assert.Contains(withCut, r => r.QueryId == QueryStoreRegressionsAsOfRecentDaysLiveTests.RegressQuery);
    }

    /// <summary>The cut takes D from its whole build and the answer is the one the live low range gave, on a server whose live floor is the whole margin.</summary>
    [Fact]
    public async Task TheFirstDayCut_AnswersAsTheLiveLowRangeDoes()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await QueryStoreRegressionsAsOfRecentDaysLiveTests.StartAsync(ct, asOfTimeOfDay: s_midMorning);
        var plan = await ResolveAsync(rig, ct);

        Assert.Equal(DateOnly.FromDateTime(rig.WindowStart), plan.FirstDayCut);
        Assert.Equal(plan.RecentDays[0], plan.FirstDayCut!.Value.AddDays(1));
        await AssertCutEqualsNoCutAsync(rig, plan, ct);

        /* The late interval's answer is its snapshot collected before the end, and the plan whose newest execution on D is before the window start adds no recent execution. */
        var rows = await ReadAsync(rig, plan, rig.AsOf, ct);
        var late = Assert.Single(rows, r => r.QueryId == 83);
        Assert.Equal(400, late.RecentExecCount);
    }

    /// <summary>On the UTC day grid the live low range is empty, and the answer is still the one the live low range gave.</summary>
    [Fact]
    public async Task TheFirstDayCut_OnTheUtcDayGrid_AnswersAsTheLiveLowRangeDoes()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await QueryStoreRegressionsAsOfRecentDaysLiveTests.StartAsync(ct, asOfTimeOfDay: s_midMorning);
        var plan = QueryStoreRegressionBaseline.WithMeasuredHighStart(await ResolveAsync(rig, ct), TimeSpan.FromHours(3), onUtcDayGrid: true);

        Assert.Equal(plan.RecentLowEnd, plan.FirstDayLowStart);
        await AssertCutEqualsNoCutAsync(rig, plan, ct);
    }

    /// <summary>With the live floor under the whole margin and off the grid, the low range keeps the rows that began shortly before the first recent midnight, and the answer is the same.</summary>
    [Fact]
    public async Task TheFirstDayCut_OffTheUtcDayGrid_AnswersAsTheLiveLowRangeDoes()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await QueryStoreRegressionsAsOfRecentDaysLiveTests.StartAsync(ct, asOfTimeOfDay: s_midMorning);
        var plan = QueryStoreRegressionBaseline.WithMeasuredHighStart(await ResolveAsync(rig, ct), TimeSpan.FromHours(3), onUtcDayGrid: false);

        Assert.Equal(plan.RecentLowEnd - TimeSpan.FromHours(3), plan.FirstDayLowStart);
        await AssertCutEqualsNoCutAsync(rig, plan, ct);
    }

    /// <summary>A window that starts at a UTC midnight has no partial first day: the plan takes no cut and reads as it did.</summary>
    [Fact]
    public async Task AWindowStartingAtAUtcMidnight_TakesNoCut()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await QueryStoreRegressionsAsOfRecentDaysLiveTests.StartAsync(ct, asOfTimeOfDay: TimeSpan.Zero);
        Assert.Equal(rig.WindowStart.Date, rig.WindowStart);

        var plan = await ResolveAsync(rig, ct);
        Assert.Null(plan.FirstDayCut);
        Assert.False(QueryStoreRegressionBaseline.CutsFirstDay(plan));
        Assert.NotEmpty(await ReadAsync(rig, plan, rig.AsOf, ct));
    }

    /// <summary>A first day whose build is no longer valid (a write moved its late_seq since) is read live, as before.</summary>
    [Fact]
    public async Task AFirstDayWhoseBuildIsStale_TakesNoCut()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await QueryStoreRegressionsAsOfRecentDaysLiveTests.StartAsync(ct, asOfTimeOfDay: s_midMorning);
        Assert.NotNull((await ResolveAsync(rig, ct)).FirstDayCut);

        var day = DateOnly.FromDateTime(rig.WindowStart).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            $"UPDATE collect.plan_regression_daily_built SET late_seq = late_seq + 1 WHERE server_id = @server_id AND day = DATE '{day}'", null, ct);

        var plan = await ResolveAsync(rig, ct);
        Assert.Null(plan.FirstDayCut);
        Assert.NotEmpty(await ReadAsync(rig, plan, rig.AsOf, ct));
    }

    /// <summary>
    /// A gap after the first day (the next day's build is stale) leaves the first recent day later than D + 1. A row that began on D and last ran on D + 1 is then in neither
    /// D's totals nor the cut's low range, so the plan takes no cut.
    /// </summary>
    [Fact]
    public async Task AGapAfterTheFirstDay_TakesNoCut()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await QueryStoreRegressionsAsOfRecentDaysLiveTests.StartAsync(ct, asOfTimeOfDay: s_midMorning);
        var next = DateOnly.FromDateTime(rig.WindowStart).AddDays(1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            $"UPDATE collect.plan_regression_daily_built SET late_seq = late_seq + 1 WHERE server_id = @server_id AND day = DATE '{next}'", null, ct);

        var plan = await ResolveAsync(rig, ct);
        Assert.Null(plan.FirstDayCut);
        Assert.NotEmpty(await ReadAsync(rig, plan, rig.AsOf, ct));
    }

    [Fact]
    public async Task ScratchExplain()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await QueryStoreRegressionsAsOfRecentDaysLiveTests.StartAsync(ct, asOfTimeOfDay: s_midMorning);
        var plan = await ResolveAsync(rig, ct);
        foreach (var (name, p) in new[] { ("cut", plan), ("old", plan with { FirstDayCut = null }) })
        {
            await using var transaction = await rig.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
            await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + DarlingQueryStoreRegressionReader.TableSqlFor(p, splitAtEnd: true), rig.Connection, transaction);
            DarlingQueryStoreRegressionReader.AddParameters(command, ServerId, rig.WindowStart, rig.AsOf, DatabaseFilter.All, Limit, rig.BaselineStart, p, rig.BaselineStart);
            var lines = new List<string>();
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    lines.Add(reader.GetString(0));
                }
            }

            await transaction.RollbackAsync(ct);
            System.IO.File.WriteAllLines("explain-" + name + ".txt", lines);
        }
    }

    /// <summary>A window that ends within the whole-day margin of D + 1 leaves D open at the end: the plan takes no cut (and no recent day).</summary>
    [Fact]
    public async Task AShortWindow_TakesNoCut()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await QueryStoreRegressionsAsOfRecentDaysLiveTests.StartAsync(ct, asOfTimeOfDay: s_midMorning);
        var shortEnd = DateOnly.FromDateTime(rig.WindowStart).AddDays(1).ToDateTime(TimeOnly.MinValue).AddHours(3);

        var plan = await ResolveAsync(rig, ct, shortEnd);
        Assert.Null(plan.FirstDayCut);
        Assert.False(QueryStoreRegressionBaseline.CutsFirstDay(plan));
    }
}
