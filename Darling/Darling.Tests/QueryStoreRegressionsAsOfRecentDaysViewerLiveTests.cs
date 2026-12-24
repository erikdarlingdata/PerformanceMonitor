/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11220: the Viewer's regressions read takes whole blocks as the MCP read does, with its own parameter numbers ($13 on the baseline form, $17 on the recent-days form).
/// It lives apart from <see cref="QueryStoreRegressionsAsOfRecentDaysLiveTests"/>, whose rig it reuses, because a test file that names the Viewer is left out of the Linux
/// build, and that class's MCP tests stay in it.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each test creates and drops its own database through
   ScratchPostgres. It shares the gap-cache collection with the other regressions table tests, because the gate's cadence check
   reads a process-wide cache. */
[Collection("gap-cache-serial")]
public sealed class QueryStoreRegressionsAsOfRecentDaysViewerLiveTests
{
    private static readonly JsonSerializerOptions RowJson = new() { NumberHandling = JsonNumberHandling.AllowNamedFloatingPointLiterals };

    private static string Iso(DateOnly day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    /// <summary>Every property of a Viewer row, so two answers are the same row for row.</summary>
    private static string Describe(ViewerQueryStoreRegressionRow row) => JsonSerializer.Serialize(row, RowJson);

    /// <summary>The Viewer's table read over the rig's window, which ends at <paramref name="end"/>. A read that fell back to raw is named here, so no later assertion compares a raw answer.</summary>
    private static async Task<ViewerQueryStoreRegressionsRead> ReadViewerAsync(
        ViewerDataService viewer, QueryStoreRegressionsAsOfRecentDaysLiveTests.Rig rig, DateTime end, CancellationToken ct)
    {
        var read = await viewer.GetQueryStoreRegressionsWithScopeAsync(QueryStoreRegressionsAsOfRecentDaysLiveTests.ServerId, rig.WindowStart, end, [QueryStoreRegressionsAsOfRecentDaysLiveTests.Db], cancellationToken: ct);
        Assert.Equal("interval_table", read.Source);
        return read;
    }

    /// <summary>
    /// #11220: the Viewer's block parameters are the ones its statement names. The read ends at the real clock, past the store's <c>applied_through</c>, so its recent arm reads whole days
    /// (a read with no fixed end is not anchored, and an end before <c>applied_through</c> would leave the recent arm no day). Each arm then takes a whole aligned block, and the read answers
    /// from the block rows: raising one block row of an arm by 1000 executions raises that arm's count for the plan by exactly 1000, which a quiet fall back to the raw read (it reads
    /// the days) would not. With every stamp removed the same read answers row for row as it did before the raise, because the raised rows sit only in the block table.
    /// </summary>
    [Fact]
    public async Task TheViewersRead_ReadsTheBlockRowOfEachArm_AndAnswersAsTheReadWithNoBlocksDoes()
    {
        var ct = TestContext.Current.CancellationToken;
        const int serverId = QueryStoreRegressionsAsOfRecentDaysLiveTests.ServerId;
        const long regressQuery = QueryStoreRegressionsAsOfRecentDaysLiveTests.RegressQuery;
        await using var rig = await QueryStoreRegressionsAsOfRecentDaysLiveTests.StartAsync(ct, blockAligned: true);
        var end = DateTime.SpecifyKind(DateTime.UtcNow.AddSeconds(1), DateTimeKind.Unspecified);
        var windowBlock = DateOnly.FromDateTime(rig.WindowStart);
        var runBlock = windowBlock.AddDays(-PlanRegressionBlock.BlockDays);

        /* The plan the Viewer's table read resolves (QueryStoreRegressionBaseline.ResolveSpansAsync and ResolveAsync over the gate's plan, as ViewerDataService does). */
        var wide = await QueryStoreIntervalWide.ResolveReadAsync(
            rig.Connection, serverId, rig.BaselineStart, end, null, QueryStoreIntervalWide.GridWideMinWindow, 60, null, QueryStoreIntervalWide.LegacyRows.Allow, ct);
        Assert.True(wide.UseTable, "the interval table's gate serves the Viewer's window");
        QueryStoreRegressionBaseline.Plan plan;
        await using (var transaction = await rig.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct))
        {
            var spans = await QueryStoreRegressionBaseline.ResolveSpansAsync(rig.Connection, transaction, serverId, rig.BaselineStart, wide, 60, null, ct);
            plan = await QueryStoreRegressionBaseline.ResolveAsync(
                rig.Connection, transaction, serverId, spans.RegularStart, rig.WindowStart, 60, null, ct, windowEnd: end, spans: spans, takeBlocks: true);
            await transaction.RollbackAsync(ct);
        }

        Assert.True(QueryStoreRegressionBaseline.ReadsRecentDays(plan), "the end is at or after applied_through, so the recent arm reads whole days");
        Assert.True(QueryStoreRegressionBaseline.TakesRunBlocks(plan), "the baseline arm takes a whole aligned block");
        Assert.True(QueryStoreRegressionBaseline.TakesRecentBlocks(plan), "the recent arm takes a whole aligned block");
        Assert.Contains(runBlock, plan.RunBlocks);
        Assert.Contains(windowBlock, plan.RecentBlocks);

        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        var before = await ReadViewerAsync(viewer, rig, end, ct);
        var regress = Assert.Single(before.Rows, r => r.QueryId == regressQuery);

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            $"UPDATE collect.plan_regression_block SET execs = execs + 1000 WHERE server_id = @server_id AND query_id = {regressQuery} AND block_start = DATE '{Iso(runBlock)}'", null, ct);
        var afterRun = Assert.Single((await ReadViewerAsync(viewer, rig, end, ct)).Rows, r => r.QueryId == regressQuery);
        Assert.Equal(regress.BaselineExecCount + 1000, afterRun.BaselineExecCount);
        Assert.Equal(regress.RecentExecCount, afterRun.RecentExecCount);

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            $"UPDATE collect.plan_regression_block SET execs = execs + 1000 WHERE server_id = @server_id AND query_id = {regressQuery} AND block_start = DATE '{Iso(windowBlock)}'", null, ct);
        var afterRecent = Assert.Single((await ReadViewerAsync(viewer, rig, end, ct)).Rows, r => r.QueryId == regressQuery);
        Assert.Equal(regress.BaselineExecCount + 1000, afterRecent.BaselineExecCount);
        Assert.Equal(regress.RecentExecCount + 1000, afterRecent.RecentExecCount);

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            "DELETE FROM collect.plan_regression_block_built WHERE server_id = @server_id", null, ct);
        var without = await ReadViewerAsync(viewer, rig, end, ct);
        Assert.Equal(before.Rows.Select(Describe), without.Rows.Select(Describe));
    }

    /// <summary>
    /// #13005: over an old custom range the Viewer reads the as-of form get_query_store_regressions reads, and answers row for row as it does: with recent days from the
    /// totals, with the first partial day cut from its whole build, and with whole blocks. Each shape adds parameters whose numbers differ between the two statements.
    /// </summary>
    [Theory]
    [InlineData("recent days")]
    [InlineData("first day cut")]
    [InlineData("whole blocks")]
    public async Task TheViewersOldCustomRange_AnswersAsTheMcpAsOfReadDoes(string shape)
    {
        var ct = TestContext.Current.CancellationToken;
        const int serverId = QueryStoreRegressionsAsOfRecentDaysLiveTests.ServerId;
        await using var rig = await QueryStoreRegressionsAsOfRecentDaysLiveTests.StartAsync(
            ct, asOfTimeOfDay: shape == "first day cut" ? new TimeSpan(10, 0, 0) : null, blockAligned: shape == "whole blocks");
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);

        var mcp = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            rig.Postgres, serverId, rig.WindowStart, rig.AsOf, DatabaseFilter.All, 50, rig.BaselineStart, null, ct);
        var grid = await viewer.GetQueryStoreRegressionsWithScopeAsync(serverId, rig.WindowStart, rig.AsOf, literalEndUtc: rig.AsOf, cancellationToken: ct);

        Assert.Equal("interval_table", mcp.Source);
        Assert.Equal("interval_table", grid.Source);
        Assert.NotEmpty(mcp.Rows);
        Assert.Equal(
            mcp.Rows.Select(r => (r.DatabaseName, r.QueryId, r.BaselineExecCount, r.RecentExecCount, r.BaselineCpuMs, r.RecentCpuMs, r.RegressionReason)),
            grid.Rows.Select(r => (r.DatabaseName, r.QueryId, r.BaselineExecCount, r.RecentExecCount, r.BaselineCpuMs, r.RecentCpuMs, r.RegressionReason)));
    }
}
