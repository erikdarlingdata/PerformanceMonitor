/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10098 against a REAL TimescaleDB: the Viewer's Daily Summary asks for the floors of four views only
/// (<see cref="TimescaleSupport.DailySummaryFloorViews"/>) and leaves the other cold views to the store's background drain, so its
/// first answer is pending for an all-views caller and complete for the Daily Summary. The Viewer keeps that answer for its
/// re-probe interval, so a second open of the same tab reads no catalog again, as it did when every view was measured inline. The
/// answer is the same object on the second open, which is how these tests see that nothing was probed, with no clock and no
/// statement counting. An answer made for the Daily Summary is never handed to a caller that reads every view.
///
/// <para><b>#1776 own-store</b>: every test mints its own scratch database through <see cref="ScratchPostgres"/> and works only
/// inside it, so it never races the shared store.</para>
/// </summary>
public sealed class ViewerDailySummarySecondOpenLiveTests
{
    [Fact]
    public async Task TheSecondOpen_AfterAFirstThatLeftOtherViewsWithTheDrain_IsServedTheFirstAnswer_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10098 Viewer second open test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await DailySummaryColdFloorProbeLiveTests.SeedAsync(scratch.ConnectionString, ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var scope = TimescaleSupport.DailySummaryFloorViews;

            var first = await viewer.GetRollupAvailabilityAsync(scope, ct);
            Assert.True(first.Coverage.FloorsPending, "the views the Daily Summary does not read are with the drain");
            Assert.NotNull(first.Coverage.FloorOf(TimescaleSupport.QueryStatsDailyView));

            var second = await viewer.GetRollupAvailabilityAsync(scope, ct);
            Assert.True(
                ReferenceEquals(first.Coverage, second.Coverage),
                "the second open probed again: its answer is not the first open's, which held every floor the Daily Summary reads");

            await TimescaleSupport.RollupFloorDrainFor(dataSource);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AnAnswerMadeForTheDailySummary_IsNeverHandedToACallerThatReadsEveryView_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10098 Viewer second open test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await DailySummaryColdFloorProbeLiveTests.SeedAsync(scratch.ConnectionString, ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);

            var dailySummary = await viewer.GetRollupAvailabilityAsync(TimescaleSupport.DailySummaryFloorViews, ct);
            Assert.True(dailySummary.Coverage.FloorsPending, "the views the Daily Summary does not read are with the drain");

            var everyView = await viewer.GetRollupAvailabilityAsync(ct);
            Assert.False(
                ReferenceEquals(dailySummary.Coverage, everyView.Coverage),
                "a caller that reads every view got the answer made for the Daily Summary, which leaves other floors to the drain");

            await TimescaleSupport.RollupFloorDrainFor(dataSource);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AnAnswerThatMeasuredEveryView_ServesTheNextDailySummaryOpen_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10098 Viewer second open test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await DailySummaryColdFloorProbeLiveTests.SeedAsync(scratch.ConnectionString, ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);

            var everyView = await viewer.GetRollupAvailabilityAsync(ct);
            Assert.False(everyView.Coverage.FloorsPending, "a fresh store: every view was measured on the call");

            var dailySummary = await viewer.GetRollupAvailabilityAsync(TimescaleSupport.DailySummaryFloorViews, ct);
            Assert.True(
                ReferenceEquals(everyView.Coverage, dailySummary.Coverage),
                "the Daily Summary probed again though the every-view answer held every floor it reads");

            await TimescaleSupport.RollupFloorDrainFor(dataSource);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
        }
    }
}
