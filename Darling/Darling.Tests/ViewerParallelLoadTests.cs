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
using System.Threading.Tasks;
using Darling.Tests;
using System.Windows;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: the one live fact mints its own scratch database through ScratchPostgres. */
/// <summary>#12862: the fleet Overview's independent reads start together, and PerfCast draws its projection before the plan risks.</summary>
public sealed class ViewerParallelLoadTests
{
    private static readonly DateTime AsOf = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private static TaskCompletionSource<T> Held<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Fact]
    public async Task WithTheTiersHeld_TheOtherTierAndTheTotalsHaveStarted_AndTheFleetReadHasNot()
    {
        var servers = new List<DarlingServer> { new(1, "a.invalid", "a", true, null) };
        var deadlock = Held<DeadlockRateThresholds>();
        var blocking = Held<BlockingBandThresholds>();
        var totals = Held<FleetTotals>();
        var started = new List<string>();
        var reads = new FleetOverviewLoad.Reads(
            () => { started.Add("deadlock"); return deadlock.Task; },
            () => { started.Add("blocking"); return blocking.Task; },
            (_, _, _) =>
            {
                started.Add("fleet");
                return Task.FromResult(new FleetOverviewLoad.FleetCards(new Dictionary<int, ServerSummaryItem>(), new HashSet<int>()));
            },
            [],
            (_, _, _) => Task.FromResult(new ServerSummaryItem()),
            () => { started.Add("totals"); return totals.Task; });
        FleetTotals? shown = null;

        var load = FleetOverviewLoad.RunAsync(servers, reads, false, null, _ => { }, t => shown = t);

        Assert.Equal(["deadlock", "blocking", "totals"], started);
        deadlock.SetResult(DeadlockRateThresholds.Default);
        blocking.SetException(new InvalidOperationException("tiers failed"));
        var answer = new FleetTotals();
        totals.SetResult(answer);
        await load;
        Assert.Equal("fleet", started[^1]);
        Assert.Same(answer, shown);
    }

    [Fact]
    public async Task AFailedTotalsRead_LeavesTheCardsDrawn()
    {
        var server = new DarlingServer(1, "a.invalid", "a", true, null);
        var card = new ServerSummaryItem { ServerId = 1, DisplayName = "a" };
        var reads = new FleetOverviewLoad.Reads(
            () => Task.FromResult(DeadlockRateThresholds.Default),
            () => Task.FromResult(BlockingBandThresholds.Default),
            (_, _, _) => Task.FromResult(new FleetOverviewLoad.FleetCards(new Dictionary<int, ServerSummaryItem> { [1] = card }, new HashSet<int>())),
            [],
            (_, _, _) => Task.FromResult(card),
            () => Task.FromException<FleetTotals>(new InvalidOperationException("totals failed")));
        var cards = new List<ServerSummaryItem>();
        var totalsCalls = new List<FleetTotals?>();

        await FleetOverviewLoad.RunAsync([server], reads, false, null, cards.AddRange, totalsCalls.Add);

        Assert.Same(card, Assert.Single(cards));
        Assert.Null(Assert.Single(totalsCalls));
    }

    [Fact]
    public async Task TheCollectorHealthRead_StartsWhileTheSummaryStatementsAreStillRunning()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the fleet summary live test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var healthStarted = Held<bool>();
            viewer.FleetHealthReadOverride = token =>
            {
                healthStarted.TrySetResult(true);
                return viewer.GetFleetCollectionHealthByServerAsync(token);
            };

            /* The CPU statement waits on this lock, so the twelve cannot finish until it is released. */
            var transaction = await connection.BeginTransactionAsync(ct);
            await using (var hold = new NpgsqlCommand("LOCK TABLE cpu_utilization_stats IN ACCESS EXCLUSIVE MODE", connection, transaction))
            {
                await hold.ExecuteNonQueryAsync(ct);
            }

            var summaries = viewer.GetServerSummariesAsync([new DarlingServer(1, "s1", "s1", true, null)], DateTime.UtcNow, null, ct);
            var first = await Task.WhenAny(healthStarted.Task, Task.Delay(TimeSpan.FromSeconds(8), ct));
            var summariesWaiting = !summaries.IsCompleted;
            await transaction.RollbackAsync(ct);
            await summaries;

            Assert.Same(healthStarted.Task, first);
            Assert.True(summariesWaiting);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static CpuProjection Projection()
    {
        var hours = Enumerable.Range(0, 24)
            .Select(i => new CpuProjectionHour(AsOf.AddHours(i), 40, 30, 35, 45, 30, 50))
            .ToList();
        var summary = new PerfCastSummary(
            new PerfCastSubject("server", "Sales"),
            52.5,
            new PerfCastLimit("cpu", 80, "percent of today's CPUs", "80% of today's 8 CPUs"),
            new PerfCastHeadroom(PerfCastHeadroomState.NotReached, "queries", null, 1, null, "Headroom sentence."),
            Array.Empty<PerfCastAssumption>(),
            false,
            null);
        return new CpuProjection(null, 8, 4, 1, 63, hours, Array.Empty<CpuCountChange>(), null, null, null, summary, true);
    }

    private static ViewerPerfCastRead Answer(Task<ViewerPerfCastPlanRisk> planRisk) =>
        new(ViewerPerfCastRead.Data, null, Projection(), PendingPlanRisk: planRisk);

    private static readonly DarlingServer[] Two =
    [
        new(5, "Sales", "Sales", true, null),
        new(6, "Stock", "Stock", true, null),
    ];

    [Fact]
    public void TheProjectionShows_WhilePlanRiskIsHeld_AndPlanRiskFillsIn()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var planRisk = Held<ViewerPerfCastPlanRisk>();
            var asked = false;
            tab.InitializeWith(Two, (query, _) =>
            {
                asked = query.PlanRiskLater;
                return Task.FromResult(Answer(planRisk.Task));
            });

            var load = tab.LoadProjectionAsync();

            Assert.True(asked);
            Assert.False(load.IsCompleted);
            Assert.NotEmpty(tab.LimitsDataGrid.Items);
            Assert.Contains(PerfCastTab.PlanRiskLoadingText, tab.PlanRiskNoteLine.Text, StringComparison.Ordinal);

            planRisk.SetResult(new ViewerPerfCastPlanRisk("unavailable", "Late sentence.", null));
            await load;

            Assert.Contains("Late sentence.", tab.PlanRiskNoteLine.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void APlanRiskReadThatThrows_ShowsItsError_AndKeepsTheProjection()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            tab.InitializeWith(Two, (_, _) => Task.FromResult(Answer(Task.FromException<ViewerPerfCastPlanRisk>(new InvalidOperationException("boom")))));

            await tab.LoadProjectionAsync();

            Assert.NotEmpty(tab.LimitsDataGrid.Items);
            Assert.Contains("The plan risk read failed", tab.PlanRiskNoteLine.Text, StringComparison.Ordinal);
            Assert.Equal(Visibility.Visible, tab.PlanRiskNoteLine.Visibility);
        });
    }

    [Fact]
    public void APlanRiskAnswerForTheOldServer_IsNotDrawn()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var old = Held<ViewerPerfCastPlanRisk>();
            var next = Held<ViewerPerfCastRead>();
            tab.InitializeWith(Two, (query, _) => query.Server.ServerId == 5 ? Task.FromResult(Answer(old.Task)) : next.Task);
            var first = tab.LoadProjectionAsync();

            tab.ServerComboBox.SelectedItem = Two[1];
            old.SetResult(new ViewerPerfCastPlanRisk("unavailable", "Old server sentence.", null));
            await first;

            Assert.DoesNotContain("Old server sentence.", tab.PlanRiskNoteLine.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void ANewRangeWhilePlanRiskRuns_SaysItStopped_AndDrawsNoOldAnswer()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var old = Held<ViewerPerfCastPlanRisk>();
            var next = Held<ViewerPerfCastRead>();
            var calls = 0;
            tab.InitializeWith(Two, (_, _) => ++calls == 1 ? Task.FromResult(Answer(old.Task)) : next.Task);
            var first = tab.LoadProjectionAsync();

            tab.LookbackComboBox.SelectedIndex = 0;
            Assert.Equal(2, calls);
            old.SetResult(new ViewerPerfCastPlanRisk("unavailable", "Old range sentence.", null));
            await first;

            Assert.Contains(PerfCastTab.PlanRiskStoppedText, tab.PlanRiskNoteLine.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("Old range sentence.", tab.PlanRiskNoteLine.Text, StringComparison.Ordinal);
        });
    }
}
