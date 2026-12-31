/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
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

/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres. */
/// <summary>#12862: the fleet Overview's independent reads start together, and PerfCast draws its projection before the plan risks.</summary>
public sealed class ViewerParallelLoadTests
{
    private static readonly DateTime AsOf = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private static TaskCompletionSource<T> Held<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Fact]
    public async Task WithTheTiersHeld_TheFleetReadHasStarted_AndItsCardsShowOnlyWithTheTiers()
    {
        var servers = new List<DarlingServer> { new(1, "a.invalid", "a", true, null) };
        var deadlock = Held<DeadlockRateThresholds>();
        var blocking = Held<BlockingBandThresholds>();
        var totals = Held<FleetTotals>();
        var started = new List<string>();
        var reads = new FleetOverviewLoad.Reads(
            () => { started.Add("deadlock"); return deadlock.Task; },
            () => { started.Add("blocking"); return blocking.Task; },
            async (_, deadlockRead, blockingRead) =>
            {
                started.Add("fleet");
                var card = new ServerSummaryItem { ServerId = 1, DisplayName = "a", DeadlockCount = 2, DeadlockWindow = TimeSpan.FromHours(1) };
                card.DeadlockRateThresholds = await deadlockRead;
                card.BlockingBandThresholds = await blockingRead;
                return new FleetOverviewLoad.FleetCards(new Dictionary<int, ServerSummaryItem> { [1] = card }, new HashSet<int>());
            },
            [],
            (_, _, _) => Task.FromResult(new ServerSummaryItem()),
            () => { started.Add("totals"); return totals.Task; });
        var painted = new List<ServerSummaryItem>();
        var cards = new List<ServerSummaryItem>();
        FleetTotals? shown = null;

        var load = FleetOverviewLoad.RunAsync(servers, reads, true, painted.AddRange, cards.AddRange, t => shown = t);

        Assert.Equal(["blocking", "deadlock", "fleet", "totals"], started.Order());
        Assert.All(painted, c => Assert.True(c.IsLoading));
        Assert.Empty(cards);

        /* Two deadlocks an hour are healthy on the shipped tiers and critical on these. The failed read gives the shipped blocking tiers. */
        deadlock.SetResult(new DeadlockRateThresholds(1, 1.5));
        blocking.SetException(new InvalidOperationException("tiers failed"));
        var answer = new FleetTotals();
        totals.SetResult(answer);
        await load;

        var card = Assert.Single(cards);
        Assert.Equal(HealthSeverity.Critical, card.DeadlockSeverity);
        Assert.Equal(BlockingBandThresholds.Default, card.BlockingBandThresholds);
        Assert.Same(answer, shown);
    }

    [Fact]
    public void ThePartsOfAPhase_NameTheSlowestThreeFirst_ThenEachWithItsStartAndEnd()
    {
        var text = ViewerLoadTimer.DescribeParts(
        [
            new("p", "quick", 5, 10),
            new("p", "slow", 0, 900, 300, Steps: "main 600"),
            new("p", "health", 10, 2000, null, "joined", "inputs 900, main 1000"),
            new("p", "middle", 100, 500),
        ]);

        Assert.Equal(
            "slowest health 1990 ms (inputs 900, main 1000), slow 900 ms, middle 400 ms; from-to quick 5-10, middle 100-500, slow 0-900 connection 300, health 10-2000 joined",
            text);
    }

    [Fact]
    public async Task TheFleetRead_BooksEachOfItsReads_AndWhereTheHealthAnswerCameFrom()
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

            async Task<string> LineAsync()
            {
                var timer = new ViewerLoadTimer(0);
                await timer.Track(
                    FleetOverviewLoad.FleetPhase, viewer.GetServerSummariesAsync([new DarlingServer(1, "s1", "s1", true, null)], DateTime.UtcNow, null, timer, ct));
                return timer.Finish("Overview")!;
            }

            var first = await LineAsync();
            foreach (var part in new[]
            {
                "scoped masters", "cpu", "pg cpu", "memory", "memory grants", "threads", "blocking", "deadlocks", "pg deadlocks", "last collection",
                "pg blocking", "availability groups", "server clocks", "collector health",
            })
            {
                Assert.Matches($@"(from-to|,) {part} \d+-\d+", first);
            }

            Assert.Matches(@" cpu \d+-\d+ connection \d+", first);
            Assert.Matches(@"collector health \d+-\d+ started here", first);
            Assert.Matches(@"collector health \d+-\d+ cached", await LineAsync());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#13938: a store without the run time table fails the health read's batch, and the statements read one by one give the same rows.</summary>
    [Fact]
    public async Task TheFleetHealthRead_GivesTheSameAnswer_WhenOneOfItsFirstStatementsFails()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the fleet health live test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            foreach (var server in new[] { 1, 2 })
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, server, "s" + server, ct);
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected)
VALUES ($1, $2, $3, 's', 'memory_clerks', 'SUCCESS', 20, 10)",
                    (long)server, DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-6), DateTimeKind.Unspecified), server);
            }

            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO config_collector_schedules (server_id, collector_name, frequency_minutes, retention_days, enabled)
VALUES (1, 'memory_clerks', 720, NULL, TRUE)");

            /* A viewer each time, because the answer is kept for 20 s. Server 1 has a schedule row, server 2 has none. */
            async Task<string[]> ReadAsync(string source)
            {
                await using var viewer = new ViewerDataService(scratch.ConnectionString);
                var (read, from) = viewer.StartFleetCollectionHealthRead(ct);
                var byServer = await read;
                Assert.Equal(source, from());
                return byServer.OrderBy(s => s.Key).SelectMany(s => s.Value.Select(r => $"{s.Key} {r.CollectorName} {r.EffectiveFrequencyMinutes} {r.HealthStatus}")).ToArray();
            }

            string[] expected = [$"1 memory_clerks 720 {CollectorHealthClassifier.Healthy}", $"2 memory_clerks 5 {CollectorHealthClassifier.Stale}"];
            Assert.Equal(expected, await ReadAsync("started here"));
            await DarlingMcpTestData.ExecAsync(connection, ct, "DROP TABLE config.config_collector_run_times CASCADE");
            Assert.Equal(expected, await ReadAsync("started here one by one"));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#13938: the trips of a first health read, and the same rows from a rollup with a missing hour, after a failed batch and without a
    /// rollup. One collector fails and recovers, one stops storing rows, so both follow-ups have something to ask.</summary>
    [Fact]
    public async Task TheFleetHealthRead_MakesFourTrips_AndItsRowsAreTheSameOnEveryPath()
    {
        var ct = TestContext.Current.CancellationToken;
        var store = await CollectionHealthAggregateTests.OpenStoreAsync(ct);
        Assert.SkipWhen(store is null, "Set DARLING_TEST_PG to a Postgres connection string with TimescaleDB to run the fleet health trip test.");
        var (scratch, connection, jobId) = store!.Value;
        await using var _s = scratch;
        await using var _c = connection;
        await DarlingMcpTestData.RegisterServerAsync(connection, 1, "s1", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER (), 1, 's1', c.name, (now() AT TIME ZONE 'UTC') - INTERVAL '2 minutes' - g * INTERVAL '1 hour', 1,
       CASE WHEN c.name = 'memory_clerks' AND g > 2 AND g % 2 = 0 THEN 'ERROR' ELSE 'SUCCESS' END,
       CASE WHEN c.name = 'query_snapshots' AND g < 96 THEN 0 ELSE 5 END
FROM (VALUES ('memory_clerks'), ('query_snapshots')) AS c(name)
CROSS JOIN generate_series(0, 140) AS g");
        await CollectionHealthAggregateTests.RunPolicyAsync(connection, jobId, ct);
        var threeDaysAgo = DateTime.UtcNow.AddMinutes(-2).AddDays(-3);
        await CollectionHealthAggregateTests.DeleteOneBucketAsync(connection, threeDaysAgo.Date.AddHours(threeDaysAgo.Hour), ct);

        var trips = 0;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Npgsql",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                if (!activity.DisplayName.StartsWith("CONNECT", StringComparison.Ordinal)
                    && activity.TagObjects.Any(t => t.Value is string value && value == scratch.DatabaseName))
                {
                    Interlocked.Increment(ref trips);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);

        /* A viewer each time, because the answer is kept for 20 s. */
        async Task<(string[] Rows, int Trips)> ReadAsync(string source)
        {
            Interlocked.Exchange(ref trips, 0);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var (read, from) = viewer.StartFleetCollectionHealthRead(ct);
            var byServer = await read;
            Assert.Equal(source, from());
            return (byServer[1].OrderBy(r => r.CollectorName, StringComparer.Ordinal)
                .Select(r => $"{r.CollectorName} {r.TotalRuns} {r.ErrorCount} {r.TrailingSuccessRuns} {r.ObservedQuietRuns} {r.HealthStatus}").ToArray(),
                Volatile.Read(ref trips));
        }

        var withHole = await ReadAsync("started here");
        Assert.StartsWith("query_snapshots 141 0 0 96 ", withHole.Rows[1], StringComparison.Ordinal);
        Assert.StartsWith("memory_clerks 141 69 3  ", withHole.Rows[0], StringComparison.Ordinal);

        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE config.config_collector_run_times RENAME TO run_times_away");
        Assert.Equal(withHole.Rows, (await ReadAsync("started here one by one")).Rows);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE config.run_times_away RENAME TO config_collector_run_times");

        await CollectionHealthAggregateTests.DropAggregateAsync(connection, ct);
        var withoutRollup = await ReadAsync("started here");
        Assert.Equal(withHole.Rows, withoutRollup.Rows);

        /* First statements, missing hours, main read, newest runs. Without a rollup no hour can be missing. */
        Assert.Equal((4, 3), (withHole.Trips, withoutRollup.Trips));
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
