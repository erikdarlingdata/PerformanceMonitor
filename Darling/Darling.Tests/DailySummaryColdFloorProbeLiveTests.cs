/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10098 against a REAL TimescaleDB: the coverage probe a Daily Summary read runs measures on the calling thread only the floors
/// that statement reads (<see cref="TimescaleSupport.DailySummaryFloorViews"/>), queues nothing for the other cold views,
/// and every other caller still measures every cold view inline. The store holds populated query rollups, so a view the probe
/// measures has a real floor to find.
///
/// <para>The count is the views the calling thread measures: the inline hook is awaited with each view's name just before the
/// measure, so no timer is read and no statement text is matched.</para>
///
/// <para><b>#1776 own-store</b>: every test mints its own scratch database through <see cref="ScratchPostgres"/> and works only
/// inside it, so it never races the shared store.</para>
/// </summary>
public sealed class DailySummaryColdFloorProbeLiveTests
{
    private const int ServerId = -100981;
    private const string ServerName = "p10098-cold-floor-probe";
    private const string Db = "ColdFloorDb";

    private static readonly DateTime D0 = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    private sealed class Capture : ILogger
    {
        public readonly List<string> Lines = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (Lines)
            {
                Lines.Add(formatter(state, exception));
            }
        }

        public string[] Snapshot()
        {
            lock (Lines)
            {
                return Lines.ToArray();
            }
        }
    }

    /// <summary>A migrated TimescaleDB scratch store with the continuous aggregates built, six days of query_stats rows planted and
    /// the query and database rollups over them refreshed, so those views hold buckets and the rest of the 21 stay empty.</summary>
    internal static async Task SeedAsync(string connectionString, CancellationToken ct, string? leaveEmpty = null, bool refreshIo = true)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live cold floor probe test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        for (var i = 0; i < 6; i++)
        {
            var day = D0.AddDays(i);
            await PlantAsync(connection, day, "P10098Q1", 1000, 10, 3600, ct);
            await PlantAsync(connection, day.AddHours(1).AddMinutes(5), "P10098Q2", 2000, 20, 3600, ct);
        }

        var end = D0.AddDays(6);
        foreach (var view in new[]
        {
            TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView,
            TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIntervalDailyView,
            TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.QueryStatsIoDailyView,
            TimescaleSupport.QueryStatsDbHourlyView, TimescaleSupport.QueryStatsDbDailyView,
        })
        {
            if (string.Equals(view, leaveEmpty, StringComparison.Ordinal))
            {
                continue;
            }

            /* #11787: the io rollups are the ones a frozen store fills. A caller that needs the interval rollups to be what changes the
               routed read leaves them empty, as a store that has not been frozen holds them. */
            if (!refreshIo && (string.Equals(view, TimescaleSupport.QueryStatsIoHourlyView, StringComparison.Ordinal)
                || string.Equals(view, TimescaleSupport.QueryStatsIoDailyView, StringComparison.Ordinal)))
            {
                continue;
            }

            await RefreshAsync(connection, view, D0, end, ct);
        }
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantAsync(NpgsqlConnection connection, DateTime at, string hash, long workerUs, long executions, int intervalSeconds, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, $9, $10)", connection);
        insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
        insert.Parameters.AddWithValue(DarlingMcpTestData.TruncateToSeconds(at));
        insert.Parameters.AddWithValue(ServerId);
        insert.Parameters.AddWithValue(ServerName);
        insert.Parameters.AddWithValue(Db);
        insert.Parameters.AddWithValue(hash);
        insert.Parameters.AddWithValue("0x" + hash);
        insert.Parameters.AddWithValue(workerUs);
        insert.Parameters.AddWithValue(executions);
        insert.Parameters.AddWithValue(intervalSeconds);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static string[] MeasuredViews(Capture capture)
        => capture.Snapshot()
            .Where(line => line.Contains("measured from its data", StringComparison.Ordinal))
            .Select(line => line.Split(' ')[4])
            .ToArray();

    /// <summary>
    /// The routed read after a coverage change is the read it was before the interval passed, as it was when every view was
    /// measured inline and the gate cached the first answer. The first read leaves views the statement does not read cold, and
    /// its answer holds every floor the statement reads, so it is cached whole. A rollup that materializes after it,
    /// with the store gate forgotten in between (what a live class beside this one does), changes nothing the next read sees.
    /// A control probe that bypasses the gate sees the change, so the equality is not vacuous.
    /// </summary>
    [Fact]
    public async Task ACoverageChangeAfterTheFirstRead_IsNotSeenByTheNextRead_AsWhenEveryViewWasMeasuredInline_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10098 cached coverage test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(scratch.ConnectionString, ct, leaveEmpty: TimescaleSupport.QueryStatsIntervalDailyView, refreshIo: false);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var storeKey = DailySummaryRangeCache.StoreKeyFor(dataSource);
            var scope = TimescaleSupport.DailySummaryFloorViews;

            ComposeStoreAvailability.ResetStoreGatesForTests();
            var (_, first) = await ComposeStoreAvailability.GetMeasuredRollupsForStoreAsync(storeKey, dataSource, ct);
            Assert.True(first.FloorsPending, "the views the statement does not read are still cold");
            Assert.False(first.FloorsPendingFor(scope), "every floor the statement reads is measured");
            Assert.NotNull(first.FloorOf(TimescaleSupport.QueryStatsDailyView));
            Assert.Null(first.FloorOf(TimescaleSupport.QueryStatsIntervalDailyView));
            var routedBefore = DailySummarySql.RangeSqlFor(RetentionTier.Daily, first, D0);

            /* The successor daily materializes, then the gate is forgotten and the same read comes again. */
            await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
            {
                await connection.OpenAsync(ct);
                await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, D0, D0.AddDays(6), ct);
            }

            var control = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            Assert.NotNull(control.FloorOf(TimescaleSupport.QueryStatsIntervalDailyView));
            Assert.NotEqual(routedBefore, DailySummarySql.RangeSqlFor(RetentionTier.Daily, control, D0));

            ComposeStoreAvailability.ResetStoreGatesForTests();
            var (_, second) = await ComposeStoreAvailability.GetMeasuredRollupsForStoreAsync(storeKey, dataSource, ct);
            Assert.True(
                second.FloorOf(TimescaleSupport.QueryStatsIntervalDailyView) is null,
                $"the second read probed again and saw the successor daily from {second.FloorOf(TimescaleSupport.QueryStatsIntervalDailyView):O}: its answer differs from the first read's");
            Assert.Equal(routedBefore, DailySummarySql.RangeSqlFor(RetentionTier.Daily, second, D0));

            await TimescaleSupport.RollupFloorDrainFor(dataSource);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheDailySummaryProbe_MeasuresOnlyItsFloorsInline_AndQueuesNothingForTheOthers_AndTheNextAllViewsProbeMeasuresThemInline_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10098 cold floor probe test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(scratch.ConnectionString, ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var capture = new Capture();
            var inline = new ConcurrentQueue<string>();
            var drainReached = new ConcurrentQueue<string>();
            TimescaleSupport.UseRollupFloorLogger(dataSource, capture);
            TimescaleSupport.UseRollupFloorInlineHook(dataSource, (view, _) =>
            {
                inline.Enqueue(view);
                return Task.CompletedTask;
            });
            TimescaleSupport.UseRollupFloorDrainHook(dataSource, (view, _) =>
            {
                drainReached.Enqueue(view);
                return Task.CompletedTask;
            });

            var subset = TimescaleSupport.DailySummaryFloorViews.ToHashSet(StringComparer.Ordinal);
            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            Assert.True(
                rollups.QueryGrainHourly && rollups.QueryGrainDaily && rollups.QueryGrainIntervalHourly && rollups.QueryGrainIntervalDaily && rollups.DbGrainHourly,
                "the store holds the query and database rollups");

            var first = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, TimescaleSupport.DailySummaryFloorViews, ct);

            var outside = inline.Where(v => !subset.Contains(v)).ToArray();
            Assert.True(
                outside.Length == 0,
                $"the calling thread measured {inline.Count} views and {outside.Length} of them are outside the Daily Summary's floors: {string.Join(", ", outside)}");
            Assert.True(
                inline.Count == subset.Count && subset.SetEquals(inline),
                $"the calling thread measured {inline.Count} views inline, not the Daily Summary's floors: {string.Join(", ", inline)}");
            foreach (var view in subset)
            {
                Assert.NotNull(first.FloorOf(view));
            }

            /* The other views are cold and not read by the statement: the answer is pending, so no all-views caller caches it, and
               it names them, each one cold and not queued. */
            Assert.True(first.FloorsPending);
            Assert.False(first.FloorsPendingFor(TimescaleSupport.DailySummaryFloorViews), "the floors the Daily Summary reads are measured");
            Assert.NotEmpty(first.PendingViews);
            Assert.DoesNotContain(first.PendingViews, subset.Contains);

            await TimescaleSupport.RollupFloorDrainFor(dataSource);
            Assert.Empty(drainReached);
            var measuredAfterFirst = MeasuredViews(capture);
            Assert.True(
                subset.SetEquals(measuredAfterFirst),
                $"the store measured {string.Join(", ", measuredAfterFirst)}, not the Daily Summary's floors alone");

            /* The next all-views probe finds the others cold and not held, so it measures each on its own call. */
            var inlineAfterFirst = inline.Count;
            var second = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
            Assert.False(second.FloorsPending, $"the all-views probe left views without a floor: {string.Join(", ", second.PendingViews)}");
            Assert.Equal(subset.Count, inline.Count(subset.Contains));
            Assert.True(inline.Count > inlineAfterFirst, "the all-views probe measured the views the Daily Summary probe left cold");
            Assert.Contains(inline, v => !subset.Contains(v));
            Assert.Empty(drainReached);

            /* Every present view now holds its floor, so the Daily Summary probe again measures nothing. */
            var inlineAfterSecond = inline.Count;
            var third = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, TimescaleSupport.DailySummaryFloorViews, ct);
            Assert.False(third.FloorsPending);
            Assert.Equal(inlineAfterSecond, inline.Count);

            var measured = MeasuredViews(capture);
            Assert.Equal(measured.Length, measured.Distinct(StringComparer.Ordinal).Count());
            Assert.Contains(measured, v => !subset.Contains(v));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
        }
    }

    /// <summary>
    /// A coverage probe that reads the floors of a set leaves the cold views outside it exactly as it found them, so a caller that
    /// reads every view and probes next measures them inline and routes on a floor of every view. The background drain is held
    /// at its hook the whole time, so a view the Daily Summary probe had queued for it would be held, skipped by the all-views
    /// probe, and served no floor: the answer would be pending and the routed read would treat a materialized rollup as empty.
    /// </summary>
    [Fact]
    public async Task AnAllViewsProbe_AfterTheDailySummaryProbe_FindsNoViewHeldByTheDrain_AndHoldsEveryFloor_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10098 cold floor probe test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(scratch.ConnectionString, ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var drainReached = new ConcurrentQueue<string>();
            var holdDrain = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            TimescaleSupport.UseRollupFloorDrainHook(dataSource, async (view, hookCt) =>
            {
                drainReached.Enqueue(view);
                await holdDrain.Task.WaitAsync(hookCt);
            });

            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            RollupCoverage everyView;
            try
            {
                var scoped = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, TimescaleSupport.DailySummaryFloorViews, ct);
                Assert.True(scoped.FloorsPending, "the views the Daily Summary does not read are still cold");
                Assert.False(scoped.FloorsPendingFor(TimescaleSupport.DailySummaryFloorViews), "the floors the Daily Summary reads are measured");

                everyView = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
                Assert.False(
                    everyView.FloorsPending,
                    $"the all-views probe left {everyView.PendingViews.Count} views without a floor, held by the drain: {string.Join(", ", everyView.PendingViews)}");
                Assert.Empty(drainReached);
            }
            finally
            {
                holdDrain.TrySetResult();
            }

            await TimescaleSupport.RollupFloorDrainFor(dataSource);

            /* The control probe bypasses every gate and reads what the store's cache holds once the drain is idle. */
            var control = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
            Assert.False(control.FloorsPending);

            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            var compared = 0;
            foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
            {
                if (!rollups.Has(view))
                {
                    continue;
                }

                await using var oldest = new NpgsqlCommand($"SELECT min(bucket) FROM collect.{view}", connection);
                var stored = await oldest.ExecuteScalarAsync(ct);
                DateTime? truth = stored is DateTime at ? at : null;

                Assert.Equal(control.FloorOf(view), everyView.FloorOf(view));
                Assert.Equal(truth, everyView.FloorOf(view));
                compared++;
            }

            Assert.True(compared > TimescaleSupport.DailySummaryFloorViews.Count, "every present view was compared, not only the Daily Summary's");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
        }
    }

    [Fact]
    public async Task EveryOtherCaller_StillMeasuresEveryColdViewInline_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10098 cold floor probe test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(scratch.ConnectionString, ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var inline = new ConcurrentQueue<string>();
            TimescaleSupport.UseRollupFloorInlineHook(dataSource, (view, _) =>
            {
                inline.Enqueue(view);
                return Task.CompletedTask;
            });

            var subset = TimescaleSupport.DailySummaryFloorViews.ToHashSet(StringComparer.Ordinal);
            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);

            Assert.Contains(inline, v => !subset.Contains(v));
            Assert.False(coverage.FloorsPending, "every cold view was measured on the calling thread, so none is pending");
            foreach (var view in subset)
            {
                Assert.NotNull(coverage.FloorOf(view));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheColdViews_AreMeasuredFourAtATime_NeverMore_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10098 cold floor probe test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(scratch.ConnectionString, ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

            /* Every measure is held at the hook until the test lets it go, so the number in flight is the number the bound
               allows, read from counters and not from a clock. */
            var inFlight = 0;
            var maxInFlight = 0;
            var started = 0;
            using var release = new SemaphoreSlim(0);
            TimescaleSupport.UseRollupFloorInlineHook(dataSource, async (_, hookCt) =>
            {
                var now = Interlocked.Increment(ref inFlight);
                int seen;
                do
                {
                    seen = Volatile.Read(ref maxInFlight);
                }
                while (now > seen && Interlocked.CompareExchange(ref maxInFlight, now, seen) != seen);

                Interlocked.Increment(ref started);
                try
                {
                    await release.WaitAsync(hookCt);
                }
                finally
                {
                    Interlocked.Decrement(ref inFlight);
                }
            });

            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            var probe = TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);

            await TestWait.UntilAsync(() => Volatile.Read(ref started) >= TimescaleSupport.RollupColdMeasureParallelism, "the first measures to reach the hook", TimeSpan.FromSeconds(60), ct);
            Assert.Equal(TimescaleSupport.RollupColdMeasureParallelism, Volatile.Read(ref inFlight));
            Assert.False(probe.IsCompleted);

            release.Release(1000);
            var coverage = await probe;

            Assert.True(Volatile.Read(ref started) > TimescaleSupport.RollupColdMeasureParallelism, "more cold views than the bound, so the bound was exercised");
            Assert.Equal(TimescaleSupport.RollupColdMeasureParallelism, Volatile.Read(ref maxInFlight));
            Assert.False(coverage.FloorsPending, "every cold view was measured on the calling thread");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AColdViewThatFails_IsRecorded_AndTheOthersAreStillMeasured_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10098 cold floor probe test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(scratch.ConnectionString, ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

            var seenViews = new ConcurrentQueue<string>();
            string? failing = null;
            TimescaleSupport.UseRollupFloorInlineHook(dataSource, (view, _) =>
            {
                seenViews.Enqueue(view);
                if (Interlocked.CompareExchange(ref failing, view, null) is null)
                {
                    throw new InvalidOperationException("the store refused this view's measure");
                }

                return Task.CompletedTask;
            });

            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);

            Assert.NotNull(failing);
            Assert.True(seenViews.Count > 1, "the other cold views were still measured");
            Assert.True(coverage.FloorsPending, "the failed view has no floor yet, so the answer is pending and not cached");

            await TimescaleSupport.RollupFloorDrainFor(dataSource);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AViewTheStoreDoesNotHave_IsNeverMeasured_AndAViewWithAFloorIsNotMeasuredAgain_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10098 cold floor probe test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(scratch.ConnectionString, ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var inline = new ConcurrentQueue<string>();
            TimescaleSupport.UseRollupFloorInlineHook(dataSource, (view, _) =>
            {
                inline.Enqueue(view);
                return Task.CompletedTask;
            });

            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct) with { QueryGrainIntervalHourly = false };
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, TimescaleSupport.DailySummaryFloorViews, ct);
            Assert.DoesNotContain(TimescaleSupport.QueryStatsIntervalHourlyView, inline);
            Assert.Null(coverage.FloorOf(TimescaleSupport.QueryStatsIntervalHourlyView));

            /* A view whose floor the cache holds is not measured on the next probe: the inline count does not move. */
            var afterFirst = inline.Count;
            _ = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, TimescaleSupport.DailySummaryFloorViews, ct);
            Assert.Equal(afterFirst, inline.Count);

            await TimescaleSupport.RollupFloorDrainFor(dataSource);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
        }
    }
}
