/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes a continuous aggregate and deletes raw rows. */
/// <summary>
/// #11483: a fresh process measures the io hourly rollup's floor inline on its first coverage probe, and a High Impact read routes to
/// the hourly statement only when that floor is known. A measure that runs into its statement timeout (contention with the Viewer's
/// warm-up probe, a refresh job, a busy store) is retried by the very next probe, so the read after it takes the hourly route and not
/// the raw statement. A run of timeouts backs off like any other failure.
///
/// <para>The failure is injected through the inline and drain hooks, which are awaited with each view's name just before its
/// measure, so no timer is read and no statement text is matched. Tests that read a backoff pass their own clock to the probe.</para>
/// </summary>
public sealed class FinOpsHighImpactColdFloorRouteLiveTests
{
    private const int ServerId = -1148301;
    private const string ServerName = "a11483-cold-floor-route";
    private const string IoView = TimescaleSupport.QueryStatsIoHourlyView;

    /// <summary>What Npgsql throws for a statement that ran into its client command timeout.</summary>
    private static NpgsqlException StatementTimeout() => new("the floor statement ran into its command timeout", new TimeoutException());

    /// <summary>
    /// The delay before a view's next try, by how many measures in a row failed and whether the last one timed out. A first timeout
    /// is due at once, and a run of them is never retried on every probe: each waits, and none waits longer than the reuse bound.
    /// Every other failure keeps the schedule it always had.
    /// </summary>
    [Fact]
    public void AFirstTimeoutIsDueAtOnce_ARunOfThemBacksOff_AndAnyOtherFailureKeepsItsSchedule()
    {
        Assert.Equal(TimeSpan.Zero, TimescaleSupport.RollupFloorRetryDelayFor(1, timedOut: true));
        for (var failures = 1; failures <= 12; failures++)
        {
            Assert.Equal(TimescaleSupport.RollupFloorRetryDelay(failures), TimescaleSupport.RollupFloorRetryDelayFor(failures, timedOut: false));

            var afterTimeout = TimescaleSupport.RollupFloorRetryDelayFor(failures, timedOut: true);
            Assert.True(afterTimeout <= TimescaleSupport.RollupFloorRetryDelay(failures),
                $"{failures} failures in a row: a timeout waited {afterTimeout}, longer than any other failure's {TimescaleSupport.RollupFloorRetryDelay(failures)}");
            Assert.True(afterTimeout <= TimescaleSupport.RollupFloorMaxReuse, $"{failures} failures in a row waited {afterTimeout}, past the reuse bound");
            if (failures >= 2)
            {
                Assert.True(afterTimeout > TimeSpan.Zero, $"{failures} timeouts in a row are retried by every probe");
            }
        }
    }

    /// <summary>
    /// The first High Impact read of a process whose io hourly floor measure ran into its statement timeout reads the raw statement,
    /// which holds only the days before raw retention. The next read, on a new data source (a new Viewer window), takes the hourly
    /// route and returns the hash that only the rollup holds: the failed view was queued for its retry, and the retry has landed.
    /// </summary>
    [Fact]
    public Task AFloorMeasureThatTimesOutOnTheFirstRead_DoesNotKeepTheNextReadOffTheHourlyRoute() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAWeekAsync(connection, ct);

            await using var first = NpgsqlDataSource.Create(scratch.ConnectionString);
            var timeouts = 0;
            TimescaleSupport.UseRollupFloorInlineHook(first, (view, _) =>
            {
                if (view == IoView && Interlocked.Increment(ref timeouts) == 1)
                {
                    throw StatementTimeout();
                }

                return Task.CompletedTask;
            });

            var (firstRows, firstRoute) = await DarlingFinOpsHighImpactReader.ReadRoutedAsync(first, ServerId, 168, 60, ct, topN: 5);
            Assert.Equal(1, timeouts);
            Assert.True(firstRoute is null, "the io hourly floor was not measured, and the read still took the hourly route");
            Assert.DoesNotContain(firstRows, r => r.QueryHash == "0xWEEKOLD");

            await TimescaleSupport.RollupFloorDrainFor(first);
            TimescaleSupport.UseRollupFloorInlineHook(first, null);

            await using var second = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (rows, route) = await DarlingFinOpsHighImpactReader.ReadRoutedAsync(second, ServerId, 168, 60, ct, topN: 5);
            Assert.True(route is not null,
                "the io hourly floor measure timed out once on the first read, and the next read took the raw statement: the view is held for its retry");
            Assert.Equal(5_000m, rows.Single(r => r.QueryHash == "0xWEEKOLD").TotalCpuMs);
        });

    /// <summary>
    /// A floor measure that failed for any other reason keeps the guard: the answer names the view pending (the router reads no floor
    /// for it, so a read takes the raw statement), the view is not measured again until its retry is due, and then it is.
    /// </summary>
    [Fact]
    public Task AFloorMeasureThatFailsForAnotherReason_IsHeldUntilItsRetryIsDue_ThenMeasuredAgain() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAWeekAsync(connection, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var refusals = 0;
            TimescaleSupport.UseRollupFloorInlineHook(source, (view, _) =>
            {
                if (view == IoView && Interlocked.Increment(ref refusals) == 1)
                {
                    throw new InvalidOperationException("the store refused this view's measure");
                }

                return Task.CompletedTask;
            });

            var rollups = await TimescaleSupport.DetectRollupsAsync(source, ct);
            var t0 = DateTime.UtcNow;
            var failed = await TimescaleSupport.DetectRollupCoverageAsync(source, rollups, t0, ct);
            Assert.True(failed.FloorsPending, "the failed view has no floor, so the answer is pending and no caller caches it");
            Assert.Contains(IoView, failed.PendingViews);
            Assert.Null(failed.FloorOf(IoView));
            await TimescaleSupport.RollupFloorDrainFor(source);

            var held = await TimescaleSupport.DetectRollupCoverageAsync(source, rollups, t0.AddSeconds(30), ct);
            Assert.Contains(IoView, held.PendingViews);
            Assert.Null(held.FloorOf(IoView));
            Assert.Equal(1, refusals);

            var due = await TimescaleSupport.DetectRollupCoverageAsync(source, rollups, t0.AddMinutes(2), ct);
            Assert.DoesNotContain(IoView, due.PendingViews);
            Assert.NotNull(due.FloorOf(IoView));
        });

    /// <summary>
    /// Two statement timeouts in a row (the first probe's measure and the retry's) hold the view for a retry delay like any other
    /// repeated failure: the probe after them reads no floor for it, and the one after the delay measures it.
    /// </summary>
    [Fact]
    public Task ASecondTimeoutInARow_HoldsTheView_ThenItIsMeasuredAgain() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAWeekAsync(connection, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var inlineTimeouts = 0;
            TimescaleSupport.UseRollupFloorInlineHook(source, (view, _) =>
            {
                if (view == IoView && Interlocked.Increment(ref inlineTimeouts) == 1)
                {
                    throw StatementTimeout();
                }

                return Task.CompletedTask;
            });
            var drainTimeouts = 0;
            TimescaleSupport.UseRollupFloorDrainHook(source, (view, _) =>
            {
                if (view == IoView && Interlocked.Increment(ref drainTimeouts) == 1)
                {
                    throw StatementTimeout();
                }

                return Task.CompletedTask;
            });

            var rollups = await TimescaleSupport.DetectRollupsAsync(source, ct);
            var t0 = DateTime.UtcNow;
            var failed = await TimescaleSupport.DetectRollupCoverageAsync(source, rollups, t0, ct);
            Assert.Contains(IoView, failed.PendingViews);
            await TimescaleSupport.RollupFloorDrainFor(source);

            var held = await TimescaleSupport.DetectRollupCoverageAsync(source, rollups, t0.AddSeconds(30), ct);
            Assert.Contains(IoView, held.PendingViews);
            Assert.Null(held.FloorOf(IoView));
            Assert.Equal(1, inlineTimeouts);
            Assert.True(drainTimeouts <= 1, "the held view was queued again before its retry was due");

            var due = await TimescaleSupport.DetectRollupCoverageAsync(source, rollups, t0.AddMinutes(10), ct);
            await TimescaleSupport.RollupFloorDrainFor(source);
            Assert.DoesNotContain(IoView, due.PendingViews);
            Assert.NotNull(due.FloorOf(IoView));
        });

    // ---------------------------------------------------------------- plumbing

    /// <summary>Rows across the past week, io hourly materialized over them, and raw retention cut to 96 hours: a 168 hour read holds
    /// <c>0xWEEKOLD</c> only in the rollup.</summary>
    private static async Task SeedAWeekAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var now = DateTime.UtcNow;
        var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);

        /* #12225: a view whose oldest bucket sits exactly at its oldest chunk's range start takes its floor from the catalog, and the
           inline measure these tests inject into never runs. A chunk range starts at midnight, so when the clock is in the first hour of
           a day the bucket 169 hours back is that midnight and every test here failed (the run at 01:44 UTC did). The oldest row moves
           one hour older then, which is still before the 168 hour read window. */
        var oldest = hour.AddHours(-169);
        if (oldest.Hour == 0)
        {
            oldest = oldest.AddHours(-1);
        }

        await PlantAsync(connection, ct, oldest.AddMinutes(10), "0xBEFORE", 9, 9_000_000, 9_500_000, 90, 9, 111);
        await PlantAsync(connection, ct, hour.AddHours(-150).AddMinutes(10), "0xWEEKOLD", 7, 5_000_000, 5_500_000, 70, 7, 333);
        await PlantAsync(connection, ct, hour.AddHours(-30).AddMinutes(10), "0xYESTERDAY", 3, 2_000_000, 2_500_000, 30, 3, 444);
        await PlantAsync(connection, ct, hour.AddHours(-2).AddMinutes(10), "0xTODAY", 2, 1_000_000, 1_500_000, 20, 2, 0);

        await using (var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{IoView}'::regclass, $1::timestamp, $2::timestamp)", connection))
        {
            refresh.Parameters.AddWithValue(hour.AddHours(-172));
            refresh.Parameters.AddWithValue(hour.AddHours(-1));
            await refresh.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time < $2", ServerId, hour.AddHours(-96));
    }

    private static async Task PlantAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string hash, long exec, long cpuUs, long elapsedUs,
        long reads, long writes, long grantKb)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name,
                query_hash, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
                delta_logical_writes, max_grant_kb, sample_interval_seconds, last_execution_time)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, "Db1", hash, exec, cpuUs, elapsedUs, reads, writes, grantKb, 60, at);
    }

    /// <summary>Mints a scratch TimescaleDB store with the continuous aggregates and this class's server registered, and runs the body on it.</summary>
    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11483 cold floor route tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11483 cold floor route tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var bodySucceeded = false;
        try
        {
            await body(scratch, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }
}
