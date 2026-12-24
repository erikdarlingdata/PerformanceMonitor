/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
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
/// #11579: a coverage probe is built of parts, and a part that throws costs only its own answer. A view's cached ceiling is read
/// beside its floor, and a read that throws (a client command timeout, or any failure the watermark read does not absorb) leaves that
/// ceiling empty and nothing else: the probe still answers, so a first High Impact read still takes the hourly route. A cold store's
/// first probes (the Viewer's warm-up and its first read) measure each cold view once between them, however they interleave.
///
/// <para>The failure is injected through the ceiling hook and the interleaving is held by the inline and join hooks, which are awaited
/// with a view's name, so no timer is read and no statement text is matched.</para>
/// </summary>
public sealed class RollupCoverageProbePartsLiveTests
{
    private const int ServerId = -1157901;
    private const string ServerName = "a11579-probe-parts";
    private const string IoView = TimescaleSupport.QueryStatsIoHourlyView;

    /// <summary>What Npgsql throws for a statement that ran into its client command timeout.</summary>
    private static NpgsqlException StatementTimeout() => new("the ceiling statement ran into its command timeout", new TimeoutException());

    /// <summary>
    /// The io hourly view takes its floor from the chunk catalog (its oldest chunk holds a bucket at its range start). Its ceiling comes from
    /// the probe's one-statement watermark read, so the view's own ceiling read, which would time out here, is never sent (#11841). The
    /// probe answers, and the first High Impact read takes the hourly route and returns the hash that only the rollup holds.
    /// </summary>
    [Fact]
    public Task ACeilingReadThatThrowsBesideACatalogFloor_DoesNotKeepTheFirstReadOffTheHourlyRoute() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAWeekAsync(connection, aligned: true, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var measured = new ConcurrentBag<string>();
            var ceilingReads = new ConcurrentBag<string>();
            TimescaleSupport.UseRollupFloorInlineHook(source, (view, _) =>
            {
                measured.Add(view);
                return Task.CompletedTask;
            });
            TimescaleSupport.UseRollupFloorCeilingHook(source, (view, _) =>
            {
                ceilingReads.Add(view);
                throw StatementTimeout();
            });

            try
            {
                var (rows, route) = await DarlingFinOpsHighImpactReader.ReadRoutedAsync(source, ServerId, 168, 60, ct, topN: 5);

                Assert.DoesNotContain(IoView, ceilingReads);
                Assert.DoesNotContain(IoView, measured);
                Assert.True(route is not null,
                    "the first read took the raw statement: the io hourly floor was lost");
                Assert.Equal(5_000m, rows.Single(r => r.QueryHash == "0xWEEKOLD").TotalCpuMs);
            }
            finally
            {
                TimescaleSupport.UseRollupFloorInlineHook(source, null);
                TimescaleSupport.UseRollupFloorCeilingHook(source, null);
            }
        });

    /// <summary>
    /// #11846: the io hourly view takes its floor from the chunk catalog, the probe's one watermark statement does not answer for it (the
    /// drop seam), and the view's own ceiling read, which is the only one still sent for it, times out. The probe still answers with the
    /// floor: the view is not pending, it is not measured from its data, and it has no ceiling for that probe. The next probe, whose
    /// watermark answer is whole, serves the cached floor and the first read routed on it takes the hourly route.
    /// </summary>
    [Fact]
    public Task ACeilingReadThatThrowsForACatalogFloorTheWatermarkAnswerLacks_KeepsTheFloor_AndTheNextProbeTakesTheHourlyRoute() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAWeekAsync(connection, aligned: true, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var measured = new ConcurrentBag<string>();
            var ceilingReads = new ConcurrentBag<string>();
            TimescaleSupport.UseRollupFloorInlineHook(source, (view, _) =>
            {
                measured.Add(view);
                return Task.CompletedTask;
            });
            TimescaleSupport.UseRollupFloorWatermarkDropHook(source, view => view == IoView);
            TimescaleSupport.UseRollupFloorCeilingHook(source, (view, _) =>
            {
                ceilingReads.Add(view);
                throw StatementTimeout();
            });

            try
            {
                var rollups = await TimescaleSupport.DetectRollupsAsync(source, ct);
                var dropped = await TimescaleSupport.DetectRollupCoverageAsync(source, rollups, DateTime.UtcNow, ct);

                Assert.Contains(IoView, ceilingReads);
                Assert.DoesNotContain(IoView, measured);
                Assert.DoesNotContain(IoView, dropped.PendingViews);
                var floor = dropped.FloorOf(IoView);
                Assert.NotNull(floor);
                Assert.Null(dropped.CeilingOf(IoView));

                TimescaleSupport.UseRollupFloorWatermarkDropHook(source, null);
                TimescaleSupport.UseRollupFloorCeilingHook(source, null);
                var whole = await TimescaleSupport.DetectRollupCoverageAsync(source, rollups, DateTime.UtcNow, ct);
                Assert.Equal(floor, whole.FloorOf(IoView));
                Assert.NotNull(whole.CeilingOf(IoView));
                Assert.DoesNotContain(IoView, measured);

                var now = DateTime.UtcNow;
                var cutoff = now.AddHours(-168);
                var route = await FinOpsIoHourlyRoute.ResolveAsync(source, ServerId, rollups, whole, cutoff, ct);
                Assert.True(route is not null,
                    "the probe after the dropped watermark did not route on the io hourly floor it kept: the read would take the raw statement");
                var rows = await DarlingFinOpsHighImpactReader.ReadWithRouteAsync(source, ServerId, cutoff, now, route, 60, ct, topN: 5);
                Assert.Equal(5_000m, rows.Single(r => r.QueryHash == "0xWEEKOLD").TotalCpuMs);
            }
            finally
            {
                TimescaleSupport.UseRollupFloorInlineHook(source, null);
                TimescaleSupport.UseRollupFloorWatermarkDropHook(source, null);
                TimescaleSupport.UseRollupFloorCeilingHook(source, null);
            }
        });

    /// <summary>
    /// The same read when the io hourly floor is measured from its data (no bucket at its oldest chunk's range start): the ceiling read
    /// beside that measure times out, the floor still lands, the view is not pending, and the first read takes the hourly route.
    /// </summary>
    [Fact]
    public Task ACeilingReadThatThrowsBesideAMeasuredFloor_KeepsTheFloor_AndTheFirstReadTakesTheHourlyRoute() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAWeekAsync(connection, aligned: false, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var ceilingReads = new ConcurrentBag<string>();
            TimescaleSupport.UseRollupFloorCeilingHook(source, (view, _) =>
            {
                ceilingReads.Add(view);
                throw StatementTimeout();
            });

            try
            {
                var rollups = await TimescaleSupport.DetectRollupsAsync(source, ct);
                var coverage = await TimescaleSupport.DetectRollupCoverageAsync(source, rollups, DateTime.UtcNow, ct);
                Assert.Contains(IoView, ceilingReads);
                Assert.DoesNotContain(IoView, coverage.PendingViews);
                Assert.NotNull(coverage.FloorOf(IoView));
                Assert.NotNull(coverage.CeilingOf(IoView));

                await using var second = NpgsqlDataSource.Create(scratch.ConnectionString);
                var (rows, route) = await DarlingFinOpsHighImpactReader.ReadRoutedAsync(second, ServerId, 168, 60, ct, topN: 5);
                Assert.True(route is not null,
                    "the cached ceiling read beside the io hourly floor measure threw, and the measure failed with it: the read took the raw statement");
                Assert.Equal(5_000m, rows.Single(r => r.QueryHash == "0xWEEKOLD").TotalCpuMs);
            }
            finally
            {
                TimescaleSupport.UseRollupFloorCeilingHook(source, null);
            }
        });

    /// <summary>
    /// A Viewer's warm-up and its first read probe the same cold store together. The warm-up holds its measure of the io hourly view,
    /// and the read's probe reaches that view while the measure is in flight: it awaits that measure and does not run its own. Every
    /// view the two probes reach is measured once between them.
    /// </summary>
    [Fact]
    public Task AWarmUpAndAFirstRead_MeasureEachColdViewOnce() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAWeekAsync(connection, aligned: false, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var counts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var joined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var measuredTwice = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            TimescaleSupport.UseRollupFloorInlineHook(source, async (view, _) =>
            {
                var n = counts.AddOrUpdate(view, 1, (_, c) => c + 1);
                if (view != IoView)
                {
                    return;
                }

                if (n == 1)
                {
                    entered.TrySetResult();
                    await release.Task;
                }
                else
                {
                    measuredTwice.TrySetResult();
                }
            });
            TimescaleSupport.UseRollupFloorInlineJoinHook(source, (view, _) =>
            {
                if (view == IoView)
                {
                    joined.TrySetResult();
                }

                return Task.CompletedTask;
            });

            try
            {
                var warmUp = RollupCoverageWarmup.RunDelayedAsync(source, null, TimeSpan.Zero, ct);
                await Task.WhenAny(entered.Task, warmUp);
                Assert.True(entered.Task.IsCompleted, "the warm-up finished without measuring the io hourly view");

                var firstRead = ComposeStoreAvailability.GetRollupsAsync(source, ct).AsTask();
                await Task.WhenAny(joined.Task, measuredTwice.Task, firstRead);
                release.TrySetResult();
                await warmUp;
                var (_, coverage) = await firstRead;

                Assert.True(joined.Task.IsCompleted && !measuredTwice.Task.IsCompleted,
                    "the first read measured the io hourly view while the warm-up's measure of it was in flight");
                var twice = counts.Where(kv => kv.Value > 1).Select(kv => kv.Key).ToArray();
                Assert.True(twice.Length == 0, "measured more than once: " + string.Join(", ", twice));
                Assert.Equal(1, counts[IoView]);
                Assert.False(coverage.FloorsPending);
                Assert.NotNull(coverage.FloorOf(IoView));
            }
            finally
            {
                release.TrySetResult();
                TimescaleSupport.UseRollupFloorInlineHook(source, null);
                TimescaleSupport.UseRollupFloorInlineJoinHook(source, null);
            }
        });

    // ---------------------------------------------------------------- plumbing

    /// <summary>
    /// Rows across the past week, io hourly materialized over them, and raw retention cut to 96 hours: a 168 hour read holds
    /// <c>0xWEEKOLD</c> only in the rollup. <paramref name="aligned"/> gives the io hourly materialization one-day chunks and a row in the
    /// first hour of the oldest one, so a bucket sits exactly at that chunk's range start and the view takes its floor from the catalog.
    /// </summary>
    private static async Task SeedAWeekAsync(NpgsqlConnection connection, bool aligned, CancellationToken ct)
    {
        var now = DateTime.UtcNow;
        var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
        var firstDay = new DateTime(now.Year, now.Month, now.Day, 0, 0, 0, DateTimeKind.Unspecified).AddDays(-8);
        var from = aligned ? firstDay : hour.AddHours(-170);

        /* The unaligned seed's oldest bucket is never a midnight, which a chunk range could start on. */
        var oldest = hour.AddHours(-169);
        if (oldest.Hour == 0)
        {
            oldest = oldest.AddHours(1);
        }

        await PlantAsync(connection, ct, aligned ? firstDay.AddMinutes(10) : oldest.AddMinutes(10), "0xBEFORE", 9, 9_000_000, 9_500_000, 90, 9, 111);
        await PlantAsync(connection, ct, hour.AddHours(-150).AddMinutes(10), "0xWEEKOLD", 7, 5_000_000, 5_500_000, 70, 7, 333);
        await PlantAsync(connection, ct, hour.AddHours(-30).AddMinutes(10), "0xYESTERDAY", 3, 2_000_000, 2_500_000, 30, 3, 444);
        await PlantAsync(connection, ct, hour.AddHours(-2).AddMinutes(10), "0xTODAY", 2, 1_000_000, 1_500_000, 20, 2, 0);

        if (aligned)
        {
            await using var setInterval = new NpgsqlCommand(TimescaleSupport.SetMaterializationChunkIntervalSql(IoView), connection);
            await setInterval.ExecuteNonQueryAsync(ct);
        }

        await using (var refresh = new NpgsqlCommand(TimescaleSupport.RefreshContinuousAggregateSql(IoView, force: true), connection))
        {
            refresh.Parameters.AddWithValue(from);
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
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11579 coverage probe part tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11579 coverage probe part tests need TimescaleDB.");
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
