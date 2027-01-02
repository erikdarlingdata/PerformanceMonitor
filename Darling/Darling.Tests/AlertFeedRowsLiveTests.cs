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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
/// <summary>The alert reads return the stored rows, in any session time zone (#14673).</summary>
public sealed class AlertFeedRowsLiveTests
{
    private const int ServerId = 887001;
    private const int OldServerId = 887002;

    /* Etc/GMT+12 is twelve hours behind UTC and Etc/GMT-12 twelve hours ahead of it. */
    [Theory]
    [InlineData("Etc/GMT+12")]
    [InlineData("Etc/GMT-12")]
    public Task EachRead_ReturnsItsFreshRow_AndNoOldOne(string timezone) => RunAsync(async (scratch, connection, ct) =>
    {
        var now = Now();
        foreach (var (server, minutesAgo) in new[] { (ServerId, 180), (ServerId, 5), (OldServerId, 180) })
        {
            var at = now.AddMinutes(-minutesAgo);
            await StoreRowSeed.InsertAsync(connection, "cpu_scheduler_stats", server, "HOST", at, ct,
                ("avg_runnable_tasks_count", 2.5m), ("total_runnable_tasks_count", minutesAgo), ("scheduler_count", 2));
            await StoreRowSeed.InsertAsync(connection, "query_snapshots", server, "HOST", at, ct,
                ("session_id", 100 + minutesAgo), ("query_text", "SELECT 1;"), ("total_elapsed_time_ms", 900_000L));
            await StoreRowSeed.InsertAsync(connection, "database_size_stats", server, "HOST", at, ct,
                ("volume_mount_point", "D:\\"), ("volume_total_mb", 1000m), ("volume_free_mb", (decimal)minutesAgo));
            await StoreRowSeed.InsertAsync(connection, "tempdb_stats", server, "HOST", at, ct, ("total_reserved_mb", (decimal)minutesAgo));
            await StoreRowSeed.InsertAsync(connection, "running_jobs", server, "HOST", at, ct,
                ("job_name", "job" + minutesAgo), ("job_id", "id"), ("current_duration_seconds", 3600L), ("avg_duration_seconds", 900L),
                ("percent_of_average", 400m), ("successful_run_count", 9L));
        }

        await using var postgres = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Timezone = timezone }.ConnectionString);
        var adapter = new DarlingAlertReadAdapter(postgres);
        var key = ServerId.ToString(CultureInfo.InvariantCulture);

        Assert.Equal(5, Assert.Single(await adapter.GetRunnableQueueSamplesAsync(key, 60, ct)).TotalRunnableTasks);
        Assert.Equal(5, Assert.Single(await adapter.GetVolumeFreeSpaceAsync(key, ct)).FreeMb);
        Assert.Equal(5, (await adapter.GetTempDbSpaceAsync(key, ct))?.TotalReservedMb);
        Assert.Equal("job5", Assert.Single((await adapter.GetAnomalousJobsAsync(key, multiplier: 3, maxMinutes: 0, cancellationToken: ct)).Jobs).JobName);
        Assert.Equal(105, Assert.Single(await LongRunningAsync(ServerId)).SessionId);
        Assert.Empty(await LongRunningAsync(OldServerId));

        async Task<System.Collections.Generic.List<LongRunningQueryInfo>> LongRunningAsync(int server) =>
            (await adapter.GetLongRunningQueriesAsync(server.ToString(CultureInfo.InvariantCulture), thresholdMinutes: 5, maxResults: 5,
                excludeSpServerDiagnostics: true, excludeWaitFor: true, excludeBackups: true, excludeMiscWaits: true,
                excludeCdc: true, excludedDatabases: Array.Empty<string>(), LongRunningQueryExclusions.None, cancellationToken: ct)).Sessions;
    });

    [Fact]
    public Task PoisonWaits_AreSummedOverTheWindow_PerWaitType_ForOneServer() => RunAsync(async (scratch, connection, ct) =>
    {
        var now = Now();
        foreach (var (server, waitType, minutesAgo, wait, tasks) in new[]
        {
            (ServerId, "THREADPOOL", 5, 60_000L, 3L),
            (ServerId, "THREADPOOL", 8, 2_000L, 2L),
            (ServerId, "THREADPOOL", 10, 1_000L, 0L),
            (ServerId, "THREADPOOL", 1, 0L, 0L),
            (ServerId, "THREADPOOL", 180, 7_000L, 7L),
            (ServerId, "RESOURCE_SEMAPHORE", 5, 300L, 2L),
            (ServerId, "RESOURCE_SEMAPHORE_QUERY_COMPILE", 5, 200L, 1L),
            (ServerId, "WRITELOG", 5, 900L, 9L),
            (OldServerId, "THREADPOOL", 5, 5_000L, 5L),
        })
        {
            await StoreRowSeed.InsertAsync(connection, "wait_stats", server, "HOST", now.AddMinutes(-minutesAgo), ct,
                ("wait_type", waitType), ("delta_wait_time_ms", wait), ("delta_waiting_tasks", tasks));
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var at = now.AddMinutes(-5);
        Assert.Equal(
            new PoisonWaitAccumulation[]
            {
                new("THREADPOOL", 63_000, 5, 4, at), new("RESOURCE_SEMAPHORE", 300, 2, 1, at), new("RESOURCE_SEMAPHORE_QUERY_COMPILE", 200, 1, 1, at),
            },
            (await new DarlingAlertReadAdapter(postgres).GetPoisonWaitAccumulationAsync(ServerId.ToString(CultureInfo.InvariantCulture), 15, ct)).ToArray());
    });

    private static async Task RunAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(scratch, connection, ct);
    }

    private static DateTime Now()
    {
        /* The adapter measures its windows from the real clock, so the rows do too. */
        var now = DateTime.UtcNow;
        return new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }
}
