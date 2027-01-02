/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
/// <summary>The alert reads measure their window in UTC, whatever time zone the store's sessions use (#14673).</summary>
public sealed class AlertFeedWindowTimeZoneLiveTests
{
    private const int ServerId = 882001;
    private const int DmvServerId = 882002;

    [Fact]
    public Task AWindowedAlertRead_LeavesOutAnOlderRow_InASessionTwelveHoursBehindUtc() => RunAsync(async (scratch, connection, ct) =>
    {
        var now = Now();
        foreach (var (minutesAgo, wait) in new[] { (180, 90_000L), (5, 60_000L) })
        {
            var at = now.AddMinutes(-minutesAgo);
            await StoreRowSeed.InsertAsync(connection, "deadlocks", ServerId, "HOST", at, ct, ("victim_process_id", "process" + minutesAgo));
            await StoreRowSeed.InsertAsync(connection, "wait_stats", ServerId, "HOST", at, ct,
                ("wait_type", "THREADPOOL"), ("delta_wait_time_ms", wait), ("delta_waiting_tasks", 3L));
            foreach (var (table, server) in new[] { ("blocked_process_reports", ServerId), ("dmv_blocking_snapshots", DmvServerId) })
            {
                await StoreRowSeed.InsertAsync(connection, table, server, "HOST", at, ct,
                    ("database_name", "db" + minutesAgo), ("blocked_spid", 50 + minutesAgo), ("blocking_spid", 40), ("wait_time_ms", wait));
            }
        }

        await using var postgres = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Timezone = "Etc/GMT+12" }.ConnectionString);
        var adapter = new DarlingAlertReadAdapter(postgres);
        var key = ServerId.ToString(CultureInfo.InvariantCulture);

        Assert.Equal("process5", Assert.Single(await adapter.GetRecentDeadlocksAsync(key, hoursBack: 1, ct)).VictimProcessId);
        Assert.Equal("db5", Assert.Single(await adapter.GetRecentBlockedProcessReportsAsync(key, hoursBack: 1, ct)).DatabaseName);
        Assert.Equal("db5", Assert.Single(await adapter.GetRecentBlockedProcessReportsAsync(DmvServerId.ToString(CultureInfo.InvariantCulture), hoursBack: 1, ct)).DatabaseName);
        Assert.Equal(60_000, Assert.Single(await adapter.GetPoisonWaitAccumulationAsync(key, 15, ct)).AccumulatedWaitMs);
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
        var now = LiveClock.Now();
        return new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }
}
