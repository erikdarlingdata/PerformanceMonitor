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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
/// <summary>Whether a blocking or deadlock collector looked at a server is read from its successful runs (#14673).</summary>
public sealed class BlockingCollectorRunRowsLiveTests
{
    private const int ServerId = 889001;
    private const int FailedServerId = 889002;
    private const int DmvServerId = 889003;
    private const int DeadlockServerId = 889004;
    private const int ReportServerId = 889005;

    [Fact]
    public Task CaptureRuns_CountTheServersOwnSuccesses_OnEveryCapturePath() => RunAsync(async (scratch, connection, ct) =>
    {
        var end = Now();
        var start = end.AddHours(-1);
        var logId = 0L;
        foreach (var (server, collector, at, status) in new[]
        {
            (ServerId, "blocked_process_report", start, "SUCCESS"),
            (ServerId, "blocked_process_report", start.AddMinutes(10), "SUCCESS"),
            (ServerId, "blocked_process_report", start.AddMinutes(20), "ERROR"),
            (ServerId, "blocked_process_report", end, "SUCCESS"),
            (ServerId, "blocked_process_report", end.AddSeconds(1), "SUCCESS"),
            (ServerId, "dmv_blocking_snapshot", start.AddMinutes(30), "SUCCESS"),
            (ServerId, "deadlocks", start, "SUCCESS"),
            (ServerId, "deadlocks", start.AddMinutes(40), "SUCCESS"),
            (ServerId, "deadlocks", start.AddMinutes(50), "PERMISSIONS"),
            (ServerId, "deadlocks", end, "SUCCESS"),
            (ServerId, "deadlocks", end.AddSeconds(1), "SUCCESS"),
            (ServerId, "wait_stats", start.AddMinutes(5), "SUCCESS"),
            (FailedServerId, "blocked_process_report", start.AddMinutes(5), "ERROR"),
            (FailedServerId, "deadlocks", start.AddMinutes(5), "ERROR"),
            (FailedServerId, "wait_stats", start.AddMinutes(5), "SUCCESS"),
            (ReportServerId, "blocked_process_report", start.AddMinutes(5), "SUCCESS"),
            (DmvServerId, "dmv_blocking_snapshot", start.AddMinutes(5), "SUCCESS"),
            (DeadlockServerId, "deadlocks", start.AddMinutes(5), "SUCCESS"),
        })
        {
            await StoreRowSeed.InsertAsync(connection, "collection_log", server, "HOST", at, ct, ("log_id", ++logId), ("collector_name", collector), ("status", status));
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        Assert.Equal(
            new DarlingBlockingTrendReader.CaptureCount[]
            {
                new("blocked_process_report", 2, start.AddMinutes(10), end), new("dmv_blocking_snapshot", 1, start.AddMinutes(30), start.AddMinutes(30)),
            },
            (await DarlingBlockingTrendReader.GetBlockingCaptureCountsAsync(postgres, ServerId, start, end, ct)).ToArray());
        Assert.Equal(
            new DarlingBlockingTrendReader.CaptureCount("deadlocks", 2, start.AddMinutes(40), end),
            Assert.Single(await DarlingBlockingTrendReader.GetDeadlockCaptureCountsAsync(postgres, ServerId, start, end, ct)));

        foreach (var (server, blocking, deadlocks) in new[] { (ServerId, true, true), (FailedServerId, false, false), (ReportServerId, true, false), (DmvServerId, true, false), (DeadlockServerId, false, true) })
        {
            Assert.Equal(
                (server, blocking, deadlocks),
                (server, await DarlingBlockingTrendReader.HasAnyBlockingCollectorRunAsync(postgres, server, ct), await DarlingBlockingTrendReader.HasAnyDeadlockCollectorRunAsync(postgres, server, ct)));
        }

        foreach (var sql in new[] { DarlingBlockingTrendReader.HasAnyBlockingCollectorRunSql, DarlingBlockingTrendReader.HasAnyDeadlockCollectorRunSql })
        {
            await using var command = postgres.CreateCommand("SELECT count(*) FROM (" + sql + ") AS found");
            command.Parameters.AddWithValue(ServerId);
            Assert.Equal(1L, await command.ExecuteScalarAsync(ct));
        }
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
