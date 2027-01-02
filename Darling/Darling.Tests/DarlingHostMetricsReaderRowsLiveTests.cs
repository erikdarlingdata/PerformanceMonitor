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
using Xunit;

namespace Darling.Tests;

/// <summary>The host reads of the MCP tools return their own server's rows of the window, with the figures of each column.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class DarlingHostMetricsReaderRowsLiveTests
{
    private const int Server = 1;
    private const int OtherServer = 2;

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, postgres, LiveClock.NowNotAfterReal(), ct);
    }

    [Fact]
    public Task Cpu_PlacesEachCollectionsSamplesByItsOwnClockError() => RunAsync(async (connection, postgres, end, ct) =>
    {
        var start = end.AddHours(-1);
        Task Sample(DateTime collected, DateTime stamp, int sql, int other, int server = Server) =>
            StoreRowSeed.InsertAsync(connection, "cpu_utilization_stats", server, "s" + server, collected, ct,
                ("sample_time", stamp), ("sample_time_utc", null), ("sqlserver_cpu_utilization", sql), ("other_process_cpu_utilization", other));

        /* One collection is stamped five hours ahead, the others are right. */
        var ahead = end.AddMinutes(-40);
        await Sample(ahead, ahead.AddHours(5), 10, 1);
        await Sample(ahead, ahead.AddHours(5).AddMinutes(-1), 11, 2);
        await Sample(end.AddMinutes(-20), end.AddMinutes(-20), 20, 3);
        await Sample(start, start, 90, 4);
        await Sample(end, end, 30, 5);
        await Sample(end.AddMinutes(-10), end.AddMinutes(-10), 91, 6, OtherServer);

        var rows = await DarlingDataReader.GetCpuUtilizationAsync(postgres, Server, start, end, ct);

        Assert.Equal(
            new[] { (ahead.AddMinutes(-1), 11, 2), (ahead, 10, 1), (end.AddMinutes(-20), 20, 3), (end, 30, 5) },
            rows.Select(r => (r.SampleTime, r.SqlServerCpu, r.OtherProcessCpu)));
    });

    [Fact]
    public Task WaitStats_MergeBothSpellings_BeforeTheRankingAndTheCap() => RunAsync(async (connection, postgres, end, ct) =>
    {
        var start = end.AddHours(-1);
        Task Wait(DateTime at, string type, long tasks, long ms, long signal, int server = Server) =>
            StoreRowSeed.InsertAsync(connection, "wait_stats", server, "s" + server, at, ct,
                ("wait_type", type), ("delta_waiting_tasks", tasks), ("delta_wait_time_ms", ms), ("delta_signal_wait_time_ms", signal));

        await Wait(end.AddMinutes(-30), "SPLIT ", 1, 100, 10);
        await Wait(end.AddMinutes(-20), "SPLIT", 2, 120, 20);
        await Wait(end, "SPLIT", 4, 80, 40);
        await Wait(end.AddMinutes(-20), "WHOLE", 7, 250, 5);
        await Wait(end.AddMinutes(-20), "SMALL", 900, 50, 50);
        await Wait(start, "SMALL", 1, 9000, 1);
        await Wait(end.AddSeconds(1), "SMALL", 1, 9000, 1);
        await Wait(end.AddMinutes(-20), "SMALL", 1, 9000, 1, OtherServer);

        var rows = await DarlingDataReader.GetWaitStatsAsync(postgres, Server, start, end, 2, ct);

        Assert.Equal(
            new[] { ("SPLIT", 7L, 300L, 70L), ("WHOLE", 7L, 250L, 5L) },
            rows.Select(r => (r.WaitType, r.TotalWaitingTasks, r.TotalWaitTimeMs, r.TotalSignalWaitTimeMs)));
        Assert.Equal(3, (await DarlingDataReader.GetWaitStatsAsync(postgres, Server, start, end, 3, ct)).Count);
    });

    [Fact]
    public Task WaitTrend_DividesByTheStoredInterval_ElseByTheTimeSinceTheRowBefore() => RunAsync(async (connection, postgres, end, ct) =>
    {
        var start = end.AddHours(-1);
        Task Wait(DateTime at, string type, int? interval, long ms, long signal, int server = Server) =>
            StoreRowSeed.InsertAsync(connection, "wait_stats", server, "s" + server, at, ct,
                ("wait_type", type), ("sample_interval_seconds", interval), ("delta_wait_time_ms", ms), ("delta_signal_wait_time_ms", signal));

        await Wait(start, "W", null, 5, 5);
        await Wait(start.AddMinutes(10), "W ", null, 600_000, 60_000);
        await Wait(start.AddMinutes(20), "W", 60, 120_000, 12_000);
        await Wait(start.AddMinutes(30), "W", 0, 777, 777);
        await Wait(start.AddMinutes(35), "OTHER", null, 777, 777);
        await Wait(start.AddMinutes(36), "W", 60, 777, 777, OtherServer);
        await Wait(end, "W", null, 3_600_000, 1_800_000);
        await Wait(end.AddSeconds(1), "W", 60, 777, 777);

        var rows = await DarlingDataReader.GetWaitTrendAsync(postgres, Server, "W", start, end, ct);

        Assert.Equal(
            new[] { (start.AddMinutes(10), 1000d, 100d), (start.AddMinutes(20), 2000d, 200d), (end, 2000d, 1000d) },
            rows.Select(r => (r.CollectionTime, r.WaitTimeMsPerSecond, r.SignalWaitTimeMsPerSecond)));
    });

    [Fact]
    public Task FileIo_ReturnsTheNewestCapture_MostStallFirst() => RunAsync(async (connection, postgres, now, ct) =>
    {
        Task File(DateTime at, string file, int? interval, long first, int server = Server) =>
            StoreRowSeed.InsertAsync(connection, "file_io_stats", server, "s" + server, at, ct,
                ("database_name", "Alpha"), ("file_name", file), ("file_type", "ROWS"), ("physical_name", file + ".mdf"), ("size_mb", 12.5m),
                ("delta_reads", first), ("delta_writes", first + 1), ("delta_read_bytes", first + 2), ("delta_write_bytes", first + 3),
                ("delta_stall_read_ms", first + 4), ("delta_stall_write_ms", first + 5), ("sample_interval_seconds", interval));

        var newest = now.AddMinutes(-5);
        await File(newest, "a", 0, 10);
        await File(newest, "b", 60, 100);
        await File(newest, "c", null, 50);
        await File(newest.AddMinutes(-5), "old", 60, 900);
        await File(now, "other", 60, 900, OtherServer);

        var read = await DarlingDataReader.GetLatestFileIoStatsAsync(postgres, Server, cancellationToken: ct);

        Assert.Equal(
            new[] { ("b", 60, 100L), ("c", (int?)null, 50L), ("a", 0, 10L) },
            read.Rows.Select(r => (r.FileName, r.SampleIntervalSeconds, r.DeltaReads)));
        Assert.Equal(
            new DarlingDataReader.FileIoRow("Alpha", "b", "ROWS", "b.mdf", 12.5, 100, 101, 102, 103, 104, 105, 60), read.Rows[0]);
    });

    [Fact]
    public Task TempDb_ReturnsTheWindowsSamplesInTimeOrder() => RunAsync(async (connection, postgres, end, ct) =>
    {
        var start = end.AddHours(-1);
        Task Sample(DateTime at, int first, int server = Server) =>
            StoreRowSeed.InsertAsync(connection, "tempdb_stats", server, "s" + server, at, ct,
                ("user_object_reserved_mb", first + 0.5m), ("internal_object_reserved_mb", first + 1m), ("version_store_reserved_mb", first + 2m),
                ("total_reserved_mb", first + 3m), ("unallocated_mb", first + 4m), ("total_sessions_using_tempdb", first + 5),
                ("top_session_id", first + 6), ("top_session_tempdb_mb", first + 7m));

        await Sample(end, 200);
        await Sample(end.AddMinutes(-30), 100);
        await Sample(start, 900);
        await Sample(end.AddSeconds(1), 900);
        await Sample(end.AddMinutes(-20), 900, OtherServer);

        var rows = await DarlingDataReader.GetTempDbTrendAsync(postgres, Server, start, end, ct);

        Assert.Equal(
            new[]
            {
                new DarlingDataReader.TempDbSample(end.AddMinutes(-30), 100.5, 101, 102, 103, 104, 105, 106, 107),
                new DarlingDataReader.TempDbSample(end, 200.5, 201, 202, 203, 204, 205, 206, 207)
            },
            rows);
    });
}
