/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerCpuTempDbRowsLiveTests
{
    private const int ServerId = 14684;
    private const int OtherServerId = 14685;
    private const string Skip = "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live viewer CPU and tempdb reads.";

    [Fact]
    public async Task TheTrends_ReturnOneServersSamplesOfTheWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var start = new DateTime(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
        var end = start.AddHours(1);
        foreach (var (server, minute) in new[] { (ServerId, 60), (ServerId, 10), (ServerId, 0), (ServerId, 61), (OtherServerId, 20) })
        {
            var (name, at) = ("viewer14673-" + server, start.AddMinutes(minute));
            await StoreRowSeed.InsertAsync(connection, "cpu_utilization_stats", server, name, at, ct, ("sqlserver_cpu_utilization", minute), ("other_process_cpu_utilization", 1));
            await StoreRowSeed.InsertAsync(connection, "tempdb_stats", server, name, at, ct, ("user_object_reserved_mb", (decimal)minute));
            await StoreRowSeed.InsertAsync(connection, "file_io_stats", server, name, at, ct, ("database_name", "tempdb"), ("file_name", "tempdev"),
                ("delta_reads", 1L), ("delta_writes", 1L), ("delta_stall_read_ms", (long)minute), ("delta_stall_write_ms", 2L * minute), ("sample_interval_seconds", 60));
        }

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        DateTime At(int minute) => start.AddMinutes(minute);

        var cpu = await viewer.GetCpuUtilizationAsync(ServerId, start, end);
        Assert.Equal(new[] { (At(10), 10.0), (At(60), 60.0) }, cpu.Select(s => (s.SampleTime, s.SqlServerCpu)));
        var usage = await viewer.GetTempDbTrendAsync(ServerId, start, end, ct);
        Assert.Equal(new[] { (At(10), 10.0), (At(60), 60.0) }, usage.Select(s => (s.CollectionTime, s.UserObjectReservedMb)));
        var io = await viewer.GetTempDbFileIoTrendAsync(ServerId, start, end, ct);
        Assert.Equal(new[] { (At(10), (double?)10, (double?)20), (At(60), 60, 120) }, io.Select(s => (s.CollectionTime, s.AvgReadLatencyMs, s.AvgWriteLatencyMs)));
    }

    [Fact]
    public async Task ALongWindow_CombinesTheSamplesOfABucket_AndStartsAtTheWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        /* The window opens inside a bucket, and its first two samples share that bucket. */
        var start = new DateTime(2026, 7, 18, 12, 7, 0, DateTimeKind.Utc);
        var end = start.AddDays(3);
        var later = new DateTime(2026, 7, 20, 12, 0, 0, DateTimeKind.Utc);
        const string Name = "viewer14673-buckets";

        foreach (var (at, mb, sessions, top) in new[] { (later, 50m, 9L, 79), (start.AddMinutes(2), 30m, 4L, 78), (start.AddMinutes(1), 10m, 2L, 77) })
        {
            await StoreRowSeed.InsertAsync(connection, "cpu_utilization_stats", ServerId, Name, at, ct, ("sqlserver_cpu_utilization", (int)mb), ("other_process_cpu_utilization", 1));
            await StoreRowSeed.InsertAsync(connection, "tempdb_stats", ServerId, Name, at, ct,
                ("user_object_reserved_mb", mb), ("total_sessions_using_tempdb", sessions), ("top_session_id", top));
        }

        Task Io(DateTime at, string file, long reads, long stall, int interval = 60, string database = "tempdb", int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "file_io_stats", server, Name, at, ct, ("database_name", database), ("file_name", file),
                ("delta_reads", reads), ("delta_writes", reads), ("delta_stall_read_ms", stall), ("delta_stall_write_ms", 2 * stall), ("sample_interval_seconds", interval));
        await Io(later, "b.ndf", 10, 70);
        await Io(start.AddMinutes(1), "b.ndf", 10, 100);
        await Io(start.AddMinutes(2), "b.ndf", 30, 900);
        await Io(start.AddMinutes(2), "b.ndf", 1, 99_999, interval: 0);    /* a first reading has no interval to rate */
        await Io(start.AddMinutes(1), "a.mdf", 0, 0);
        await Io(start.AddMinutes(1), "c.ndf", 5, 50, interval: 0);
        await Io(start.AddMinutes(1), "d.mdf", 5, 50, database: "appdb");
        await Io(start.AddMinutes(1), "b.ndf", 1, 99_999, interval: 0, server: OtherServerId);
        await Io(start.AddMinutes(2), "b.ndf", 10, 100, server: OtherServerId);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var cpu = await viewer.GetCpuUtilizationAsync(ServerId, start, end);
        Assert.Equal(new[] { (start, 20.0), (later, 50.0) }, cpu.Select(s => (s.SampleTime, s.SqlServerCpu)));
        var usage = await viewer.GetTempDbTrendAsync(ServerId, start, end, ct);
        Assert.Equal(new[] { (start, 20.0, 3L, 78), (later, 50.0, 9L, 79) },
            usage.Select(s => (s.CollectionTime, s.UserObjectReservedMb, s.TotalSessionsUsingTempDb, s.TopSessionId)));
        var io = await viewer.GetTempDbFileIoTrendAsync(ServerId, start, end, ct);
        Assert.Equal(new[] { ("a.mdf", start, (double?)null, (double?)null), ("b.ndf", start, 25, 50), ("b.ndf", later, 7, 14) },
            io.Select(s => (s.FileName, s.CollectionTime, s.AvgReadLatencyMs, s.AvgWriteLatencyMs)));

        /* One rated reading and one restart are two collections, so the point takes its bucket's start. */
        var restarted = Assert.Single(await viewer.GetTempDbFileIoTrendAsync(OtherServerId, start, end, ct));
        Assert.Equal((start, (double?)10, (double?)20), (restarted.CollectionTime, restarted.AvgReadLatencyMs, restarted.AvgWriteLatencyMs));
    }
}
