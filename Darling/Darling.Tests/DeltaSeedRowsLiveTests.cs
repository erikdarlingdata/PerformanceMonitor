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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
/// <summary>The restart re-seed restores every counter of every series from its own server's newest stored row (#14673).</summary>
public sealed class DeltaSeedRowsLiveTests
{
    private const int ServerA = 881001;
    private const int ServerB = 881002;

    private sealed record Family(string Table, (string Group, string Column)[] Counters, (string SeriesKey, (string Column, object? Value)[] Key)[] Series);

    private static readonly Family[] Families =
    [
        new("wait_stats",
            [("wait_stats_tasks", "waiting_tasks_count"), ("wait_stats_time", "wait_time_ms"), ("wait_stats_signal", "signal_wait_time_ms")],
            [("LCK_M_X", [("wait_type", "LCK_M_X")]), ("WRITELOG", [("wait_type", "WRITELOG")])]),
        new("file_io_stats",
            [
                ("file_io_reads", "num_of_reads"), ("file_io_writes", "num_of_writes"), ("file_io_read_bytes", "read_bytes"), ("file_io_write_bytes", "write_bytes"),
                ("file_io_stall_read", "io_stall_read_ms"), ("file_io_stall_write", "io_stall_write_ms"),
                ("file_io_stall_queued_read", "io_stall_queued_read_ms"), ("file_io_stall_queued_write", "io_stall_queued_write_ms"),
            ],
            [
                (FileIoStatsCollector.DeltaKey("db1", "data"), [("database_name", "db1"), ("file_name", "data")]),
                (FileIoStatsCollector.DeltaKey("db2", "data"), [("database_name", "db2"), ("file_name", "data")]),
            ]),
        new("perfmon_stats",
            [("perfmon", "cntr_value")],
            [
                ("Locks|Lock Waits/sec|Key", [("object_name", "Locks"), ("counter_name", "Lock Waits/sec"), ("instance_name", "Key")]),
                ("Locks|Lock Waits/sec|Page", [("object_name", "Locks"), ("counter_name", "Lock Waits/sec"), ("instance_name", "Page")]),
            ]),
        new("memory_grant_stats",
            [("memory_grants_timeouts", "timeout_error_count"), ("memory_grants_forced", "forced_grant_count")],
            [("2_1", [("pool_id", 2), ("resource_semaphore_id", (short)1)]), ("1_0", [("pool_id", 1), ("resource_semaphore_id", (short)0)])]),
        new("latch_stats",
            [("latch_stats_waiting_requests", "waiting_requests_count"), ("latch_stats_wait_time", "wait_time_ms"), ("latch_stats_max_wait", "max_wait_time_ms")],
            [("BUFFER", [("latch_class", "BUFFER")]), ("LOG_MANAGER", [("latch_class", "LOG_MANAGER")])]),
        new("spinlock_stats",
            [
                ("spinlock_stats_collisions", "collisions"), ("spinlock_stats_spins", "spins"),
                ("spinlock_stats_sleep_time", "sleep_time"), ("spinlock_stats_backoffs", "backoffs"),
            ],
            [("LOCK_HASH", [("spinlock_name", "LOCK_HASH")]), ("SOS_CACHESTORE", [("spinlock_name", "SOS_CACHESTORE")])]),
        new("procedure_stats",
            [
                ("proc_stats_exec", "execution_count"), ("proc_stats_worker", "total_worker_time"), ("proc_stats_elapsed", "total_elapsed_time"),
                ("proc_stats_reads", "total_logical_reads"), ("proc_stats_writes", "total_logical_writes"),
                ("proc_stats_phys_reads", "total_physical_reads"), ("proc_stats_spills", "total_spills"),
            ],
            [
                ("0xP1", [("plan_handle", "0xP1"), ("database_name", "db"), ("schema_name", "dbo"), ("object_name", "p")]),
                ("0xP2", [("plan_handle", "0xP2"), ("database_name", "db"), ("schema_name", "dbo"), ("object_name", "p")]),
                ("db..p", [("plan_handle", null), ("database_name", "db"), ("schema_name", null), ("object_name", "p")]),
                (".dbo.p", [("plan_handle", null), ("database_name", null), ("schema_name", "dbo"), ("object_name", "p")]),
            ]),
        new("query_stats",
            [
                ("query_stats_exec", "execution_count"), ("query_stats_worker", "total_worker_time"), ("query_stats_elapsed", "total_elapsed_time"),
                ("query_stats_reads", "total_logical_reads"), ("query_stats_writes", "total_logical_writes"),
                ("query_stats_phys_reads", "total_physical_reads"), ("query_stats_rows", "total_rows"), ("query_stats_spills", "total_spills"),
            ],
            [
                ("0xS:0:-1:0xP", Statement("0xS", 0, -1, "0xP")),
                ("0xT:0:-1:0xP", Statement("0xT", 0, -1, "0xP")),
                ("0xS:8:-1:0xP", Statement("0xS", 8, -1, "0xP")),
                ("0xS:0:90:0xP", Statement("0xS", 0, 90, "0xP")),
                ("0xS:0:-1:0xQ", Statement("0xS", 0, -1, "0xQ")),
                (":0:-1:", Statement(null, 0, -1, null)),
            ]),
    ];

    private static (string, object?)[] Statement(string? sqlHandle, int start, int end, string? planHandle) =>
        [("sql_handle", sqlHandle), ("statement_start_offset", start), ("statement_end_offset", end), ("plan_handle", planHandle)];

    /// <summary>Distinct for each server, pass, series and counter, so a counter read from another column or row gives another delta.</summary>
    private static long Stored(int server, bool newest, int series, int counter) =>
        (server == ServerA ? 10_000 : 20_000) + (newest ? 5_000 : 0) + (series * 400) + (counter * 37);

    [Fact]
    public Task EachSeries_StartsFromTheNewestRowOfItsOwnServer() => RunAsync(async (scratch, connection, ct) =>
    {
        var now = Now();
        foreach (var family in Families)
        {
            /* Server B stopped one pass earlier, so its newest pass is not the newest pass of the store. */
            foreach (var (server, minutesAgo, newest) in new[] { (ServerA, 6, false), (ServerA, 2, true), (ServerB, 8, false), (ServerB, 4, true) })
            {
                for (var s = 0; s < family.Series.Length; s++)
                {
                    var values = family.Series[s].Key
                        .Concat(family.Counters.Select((c, i) => (c.Column, (object?)Stored(server, newest, s, i)))).ToArray();
                    await StoreRowSeed.InsertAsync(connection, family.Table, server, "SERVER" + server, now.AddMinutes(-minutesAgo), ct, values);
                }
            }
        }

        var deltas = new DarlingDeltaCalculator();
        await using (var postgres = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            await deltas.SeedFromStoreAsync(postgres, null, ct);
        }

        var wrong = new List<string>();
        foreach (var family in Families)
        {
            foreach (var server in new[] { ServerA, ServerB })
            {
                for (var s = 0; s < family.Series.Length; s++)
                {
                    for (var i = 0; i < family.Counters.Length; i++)
                    {
                        var delta = deltas.CalculateDelta(server, family.Counters[i].Group, family.Series[s].SeriesKey, Stored(server, true, s, i) + 7, now, CollectorDeltaCalculator.DefaultMaxGapSeconds);
                        if (delta != 7)
                        {
                            wrong.Add($"{family.Table} {server} {family.Series[s].SeriesKey} {family.Counters[i].Column}: {delta}");
                        }
                    }
                }
            }
        }

        Assert.Empty(wrong);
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
        var now = DateTime.UtcNow;
        return new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }
}
