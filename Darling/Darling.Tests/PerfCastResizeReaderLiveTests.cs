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
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10534: <see cref="DarlingPerfCastResizeReader"/> on a migrated store. Query CPU seconds, executions and collected minutes per UTC hour
/// over (as_of minus lookback, as_of], from raw, from the io hourly, and stitched over both with each hour counted once. A half-covered hour
/// reports its minutes, a negative delta is not collected, an hour with no row is null, and the CPU count samples are the projection's.
/// #1776 own-store: each test mints its own scratch database through <see cref="ScratchPostgres"/>.
/// </summary>
[Collection("live-postgres")]
public sealed class PerfCastResizeReaderLiveTests
{
    private const string Server = "darling-perfcast-resize-read";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(Server);

    /* as_of a Monday at 00:00 UTC, a 6 hour lookback: the hours 18:00 to 23:00 of the Sunday. */
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private static readonly TimeSpan Lookback = TimeSpan.FromHours(6);
    private static readonly DateTime Start = AsOf - Lookback;
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(30);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast resize read live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Server, ct);
            await seed(connection, ct);
        }

        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// Query stats collections at <paramref name="minutesSql"/> (an int array of minutes past the hour, default :05, :20, :35 and :50) of each
    /// of <paramref name="hours"/> hours from <paramref name="from"/>, 900 s each, two queries per collection: 0x..01 at 1 s and 10
    /// executions, 0x..02 at 2 s and 5. A full hour is 12 s, 60 executions and 60 minutes.
    /// </summary>
    private static Task QueriesAsync(NpgsqlConnection c, CancellationToken ct, DateTime from, int hours, string minutesSql = "ARRAY[5, 20, 35, 50]") =>
        DarlingMcpTestData.ExecAsync(c, ct,
            $@"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM tt.t)::bigint * 10 + p.q, tt.t, $1, $2, 'db_one', '0x' || lpad(p.q::text, 16, '0'), '0x0' || p.q::text, p.cpu, p.cpu, p.execs, 900
FROM generate_series($3::timestamp, $3::timestamp + ($4::int - 1) * interval '1 hour', interval '1 hour') AS h(hour)
CROSS JOIN unnest({minutesSql}) AS m(minute)
CROSS JOIN LATERAL (SELECT h.hour + m.minute * interval '1 minute' AS t) AS tt
CROSS JOIN (VALUES (1, 1000000, 10), (2, 2000000, 5)) AS p(q, cpu, execs)",
            ServerId, Server, DarlingMcpTestData.Naive(from), hours);

    /// <summary>One collection of query 0x..01 alone at <paramref name="at"/>: 1 s, 10 executions, 900 s.</summary>
    private static Task OneQueryAsync(NpgsqlConnection c, CancellationToken ct, DateTime at) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (extract(epoch FROM $3::timestamp)::bigint * 10 + 3, $3, $1, $2, 'db_one', '0x0000000000000001', '0x01', 1000000, 1000000, 10, 900)",
            ServerId, Server, DarlingMcpTestData.Naive(at));

    /// <summary>The io hourly as a table holding the select its continuous aggregate runs, so a store without TimescaleDB holds it.</summary>
    private static Task MaterializeIoHourlyAsync(NpgsqlConnection c, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            TimescaleSupport.CreateQueryStatsIoHourlySql
                .Replace("CREATE MATERIALIZED VIEW IF NOT EXISTS", "CREATE TABLE", StringComparison.Ordinal)
                .Replace("WITH (timescaledb.continuous) AS", "AS", StringComparison.Ordinal)
                .Replace("WITH NO DATA", "", StringComparison.Ordinal)
                .Replace("time_bucket('1 hour', collection_time)", "date_trunc('hour', collection_time)", StringComparison.Ordinal));

    /// <summary>A TimescaleDB store's coverage: every rollup present, the legacy hourlies empty, and the interval and io hourlies holding the
    /// buckets from <paramref name="floor"/> to below <paramref name="ceiling"/>.</summary>
    private static Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> CoverageOf(DateTime floor, DateTime ceiling)
    {
        string[] views = [TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView];
        var coverage = new RollupCoverage(
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(floor), StringComparer.Ordinal),
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All,
            views.ToDictionary(v => v, _ => DarlingMcpTestData.Naive(ceiling), StringComparer.Ordinal));
        return (_, _) => ValueTask.FromResult(coverage);
    }

    private static Task<PerfCastResizeRead> ReadAsync(NpgsqlDataSource postgres, CancellationToken ct) =>
        DarlingPerfCastResizeReader.ReadAsync(postgres, ServerId, AsOf, Lookback, Deadline, ct);

    private static Task<PerfCastResizeRead> ReadOverAsync(NpgsqlDataSource postgres, DateTime floor, DateTime ceiling, CancellationToken ct) =>
        DarlingPerfCastResizeReader.ReadAsync(postgres, ServerId, AsOf, Lookback, Deadline, CoverageOf(floor, ceiling), ct);

    private static DateTime Hour(int hoursBeforeAsOf) => AsOf.AddHours(-hoursBeforeAsOf);

    private static QueryStatsHour Full(DateTime hour) => new(hour, 12, 60, 60);

    private static QueryStatsHour None(DateTime hour) => new(hour, null, null, null);

    [Fact]
    public async Task RawOnly_ReadsEachHour_AndAnHourWithNoRowIsNull()
    {
        await WithStoreAsync(
            (c, ct) => QueriesAsync(c, ct, Hour(5), 4),
            async (postgres, ct) =>
            {
                var read = await ReadAsync(postgres, ct);
                Assert.Equal("raw", read.QuerySource);
                Assert.Equal(new[] { None(Hour(6)), Full(Hour(5)), Full(Hour(4)), Full(Hour(3)), Full(Hour(2)), None(Hour(1)) }, read.QueryHours);
            });
    }

    [Fact]
    public async Task NoRows_GiveEveryHourOfTheLookback_AsNull()
    {
        await WithStoreAsync(
            (_, _) => Task.CompletedTask,
            async (postgres, ct) =>
            {
                var read = await ReadAsync(postgres, ct);
                Assert.Equal(Enumerable.Range(1, 6).Reverse().Select(h => None(Hour(h))), read.QueryHours);
                Assert.Empty(read.CpuCounts);
                Assert.Null(read.CpuCountSource);
            });
    }

    [Fact]
    public async Task RollupOnly_ReadsTheIoHourly_AloneAndStitched()
    {
        await WithStoreAsync(
            async (c, ct) =>
            {
                await QueriesAsync(c, ct, Hour(6), 6);
                await MaterializeIoHourlyAsync(c, ct);
                await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.query_stats");
            },
            async (postgres, ct) =>
            {
                var expected = Enumerable.Range(1, 6).Reverse().Select(h => Full(Hour(h))).ToList();

                var alone = await ReadAsync(postgres, ct);
                Assert.Equal("rollup", alone.QuerySource);
                Assert.Equal(expected, alone.QueryHours);

                var stitched = await ReadOverAsync(postgres, Start.AddDays(-1), AsOf, ct);
                Assert.Equal("stitched", stitched.QuerySource);
                Assert.Equal(expected, stitched.QueryHours);
            });
    }

    [Fact]
    public async Task TheRollupAlone_ReadsOnlyTheWholeHoursInsideTheWindow_NeverPastAsOf()
    {
        /* as_of 23:30: the 23:00 bucket also holds 23:35 and 23:50, collected after as_of, so it is left out, as is 17:00 below the start. */
        await WithStoreAsync(
            async (c, ct) =>
            {
                await QueriesAsync(c, ct, Hour(7), 7);
                await MaterializeIoHourlyAsync(c, ct);
                await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.query_stats");
            },
            async (postgres, ct) =>
            {
                var read = await DarlingPerfCastResizeReader.ReadAsync(postgres, ServerId, Hour(1).AddMinutes(30), Lookback, Deadline, ct);
                Assert.Equal("rollup", read.QuerySource);
                Assert.Equal(
                    new[] { None(Hour(7)), Full(Hour(6)), Full(Hour(5)), Full(Hour(4)), Full(Hour(3)), Full(Hour(2)), None(Hour(1)) },
                    read.QueryHours);
            });
    }

    [Fact]
    public async Task AnHourSplitAtTheRollupCeiling_IsCountedOnce()
    {
        /* Raw and the io hourly both hold every row. The ceiling at 22:30 leaves the 22:00 hour, which the rollup also holds, to raw. */
        await WithStoreAsync(
            async (c, ct) =>
            {
                await QueriesAsync(c, ct, Hour(6), 6);
                await MaterializeIoHourlyAsync(c, ct);
            },
            async (postgres, ct) =>
            {
                var read = await ReadOverAsync(postgres, Start.AddDays(-1), Hour(2).AddMinutes(30), ct);
                Assert.Equal("stitched", read.QuerySource);
                Assert.Equal(Enumerable.Range(1, 6).Reverse().Select(h => Full(Hour(h))), read.QueryHours);
            });
    }

    [Fact]
    public async Task AHalfCoveredHour_ReportsItsMinutes_FromRawAndFromTheRollup()
    {
        await WithStoreAsync(
            (c, ct) => QueriesAsync(c, ct, Hour(4), 1, "ARRAY[5, 20]"),
            async (postgres, ct) =>
            {
                var half = new QueryStatsHour(Hour(4), 6, 30, 30);
                var raw = await ReadAsync(postgres, ct);
                Assert.Equal(half, raw.QueryHours.Single(h => h.HourUtc == Hour(4)));

                await using (var owner = await postgres.OpenConnectionAsync(ct))
                {
                    await MaterializeIoHourlyAsync(owner, ct);
                    await DarlingMcpTestData.ExecAsync(owner, ct, "DELETE FROM collect.query_stats");
                }

                var rollup = await ReadOverAsync(postgres, Start.AddDays(-1), AsOf, ct);
                Assert.Equal(half, rollup.QueryHours.Single(h => h.HourUtc == Hour(4)));
            });
    }

    [Fact]
    public async Task AnHourWhoseCollectionsCarryNoInterval_HasNoCollectedMinutes()
    {
        /* Rows written before the interval column carry none: the hour's CPU and executions are read, its minutes are not known. */
        await WithStoreAsync(
            async (c, ct) =>
            {
                await QueriesAsync(c, ct, Hour(4), 1);
                await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE collect.query_stats SET sample_interval_seconds = NULL");
            },
            async (postgres, ct) =>
            {
                var read = await ReadAsync(postgres, ct);
                Assert.Equal(new QueryStatsHour(Hour(4), 12, 60, null), read.QueryHours.Single(h => h.HourUtc == Hour(4)));
            });
    }

    [Fact]
    public async Task ANegativeDelta_IsNotCollected_ForItsRow()
    {
        /* 20:00: one collection's 0x..02 worker time is negative, so 2 s of 12 is left out. 21:00: every worker time is negative, so the
           hour's CPU is not collected while its executions are. */
        await WithStoreAsync(
            async (c, ct) =>
            {
                await QueriesAsync(c, ct, Hour(4), 2);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "UPDATE collect.query_stats SET delta_worker_time = -2000000 WHERE collection_time = $1 AND query_hash = '0x0000000000000002'",
                    DarlingMcpTestData.Naive(Hour(4).AddMinutes(5)));
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "UPDATE collect.query_stats SET delta_worker_time = -1 WHERE collection_time >= $1",
                    DarlingMcpTestData.Naive(Hour(3)));
            },
            async (postgres, ct) =>
            {
                var read = await ReadAsync(postgres, ct);
                Assert.Equal(new QueryStatsHour(Hour(4), 10, 60, 60), read.QueryHours.Single(h => h.HourUtc == Hour(4)));
                Assert.Equal(new QueryStatsHour(Hour(3), null, 60, 60), read.QueryHours.Single(h => h.HourUtc == Hour(3)));
            });
    }

    [Fact]
    public async Task TheWindow_IsAfterItsStart_ThroughAsOf_AndNothingCollectedAfterAsOfIsRead()
    {
        /* A collection at the start itself is not read, one at as_of is (its own hour), and one five minutes after as_of is not. */
        await WithStoreAsync(
            async (c, ct) =>
            {
                await QueriesAsync(c, ct, Hour(6), 6);
                await OneQueryAsync(c, ct, Start);
                await OneQueryAsync(c, ct, AsOf);
                await OneQueryAsync(c, ct, AsOf.AddMinutes(5));
            },
            async (postgres, ct) =>
            {
                var read = await ReadAsync(postgres, ct);
                Assert.Equal(
                    Enumerable.Range(1, 6).Reverse().Select(h => Full(Hour(h))).Append(new QueryStatsHour(AsOf, 1, 10, 15)),
                    read.QueryHours);
            });
    }

    [Fact]
    public async Task TheCpuCountSamples_CarryTheirTimes_AsTheProjectionReadsThem()
    {
        /* 8 CPUs hourly from before the window, 16 at 20:10 and 8 again at 20:40, so a change and its return inside one hour are both kept. */
        await WithStoreAsync(
            async (c, ct) =>
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t.at)::bigint, t.at, $1, $2, 960, t.n, t.n, 0, 0, 20, 0, 0
FROM (SELECT g AS at, 8 AS n FROM generate_series($3::timestamp, $4::timestamp, interval '1 hour') AS g
      UNION ALL SELECT $5::timestamp, 16
      UNION ALL SELECT $6::timestamp, 8) AS t",
                    ServerId, Server, DarlingMcpTestData.Naive(Start.AddHours(-2)), DarlingMcpTestData.Naive(Hour(1)),
                    DarlingMcpTestData.Naive(Hour(4).AddMinutes(10)), DarlingMcpTestData.Naive(Hour(4).AddMinutes(40)));
            },
            async (postgres, ct) =>
            {
                var read = await ReadAsync(postgres, ct);
                var projection = await DarlingHeadroomReader.ReadAsync(postgres, ServerId, Start, AsOf, 30, ct);
                Assert.Equal("cpu_count", read.CpuCountSource);
                Assert.Equal(projection.CpuCounts, read.CpuCounts);
                Assert.Equal(Start.AddHours(-1), read.CpuCounts[0].SampleTimeUtc);
                Assert.Contains(new CpuCountSample(Hour(4).AddMinutes(10), 16), read.CpuCounts);
                Assert.Contains(new CpuCountSample(Hour(4).AddMinutes(40), 8), read.CpuCounts);
            });
    }

    [Fact(Timeout = 20000)]
    public async Task TheRead_StopsAtItsOwnDeadline()
    {
        await WithStoreAsync(
            (_, _) => Task.CompletedTask,
            async (postgres, _) =>
            {
                /* The coverage read is held until the read's own deadline cancels it. The test's token never fires inside the timeout. */
                Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> held = async (_, token) =>
                {
                    await Task.Delay(Timeout.Infinite, token);
                    throw new InvalidOperationException("the held coverage read was released without a cancel");
                };
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    DarlingPerfCastResizeReader.ReadAsync(
                        postgres, ServerId, AsOf, Lookback, TimeSpan.FromMilliseconds(200), held, TestContext.Current.CancellationToken));
            });
    }
}
