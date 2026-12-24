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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test works in its own database, made and dropped through ScratchPostgres. */

/// <summary>
/// #13108: below the raw tail <c>get_query_fleet_summary</c> takes a server's Query Store totals from the exact tables, so an interval collected in two
/// hours counts once. The raw tail starts four hours into day three, so the first two days are whole days and the hours after them are single hours.
/// </summary>
public sealed class QueryFleetSummaryQueryStoreExactLiveTests
{
    private const string Hash = "0xQS13108";
    private const int One = -1310801;
    private const int Two = -1310802;

    private sealed record Store(ScratchPostgres Scratch, NpgsqlConnection Connection, NpgsqlDataSource Source, DateTime First) : IAsyncDisposable
    {
        public DateTime RawFrom => First.AddDays(2).AddHours(4);

        public DateTime End => RawFrom.AddHours(2);

        public async ValueTask DisposeAsync()
        {
            await Source.DisposeAsync();
            await Connection.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    private static string At(DateTime value) => ComposeStampLiveSupport.At(value);

    private static async Task<Store> CreateAsync(Func<NpgsqlConnection, DateTime, Task> seed, CancellationToken ct)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #13108 tests.");
        var first = DateTime.SpecifyKind(DateTime.UtcNow.Date.AddDays(-8), DateTimeKind.Unspecified);
        var scratch = await ScratchPostgres.CreateAsync(ComposeStampLiveSupport.BaseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        var store = new Store(scratch, connection, NpgsqlDataSource.Create(scratch.ConnectionString), first);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The live #13108 tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            foreach (var (id, name) in new[] { (One, "exact-one"), (Two, "exact-two") })
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, id, name, ct);
                await ExecAsync(connection,
                    $"INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ({id}, TIMESTAMP '{At(first.AddDays(-1))}', TIMESTAMP '{At(store.End)}')", ct);
                /* The gate wants history a purge margin below the window. */
                await ComposeStampLiveSupport.InsertRowAsync(connection, id, first.AddDays(-3), 900_000 - id, ct);
            }

            await seed(connection, first);

            /* The interval table's own rule: one row per interval, its newest snapshot. */
            await ExecAsync(connection, @"
INSERT INTO collect.query_store_interval_wide
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, module_name, query_hash,
     execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT DISTINCT ON (s.server_id, s.database_name, s.runtime_stats_interval_id)
       s.collection_time, s.server_id, s.database_name, s.query_id, s.plan_id, s.execution_type_desc, s.first_execution_time, s.collection_time, s.module_name, s.query_hash,
       s.execution_count, s.avg_duration_us, s.avg_cpu_time_us, s.max_duration_us, s.max_cpu_time_us, s.replica_role, s.runtime_stats_interval_id, s.interval_start_time_utc
FROM collect.query_store_stats AS s
ORDER BY s.server_id, s.database_name, s.runtime_stats_interval_id, s.collection_time DESC", ct);

            await RefreshAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, first.AddDays(-1), store.RawFrom, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStoreStatsCorrectedHourlyView, first.AddDays(-1), store.RawFrom, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStoreStatsCorrectedDailyView, first, first.AddDays(2), ct);

            var clock = store.End.AddMinutes(30);
            for (var tick = 0; ; tick++)
            {
                Assert.True(tick < 100, "the builders never ran out of work");
                var built = await QueryStoreComposeStamp.RunTickAsync(
                    store.Source, clock, 30, NullLogger.Instance, () => TimeSpan.Zero, ct, new QueryStoreComposeStamp.TickOptions(StoreNow: clock));
                Assert.Equal(0, built.Failed + built.DaysFailed);
                if (built.Built == 0 && built.DaysBuilt == 0)
                {
                    break;
                }
            }

            foreach (var spec in new[] { QueryStoreBackgroundIndexes.HashHourlyHourHash, QueryStoreBackgroundIndexes.HashDailyDayHash })
            {
                await QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, NullLogger.Instance, ct);
            }

            return store;
        }
        catch
        {
            await store.Source.DisposeAsync();
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
            throw;
        }
    }

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.ExecAsync(connection, sql, ct);

    private static Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct) =>
        ExecAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}', TIMESTAMP '{At(from)}', TIMESTAMP '{At(to)}')", ct);

    /// <summary>One interval that starts on the hour, with its running total at each collection. CPU is 1 ms and elapsed 2 ms an execution.</summary>
    private static async Task IntervalAsync(
        NpgsqlConnection connection, int server, string database, long interval, DateTime start, CancellationToken ct, params (int Minute, long Executions)[] collections)
    {
        foreach (var (minute, executions) in collections)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.query_store_stats
                      (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash, query_id, plan_id, execution_type_desc, replica_role,
                       runtime_stats_interval_id, interval_start_time_utc, first_execution_time, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us,
                       interval_end_time_utc)
                  VALUES ($1, $2, $3, 'exact', $4, 'dbo.Proc', $5, $6, $6, 'Regular', 'PRIMARY', $6, $7, $7, $8, 2000, 1000, 2000, 1000, $7 + interval '1 hour')",
                PerformanceMonitor.Collectors.CollectionIdGenerator.Next(), start.AddMinutes(minute), server, database, Hash, interval, start, executions);
        }
    }

    /// <summary>One database on server one: an interval of day one over an hour boundary, one of day two (the daily rollup serves two days or
    /// more), one in the single hours over a boundary, one over the start of the raw tail, and one inside the tail. Counted once each: 10, 2, 4, 5 and 6.</summary>
    private static async Task SeedOneDatabaseAsync(NpgsqlConnection connection, DateTime first, CancellationToken ct)
    {
        var rawFrom = first.AddDays(2).AddHours(4);
        await IntervalAsync(connection, One, "DbA", 1, first.AddHours(10), ct, (20, 7), (65, 10));
        await IntervalAsync(connection, One, "DbA", 5, first.AddDays(1).AddHours(2), ct, (20, 1), (65, 2));
        await IntervalAsync(connection, One, "DbA", 2, rawFrom.AddHours(-3), ct, (40, 2), (70, 4));
        await IntervalAsync(connection, One, "DbA", 3, rawFrom.AddHours(-1), ct, (30, 3), (65, 5));
        await IntervalAsync(connection, One, "DbA", 4, rawFrom.AddHours(1), ct, (5, 1), (25, 6));
    }

    private sealed record Row(string Server, string Database, long Executions, double CpuMs, double ElapsedMs);

    private static async Task<(Row[] Rows, string? Note)> ReadAsync(Store store, DateTime end, int hoursBack, CancellationToken ct)
    {
        var json = await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(
            store.Source, Hash, hoursBack, end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), cancellationToken: ct);
        using var doc = JsonDocument.Parse(json);
        Assert.True(doc.RootElement.TryGetProperty("servers", out var servers), json);
        return (
            servers.EnumerateArray().Select(r => new Row(
                r.GetProperty("server_name").GetString()!, r.GetProperty("database_name").GetString()!, r.GetProperty("execution_count").GetInt64(),
                r.GetProperty("cpu_ms").GetDouble(), r.GetProperty("elapsed_ms").GetDouble())).ToArray(),
            doc.RootElement.GetProperty("query_store").GetProperty("note").GetString());
    }

    [Fact]
    public async Task AnIntervalCollectedInTwoHours_CountsOnce_InDaysInHoursAndAcrossTheStartOfTheRawTail()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await CreateAsync((connection, first) => SeedOneDatabaseAsync(connection, first, ct), ct);

        var (rows, note) = await ReadAsync(store, store.End, 54, ct);
        Assert.Equal(new Row("exact-one", "DbA", 27, 27, 54), Assert.Single(rows));
        Assert.Null(note);

        /* A window too short for the daily rollup, from the middle of a day: 4, 5 and 6. */
        (rows, note) = await ReadAsync(store, store.End, 20, ct);
        Assert.Equal(new Row("exact-one", "DbA", 15, 15, 30), Assert.Single(rows));
        Assert.Null(note);

        /* A window that ends where the tail starts: the interval still open then belongs to the next window. */
        (rows, note) = await ReadAsync(store, store.RawFrom, 52, ct);
        Assert.Equal(new Row("exact-one", "DbA", 16, 16, 32), Assert.Single(rows));
        Assert.Equal(DarlingMcpQueryFleetSummaryTools.ExactHoursNote, note);
    }

    [Fact]
    public async Task SeveralDatabasesOnOneServer_AddUpToItsExactTotal_AndTheSplitIsSaidToBeAnEstimate()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await CreateAsync(async (connection, first) =>
        {
            await IntervalAsync(connection, One, "DbA", 1, first.AddHours(10), ct, (20, 1), (65, 3));
            await IntervalAsync(connection, One, "DbB", 2, first.AddHours(12), ct, (20, 1), (65, 3));
            await IntervalAsync(connection, One, "DbC", 3, first.AddDays(1).AddHours(5), ct, (20, 3), (65, 5));
            await IntervalAsync(connection, Two, "DbA", 4, first.AddHours(10), ct, (20, 2), (65, 7));
            /* Only in the raw tail, so it takes no share. */
            await IntervalAsync(connection, One, "DbTail", 5, first.AddDays(2).AddHours(5), ct, (20, 9));
        }, ct);

        var (rows, note) = await ReadAsync(store, store.End, 54, ct);
        var one = rows.Where(r => r.Server == "exact-one" && r.Database != "DbTail").ToArray();
        Assert.Equal(3, one.Length);
        Assert.Equal((11L, 11.0, 22.0), (one.Sum(r => r.Executions), Math.Round(one.Sum(r => r.CpuMs), 2), Math.Round(one.Sum(r => r.ElapsedMs), 2)));
        Assert.All(one, r => Assert.True(r.Executions > 0));
        Assert.Equal(9, rows.Single(r => r.Database == "DbTail").Executions);
        Assert.Equal(7, rows.Single(r => r.Server == "exact-two").Executions);
        Assert.Equal(DarlingMcpQueryFleetSummaryTools.SplitEstimateNote, note);
    }

    [Fact]
    public async Task AnIntervalThatBeganBeforeTheWindow_AndWasLastCollectedInTheRawTail_CountsOnceInFull()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await CreateAsync(async (connection, first) =>
        {
            /* A one-day interval of day three. The window starts two hours below the raw tail. */
            await IntervalAsync(connection, One, "DbA", 1, first.AddDays(2), ct, (140, 3), (200, 5), (270, 9));
        }, ct);

        var (rows, note) = await ReadAsync(store, store.End, 4, ct);
        Assert.Equal(new Row("exact-one", "DbA", 9, 9, 18), Assert.Single(rows));
        Assert.Null(note);
    }

    [Fact]
    public async Task AtTheStartOfTheRawTail_AMissedHourLosesNoInterval_AndAServerClockThatRunsAheadCountsNoneTwice()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await CreateAsync(async (connection, first) =>
        {
            var rawFrom = first.AddDays(2).AddHours(4);
            /* Server one was not collected in the last hour below the tail. */
            await IntervalAsync(connection, One, "DbA", 1, rawFrom.AddHours(-2), ct, (30, 3), (125, 5));
            /* Server two's interval starts with the tail by its own clock and was collected five minutes before that. */
            await IntervalAsync(connection, Two, "DbA", 2, rawFrom, ct, (-5, 4));
        }, ct);

        var (rows, note) = await ReadAsync(store, store.End, 20, ct);
        Assert.Equal((5L, 4L), (rows.Single(r => r.Server == "exact-one").Executions, rows.Single(r => r.Server == "exact-two").Executions));
        Assert.Null(note);

        await ExecAsync(store.Connection, $"DELETE FROM collect.query_store_compose_stamp_hours WHERE hour = TIMESTAMP '{At(store.RawFrom.AddHours(-1))}'", ct);
        (rows, _) = await ReadAsync(store, store.End, 20, ct);
        Assert.Equal(5, rows.Single(r => r.Server == "exact-one").Executions);
    }

    [Fact]
    public async Task ATableWithoutItsValidIndex_IsNotRead_AndItsHoursKeepTheRollupAndItsNote()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await CreateAsync(async (connection, first) =>
        {
            var rawFrom = first.AddDays(2).AddHours(4);
            await IntervalAsync(connection, One, "DbA", 1, first.AddHours(10), ct, (20, 7), (65, 10));
            await IntervalAsync(connection, One, "DbA", 5, first.AddDays(1).AddHours(2), ct, (20, 1), (65, 2));
            await IntervalAsync(connection, One, "DbA", 2, rawFrom.AddHours(-3), ct, (40, 2), (70, 4));
        }, ct);

        var (rows, note) = await ReadAsync(store, store.End, 54, ct);
        Assert.Equal(16, Assert.Single(rows).Executions);
        Assert.Null(note);

        /* What a stopped build leaves. The days are the rollup's 20, the hours stay exact, also those of a day the daily rollup does not serve. */
        await ExecAsync(store.Connection, $"UPDATE pg_index SET indisvalid = false WHERE indexrelid = '{QueryStoreBackgroundIndexes.HashDailyDayHashIndexName}'::regclass", ct);
        (rows, note) = await ReadAsync(store, store.End, 54, ct);
        Assert.Equal(24, Assert.Single(rows).Executions);
        Assert.Equal(DarlingMcpQueryFleetSummaryTools.RollupCountingNote, note);
        (rows, note) = await ReadAsync(store, store.End, 32, ct);
        Assert.Equal(6, Assert.Single(rows).Executions);
        Assert.Null(note);

        /* The other way round: the days are exact, the hours are the rollup's 6. */
        await ExecAsync(store.Connection, $"UPDATE pg_index SET indisvalid = true WHERE indexrelid = '{QueryStoreBackgroundIndexes.HashDailyDayHashIndexName}'::regclass", ct);
        await ExecAsync(store.Connection, "DROP INDEX " + QueryStoreBackgroundIndexes.HashHourlyHourHashIndexName, ct);
        (rows, note) = await ReadAsync(store, store.End, 54, ct);
        Assert.Equal(18, Assert.Single(rows).Executions);
        Assert.Equal(DarlingMcpQueryFleetSummaryTools.RollupCountingNote, note);
    }

    [Fact]
    public async Task AnExactReadThatRunsOutOfTime_LeavesTheRollupAndItsNote()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await CreateAsync((connection, first) => SeedOneDatabaseAsync(connection, first, ct), ct);

        await using var holder = new NpgsqlConnection(store.Scratch.ConnectionString);
        await holder.OpenAsync(ct);
        await using var held = await holder.BeginTransactionAsync(ct);
        await ExecAsync(holder, "LOCK TABLE collect.query_store_hash_hourly IN ACCESS EXCLUSIVE MODE", ct);

        var (rows, _) = await DarlingMcpQueryFleetSummaryTools.ReadQueryStoreSplitAsync(
            store.Source, DarlingMcpQueryFleetSummaryTools.BuildQueryStoreTailSql(byServerIndex: false), DarlingMcpQueryFleetSummaryTools.BuildQueryStoreRestSql(mid: false),
            Hash, store.End.AddHours(-54), store.End, store.RawFrom, 50, ct,
            exactTailSql: DarlingMcpQueryFleetSummaryTools.BuildQueryStoreTailSql(byServerIndex: false, straddlers: true), exactReadSeconds: 2);
        Assert.Equal(35, Assert.Single(rows).Executions);
        Assert.Equal(DarlingMcpQueryFleetSummaryTools.RollupCountingNote, DarlingMcpQueryFleetSummaryTools.QueryStoreCountingNote(rows, store.End, store.RawFrom));
    }

    [Fact]
    public async Task AnHourThatIsNotBuilt_KeepsTheRollupAndItsNote_AndSoDoesAStoreWithoutTheExactTables()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await CreateAsync((connection, first) => SeedOneDatabaseAsync(connection, first, ct), ct);

        /* The first hour of the second interval is the rollup's (2), its last hour is exact (4). */
        await ExecAsync(store.Connection, $"DELETE FROM collect.query_store_compose_stamp_hours WHERE hour = TIMESTAMP '{At(store.RawFrom.AddHours(-3))}'", ct);
        var (rows, note) = await ReadAsync(store, store.End, 54, ct);
        Assert.Equal(29, Assert.Single(rows).Executions);
        Assert.Equal(DarlingMcpQueryFleetSummaryTools.RollupCountingNote, note);

        /* A window that ends below the tail says both, each of its own hours. */
        (_, note) = await ReadAsync(store, store.RawFrom, 52, ct);
        Assert.Equal(DarlingMcpQueryFleetSummaryTools.RollupCountingNote + " " + DarlingMcpQueryFleetSummaryTools.ExactHoursNote, note);

        /* An hour of day one is missing, so the whole day is the rollup's: 17 and not 10. */
        await ExecAsync(store.Connection, $"DELETE FROM collect.query_store_compose_stamp_hours WHERE hour = TIMESTAMP '{At(store.First.AddHours(3))}'", ct);
        (rows, _) = await ReadAsync(store, store.End, 54, ct);
        Assert.Equal(36, Assert.Single(rows).Executions);

        /* The rollup's own answer: 17, 3, 6 and 3, and the tail's 6. */
        await ExecAsync(store.Connection, "DROP TABLE collect.query_store_hash_hourly", ct);
        (rows, note) = await ReadAsync(store, store.End, 54, ct);
        Assert.Equal(35, Assert.Single(rows).Executions);
        Assert.Equal(DarlingMcpQueryFleetSummaryTools.RollupCountingNote, note);
    }
}
