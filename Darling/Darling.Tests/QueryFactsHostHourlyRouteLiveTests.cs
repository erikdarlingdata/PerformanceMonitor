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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11356: QUERY_SPILLS, QUERY_HIGH_DOP, the spill ranking and BAD_ACTOR read the whole hours of their window from the hourly host rollup and
/// the edge hours from raw, and sum the same rows as the raw read: every row with an interval, whether or not it completed an execution.
/// Each test seeds raw rows over six hours, builds the rollup with the tick, and reads through the statements or the collector.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres. */
public sealed class QueryFactsHostHourlyRouteLiveTests
{
    private const int ServerId = 11356;
    private const int CappedServerId = 11357;
    private const int RetentionDays = 30;

    private static readonly DateTime H8 = new(2026, 9, 15, 8, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime H9 = H8.AddHours(1);
    private static readonly DateTime H11 = H8.AddHours(3);
    private static readonly DateTime H12 = H8.AddHours(4);
    private static readonly DateTime H13 = H8.AddHours(5);

    /// <summary>The window opens inside hour 8 and ends inside hour 13, so hours 9 to 12 are whole and hours 8 and 13 are edges.</summary>
    private static readonly DateTime WindowStart = H8.AddMinutes(30);
    private static readonly DateTime WindowEnd = H13.AddMinutes(30);
    private static readonly DateTime TickNow = H13.AddHours(2).AddMinutes(5);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static NpgsqlParameter P(NpgsqlDbType type, object? value) => new() { NpgsqlDbType = type, Value = value ?? DBNull.Value };

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static long _collectionId = 1;

    private static Task SeedAsync(
        NpgsqlConnection connection, int serverId, DateTime at, string database, string hash, long spills, long executions, long cpu, int? maxDop, int interval, CancellationToken ct) =>
        ExecAsync(connection, @"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, delta_logical_reads, delta_spills, max_dop, sample_interval_seconds)
VALUES ($1, $2, $3, 'route-11356', $4, $5, $5, $6, $6, $7, 0, $8, $9, $10)",
            ct,
            P(NpgsqlDbType.Bigint, Interlocked.Increment(ref _collectionId)), P(NpgsqlDbType.Timestamp, at), P(NpgsqlDbType.Integer, serverId),
            P(NpgsqlDbType.Text, database), P(NpgsqlDbType.Text, hash), P(NpgsqlDbType.Bigint, cpu), P(NpgsqlDbType.Bigint, executions),
            P(NpgsqlDbType.Bigint, spills), P(NpgsqlDbType.Integer, maxDop), P(NpgsqlDbType.Integer, interval));

    /// <summary>
    /// The rows of one server. Inside the window (spills, executions, cpu):
    /// <code>
    /// 08:40  h1  2   10  100        edge hour, raw
    /// 09:10  h1  3   10  100  dop 12
    /// 10:10  h2  0   0   50         no completed execution: it counts
    /// 11:10  h2  5   5   50
    /// 12:10  h3  0   200 4000000    a bad actor
    /// 13:10  h1  1   1   10         edge hour, raw
    /// </code>
    /// Left out: 08:10 and 13:50 (outside the window, in hours the rollup holds whole) and a restart row (interval 0) in hour 10.
    /// Spills 2+3+0+5+0+1 = 11, executions 10+10+0+5+200+1 = 226, cpu 100+100+50+50+4000000+10 = 4000310. The spilling keys are h1 and h2.
    /// </summary>
    private static async Task SeedWindowAsync(NpgsqlConnection c, int serverId, CancellationToken ct)
    {
        await SeedAsync(c, serverId, H8.AddMinutes(10), "dbA", "h9", 40, 40, 400, 4, 300, ct);
        await SeedAsync(c, serverId, H8.AddMinutes(40), "dbA", "h1", 2, 10, 100, 4, 300, ct);
        await SeedAsync(c, serverId, H9.AddMinutes(10), "dbA", "h1", 3, 10, 100, 12, 300, ct);
        await SeedAsync(c, serverId, H9.AddHours(1).AddMinutes(10), "dbA", "h2", 0, 0, 50, 2, 300, ct);
        await SeedAsync(c, serverId, H9.AddHours(1).AddMinutes(20), "dbA", "h5", 77, 7, 700, 16, 0, ct);
        await SeedAsync(c, serverId, H11.AddMinutes(10), "dbA", "h2", 5, 5, 50, 2, 300, ct);
        await SeedAsync(c, serverId, H12.AddMinutes(10), "dbA", "h3", 0, 200, 4_000_000, 3, 300, ct);
        await SeedAsync(c, serverId, H13.AddMinutes(10), "dbA", "h1", 1, 1, 10, 4, 300, ct);
        await SeedAsync(c, serverId, H13.AddMinutes(50), "dbA", "h4", 99, 99, 990, 4, 300, ct);
    }

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, NpgsqlDataSource Postgres)> OpenAsync(CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await ExecAsync(connection, "SET search_path = " + PgSchemaGenerator.SearchPath, ct);
        await ExecAsync(connection, @"
INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES ($1, 'route-11356', TRUE), ($2, 'route-11357', TRUE)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE", ct, P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Integer, CappedServerId));
        return (scratch, connection, NpgsqlDataSource.Create(scratch.ConnectionString));
    }

    private static async Task BuildRollupAsync(NpgsqlConnection connection, NpgsqlDataSource postgres, CancellationToken ct)
    {
        await QueryStatsLedgerSeed.SeedAsync(connection, H8, H13.AddHours(1), ct);
        var tick = await QueryStatsHostHourly.RunTickAsync(postgres, TickNow, RetentionDays, NullLogger.Instance, ct);
        Assert.Equal(0, tick.Failed);
        await AssertWindowHoursBuiltAsync(connection, ServerId, ct);
    }

    /// <summary>Hours 8 to 13 are built for the server: the tick records every closed hour it plans, so the six hours of the window are among them.</summary>
    private static async Task AssertWindowHoursBuiltAsync(NpgsqlConnection connection, int serverId, CancellationToken ct) =>
        Assert.Equal(6L, await new NpgsqlCommand(
            $"SELECT count(*) FROM {QueryStatsHostHourly.BuiltTable} WHERE server_id = {serverId} AND bucket >= '{H8:yyyy-MM-dd HH:mm:ss}' AND bucket < '{H13.AddHours(1):yyyy-MM-dd HH:mm:ss}'", connection).ExecuteScalarAsync(ct));

    /// <summary>Takes the middle hours (9 to 12) out of raw, so only the rollup can still say what they held.</summary>
    private static Task DeleteRawMiddleAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct) =>
        ExecAsync(connection, "DELETE FROM collect.query_stats WHERE collection_time >= $1 AND collection_time < $2", ct,
            P(NpgsqlDbType.Timestamp, from), P(NpgsqlDbType.Timestamp, to));

    private static async Task<List<object?[]>> ReadAsync(NpgsqlConnection connection, string sql, int serverId, bool withMid, CancellationToken ct, DateTime? midEnd = null)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(P(NpgsqlDbType.Integer, serverId));
        command.Parameters.Add(P(NpgsqlDbType.Timestamp, WindowStart));
        command.Parameters.Add(P(NpgsqlDbType.Timestamp, WindowEnd));
        if (withMid)
        {
            command.Parameters.Add(P(NpgsqlDbType.Timestamp, H9));
            command.Parameters.Add(P(NpgsqlDbType.Timestamp, midEnd ?? H13));
        }

        if (sql == PgFactCollector.QueryStatsSql || sql == PgFactCollector.QueryStatsHostHourlySql)
        {
            command.Parameters.Add(P(NpgsqlDbType.Bigint, null));
        }

        var rows = new List<object?[]>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var values = new object?[reader.FieldCount];
            for (var i = 0; i < values.Length; i++)
            {
                values[i] = reader.IsDBNull(i) ? null : reader.GetValue(i) is string text ? text : Convert.ToInt64(Math.Round(Convert.ToDouble(reader.GetValue(i), System.Globalization.CultureInfo.InvariantCulture)));
            }

            rows.Add(values);
        }

        return rows;
    }

    private static readonly object?[] QueryStatsFigures = { 11L, 1L, 2L, 226L, 4000310L };

    /// <summary>
    /// The rollup read and the raw read give the same figures when both hold the rows, and the rollup read still gives them when hours 9 to 12 are
    /// gone from raw (the old read would lose them). The 08:10 and 13:50 rows sit in the edge hours the rollup holds whole: a read that took the edge
    /// hours from the rollup would add them.
    /// </summary>
    [Fact]
    public async Task QueryStatsRead_ReadsWholeHoursFromTheRollup_AndEdgesFromRaw()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live host hourly route test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;
        await SeedWindowAsync(c, ServerId, ct);
        await BuildRollupAsync(c, postgres, ct);

        AssertRows(new[] { QueryStatsFigures }, await ReadAsync(c, PgFactCollector.QueryStatsSql, ServerId, false, ct));
        AssertRows(new[] { QueryStatsFigures }, await ReadAsync(c, PgFactCollector.QueryStatsHostHourlySql, ServerId, true, ct));

        await DeleteRawMiddleAsync(c, H9, H13, ct);
        AssertRows(new[] { QueryStatsFigures }, await ReadAsync(c, PgFactCollector.QueryStatsHostHourlySql, ServerId, true, ct));
        Assert.NotEqual(11L, (await ReadAsync(c, PgFactCollector.QueryStatsSql, ServerId, false, ct))[0][0]);
    }

    [Fact]
    public async Task SpillRankingAndBadActorReads_ReadWholeHoursFromTheRollup()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live host hourly route test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;
        await SeedWindowAsync(c, ServerId, ct);
        await BuildRollupAsync(c, postgres, ct);
        var rankedRaw = await ReadAsync(c, PgFactCollector.QuerySpillsRankedSql, ServerId, false, ct);
        var badActorRaw = await ReadAsync(c, PgFactCollector.BadActorSql, ServerId, false, ct);

        await DeleteRawMiddleAsync(c, H9, H13, ct);

        /* h1 spilled 2+3+1, h2 spilled 5. */
        var ranked = await ReadAsync(c, PgFactCollector.QuerySpillsRankedHostHourlySql, ServerId, true, ct);
        AssertRows(new[] { new object?[] { "dbA", "h1", 6L }, new object?[] { "dbA", "h2", 5L } }, ranked);
        AssertRows(rankedRaw, ranked);

        /* Only h3 reaches 100 executions: 4000000 us over 200 executions is 20 ms each. */
        var badActor = await ReadAsync(c, PgFactCollector.BadActorHostHourlySql, ServerId, true, ct);
        Assert.Single(badActor);
        AssertRows(new[] { new object?[] { "dbA", "h3", 200L, 20L, 20L, 0L, 4000000L, 0L, 0L, 3L } }, badActor);
        AssertRows(badActorRaw, badActor);
    }

    /// <summary>
    /// The collector end to end, with hours 9 to 12 gone from raw: the facts carry the full figures. An hour with no build row at the end of the
    /// span reads raw, so it keeps its rows, and a late row in a middle hour (the collector adds its batch to the ledger, which then no longer matches the build) sends the whole read to raw.
    /// </summary>
    [Fact]
    public async Task Collector_ReadsTheRollup_AnUnbuiltEndHourFromRaw_AndALateRowInTheMiddleFromRaw()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live host hourly route test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;
        await SeedWindowAsync(c, ServerId, ct);
        await BuildRollupAsync(c, postgres, ct);
        var collector = new PgFactCollector(postgres);

        async Task<List<Fact>> FactsAsync() => await collector.CollectFactsAsync(new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = "route-11356",
            TimeRangeStart = WindowStart,
            TimeRangeEnd = WindowEnd,
            ServerUtcOffset = TimeSpan.Zero,
        });

        /* Hours 9 to 11 are gone from raw and read from the rollup. Hour 12 has no build and no rollup rows, and keeps its raw rows. */
        await DeleteRawMiddleAsync(c, H9, H12, ct);
        await ExecAsync(c, "DELETE FROM collect.query_stats_host_hourly WHERE bucket = $1", ct, P(NpgsqlDbType.Timestamp, H12));
        await ExecAsync(c, "DELETE FROM collect.query_stats_host_hourly_built WHERE bucket = $1", ct, P(NpgsqlDbType.Timestamp, H12));

        var facts = await FactsAsync();
        var spills = facts.Single(f => f.Key == "QUERY_SPILLS");
        Assert.Equal(11.0, spills.Value);
        Assert.Equal(new[] { "dbA/h1", "dbA/h2" }, spills.Ranked.Select(r => r.ObjectName).ToArray());
        Assert.Equal(226.0, spills.Metadata["total_executions"]);
        Assert.Equal(1.0, facts.Single(f => f.Key == "QUERY_HIGH_DOP").Value);
        Assert.Equal(200.0, facts.Single(f => f.Key == "BAD_ACTOR_h3").Metadata["execution_count"]);

        /* A late row in hour 10: the ledger moves, the build no longer matches it, and the read takes the whole window from raw. Raw has lost
           hours 9 to 11, so the figures drop to what raw alone holds, which shows the read did go to raw. */
        await SeedAsync(c, ServerId, H9.AddHours(1).AddMinutes(30), "dbA", "h6", 4, 4, 40, 2, 300, ct);
        await ExecAsync(c, "UPDATE collect.query_stats_hour_ledger SET n = n + 1 WHERE server_id = $1 AND bucket = $2", ct,
            P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Timestamp, H9.AddHours(1)));
        var late = await FactsAsync();
        Assert.Equal(2.0 + 0.0 + 1.0 + 4.0, late.Single(f => f.Key == "QUERY_SPILLS").Value);
    }

    /// <summary>
    /// #11356: a rollup that does not reach back to the window's first hours (its horizon is shorter than the window) is still read for the hours
    /// it holds. Hours 8 to 10 have no rollup rows, so the span starts at hour 11 and the raw edge reads hours 9 and 10. With hours 11 and 12 gone from raw
    /// the collector's totals are the full ones only if those hours came from the rollup. A hole after the first complete hour still reads raw alone.
    /// </summary>
    [Fact]
    public async Task Collector_ReadsTheRollupFromTheFirstCompleteHour_AndAHoleAfterItFromRaw()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live host hourly route test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;
        await SeedWindowAsync(c, ServerId, ct);
        await BuildRollupAsync(c, postgres, ct);

        await ExecAsync(c, "DELETE FROM collect.query_stats_host_hourly WHERE bucket < $1", ct, P(NpgsqlDbType.Timestamp, H11));
        await ExecAsync(c, "DELETE FROM collect.query_stats_host_hourly_built WHERE bucket < $1", ct, P(NpgsqlDbType.Timestamp, H11));

        await using (var transaction = await c.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct))
        {
            var mid = await QueryStatsHostHourly.UsableMidAsync(c, transaction, ServerId, H9, H13, 30, ct);
            Assert.Equal((H11, H13), mid);
            Assert.Null(await QueryStatsHostHourly.UsableMidEndAsync(c, transaction, ServerId, H9, H13, 30, ct));
            await transaction.CommitAsync(ct);
        }

        var collector = new PgFactCollector(postgres);
        async Task<List<Fact>> FactsAsync() => await collector.CollectFactsAsync(new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = "route-11356",
            TimeRangeStart = WindowStart,
            TimeRangeEnd = WindowEnd,
            ServerUtcOffset = TimeSpan.Zero,
        });

        await DeleteRawMiddleAsync(c, H11, H13, ct);
        var facts = await FactsAsync();
        var spills = facts.Single(f => f.Key == "QUERY_SPILLS");
        Assert.Equal(11.0, spills.Value);
        Assert.Equal(new[] { "dbA/h1", "dbA/h2" }, spills.Ranked.Select(r => r.ObjectName).ToArray());
        Assert.Equal(226.0, spills.Metadata["total_executions"]);
        Assert.Equal(200.0, facts.Single(f => f.Key == "BAD_ACTOR_h3").Metadata["execution_count"]);

        /* A late row in hour 12, after the first complete hour: the whole window reads raw, which has lost hours 11 and 12. */
        await ExecAsync(c, "UPDATE collect.query_stats_hour_ledger SET n = n + 1 WHERE server_id = $1 AND bucket = $2", ct,
            P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Timestamp, H12));
        await using (var transaction = await c.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct))
        {
            Assert.Null(await QueryStatsHostHourly.UsableMidAsync(c, transaction, ServerId, H9, H13, 30, ct));
            await transaction.CommitAsync(ct);
        }

        Assert.Equal(2.0 + 3.0 + 0.0 + 1.0, (await FactsAsync()).Single(f => f.Key == "QUERY_SPILLS").Value);
    }

    /// <summary>
    /// A server whose max DOP setting is above the floor reads raw, because the rollup keeps one maximum per hour. Its hour 9 holds a reading of 12
    /// and one of 16 for one query under a setting of 12: the per-row test counts the 12, the hourly maximum of 16 would not.
    /// </summary>
    [Fact]
    public async Task Collector_KeepsAServerWithAMaxDopAboveTheFloorOnRaw()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live host hourly route test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;
        foreach (var hour in new[] { H8, H9, H9.AddHours(1), H11, H12, H13 })
        {
            await SeedAsync(c, ServerId, hour.AddMinutes(5), "dbA", "pad", 0, 1, 1, 1, 300, ct);
            await SeedAsync(c, CappedServerId, hour.AddMinutes(5), "dbA", "pad", 0, 1, 1, 1, 300, ct);
        }

        await SeedAsync(c, CappedServerId, H9.AddMinutes(20), "dbA", "hq", 0, 1, 1, 12, 300, ct);
        await SeedAsync(c, CappedServerId, H9.AddMinutes(30), "dbA", "hq", 0, 1, 1, 16, 300, ct);
        await ExecAsync(c, @"
INSERT INTO collect.server_config
    (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1, $2, $3, 'route-11357', 'max degree of parallelism', 12, 12, true, false)",
            ct, P(NpgsqlDbType.Bigint, Interlocked.Increment(ref _collectionId)), P(NpgsqlDbType.Timestamp, H8), P(NpgsqlDbType.Integer, CappedServerId));
        await QueryStatsLedgerSeed.SeedAsync(c, H8, H13.AddHours(1), ct);
        var tick = await QueryStatsHostHourly.RunTickAsync(postgres, TickNow, RetentionDays, NullLogger.Instance, ct);
        Assert.Equal(0, tick.Failed);
        await AssertWindowHoursBuiltAsync(c, CappedServerId, ct);

        var facts = await new PgFactCollector(postgres).CollectFactsAsync(new AnalysisContext
        {
            ServerId = CappedServerId,
            ServerName = "route-11357",
            TimeRangeStart = WindowStart,
            TimeRangeEnd = WindowEnd,
            ServerUtcOffset = TimeSpan.Zero,
        });
        Assert.Equal(1.0, facts.Single(f => f.Key == "QUERY_HIGH_DOP").Value);
    }

    /// <summary>
    /// #13799: max DOP 0 on 12 online schedulers of 64 CPUs. One server's hour 9 holds a 12 and a 39 for one query and a lone 39 for another: only the first
    /// counts, so its read is raw. A server with no reading above 12 keeps the rollup.
    /// </summary>
    [Fact]
    public async Task Collector_CountsARealReadingBesideAnImpossibleOne_AndKeepsTheRollupWithoutOne()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live host hourly route test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;
        foreach (var serverId in new[] { ServerId, CappedServerId })
        {
            foreach (var hour in new[] { H8, H9, H9.AddHours(1), H11, H12, H13 })
            {
                await SeedAsync(c, serverId, hour.AddMinutes(5), "dbA", "pad", 0, 1, 1, 1, 300, ct);
            }

            await SeedAsync(c, serverId, H9.AddMinutes(20), "dbA", "hq", 0, 1, 1, 12, 300, ct);
            await ExecAsync(c, @"
INSERT INTO collect.server_config
    (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1, $2, $3, 'route', 'max degree of parallelism', 0, 0, true, false)",
                ct, P(NpgsqlDbType.Bigint, Interlocked.Increment(ref _collectionId)), P(NpgsqlDbType.Timestamp, H8), P(NpgsqlDbType.Integer, serverId));
            await ExecAsync(c, "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, cpu_count) VALUES ($1, $2, $3, 'route', 64)",
                ct, P(NpgsqlDbType.Bigint, Interlocked.Increment(ref _collectionId)), P(NpgsqlDbType.Timestamp, H8), P(NpgsqlDbType.Integer, serverId));
            await ExecAsync(c, "INSERT INTO collect.cpu_scheduler_stats (collection_id, collection_time, server_id, server_name, scheduler_count) VALUES ($1, $2, $3, 'route', 12)",
                ct, P(NpgsqlDbType.Bigint, Interlocked.Increment(ref _collectionId)), P(NpgsqlDbType.Timestamp, H13), P(NpgsqlDbType.Integer, serverId));
        }

        await SeedAsync(c, CappedServerId, H9.AddMinutes(30), "dbA", "hq", 0, 1, 1, 39, 300, ct);
        await SeedAsync(c, CappedServerId, H9.AddMinutes(30), "dbA", "hz", 0, 1, 1, 39, 300, ct);
        await QueryStatsLedgerSeed.SeedAsync(c, H8, H13.AddHours(1), ct);
        var tick = await QueryStatsHostHourly.RunTickAsync(postgres, TickNow, RetentionDays, NullLogger.Instance, ct);
        Assert.Equal(0, tick.Failed);
        await AssertWindowHoursBuiltAsync(c, ServerId, ct);
        await AssertWindowHoursBuiltAsync(c, CappedServerId, ct);

        var collector = new PgFactCollector(postgres);
        foreach (var (serverId, route) in new[] { (ServerId, ReadRoute.Rollup), (CappedServerId, ReadRoute.Raw) })
        {
            var timeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp);
            var facts = await collector.CollectFactsAsync(new AnalysisContext
            {
                ServerId = serverId,
                ServerName = "route",
                TimeRangeStart = WindowStart,
                TimeRangeEnd = WindowEnd,
                ServerUtcOffset = TimeSpan.Zero,
                ReadTimeline = timeline
            });
            Assert.Equal(1.0, facts.Single(f => f.Key == "QUERY_HIGH_DOP").Value);
            var routes = timeline.Snapshot().Single(t => t.Stage == ReadTimeline.FamilyStage && t.Name == "query_stats").Routes!;
            Assert.Equal(route, routes.Single(n => n.Read == "totals").Route);
        }
    }

    /// <summary>
    /// #11356: the call's timeline names the route each query family read took, and why a read that could have used the rollup took raw:
    /// a window with no whole-hour span, a max DOP setting above the floor, an hour inside the span that is not whole, a span the rollup has
    /// not built and a store with no rollup. The reasons run in that order on one store, each undone before the next.
    /// </summary>
    [Fact]
    public async Task Collector_RecordsTheRouteEachQueryFamilyReadTook_AndWhyItTookRaw()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live host hourly route test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;
        await SeedWindowAsync(c, ServerId, ct);
        await BuildRollupAsync(c, postgres, ct);
        var collector = new PgFactCollector(postgres);

        async Task<IReadOnlyList<RouteNote>> NotesAsync(string family, DateTime end)
        {
            var timeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp);
            await collector.CollectFactsAsync(new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = "route-11356",
                TimeRangeStart = WindowStart,
                TimeRangeEnd = end,
                ServerUtcOffset = TimeSpan.Zero,
                ReadTimeline = timeline
            });
            return timeline.Snapshot().Single(t => t.Stage == ReadTimeline.FamilyStage && t.Name == family).Routes!;
        }

        /* A window of one whole hour has no span worth reading from the rollup. */
        var short1 = await NotesAsync("bad_actor", H8.AddHours(2).AddMinutes(30));
        Assert.Equal((ReadRoute.Raw, ReadRoute.NoWholeHourSpan), (Assert.Single(short1).Route, short1[0].RawReason));

        /* The built hours of the window: the totals, the spill ranking and the bad actor read come from the rollup. */
        var queryStats = await NotesAsync("query_stats", WindowEnd);
        Assert.Equal(new[] { "totals", "spill ranking" }, queryStats.Select(n => n.Read).ToArray());
        Assert.All(queryStats, n => Assert.Equal((ReadRoute.Rollup, (string?)null), (n.Route, n.RawReason)));
        var badActor = Assert.Single(await NotesAsync("bad_actor", WindowEnd));
        Assert.Equal((ReadRoute.Rollup, (string?)null), (badActor.Route, badActor.RawReason));

        /* A max DOP setting above the floor keeps the totals on raw, and the bad actor read does not care. */
        await ExecAsync(c, @"
INSERT INTO collect.server_config
    (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1, $2, $3, 'route-11356', 'max degree of parallelism', 12, 12, true, false)",
            ct, P(NpgsqlDbType.Bigint, Interlocked.Increment(ref _collectionId)), P(NpgsqlDbType.Timestamp, H8), P(NpgsqlDbType.Integer, ServerId));
        var capped = await NotesAsync("query_stats", WindowEnd);
        Assert.Equal((ReadRoute.Raw, ReadRoute.MaxDopAboveFloor), (capped.Single(n => n.Read == "totals").Route, capped.Single(n => n.Read == "totals").RawReason));
        Assert.Equal(ReadRoute.Rollup, Assert.Single(await NotesAsync("bad_actor", WindowEnd)).Route);
        await ExecAsync(c, "DELETE FROM collect.server_config WHERE server_id = $1", ct, P(NpgsqlDbType.Integer, ServerId));

        /* A late row in hour 10 makes the build no longer match the ledger, and an hour inside the span that is not whole sends the read to raw. */
        await ExecAsync(c, "UPDATE collect.query_stats_hour_ledger SET n = n + 1 WHERE server_id = $1 AND bucket = $2", ct,
            P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Timestamp, H9.AddHours(1)));
        var hole = Assert.Single(await NotesAsync("bad_actor", WindowEnd));
        Assert.Equal((ReadRoute.Raw, ReadRoute.HoleInSpan), (hole.Route, hole.RawReason));
        await ExecAsync(c, "UPDATE collect.query_stats_hour_ledger SET n = n - 1 WHERE server_id = $1 AND bucket = $2", ct,
            P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Timestamp, H9.AddHours(1)));

        /* Hours 9 to 12 with no build at all leave no whole hour for the rollup. */
        await ExecAsync(c, "DELETE FROM collect.query_stats_host_hourly_built WHERE bucket >= $1 AND bucket < $2", ct,
            P(NpgsqlDbType.Timestamp, H9), P(NpgsqlDbType.Timestamp, H13));
        var unbuilt = Assert.Single(await NotesAsync("bad_actor", WindowEnd));
        Assert.Equal((ReadRoute.Raw, ReadRoute.Unbuilt), (unbuilt.Route, unbuilt.RawReason));

        /* A store with no rollup table at all. */
        await ExecAsync(c, "DROP TABLE collect.query_stats_host_hourly_built CASCADE", ct);
        var missing = Assert.Single(await NotesAsync("bad_actor", WindowEnd));
        Assert.Equal((ReadRoute.Raw, ReadRoute.RollupMissing), (missing.Route, missing.RawReason));
    }

    private static void AssertRows(IReadOnlyList<object?[]> expected, IReadOnlyList<object?[]> actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        for (var i = 0; i < expected.Count; i++)
        {
            Assert.True(expected[i].SequenceEqual(actual[i]), $"Row {i}: expected [{string.Join(", ", expected[i])}] but read [{string.Join(", ", actual[i])}].");
        }
    }
}
