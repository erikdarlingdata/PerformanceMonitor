/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the Darling performance monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11344: the query stats and procedure stats fact reads count queries and procedures as one row per query (or procedure) grouped
/// in a subquery, where they used to <c>COUNT(DISTINCT ...)</c> over every snapshot row. The counts do not move, so the first two tests
/// run <see cref="PgFactCollector.QueryStatsSql"/> and <see cref="PgFactCollector.ProcedureStatsSql"/> on seeded rows and compare every
/// output column with figures worked out by hand: they pass on the old statements and the new. The third test sees the read's
/// planner setting from inside the read, so it fails on a read that sends the statement outside the transaction that sets it.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres, so none shares rows with another class. */
public sealed class QueryAndProcedureStatsGroupedReadLiveTests
{
    private static readonly DateTime WindowStart = new(2026, 3, 10, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowEnd = WindowStart.AddHours(10);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static NpgsqlParameter P(NpgsqlDbType type, object? value) => new() { NpgsqlDbType = type, Value = value ?? DBNull.Value };

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static Task SeedQueryStatsAsync(
        NpgsqlConnection connection, int serverId, string? database, string? hash, DateTime time, int? maxDop, long spills, long executions, long cpu, CancellationToken ct) =>
        ExecAsync(connection, @"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
     sql_handle, plan_handle, query_text, delta_execution_count, delta_worker_time, delta_elapsed_time,
     delta_logical_reads, delta_logical_writes, delta_physical_reads, delta_rows, delta_spills,
     min_dop, max_dop, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time)
VALUES
    ($1, $2, $3, 'grouped-read', $4, $5, '0xPLAN', '0xSQLH', '0xPLANH', 'SELECT 1', $6, $7, $7, 0, 0, 0, 0, $8, 1, $9, 1, 1, 1, 1)",
            ct,
            P(NpgsqlDbType.Bigint, CollectionIdGenerator.Next()), P(NpgsqlDbType.Timestamp, time), P(NpgsqlDbType.Integer, serverId),
            P(NpgsqlDbType.Text, database), P(NpgsqlDbType.Text, hash), P(NpgsqlDbType.Bigint, executions), P(NpgsqlDbType.Bigint, cpu),
            P(NpgsqlDbType.Bigint, spills), P(NpgsqlDbType.Integer, maxDop));

    private static Task SeedMaxDopAsync(NpgsqlConnection connection, int serverId, DateTime captureTime, long value, CancellationToken ct) =>
        ExecAsync(connection, @"
INSERT INTO collect.server_config
    (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1, $2, $3, 'grouped-read', 'max degree of parallelism', $4, $4, true, false)",
            ct,
            P(NpgsqlDbType.Bigint, CollectionIdGenerator.Next()), P(NpgsqlDbType.Timestamp, captureTime), P(NpgsqlDbType.Integer, serverId), P(NpgsqlDbType.Bigint, value));

    /// <summary>
    /// The rows of one server. In the window (the rows seen at hour 1 to 6 of ten):
    /// <code>
    ///  #  database  hash  dop  spills  exec  cpu
    ///  1  dbA       h1    12   3       10    100   h1 is seen in five snapshots, at dop 12, 12, 4, 12, 12
    ///  2  dbA       h1    12   0       10    100
    ///  3  dbA       h1    4    3       10    100
    ///  4  dbA       h1    12   0       10    100
    ///  5  dbA       h1    12   0       10    100
    ///  6  dbA       h2    16   7       5     50
    ///  7  dbA       h3    9    0       5     50
    ///  8  dbA       h4    8    0       5     50    8 is not above the floor
    ///  9  NULL      h5    10   0       2     20    a NULL database
    /// 10  dbB       NULL  10   1       2     20    a NULL hash
    /// 11  dbB       NULL  10   0       2     20    the same key as 10
    /// 12  a/b       c     10   2       3     30    a database name with a slash
    /// 13  a         b/c   10   0       3     30    the same concatenated key as 12
    /// 14  NULL      NULL  11   0       1     10    both NULL
    /// 15  dbA       h8    NULL 0       1     10    no max_dop reading
    /// 16  dbA       h9    12   50      0     999   no completed execution: #11356 counts it
    /// </code>
    /// Left out: a row before the window and a row after it.
    /// Sums: spills 3+3+7+1+2+50 = 66, executions 50+15+2+4+6+1+1 = 79, cpu 500+150+20+40+60+10+10+999 = 1789. The spilling keys are
    /// dbA/h1, dbA/h2, dbA/h9, dbB/ and a/b/c: five.
    /// </summary>
    private static async Task SeedServerAsync(NpgsqlConnection c, int serverId, CancellationToken ct)
    {
        var t = WindowStart.AddHours(1);
        await SeedQueryStatsAsync(c, serverId, "dbA", "h1", t.AddMinutes(1), 12, 3, 10, 100, ct);
        await SeedQueryStatsAsync(c, serverId, "dbA", "h1", t.AddMinutes(2), 12, 0, 10, 100, ct);
        await SeedQueryStatsAsync(c, serverId, "dbA", "h1", t.AddMinutes(3), 4, 3, 10, 100, ct);
        await SeedQueryStatsAsync(c, serverId, "dbA", "h1", t.AddMinutes(4), 12, 0, 10, 100, ct);
        await SeedQueryStatsAsync(c, serverId, "dbA", "h1", t.AddMinutes(5), 12, 0, 10, 100, ct);
        await SeedQueryStatsAsync(c, serverId, "dbA", "h2", t.AddMinutes(6), 16, 7, 5, 50, ct);
        await SeedQueryStatsAsync(c, serverId, "dbA", "h3", t.AddMinutes(7), 9, 0, 5, 50, ct);
        await SeedQueryStatsAsync(c, serverId, "dbA", "h4", t.AddMinutes(8), 8, 0, 5, 50, ct);
        await SeedQueryStatsAsync(c, serverId, null, "h5", t.AddMinutes(9), 10, 0, 2, 20, ct);
        await SeedQueryStatsAsync(c, serverId, "dbB", null, t.AddMinutes(10), 10, 1, 2, 20, ct);
        await SeedQueryStatsAsync(c, serverId, "dbB", null, t.AddMinutes(11), 10, 0, 2, 20, ct);
        await SeedQueryStatsAsync(c, serverId, "a/b", "c", t.AddMinutes(12), 10, 2, 3, 30, ct);
        await SeedQueryStatsAsync(c, serverId, "a", "b/c", t.AddMinutes(13), 10, 0, 3, 30, ct);
        await SeedQueryStatsAsync(c, serverId, null, null, t.AddMinutes(14), 11, 0, 1, 10, ct);
        await SeedQueryStatsAsync(c, serverId, "dbA", "h8", t.AddMinutes(15), null, 0, 1, 10, ct);

        /* #11356: a row with CPU and spills and no completed execution counts. */
        await SeedQueryStatsAsync(c, serverId, "dbA", "h9", t.AddMinutes(16), 12, 50, 0, 999, ct);
        await SeedQueryStatsAsync(c, serverId, "dbA", "h1", WindowStart.AddMinutes(-5), 12, 99, 100, 1000, ct);
        await SeedQueryStatsAsync(c, serverId, "dbA", "h10", WindowEnd.AddMinutes(5), 12, 99, 100, 1000, ct);
    }

    private static async Task<object?[]> ReadAsync(NpgsqlConnection connection, string sql, int serverId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(WindowStart);
        command.Parameters.AddWithValue(WindowEnd);
        if (sql == PgFactCollector.QueryStatsSql)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = DBNull.Value });
        }

        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        var values = new object?[reader.FieldCount];
        for (var i = 0; i < values.Length; i++)
            values[i] = reader.IsDBNull(i) ? null : Convert.ToInt64(reader.GetValue(i), System.Globalization.CultureInfo.InvariantCulture);
        Assert.False(await reader.ReadAsync(ct));
        return values;
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, "SET search_path = " + PgSchemaGenerator.SearchPath, ct);
        return connection;
    }

    [Fact]
    public async Task QueryStatsRead_GivesTheHandWorkedFigures_ForEveryMaxDopCase()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live grouped read test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var c = await OpenAsync(scratch, ct);

        /* The same rows under six servers, each with its own max DOP history. */
        const int newestWins = 1, noCapture = 2, captureAfterEnd = 3, unlimited = 4, belowEveryReading = 5, noRows = 6;
        foreach (var id in new[] { newestWins, noCapture, captureAfterEnd, unlimited, belowEveryReading })
            await SeedServerAsync(c, id, ct);

        /* Newest at or before the window end is 12 (the older 2 and the later 1 do not count). */
        await SeedMaxDopAsync(c, newestWins, WindowEnd.AddHours(-5), 2, ct);
        await SeedMaxDopAsync(c, newestWins, WindowEnd.AddHours(-1), 12, ct);
        await SeedMaxDopAsync(c, newestWins, WindowEnd.AddHours(1), 1, ct);
        /* Only a capture after the window end: no setting is known yet. */
        await SeedMaxDopAsync(c, captureAfterEnd, WindowEnd.AddHours(1), 1, ct);
        await SeedMaxDopAsync(c, unlimited, WindowEnd.AddHours(-1), 0, ct);
        /* The older 64 would let every reading through, the newest 4 lets none of them through. */
        await SeedMaxDopAsync(c, belowEveryReading, WindowEnd.AddHours(-6), 64, ct);
        await SeedMaxDopAsync(c, belowEveryReading, WindowEnd.AddHours(-1), 4, ct);

        /* total_spills, high_dop_queries, spilling_queries, total_executions, total_cpu_time_us. High-DOP keys with no
           setting known: h1 (12), h2 (16), h3 (9), h5 (10), dbB/ (10), a/b/c (10), the both-NULL key (11) and h9 (12): eight. With 12:
           h2 drops out (16 is above 12): seven. With 4: none. */
        Assert.Equal(new object?[] { 66L, 7L, 5L, 79L, 1789L }, await ReadAsync(c, PgFactCollector.QueryStatsSql, newestWins, ct));
        Assert.Equal(new object?[] { 66L, 8L, 5L, 79L, 1789L }, await ReadAsync(c, PgFactCollector.QueryStatsSql, noCapture, ct));
        Assert.Equal(new object?[] { 66L, 8L, 5L, 79L, 1789L }, await ReadAsync(c, PgFactCollector.QueryStatsSql, captureAfterEnd, ct));
        Assert.Equal(new object?[] { 66L, 8L, 5L, 79L, 1789L }, await ReadAsync(c, PgFactCollector.QueryStatsSql, unlimited, ct));
        Assert.Equal(new object?[] { 66L, 0L, 5L, 79L, 1789L }, await ReadAsync(c, PgFactCollector.QueryStatsSql, belowEveryReading, ct));

        /* A server with no rows: the sums are NULL and the counts are zero. */
        Assert.Equal(new object?[] { null, 0L, 0L, null, null }, await ReadAsync(c, PgFactCollector.QueryStatsSql, noRows, ct));
    }

    [Fact]
    public async Task QueryStatsRead_CountsNoSpillingQuery_WhenEverySpillIsZero()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live grouped read test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var c = await OpenAsync(scratch, ct);

        await SeedQueryStatsAsync(c, 1, "dbA", "h1", WindowStart.AddHours(1), 10, 0, 4, 40, ct);
        await SeedQueryStatsAsync(c, 1, "dbA", "h1", WindowStart.AddHours(2), 10, 0, 6, 60, ct);

        Assert.Equal(new object?[] { 0L, 1L, 0L, 10L, 100L }, await ReadAsync(c, PgFactCollector.QueryStatsSql, 1, ct));
    }

    private static Task SeedProcedureAsync(
        NpgsqlConnection connection, int serverId, string database, string? name, DateTime time, long executions, long cpu, long elapsed, long reads, CancellationToken ct) =>
        ExecAsync(connection, @"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, sample_interval_seconds)
VALUES ($1, $2, $3, 'grouped-read', $4, 'dbo', $5, '0xH', $6, $7, $8, $9, 60)",
            ct,
            P(NpgsqlDbType.Bigint, CollectionIdGenerator.Next()), P(NpgsqlDbType.Timestamp, time), P(NpgsqlDbType.Integer, serverId),
            P(NpgsqlDbType.Text, database), P(NpgsqlDbType.Text, name), P(NpgsqlDbType.Bigint, executions), P(NpgsqlDbType.Bigint, cpu),
            P(NpgsqlDbType.Bigint, elapsed), P(NpgsqlDbType.Bigint, reads));

    [Fact]
    public async Task ProcedureStatsRead_GivesTheHandWorkedFigures()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live grouped read test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var c = await OpenAsync(scratch, ct);

        var t = WindowStart.AddHours(1);
        /* procA in four snapshots, and again in a second database (one name, as COUNT(DISTINCT object_name) counted it). */
        for (var i = 1; i <= 4; i++)
            await SeedProcedureAsync(c, 1, "dbA", "procA", t.AddMinutes(i), 10, 100, 200, 1000, ct);
        await SeedProcedureAsync(c, 1, "dbB", "procA", t.AddMinutes(5), 1, 1, 1, 1, ct);
        await SeedProcedureAsync(c, 1, "dbA", "procB", t.AddMinutes(6), 5, 50, 60, 7, ct);
        /* Two rows with no name: they add to the sums and are not a procedure in the count. */
        await SeedProcedureAsync(c, 1, "dbA", null, t.AddMinutes(7), 3, 30, 40, 5, ct);
        await SeedProcedureAsync(c, 1, "dbA", null, t.AddMinutes(8), 3, 30, 40, 5, ct);
        /* No completed execution (#11356): counts, as a row with CPU does. Left out: before the window, after it. */
        await SeedProcedureAsync(c, 1, "dbA", "procC", t.AddMinutes(9), 0, 999, 999, 999, ct);
        await SeedProcedureAsync(c, 1, "dbA", "procD", WindowStart.AddMinutes(-5), 100, 1000, 1000, 1000, ct);
        await SeedProcedureAsync(c, 1, "dbA", "procE", WindowEnd.AddMinutes(5), 100, 1000, 1000, 1000, ct);

        /* distinct_procs 3 (procA, procB, procC), executions 40+1+5+6+0 = 52, cpu 400+1+50+60+999 = 1510, elapsed 800+1+60+80+999 = 1940, reads 4000+1+7+10+999 = 5017. */
        Assert.Equal(new object?[] { 3L, 52L, 1510L, 1940L, 5017L }, await ReadAsync(c, PgFactCollector.ProcedureStatsSql, 1, ct));
        Assert.Equal(new object?[] { 0L, null, null, null, null }, await ReadAsync(c, PgFactCollector.ProcedureStatsSql, 2, ct));
    }

    [Fact]
    public async Task QueryStatsAndBadActorReads_RunAtTheLoweredParallelTupleCost_InsideTheTransactionThatSetsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live grouped read test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var c = await OpenAsync(scratch, ct);

        /* The probe: v_query_stats is put behind a view whose filter records, for every row it passes, the setting the read sees and
           the statement that is running. The fact pass reads the view with several statements, and each is looked at by its text. */
        var schema = (string)(await new NpgsqlCommand("SELECT schemaname FROM pg_views WHERE viewname = 'v_query_stats'", c).ExecuteScalarAsync(ct))!;
        await ExecAsync(c, "CREATE TABLE public.probe_log (setting text, statement text)", ct);
        await ExecAsync(c, @"
CREATE FUNCTION public.probe_setting() RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO public.probe_log VALUES (current_setting('parallel_tuple_cost'), current_query());
    RETURN true;
END $$", ct);
        await ExecAsync(c, $"ALTER VIEW {schema}.v_query_stats RENAME TO v_query_stats_real", ct);
        await ExecAsync(c, $"CREATE VIEW {schema}.v_query_stats AS SELECT * FROM {schema}.v_query_stats_real WHERE public.probe_setting()", ct);

        /* One query that spills (so the ranked read after the aggregate runs) and one that clears the bad actor bar (100 executions, 20 ms of CPU each). */
        await SeedQueryStatsAsync(c, 1, "dbA", "h1", WindowStart.AddHours(1), 12, 3, 10, 100, ct);
        await SeedQueryStatsAsync(c, 1, "dbA", "h2", WindowStart.AddHours(2), 2, 0, 200, 4_000_000, ct);

        var defaultSetting = (string)(await new NpgsqlCommand("SHOW parallel_tuple_cost", c).ExecuteScalarAsync(ct))!;
        Assert.Equal("0.1", defaultSetting);

        await using (var postgres = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            var context = new AnalysisContext
            {
                ServerId = 1,
                ServerName = "grouped-read",
                TimeRangeStart = WindowStart,
                TimeRangeEnd = WindowEnd,
                ServerUtcOffset = TimeSpan.Zero,
            };
            var facts = await new PgFactCollector(postgres).CollectFactsAsync(context);
            Assert.Contains(facts, f => f.Key == "QUERY_SPILLS");
            Assert.Contains(facts, f => f.Key == "BAD_ACTOR_h2");
        }

        async Task<string[]> SeenAsync(string statement)
        {
            var seen = new List<string>();
            await using var read = new NpgsqlCommand("SELECT DISTINCT setting FROM public.probe_log WHERE statement = $1", c);
            read.Parameters.AddWithValue(statement);
            await using var reader = await read.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                seen.Add(reader.GetString(0));
            return seen.ToArray();
        }

        Assert.Equal(new[] { "0.02" }, await SeenAsync(PgFactCollector.QueryStatsSql));
        Assert.Equal(new[] { "0.02" }, await SeenAsync(PgFactCollector.BadActorSql));
        /* The ranked spills read follows the aggregate on the same connection, after its transaction ended: the setting is gone. */
        Assert.Equal(new[] { "0.1" }, await SeenAsync(PgFactCollector.QuerySpillsRankedSql));
    }
}
