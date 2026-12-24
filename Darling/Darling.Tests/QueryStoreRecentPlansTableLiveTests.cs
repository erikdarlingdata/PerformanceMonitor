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
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// #11220: the older step of the recent-plan pick answers an open group from <c>query_store_interval_wide</c> where the gate says the
/// table holds every snapshot raw holds, and from compressed raw otherwise. Each test seeds raw snapshots, applies them to the table with
/// the product's own upsert and compares the product read with the statement before the slice (a raw-only pick), at a window end of now and
/// at an as_of end before some of the intervals were last collected.
/// </summary>
public sealed class QueryStoreRecentPlansTableLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live recent-plan table test (it mints its own scratch database).";
    private const int ServerId = 81;

    /* One group per shape. Every group is open at both window ends used below: nothing of it is collected inside the slice before the end. */
    private static readonly (string Database, long QueryId)[] Groups =
    [
        ("dbA", 1),     /* open, no slice row: three plans over two intervals, the newest last execution is plan 12 */
        ("dbA", 2),     /* open, stale slice row: the slice re-reports an old interval, the older plan 23 ran later than it */
        ("dbA", 3),     /* open, an interval collected after the as_of end: the table row hides the snapshot raw counts at the end */
        ("dbA", 4),     /* no raw row at all, only the interval table */
        ("dbA", 5),     /* a tie on last_execution_time between two intervals: the higher plan_id */
        ("dbB", 1),     /* the same query_id in another database, a different plan */
    ];

    [Fact]
    public async Task TheProductRead_EqualsTheRawOnlyPick_AtTheEndAndAtAnAsOfEnd()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        await using var connection = await OpenAndSeedAsync(scratch, start, end, ct);
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);

        foreach (var windowEnd in new[] { end, end.AddHours(-10) })
        {
            var windowStart = windowEnd.AddHours(-168);
            var expected = await RawOnlyPickAsync(connection, windowStart, windowEnd, ct);
            var actual = await ProductPickAsync(dataSource, windowStart, windowEnd, ct);
            Assert.Equal(expected, actual);
        }

        /* At the as_of end dbA 3's newest interval was collected after the end and its table row hides plan 31's snapshot at the end: the
           table alone would name plan 32, so the answer shows the late group went to raw. */
        var atEnd = await ProductPickAsync(dataSource, start, end, ct);
        var asOf = await ProductPickAsync(dataSource, end.AddHours(-178), end.AddHours(-10), ct);
        Assert.Equal(31L, asOf["dbA|3"]);
        Assert.Equal(12L, atEnd["dbA|1"]);
        Assert.Equal(23L, atEnd["dbA|2"]);
        Assert.Equal(42L, atEnd["dbA|4"]);
        Assert.Equal(52L, atEnd["dbA|5"]);
    }

    /// <summary>
    /// A batch whose apply to the table failed is recorded pending, and the gate then refuses the server: the table lacks the batch's
    /// snapshot, raw holds it, and the product read must still name raw's plan.
    /// </summary>
    [Fact]
    public async Task APendingBatch_SendsTheOpenGroupsToRaw()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        await using var connection = await OpenAndSeedAsync(scratch, start, end, ct);
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);

        /* A newer plan for dbA 1 in raw whose batch never reached the table. */
        var pendingAt = end.AddHours(-45);
        await InsertRawAsync(connection, "dbA", 1, 13, 3, pendingAt.AddHours(-1), pendingAt, pendingAt, 9_000, ct);
        await ExecAsync(connection,
            "INSERT INTO collect.query_store_interval_wide_pending (server_id, collection_time, database_name, recorded_at, failure) VALUES ($1, $2, 'dbA', $2, 'apply failed')",
            [(NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Timestamp, U(pendingAt))], ct);

        var expected = await RawOnlyPickAsync(connection, start, end, ct);
        var actual = await ProductPickAsync(dataSource, start, end, ct);
        Assert.Equal(13L, expected["dbA|1"]);
        Assert.Equal(expected, actual);
    }

    /// <summary>
    /// The table serves an open group when the gate allows it. Raw's older snapshots of dbA 1 are rewritten to name a plan the table never
    /// held, a state a real store never reaches, so the answer shows which side read: the table's plan, not raw's.
    /// </summary>
    [Fact]
    public async Task WhenTheGateAllows_TheTableAnswersTheOpenGroupsAndRawDoesNotRead()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        await using var connection = await OpenAndSeedAsync(scratch, start, end, ct);
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);

        await ExecAsync(connection, "UPDATE query_store_stats SET plan_id = 99 WHERE database_name = 'dbA' AND query_id = 1", [], ct);

        Assert.Equal(99L, (await RawOnlyPickAsync(connection, start, end, ct))["dbA|1"]);
        Assert.Equal(12L, (await ProductPickAsync(dataSource, start, end, ct))["dbA|1"]);
    }

    /// <summary>
    /// A gate whose first probe fails on the server answers raw for every open group. The probe reads the coverage table, which a second
    /// connection holds under ACCESS EXCLUSIVE, and the reader's data source times a lock out after 200 ms. That error aborts the read's
    /// transaction, so without a savepoint around the gate the statement fails with 25P02. The statement itself never reads the coverage
    /// table, so only the gate sees the lock.
    /// </summary>
    [Fact]
    public async Task WhenTheGateProbeFailsOnTheServer_EveryOpenGroupStillAnswersFromRaw()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        await using var connection = await OpenAndSeedAsync(scratch, start, end, ct);
        var storeConnectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(storeConnectionString.ConnectionString) { Options = "-c lock_timeout=200" }.ConnectionString);

        var expected = await RawOnlyPickAsync(connection, start, end, ct);
        Assert.Equal(Groups.Length, expected.Count);

        await using var holder = new NpgsqlConnection(storeConnectionString.ConnectionString);
        await holder.OpenAsync(ct);
        await using var held = await holder.BeginTransactionAsync(ct);
        await ExecAsync(holder, "LOCK TABLE collect.query_store_interval_wide_coverage IN ACCESS EXCLUSIVE MODE", [], ct);

        var logger = new CapturingTestLogger();
        using var scope = ReadScope.Open(logger);
        var actual = await ProductPickAsync(dataSource, start, end, ct);

        Assert.Equal(ReadFallback.GateFailed, scope.Fallback);
        Assert.Equal(expected, actual);
        await held.RollbackAsync(ct);
    }

    /// <summary>
    /// #11426: the gate's cadence probe, the one probe whose failure the gate swallows, reads <c>config.config_collector_schedules</c>
    /// when the window starts below raw's chunk floor. A second connection holds that table under ACCESS EXCLUSIVE and the reader's data
    /// source times a lock out after 200 ms, so the probe fails on the server. The gate still answers (no decision fault), so the
    /// read's catch for a failed decision never runs, and without a savepoint around the probe the aborted transaction fails the
    /// statement with 25P02 and every group loses its plan. The answer must equal the raw-only pick.
    /// </summary>
    [Fact]
    public async Task WhenTheCadenceProbeFailsOnTheServer_TheStatementStillRunsAndAnswersTheRawPick()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "The cadence probe runs only below a raw chunk floor, which a store without TimescaleDB does not have.");
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        await using var connection = await OpenAndSeedAsync(scratch, start, end, ct);
        var storeConnectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(storeConnectionString.ConnectionString) { Options = "-c lock_timeout=200" }.ConnectionString);

        /* The window starts two days below raw's chunk floor, and the table is complete from well below that: coverage and an interval
           of another group (dbZ 7) both reach back ten days past the floor, so the gate says table and reads below the floor. */
        await using var floorCommand = new NpgsqlCommand(QueryStoreIntervalWide.RawChunkFloorSql, connection);
        var rawFloor = (DateTime)(await floorCommand.ExecuteScalarAsync(ct))!;
        var windowStart = rawFloor.AddDays(-2);
        await ExecAsync(connection,
            @"INSERT INTO collect.query_store_interval_wide
                  (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
              VALUES ($1, $2, 'dbZ', 7, 70, 'Regular', $3, $3, '0xQ7', 10, 1000, 800, NULL, 7001, $3)",
            [(NpgsqlDbType.Timestamp, U(rawFloor.AddDays(-10).AddHours(1))), (NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Timestamp, U(rawFloor.AddDays(-10)))], ct);
        await ExecAsync(connection,
            "UPDATE collect.query_store_interval_wide_coverage SET filled_since = $1 WHERE server_id = $2",
            [(NpgsqlDbType.Timestamp, U(rawFloor.AddDays(-12))), (NpgsqlDbType.Integer, ServerId)], ct);

        var expected = await RawOnlyPickAsync(connection, windowStart, end, ct);
        Assert.Equal(Groups.Length, expected.Count);

        await using var holder = new NpgsqlConnection(storeConnectionString.ConnectionString);
        await holder.OpenAsync(ct);
        await using var held = await holder.BeginTransactionAsync(ct);
        await ExecAsync(holder, "LOCK TABLE config.config_collector_schedules IN ACCESS EXCLUSIVE MODE", [], ct);

        var logger = new CapturingTestLogger();
        using var scope = ReadScope.Open(logger);
        var actual = await ProductPickAsync(dataSource, windowStart, end, ct);
        await held.RollbackAsync(ct);

        Assert.Contains("cadence probe failed", logger.Joined, StringComparison.Ordinal);
        Assert.NotEqual(ReadFallback.GateFailed, scope.Fallback);
        Assert.Equal(expected, actual);
    }

    private static DateTime U(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);

    private static async Task<Dictionary<string, long>> ProductPickAsync(NpgsqlDataSource dataSource, DateTime windowStart, DateTime windowEnd, CancellationToken ct)
    {
        var read = await DarlingStoredPlanReader.ReadRecentQueryStorePlansAsync(dataSource, ServerId, Groups, windowStart, windowEnd, ct);
        return read.ToDictionary(kv => kv.Key.DatabaseName + "|" + kv.Key.QueryId, kv => kv.Value.PlanId, StringComparer.Ordinal);
    }

    /// <summary>The statement before #11220's slice: one raw pick over the whole window, then the interval table for a group raw does not hold.</summary>
    private static async Task<Dictionary<string, long>> RawOnlyPickAsync(NpgsqlConnection connection, DateTime windowStart, DateTime windowEnd, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(QueryStoreRecentPlansPickLiveTests.OldRecentPlansSql, connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = Groups.Select(g => g.Database).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = Groups.Select(g => g.QueryId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = U(windowStart) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = U(windowEnd) });
        var picked = new Dictionary<string, long>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            picked[reader.GetString(0) + "|" + reader.GetInt64(1)] = reader.GetInt64(2);
        }

        return picked;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, (NpgsqlDbType Type, object Value)[] values, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        foreach (var (type, value) in values)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = type, Value = value });
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertRawAsync(
        NpgsqlConnection connection, string db, long query, long plan, long interval, DateTime firstExec, DateTime collected, DateTime last, long id, CancellationToken ct)
        => await ExecAsync(connection,
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, execution_count, avg_duration_us, avg_cpu_time_us,
                                             first_execution_time, last_execution_time, execution_type_desc, runtime_stats_interval_id, interval_start_time_utc)
              VALUES ($1, $2, $3, 'recent-plans', $4, $5, $6, '0xQ', '0xP', 'SELECT 1', 10, 1000, 800, $7, $8, 'Regular', $9, $7)",
            [
                (NpgsqlDbType.Bigint, 900_000_000L + id), (NpgsqlDbType.Timestamp, U(collected)), (NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Text, db),
                (NpgsqlDbType.Bigint, query), (NpgsqlDbType.Bigint, plan), (NpgsqlDbType.Timestamp, U(firstExec)), (NpgsqlDbType.Timestamp, U(last)), (NpgsqlDbType.Bigint, interval),
            ], ct);

    private static async Task<NpgsqlConnection> OpenAndSeedAsync(ScratchPostgres scratch, DateTime start, DateTime end, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, null, ct);
            if (scratch.TimescaleEnabled)
            {
                await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
                await using var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection);
                await stop.ExecuteNonQueryAsync(ct);
            }

            await PgTableTuning.ApplyAsync(connection, null, ct);
            await ExecAsync(connection,
                @"INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
                  VALUES ($1, 'recent-plans-t', 'recent-plans-t', TRUE, 16, $2, $2)",
                [(NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Timestamp, U(end))], ct);

            /* (db, query, plan, interval id, first execution, collected, last execution). Each interval is collected more than once, newest last. */
            var rows = new List<(string Db, long Q, long P, long I, DateTime First, DateTime Collected, DateTime Last)>
            {
                /* The anchor: an interval older than the window start by more than the purge edge, so the gate's third clause holds. */
                ("dbZ", 1, 900, 1, start.AddDays(-4), start.AddDays(-4), start.AddDays(-4)),

                ("dbA", 1, 11, 11, end.AddHours(-81), end.AddHours(-80), end.AddHours(-80)),
                ("dbA", 1, 11, 11, end.AddHours(-81), end.AddHours(-70), end.AddHours(-70)),
                ("dbA", 1, 12, 12, end.AddHours(-61), end.AddHours(-60), end.AddHours(-60)),
                ("dbA", 1, 12, 12, end.AddHours(-61), end.AddHours(-50), end.AddHours(-50)),

                ("dbA", 2, 21, 21, end.AddHours(-41), end.AddHours(-40), end.AddHours(-40)),
                ("dbA", 2, 23, 23, end.AddHours(-26.5), end.AddHours(-25), end.AddHours(-25.5)),
                ("dbA", 2, 22, 22, end.AddHours(-27), end.AddHours(-2), end.AddHours(-26)),

                ("dbA", 3, 32, 32, end.AddHours(-101), end.AddHours(-90), end.AddHours(-90)),
                ("dbA", 3, 31, 31, end.AddHours(-81), end.AddHours(-60), end.AddHours(-60)),
                ("dbA", 3, 31, 31, end.AddHours(-81), end.AddHours(-5), end.AddHours(-5)),

                ("dbA", 5, 51, 51, end.AddHours(-61), end.AddHours(-60), end.AddHours(-55)),
                ("dbA", 5, 52, 52, end.AddHours(-71), end.AddHours(-60), end.AddHours(-55)),

                ("dbB", 1, 61, 61, end.AddHours(-91), end.AddHours(-90), end.AddHours(-90)),
            };

            long n = 0;
            foreach (var r in rows)
            {
                await InsertRawAsync(connection, r.Db, r.Q, r.P, r.I, r.First, r.Collected, r.Last, ++n, ct);
            }

            /* The product's own apply, oldest batch first, and the coverage claim the gate reads: complete from before the window. */
            foreach (var batch in rows.GroupBy(r => r.Collected).OrderBy(g => g.Key))
            {
                await using var apply = new NpgsqlCommand(QueryStoreIntervalWide.UpsertSql, connection);
                apply.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
                apply.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = U(batch.Key) });
                apply.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = batch.Select(r => r.Db).Distinct().ToArray() });
                await apply.ExecuteNonQueryAsync(ct);
            }

            /* dbA 4 has no raw row: the interval table alone holds it, the shape of an as_of older than raw retention. */
            await ExecAsync(connection,
                @"INSERT INTO collect.query_store_interval_wide
                      (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
                  VALUES ($1, $2, 'dbA', 4, 42, 'Regular', $3, $1, '0xQ4', 10, 1000, 800, NULL, 4001, $3)",
                [(NpgsqlDbType.Timestamp, U(end.AddHours(-3))), (NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Timestamp, U(end.AddHours(-4)))], ct);

            await ExecAsync(connection,
                "INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ($1, $2, $3)",
                [(NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Timestamp, U(start.AddDays(-5))), (NpgsqlDbType.Timestamp, U(end))], ct);
            await ExecAsync(connection, "ANALYZE query_store_stats", [], ct);
            await ExecAsync(connection, "ANALYZE collect.query_store_interval_wide", [], ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }
}
