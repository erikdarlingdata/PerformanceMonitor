/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10220: pass 2 of the daily Query Store summary (<see cref="QueryStoreTopDaily"/>) writes only the difference between the day's stored
/// rows and the rows a build would write. A day whose source did not change keeps every summary row (xmin and ctid) and its
/// <c>built_at</c> and is still recorded as final. A day whose source changed gets exactly the rows that left deleted, the rows that arrived
/// inserted and the rows whose values moved updated, and afterwards equals a from-scratch build. The rows that move a day (a collection
/// time that moves from one day to the next) are corrected on both days. Every seed is at a fixed past date and every tick passes
/// <c>nowUtc</c> explicitly, so no fact reads the clock. Live facts run when <c>DARLING_TEST_PG</c> is set, each on its own scratch store.
/// </summary>
[Collection("live-postgres")]
public sealed class QueryStoreTopDailyPassTwoDiffLiveTests
{
    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the daily summary pass two live pins (each mints its own scratch database).";

    internal const int RetentionDays = 9;

    internal static readonly DateTime Day = new(2026, 1, 10, 0, 0, 0, DateTimeKind.Unspecified);

    internal static readonly DateTime NextDay = Day.AddDays(1);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task<NpgsqlConnection> MigratedAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }

    internal static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static string At(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", System.Globalization.CultureInfo.InvariantCulture);

    private static string DateText(DateTime value) => At(value)[..10];

    /// <summary>Enrolls the server and gives it a wide-table coverage claim.</summary>
    internal static async Task CoverAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        await ExecAsync(connection,
            $"INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES ({serverId}, 'srv{serverId}', TRUE) ON CONFLICT (server_id) DO NOTHING", ct);
        await ExecAsync(connection,
            $"INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ({serverId}, TIMESTAMP '2025-12-01 00:00:00', TIMESTAMP '2026-03-01 00:00:00')", ct);
    }

    private static int s_interval;

    /// <summary>One wide-table row. Unset average columns stay NULL; the interval began ten minutes before it was collected.</summary>
    private static async Task SeedAsync(
        NpgsqlConnection connection, int serverId, DateTime collectionTime, long queryId, CancellationToken ct,
        string? moduleName = null, string? replicaRole = null, long? executionCount = null, long? duration = null,
        DateTime? firstExecution = null)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc)
VALUES
(@ct, @server, 'db1', @query, @query, 'Regular', @first, @ct,
 @module, 'h' || @query, @ec, @dur, 'p', @replica, @interval, @ct - interval '10 minutes')", connection);
        command.Parameters.Add(new NpgsqlParameter("ct", NpgsqlDbType.Timestamp) { Value = collectionTime });
        command.Parameters.Add(new NpgsqlParameter("server", NpgsqlDbType.Integer) { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter("query", NpgsqlDbType.Bigint) { Value = queryId });
        command.Parameters.Add(new NpgsqlParameter("first", NpgsqlDbType.Timestamp) { Value = firstExecution ?? collectionTime.AddMinutes(-10) });
        command.Parameters.Add(new NpgsqlParameter("module", NpgsqlDbType.Text) { Value = (object?)moduleName ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter("ec", NpgsqlDbType.Bigint) { Value = (object?)executionCount ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter("dur", NpgsqlDbType.Bigint) { Value = (object?)duration ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter("replica", NpgsqlDbType.Text) { Value = (object?)replicaRole ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter("interval", NpgsqlDbType.Bigint) { Value = (long)Interlocked.Increment(ref s_interval) });
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Seven interval rows in five groups of one day. The group keys cover what a key match has to get right: a NULL module and a
    /// module that is the empty string are two groups of the same query, a module name carries every character a row's text form
    /// quotes, a group has every average NULL, and a group has a replica role.
    /// </summary>
    internal static async Task SeedGroupsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await SeedAsync(connection, 1, Day.AddHours(3), 1, ct, executionCount: 5, duration: 100);
        await SeedAsync(connection, 1, Day.AddHours(4), 1, ct, executionCount: 7, duration: 200);
        await SeedAsync(connection, 1, Day.AddHours(5), 1, ct, moduleName: "", executionCount: 2, duration: 40);
        await SeedAsync(connection, 1, Day.AddHours(6), 2, ct, moduleName: "dbo.p\"q,(r)\\s'", replicaRole: "PRIMARY", executionCount: 3, duration: 60);
        await SeedAsync(connection, 1, Day.AddHours(7), 3, ct);
        await SeedAsync(connection, 1, Day.AddHours(8), 3, ct);
        await SeedAsync(connection, 1, Day.AddHours(9), 4, ct, replicaRole: "SECONDARY", executionCount: 11, duration: 5);
    }

    private const string GroupQ1 = "1|<null>|<null>";
    private const string GroupQ1EmptyModule = "1||<null>";
    private const string GroupQ2 = "2|dbo.p\"q,(r)\\s'|PRIMARY";
    private const string GroupQ3 = "3|<null>|<null>";
    private const string GroupQ4 = "4|<null>|SECONDARY";

    internal static NpgsqlDataSource DataSource(ScratchPostgres scratch) => NpgsqlDataSource.Create(scratch.ConnectionString);

    private static async Task TickAsync(NpgsqlDataSource source, DateTime nowUtc)
    {
        var result = await QueryStoreTopDaily.RunTickAsync(source, nowUtc, RetentionDays, NullLogger.Instance, TestContext.Current.CancellationToken);
        Assert.Equal(0, result.Failed);
    }

    private static async Task<(short Pass, DateTime BuiltAt, long SourceRows)?> BuiltRowAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT pass, built_at, source_rows FROM collect.query_store_top_daily_built WHERE server_id = 1 AND day = DATE '{DateText(day)}'", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) ? (reader.GetInt16(0), reader.GetDateTime(1), reader.GetInt64(2)) : null;
    }

    internal static async Task<long> SummarizedRowsAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct) =>
        Convert.ToInt64(await ScalarAsync(connection,
            $"SELECT count(*) FROM collect.query_store_top_daily WHERE server_id = 1 AND day = DATE '{DateText(day)}'", ct));

    /// <summary>
    /// The version of every summary row of a day, by its group: the row's xmin, ctid and text. A row that was deleted and inserted again, or
    /// updated, has another xmin, so two equal maps mean no row of the day was written between them.
    /// </summary>
    private static async Task<Dictionary<string, string>> VersionsAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        var versions = new Dictionary<string, string>();
        await using var command = new NpgsqlCommand(
            $@"SELECT t.query_id::text || '|' || COALESCE(t.module_name, '<null>') || '|' || COALESCE(t.replica_role, '<null>'),
                      t.xmin::text || ' ' || t.ctid::text || ' ' || t::text
               FROM collect.query_store_top_daily AS t
               WHERE t.server_id = 1 AND t.day = DATE '{DateText(day)}'", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            versions[reader.GetString(0)] = reader.GetString(1);
        }

        return versions;
    }

    /// <summary>The summary of a day as a direct GROUP BY of its wide rows, the oracle every built day is compared with.</summary>
    private static string Direct(DateTime day) => $@"
SELECT server_id, DATE '{DateText(day)}' AS day, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
       count(*) AS interval_rows, sum(execution_count) AS execution_count_sum,
       sum(avg_duration_us::numeric) AS avg_duration_us_sum, count(avg_duration_us) AS avg_duration_us_n,
       sum(avg_cpu_time_us::numeric) AS avg_cpu_time_us_sum, count(avg_cpu_time_us) AS avg_cpu_time_us_n,
       sum(avg_logical_io_reads::numeric) AS avg_logical_io_reads_sum, count(avg_logical_io_reads) AS avg_logical_io_reads_n,
       sum(avg_logical_io_writes::numeric) AS avg_logical_io_writes_sum, count(avg_logical_io_writes) AS avg_logical_io_writes_n,
       sum(avg_physical_io_reads::numeric) AS avg_physical_io_reads_sum, count(avg_physical_io_reads) AS avg_physical_io_reads_n,
       sum(avg_rowcount::numeric) AS avg_rowcount_sum, count(avg_rowcount) AS avg_rowcount_n,
       max(last_execution_time) AS last_execution_time_max, max(query_plan_hash) AS query_plan_hash_max, min(first_execution_time) AS first_execution_time_min,
       sum(avg_duration_us::numeric * execution_count) AS avg_duration_us_wsum, sum(avg_cpu_time_us::numeric * execution_count) AS avg_cpu_time_us_wsum,
       sum(avg_logical_io_reads::numeric * execution_count) AS avg_logical_io_reads_wsum, sum(avg_logical_io_writes::numeric * execution_count) AS avg_logical_io_writes_wsum,
       sum(avg_physical_io_reads::numeric * execution_count) AS avg_physical_io_reads_wsum, sum(avg_rowcount::numeric * execution_count) AS avg_rowcount_wsum
FROM collect.query_store_interval_wide
WHERE server_id = 1 AND collection_time >= TIMESTAMP '{DateText(day)}' AND collection_time < TIMESTAMP '{DateText(day)}' + interval '1 day'
GROUP BY server_id, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name";

    private static string Stored(DateTime day) => $"SELECT * FROM collect.query_store_top_daily WHERE server_id = 1 AND day = DATE '{DateText(day)}'";

    private static async Task AssertEqualsDirectGroupByAsync(NpgsqlConnection connection, DateTime day, long expectedRows, CancellationToken ct)
    {
        Assert.Equal(expectedRows, await ScalarAsync(connection, $"SELECT count(*) FROM ({Stored(day)}) s", ct));
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM (({Stored(day)}) EXCEPT ({Direct(day)})) x", ct));
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM (({Direct(day)}) EXCEPT ({Stored(day)})) x", ct));
    }

    internal static async Task RunLiveAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            await body(scratch, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    [Fact]
    public async Task PassTwoOverAnUnchangedSource_WritesNoSummaryRow_KeepsEveryXmin_AndRecordsTheDayFinal()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            await SeedGroupsAsync(connection, ct);
            await CoverAsync(connection, 1, ct);
            await using var source = DataSource(scratch);
            var dayEnd = NextDay;

            var pass1At = dayEnd.AddHours(2);
            await TickAsync(source, pass1At);
            var before = await VersionsAsync(connection, Day, ct);
            Assert.Equal(5, before.Count);
            foreach (var key in new[] { GroupQ1, GroupQ1EmptyModule, GroupQ2, GroupQ3, GroupQ4 })
            {
                Assert.True(before.ContainsKey(key), key);
            }

            Assert.Equal(7L, (await BuiltRowAsync(connection, Day, ct))!.Value.SourceRows);

            await TickAsync(source, dayEnd.AddHours(25));

            /* The day is final, its rows are the very rows pass 1 wrote, and the build the object copies follow did not move. */
            var built = await BuiltRowAsync(connection, Day, ct);
            Assert.Equal((short)2, built!.Value.Pass);
            Assert.Equal(pass1At, built.Value.BuiltAt);
            Assert.Equal(7L, built.Value.SourceRows);
            Assert.Equal(before, await VersionsAsync(connection, Day, ct));
            await AssertEqualsDirectGroupByAsync(connection, Day, 5, ct);

            await using var planConnection = await source.OpenConnectionAsync(ct);
            var plan = await QueryStoreTopDaily.PlanBuildsAsync(planConnection, dayEnd.AddDays(3), RetentionDays, ct);
            Assert.DoesNotContain(plan, b => b.Day == DateOnly.FromDateTime(Day));

            /* The control that makes the check above mean something: the statements pass 2 used to run, a delete of the day and an insert of
               the same rows, move the xmin of every row. */
            await using (var transaction = await connection.BeginTransactionAsync(ct))
            {
                await using (var delete = new NpgsqlCommand(QueryStoreTopDaily.DeleteDaySql, connection, transaction))
                {
                    delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 1 });
                    delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = DateOnly.FromDateTime(Day) });
                    await delete.ExecuteNonQueryAsync(ct);
                }

                await using (var insert = new NpgsqlCommand(QueryStoreTopDaily.BuildDaySql, connection, transaction))
                {
                    insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 1 });
                    insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = DateOnly.FromDateTime(Day) });
                    await insert.ExecuteNonQueryAsync(ct);
                }

                await transaction.CommitAsync(ct);
            }

            var rewritten = await VersionsAsync(connection, Day, ct);
            Assert.Equal(before.Count, rewritten.Count);
            foreach (var (key, version) in before)
            {
                Assert.NotEqual(version, rewritten[key]);
            }
        });
    }

    [Fact]
    public async Task PassTwoOverAChangedSource_WritesOnlyTheDifference_AndEqualsAFromScratchBuild()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            await SeedGroupsAsync(connection, ct);
            await CoverAsync(connection, 1, ct);
            await using var source = DataSource(scratch);
            var dayEnd = NextDay;

            await TickAsync(source, dayEnd.AddHours(2));
            var before = await VersionsAsync(connection, Day, ct);

            /* Between the passes: one group changes a value (q2), one gains an interval (q4), one loses every interval (q3), one is new
               (q5) and two are left alone (both q1 groups). */
            await ExecAsync(connection, "UPDATE collect.query_store_interval_wide SET avg_duration_us = 61 WHERE query_id = 2", ct);
            await SeedAsync(connection, 1, Day.AddHours(10), 4, ct, replicaRole: "SECONDARY", executionCount: 4, duration: 9);
            await ExecAsync(connection, "DELETE FROM collect.query_store_interval_wide WHERE query_id = 3", ct);
            await SeedAsync(connection, 1, Day.AddHours(11), 5, ct, moduleName: "dbo.new", executionCount: 1, duration: 1);

            var pass2At = dayEnd.AddHours(25);
            await TickAsync(source, pass2At);

            var after = await VersionsAsync(connection, Day, ct);
            Assert.Equal(before[GroupQ1], after[GroupQ1]);
            Assert.Equal(before[GroupQ1EmptyModule], after[GroupQ1EmptyModule]);
            Assert.NotEqual(before[GroupQ2], after[GroupQ2]);
            Assert.NotEqual(before[GroupQ4], after[GroupQ4]);
            Assert.False(after.ContainsKey(GroupQ3));
            Assert.True(after.ContainsKey("5|dbo.new|<null>"));
            Assert.Equal(5, after.Count);

            /* Something was written, so the day is a new build for the copies that follow it. */
            var built = await BuiltRowAsync(connection, Day, ct);
            Assert.Equal((short)2, built!.Value.Pass);
            Assert.Equal(pass2At, built.Value.BuiltAt);
            Assert.Equal(7L, built.Value.SourceRows);
            await AssertEqualsDirectGroupByAsync(connection, Day, 5, ct);

            /* The from-scratch build: the stored rows go and the day is built again with no built row to compare with. */
            await ExecAsync(connection, $"CREATE TEMP TABLE diffed AS {Stored(Day)}", ct);
            await ExecAsync(connection, $"DELETE FROM collect.query_store_top_daily WHERE server_id = 1 AND day = DATE '{DateText(Day)}'", ct);
            await ExecAsync(connection, $"DELETE FROM collect.query_store_top_daily_built WHERE server_id = 1 AND day = DATE '{DateText(Day)}'", ct);
            Assert.Equal(7L, await QueryStoreTopDaily.BuildDayAsync(connection, 1, DateOnly.FromDateTime(Day), 2, pass2At, ct));
            Assert.Equal(5L, await ScalarAsync(connection, "SELECT count(*) FROM diffed", ct));
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM (SELECT * FROM diffed EXCEPT ({Stored(Day)})) x", ct));
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM (({Stored(Day)}) EXCEPT SELECT * FROM diffed) x", ct));
        });
    }

    [Fact]
    public async Task ARowMovedFromTheDayToTheNextDay_IsCorrectedOnBothDays_AndNoRowIsCountedTwice()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, 1, Day.AddHours(10), 1, ct, executionCount: 4, duration: 40);
            await SeedAsync(connection, 1, Day.AddHours(23).AddMinutes(30), 2, ct, executionCount: 6, duration: 60);
            await SeedAsync(connection, 1, NextDay.AddHours(5), 3, ct, executionCount: 8, duration: 80);
            await CoverAsync(connection, 1, ct);
            await using var source = DataSource(scratch);

            await TickAsync(source, NextDay.AddHours(2));
            Assert.Equal(2L, await SummarizedRowsAsync(connection, Day, ct));
            var before = await VersionsAsync(connection, Day, ct);

            /* The interval resumed after the day was built: its row now belongs to the next day, and the day still counts it. */
            await ExecAsync(connection, "UPDATE collect.query_store_interval_wide SET collection_time = TIMESTAMP '2026-01-11 00:30:00' WHERE query_id = 2", ct);
            Assert.Equal(2L, await SummarizedRowsAsync(connection, Day, ct));

            /* Pass 2 of the day takes the row out of it and leaves the group that did not move alone. The next day is not due yet. */
            await TickAsync(source, NextDay.AddHours(25));
            Assert.Equal(1L, await SummarizedRowsAsync(connection, Day, ct));
            Assert.Equal(1L, (await BuiltRowAsync(connection, Day, ct))!.Value.SourceRows);
            var after = await VersionsAsync(connection, Day, ct);
            Assert.Equal(before[GroupQ1], after[GroupQ1]);
            Assert.False(after.ContainsKey("2|<null>|<null>"));
            Assert.Null(await BuiltRowAsync(connection, NextDay, ct));

            /* The next day's first build takes the row in, so the two days together hold every wide row once. */
            var nextPass1At = NextDay.AddDays(1).AddHours(2);
            await TickAsync(source, nextPass1At);
            Assert.Equal(2L, await SummarizedRowsAsync(connection, NextDay, ct));
            await AssertEqualsDirectGroupByAsync(connection, Day, 1, ct);
            await AssertEqualsDirectGroupByAsync(connection, NextDay, 2, ct);
            Assert.Equal(3L, Convert.ToInt64(await ScalarAsync(connection, "SELECT COALESCE(sum(interval_rows), 0) FROM collect.query_store_top_daily WHERE server_id = 1", ct)));
            Assert.Equal(3L, await ScalarAsync(connection, "SELECT count(*) FROM collect.query_store_interval_wide WHERE server_id = 1", ct));

            /* Nothing moved since, so the next day's pass 2 writes nothing either. */
            var nextBefore = await VersionsAsync(connection, NextDay, ct);
            await TickAsync(source, NextDay.AddDays(1).AddHours(25));
            var nextBuilt = await BuiltRowAsync(connection, NextDay, ct);
            Assert.Equal((short)2, nextBuilt!.Value.Pass);
            Assert.Equal(nextPass1At, nextBuilt.Value.BuiltAt);
            Assert.Equal(nextBefore, await VersionsAsync(connection, NextDay, ct));
        });
    }

    [Fact]
    public async Task AChangeThatLeavesTheRowCountTheExecutionSumAndTheNewestCollectionTimeAlone_IsStillCaught()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            /* q9 is the newest row of the day. q1 is collected again with the same execution count, a newer collection time and other
               averages (the wide table's upsert replaces a row for exactly that). q2 leaves the day and q3, with the same execution
               count, arrives in it. */
            await SeedAsync(connection, 1, Day.AddHours(10), 1, ct, executionCount: 5, duration: 100);
            await SeedAsync(connection, 1, Day.AddHours(11), 2, ct, executionCount: 5, duration: 10);
            await SeedAsync(connection, 1, Day.AddHours(20), 9, ct, executionCount: 1, duration: 1);
            await SeedAsync(connection, 1, NextDay.AddMinutes(30), 3, ct, executionCount: 5, duration: 7, firstExecution: Day.AddHours(11));
            await CoverAsync(connection, 1, ct);
            await using var source = DataSource(scratch);

            await TickAsync(source, NextDay.AddHours(2));
            Assert.Equal(3L, await SummarizedRowsAsync(connection, Day, ct));

            const string Fingerprint = @"SELECT count(*)::text || '/' || sum(execution_count)::text || '/' || max(collection_time)::text
FROM collect.query_store_interval_wide
WHERE server_id = 1 AND collection_time >= TIMESTAMP '2026-01-10' AND collection_time < TIMESTAMP '2026-01-11'";
            var fingerprintBefore = await ScalarAsync(connection, Fingerprint, ct);

            await ExecAsync(connection, "UPDATE collect.query_store_interval_wide SET avg_duration_us = 400, collection_time = TIMESTAMP '2026-01-10 10:30:00' WHERE query_id = 1", ct);
            await ExecAsync(connection, "UPDATE collect.query_store_interval_wide SET collection_time = TIMESTAMP '2026-01-11 00:20:00' WHERE query_id = 2", ct);
            await ExecAsync(connection, "UPDATE collect.query_store_interval_wide SET collection_time = TIMESTAMP '2026-01-10 11:00:00' WHERE query_id = 3", ct);

            /* A fingerprint of the day's rows is the same before and after, and the day is not. */
            Assert.Equal(fingerprintBefore, await ScalarAsync(connection, Fingerprint, ct));

            await TickAsync(source, NextDay.AddHours(25));

            await AssertEqualsDirectGroupByAsync(connection, Day, 3, ct);
            Assert.Equal(400m, await ScalarAsync(connection, "SELECT avg_duration_us_sum FROM collect.query_store_top_daily WHERE server_id = 1 AND query_id = 1", ct));
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.query_store_top_daily WHERE server_id = 1 AND query_id = 2", ct));
            Assert.Equal(1L, await ScalarAsync(connection, "SELECT count(*) FROM collect.query_store_top_daily WHERE server_id = 1 AND query_id = 3", ct));
        });
    }

    [Fact]
    public async Task PassTwoOverADayThatHadNoRows_StaysEmpty_AndIsRecordedFinal()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            await CoverAsync(connection, 1, ct);
            await using var source = DataSource(scratch);

            await TickAsync(source, NextDay.AddHours(2));
            await TickAsync(source, NextDay.AddHours(25));

            var built = await BuiltRowAsync(connection, Day, ct);
            Assert.Equal((short)2, built!.Value.Pass);
            Assert.Equal(0L, built.Value.SourceRows);
            Assert.Equal(0L, await SummarizedRowsAsync(connection, Day, ct));
        });
    }

    [Fact]
    public async Task PassTwoOverADayWhoseSourceWasPurged_RemovesItsSummaryRows_AsABuildFromNothingWould()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            await SeedGroupsAsync(connection, ct);
            await CoverAsync(connection, 1, ct);
            await using var source = DataSource(scratch);

            await TickAsync(source, NextDay.AddHours(2));
            Assert.Equal(5L, await SummarizedRowsAsync(connection, Day, ct));

            await ExecAsync(connection, "DELETE FROM collect.query_store_interval_wide WHERE server_id = 1", ct);
            await TickAsync(source, NextDay.AddHours(25));

            var built = await BuiltRowAsync(connection, Day, ct);
            Assert.Equal((short)2, built!.Value.Pass);
            Assert.Equal(0L, built.Value.SourceRows);
            Assert.Equal(0L, await SummarizedRowsAsync(connection, Day, ct));
        });
    }
}
