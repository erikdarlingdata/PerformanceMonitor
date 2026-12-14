/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10220: the references build (<see cref="ObjectReferencesDaily"/>) runs once more after pass 2 of the daily Query Store summary has
/// run over an unchanged source. An unchanged pass 2 keeps the summary's <c>built_at</c>, so the build is not planned from it, yet the
/// build reads <c>collect.query_store_text</c> and <c>collect.object_inventory</c>, which the summary does not hold: text stored, or a view
/// listed, between pass 1 and pass 2 has to reach <c>statements_without_text</c> and the view references. A day whose references build ran
/// before pass 2 could have run is planned again until a build runs after it, and then never again. A day first seen after pass 2 was due,
/// and a day whose pass 2 changed the source, get one references build each, and the executions copy, which reads the summary alone, still
/// finds nothing to copy after an unchanged pass 2. Every seed is at a fixed past date and every tick passes <c>nowUtc</c> explicitly, so no
/// fact reads the clock. Live facts run when <c>DARLING_TEST_PG</c> is set, each on its own scratch store.
/// </summary>
[Collection("live-postgres")]
public sealed class ObjectReferencesPassTwoLiveTests
{
    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the references pass two live pins (each mints its own scratch database).";

    private const int ServerId = 1;

    private const string Db = "Sales";

    private const int RetentionDays = 9;

    private const string DayText = "2026-01-10";

    private static readonly DateTime DayStart = new(2026, 1, 10, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>When pass 1 of the day is due.</summary>
    private static DateTime Pass1At => DayStart.AddDays(1) + QueryStoreTopDaily.BuildAfter;

    /// <summary>When pass 2 of the day is due: the instant the references build's second run is measured from.</summary>
    private static DateTime Pass2At => DayStart.AddDays(1) + QueryStoreTopDaily.FinalBuildAfter;

    private static readonly string ModuleRowVersionSql =
        $"SELECT xmin::text || ' ' || ctid::text FROM {ObjectExecutionsDaily.Table} WHERE server_id = {ServerId} AND module_name = 'dbo.OrdersProc'";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static int s_interval;

    private static async Task RunLiveAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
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

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One wide-table row of the day, collected at <paramref name="collectionTime"/>, for the Sales database.</summary>
    private static async Task SeedWideAsync(
        NpgsqlConnection connection, DateTime collectionTime, long queryId, long executions, CancellationToken ct, string? moduleName = null)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc)
VALUES
(@ct, @server, @db, @query, @query, 'Regular', @first, @ct,
 @module, 'h' || @query, @ec, 100, 'p', NULL, @interval, @first)", connection);
        command.Parameters.Add(new NpgsqlParameter("ct", NpgsqlDbType.Timestamp) { Value = collectionTime });
        command.Parameters.Add(new NpgsqlParameter("server", NpgsqlDbType.Integer) { Value = ServerId });
        command.Parameters.Add(new NpgsqlParameter("db", NpgsqlDbType.Text) { Value = Db });
        command.Parameters.Add(new NpgsqlParameter("query", NpgsqlDbType.Bigint) { Value = queryId });
        command.Parameters.Add(new NpgsqlParameter("first", NpgsqlDbType.Timestamp) { Value = collectionTime.AddMinutes(-10) });
        command.Parameters.Add(new NpgsqlParameter("module", NpgsqlDbType.Text) { Value = (object?)moduleName ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter("ec", NpgsqlDbType.Bigint) { Value = executions });
        command.Parameters.Add(new NpgsqlParameter("interval", NpgsqlDbType.Bigint) { Value = (long)Interlocked.Increment(ref s_interval) });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static Task PlantTextAsync(NpgsqlConnection connection, long queryId, string text, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ($1,$2,$3,$4,$5)",
            ServerId, Db, queryId, text, DarlingMcpTestData.Naive(DayStart.AddHours(5)));

    private static Task PlantViewAsync(NpgsqlConnection connection, string name, DateTime at, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.object_inventory (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_id, type_desc, create_date, modify_date) VALUES ($1,$2,$3,$4,$5,'dbo',$6,$7,'VIEW',NULL,NULL)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, "srv" + ServerId, Db, name, name.GetHashCode(StringComparison.Ordinal));

    /// <summary>
    /// Enrolls the server with a coverage claim that starts the summary's days at the test day, and seeds the day: statement 1 (40
    /// executions, in the module <c>dbo.OrdersProc</c>, text stored, names the view <c>dbo.vOrders</c>) and statement 2 (7 executions, no
    /// text row yet).
    /// </summary>
    private static async Task SeedDayAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ExecAsync(connection,
            $"INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES ({ServerId}, 'srv{ServerId}', TRUE) ON CONFLICT (server_id) DO NOTHING", ct);
        await ExecAsync(connection,
            $"INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ({ServerId}, TIMESTAMP '2026-01-09 00:00:00', TIMESTAMP '2026-03-01 00:00:00')", ct);
        await SeedWideAsync(connection, DayStart.AddHours(3), 1, 40, ct, moduleName: "dbo.OrdersProc");
        await SeedWideAsync(connection, DayStart.AddHours(4), 2, 7, ct);
        await PlantTextAsync(connection, 1, "SELECT a FROM dbo.vOrders", ct);
    }

    private static async Task<QueryStoreTopDaily.TickResult> SummaryTickAsync(NpgsqlDataSource source, DateTime nowUtc)
    {
        var result = await QueryStoreTopDaily.RunTickAsync(source, nowUtc, RetentionDays, NullLogger.Instance, TestContext.Current.CancellationToken);
        Assert.Equal(0, result.Failed);
        return result;
    }

    private static async Task<ObjectReferencesDaily.TickResult> ReferencesTickAsync(NpgsqlDataSource source, DateTime nowUtc)
    {
        var result = await ObjectReferencesDaily.RunTickAsync(source, nowUtc, NullLogger.Instance, TestContext.Current.CancellationToken);
        Assert.Equal(0, result.Failed);
        return result;
    }

    private static async Task<ObjectExecutionsDaily.TickResult> ExecutionsTickAsync(NpgsqlDataSource source, DateTime nowUtc)
    {
        var result = await ObjectExecutionsDaily.RunTickAsync(source, nowUtc, NullLogger.Instance, TestContext.Current.CancellationToken);
        Assert.Equal(0, result.Failed);
        return result;
    }

    /// <summary>The summary's built row of the day: the pass it is at and when its rows were last written.</summary>
    private static async Task<(short Pass, DateTime BuiltAt)> SummaryBuiltAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT pass, built_at FROM collect.query_store_top_daily_built WHERE server_id = {ServerId} AND day = DATE '{DayText}'", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt16(0), reader.GetDateTime(1));
    }

    /// <summary>The references build's own row of the day: the summary build it read and when it ran.</summary>
    private static async Task<(DateTime SourceBuiltAt, DateTime BuiltAt)> ReferencesBuiltAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT source_built_at, built_at FROM {ObjectReferencesDaily.BuiltTable} WHERE server_id = {ServerId} AND day = DATE '{DayText}'", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetDateTime(0), reader.GetDateTime(1));
    }

    /// <summary>The Sales database's counts of the day as <c>statements/without text/unparsed/executions</c>.</summary>
    private static async Task<string> DatabaseCountsAsync(NpgsqlConnection connection, CancellationToken ct) =>
        (string)(await ScalarAsync(connection,
            $"SELECT statements || '/' || statements_without_text || '/' || statements_unparsed || '/' || execution_count FROM {ObjectReferencesDaily.DatabaseDaysTable} WHERE server_id = {ServerId} AND database_name = '{Db}' AND day = DATE '{DayText}'", ct))!;

    /// <summary>The executions the references table holds for a view on the day, or no value when the view has no row.</summary>
    private static Task<object?> ReferenceExecutionsAsync(NpgsqlConnection connection, string foldedName, CancellationToken ct) =>
        ScalarAsync(connection,
            $"SELECT execution_count::bigint FROM {ObjectReferencesDaily.Table} WHERE server_id = {ServerId} AND day = DATE '{DayText}' AND referenced_name = '{foldedName}'", ct);

    [Fact]
    public async Task TextStoredBetweenThePasses_ReachesTheReferences_WhenPassTwoFindsTheSourceUnchanged()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            await SeedDayAsync(connection, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            /* Pass 1, then the references build of the day: statement 2 has no stored text, so it is counted and not looked into. */
            Assert.Equal(1, (await SummaryTickAsync(source, Pass1At)).BuiltPass1);
            Assert.Equal(1, (await ReferencesTickAsync(source, Pass1At.AddMinutes(5))).Built);
            Assert.Equal("2/1/0/47", await DatabaseCountsAsync(connection, ct));
            Assert.Equal(40L, await ReferenceExecutionsAsync(connection, "vorders", ct));
            Assert.Null(await ReferenceExecutionsAsync(connection, "vcustomers", ct));

            /* The text of statement 2 is stored after that build and before pass 2, and the source does not change: pass 2 keeps the
               summary's built_at and writes no summary row. */
            await PlantTextAsync(connection, 2, "SELECT * FROM dbo.vCustomers", ct);
            var pass2 = await SummaryTickAsync(source, Pass2At);
            Assert.Equal(1, pass2.BuiltPass2);
            Assert.Equal(1, pass2.Unchanged);
            var summary = await SummaryBuiltAsync(connection, ct);
            Assert.Equal((short)2, summary.Pass);
            Assert.Equal(Pass1At, summary.BuiltAt);

            /* The references build runs again, so the statement is no longer without text and its view is recorded. */
            var second = await ReferencesTickAsync(source, Pass2At.AddMinutes(5));
            Assert.Equal("2/0/0/47", await DatabaseCountsAsync(connection, ct));
            Assert.Equal(40L, await ReferenceExecutionsAsync(connection, "vorders", ct));
            Assert.Equal(7L, await ReferenceExecutionsAsync(connection, "vcustomers", ct));
            Assert.Equal(1, second.Built);
        });
    }

    [Fact]
    public async Task AViewListedBetweenThePasses_IsFoundInAnUnparsedStatement_WhenPassTwoFindsTheSourceUnchanged()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            await SeedDayAsync(connection, ct);
            await SeedWideAsync(connection, DayStart.AddHours(5), 3, 11, ct);
            await PlantTextAsync(connection, 3, "SELEC broken FROM dbo.vLegacy", ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            /* Statement 3 does not parse, so its text is searched for the views the database's newest object list holds, and there is no list. */
            await SummaryTickAsync(source, Pass1At);
            Assert.Equal(1, (await ReferencesTickAsync(source, Pass1At.AddMinutes(5))).Built);
            Assert.Null(await ReferenceExecutionsAsync(connection, "vlegacy", ct));

            /* The object list is collected between the passes. The unchanged pass 2 leaves the summary alone, and the next build finds the view. */
            await PlantViewAsync(connection, "vLegacy", Pass1At.AddHours(10), ct);
            Assert.Equal(1, (await SummaryTickAsync(source, Pass2At)).Unchanged);
            await ReferencesTickAsync(source, Pass2At.AddMinutes(5));
            Assert.Equal(11L, await ReferenceExecutionsAsync(connection, "vlegacy", ct));
        });
    }

    [Fact]
    public async Task AfterTheReferencesBuildThatFollowsPassTwo_NoTickPlansTheDayAgain()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            await SeedDayAsync(connection, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            await SummaryTickAsync(source, Pass1At);
            Assert.Equal(1, (await ReferencesTickAsync(source, Pass1At.AddMinutes(5))).Built);
            await PlantTextAsync(connection, 2, "SELECT * FROM dbo.vCustomers", ct);
            await SummaryTickAsync(source, Pass2At);

            /* The build runs at the very instant pass 2 became due, the earliest a build that follows pass 2 can run. It is recorded at that
               time, which is not before the instant, so the day is not planned for a third build. */
            Assert.Equal(1, (await ReferencesTickAsync(source, Pass2At)).Built);
            var built = await ReferencesBuiltAsync(connection, ct);
            Assert.Equal(Pass2At, built.BuiltAt);
            Assert.Equal(Pass1At, built.SourceBuiltAt);

            foreach (var later in new[] { Pass2At.AddMinutes(1), Pass2At.AddHours(1), Pass2At.AddDays(1), Pass2At.AddDays(4) })
            {
                Assert.Equal(0, (await ReferencesTickAsync(source, later)).Built);
            }

            Assert.Equal(built, await ReferencesBuiltAsync(connection, ct));
            Assert.Equal("2/0/0/47", await DatabaseCountsAsync(connection, ct));
        });
    }

    [Fact]
    public async Task ADayFirstSeenAfterPassTwoIsDue_GetsOneReferencesBuild()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            await SeedDayAsync(connection, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            /* No built row yet when pass 2 is already due: the day is built once, straight at pass 2. */
            var summaryTick = await SummaryTickAsync(source, Pass2At);
            Assert.Equal(0, summaryTick.BuiltPass1);
            Assert.Equal(1, summaryTick.BuiltPass2);
            var summary = await SummaryBuiltAsync(connection, ct);
            Assert.Equal((short)2, summary.Pass);
            Assert.Equal(Pass2At, summary.BuiltAt);

            Assert.Equal(1, (await ReferencesTickAsync(source, Pass2At.AddMinutes(5))).Built);
            var built = await ReferencesBuiltAsync(connection, ct);
            Assert.Equal(Pass2At, built.SourceBuiltAt);
            Assert.Equal(Pass2At.AddMinutes(5), built.BuiltAt);

            /* The build already ran after pass 2 was due, so no later tick plans it: one build, not two. */
            foreach (var later in new[] { Pass2At.AddHours(1), Pass2At.AddDays(1) })
            {
                Assert.Equal(0, (await ReferencesTickAsync(source, later)).Built);
            }

            Assert.Equal(built, await ReferencesBuiltAsync(connection, ct));
        });
    }

    [Fact]
    public async Task APassTwoOverAChangedSource_ReplansThroughBuiltAt_AndBuildsTheReferencesOnce()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            await SeedDayAsync(connection, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            await SummaryTickAsync(source, Pass1At);
            Assert.Equal(1, (await ReferencesTickAsync(source, Pass1At.AddMinutes(5))).Built);
            Assert.Equal(1, (await ExecutionsTickAsync(source, Pass1At.AddMinutes(5))).Copied);

            /* Between the passes statement 2 gets its text and a third statement arrives in the day's source. */
            await PlantTextAsync(connection, 2, "SELECT * FROM dbo.vCustomers", ct);
            await SeedWideAsync(connection, DayStart.AddHours(5), 3, 11, ct);
            await PlantTextAsync(connection, 3, "SELECT * FROM dbo.vShipments", ct);

            var pass2 = await SummaryTickAsync(source, Pass2At);
            Assert.Equal(1, pass2.BuiltPass2);
            Assert.Equal(0, pass2.Unchanged);
            Assert.Equal(Pass2At, (await SummaryBuiltAsync(connection, ct)).BuiltAt);

            /* The summary's built_at moved, which plans both copies of the day, and the references build runs once. */
            Assert.Equal(1, (await ReferencesTickAsync(source, Pass2At.AddMinutes(5))).Built);
            Assert.Equal(1, (await ExecutionsTickAsync(source, Pass2At.AddMinutes(5))).Copied);
            Assert.Equal("3/0/0/58", await DatabaseCountsAsync(connection, ct));
            Assert.Equal(7L, await ReferenceExecutionsAsync(connection, "vcustomers", ct));
            Assert.Equal(11L, await ReferenceExecutionsAsync(connection, "vshipments", ct));
            var built = await ReferencesBuiltAsync(connection, ct);
            Assert.Equal(Pass2At, built.SourceBuiltAt);
            Assert.Equal(Pass2At.AddMinutes(5), built.BuiltAt);

            Assert.Equal(0, (await ReferencesTickAsync(source, Pass2At.AddHours(1))).Built);
            Assert.Equal(0, (await ExecutionsTickAsync(source, Pass2At.AddHours(1))).Copied);
            Assert.Equal(built, await ReferencesBuiltAsync(connection, ct));
        });
    }

    [Fact]
    public async Task AnUnchangedPassTwo_LeavesTheExecutionsCopyWithNothingToCopy()
    {
        await RunLiveAsync(async (scratch, connection, ct) =>
        {
            await SeedDayAsync(connection, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            await SummaryTickAsync(source, Pass1At);
            Assert.Equal(1, (await ExecutionsTickAsync(source, Pass1At.AddMinutes(5))).Copied);
            var moduleRow = await ScalarAsync(connection, ModuleRowVersionSql, ct);
            Assert.NotNull(moduleRow);

            /* The references build runs a second time for this day, and the executions copy, which reads the summary alone, does not. */
            await PlantTextAsync(connection, 2, "SELECT * FROM dbo.vCustomers", ct);
            Assert.Equal(1, (await SummaryTickAsync(source, Pass2At)).Unchanged);
            Assert.Equal(0, (await ExecutionsTickAsync(source, Pass2At.AddMinutes(5))).Copied);
            Assert.Equal(moduleRow, await ScalarAsync(connection, ModuleRowVersionSql, ct));
        });
    }
}
