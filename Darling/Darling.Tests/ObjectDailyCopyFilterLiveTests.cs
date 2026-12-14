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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10220: the copies of the daily Query Store summary into the object dailies filter before the insert. A copy that finds a stored row
/// already holding what the merge would leave writes nothing (no insert, no update, no row lock), and a copy that changes one value
/// rewrites that value's row and no other. <see cref="ObjectExecutionsDaily.CopyDaySql"/> and
/// <see cref="ObjectExecutionsDaily.CopyDatabaseDaysSql"/> keep the larger count and the newer time. <see cref="ObjectReferencesDaily.UpsertReferencesSql"/>
/// keeps the larger counts, the newer time, a text match that holds only while every build agrees and the first spelling.
/// <see cref="ObjectReferencesDaily.UpsertDatabasesSql"/> keeps a build whose statement count is at least the stored one, and an equal
/// statement count still carries changed counts, so its comparison stays <c>&gt;=</c>. Every row is compared by its xmin and ctid, which a
/// row that was written again changes whatever its values. Live facts run when <c>DARLING_TEST_PG</c> is set, each on its own scratch store.
/// </summary>
[Collection("live-postgres")]
public sealed class ObjectDailyCopyFilterLiveTests
{
    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the object daily copy filter live pins (each mints its own scratch database).";

    private const int ServerId = 4242;

    private const string Db = "Sales";

    private static readonly DateOnly Day = new(2026, 1, 10);

    private static readonly DateTime BuiltAt = new(2026, 1, 11, 2, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime Now = new(2026, 1, 12, 12, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime T0 = new(2026, 1, 10, 8, 0, 0, DateTimeKind.Unspecified);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task RunLiveAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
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
            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }

    /// <summary>The version of every row of <paramref name="table"/> for the server, by <paramref name="keyColumn"/>: the row's xmin, ctid and text.</summary>
    private static async Task<Dictionary<string, string>> VersionsAsync(NpgsqlConnection connection, string table, string keyColumn, CancellationToken ct)
    {
        var versions = new Dictionary<string, string>();
        await using var command = new NpgsqlCommand(
            $"SELECT t.{keyColumn}, t.xmin::text || ' ' || t.ctid::text || ' ' || t::text FROM {table} AS t WHERE t.server_id = {ServerId}", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            versions[reader.GetString(0)] = reader.GetString(1);
        }

        return versions;
    }

    private static Task PlantTopDailyAsync(
        NpgsqlConnection connection, string database, string module, long queryId, long executions, DateTime? lastExecution, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.query_store_top_daily (server_id, day, database_name, query_id, plan_id, module_name, interval_rows, execution_count_sum, avg_duration_us_n, avg_cpu_time_us_n, avg_logical_io_reads_n, avg_logical_io_writes_n, avg_physical_io_reads_n, avg_rowcount_n, last_execution_time_max)
VALUES ($1,$2,$3,$4,1,$5,1,$6,1,1,1,1,1,1,$7)",
            ServerId, Day, database, queryId, module, (decimal)executions, lastExecution is { } t ? (object)DarlingMcpTestData.Naive(t) : null);

    private static Task PlantBuiltAsync(NpgsqlConnection connection, DateTime builtAt, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.query_store_top_daily_built (server_id, day, pass, built_at, source_rows) VALUES ($1,$2,2,$3,1)
ON CONFLICT (server_id, day) DO UPDATE SET built_at = EXCLUDED.built_at",
            ServerId, Day, DarlingMcpTestData.Naive(builtAt));

    private static Task PlantTextAsync(NpgsqlConnection connection, string database, long queryId, string text, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ($1,$2,$3,$4,$5)",
            ServerId, database, queryId, text, DarlingMcpTestData.Naive(T0));

    private static async Task<int> CopyAsync(NpgsqlConnection connection, DateTime sourceBuiltAt, CancellationToken ct) =>
        await ObjectExecutionsDaily.CopyDayAsync(connection, new ObjectExecutionsDaily.Copy(ServerId, Day, sourceBuiltAt), Now, ct);

    private static string ModuleValues(string module) =>
        $"SELECT execution_count::bigint::text || '/' || COALESCE(last_execution_time::text, '<null>') FROM {ObjectExecutionsDaily.Table} WHERE server_id = {ServerId} AND module_name = '{module}'";

    [Fact]
    public async Task CopyingTheSameDayAgain_WritesNoModuleRowAndNoDatabaseRow()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await PlantTopDailyAsync(connection, Db, "dbo.a", 1, 40, T0.AddHours(3), ct);
            await PlantTopDailyAsync(connection, Db, "dbo.a", 2, 2, T0.AddHours(1), ct);
            await PlantTopDailyAsync(connection, Db, "dbo.b", 3, 10, T0.AddHours(4), ct);
            await PlantTopDailyAsync(connection, "Other", "dbo.c", 4, 7, T0.AddHours(5), ct);
            await PlantTopDailyAsync(connection, Db, "Adhoc", 5, 9_000, T0.AddHours(2), ct);
            await PlantBuiltAsync(connection, BuiltAt, ct);

            Assert.Equal(3, await CopyAsync(connection, BuiltAt, ct));
            var modules = await VersionsAsync(connection, ObjectExecutionsDaily.Table, "module_name", ct);
            var databases = await VersionsAsync(connection, ObjectExecutionsDaily.DatabaseDaysTable, "database_name", ct);
            Assert.Equal(3, modules.Count);
            Assert.Equal(2, databases.Count);
            Assert.Equal("42/" + T0.AddHours(3).ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture), await ScalarAsync(connection, ModuleValues("dbo.a"), ct));

            /* The second copy of the unchanged day writes no row to either table, and every row is the version the first copy wrote. */
            Assert.Equal(0, await CopyAsync(connection, BuiltAt, ct));
            Assert.Equal(modules, await VersionsAsync(connection, ObjectExecutionsDaily.Table, "module_name", ct));
            Assert.Equal(databases, await VersionsAsync(connection, ObjectExecutionsDaily.DatabaseDaysTable, "database_name", ct));
        });
    }

    [Fact]
    public async Task ACopyThatChangesOneValue_RewritesOnlyThatValuesRow()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await PlantTopDailyAsync(connection, Db, "dbo.a", 1, 40, T0.AddHours(3), ct);
            await PlantTopDailyAsync(connection, Db, "dbo.b", 3, 10, T0.AddHours(4), ct);
            await PlantTopDailyAsync(connection, "Other", "dbo.c", 4, 7, T0.AddHours(5), ct);
            await PlantBuiltAsync(connection, BuiltAt, ct);
            Assert.Equal(3, await CopyAsync(connection, BuiltAt, ct));
            var modules = await VersionsAsync(connection, ObjectExecutionsDaily.Table, "module_name", ct);
            var databases = await VersionsAsync(connection, ObjectExecutionsDaily.DatabaseDaysTable, "database_name", ct);

            /* A larger count for one module: its row and its database's day move, and nothing else does. */
            await ExecuteAsync(connection, $"UPDATE collect.query_store_top_daily SET execution_count_sum = 50 WHERE server_id = {ServerId} AND query_id = 1", ct);
            Assert.Equal(1, await CopyAsync(connection, BuiltAt.AddHours(1), ct));
            var afterCount = await VersionsAsync(connection, ObjectExecutionsDaily.Table, "module_name", ct);
            Assert.NotEqual(modules["dbo.a"], afterCount["dbo.a"]);
            Assert.Equal(modules["dbo.b"], afterCount["dbo.b"]);
            Assert.Equal(modules["dbo.c"], afterCount["dbo.c"]);
            Assert.StartsWith("50/", (string)(await ScalarAsync(connection, ModuleValues("dbo.a"), ct))!, StringComparison.Ordinal);
            var databasesAfterCount = await VersionsAsync(connection, ObjectExecutionsDaily.DatabaseDaysTable, "database_name", ct);
            Assert.NotEqual(databases[Db], databasesAfterCount[Db]);
            Assert.Equal(databases["Other"], databasesAfterCount["Other"]);

            /* A newer execution time for another module: that module's row moves. Its database's day holds the same count, so it does not. */
            await ExecuteAsync(connection,
                $"UPDATE collect.query_store_top_daily SET last_execution_time_max = TIMESTAMP '2026-01-10 22:00:00' WHERE server_id = {ServerId} AND query_id = 3", ct);
            Assert.Equal(1, await CopyAsync(connection, BuiltAt.AddHours(2), ct));
            var afterTime = await VersionsAsync(connection, ObjectExecutionsDaily.Table, "module_name", ct);
            Assert.Equal(afterCount["dbo.a"], afterTime["dbo.a"]);
            Assert.NotEqual(afterCount["dbo.b"], afterTime["dbo.b"]);
            Assert.Equal(afterCount["dbo.c"], afterTime["dbo.c"]);
            Assert.EndsWith("2026-01-10 22:00:00", (string)(await ScalarAsync(connection, ModuleValues("dbo.b"), ct))!, StringComparison.Ordinal);
            Assert.Equal(databasesAfterCount, await VersionsAsync(connection, ObjectExecutionsDaily.DatabaseDaysTable, "database_name", ct));
        });
    }

    [Fact]
    public async Task ACopyFromALowerCountOrAnOlderTime_WritesNothing_AndKeepsTheLargerOnes()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await PlantTopDailyAsync(connection, Db, "dbo.a", 1, 40, T0.AddHours(3), ct);
            await PlantBuiltAsync(connection, BuiltAt, ct);
            Assert.Equal(1, await CopyAsync(connection, BuiltAt, ct));
            var modules = await VersionsAsync(connection, ObjectExecutionsDaily.Table, "module_name", ct);
            var databases = await VersionsAsync(connection, ObjectExecutionsDaily.DatabaseDaysTable, "database_name", ct);

            /* The summary day is rebuilt from a partly purged source: a smaller count, an older time and no time at all. The copy only adds. */
            await ExecuteAsync(connection,
                $"UPDATE collect.query_store_top_daily SET execution_count_sum = 3, last_execution_time_max = TIMESTAMP '2026-01-10 01:00:00' WHERE server_id = {ServerId}", ct);
            Assert.Equal(0, await CopyAsync(connection, BuiltAt.AddHours(1), ct));
            await ExecuteAsync(connection, $"UPDATE collect.query_store_top_daily SET last_execution_time_max = NULL WHERE server_id = {ServerId}", ct);
            Assert.Equal(0, await CopyAsync(connection, BuiltAt.AddHours(2), ct));

            Assert.Equal(modules, await VersionsAsync(connection, ObjectExecutionsDaily.Table, "module_name", ct));
            Assert.Equal(databases, await VersionsAsync(connection, ObjectExecutionsDaily.DatabaseDaysTable, "database_name", ct));
            Assert.StartsWith("40/", (string)(await ScalarAsync(connection, ModuleValues("dbo.a"), ct))!, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task ACopyIntoAStoredRowWithNoExecutionTime_FillsItIn_AndACopyWithNoTimeLeavesAStoredTimeAlone()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            /* dbo.d is stored without a time and the summary has one. dbo.e is stored with a time and the summary has none. */
            await ExecuteAsync(connection,
                $"INSERT INTO {ObjectExecutionsDaily.Table} VALUES ({ServerId}, '{Db}', 'dbo.d', DATE '2026-01-10', 5, NULL), ({ServerId}, '{Db}', 'dbo.e', DATE '2026-01-10', 5, TIMESTAMP '2026-01-10 05:00:00')", ct);
            await PlantTopDailyAsync(connection, Db, "dbo.d", 1, 5, T0.AddHours(3), ct);
            await PlantTopDailyAsync(connection, Db, "dbo.e", 2, 5, null, ct);
            await PlantBuiltAsync(connection, BuiltAt, ct);
            var before = await VersionsAsync(connection, ObjectExecutionsDaily.Table, "module_name", ct);

            Assert.Equal(1, await CopyAsync(connection, BuiltAt, ct));
            var after = await VersionsAsync(connection, ObjectExecutionsDaily.Table, "module_name", ct);
            Assert.NotEqual(before["dbo.d"], after["dbo.d"]);
            Assert.Equal(before["dbo.e"], after["dbo.e"]);
            Assert.EndsWith("2026-01-10 11:00:00", (string)(await ScalarAsync(connection, ModuleValues("dbo.d"), ct))!, StringComparison.Ordinal);
            Assert.EndsWith("2026-01-10 05:00:00", (string)(await ScalarAsync(connection, ModuleValues("dbo.e"), ct))!, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task BuildingTheSameReferencesDayAgain_WritesNoReferenceRowAndNoDatabaseRow_AndAChangedCountRewritesOnlyItsOwnRows()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await PlantStatementAsync(connection, 1, 40, "(@p1 int)SELECT a FROM dbo.vOrders WHERE id = @p1", ct);
            await PlantStatementAsync(connection, 2, 5, "SELECT * FROM dbo.vCustomers", ct);
            await PlantStatementAsync(connection, 3, 9, text: null, ct);
            await PlantBuiltAsync(connection, BuiltAt, ct);
            var item = new ObjectReferencesDaily.Build(ServerId, Day, BuiltAt);
            var fallback = new Dictionary<string, List<string>>();

            Assert.Equal(2, await ObjectReferencesDaily.BuildDayAsync(connection, item, fallback, Now, ct));
            var references = await VersionsAsync(connection, ObjectReferencesDaily.Table, "referenced_name", ct);
            var databases = await VersionsAsync(connection, ObjectReferencesDaily.DatabaseDaysTable, "database_name", ct);
            Assert.Equal(2, references.Count);
            Assert.Single(databases);
            Assert.Equal(3L, await ScalarAsync(connection, $"SELECT statements FROM {ObjectReferencesDaily.DatabaseDaysTable} WHERE server_id = {ServerId}", ct));
            var executionsBefore = Convert.ToInt64(await ScalarAsync(connection, $"SELECT execution_count FROM {ObjectReferencesDaily.DatabaseDaysTable} WHERE server_id = {ServerId}", ct));

            /* The same day built again: no reference row and no database row is written. */
            Assert.Equal(0, await ObjectReferencesDaily.BuildDayAsync(connection, item, fallback, Now.AddHours(1), ct));
            Assert.Equal(references, await VersionsAsync(connection, ObjectReferencesDaily.Table, "referenced_name", ct));
            Assert.Equal(databases, await VersionsAsync(connection, ObjectReferencesDaily.DatabaseDaysTable, "database_name", ct));

            /* One statement ran more often: its view's row and the database's day move (the statement count is equal, and the equal count
               still carries the new execution count), and the other view's row does not. */
            await ExecuteAsync(connection, $"UPDATE collect.query_store_top_daily SET execution_count_sum = 9 WHERE server_id = {ServerId} AND query_id = 2", ct);
            Assert.Equal(1, await ObjectReferencesDaily.BuildDayAsync(connection, item, fallback, Now.AddHours(2), ct));
            var afterReferences = await VersionsAsync(connection, ObjectReferencesDaily.Table, "referenced_name", ct);
            Assert.Equal(references["vorders"], afterReferences["vorders"]);
            Assert.NotEqual(references["vcustomers"], afterReferences["vcustomers"]);
            var afterDatabases = await VersionsAsync(connection, ObjectReferencesDaily.DatabaseDaysTable, "database_name", ct);
            Assert.NotEqual(databases[Db], afterDatabases[Db]);
            Assert.Equal(3L, await ScalarAsync(connection, $"SELECT statements FROM {ObjectReferencesDaily.DatabaseDaysTable} WHERE server_id = {ServerId}", ct));
            Assert.Equal(executionsBefore + 4, Convert.ToInt64(await ScalarAsync(connection, $"SELECT execution_count FROM {ObjectReferencesDaily.DatabaseDaysTable} WHERE server_id = {ServerId}", ct)));
        });
    }

    private static async Task PlantStatementAsync(NpgsqlConnection connection, long queryId, long executions, string? text, CancellationToken ct)
    {
        await PlantTopDailyAsync(connection, Db, "Adhoc", queryId, executions, T0.AddHours(queryId), ct);
        if (text is not null)
        {
            await PlantTextAsync(connection, Db, queryId, text, ct);
        }
    }

    /// <summary>Runs <see cref="ObjectReferencesDaily.UpsertDatabasesSql"/> for one database. Returns the rows it wrote.</summary>
    private static async Task<int> UpsertDatabaseAsync(
        NpgsqlConnection connection, long statements, long withoutText, long unparsed, decimal executions, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(ObjectReferencesDaily.UpsertDatabasesSql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Day });
        AddArray(command, NpgsqlDbType.Text, new[] { Db });
        AddArray(command, NpgsqlDbType.Bigint, new[] { statements });
        AddArray(command, NpgsqlDbType.Bigint, new[] { withoutText });
        AddArray(command, NpgsqlDbType.Bigint, new[] { unparsed });
        AddArray(command, NpgsqlDbType.Numeric, new[] { executions });
        return await command.ExecuteNonQueryAsync(ct);
    }

    private static void AddArray<T>(NpgsqlCommand command, NpgsqlDbType elementType, T[] values) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | elementType, Value = values });

    private static async Task<string> DatabaseRowAsync(NpgsqlConnection connection, CancellationToken ct) =>
        (string)(await ScalarAsync(connection,
            $"SELECT statements || '/' || statements_without_text || '/' || statements_unparsed || '/' || execution_count FROM {ObjectReferencesDaily.DatabaseDaysTable} WHERE server_id = {ServerId}", ct))!;

    [Fact]
    public async Task TheDatabaseUpsert_SkipsAnEqualRow_CarriesChangedCountsOnAnEqualStatementCount_AndRefusesALowerStatementCount()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            Assert.Equal(1, await UpsertDatabaseAsync(connection, 10, 2, 1, 100m, ct));
            var first = await VersionsAsync(connection, ObjectReferencesDaily.DatabaseDaysTable, "database_name", ct);

            Assert.Equal(0, await UpsertDatabaseAsync(connection, 10, 2, 1, 100m, ct));
            Assert.Equal(first, await VersionsAsync(connection, ObjectReferencesDaily.DatabaseDaysTable, "database_name", ct));

            /* The statement count is equal and the counts that come with it are not: they replace the stored ones, so the comparison is
               not strict. */
            Assert.Equal(1, await UpsertDatabaseAsync(connection, 10, 1, 1, 150m, ct));
            Assert.Equal("10/1/1/150", await DatabaseRowAsync(connection, ct));
            var second = await VersionsAsync(connection, ObjectReferencesDaily.DatabaseDaysTable, "database_name", ct);
            Assert.NotEqual(first[Db], second[Db]);

            /* A lower statement count is refused whatever else it carries. */
            Assert.Equal(0, await UpsertDatabaseAsync(connection, 9, 0, 0, 999m, ct));
            Assert.Equal("10/1/1/150", await DatabaseRowAsync(connection, ct));
            Assert.Equal(second, await VersionsAsync(connection, ObjectReferencesDaily.DatabaseDaysTable, "database_name", ct));

            /* A higher one replaces the row, and the same row again is skipped. */
            Assert.Equal(1, await UpsertDatabaseAsync(connection, 11, 1, 1, 150m, ct));
            Assert.Equal("11/1/1/150", await DatabaseRowAsync(connection, ct));
            var third = await VersionsAsync(connection, ObjectReferencesDaily.DatabaseDaysTable, "database_name", ct);
            Assert.Equal(0, await UpsertDatabaseAsync(connection, 11, 1, 1, 150m, ct));
            Assert.Equal(third, await VersionsAsync(connection, ObjectReferencesDaily.DatabaseDaysTable, "database_name", ct));
        });
    }

    /// <summary>One referenced name for <see cref="UpsertReferencesAsync"/>.</summary>
    private sealed record Reference(
        string Name, decimal Executions, int Statements, DateTime? Last, bool TextMatched, string SchemaAsSeen = "dbo", string? NameAsSeen = null);

    /// <summary>Runs <see cref="ObjectReferencesDaily.UpsertReferencesSql"/> for some names of the Sales database. Returns the rows it wrote.</summary>
    private static async Task<int> UpsertReferencesAsync(NpgsqlConnection connection, CancellationToken ct, params Reference[] rows)
    {
        await using var command = new NpgsqlCommand(ObjectReferencesDaily.UpsertReferencesSql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = Day });
        AddArray(command, NpgsqlDbType.Text, rows.Select(_ => Db).ToArray());
        AddArray(command, NpgsqlDbType.Text, rows.Select(_ => string.Empty).ToArray());
        AddArray(command, NpgsqlDbType.Text, rows.Select(_ => "dbo").ToArray());
        AddArray(command, NpgsqlDbType.Text, rows.Select(r => r.Name).ToArray());
        AddArray(command, NpgsqlDbType.Boolean, rows.Select(_ => false).ToArray());
        AddArray(command, NpgsqlDbType.Numeric, rows.Select(r => r.Executions).ToArray());
        AddArray(command, NpgsqlDbType.Integer, rows.Select(r => r.Statements).ToArray());
        AddArray(command, NpgsqlDbType.Timestamp, rows.Select(r => r.Last).ToArray());
        AddArray(command, NpgsqlDbType.Boolean, rows.Select(r => r.TextMatched).ToArray());
        AddArray(command, NpgsqlDbType.Text, rows.Select(r => r.SchemaAsSeen).ToArray());
        AddArray(command, NpgsqlDbType.Text, rows.Select(r => r.NameAsSeen ?? r.Name).ToArray());
        return await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> ReferenceRowAsync(NpgsqlConnection connection, string name, CancellationToken ct) =>
        (string)(await ScalarAsync(connection,
            $@"SELECT execution_count || '/' || statement_count || '/' || COALESCE(last_execution_time::text, '<null>') || '/' || text_matched || '/' || referenced_schema_as_seen || '/' || referenced_name_as_seen
               FROM {ObjectReferencesDaily.Table} WHERE server_id = {ServerId} AND referenced_name = '{name}'", ct))!;

    [Fact]
    public async Task TheReferencesUpsert_WritesARowOnlyWhenTheMergedRowDiffersFromTheStoredOne()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            var first = new Reference("vorders", 40m, 1, T0.AddHours(3), true, "dbo", "vOrders");
            Assert.Equal(1, await UpsertReferencesAsync(connection, ct, first));
            var stored = await VersionsAsync(connection, ObjectReferencesDaily.Table, "referenced_name", ct);
            Assert.Equal("40/1/2026-01-10 11:00:00/true/dbo/vOrders", await ReferenceRowAsync(connection, "vorders", ct));

            /* The same name again, and a name met with a smaller count, an older time and another spelling: the merge leaves the stored row as it is. */
            Assert.Equal(0, await UpsertReferencesAsync(connection, ct, first));
            Assert.Equal(0, await UpsertReferencesAsync(connection, ct, first with { Executions = 30m, Last = T0, SchemaAsSeen = "DBO", NameAsSeen = "VORDERS" }));
            Assert.Equal(0, await UpsertReferencesAsync(connection, ct, first with { Last = null }));
            Assert.Equal(stored, await VersionsAsync(connection, ObjectReferencesDaily.Table, "referenced_name", ct));

            /* The flag is true only while every build found the name by the text search alone: a build that did not turns it false, and a later build that did leaves it false. */
            Assert.Equal(1, await UpsertReferencesAsync(connection, ct, first with { TextMatched = false }));
            Assert.Equal("40/1/2026-01-10 11:00:00/false/dbo/vOrders", await ReferenceRowAsync(connection, "vorders", ct));
            var afterFalse = await VersionsAsync(connection, ObjectReferencesDaily.Table, "referenced_name", ct);
            Assert.NotEqual(stored["vorders"], afterFalse["vorders"]);
            Assert.Equal(0, await UpsertReferencesAsync(connection, ct, first));
            Assert.Equal(afterFalse, await VersionsAsync(connection, ObjectReferencesDaily.Table, "referenced_name", ct));

            /* A larger count, a newer time and a larger statement count each rewrite the row. */
            Assert.Equal(1, await UpsertReferencesAsync(connection, ct, first with { Executions = 45m, TextMatched = false }));
            Assert.Equal(1, await UpsertReferencesAsync(connection, ct, first with { Last = T0.AddHours(9), TextMatched = false }));
            Assert.Equal(1, await UpsertReferencesAsync(connection, ct, first with { Statements = 2, TextMatched = false }));
            Assert.Equal("45/2/2026-01-10 17:00:00/false/dbo/vOrders", await ReferenceRowAsync(connection, "vorders", ct));

            /* One call with a stored name and a new one writes only the new one. */
            var beforeBoth = await VersionsAsync(connection, ObjectReferencesDaily.Table, "referenced_name", ct);
            var stays = first with { Executions = 45m, Statements = 2, Last = T0.AddHours(9), TextMatched = false };
            Assert.Equal(1, await UpsertReferencesAsync(connection, ct, stays, new Reference("vcustomers", 5m, 1, T0, true)));
            var afterBoth = await VersionsAsync(connection, ObjectReferencesDaily.Table, "referenced_name", ct);
            Assert.Equal(beforeBoth["vorders"], afterBoth["vorders"]);
            Assert.True(afterBoth.ContainsKey("vcustomers"));
            Assert.Equal(2, afterBoth.Count);
        });
    }
}
