/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14177: a stored Query Store text carries the first compile time of its statement, and figures that last ran before that time
/// belong to an earlier statement of the same query id.
/// </summary>
/* #1776 own-store: every test takes its own scratch database through ScratchPostgres, so nothing here shares rows with another test. */
public sealed class QueryStoreReusedQueryIdTextLiveTests
{
    private const int ServerId = 14177;
    private const string Db = "db0";
    private const int TimeoutSeconds = 30;

    private static readonly DateTime Landed = new(2026, 1, 14, 6, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Compiled = new(2026, 1, 14, 3, 0, 0, DateTimeKind.Utc);

    private static async Task RunAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #14177 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            await body(connection, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<(string? Text, DateTime? FirstCompiled)> StoredAsync(NpgsqlConnection connection, long queryId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT query_sql_text, first_compiled FROM collect.query_store_text WHERE server_id = $1 AND database_name = $2 AND query_id = $3", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(Db);
        command.Parameters.AddWithValue(queryId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1));
    }

    [Fact]
    public Task AFetch_ReplacesTheTextAndItsFirstCompileTimeTogether() => RunAsync(async (connection, _, ct) =>
    {
        /* Query 2 has no time in the first fetch, so the batch holds a NULL beside a value. */
        await QueryStoreTextWriter.WriteAsync(
            connection, ServerId, Db,
            [new FetchedQueryText(2, "SELECT no_time", "0x02"), new FetchedQueryText(7, "SELECT old_statement", "0x01", Compiled)],
            Landed, TimeoutSeconds, cancellationToken: ct);
        Assert.Equal(("SELECT old_statement", Compiled), await StoredAsync(connection, 7, ct));
        Assert.Equal(("SELECT no_time", null), await StoredAsync(connection, 2, ct));

        await QueryStoreTextWriter.WriteAsync(
            connection, ServerId, Db, [new FetchedQueryText(7, "SELECT new_statement", "0x03", Compiled.AddHours(2))],
            Landed.AddMinutes(5), TimeoutSeconds, cancellationToken: ct);
        Assert.Equal(("SELECT new_statement", Compiled.AddHours(2)), await StoredAsync(connection, 7, ct));

        await QueryStoreTextWriter.WriteAsync(
            connection, ServerId, Db, [new FetchedQueryText(7, "SELECT time_not_known", "0x04")],
            Landed.AddMinutes(10), TimeoutSeconds, cancellationToken: ct);
        Assert.Equal(("SELECT time_not_known", null), await StoredAsync(connection, 7, ct));
    });

    [Fact]
    public Task OnlyFiguresOlderThanTheFirstCompile_AreOfAnotherStatement() => RunAsync(async (connection, _, ct) =>
    {
        const string Text = "SELECT new_statement";
        await using (var insert = new NpgsqlCommand($@"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen, first_compiled)
VALUES ({ServerId}, '{Db}', 1, '{Text}', TIMESTAMP '2026-01-14 06:00:00', TIMESTAMP '2026-01-14 03:00:00'),
       ({ServerId}, '{Db}', 2, '{Text}', TIMESTAMP '2026-01-14 06:00:00', NULL)", connection))
        {
            await insert.ExecuteNonQueryAsync(ct);
        }

        foreach (var (queryId, lastExecution, ofThisStatement) in new (long, DateTime?, bool)[]
        {
            (1, Compiled.AddSeconds(1), true),
            (1, Compiled, true),
            (1, Compiled.AddSeconds(-1), false),
            (1, null, true),
            (2, Compiled.AddSeconds(-1), true),
        })
        {
            await using var command = new NpgsqlCommand($@"
SELECT {QueryStoreTextStore.TextFor("x", "$2")}, {QueryStoreTextStore.OfThisStatement("x", "$2")}
FROM collect.query_store_text AS x
WHERE x.query_id = $1", connection);
            command.Parameters.AddWithValue(queryId);
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Timestamp,
                Value = lastExecution is { } at ? QueryStorePlanMap.Naive(at) : DBNull.Value,
            });
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(ofThisStatement ? Text : QueryStoreTextStore.TextNotKept, reader.GetString(0));
            Assert.Equal(ofThisStatement, reader.GetBoolean(1));
        }
    });

    /// <summary>One raw row of an interval that starts at <paramref name="start"/> and last ran five minutes later.</summary>
    private static async Task AddRowAsync(NpgsqlConnection connection, long queryId, long planId, string hash, DateTime start, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($@"
INSERT INTO collect.query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     is_forced_plan, runtime_stats_interval_id, interval_start_time_utc)
VALUES (1, $1 + interval '6 minutes', {ServerId}, 'srv', '{Db}', $2, $3, 'Regular',
        $1, $1 + interval '5 minutes', $4, 10, 1000, 500, 10, FALSE, $3, $1)", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = QueryStorePlanMap.Naive(start) });
        command.Parameters.AddWithValue(queryId);
        command.Parameters.AddWithValue(planId);
        command.Parameters.AddWithValue(hash);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task AddServerAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES ({ServerId}, 'srv', TRUE)", connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>#14224: the plan decides the data-change warning and the SET options, so it must be of the statement that runs.</summary>
    [Fact]
    public Task TheActualPlanLookup_NeverPairsTheTextWithAnEarlierStatementsPlan() => RunAsync(async (connection, connectionString, ct) =>
    {
        await AddServerAsync(connection, ct);
        /* Query 7 has a row on each side of the first compile, and only the earlier one has a plan. Query 9 has the earlier row only. */
        await AddRowAsync(connection, 7, 71, "0xOLD", Compiled.AddHours(-1), ct);
        await AddRowAsync(connection, 7, 72, "0xNEW", Compiled.AddHours(1), ct);
        await AddRowAsync(connection, 9, 91, "0xOLD", Compiled.AddHours(-1), ct);
        await using (var plan = new NpgsqlCommand(
            "UPDATE collect.query_store_stats SET query_plan_text = '<ShowPlanXML/>' WHERE plan_id IN (71, 91)", connection))
        {
            Assert.Equal(2, await plan.ExecuteNonQueryAsync(ct));
        }

        await QueryStoreTextWriter.WriteAsync(
            connection, ServerId, Db,
            [new FetchedQueryText(7, "SELECT reused", "0xNEW", Compiled), new FetchedQueryText(9, "SELECT reused_too", "0xNEW", Compiled)],
            Landed, TimeoutSeconds, cancellationToken: ct);

        async Task<(string? Text, string? Plan)?> ServiceAsync(long queryId)
        {
            var stored = await DarlingWorker.ReadStoredActualPlanTextAsync(
                connection, ServerId, new ActualPlanRequest(null, queryId, null, null, Db), ct);
            return stored is null ? null : (stored.QueryText, stored.EstimatedPlanXml);
        }

        Assert.Equal(("SELECT reused", null), await ServiceAsync(7));
        Assert.Null(await ServiceAsync(9));

        await using var viewer = new ViewerDataService(connectionString);
        Assert.Equal(new StoredActualPlanQuery("SELECT reused", null), await viewer.ResolveQueryStoreActualPlanQueryAsync(ServerId, Db, 7, ct));
        Assert.Null(await viewer.ResolveQueryStoreActualPlanQueryAsync(ServerId, Db, 9, ct));
    });

    /// <summary>#14238: a RECOMPILE hint in the text that took the query id says nothing about the plans of the earlier statement.</summary>
    [Fact]
    public Task ThePlanForcePrecheck_TestsOnlyTheTextOfThePlansOwnStatement() => RunAsync(async (connection, connectionString, ct) =>
    {
        await AddServerAsync(connection, ct);
        await AddRowAsync(connection, 7, 71, "0xOLD", Compiled.AddHours(-1), ct);
        await AddRowAsync(connection, 7, 72, "0xNEW", Compiled.AddHours(1), ct);
        await AddRowAsync(connection, 8, 81, "0xA", Compiled.AddHours(-1), ct);
        await QueryStoreTextWriter.WriteAsync(
            connection, ServerId, Db,
            [new FetchedQueryText(7, "SELECT 1 OPTION (RECOMPILE)", "0xNEW", Compiled), new FetchedQueryText(8, "SELECT 2 OPTION (RECOMPILE)", "0xA", Compiled.AddDays(-7))],
            Landed, TimeoutSeconds, cancellationToken: ct);
        await using var postgres = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(connectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);

        async Task<(bool Warned, bool Unknown)> RecompileAsync(long queryId, long planId)
        {
            using var answer = JsonDocument.Parse(await DarlingMcpPlanForcePrecheckTools.GetPlanForcePrecheck(
                postgres, Db, queryId, planId, "srv", as_of: "2026-01-14T06:00:00Z", cancellationToken: ct));
            bool Has(string list, string key) => answer.RootElement.GetProperty(list).EnumerateArray().Any(e => e.GetProperty(key).GetString() == "recompile_hint");
            return (Has("warnings", "code"), Has("unknown", "check"));
        }

        Assert.Equal((false, true), await RecompileAsync(7, 71));
        Assert.Equal((true, false), await RecompileAsync(7, 72));
        Assert.Equal((true, false), await RecompileAsync(8, 81));
    });

    [Fact]
    public Task TheTopLists_ShowATextOnlyForItsOwnStatement() => RunAsync(async (connection, connectionString, ct) =>
    {
        await AddServerAsync(connection, ct);
        /* Query 7 is reused between its two rows. Query 8 is one living statement whose hash changed. */
        await AddRowAsync(connection, 7, 71, "0xOLD", Compiled.AddHours(-1), ct);
        await AddRowAsync(connection, 7, 72, "0xNEW", Compiled.AddHours(1), ct);
        await AddRowAsync(connection, 8, 81, "0xA", Compiled.AddHours(-1), ct);
        await AddRowAsync(connection, 8, 82, "0xB", Compiled.AddHours(1), ct);
        await QueryStoreTextWriter.WriteAsync(
            connection, ServerId, Db,
            [new FetchedQueryText(7, "SELECT reused", "0xNEW", Compiled), new FetchedQueryText(8, "SELECT living", "0xB", Compiled.AddDays(-7))],
            Landed, TimeoutSeconds, cancellationToken: ct);

        string[] expected = ["0xA|SELECT living", "0xB|SELECT living", "0xNEW|SELECT reused", "0xOLD|" + QueryStoreTextStore.TextNotKept];
        var start = QueryStorePlanMap.Naive(Compiled.AddHours(-3));
        var end = QueryStorePlanMap.Naive(Compiled.AddHours(3));

        await using var source = NpgsqlDataSource.Create(connectionString);
        var mcp = await DarlingDataReader.GetQueryStoreTopWithReachAsync(source, ServerId, start, end, 20, DatabaseFilter.All, null, null, ct);
        Assert.Equal(expected, mcp.Rows.Select(r => r.QueryHash + "|" + r.QueryText).Order(StringComparer.Ordinal));

        await using var viewer = new ViewerDataService(connectionString);
        var page = await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, start, end, 20, cancellationToken: ct);
        Assert.Equal(expected, page.Rows.Select(r => r.QueryHash + "|" + r.QueryText).Order(StringComparer.Ordinal));
    });

    /// <summary>One statement ran as query 9 before the ids were given out again, and as query 3 after. Query 9 is another statement now, first
    /// compiled between the two runs. Query 4 and 6 are the other way round: the later id is the living one.</summary>
    [Fact]
    public Task ByQuery_TestsATextAgainstTheRunOfItsOwnId() => RunAsync(async (connection, connectionString, ct) =>
    {
        await AddServerAsync(connection, ct);
        await AddRowAsync(connection, 9, 91, "0xMOVED", Compiled.AddHours(-1), ct);
        await AddRowAsync(connection, 3, 31, "0xMOVED", Compiled.AddHours(1), ct);
        await AddRowAsync(connection, 4, 41, "0xLATER", Compiled.AddHours(-1), ct);
        await AddRowAsync(connection, 6, 61, "0xLATER", Compiled.AddHours(1), ct);
        await AddRowAsync(connection, 5, 51, "0xGONE", Compiled.AddHours(-1), ct);
        await AddRowAsync(connection, 2, 21, "0xGONE", Compiled.AddHours(-2), ct);
        await QueryStoreTextWriter.WriteAsync(
            connection, ServerId, Db,
            [
                new FetchedQueryText(9, "SELECT other_9", "0x9", Compiled), new FetchedQueryText(3, "SELECT moved", "0xMOVED", Compiled),
                new FetchedQueryText(4, "SELECT other_4", "0x4", Compiled), new FetchedQueryText(6, "SELECT later", "0xLATER", Compiled),
                new FetchedQueryText(5, "SELECT other_5", "0x5", Compiled), new FetchedQueryText(2, "SELECT other_2", "0x2", Compiled),
            ],
            Landed, TimeoutSeconds, cancellationToken: ct);

        await using var source = NpgsqlDataSource.Create(connectionString);
        var page = await DarlingDataReader.GetQueryStoreTopWithReachAsync(
            source, ServerId, QueryStorePlanMap.Naive(Compiled.AddHours(-3)), QueryStorePlanMap.Naive(Compiled.AddHours(3)), 20, DatabaseFilter.All, null, null, ct,
            byQuery: true);
        Assert.Equal(
            ["0xGONE|2|" + QueryStoreTextStore.TextNotKept, "0xLATER|6|SELECT later", "0xMOVED|3|SELECT moved"],
            page.Rows.Select(r => $"{r.QueryHash}|{r.QueryId}|{r.QueryText}").Order(StringComparer.Ordinal));
    });

    [Fact]
    public Task TheComparison_ShowsTheTextOfAnIdThatWasNotReused() => RunAsync(async (connection, connectionString, ct) =>
    {
        await AddServerAsync(connection, ct);
        /* Queries 1 and 2 share a hash and 1 is reused later. Query 3 is alone in its hash and reused later. */
        foreach (var start in new[] { Compiled.AddHours(-5), Compiled.AddHours(-2) })
        {
            await AddRowAsync(connection, 1, 11, "0xSHARED", start, ct);
            await AddRowAsync(connection, 2, 21, "0xSHARED", start, ct);
            await AddRowAsync(connection, 3, 31, "0xALONE", start, ct);
        }

        await QueryStoreTextWriter.WriteAsync(
            connection, ServerId, Db,
            [
                new FetchedQueryText(1, "SELECT z_reused", "0xZ", Compiled),
                new FetchedQueryText(2, "SELECT a_living", "0xSHARED", Compiled.AddDays(-7)),
                new FetchedQueryText(3, "SELECT z_reused_too", "0xY", Compiled),
            ],
            Landed, TimeoutSeconds, cancellationToken: ct);

        await using var viewer = new ViewerDataService(connectionString);
        var rows = await viewer.GetQueryStoreComparisonAsync(
            ServerId,
            QueryStorePlanMap.Naive(Compiled.AddHours(-3)), QueryStorePlanMap.Naive(Compiled),
            QueryStorePlanMap.Naive(Compiled.AddHours(-6)), QueryStorePlanMap.Naive(Compiled.AddHours(-3)),
            cancellationToken: ct);
        Assert.Equal(
            ["0xALONE|" + QueryStoreTextStore.TextNotKept, "0xSHARED|SELECT a_living"],
            rows.Select(r => r.QueryHash + "|" + r.QueryText).Order(StringComparer.Ordinal));
    });
}
