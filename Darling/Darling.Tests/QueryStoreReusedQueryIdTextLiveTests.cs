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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14177: after Query Store is cleared, a query id names another statement with another hash, and <c>query_store_text</c> holds only the
/// newest text of the id. Each read shows a statement its own text or <see cref="QueryStoreTextStore.TextNotKept"/>, never the other's.
/// </summary>
/* #1776 own-store: every test takes its own scratch database through ScratchPostgres, so nothing here shares rows with another test. */
public sealed class QueryStoreReusedQueryIdTextLiveTests
{
    private const int ServerId = 14177;
    private const string NewText = "SELECT new_statement";
    private const string Waitfor = "WAITFOR DELAY '00:00:05'";

    private static readonly DateTime Start = new(2026, 1, 14, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = Start.AddHours(6);
    private static readonly DateTime BaselineStart = Start.AddDays(-1);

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
            await using (var server = new NpgsqlCommand($"INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES ({ServerId}, 'srv', TRUE)", connection))
            {
                await server.ExecuteNonQueryAsync(ct);
            }

            await body(connection, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>One interval of statement <paramref name="hash"/> under <paramref name="queryId"/>, one hour into the window of <paramref name="windowStart"/>.</summary>
    private static async Task RanAsync(
        NpgsqlConnection connection, long queryId, string hash, CancellationToken ct, DateTime? windowStart = null, string? inline = null)
    {
        await using var command = new NpgsqlCommand($@"
INSERT INTO collect.query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
     is_forced_plan, runtime_stats_interval_id, interval_start_time_utc, query_text)
SELECT 1, $1 + interval '5 minutes', {ServerId}, 'srv', 'db0', $2, abs(hashtext($3)), 'Regular',
       $1, $1 + interval '5 minutes', $3, 10, 100000, 5, FALSE, abs(hashtext($3)), $1, $4", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = (windowStart ?? Start).AddHours(1) });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = hash });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)inline ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task StoredAsync(NpgsqlConnection connection, long queryId, string? hash, string text, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($@"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_hash, query_sql_text, last_seen)
VALUES ({ServerId}, 'db0', $1, $2, $3, TIMESTAMP '2026-01-14 03:00:00')", connection);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)hash ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = text });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<Dictionary<string, string>> McpAsync(string connectionString, bool byQuery, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(connectionString);
        var read = await DarlingDataReader.GetQueryStoreTopWithReachAsync(source, ServerId, Start, End, 20, DatabaseFilter.All, null, null, ct, byQuery: byQuery);
        return read.Rows.ToDictionary(r => r.QueryHash, r => r.QueryText);
    }

    private static async Task<Dictionary<string, string>> ViewerAsync(string connectionString, CancellationToken ct)
    {
        await using var viewer = new ViewerDataService(connectionString);
        var read = await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, Start, End, 20, cancellationToken: ct);
        return read.Rows.ToDictionary(r => r.QueryHash, r => r.QueryText);
    }

    private static async Task<Dictionary<string, string>> ComparisonAsync(string connectionString, CancellationToken ct)
    {
        await using var viewer = new ViewerDataService(connectionString);
        var rows = await viewer.GetQueryStoreComparisonAsync(ServerId, Start, End, BaselineStart, BaselineStart.AddHours(6), null, ct);
        return rows.ToDictionary(r => r.QueryHash, r => r.QueryText);
    }

    [Fact]
    public Task TheTopReads_GiveEachStatementOfAReusedIdItsOwnText() => RunAsync(async (connection, connectionString, ct) =>
    {
        await RanAsync(connection, 7, "hOld", ct);
        await RanAsync(connection, 7, "hNew", ct);
        await StoredAsync(connection, 7, "hNew", NewText, ct);

        /* The new statement of id 8 is a WAITFOR, which the page leaves out. The old one is not. */
        await RanAsync(connection, 8, "hBeforeWaitfor", ct);
        await RanAsync(connection, 8, "hWaitfor", ct);
        await StoredAsync(connection, 8, "hWaitfor", Waitfor, ct);

        /* Two statements of id 9 with inline text only. */
        await RanAsync(connection, 9, "hInlineOld", ct, inline: "SELECT inline_old");
        await RanAsync(connection, 9, "hInlineNew", ct, inline: "SELECT inline_new");

        var expected = new Dictionary<string, string>
        {
            ["hOld"] = QueryStoreTextStore.TextNotKept,
            ["hNew"] = NewText,
            ["hBeforeWaitfor"] = QueryStoreTextStore.TextNotKept,
            ["hInlineOld"] = "SELECT inline_old",
            ["hInlineNew"] = "SELECT inline_new",
        };
        Assert.Equivalent(expected, await McpAsync(connectionString, byQuery: false, ct), strict: true);
        Assert.Equivalent(expected, await ViewerAsync(connectionString, ct), strict: true);
    });

    [Fact]
    public Task TheReadByQuery_TakesTheTextOfTheIdThatStillBelongsToTheStatement() => RunAsync(async (connection, connectionString, ct) =>
    {
        /* hOld ran under ids 5 and 7, and id 7 is hNew's now. */
        await RanAsync(connection, 5, "hOld", ct);
        await RanAsync(connection, 7, "hOld", ct);
        await RanAsync(connection, 7, "hNew", ct);
        await StoredAsync(connection, 5, "hOld", "SELECT old_statement", ct);
        await StoredAsync(connection, 7, "hNew", NewText, ct);

        var texts = await McpAsync(connectionString, byQuery: true, ct);
        Assert.Equal("SELECT old_statement", texts["hOld"]);
        Assert.Equal(NewText, texts["hNew"]);
    });

    [Fact]
    public Task TheComparison_GivesEachStatementOfAReusedIdItsOwnText() => RunAsync(async (connection, connectionString, ct) =>
    {
        await RanAsync(connection, 7, "hOld", ct, BaselineStart);
        await RanAsync(connection, 7, "hNew", ct);
        await StoredAsync(connection, 7, "hNew", NewText, ct);

        /* hKept ran in both windows and only its baseline rows carry inline text. Its id is another statement's now. */
        await RanAsync(connection, 8, "hKept", ct, BaselineStart, "SELECT kept_inline");
        await RanAsync(connection, 8, "hKept", ct);
        await StoredAsync(connection, 8, "hOther", "SELECT other_statement", ct);

        var texts = await ComparisonAsync(connectionString, ct);
        Assert.Equal(QueryStoreTextStore.TextNotKept, texts["hOld"]);
        Assert.Equal(NewText, texts["hNew"]);
        Assert.Equal("SELECT kept_inline", texts["hKept"]);
    });

    [Fact]
    public Task AStoredTextWithNoHash_IsShownForEveryStatementOfItsId() => RunAsync(async (connection, connectionString, ct) =>
    {
        await RanAsync(connection, 7, "hOld", ct);
        await RanAsync(connection, 7, "hNew", ct);
        await StoredAsync(connection, 7, null, NewText, ct);

        foreach (var texts in new[]
        {
            await McpAsync(connectionString, byQuery: false, ct),
            await McpAsync(connectionString, byQuery: true, ct),
            await ViewerAsync(connectionString, ct),
            await ComparisonAsync(connectionString, ct),
        })
        {
            Assert.Equal(NewText, texts["hOld"]);
            Assert.Equal(NewText, texts["hNew"]);
        }
    });

    [Fact]
    public Task TheWindowProbe_CountsAStatementWhoseIdIsNowAWaitfor() => RunAsync(async (connection, connectionString, ct) =>
    {
        await using var source = NpgsqlDataSource.Create(connectionString);
        await RanAsync(connection, 8, "hWaitfor", ct);
        await StoredAsync(connection, 8, "hWaitfor", Waitfor, ct);
        Assert.False(await DarlingDataReader.QueryStoreWindowHasRowsAsync(source, ServerId, Start, End, DatabaseFilter.All, ct));

        await RanAsync(connection, 8, "hBeforeWaitfor", ct);
        Assert.True(await DarlingDataReader.QueryStoreWindowHasRowsAsync(source, ServerId, Start, End, DatabaseFilter.All, ct));
    });
}
