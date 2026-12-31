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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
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

    private static async Task RunAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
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
            await body(connection, ct);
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
    public Task AFetch_ReplacesTheTextAndItsFirstCompileTimeTogether() => RunAsync(async (connection, ct) =>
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
    public Task OnlyFiguresOlderThanTheFirstCompile_AreOfAnotherStatement() => RunAsync(async (connection, ct) =>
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
}
