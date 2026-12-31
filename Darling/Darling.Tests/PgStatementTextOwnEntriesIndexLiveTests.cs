/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12091: the sampler-sleep filter (#12088) anti-joins each statement row to <c>collect.pg_statement_text</c>, where only a row with
/// <c>own_entries</c> set can ever match and fewer than one text row in a thousand has it. Once the background step has built the
/// partial index (<see cref="QueryStoreBackgroundIndexes.StatementTextOwnEntries"/>, built CONCURRENTLY because a rung's single transaction
/// would block the hourly text upsert) the planner must read it (the filter already says <c>own_entries IS NOT NULL</c>) instead of probing the primary key once per statement
/// row or scanning the whole text table, in both reads that carry the filter: <c>get_pg_top_queries</c> and a fleet-wide Custom Views
/// statement measure.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The class reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres, then works entirely inside it. */
public sealed class PgStatementTextOwnEntriesIndexLiveTests
{
    private const string IndexName = "ix_pg_statement_text_own_entries";
    private const int Servers = 3;
    private const int ServerBase = -1209100;
    private static readonly DateTime WindowEnd = new(2026, 8, 2, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowStart = WindowEnd.AddHours(-24);

    /// <summary>Three servers with 100 000 text rows each (a few dozen with own_entries) and 20 000 statement rows each over the 24 hour window, analysed.</summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        for (var s = 1; s <= Servers; s++)
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerBase - s, "pg-own-entries-" + s, ct);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen, own_entries)
SELECT $1 - s, q, 'SELECT col_' || q || ' FROM some_table_' || (q % 500) || ' WHERE id = $1 AND padding = ''' || repeat('x', 120) || '''',
       $2, $2, CASE WHEN q % 8000 = 0 THEN '[{""u"":10,""d"":16384}]'::jsonb END
FROM generate_series(1, $3) AS s CROSS JOIN generate_series(1, 100000) AS q",
            ServerBase, DarlingMcpTestData.Naive(WindowStart), Servers);

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
     calls, total_exec_time_ms, max_exec_time_ms, rows_returned,
     shared_blks_hit, shared_blks_read, temp_blks_read, temp_blks_written,
     delta_calls, delta_total_exec_time_ms, delta_rows)
SELECT (s * 1000000 + q)::bigint, $2 + (q % 1440) * interval '1 minute', $1 - s, 'pg-own-entries-' || s, q, 16384, 20, TRUE,
       100, 5000, 91.5, 250,
       10, 5, 0, 0,
       3, 25 + (q % 7), 2
FROM generate_series(1, $3) AS s CROSS JOIN generate_series(1, 20000) AS q",
            ServerBase, DarlingMcpTestData.Naive(WindowStart), Servers);

        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.pg_statement_text");
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.pg_statement_stats");
    }

    private static async Task<string> ExplainAsync(NpgsqlConnection connection, string sql, Action<NpgsqlCommand> bind, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + sql, connection);
        bind(command);
        var plan = new StringBuilder();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            plan.AppendLine(reader.GetString(0));
        }

        return plan.ToString();
    }

    [Fact]
    public async Task TheSamplerSleepFilter_ReadsThePartialIndex_InTopQueriesAndInAFleetWideStatementMeasure()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12091 tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, ct);
        await QueryStoreBackgroundIndexes.EnsureAsync(connection, QueryStoreBackgroundIndexes.StatementTextOwnEntries, NullLogger.Instance, ct);

        var topQueries = await ExplainAsync(connection, DarlingPgStatementReader.PgTopQueriesRankSql, command =>
        {
            command.Parameters.AddWithValue(ServerBase - 1);
            command.Parameters.AddWithValue(WindowStart);
            command.Parameters.AddWithValue(WindowEnd);
            command.Parameters.AddWithValue(false);
            command.Parameters.AddWithValue(25);
        }, ct);
        Assert.True(topQueries.Contains(IndexName, StringComparison.Ordinal), "get_pg_top_queries does not read " + IndexName + ":\n" + topQueries);

        const string json = "{\"source\":\"pg_statement_stats\",\"measure\":\"pg_stmt_exec_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}";
        var (plan, planError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(json)!, Array.Empty<string>());
        Assert.True(planError is null, planError);
        var context = new ComposeRunContext(
            new[] { "pg-own-entries-1", "pg-own-entries-2", "pg-own-entries-3" }, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.None, WindowEnd, RollupCoverage.Unknown);
        var (compiled, error) = ComposeCompiler.Compile(plan!, context);
        Assert.True(error is null, error);
        var fleet = await ExplainAsync(connection, compiled!.Sql, command =>
        {
            foreach (var p in compiled.Parameters)
            {
                command.Parameters.Add(p);
            }
        }, ct);
        Assert.True(fleet.Contains(IndexName, StringComparison.Ordinal), "the fleet-wide statement measure does not read " + IndexName + ":\n" + fleet);
    }
}
