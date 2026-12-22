/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12088: the wait sampler's own sleep is idle time that <c>pg_stat_statements</c> books as execution time, so the statement-stats
/// reads that rank or total statements leave it out of the page AND out of the totals: <c>get_pg_top_queries</c> (and the Viewer
/// grid, which reads the same statement) and the Custom Views statement measures. Every other service statement stays in
/// <c>get_pg_top_queries</c>, flagged, as #7567 documents, and an application row is untouched.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The class reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres, then works entirely inside it. */
public sealed class PgSamplerSleepStatementReadsLiveTests
{
    private const int ServerId = -1208801;
    private const string ServerName = "pg-sampler-sleep-reads";
    private const long SleepQueryId = -12088000000000001L;
    private const long AppQueryId = -12088000000000002L;
    private const long OtherServiceQueryId = -12088000000000003L;
    private const long LookalikeQueryId = -12088000000000004L;
    private const long ServiceUserId = 10;
    private const long AppUserId = 20;
    private const long DatabaseId = 16384;

    private static readonly DateTime WindowStart = new(2026, 8, 1, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowEnd = WindowStart.AddHours(2);

    /// <summary>
    /// A store holding the sampler's sleep (30 000 ms a sample, stored text carrying the marker on its own line, the way the service
    /// sends it), an application statement, another service statement and an application statement whose text only LOOKS like the
    /// sleep (unmarked, not an own entry). <paramref name="sleepText"/> replaces the sleep's stored text, the unmarked one an entry created
    /// before the own-statement marker (#7681) keeps.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct, string? sleepText = null)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        var ownEntries = string.Create(CultureInfo.InvariantCulture, $"[{{\"u\":{ServiceUserId},\"d\":{DatabaseId}}}]");
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_text (server_id, queryid, query_text, first_seen, last_seen, own_entries)
VALUES ($1, $2, $3, $7, $7, $8::jsonb),
       ($1, $4, $10, $7, $7, NULL),
       ($1, $5, $6, $7, $7, $8::jsonb),
       ($1, $9, $11, $7, $7, NULL)",
            ServerId, SleepQueryId, sleepText ?? PgOwnStatement.Mark("SELECT pg_sleep($1)"), AppQueryId, OtherServiceQueryId,
            PgOwnStatement.Mark("SELECT pg_stat_clear_snapshot()"), DarlingMcpTestData.Naive(WindowStart), ownEntries, LookalikeQueryId,
            "SELECT id FROM orders WHERE customer_id = $1", "SELECT pg_sleep($1)");

        foreach (var minutes in new[] { 10, 20, 30 })
        {
            var at = WindowStart.AddMinutes(minutes);
            await InsertStatsAsync(connection, ct, at, SleepQueryId, ServiceUserId, deltaCalls: 30, deltaTimeMs: 30_000, deltaRows: 7);
            await InsertStatsAsync(connection, ct, at, AppQueryId, AppUserId, deltaCalls: 10, deltaTimeMs: 200, deltaRows: 2);
            await InsertStatsAsync(connection, ct, at, OtherServiceQueryId, ServiceUserId, deltaCalls: 4, deltaTimeMs: 400, deltaRows: 1);
            await InsertStatsAsync(connection, ct, at, LookalikeQueryId, AppUserId, deltaCalls: 1, deltaTimeMs: 50, deltaRows: 1);
        }
    }

    private static Task InsertStatsAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, long queryId, long userId, long deltaCalls, long deltaTimeMs, long deltaRows) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
     calls, total_exec_time_ms, max_exec_time_ms, rows_returned,
     shared_blks_hit, shared_blks_read, temp_blks_read, temp_blks_written,
     delta_calls, delta_total_exec_time_ms, delta_rows)
VALUES ($1, $2, $3, $4, $5, $9, $8, TRUE,
        100, 5000, 91.5, 250,
        10, 5, 0, 0,
        $6, $7, $10)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName,
            queryId, deltaCalls, deltaTimeMs, userId, DatabaseId, deltaRows);

    [Fact]
    public async Task TopQueries_LeaveTheSamplerSleepOutOfThePageAndTheTotal_AndKeepEveryOtherServiceStatement()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12088 tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, WindowStart, WindowEnd, 10, ct);

        /* The sleep is not a row, and its 90 000 ms is not in the denominator behind pct_of_total_time: 3 x (400 + 200 + 50). */
        Assert.DoesNotContain(page.Rows, r => r.QueryId == SleepQueryId);
        Assert.Equal(1950, page.WindowTotalExecTimeMs);
        Assert.Equal(new[] { OtherServiceQueryId, AppQueryId, LookalikeQueryId }, page.Rows.Select(r => r.QueryId).ToArray());

        /* The other service statement is still there and still flagged (#7567); the application rows are not. */
        Assert.True(page.Rows.Single(r => r.QueryId == OtherServiceQueryId).IsServiceStatement);
        Assert.False(page.Rows.Single(r => r.QueryId == AppQueryId).IsServiceStatement);
        Assert.False(page.Rows.Single(r => r.QueryId == LookalikeQueryId).IsServiceStatement);

        /* The Viewer grid reads the same statement, so it leaves the sleep out too. */
        var grid = await DarlingPgStatementReader.GetPgTopQueriesAsync(dataSource, ServerId, WindowStart, WindowEnd, ct);
        Assert.DoesNotContain(grid, r => r.QueryId == SleepQueryId);
        Assert.Equal(3, grid.Count);
    }

    /// <summary>
    /// An entry created before the own-statement marker (#7567, #7681) keeps its unmarked text, <c>SELECT pg_sleep($1)</c>, and the hourly fetch
    /// still lists it in <c>own_entries</c> by shape. It is the sampler's sleep all the same and is left out like the marked one.
    /// </summary>
    [Fact]
    public async Task TopQueries_LeaveOutASamplerSleepEntryThatPredatesTheMarker()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12088 tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, ct, sleepText: PgWaitSamplingCollector.SamplerSleepUnmarkedStoredText);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, WindowStart, WindowEnd, 10, ct);

        Assert.DoesNotContain(page.Rows, r => r.QueryId == SleepQueryId);
        Assert.Equal(1950, page.WindowTotalExecTimeMs);
        /* The application's look-alike (same unmarked text, not an own entry) is still a row. */
        Assert.Contains(page.Rows, r => r.QueryId == LookalikeQueryId);
    }

    /// <summary>
    /// An application's own <c>pg_sleep($1)</c> can share the sleep's queryid and database (the queryid is the shape's hash) under another user.
    /// The sleep's entry is left out, the application's is not, so that row's figures are the application's alone: the filters in the group, in
    /// the window's samples and in the seed rows decide it, and the look-alike with a queryid of its own never reaches them.
    /// </summary>
    [Fact]
    public async Task TopQueries_KeepAnApplicationSleepThatSharesTheSamplersQueryId_WithoutTheSamplersTime()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12088 tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, ct);
        foreach (var minutes in new[] { 10, 20, 30 })
        {
            await InsertStatsAsync(connection, ct, WindowStart.AddMinutes(minutes), SleepQueryId, AppUserId, deltaCalls: 5, deltaTimeMs: 25, deltaRows: 1);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, WindowStart, WindowEnd, 10, ct);

        /* One row for the key: the application's 3 x 25 ms and 3 x 5 calls, not the sleep's 3 x 30 000 ms and 3 x 30 calls. */
        var row = Assert.Single(page.Rows, r => r.QueryId == SleepQueryId);
        Assert.Equal(75, row.TotalExecTimeMs);
        Assert.Equal(15, row.Calls);
        Assert.False(row.IsServiceStatement);
        Assert.Equal(1950 + 75, page.WindowTotalExecTimeMs);
    }

    private static readonly Guid SleepFingerprint = new("12392000-0000-0000-0000-000000000001");
    private static readonly Guid AppFingerprint = new("12392000-0000-0000-0000-000000000002");
    private static readonly Guid OtherServiceFingerprint = new("12392000-0000-0000-0000-000000000003");
    private static readonly Guid LookalikeFingerprint = new("12392000-0000-0000-0000-000000000004");

    private static Task StampFingerprintAsync(NpgsqlConnection connection, CancellationToken ct, long queryId, Guid fingerprint) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE pg_statement_text SET statement_fingerprint = $1 WHERE server_id = $2 AND queryid = $3",
            fingerprint, ServerId, queryId);

    /// <summary>
    /// #12392: the fingerprint grouping leaves the sampler's sleep out of its list, its window total and its no-fingerprint total, as the default
    /// grouping does (#12088). Another service statement stays, flagged. The look-alike carries no fingerprint, so only the no-fingerprint total holds it.
    /// </summary>
    [Fact]
    public async Task FingerprintGrouping_LeavesTheSamplerSleepOutOfTheListAndTheTotals_AndKeepsOtherServiceStatements()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12392 tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, ct);
        await StampFingerprintAsync(connection, ct, SleepQueryId, SleepFingerprint);
        await StampFingerprintAsync(connection, ct, AppQueryId, AppFingerprint);
        await StampFingerprintAsync(connection, ct, OtherServiceQueryId, OtherServiceFingerprint);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var page = await DarlingPgStatementReader.GetPgTopFingerprintsPageAsync(dataSource, ServerId, WindowStart, WindowEnd, 10, ct);

        /* No sleep row, and its 90 000 ms is in neither total: 3 x (400 + 200 + 50), of which the unfingerprinted look-alike is 3 x 50. */
        Assert.DoesNotContain(page.Rows, r => r.StatementFingerprint == SleepFingerprint.ToString());
        Assert.Equal(
            new[] { OtherServiceFingerprint.ToString(), AppFingerprint.ToString() },
            page.Rows.Select(r => r.StatementFingerprint).ToArray());
        Assert.Equal(1950, page.WindowTotalExecTimeMs);
        Assert.Equal(150, page.NoFingerprintExecTimeMs);

        /* The other service statement is still there and flagged; the application statement is not. */
        Assert.True(page.Rows.Single(r => r.StatementFingerprint == OtherServiceFingerprint.ToString()).IsServiceStatement);
        Assert.False(page.Rows.Single(r => r.StatementFingerprint == AppFingerprint.ToString()).IsServiceStatement);
    }

    /// <summary>
    /// #12392: on a one-database server both groupings share one denominator and give each statement the same figure, so a share does not
    /// change when the grouping does. The default grouping is unchanged: it is the reference here.
    /// </summary>
    [Fact]
    public async Task FingerprintGrouping_AgreesWithTheDefaultGrouping_OnTheWindowTotalAndEachStatement()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12392 tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, ct);
        var fingerprints = new Dictionary<long, Guid>
        {
            [SleepQueryId] = SleepFingerprint,
            [AppQueryId] = AppFingerprint,
            [OtherServiceQueryId] = OtherServiceFingerprint,
            [LookalikeQueryId] = LookalikeFingerprint,
        };
        foreach (var (queryId, fingerprint) in fingerprints)
        {
            await StampFingerprintAsync(connection, ct, queryId, fingerprint);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var byFingerprint = await DarlingPgStatementReader.GetPgTopFingerprintsPageAsync(dataSource, ServerId, WindowStart, WindowEnd, 10, ct);
        var byQuery = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, WindowStart, WindowEnd, 10, ct);

        Assert.Equal(1950, byQuery.WindowTotalExecTimeMs);
        Assert.Equal(byQuery.WindowTotalExecTimeMs, byFingerprint.WindowTotalExecTimeMs);
        Assert.Equal(0, byFingerprint.NoFingerprintExecTimeMs);
        Assert.Equal(byQuery.Rows.Count, byFingerprint.Rows.Count);
        foreach (var row in byFingerprint.Rows)
        {
            var queryId = fingerprints.Single(f => f.Value.ToString() == row.StatementFingerprint).Key;
            var reference = byQuery.Rows.Single(r => r.QueryId == queryId);
            Assert.Equal(reference.TotalExecTimeMs, row.TotalExecTimeMs);
            Assert.Equal(reference.IsServiceStatement, row.IsServiceStatement);
        }
    }

    [Theory]
    [InlineData("pg_stmt_exec_time_ms", 1950.0)]
    [InlineData("pg_stmt_calls", 45.0)]
    [InlineData("pg_stmt_rows", 12.0)]
    public async Task CustomViewsStatementMeasures_LeaveTheSamplerSleepOut(string measure, double expected)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12088 tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, ct);

        var json = "{\"source\":\"pg_statement_stats\",\"measure\":\"" + measure + "\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}";
        var (plan, planError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(json)!, Array.Empty<string>());
        Assert.True(planError is null, planError);
        var context = new ComposeRunContext(
            new[] { ServerName }, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.None, WindowEnd, RollupCoverage.Unknown);
        var (compiled, error) = ComposeCompiler.Compile(plan!, context);
        Assert.True(error is null, error);

        double total = 0;
        await using var command = new NpgsqlCommand(compiled!.Sql, connection);
        foreach (var p in compiled.Parameters)
        {
            command.Parameters.Add(p);
        }

        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            total += Convert.ToDouble(reader.GetValue(reader.GetOrdinal("value")), CultureInfo.InvariantCulture);
        }

        Assert.Equal(expected, total, 4);
    }
}
