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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11516: the plan joins of <c>collect.v_query_stats</c> (the stamp table, <c>collect.plan_content</c> and <c>collect.query_plan_dim</c>) are plain
/// left joins, each on a unique key, so a reader that selects no plan column reads none of the three tables and a reader that selects the plan
/// columns gets what the lateral routed read (<see cref="PayloadDimensions.RoutedPlanContentLateral"/>) returns. The class names no Viewer type, so
/// the build without the Viewer runs it too, on the PostgreSQL major of the box.
/// </summary>
/* #1776 own-store: every test works inside its own ScratchPostgres database. */
public sealed class PlanContentViewJoinsLiveTests
{
    private const int ServerId = 11516;

    internal static readonly DateOnly Superseded = new(2026, 3, 9);
    internal static readonly DateOnly Current = new(2026, 3, 10);
    internal static readonly DateOnly Next = new(2026, 3, 11);
    internal static readonly DateOnly Last = new(2026, 3, 12);
    internal static readonly DateOnly NoPartition = new(2026, 3, 20);
    internal static readonly DateOnly InDefault = new(2026, 3, 25);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string D(DateOnly day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    /* A digest literal from a number, so a test names its rows by it. */
    private static string Dg(int n) => $"decode('{n.ToString("x32", CultureInfo.InvariantCulture)}', 'hex')";

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) ?? string.Empty;
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    /* The query_hash names the case; the collection id is the case's number. */
    private static string QueryStatsInsert(int id, string hash, int? digest) =>
        "INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_digest, delta_execution_count, delta_elapsed_time) "
        + $"VALUES ({id}, timestamp '2026-03-10 12:00:00', {ServerId}, 'Sales', 'app', '{hash}', {(digest is null ? "NULL" : Dg(digest.Value))}, 1, 1000);";

    /* One row per read case: a stamp with no day, a stamp whose day holds a newer copy than an older partition, a stamp whose day has
       no partition (the legacy table holds a copy that must not be read), a row in DEFAULT, a digest with no stamp and one with nothing. */
    internal static async Task SeedRoutedCasesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var day in new[] { Superseded, Current, Next, Last })
        {
            await ExecAsync(connection, PlanContentPartitions.CreateDaySql(day), ct);
        }

        await ExecAsync(
            connection,
            $@"INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES
                   ({Dg(1)}, 'legacy-1', timestamp '2026-03-10 00:00:00'),
                   ({Dg(2)}, 'legacy-2', timestamp '2026-03-10 00:00:00'),
                   ({Dg(3)}, 'legacy-3', timestamp '2026-03-10 00:00:00'),
                   ({Dg(4)}, 'legacy-4', timestamp '2026-03-10 00:00:00');
               DELETE FROM collect.query_plan_dim_seen WHERE digest = {Dg(4)};
               UPDATE collect.query_plan_dim_seen SET content_day = DATE '{D(Current)}' WHERE digest = {Dg(2)};
               UPDATE collect.query_plan_dim_seen SET content_day = DATE '{D(NoPartition)}' WHERE digest = {Dg(3)};
               INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day) VALUES
                   ({Dg(5)}, timestamp '2026-03-10 00:00:00', DATE '{D(Current)}'),
                   ({Dg(6)}, timestamp '2026-03-10 00:00:00', DATE '{D(InDefault)}');
               INSERT INTO collect.plan_content (digest, query_plan_gz, day) VALUES
                   ({Dg(2)}, decode('0a0a', 'hex'), DATE '{D(Superseded)}'),
                   ({Dg(2)}, decode('0b0b', 'hex'), DATE '{D(Current)}'),
                   ({Dg(5)}, decode('0c0c', 'hex'), DATE '{D(Current)}'),
                   ({Dg(6)}, decode('0d0d', 'hex'), DATE '{D(InDefault)}');
               {QueryStatsInsert(1, "1-legacy-null", 1)}
               {QueryStatsInsert(2, "2-routed-superseded", 2)}
               {QueryStatsInsert(3, "3-no-partition", 3)}
               {QueryStatsInsert(4, "4-no-stamp", 4)}
               {QueryStatsInsert(5, "5-routed-plain", 5)}
               {QueryStatsInsert(6, "6-in-default", 6)}
               {QueryStatsInsert(7, "7-unknown", 7)}
               {QueryStatsInsert(8, "8-no-digest", null)}",
            ct);
    }

    private static async Task<List<string>> RowsAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var cells = new string[reader.FieldCount];
            for (var i = 0; i < cells.Length; i++)
            {
                cells[i] = reader.IsDBNull(i) ? "-" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture) ?? "-";
            }

            rows.Add(string.Join('|', cells));
        }

        return rows;
    }

    private static async Task<string> ExplainAsync(NpgsqlConnection connection, string options, string sql, CancellationToken ct) =>
        string.Join('\n', await RowsAsync(connection, $"EXPLAIN ({options}) {sql}", ct));

    /// <summary>The unique index on (digest, day) is what lets the planner prove the view's join to the table returns at most one row: a second row for a digest and day is refused, in a day partition and in DEFAULT alike.</summary>
    [Fact]
    public async Task ThePlanContentTable_RefusesASecondRowForADigestAndDay_AndTakesTheDigestOnAnotherDay()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        try
        {
            await using var connection = await OpenAsync(scratch, ct);
            await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Current), ct);
            await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Next), ct);

            string Insert(DateOnly day) => $"INSERT INTO collect.plan_content (digest, query_plan_gz, day) VALUES ({Dg(1)}, decode('0a', 'hex'), DATE '{D(day)}')";

            await ExecAsync(connection, Insert(Current), ct);
            await ExecAsync(connection, Insert(Next), ct);
            var inPartition = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(connection, Insert(Current), ct));
            Assert.Equal(PostgresErrorCodes.UniqueViolation, inPartition.SqlState);

            await ExecAsync(connection, Insert(NoPartition), ct);
            var inDefault = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(connection, Insert(NoPartition), ct));
            Assert.Equal(PostgresErrorCodes.UniqueViolation, inDefault.SqlState);
            Assert.Equal("3", await TextAsync(connection, $"SELECT count(*) FROM collect.plan_content WHERE digest = {Dg(1)}", ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The view reads the plan columns the way the lateral read does for every kind of stamp: a routed one (a day that holds a newer copy than an
    /// older partition, a row in DEFAULT), a NULL-routed one (with its legacy row, and with none), no stamp, and a dangling one (a day with no
    /// partition, and a day whose partition holds no row for the digest while the legacy table holds a copy that must not be read), and a row
    /// that carries its plan inline.
    /// </summary>
    [Fact]
    public async Task TheViewsPlanColumns_EqualTheLateralRead_ForEveryKindOfStamp()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        try
        {
            await using var connection = await OpenAsync(scratch, ct);
            await SeedRoutedCasesAsync(connection, ct);
            await ExecAsync(
                connection,
                $@"INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES ({Dg(9)}, 'legacy-9', timestamp '2026-03-10 00:00:00');
                   UPDATE collect.query_plan_dim_seen SET content_day = DATE '{D(Current)}' WHERE digest = {Dg(9)};
                   INSERT INTO collect.query_plan_dim_seen (digest, last_seen) VALUES ({Dg(11)}, timestamp '2026-03-10 00:00:00');
                   {QueryStatsInsert(9, "9-dangling-in-partition", 9)}
                   {QueryStatsInsert(10, "10-inline", 5)}
                   UPDATE collect.query_stats SET query_plan_xml = 'inline-10' WHERE collection_id = 10;
                   {QueryStatsInsert(11, "11-null-stamp-no-legacy-row", 11)}",
                ct);

            var viewRows = await RowsAsync(
                connection,
                $"SELECT query_hash, query_plan_xml, encode(query_plan_gz, 'hex') FROM collect.v_query_stats WHERE server_id = {ServerId} ORDER BY query_hash",
                ct);
            var lateralRows = await RowsAsync(
                connection,
                "SELECT f.query_hash, COALESCE(f.query_plan_xml, c.query_plan_xml), encode(c.query_plan_gz, 'hex') FROM collect.query_stats AS f"
                + PayloadDimensions.RoutedPlanContentLateral("qps", "f.query_plan_digest")
                + $" WHERE f.server_id = {ServerId} ORDER BY f.query_hash",
                ct);

            Assert.Equal(11, viewRows.Count);
            Assert.Equal(lateralRows, viewRows);

            /* The comparison is not between two empty reads. */
            Assert.Contains("2-routed-superseded|-|0b0b", viewRows);
            Assert.Contains("1-legacy-null|legacy-1|-", viewRows);
            Assert.Contains("9-dangling-in-partition|-|-", viewRows);
            Assert.Contains("10-inline|inline-10|0c0c", viewRows);
            Assert.Contains("11-null-stamp-no-legacy-row|-|-", viewRows);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A reader of <c>v_query_stats</c> that selects no plan column reads none of the stamp table, <c>plan_content</c> and <c>query_plan_dim</c>: the
    /// planner removes the view's three joins (each joined side is unique on its join columns). A reader that selects the plan columns reads the
    /// routed tables, and returns each plan.
    /// </summary>
    [Fact]
    public async Task AViewReaderThatSelectsNoPlanColumn_ReadsNoPlanTable_AndOneThatSelectsThemReadsThePlans()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        try
        {
            await using var connection = await OpenAsync(scratch, ct);
            await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Current), ct);

            /* 4000 digests: the first 2000 have a legacy row (a NULL-routed stamp), the next 2000 a routed stamp with its content. */
            await ExecAsync(
                connection,
                $@"INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen)
                       SELECT decode(lpad(to_hex(n), 32, '0'), 'hex'), 'legacy-' || n, timestamp '2026-03-10 00:00:00' FROM generate_series(1, 2000) AS n;
                   INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day)
                       SELECT decode(lpad(to_hex(n), 32, '0'), 'hex'), timestamp '2026-03-10 00:00:00', DATE '{D(Current)}' FROM generate_series(2001, 4000) AS n;
                   INSERT INTO collect.plan_content (digest, query_plan_gz, day)
                       SELECT decode(lpad(to_hex(n), 32, '0'), 'hex'), decode('0a', 'hex'), DATE '{D(Current)}' FROM generate_series(2001, 4000) AS n;
                   INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_digest, delta_execution_count, delta_elapsed_time)
                       SELECT n, timestamp '2026-03-10 12:00:00', {ServerId}, 'Sales', 'app', 'q' || lpad(n::text, 6, '0'), decode(lpad(to_hex(n), 32, '0'), 'hex'), 1, 1000 FROM generate_series(1, 4000) AS n;
                   ANALYZE collect.query_stats;
                   ANALYZE collect.query_plan_dim_seen;
                   ANALYZE collect.query_plan_dim;
                   ANALYZE collect.plan_content;",
                ct);

            var noPlanColumn = new[]
            {
                $"SELECT query_hash, delta_execution_count FROM collect.v_query_stats WHERE server_id = {ServerId} AND query_hash = 'q000042'",
                $"SELECT query_hash, sum(delta_elapsed_time) FROM collect.v_query_stats WHERE server_id = {ServerId} GROUP BY query_hash",
            };

            foreach (var statement in noPlanColumn)
            {
                var plan = await ExplainAsync(connection, "COSTS OFF", statement, ct);
                Assert.False(string.IsNullOrWhiteSpace(plan));
                Assert.DoesNotContain("query_plan_dim", plan, StringComparison.Ordinal);
                Assert.DoesNotContain("plan_content", plan, StringComparison.Ordinal);
            }

            var planColumns =
                $"SELECT query_hash, query_plan_xml, encode(query_plan_gz, 'hex') FROM collect.v_query_stats WHERE server_id = {ServerId} "
                + "AND query_hash IN ('q000042', 'q002042', 'q003042') ORDER BY query_hash";
            Assert.Equal(
                new[] { "q000042|legacy-42|-", "q002042|-|0a", "q003042|-|0a" },
                await RowsAsync(connection, planColumns, ct));

            var planColumnPlan = await ExplainAsync(connection, "ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF", planColumns, ct);
            Assert.Contains("plan_content", planColumnPlan, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
