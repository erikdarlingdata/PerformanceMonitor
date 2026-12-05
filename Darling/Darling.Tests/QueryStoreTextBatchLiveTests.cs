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
using System.Text.RegularExpressions;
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
/// #10417: the Query Store top read resolves the text of every candidate key in two batch CTEs (<c>txt</c>, <c>fb</c>) where it ran one
/// lookup for each row the page reached. The Darling MCP read and the Viewer's twin are each run over one seeded store beside the
/// statement as it was before (the product's own text with the batch put back to the per-row lateral), and the rows must be equal. The
/// seed holds a key whose text is only inline (three rows tied on time and ordered by collection id, plus a newer row with no text), a key
/// in <c>query_store_text</c> that also has inline text, a key with neither, a stored row with a NULL text that falls back to inline, text
/// older than the window, the same query id in another database, the same key on another server, and a WAITFOR statement. The old lateral
/// is the 3.14.0 text. Delete this after the next release (#10206).
/// </summary>
/* #1776 own-store: every test takes its own scratch database through ScratchPostgres, so nothing here shares rows with another test. */
public sealed class QueryStoreTextBatchLiveTests
{
    private const int ServerId = 10417;
    private const int OtherServerId = 10418;
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static long s_collectionId = 7_000_000;

    /// <summary>The per-row lookup of <see cref="DarlingDataReader"/>'s tail as 3.14.0 has it, with its own $2 through $3 bound.</summary>
    private const string OldMcpLateral = @"LEFT JOIN LATERAL (
SELECT COALESCE(
    (SELECT x.query_sql_text FROM query_store_text AS x WHERE x.server_id = $1 AND x.database_name = r.database_name AND x.query_id = r.query_id),
    (SELECT s.query_text FROM query_store_stats AS s
     WHERE s.server_id = $1 AND s.query_id = r.query_id AND s.database_name = r.database_name
     AND s.collection_time > $2 AND s.collection_time <= $3 AND s.query_text IS NOT NULL
     ORDER BY s.collection_time DESC, s.collection_id DESC LIMIT 1)) AS query_text
OFFSET 0
) AS t ON TRUE";

    /// <summary>The Viewer's per-row lookup as 3.14.0 has it: the ceiling is the read's collection ceiling and a NULL $3 is an open end.</summary>
    private static readonly string OldViewerLateral = OldMcpLateral.Replace(
        "s.collection_time <= $3", "($3::timestamp IS NULL OR s.collection_time <= $3 + " + QueryStoreIntervalWide.CollectionCeilingSql + ")", StringComparison.Ordinal);

    /// <summary>
    /// The shipped statement with the batch CTEs removed and the join over them put back to <paramref name="lateral"/>. The batch spans from
    /// <c>txt AS MATERIALIZED (</c> to <c>page AS (</c>, and the join from <c>LEFT JOIN (SELECT txt.</c> to the key match of <c>t</c>.
    /// </summary>
    private static string OldSql(string shipped, string lateral)
    {
        var txtAt = shipped.IndexOf("txt AS MATERIALIZED (", StringComparison.Ordinal);
        Assert.True(txtAt > 0, "the shipped statement carries the txt CTE");
        var pageAt = shipped.IndexOf("page AS (", txtAt, StringComparison.Ordinal);
        Assert.True(pageAt > txtAt, "the shipped statement carries page after txt");
        var withoutCtes = shipped.Remove(txtAt, pageAt - txtAt);
        var join = Regex.Match(withoutCtes, @"LEFT JOIN \(\s*SELECT txt\.database_name.*?AND\s+t\.query_id = r\.query_id", RegexOptions.Singleline | RegexOptions.CultureInvariant);
        Assert.True(join.Success, "the shipped statement carries the join over txt and fb");
        var old = withoutCtes.Remove(join.Index, join.Length).Insert(join.Index, lateral);
        Assert.NotEqual(shipped, old);
        return old;
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static async Task InsertStatsAsync(
        NpgsqlConnection connection, int server, string database, long queryId, long planId, DateTime collectionTime, long collectionId, string? text, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO collect.query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, query_hash, plan_id, runtime_stats_interval_id,
     first_execution_time, last_execution_time, execution_count, avg_duration_us, avg_cpu_time_us, is_forced_plan, execution_type_desc, query_text)
VALUES ($1, $2, $3, 'a10417', $4, $5, $6, $7, $7, $2, $2, 10, 1000, 1000, FALSE, 'Regular', $8)", connection);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = collectionId });
        command.Parameters.Add(QueryStoreTopSplitLiveTests.Timestamp(collectionTime));
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = server });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = database });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = "0x" + queryId.ToString(CultureInfo.InvariantCulture) });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = planId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)text ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertStoredTextAsync(NpgsqlConnection connection, string database, long queryId, string? text, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(
            connection, ct,
            "INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ($1, $2, $3, $4, now() AT TIME ZONE 'utc')",
            ServerId, database, queryId, text);

    /// <summary>The seed. The window is the three hours before <paramref name="end"/>; every fact row sits inside it.</summary>
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "a10417-text", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, "a10417-text-other", ct);
        var start = end.AddHours(-3);
        var t = start.AddHours(1);

        /* Query 1: inline text only. Three rows share one collection time and carry text (the higher collection id is the newest), an
           older-by-time row has the highest id of all, and a newer row has no text, so the newest row with text is the answer. */
        await InsertStatsAsync(connection, ServerId, "db", 1, 1, t, 2000, "q1-newest-id", ct);
        await InsertStatsAsync(connection, ServerId, "db", 1, 2, t, 1000, "q1-lower-id", ct);
        await InsertStatsAsync(connection, ServerId, "db", 1, 3, t.AddMinutes(-30), 9000, "q1-older-time", ct);
        await InsertStatsAsync(connection, ServerId, "db", 1, 4, t.AddMinutes(1), 500, null, ct);

        /* Query 2: a query_store_text row and a different inline text. The stored row wins. */
        await InsertStatsAsync(connection, ServerId, "db", 2, 1, t, 2100, "q2-inline-ignored", ct);
        await InsertStoredTextAsync(connection, "db", 2, "q2-stored", ct);

        /* Query 3: no text anywhere. */
        await InsertStatsAsync(connection, ServerId, "db", 3, 1, t, 2200, null, ct);

        /* Query 4: a stored row with no text falls back to the inline text. */
        await InsertStatsAsync(connection, ServerId, "db", 4, 1, t, 2300, "q4-inline", ct);
        await InsertStoredTextAsync(connection, "db", 4, null, ct);

        /* Query 5: its only text is older than the window, so it shows none. */
        await InsertStatsAsync(connection, ServerId, "db", 5, 1, t, 2400, null, ct);
        await InsertStatsAsync(connection, ServerId, "db", 5, 2, start.AddHours(-2), 2401, "q5-outside-window", ct);

        /* Query 6: a WAITFOR statement is left out of the page whichever source the text comes from. */
        await InsertStatsAsync(connection, ServerId, "db", 6, 1, t, 2500, "WAITFOR DELAY '00:00:01'", ct);

        /* Query 7: the id of query 2 in another database has no text of its own, and the stored row of (db, 2) is not its. */
        await InsertStatsAsync(connection, ServerId, "other", 2, 1, t, 2600, null, ct);

        /* Query 8: the same key on another server has text. This server's row has none, so the answer is none. */
        await InsertStatsAsync(connection, ServerId, "db", 8, 1, t, 2700, null, ct);
        await InsertStatsAsync(connection, OtherServerId, "db", 8, 1, t, 2701, "q8-other-server", ct);

        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_store_stats");
    }

    private static object?[] McpParameters(DateTime windowStart, DateTime windowEnd) =>
        [ServerId, DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified), DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified), 500, null, null, null, TopFill.FirstCandidates(500)];

    private static object?[] ViewerParameters(DateTime windowStart, DateTime windowEnd) =>
        [ServerId, DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified), DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified), 500, null, TopFill.FinalCandidates(500)];

    /// <summary>The page's rows of one statement as (database, query id) to the texts its rows carry (the count row, with no page ordinal, is skipped).</summary>
    private static async Task<Dictionary<(string Database, long QueryId), HashSet<string?>>> TextsAsync(
        NpgsqlConnection connection, string sql, IReadOnlyList<object?> parameters, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        for (var i = 0; i < parameters.Count; i++)
        {
            command.Parameters.Add(parameters[i] switch
            {
                null when i == 4 => new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value },
                null => new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value },
                DateTime d => QueryStoreTopSplitLiveTests.Timestamp(d),
                int n => new NpgsqlParameter<int> { TypedValue = n },
                var other => new NpgsqlParameter { Value = other },
            });
        }

        var result = new Dictionary<(string, long), HashSet<string?>>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        var database = reader.GetOrdinal("database_name");
        var queryId = reader.GetOrdinal("query_id");
        var text = reader.GetOrdinal("query_text");
        var ord = reader.GetOrdinal("page_ord");
        while (await reader.ReadAsync(ct))
        {
            if (reader.IsDBNull(ord))
            {
                continue;
            }

            var key = (reader.GetString(database), reader.GetInt64(queryId));
            if (!result.TryGetValue(key, out var texts))
            {
                result[key] = texts = new HashSet<string?>();
            }

            texts.Add(reader.IsDBNull(text) ? null : reader.GetString(text));
        }

        return result;
    }

    private static void AssertTexts(Dictionary<(string Database, long QueryId), HashSet<string?>> rows)
    {
        static string? Only(Dictionary<(string Database, long QueryId), HashSet<string?>> r, string db, long id)
        {
            Assert.True(r.TryGetValue((db, id), out var texts), $"({db}, {id}) is on the page");
            return Assert.Single(texts!);
        }

        Assert.Equal("q1-newest-id", Only(rows, "db", 1));
        Assert.Equal("q2-stored", Only(rows, "db", 2));
        Assert.Null(Only(rows, "db", 3));
        Assert.Equal("q4-inline", Only(rows, "db", 4));
        Assert.Null(Only(rows, "db", 5));
        Assert.False(rows.ContainsKey(("db", 6)), "the WAITFOR statement is not on the page");
        Assert.Null(Only(rows, "other", 2));
        Assert.Null(Only(rows, "db", 8));
    }

    private static async Task RunAsync(Func<NpgsqlConnection, DateTime, CancellationToken, Task> body)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10417 text batch live test.");
        var ct = TestContext.Current.CancellationToken;
        var end = LiveClock.AnchoredEnd();
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = await QueryStoreTopSplitLiveTests.OpenAsync(scratch, ct);
            await SeedAsync(connection, end, ct);
            await body(connection, end, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public Task TheMcpTopRead_ResolvesEachKeysText_AsTheNewestInlineRowOrTheStoredTextOrNone() => RunAsync(async (connection, end, ct) =>
    {
        var rows = await TextsAsync(connection, DarlingDataReader.QueryStoreTopSql, McpParameters(end.AddHours(-3), end), ct);
        AssertTexts(rows);
    });

    [Fact]
    public Task TheMcpTopRead_ReturnsTheRowsOfThePerRowLookup() => RunAsync(async (connection, end, ct) =>
    {
        var parameters = McpParameters(end.AddHours(-3), end);
        var oldSql = OldSql(DarlingDataReader.QueryStoreTopSql, OldMcpLateral);
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, DarlingDataReader.QueryStoreTopSql, parameters, cancellationToken: ct);
        var empty = await StoreQueryDifferential.AssertSameRowsAsync(
            connection, oldSql, DarlingDataReader.QueryStoreTopSql, McpParameters(end.AddDays(-30), end.AddDays(-29)), cancellationToken: ct);

        /* Non-vacuous: the seed ranks nine keys, one of them a WAITFOR the page leaves out, and a window with no rows returns only the count row. */
        Assert.True(rows >= 8, $"rows: {rows}");
        Assert.Equal(1, empty);
    });

    [Fact]
    public Task TheTableSplitRead_ReturnsTheRowsOfThePerRowLookup_ForTheSameSeededKeys() => RunAsync(async (connection, end, ct) =>
    {
        /* The same tail follows every head, so the interval-table split read is held against its own old text too. It reads the interval
           table, which holds nothing here: both statements return only the count row. What this holds is that the tail compiles and runs
           after that head. */
        var parameters = McpParameters(end.AddHours(-3), end);
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(
            connection, OldSql(DarlingDataReader.QueryStoreTopTableSplitSql, OldMcpLateral), DarlingDataReader.QueryStoreTopTableSplitSql, parameters, cancellationToken: ct);
        Assert.Equal(1, rows);
    });

    [Fact]
    public Task TheViewerTopRead_ResolvesEachKeysText_AsTheNewestInlineRowOrTheStoredTextOrNone() => RunAsync(async (connection, end, ct) =>
    {
        var rows = await TextsAsync(connection, ViewerDataService.QueryStoreTopSql, ViewerParameters(end.AddHours(-3), end), ct);
        AssertTexts(rows);
    });

    [Fact]
    public Task TheViewerTopRead_ReturnsTheRowsOfThePerRowLookup() => RunAsync(async (connection, end, ct) =>
    {
        var oldSql = OldSql(ViewerDataService.QueryStoreTopSql, OldViewerLateral);
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, ViewerDataService.QueryStoreTopSql, ViewerParameters(end.AddHours(-3), end), cancellationToken: ct);
        var empty = await StoreQueryDifferential.AssertSameRowsAsync(
            connection, oldSql, ViewerDataService.QueryStoreTopSql, ViewerParameters(end.AddDays(-30), end.AddDays(-29)), cancellationToken: ct);

        Assert.True(rows >= 8, $"rows: {rows}");
        Assert.Equal(1, empty);
    });
}
