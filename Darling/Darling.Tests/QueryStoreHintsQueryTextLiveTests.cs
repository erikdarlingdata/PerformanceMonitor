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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11774: the text of the listed hints' queries is one read of <c>query_store_stats</c> for the queries the text dimension lacks, not one
/// walk of the window per query. The reference statement is the per-query form (a scalar subquery with LIMIT 1 for each), and the shipped
/// statement must return its text for a query with dimension text, with a dimension row that has no text, with inline text only, with
/// inline text outside the window, with none, and for one query id in two databases.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]: the tests reach DARLING_TEST_PG only to CREATE and DROP their own database. */
public sealed class QueryStoreHintsQueryTextLiveTests
{
    private const int ServerId = 11775;

    private static long s_collectionId = 11_775_000;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    /// <summary>The statement before #11774: the inline fallback is a scalar subquery with LIMIT 1 for each listed query.</summary>
    private const string ReferenceSql = @"
SELECT k.database_name, k.query_id, LEFT(COALESCE(
    (SELECT x.query_sql_text FROM query_store_text AS x WHERE x.server_id = $1 AND x.database_name = k.database_name AND x.query_id = k.query_id),
    (SELECT s.query_text FROM query_store_stats AS s
      WHERE s.server_id = $1 AND s.database_name = k.database_name AND s.query_id = k.query_id
      AND s.collection_time > $2 AND s.collection_time <= $3 AND s.query_text IS NOT NULL
      ORDER BY s.collection_time DESC, s.collection_id DESC LIMIT 1)), 1001)
FROM unnest($4::text[], $5::bigint[]) AS k(database_name, query_id)";

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static string Lit(string? value) => value is null ? "NULL" : "'" + value.Replace("'", "''", StringComparison.Ordinal) + "'";

    /// <summary>One inline row: the database, the query, its text (null for a row with none) and the minutes before the window end.</summary>
    private static Task StatsAsync(NpgsqlConnection connection, DateTime end, string db, long query, string? text, int minutesBeforeEnd, long collectionId, CancellationToken ct) =>
        ExecAsync(connection, string.Create(CultureInfo.InvariantCulture,
            $"INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, query_text) VALUES ({collectionId}, timestamp '{Ts(end.AddMinutes(-minutesBeforeEnd))}', {ServerId}, 'srv', {Lit(db)}, {query}, {Lit(text)})"), ct);

    private static Task DimAsync(NpgsqlConnection connection, DateTime end, string db, long query, string? text, CancellationToken ct) =>
        ExecAsync(connection, string.Create(CultureInfo.InvariantCulture,
            $"INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ({ServerId}, {Lit(db)}, {query}, {Lit(text)}, timestamp '{Ts(end)}')"), ct);

    private static async Task RunStoreAsync(Func<NpgsqlConnection, DateTime, CancellationToken, Task> body)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11774 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(connection, LiveClock.AnchoredEnd(), ct);
    }

    private static NpgsqlCommand Bind(NpgsqlConnection connection, string sql, DateTime end, IReadOnlyList<(string Db, long Query)> keys)
    {
        var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end.AddHours(-24), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, keys.Select(k => k.Db).ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bigint, keys.Select(k => k.Query).ToArray());
        return command;
    }

    private static async Task<List<string>> TextsAsync(NpgsqlConnection connection, string sql, DateTime end, IReadOnlyList<(string Db, long Query)> keys, CancellationToken ct)
    {
        await using var command = Bind(connection, sql, end, keys);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
            rows.Add(reader.GetString(0) + "|" + reader.GetInt64(1).ToString(CultureInfo.InvariantCulture) + "|" + (reader.IsDBNull(2) ? "<null>" : reader.GetString(2)));
        return rows.OrderBy(r => r, StringComparer.Ordinal).ToList();
    }

    [Fact]
    public async Task EveryCaseOfTheTextLookup_ReturnsWhatThePerQueryStatementReturns()
    {
        await RunStoreAsync(async (connection, end, ct) =>
        {
            await DimAsync(connection, end, "A", 1, "FROM DIM", ct);
            await StatsAsync(connection, end, "A", 1, "inline never wins over the dimension", 5, 1, ct);
            await DimAsync(connection, end, "A", 2, null, ct);
            await StatsAsync(connection, end, "A", 2, "inline for a dimension row with no text", 5, 2, ct);
            await StatsAsync(connection, end, "A", 3, "older inline", 120, 3, ct);
            await StatsAsync(connection, end, "A", 3, "newest inline", 10, 4, ct);
            await StatsAsync(connection, end, "A", 3, "newest row has no text", 1, 5, ct);
            await StatsAsync(connection, end, "A", 4, "tie old id", 30, 6, ct);
            await StatsAsync(connection, end, "A", 4, "tie new id", 30, 7, ct);
            await StatsAsync(connection, end, "A", 5, "before the window", 60 * 30, 8, ct);
            await StatsAsync(connection, end, "A", 7, new string('x', 1500), 5, 9, ct);
            await StatsAsync(connection, end, "A", 8, "same id, database A", 5, 10, ct);
            await StatsAsync(connection, end, "B", 8, "same id, database B", 5, 11, ct);
            await StatsAsync(connection, end, "B", 9, "only in database B", 5, 12, ct);

            /* Query 6 has no row anywhere. Query 9 is asked for in database A, where it has no text. */
            var keys = new (string, long)[] { ("A", 1), ("A", 2), ("A", 3), ("A", 4), ("A", 5), ("A", 6), ("A", 7), ("A", 8), ("B", 8), ("A", 9), ("B", 9) };
            var reference = await TextsAsync(connection, ReferenceSql, end, keys, ct);
            var shipped = await TextsAsync(connection, DarlingQueryStoreHintReader.QueryTextSql, end, keys, ct);

            Assert.Equal(reference, shipped);
            Assert.Contains("A|1|FROM DIM", shipped);
            Assert.Contains("A|2|inline for a dimension row with no text", shipped);
            Assert.Contains("A|3|newest inline", shipped);
            Assert.Contains("A|4|tie new id", shipped);
            Assert.Contains("A|5|<null>", shipped);
            Assert.Contains("A|6|<null>", shipped);
            Assert.Contains("A|8|same id, database A", shipped);
            Assert.Contains("B|8|same id, database B", shipped);
            Assert.Contains("A|9|<null>", shipped);
            Assert.Contains("B|9|only in database B", shipped);
            Assert.Equal(1001, shipped.Single(r => r.StartsWith("A|7|", StringComparison.Ordinal)).Length - "A|7|".Length);
        });
    }

    /// <summary>The times the plan enters a scan of <c>query_store_stats</c> (a plain table here, or a chunk of the hypertable): the sum of the scan nodes' loops.</summary>
    private static async Task<long> StatsScanEntriesAsync(NpgsqlConnection connection, string sql, DateTime end, IReadOnlyList<(string Db, long Query)> keys, CancellationToken ct)
    {
        await using var command = Bind(connection, "EXPLAIN (ANALYZE, FORMAT JSON) " + sql, end, keys);
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var doc = JsonDocument.Parse(json);
        long entries = 0;

        void Walk(JsonElement node)
        {
            if (node.TryGetProperty("Relation Name", out var relation) && relation.GetString() is { } name
                && (name == "query_store_stats" || (name.StartsWith("_hyper_", StringComparison.Ordinal) && name.Contains("_chunk", StringComparison.Ordinal)))
                && node.TryGetProperty("Node Type", out var type) && type.GetString()!.Contains("Scan", StringComparison.Ordinal))
                entries += node.GetProperty("Actual Loops").GetInt64();
            if (node.TryGetProperty("Plans", out var plans))
                foreach (var child in plans.EnumerateArray()) Walk(child);
        }

        foreach (var top in doc.RootElement.EnumerateArray()) Walk(top.GetProperty("Plan"));
        return entries;
    }

    /// <summary>
    /// 40 listed queries have no dimension text and inline rows. The per-query statement enters the stats table once for each of them. The
    /// shipped one enters it once for all of them, which is what keeps a compressed chunk from being decompressed again for each query.
    /// </summary>
    [Fact]
    public async Task ManyQueriesWithNoDimensionText_ReadTheStatsOnceNotOncePerQuery()
    {
        await RunStoreAsync(async (connection, end, ct) =>
        {
            var keys = new List<(string, long)>();
            for (var q = 1; q <= 40; q++)
            {
                var db = q % 2 == 0 ? "A" : "B";
                keys.Add((db, q));
                for (var snap = 0; snap < 6; snap++)
                    await StatsAsync(connection, end, db, q, "text " + q + " " + snap, 10 + snap, 100_000 + q * 10 + snap, ct);
            }

            await ExecAsync(connection, "ANALYZE collect.query_store_stats", ct);
            await ExecAsync(connection, "ANALYZE collect.query_store_text", ct);

            var perQuery = await StatsScanEntriesAsync(connection, ReferenceSql, end, keys, ct);
            var shipped = await StatsScanEntriesAsync(connection, DarlingQueryStoreHintReader.QueryTextSql, end, keys, ct);

            Assert.True(perQuery >= 40, $"the per-query statement should enter the stats once for each of the 40 queries (entered {perQuery})");
            Assert.True(shipped <= 2, $"the shipped statement entered the stats {shipped} times for 40 queries");
        });
    }
}
