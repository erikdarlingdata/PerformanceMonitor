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

    /// <summary>The scratch store's connection string (an open <see cref="NpgsqlConnection"/> drops the password from its own).</summary>
    private static readonly AsyncLocal<string?> ScratchConnectionString = new();

    private static async Task RunStoreAsync(Func<NpgsqlConnection, DateTime, CancellationToken, Task> body)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11774 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        ScratchConnectionString.Value = scratch.ConnectionString;
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(connection, LiveClock.AnchoredEnd(), ct);
    }

    private static NpgsqlCommand Bind(NpgsqlConnection connection, string sql, DateTime lower, DateTime upper, IReadOnlyList<(string Db, long Query)> keys)
    {
        var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(lower, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(upper, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, keys.Select(k => k.Db).ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bigint, keys.Select(k => k.Query).ToArray());
        return command;
    }

    private static async Task<List<string>> TextsAsync(NpgsqlConnection connection, string sql, DateTime end, int hours, IReadOnlyList<(string Db, long Query)> keys, CancellationToken ct)
    {
        await using var command = Bind(connection, sql, end.AddHours(-hours), end, keys);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
            rows.Add(reader.GetString(0) + "|" + reader.GetInt64(1).ToString(CultureInfo.InvariantCulture) + "|" + (reader.IsDBNull(2) ? "<null>" : reader.GetString(2)));
        return rows.OrderBy(r => r, StringComparer.Ordinal).ToList();
    }

    /// <summary>The shipped two-step read, through the reader on a data source over the same store, in the same row shape as <see cref="TextsAsync"/>.</summary>
    private static async Task<List<string>> ShippedAsync(NpgsqlConnection connection, DateTime end, int hours, IReadOnlyList<(string Db, long Query)> keys, CancellationToken ct)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(ScratchConnectionString.Value) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        var read = await DarlingQueryStoreHintReader.ReadQueryTextsAsync(dataSource, ServerId, keys.Select(k => (k.Db, k.Query, end)).ToList(), end.AddHours(-hours), end, 120, ct);
        return keys.Select(k => k.Db + "|" + k.Query.ToString(CultureInfo.InvariantCulture) + "|" + (read.GetValueOrDefault(k) ?? "<null>"))
            .OrderBy(r => r, StringComparer.Ordinal).ToList();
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
            await StatsAsync(connection, end, "A", 3, null, 1, 5, ct);
            await StatsAsync(connection, end, "A", 4, "tie old id", 30, 6, ct);
            await StatsAsync(connection, end, "A", 4, "tie new id", 30, 7, ct);
            await StatsAsync(connection, end, "A", 5, "before the window", 60 * 30, 8, ct);
            await StatsAsync(connection, end, "A", 7, new string('x', 1500), 5, 9, ct);
            await StatsAsync(connection, end, "A", 8, "same id, database A", 5, 10, ct);
            await StatsAsync(connection, end, "B", 8, "same id, database B", 5, 11, ct);
            await StatsAsync(connection, end, "B", 9, "only in database B", 5, 12, ct);

            /* Query 6 has no row anywhere. Query 9 is asked for in database A, where it has no text. */
            var keys = new (string, long)[] { ("A", 1), ("A", 2), ("A", 3), ("A", 4), ("A", 5), ("A", 6), ("A", 7), ("A", 8), ("B", 8), ("A", 9), ("B", 9) };
            var reference = await TextsAsync(connection, ReferenceSql, end, 24, keys, ct);
            var shipped = await ShippedAsync(connection, end, 24, keys, ct);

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

    /// <summary>
    /// A 72 hour window splits at 24 hours before the end: the probe reads the newest day, the older step reads the rest, and the text found
    /// is the newest one whichever side holds it. Text exactly at the split belongs to the older step (the probe's range is exclusive at its
    /// bottom), text on both sides of it takes the newer, a tie on collection_time on either side takes the higher collection_id, and a row at
    /// the window's own start is outside it.
    /// </summary>
    [Fact]
    public async Task TheTextAcrossTheSplitOfTheWindow_IsTheNewestOnWhicheverSideHoldsIt()
    {
        await RunStoreAsync(async (connection, end, ct) =>
        {
            const int day = 24 * 60;
            await StatsAsync(connection, end, "A", 1, "exactly at the split", day, 1, ct);
            await StatsAsync(connection, end, "A", 2, "older side", day + 1, 2, ct);
            await StatsAsync(connection, end, "A", 2, "newer side", day - 1, 3, ct);
            await StatsAsync(connection, end, "A", 3, "only the older side", day + 90, 4, ct);
            await StatsAsync(connection, end, "A", 4, "older tie, low id", day + 5, 5, ct);
            await StatsAsync(connection, end, "A", 4, "older tie, high id", day + 5, 6, ct);
            await StatsAsync(connection, end, "A", 5, "newer tie, low id", 10, 7, ct);
            await StatsAsync(connection, end, "A", 5, "newer tie, high id", 10, 8, ct);
            await StatsAsync(connection, end, "A", 5, "older, never wins", day + 10, 9, ct);
            await StatsAsync(connection, end, "A", 6, "at the window start", 3 * day, 10, ct);
            await StatsAsync(connection, end, "A", 7, "just inside the window", 3 * day - 1, 11, ct);
            await StatsAsync(connection, end, "A", 8, null, 5, 12, ct);
            await StatsAsync(connection, end, "A", 8, "newest row has no text, so this one", day + 3, 13, ct);
            await DimAsync(connection, end, "A", 9, "dimension wins over the older side", ct);
            await StatsAsync(connection, end, "A", 9, "older inline", day + 3, 14, ct);

            var keys = new (string, long)[] { ("A", 1), ("A", 2), ("A", 3), ("A", 4), ("A", 5), ("A", 6), ("A", 7), ("A", 8), ("A", 9), ("A", 10) };
            var reference = await TextsAsync(connection, ReferenceSql, end, 72, keys, ct);
            var shipped = await ShippedAsync(connection, end, 72, keys, ct);

            Assert.Equal(reference, shipped);
            Assert.Contains("A|1|exactly at the split", shipped);
            Assert.Contains("A|2|newer side", shipped);
            Assert.Contains("A|3|only the older side", shipped);
            Assert.Contains("A|4|older tie, high id", shipped);
            Assert.Contains("A|5|newer tie, high id", shipped);
            Assert.Contains("A|6|<null>", shipped);
            Assert.Contains("A|7|just inside the window", shipped);
            Assert.Contains("A|8|newest row has no text, so this one", shipped);
            Assert.Contains("A|9|dimension wins over the older side", shipped);
            Assert.Contains("A|10|<null>", shipped);
        });
    }

    /// <summary>#14238: a hint last captured before the stored statement was first compiled shows neither that text nor an inline one.</summary>
    [Fact]
    public async Task AHintOfAnEarlierStatement_DoesNotShowTheTextOfTheStatementThatTookItsId()
    {
        await RunStoreAsync(async (connection, end, ct) =>
        {
            foreach (var (query, compiledMinutesBeforeEnd) in new[] { (1L, 60), (2L, 600) })
            {
                await DimAsync(connection, end, "A", query, "SELECT stored", ct);
                await StatsAsync(connection, end, "A", query, "SELECT inline", 5, query, ct);
                await ExecAsync(connection, string.Create(CultureInfo.InvariantCulture,
                    $"UPDATE collect.query_store_text SET first_compiled = timestamp '{Ts(end.AddMinutes(-compiledMinutesBeforeEnd))}' WHERE query_id = {query}"), ct);
            }

            /* Both queries' hints were captured two hours before the end: before query 1's first compile and after query 2's. */
            var captured = end.AddMinutes(-120);
            QueryStoreHintFact Hint(long query, DateTime lastSeen) => new("A", query, query, "OPTION (MAXDOP 1)", null, 0, "User", captured, lastSeen);
            var connectionString = new NpgsqlConnectionStringBuilder(ScratchConnectionString.Value) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
            await using var dataSource = NpgsqlDataSource.Create(connectionString);

            var old = await DarlingQueryStoreHintReader.WithQueryTextAsync(
                dataSource, ServerId, [Hint(1, captured), Hint(2, captured)], end.AddHours(-24), end, 120, ct);
            Assert.Equal([QueryStoreTextStore.TextNotKept, "SELECT stored"], old.Select(h => h.QueryText));

            var current = await DarlingQueryStoreHintReader.WithQueryTextAsync(
                dataSource, ServerId, [Hint(1, end.AddMinutes(-5))], end.AddHours(-24), end, 120, ct);
            Assert.Equal("SELECT stored", Assert.Single(current).QueryText);
        });
    }

    /// <summary>A window shorter than the probe's day: the probe is bounded by the window's own start, and no older step runs.</summary>
    [Fact]
    public async Task AWindowShorterThanTheProbeRange_StopsAtItsOwnStart()
    {
        await RunStoreAsync(async (connection, end, ct) =>
        {
            await StatsAsync(connection, end, "A", 1, "inside 12 hours", 11 * 60, 1, ct);
            await StatsAsync(connection, end, "A", 2, "outside 12 hours", 13 * 60, 2, ct);
            await StatsAsync(connection, end, "A", 3, "at the start", 12 * 60, 3, ct);
            await StatsAsync(connection, end, "A", 3, "older than the start", 13 * 60, 4, ct);

            var keys = new (string, long)[] { ("A", 1), ("A", 2), ("A", 3) };
            var reference = await TextsAsync(connection, ReferenceSql, end, 12, keys, ct);
            var shipped = await ShippedAsync(connection, end, 12, keys, ct);

            Assert.Equal(reference, shipped);
            Assert.Contains("A|1|inside 12 hours", shipped);
            Assert.Contains("A|2|<null>", shipped);
            Assert.Contains("A|3|<null>", shipped);
        });
    }

    /// <summary>The times the plan enters a scan of <c>query_store_stats</c> (a plain table here, or a chunk of the hypertable): the sum of the scan nodes' loops.</summary>
    private static async Task<long> StatsScanEntriesAsync(NpgsqlConnection connection, string sql, DateTime lower, DateTime upper, IReadOnlyList<(string Db, long Query)> keys, CancellationToken ct)
    {
        await using var command = Bind(connection, "EXPLAIN (ANALYZE, FORMAT JSON) " + sql, lower, upper, keys);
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
    /// 40 listed queries have no text in the newest day and inline rows older than it. The per-query statement enters the stats table once for
    /// each of them over the same range. The older step enters it once for all of them, which is what keeps a compressed chunk from being
    /// decompressed again for each query.
    /// </summary>
    [Fact]
    public async Task ManyQueriesWithNoRecentText_ReadTheOlderStatsOnceNotOncePerQuery()
    {
        await RunStoreAsync(async (connection, end, ct) =>
        {
            var keys = new List<(string, long)>();
            for (var q = 1; q <= 40; q++)
            {
                var db = q % 2 == 0 ? "A" : "B";
                keys.Add((db, q));
                for (var snap = 0; snap < 6; snap++)
                    await StatsAsync(connection, end, db, q, "text " + q + " " + snap, 2 * 24 * 60 + snap, 100_000 + q * 10 + snap, ct);
            }

            await ExecAsync(connection, "ANALYZE collect.query_store_stats", ct);
            await ExecAsync(connection, "ANALYZE collect.query_store_text", ct);

            var start = end.AddDays(-7);
            var bound = end.AddDays(-1);
            var perQuery = await StatsScanEntriesAsync(connection, ReferenceSql, start, bound, keys, ct);
            var older = await StatsScanEntriesAsync(connection, DarlingQueryStoreHintReader.QueryTextOlderSql, start, bound, keys, ct);

            Assert.True(perQuery >= 40, $"the per-query statement should enter the stats once for each of the 40 queries (entered {perQuery})");
            Assert.True(older <= 2, $"the older step entered the stats {older} times for 40 queries");
        });
    }
}
