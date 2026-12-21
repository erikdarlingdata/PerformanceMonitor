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
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #12410: what one flush of the sightings upsert costs the store, measured with <c>EXPLAIN (ANALYZE, BUFFERS, WAL)</c> in a transaction
/// that is rolled back, and what the key lookup reads. The pages an upsert dirties and the full-page images it logs are the cost the issue
/// names: a re-sighting that changes nothing must dirty none, a row that really changes must dirty only its own pages, and the lookup must
/// read only the rows of the keys it is asked for through the unique index (never the table's pages).
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class QueryTagSightingsWriteCostLiveTests
{
    private const int Server = 7;
    private const int Existing = 5000;

    /// <summary>
    /// The upsert as it was before #8979: every conflict adds to the count and moves the stamp, so every re-sighted row is a new row version.
    /// Kept as the reference the first test compares with.
    /// </summary>
    private const string EveryConflictWritesSql = """
INSERT INTO collect.query_tag_sightings AS t
    (server_id, key_kind, key, database_name, object_name, application_name, login_name, host_name, text_sample, seen_count)
SELECT u.server_id, u.key_kind, u.key, u.database_name, u.object_name, u.application_name, u.login_name, u.host_name, u.text_sample, u.seen_count
FROM unnest($1::integer[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[], $10::bigint[])
    AS u(server_id, key_kind, key, database_name, object_name, application_name, login_name, host_name, text_sample, seen_count)
ON CONFLICT (server_id, key_kind, key, COALESCE(application_name, ''), COALESCE(login_name, ''), COALESCE(host_name, ''), COALESCE(database_name, ''))
DO UPDATE SET
    last_seen = EXCLUDED.last_seen,
    seen_count = t.seen_count + EXCLUDED.seen_count
""";

    private static string KeyOf(int i) => "0x" + i.ToString("X8", CultureInfo.InvariantCulture);

    private static List<QueryTagSighting> Flush(int from, int to, Func<int, bool> hasObject) =>
        Enumerable.Range(from, to - from + 1)
            .Select(i => new QueryTagSighting(
                QueryTagKeyKind.Hash,
                KeyOf(i),
                "Db" + (i % 20),
                hasObject(i) ? new QueryTagObject("Db" + (i % 20), "dbo", "Proc" + i) : null,
                "App" + (i % 50),
                "login" + (i % 30),
                "HOST" + (i % 100),
                "select " + i + " from a_table_with_a_sample_text where c = " + i))
            .ToList();

    private static NpgsqlCommand UpsertCommand(NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, List<QueryTagSightingWriter.CollapsedSighting> rows)
    {
        static NpgsqlParameter TextArray(IEnumerable<string?> values) =>
            new() { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = values.ToArray() };

        var command = new NpgsqlCommand(sql, connection, transaction);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = rows.Select(r => r.ServerId).ToArray() });
        command.Parameters.Add(TextArray(rows.Select(r => (string?)r.Kind)));
        command.Parameters.Add(TextArray(rows.Select(r => (string?)r.Key)));
        command.Parameters.Add(TextArray(rows.Select(r => r.Database)));
        command.Parameters.Add(TextArray(rows.Select(r => r.ObjectName)));
        command.Parameters.Add(TextArray(rows.Select(r => r.Application)));
        command.Parameters.Add(TextArray(rows.Select(r => r.Login)));
        command.Parameters.Add(TextArray(rows.Select(r => r.Host)));
        command.Parameters.Add(TextArray(rows.Select(r => r.TextSample)));
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = rows.Select(r => r.Count).ToArray() });
        return command;
    }

    private static List<QueryTagSightingWriter.CollapsedSighting> Rows(List<QueryTagSighting> flush)
    {
        var rows = QueryTagSightingWriter.Collapse(Server, flush);
        QueryTagSightingWriter.SortByIdentity(rows);
        return rows;
    }

    /// <summary>The shared blocks a statement dirtied and the full-page images it logged, read from EXPLAIN and rolled back.</summary>
    private static async Task<(long Dirtied, long FullPageImages)> CostAsync(
        NpgsqlConnection connection, string sql, List<QueryTagSightingWriter.CollapsedSighting> rows, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using var command = UpsertCommand(connection, transaction, "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) " + sql, rows);
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        await transaction.RollbackAsync(ct);
        using var document = JsonDocument.Parse(json);
        var plan = document.RootElement[0].GetProperty("Plan");
        return (plan.GetProperty("Shared Dirtied Blocks").GetInt64(), plan.TryGetProperty("WAL FPI", out var fpi) ? fpi.GetInt64() : 0);
    }

    private static async Task CheckpointAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("CHECKPOINT", connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<Dictionary<string, string>> VersionsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var versions = new Dictionary<string, string>();
        await using var command = new NpgsqlCommand("SELECT key, xmin::text FROM collect.query_tag_sightings WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(Server);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            versions[reader.GetString(0)] = reader.GetString(1);
        }

        return versions;
    }

    [Fact]
    public async Task AFlushOfUnchangedSightings_DirtiesNoPage_WhereTheEveryConflictWritesShapeDirtiesThemAll_AndARealChangeTouchesOnlyItsRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);

        var seed = Flush(1, Existing, i => i % 2 == 0);
        await using (var first = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            Assert.Equal(Existing, await QueryTagSightingWriter.RecordAsync(first, Server, seed, null, ct));
        }

        var before = await VersionsAsync(store, ct);
        Assert.Equal(Existing, before.Count);

        /* A minute later: the same sightings. No row version changes (xmin is the writing transaction), and the statement dirties no page. */
        await using (var second = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            await QueryTagSightingWriter.RecordAsync(second, Server, seed, null, ct);
        }

        Assert.Equal(before, await VersionsAsync(store, ct));

        await CheckpointAsync(store, ct);
        var unchanged = Rows(seed);
        var current = await CostAsync(store, QueryTagSightingWriter.UpsertSql, unchanged, ct);
        var everyConflict = await CostAsync(store, EveryConflictWritesSql, unchanged, ct);
        Console.WriteLine($"KEEP: unchanged flush of {unchanged.Count} rows: current statement dirtied {current.Dirtied} pages and logged {current.FullPageImages} full-page images; every-conflict-writes statement dirtied {everyConflict.Dirtied} and logged {everyConflict.FullPageImages}");
        Assert.Equal(0, current.Dirtied);
        Assert.Equal(0, current.FullPageImages);
        Assert.True(everyConflict.Dirtied > Existing / 50, $"the reference shape should dirty pages for {Existing} re-sighted rows, dirtied {everyConflict.Dirtied}");

        /* One row gains the object name it lacked (key 1 has none): only that row gets a new version. */
        var changed = Flush(1, Existing, i => i % 2 == 0 || i == 1);
        await using (var third = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            await QueryTagSightingWriter.RecordAsync(third, Server, changed, null, ct);
        }

        var after = await VersionsAsync(store, ct);
        Assert.Equal(new[] { KeyOf(1) }, after.Where(p => before[p.Key] != p.Value).Select(p => p.Key).ToArray());
    }

    [Fact]
    public async Task TheKeyLookup_ReturnsOnlyTheRowsOfTheKeysAsked_ThroughTheUniqueIndex_NotTheTablesPages()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);

        /* Many keys of one kind, each seen by three callers, on two servers: the lookup of three keys is nine rows of one server. */
        await using (var seed = new NpgsqlCommand(
            """
INSERT INTO collect.query_tag_sightings (server_id, key_kind, key, database_name, application_name, login_name, host_name, text_sample)
SELECT s, 'hash', '0x' || upper(lpad(to_hex(g), 8, '0')), 'Db' || (g % 20), 'App' || c, 'login' || c, 'HOST' || c, repeat('x', 300)
FROM generate_series(1, 20000) AS g CROSS JOIN generate_series(1, 3) AS c CROSS JOIN (VALUES (7), (8)) AS v(s)
""", store))
        {
            await seed.ExecuteNonQueryAsync(ct);
        }

        await using (var analyze = new NpgsqlCommand("ANALYZE collect.query_tag_sightings", store))
        {
            await analyze.ExecuteNonQueryAsync(ct);
        }

        var asked = new[] { 3, 777, 19999 }.Select(KeyOf).ToArray();
        var keys = asked.Select(k => new QueryTagChangedKey("hash", k, DateTime.UtcNow)).ToList();
        var sightings = await QueryTagMapStore.ReadSightingsOfKeysAsync(store, Server, keys, ct);
        Assert.Equal(asked.OrderBy(k => k, StringComparer.Ordinal), sightings.Keys.Select(k => k.Key).OrderBy(k => k, StringComparer.Ordinal));
        Assert.All(sightings.Values, list => Assert.Equal(3, list.Count));

        await using var transaction = await store.BeginTransactionAsync(ct);
        await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + QueryTagMapStore.SightingsOfKeysSql, store, transaction);
        explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = Server });
        explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = keys.Select(k => k.KeyKind).ToArray() });
        explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = keys.Select(k => k.Key).ToArray() });
        var json = (string)(await explain.ExecuteScalarAsync(ct))!;
        await transaction.RollbackAsync(ct);
        using var document = JsonDocument.Parse(json);
        var plan = document.RootElement[0].GetProperty("Plan");
        long buffers = plan.GetProperty("Shared Hit Blocks").GetInt64() + plan.GetProperty("Shared Read Blocks").GetInt64();
        Console.WriteLine($"KEEP: lookup of {keys.Count} keys of 120000 rows read {buffers} buffers, plan {plan.GetProperty("Node Type").GetString()}");
        Assert.DoesNotContain("Seq Scan", json, StringComparison.Ordinal);
        Assert.True(buffers < 200, $"a lookup of {keys.Count} keys read {buffers} buffers");
    }
}
