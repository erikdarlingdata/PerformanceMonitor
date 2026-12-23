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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #10099: the rule test read of the sightings and their stamps (<see cref="QueryTagRuleStore.ReadSightingsAsync"/>). The read takes
/// the newest rows of both tables, and a stamp whose sighting row the purge moved out (an orphan, until the next prune) holds a place
/// in that cut and is dropped by the join back. A full page is the page the table holds. A short page is read again with the orphans
/// dropped before the cut, so the rows the read returns are the rows a table scan with the orphans removed returns, at every page
/// size and at the 10,001 cap the rule test reads with. The plan check does not time anything: it reads the plan the planner picks
/// and requires that no join sits between the scan of the stamps and the cut of its arm.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class QueryTagSightingsReadLiveTests
{
    private const string Wide = "collect.query_tag_sightings";
    private const string Stamps = "collect.query_tag_sighting_stamps";

    /// <summary>The oracle: the sightings with the later of their own stamp and their stamp row, newest first, by a plain left join of the whole tables.</summary>
    private const string OracleSql = """
SELECT w.key, GREATEST(w.last_seen, COALESCE(p.last_seen, w.last_seen)) AS seen
FROM collect.query_tag_sightings AS w
LEFT JOIN collect.query_tag_sighting_stamps AS p ON p.server_id = w.server_id AND p.key_kind = w.key_kind AND p.key = w.key
WHERE ($2::integer IS NULL OR w.server_id = $2) AND GREATEST(w.last_seen, COALESCE(p.last_seen, w.last_seen)) >= $1
ORDER BY seen DESC, w.server_id, w.key_kind, w.key
LIMIT $3
""";

    private static NpgsqlCommand ReadCommand(NpgsqlConnection store, string sql, int? serverId, DateTime since, int maxRows)
    {
        var command = new NpgsqlCommand(sql, store) { CommandTimeout = 300 };
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = since, NpgsqlDbType = NpgsqlDbType.TimestampTz });
        command.Parameters.Add(new NpgsqlParameter<int?> { TypedValue = serverId, NpgsqlDbType = NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = maxRows });
        return command;
    }

    private static async Task<List<(string Key, DateTime Seen)>> RunAsync(NpgsqlConnection store, string sql, int keyOrdinal, int seenOrdinal, int? serverId, DateTime since, int maxRows, CancellationToken ct)
    {
        await using var command = ReadCommand(store, sql, serverId, since, maxRows);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<(string, DateTime)>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(keyOrdinal), reader.GetDateTime(seenOrdinal).ToUniversalTime()));
        }

        return rows;
    }

    private static Task<List<(string Key, DateTime Seen)>> OracleAsync(NpgsqlConnection store, int? serverId, DateTime since, int maxRows, CancellationToken ct) =>
        RunAsync(store, OracleSql, 0, 1, serverId, since, maxRows, ct);

    private static Task<List<(string Key, DateTime Seen)>> StatementAsync(NpgsqlConnection store, string sql, int? serverId, DateTime since, int maxRows, CancellationToken ct) =>
        RunAsync(store, sql, 2, 9, serverId, since, maxRows, ct);

    private static async Task<List<(string Key, DateTime Seen)>> ProductionAsync(NpgsqlDataSource postgres, int? serverId, DateTime since, int maxRows, CancellationToken ct)
    {
        var rows = await new QueryTagRuleStore(postgres).ReadSightingsAsync(serverId, new DateTimeOffset(since, TimeSpan.Zero), maxRows, ct);
        return rows.Select(r => (r.Key, r.LastSeen.UtcDateTime)).ToList();
    }

    private static async Task SeedSmallAsync(NpgsqlConnection store, bool orphans, CancellationToken ct)
    {
        await ExecAsync(store, "TRUNCATE " + Wide + ", " + Stamps, ct);
        await ExecAsync(store, "INSERT INTO " + Wide + " (server_id, key_kind, key, first_seen, last_seen) " +
            "SELECT 1, 'hash', 's' || lpad(i::text, 2, '0'), now() - interval '30 days', now() - (i + 1) * interval '1 hour' FROM generate_series(0, 19) AS i", ct);
        await ExecAsync(store, "INSERT INTO " + Wide + " (server_id, key_kind, key, first_seen, last_seen) " +
            "SELECT 2, 'hash', 't' || lpad(i::text, 2, '0'), now() - interval '30 days', now() - (i + 1) * interval '30 minutes' FROM generate_series(0, 4) AS i", ct);

        /* Stamps with a sighting row: two newer than their row, one older than its row (the row's own time stands), one on the second server. */
        await ExecAsync(store, "INSERT INTO " + Stamps + " (server_id, key_kind, key, last_seen) VALUES " +
            "(1, 'hash', 's05', now() - interval '10 minutes'), (1, 'hash', 's12', now() - interval '11 minutes'), (1, 'hash', 's03', now() - interval '40 hours'), (2, 'hash', 't02', now() - interval '5 minutes')", ct);
        if (orphans)
        {
            /* Stamps with no sighting row, newer than every row: the places a cut hands them. */
            await ExecAsync(store, "INSERT INTO " + Stamps + " (server_id, key_kind, key, last_seen) " +
                "SELECT 1, 'hash', 'o' || lpad(i::text, 2, '0'), now() - (i + 1) * interval '1 minute' FROM generate_series(0, 11) AS i", ct);
            await ExecAsync(store, "INSERT INTO " + Stamps + " (server_id, key_kind, key, last_seen) VALUES (2, 'hash', 'p00', now() - interval '1 minute'), (2, 'hash', 'p01', now() - interval '2 minutes')", ct);
        }
    }

    /// <summary>
    /// With orphans in the cut and without, at a page smaller than the rows, equal to the rows, larger than the rows, for one server and
    /// for every server: the read returns what the oracle returns, in the oracle's order and with its last-seen. When the page is full and
    /// no orphan is in it, the orphan-free statement returns the same page, so the first statement is the second's page.
    /// </summary>
    [Fact]
    public async Task TheRead_ReturnsTheRowsOfAnOrphanFreeScan_ForAPageShortFullAndOverfull_WithOrphansInTheCutAndWithout()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var since = DateTime.UtcNow.AddDays(-30);

        foreach (var orphans in new[] { true, false })
        {
            await SeedSmallAsync(store, orphans, ct);
            foreach (var serverId in new int?[] { 1, 2, null })
            {
                foreach (var maxRows in new[] { 1, 3, 5, 8, 19, 20, 21, 25, 26, 40 })
                {
                    var expected = await OracleAsync(store, serverId, since, maxRows, ct);
                    var label = $"orphans={orphans} server={serverId} page={maxRows}";
                    Assert.True(expected.Count > 0, label);
                    Assert.Equal(expected, await ProductionAsync(postgres, serverId, since, maxRows, ct));
                    Assert.Equal(expected, await StatementAsync(store, QueryTagSightingStamps.ReadSightingsOrphanFreeSql, serverId, since, maxRows, ct));

                    var first = await StatementAsync(store, QueryTagSightingStamps.ReadSightingsSql, serverId, since, maxRows, ct);
                    if (first.Count >= maxRows)
                    {
                        Assert.Equal(expected, first);
                    }
                    else
                    {
                        Assert.True(orphans || expected.Count < maxRows, label + " a page without orphans is short only when the table has fewer rows");
                    }
                }
            }
        }
    }

    /// <summary>
    /// #12832: keys with several sightings. The key seen most recently comes first, a key's rows are together and newest first, a
    /// sighting before the window's start is left out of a key that has newer ones, and a page that is cut ends inside a key.
    /// </summary>
    [Fact]
    public async Task TheRead_ReturnsAKeysRowsTogetherInAnswerOrder_CutInsideAKeyOrNot_AndOnlyThoseInsideTheWindow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* Application name, key, hours ago. Key b is newest, then c, then a. Keys a and c each have a sighting before the window. */
        await ExecAsync(store, "INSERT INTO " + Wide + " (server_id, key_kind, key, application_name, first_seen, last_seen) " +
            "SELECT 1, 'hash', v.k, v.app, now() - interval '30 days', now() - v.h * interval '1 hour' FROM (VALUES " +
            "('a', 'a1', 5), ('a', 'a2', 7), ('a', 'a3', 30), ('b', 'b1', 1), ('b', 'b2', 6), ('b', 'b3', 8), ('c', 'c1', 3), ('c', 'c2', 4), ('c', 'c3', 40)) AS v(k, app, h)", ct);
        /* A stamp lifts a1 above the key's other sighting and leaves key a last. */
        await ExecAsync(store, "INSERT INTO " + Stamps + " (server_id, key_kind, key, application_name, last_seen) VALUES (1, 'hash', 'a', 'a1', now() - interval '4 hours')", ct);

        async Task<string> ReadAsync(int maxRows)
        {
            var rows = await new QueryTagRuleStore(postgres).ReadSightingsAsync(1, DateTimeOffset.UtcNow.AddHours(-24), maxRows, ct);
            return string.Join(' ', rows.Select(r => r.ApplicationName));
        }

        Assert.Equal("b1 b2 b3 c1 c2 a1 a2", await ReadAsync(50));
        Assert.Equal("b1 b2 b3 c1", await ReadAsync(4));
    }

    /// <summary>#12859: a sighting row older than the window whose stamp is inside it comes back, once, at the stamp's time.</summary>
    [Fact]
    public async Task TheRead_TakesASightingWhoseTimeInTheWindowComesFromItsStamp()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        await ExecAsync(store, "INSERT INTO " + Wide + " (server_id, key_kind, key, application_name, first_seen, last_seen) " +
            "SELECT 1, 'hash', 'k', v.app, now() - interval '30 days', now() - v.h * interval '1 hour' FROM (VALUES ('fresh', 2), ('stamped', 90), ('stale', 90)) AS v(app, h)", ct);
        await ExecAsync(store, "INSERT INTO " + Stamps + " (server_id, key_kind, key, application_name, last_seen) VALUES " +
            "(1, 'hash', 'k', 'stamped', now() - interval '1 hour'), (1, 'hash', 'k', 'fresh', now() - interval '3 hours')", ct);

        var since = DateTime.UtcNow.AddHours(-24);
        var rows = await new QueryTagRuleStore(postgres).ReadSightingsAsync(1, new DateTimeOffset(since, TimeSpan.Zero), 50, ct);
        Assert.Equal("stamped fresh", string.Join(' ', rows.Select(r => r.ApplicationName)));
        var orphanFree = await StatementAsync(store, QueryTagSightingStamps.ReadSightingsOrphanFreeSql, 1, since, 50, ct);
        Assert.Equal(2, orphanFree.Count);
    }

    /// <summary>
    /// The page the rule test reads with: its cap of 10,000 rows and one more to see the cut. Ten thousand and five sightings, twenty
    /// orphan stamps newer than all of them: the first statement returns a page short by the orphans and the read takes the second
    /// statement, which fills the page. With the orphans gone the first statement fills it.
    /// </summary>
    [Fact]
    public async Task TheRead_FillsThe10001RowPage_WhenOrphanStampsTakeTheNewestPlaces_AndTheFirstStatementFillsItWhenNoneDo()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var since = DateTime.UtcNow.AddDays(-30);
        const int Page = 10001;

        await ExecAsync(store, "INSERT INTO " + Wide + " (server_id, key_kind, key, first_seen, last_seen) " +
            "SELECT 1, 'hash', 'e' || lpad(i::text, 6, '0'), now() - interval '30 days', now() - (i + 60) * interval '1 second' FROM generate_series(1, 10005) AS i", ct);
        await ExecAsync(store, "INSERT INTO " + Stamps + " (server_id, key_kind, key, last_seen) " +
            "SELECT 1, 'hash', 'o' || lpad(i::text, 3, '0'), now() - i * interval '1 second' FROM generate_series(1, 20) AS i", ct);
        await ExecAsync(store, "ANALYZE " + Wide, ct);
        await ExecAsync(store, "ANALYZE " + Stamps, ct);

        var expected = await OracleAsync(store, null, since, Page, ct);
        Assert.Equal(Page, expected.Count);
        Assert.DoesNotContain(expected, r => r.Key.StartsWith('o'));
        Assert.Equal(Page - 20, (await StatementAsync(store, QueryTagSightingStamps.ReadSightingsSql, null, since, Page, ct)).Count);
        Assert.Equal(expected, await StatementAsync(store, QueryTagSightingStamps.ReadSightingsOrphanFreeSql, null, since, Page, ct));
        Assert.Equal(expected, await ProductionAsync(postgres, null, since, Page, ct));

        await ExecAsync(store, "DELETE FROM " + Stamps, ct);
        var full = await StatementAsync(store, QueryTagSightingStamps.ReadSightingsSql, null, since, Page, ct);
        Assert.Equal(Page, full.Count);
        Assert.Equal(expected, full);
        Assert.Equal(expected, await ProductionAsync(postgres, null, since, Page, ct));
    }

    /// <summary>
    /// The plan of the first statement has no join between its scan of the stamps and the cut of its arm, so the cost of the arm does
    /// not grow with a probe of the sightings per stamp in the window. The statement that drops the orphans before the cut is the one
    /// that has it, so the check names that statement's shape.
    /// </summary>
    [Fact]
    public async Task TheFirstStatement_CutsTheStampsBeforeAnyJoin_AndTheOrphanFreeStatementJoinsThemBeforeItsCut()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await SeedSmallAsync(store, orphans: true, ct);
        await ExecAsync(store, "ANALYZE " + Wide, ct);
        await ExecAsync(store, "ANALYZE " + Stamps, ct);
        var since = DateTime.UtcNow.AddDays(-30);

        var first = await JoinsBetweenTheStampScanAndItsCutAsync(store, QueryTagSightingStamps.ReadSightingsSql, since, ct);
        var orphanFree = await JoinsBetweenTheStampScanAndItsCutAsync(store, QueryTagSightingStamps.ReadSightingsOrphanFreeSql, since, ct);

        Assert.Empty(first);
        Assert.NotEmpty(orphanFree);
    }

    /// <summary>
    /// The join nodes between each cut's scan of the stamps table and its Limit, from the plan the planner picks. The scans aliased
    /// <c>moved</c> and <c>stamped</c> are the last join's per-key probes, which run after every cut of the stamps.
    /// </summary>
    private static async Task<List<string>> JoinsBetweenTheStampScanAndItsCutAsync(NpgsqlConnection store, string sql, DateTime since, CancellationToken ct)
    {
        await using var command = ReadCommand(store, "EXPLAIN (FORMAT JSON) " + sql, null, since, 100);
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var document = JsonDocument.Parse(json);
        var found = new List<string>();
        Walk(document.RootElement[0].GetProperty("Plan"), [], found);
        return found;
    }

    private static void Walk(JsonElement node, List<string> ancestors, List<string> found)
    {
        var type = node.GetProperty("Node Type").GetString()!;
        if (node.TryGetProperty("Relation Name", out var relation) && relation.GetString() == "query_tag_sighting_stamps"
            && node.GetProperty("Alias").GetString() is not ("moved" or "stamped"))
        {
            for (var i = ancestors.Count - 1; i >= 0 && ancestors[i] != "Limit"; i--)
            {
                if (ancestors[i].Contains("Join", StringComparison.Ordinal) || ancestors[i] == "Nested Loop")
                {
                    found.Add(ancestors[i]);
                }
            }
        }

        ancestors.Add(type);
        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                Walk(child, ancestors, found);
            }
        }

        ancestors.RemoveAt(ancestors.Count - 1);
    }
}
