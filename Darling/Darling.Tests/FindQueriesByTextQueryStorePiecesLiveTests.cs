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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11214 on a real store with the Query Store text trigram index built: a long pattern hands the index only its selective pieces
/// (<see cref="DarlingMcpFindQueriesByTextTools.IndexPieces"/>), so the index does not read the posting list of every trigram of the
/// pattern, and the whole pattern is still tested on the rows the pieces return, so the answer is the one the statement gave before, row
/// for row: for a pattern that matches nothing, one that matches, one whose rare piece matches rows the whole pattern does not, one made of
/// keywords and short words, and one with LIKE metacharacters in it.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test creates its own scratch database through ScratchPostgres and
   works entirely inside it, so it cannot race live collection. The index is built on the test's own tracker. */
public sealed class FindQueriesByTextQueryStorePiecesLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the #11214 live tests.";

    private const string ServerName = "qp-a";

    private const int ServerId = 1;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static readonly DateTime Now = new(2026, 11, 17, 12, 0, 0, DateTimeKind.Utc);

    /// <summary>A long pattern that matches no text: its two longest pieces, <c>Orders4999</c> and <c>Customer3000</c>, are each held by a few
    /// texts and never by the same one, and the rest of it is statement text every text holds.</summary>
    private const string LongNoMatch = "FROM dbo.Orders4999 AS t JOIN dbo.Customer3000 AS c ON c.Id = t.CustomerId WHERE c.Region = N'";

    /// <summary>A long pattern that matches one text, in the case the store does not hold.</summary>
    private const string LongMatch = "from dbo.orders123 as t join dbo.customer123 as c on c.id = t.customerid where c.region = n'";

    /// <summary>The rare piece <c>Customer124</c> matches texts the whole pattern does not: those texts hold another Orders number.</summary>
    private const string RarePieceOnly = "FROM dbo.Orders123 AS t JOIN dbo.Customer124 AS c ON c.Id = t.CustomerId WHERE c.Region = N'";

    /// <summary>Long, and nothing but keywords and words under three characters: no piece survives.</summary>
    private const string KeywordsOnly = "SELECT * FROM dbo.t WHERE a = 1 AND b = 2 ORDER BY id";

    /// <summary>Under the length at which pieces apply, and matching every text.</summary>
    private const string ShortCommon = "WHERE c.Region = N'";

    /// <summary>The LIKE metacharacters typed as text. The decoy text holds letters where they stand, which they would match as wildcards.</summary>
    private const string Metacharacters = "WHERE note = 'half_done%' -- marker";

    private static readonly string[] Patterns =
        [LongNoMatch, LongMatch, RarePieceOnly, KeywordsOnly, ShortCommon, Metacharacters, "zzqx 100% sure_thing -- not here"];

    /// <summary>40,000 texts of about 300 characters in 8 databases, collection's order. Every text holds the statement skeleton and two
    /// identifiers, <c>Orders</c> and <c>Customer</c> with a number, so a long pattern's keywords and everyday words are in every text and its
    /// identifiers in few. Three more texts carry the metacharacter cases.</summary>
    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, query_hash, last_seen)
SELECT 1, 'db_' || (q % 8), q,
       'SELECT t.Id, t.Created, t.' || md5(q::text || 'a') || ' FROM dbo.Orders' || (q % 5000) || ' AS t JOIN dbo.Customer' || (q % 3001)
       || ' AS c ON c.Id = t.CustomerId WHERE c.Region = N''' || md5(q::text || 'b') || ''' ORDER BY t.Created DESC /* ' || md5(q::text || 'c') || ' */',
       '0x' || upper(substr(md5(q::text), 1, 16)),
       timestamp '2026-11-01' + (q % 1000) * interval '1 minute'
FROM generate_series(1, 40000) AS q
ORDER BY q");
        await DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, query_hash, last_seen)
VALUES (1, 'db_1', 900001, 'SELECT 1 FROM dbo.Notes WHERE note = ''half_done%'' -- marker', '0xAAAA000000000001', timestamp '2026-11-02'),
       (1, 'db_2', 900002, 'SELECT 1 FROM dbo.Notes WHERE note = ''halfXdoneYY'' -- marker', '0xAAAA000000000002', timestamp '2026-11-02'),
       (1, 'db_3', 900003, 'SELECT 1 FROM dbo.Notes WHERE note = ''half_done'' -- marker', '0xAAAA000000000003', timestamp '2026-11-02')");
        await DarlingMcpTestData.ExecAsync(c, ct, "ANALYZE collect.query_store_text");
    }

    private static async Task<(ScratchPostgres Scratch, NpgsqlDataSource Data, NpgsqlConnection Admin, QueryTextTrigramIndexTracker Tracker)> OpenAsync(CancellationToken ct)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), SkipReason);
        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var admin = new NpgsqlConnection(scratch.ConnectionString);
        await admin.OpenAsync(ct);
        await SeedAsync(admin, ct);
        var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = new QueryTextTrigramIndexTracker();
        tracker.Configure(true);
        await QueryStoreTextTrigramIndex.RunPassAsync(data, true, tracker, Now, NullLogger.Instance, ct);
        await using (var connection = await data.OpenConnectionAsync(ct))
        {
            Assert.Equal(TrigramIndexStatus.Ready, (await QueryStoreTextTrigramIndex.ReadHealthAsync(connection, tracker, ct)).Status);
        }

        await DarlingMcpTestData.ExecAsync(admin, ct, "ANALYZE collect.query_store_text");
        return (scratch, data, admin, tracker);
    }

    private static NpgsqlCommand Command(NpgsqlConnection connection, string prefix, string sql, string pattern, string[] pieces, int limit)
    {
        var command = new NpgsqlCommand(prefix + sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DarlingMcpFindQueriesByTextTools.EscapeLike(pattern) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limit + 1 });
        foreach (var piece in pieces)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = piece });
        }

        return command;
    }

    /// <summary>The keys the statement as it stood before #11214 (the one-piece-free form, which the product still sends for a pattern with
    /// no piece) returns: the oracle.</summary>
    private static async Task<List<(string Database, long QueryId)>> OracleKeysAsync(NpgsqlConnection connection, string pattern, int limit, CancellationToken ct)
    {
        await using var command = Command(connection, "", DarlingMcpFindQueriesByTextTools.BuildQueryStoreSql(0), pattern, [], limit);
        return await KeysAsync(command, ct);
    }

    private static async Task<List<(string Database, long QueryId)>> StatementKeysAsync(NpgsqlConnection connection, string pattern, int limit, CancellationToken ct)
    {
        var (sql, pieces) = DarlingMcpFindQueriesByTextTools.QueryStoreStatementFor(pattern);
        await using var command = Command(connection, "", sql, pattern, pieces, limit);
        return await KeysAsync(command, ct);
    }

    private static async Task<List<(string Database, long QueryId)>> KeysAsync(NpgsqlCommand command, CancellationToken ct)
    {
        var keys = new List<(string, long)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            keys.Add((reader.GetString(0), reader.GetInt64(1)));
        }

        return keys;
    }

    /// <summary>The Query Store source of the whole tool's reply, as the keys of its rows.</summary>
    private static async Task<List<(string Database, long QueryId)>> ToolKeysAsync(
        NpgsqlDataSource data, QueryTextTrigramIndexTracker tracker, string pattern, int limit, CancellationToken ct)
    {
        var planCacheTracker = new QueryTextTrigramIndexTracker();
        planCacheTracker.Configure(false);
        var reply = await DarlingMcpFindQueriesByTextTools.FindQueriesByText(
            data, pattern, ServerName, null, limit, McpDataDetail.Full,
            DarlingMcpFindQueriesByTextTools.SourceBudget.Default, DarlingMcpFindQueriesByTextTools.SourceBudget.Default, ct,
            planCacheTracker, tracker);
        using var document = JsonDocument.Parse(reply);
        var source = document.RootElement.GetProperty("sources").GetProperty("query_store");
        Assert.True(source.GetProperty("status").GetString() is "ok" or "empty", reply);
        return source.GetProperty("rows").EnumerateArray()
            .Select(r => (r.GetProperty("database_name").GetString()!, r.GetProperty("query_id").GetInt64()))
            .ToList();
    }

    private static async Task<JsonElement> ExplainAsync(NpgsqlConnection connection, string sql, string pattern, string[] pieces, int limit, CancellationToken ct)
    {
        await using var command = Command(connection, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ", sql, pattern, pieces, limit);
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var document = JsonDocument.Parse(json);
        return document.RootElement[0].GetProperty("Plan").Clone();
    }

    private static IEnumerable<JsonElement> Nodes(JsonElement node)
    {
        yield return node;
        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                foreach (var inner in Nodes(child))
                {
                    yield return inner;
                }
            }
        }
    }

    private static string IndexCondition(JsonElement plan) =>
        Nodes(plan).First(n => n.TryGetProperty("Index Name", out var name) && name.GetString() == QueryStoreTextTrigramIndex.IndexBareName)
            .GetProperty("Index Cond").GetString()!;

    private static long Buffers(JsonElement plan) =>
        plan.GetProperty("Shared Hit Blocks").GetInt64() + plan.GetProperty("Shared Read Blocks").GetInt64();

    private static double Sum(JsonElement plan, string property) =>
        Nodes(plan).Sum(n => n.TryGetProperty(property, out var v) ? v.GetDouble() : 0);

    [Fact]
    public async Task TEMP_Measure()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, data, admin, _) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = data;
        await using var _a = admin;
        var lines = new List<string>();
        foreach (var pattern in new[] { LongNoMatch, LongMatch, ShortCommon, "Orders4999 AS t JOIN", RarePieceOnly })
        {
            var (sql, pieces) = DarlingMcpFindQueriesByTextTools.QueryStoreStatementFor(pattern);
            foreach (var (label, s2, p2) in new[] { ("old", DarlingMcpFindQueriesByTextTools.BuildQueryStoreSql(0), Array.Empty<string>()), ("new", sql, pieces) })
            {
                for (var i = 0; i < 2; i++)
                {
                    var plan = await ExplainAsync(admin, s2, pattern, p2, 2, ct);
                    lines.Add($"MEASURE len={pattern.Length} pieces={pieces.Length} {label} run{i}: buffers={Buffers(plan)} read={plan.GetProperty("Shared Read Blocks").GetInt64()} removedRecheck={Sum(plan, "Rows Removed by Index Recheck")} removedFilter={Sum(plan, "Rows Removed by Filter")} heapBlocks={Sum(plan, "Exact Heap Blocks")}");
                }
            }
        }

        Assert.Fail(string.Join(" ## ", lines));
    }

    /// <summary>The trigram index is handed the pieces of a long pattern and not the pattern: its condition names them, and the pattern's
    /// common words are tested on the rows they return. A long pattern that matches nothing reads a fraction of the buffers it read when the
    /// index was handed every trigram of it.</summary>
    [Fact]
    public async Task ALongPattern_HandsTheIndexItsSelectivePieces_AndReadsFarFewerBuffers()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, data, admin, _) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = data;
        await using var _a = admin;

        var (sql, pieces) = DarlingMcpFindQueriesByTextTools.QueryStoreStatementFor(LongNoMatch);
        Assert.Equal(["Customer3000", "Orders4999"], pieces);

        var before = await ExplainAsync(admin, DarlingMcpFindQueriesByTextTools.BuildQueryStoreSql(0), LongNoMatch, [], 20, ct);
        var after = await ExplainAsync(admin, sql, LongNoMatch, pieces, 20, ct);

        var condition = IndexCondition(after);
        Assert.Contains("Orders4999", condition, StringComparison.Ordinal);
        Assert.Contains("Customer3000", condition, StringComparison.Ordinal);
        Assert.DoesNotContain("JOIN", condition, StringComparison.Ordinal);
        Assert.DoesNotContain("CustomerId", condition, StringComparison.Ordinal);
        Assert.True(
            Buffers(after) * 4 < Buffers(before),
            $"{Buffers(before)} buffers when the index is handed every trigram of the pattern, {Buffers(after)} when it is handed its pieces");
    }

    /// <summary>Whatever the pattern, the statement hands back the rows the one before #11214 did, in its order, and the tool's reply
    /// carries the same rows.</summary>
    [Fact]
    public async Task EveryPattern_AnswersWithTheRowsTheWholePatternMatchedBefore()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, data, admin, tracker) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = data;
        await using var _a = admin;

        var answers = new Dictionary<string, List<(string Database, long QueryId)>>();
        foreach (var pattern in Patterns)
        {
            var oracle = await OracleKeysAsync(admin, pattern, 20, ct);
            Assert.Equal(oracle, await StatementKeysAsync(admin, pattern, 20, ct));
            Assert.Equal(oracle, await ToolKeysAsync(data, tracker, pattern, 20, ct));
            answers[pattern] = oracle;
        }

        /* What the answers are, so the comparisons are not seven empty lists. */
        Assert.Empty(answers[LongNoMatch]);
        Assert.Equal([("db_3", 123L)], answers[LongMatch]);
        Assert.Empty(answers[RarePieceOnly]);
        Assert.Empty(answers[KeywordsOnly]);
        Assert.Equal(20, answers[ShortCommon].Count);
        Assert.Equal([("db_1", 900001L)], answers[Metacharacters]);
        Assert.Empty(answers["zzqx 100% sure_thing -- not here"]);
    }

    /// <summary>A pattern with no piece to hand the index is today's statement, and so is one the pieces cannot narrow.</summary>
    [Fact]
    public void APatternWithNoPiece_KeepsTheStatementAsItWas()
    {
        foreach (var pattern in new[] { KeywordsOnly, ShortCommon, "SELECT * FROM dbo.t WHERE a = 1", string.Empty })
        {
            var (sql, pieces) = DarlingMcpFindQueriesByTextTools.QueryStoreStatementFor(pattern);
            Assert.Empty(pieces);
            Assert.Equal(DarlingMcpFindQueriesByTextTools.QueryStoreSql, sql);
        }

        /* One word as long as the pattern is the whole pattern: a second test of it would add nothing. */
        Assert.Empty(DarlingMcpFindQueriesByTextTools.IndexPieces("OrdersCustomerRegionCreatedStatus"));
        Assert.Equal(["Customer3000"], DarlingMcpFindQueriesByTextTools.IndexPieces("dbo.Customer3000 --   select *"));
        Assert.Equal(["customer3000", "Orders4999"], DarlingMcpFindQueriesByTextTools.IndexPieces("FROM dbo.Orders4999 JOIN dbo.customer3000, ORDERS4999"));
    }
}
