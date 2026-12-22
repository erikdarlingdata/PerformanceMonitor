/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.DarlingWebNamedTokenTests;

namespace Darling.Tests;

/// <summary>
/// #12276: the web's <c>get_pg_blocking_tree</c> rebuilds the blocking trees of one stored capture. Seeded on a scratch store through
/// the real web pipeline: one server holds a four-deep chain, a three-wide fan-out and a two-pid cycle in one capture, another
/// holds a pair, one collector ran and stored nothing, one never ran. A seat scoped to one server's tag reads that server's tree and
/// is refused the other's.
/// </summary>
/* #1776 own-store: this class creates and drops its own scratch database. */
public sealed class PgBlockingTreeWebReadLiveTests
{
    private const int TreeServerId = 51;
    private const string TreeServer = "pgtree-finance";
    private const int OtherServerId = 52;
    private const string OtherServer = "pgtree-operations";
    private const int QuietServerId = 53;
    private const string QuietServer = "pgtree-quiet";
    private const string NeverRanServer = "pgtree-never-ran";
    private const int PurgedServerId = 55;
    private const string PurgedServer = "pgtree-purged";
    private const int ClearedServerId = 56;
    private const string ClearedServer = "pgtree-cleared";

    /// <summary>A 17-digit backend id: odd, past 2^53, so a JSON number would round it onto a neighbouring backend (#2548).</summary>
    private const long RootBackendId = 17_000_000_000_000_001L;

    [Fact]
    public async Task OneCapture_GivesEveryRoot_WithDepth_ACycleNode_AndTheBackendIdAsAString()
    {
        await RunAsync(async (server, cookie, capturedAt) =>
        {
            var answer = await ReadAsync(server, cookie, TreeServer, capturedAt);
            Assert.Equal("tree", answer.GetProperty("status").GetString());
            Assert.False(answer.GetProperty("truncated").GetBoolean());

            var roots = answer.GetProperty("roots").EnumerateArray().ToArray();
            Assert.Equal(new[] { 100, 200, 300 }, roots.Select(r => r.GetProperty("pid").GetInt32()).ToArray());

            /* The chain is four sessions deep: 100 blocks 101, which blocks 102, which blocks 103. */
            var chain = roots[0];
            Assert.Equal("session", chain.GetProperty("kind").GetString());
            var depth = 1;
            for (var node = chain; node.GetProperty("children").GetArrayLength() > 0; depth++)
                node = Assert.Single(node.GetProperty("children").EnumerateArray());
            Assert.Equal(4, depth);

            /* A string, whole: the number form would be rounded onto another backend. */
            Assert.Equal(JsonValueKind.String, chain.GetProperty("backend_id").ValueKind);
            Assert.Equal("17000000000000001", chain.GetProperty("backend_id").GetString());
            Assert.Equal("idle in transaction", chain.GetProperty("state").GetString());
            Assert.Equal("select 100", chain.GetProperty("query").GetString());

            var first = chain.GetProperty("children")[0];
            Assert.Equal(101, first.GetProperty("pid").GetInt32());
            Assert.Equal("Lock: relation", first.GetProperty("wait_event").GetString());
            Assert.Equal(1500, first.GetProperty("wait_age_ms").GetInt64());

            var fan = roots[1];
            Assert.Equal(new[] { 201, 202, 203 }, fan.GetProperty("children").EnumerateArray().Select(c => c.GetProperty("pid").GetInt32()).ToArray());

            /* The two pids that block each other are one node that lists them, with nothing walked into. */
            var cycle = roots[2];
            Assert.Equal("cycle", cycle.GetProperty("kind").GetString());
            Assert.Equal(new[] { 300, 301 }, cycle.GetProperty("members").EnumerateArray().Select(m => m.GetProperty("pid").GetInt32()).ToArray());
            Assert.Equal(0, cycle.GetProperty("children").GetArrayLength());
        });
    }

    [Fact]
    public async Task EveryNode_SaysItsLockWasNotCaptured()
    {
        await RunAsync(async (server, cookie, capturedAt) =>
        {
            var answer = await ReadAsync(server, cookie, TreeServer, capturedAt);
            var nodes = 0;
            void Walk(JsonElement node)
            {
                nodes++;
                var lockInfo = node.GetProperty("lock");
                Assert.Equal("not_captured", lockInfo.GetProperty("status").GetString());
                Assert.Equal(JsonValueKind.Null, lockInfo.GetProperty("type").ValueKind);
                Assert.Equal(JsonValueKind.Null, lockInfo.GetProperty("mode").ValueKind);
                Assert.Equal(JsonValueKind.Null, lockInfo.GetProperty("relation").ValueKind);
                foreach (var child in node.GetProperty("children").EnumerateArray()) Walk(child);
                if (node.TryGetProperty("members", out var members))
                    foreach (var member in members.EnumerateArray()) Walk(member);
            }

            foreach (var root in answer.GetProperty("roots").EnumerateArray()) Walk(root);
            Assert.Equal(4 + 4 + 1 + 2, nodes);
        });
    }

    /* #12276 (V391): a stored lock comes back as captured with its type, mode, relation name and oid, and a row with none of it, which is what
       every row from before the rung is, stays not captured. Before the rung every node said not_captured whatever was stored. */
    [Fact]
    public async Task AStoredWaitedForLock_IsCaptured_WithTheNameOrTheOidOnly_AndARowWithoutOneIsNotCaptured()
    {
        await RunAsync(async (server, cookie, capturedAt) =>
        {
            var answer = await ReadAsync(server, cookie, OtherServer, capturedAt);
            var root = Assert.Single(answer.GetProperty("roots").EnumerateArray());
            var byPid = root.GetProperty("children").EnumerateArray().ToDictionary(c => c.GetProperty("pid").GetInt32());
            Assert.Equal(new[] { 901, 902, 903, 904 }, byPid.Keys.OrderBy(p => p).ToArray());

            var named = byPid[902].GetProperty("lock");
            Assert.Equal("captured", named.GetProperty("status").GetString());
            Assert.Equal("relation", named.GetProperty("type").GetString());
            Assert.Equal("AccessShareLock", named.GetProperty("mode").GetString());
            Assert.Equal("orders", named.GetProperty("relation").GetString());
            Assert.Equal(16401, named.GetProperty("relation_oid").GetInt64());

            var oidOnly = byPid[903].GetProperty("lock");
            Assert.Equal("captured", oidOnly.GetProperty("status").GetString());
            Assert.Equal(JsonValueKind.Null, oidOnly.GetProperty("relation").ValueKind);
            Assert.Equal(16777, oidOnly.GetProperty("relation_oid").GetInt64());

            var transaction = byPid[904].GetProperty("lock");
            Assert.Equal("captured", transaction.GetProperty("status").GetString());
            Assert.Equal("transactionid", transaction.GetProperty("type").GetString());
            Assert.Equal(JsonValueKind.Null, transaction.GetProperty("relation_oid").ValueKind);

            Assert.Equal("not_captured", byPid[901].GetProperty("lock").GetProperty("status").GetString());
            /* The root only blocks: it has no waited-for lock of its own on the stored pair. */
            Assert.Equal("not_captured", root.GetProperty("lock").GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task ACollectorRunThatStoredNothing_IsEmpty_AndNoRunNearTheTime_IsUnavailable()
    {
        await RunAsync(async (server, cookie, capturedAt) =>
        {
            /* The run is logged five seconds after the capture time, so a read of that minute finds it. */
            var quiet = await ReadAsync(server, cookie, QuietServer, capturedAt.AddMinutes(1));
            Assert.Equal("empty", quiet.GetProperty("status").GetString());
            Assert.Equal(0, quiet.GetProperty("roots").GetArrayLength());

            var neverRan = await ReadAsync(server, cookie, NeverRanServer, capturedAt);
            Assert.Equal("unavailable", neverRan.GetProperty("status").GetString());
            Assert.Equal(JsonValueKind.Null, neverRan.GetProperty("captured_at").ValueKind);

            /* Ten minutes after the capture the collector's newest run is outside the five-minute bar: nothing is known then. */
            var stale = await ReadAsync(server, cookie, TreeServer, capturedAt.AddMinutes(10));
            Assert.Equal("unavailable", stale.GetProperty("status").GetString());

            /* Two minutes after it the capture still answers. */
            var near = await ReadAsync(server, cookie, TreeServer, capturedAt.AddMinutes(2));
            Assert.Equal("tree", near.GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task ARunWhoseRowsArePurged_IsUnavailable_AndALaterEmptyRunBeatsAnOlderCapture()
    {
        await RunAsync(async (server, cookie, capturedAt) =>
        {
            /* The run stored rows but its edges are gone: never an all-clear (#12309). */
            var purged = await ReadAsync(server, cookie, PurgedServer, capturedAt.AddMinutes(1));
            Assert.Equal("unavailable", purged.GetProperty("status").GetString());
            Assert.Contains("no longer stored", purged.GetProperty("message").GetString());
            Assert.Equal(0, purged.GetProperty("roots").GetArrayLength());

            /* A capture, then a later run that stored nothing: blocking had cleared by then. */
            var cleared = await ReadAsync(server, cookie, ClearedServer, capturedAt.AddMinutes(2));
            Assert.Equal("empty", cleared.GetProperty("status").GetString());
            Assert.Equal(0, cleared.GetProperty("roots").GetArrayLength());

            /* Read at a time before that later run, the older capture still answers. */
            var before = await ReadAsync(server, cookie, ClearedServer, capturedAt.AddSeconds(30));
            Assert.Equal("tree", before.GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task AScopedSeat_ReadsItsOwnServersTree_AndIsRefusedAnothers()
    {
        await RunAsync(async (server, cookie, capturedAt) =>
        {
            var scopedCookie = await SignIn(server, ReaderToken);
            var own = await Get(server, scopedCookie, TreeServer, capturedAt);
            Assert.Equal(StatusCodes.Status200OK, own.Status);

            var denied = await Get(server, scopedCookie, OtherServer, capturedAt);
            Assert.Equal(StatusCodes.Status403Forbidden, denied.Status);
            Assert.DoesNotContain("900", denied.Body, StringComparison.Ordinal);

            /* The same read by an unscoped seat sees the other server's pair. */
            var unscoped = await ReadAsync(server, cookie, OtherServer, capturedAt);
            Assert.Equal(900, unscoped.GetProperty("roots")[0].GetProperty("pid").GetInt32());
        }, scoped: true);
    }

    private static async Task<(int Status, string Body)> Get(Microsoft.AspNetCore.TestHost.TestServer server, string cookie, string serverName, DateTime capturedAt)
    {
        var path = "/api/read/get_pg_blocking_tree?server=" + serverName + "&captured_at=" + Uri.EscapeDataString(capturedAt.ToString("o"));
        var (context, body) = await Send(server, HttpMethods.Get, path, cookie);
        return (context.Response.StatusCode, body);
    }

    private static async Task<JsonElement> ReadAsync(Microsoft.AspNetCore.TestHost.TestServer server, string cookie, string serverName, DateTime capturedAt)
    {
        var (status, body) = await Get(server, cookie, serverName, capturedAt);
        Assert.Equal(StatusCodes.Status200OK, status);
        using var doc = JsonDocument.Parse(body);
        return doc.RootElement.Clone();
    }

    private static async Task RunAsync(
        Func<Microsoft.AspNetCore.TestHost.TestServer, string, DateTime, Task> body, bool scoped = false)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the PostgreSQL blocking tree test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var settings = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var postgres = NpgsqlDataSource.Create(settings.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);

        await DarlingMcpTestData.RegisterServerAsync(connection, TreeServerId, TreeServer, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, OtherServer, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, QuietServerId, QuietServer, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 54, NeverRanServer, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, PurgedServerId, PurgedServer, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ClearedServerId, ClearedServer, ct);

        var capturedAt = DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-20));

        /* (blocked, blocking): a chain of four, a fan-out of three, and a pair that block each other. */
        var pairs = new (int Blocked, int Blocking)[]
        {
            (101, 100), (102, 101), (103, 102),
            (201, 200), (202, 200), (203, 200),
            (300, 301), (301, 300),
        };
        foreach (var (blocked, blocking) in pairs)
            await SeedEdgeAsync(connection, ct, TreeServerId, TreeServer, capturedAt, blocked, blocking);
        await SeedEdgeAsync(connection, ct, OtherServerId, OtherServer, capturedAt, 901, 900);
        /* #12276 (V391): the other server's waiters carry the lock the collector read. 902 waits on a table of the connected database,
           903 on a table of another database (the oid and no name), 904 on a transaction id (a type and a mode and no relation). */
        await SeedEdgeAsync(connection, ct, OtherServerId, OtherServer, capturedAt, 902, 900, "relation", "AccessShareLock", 16401, "orders");
        await SeedEdgeAsync(connection, ct, OtherServerId, OtherServer, capturedAt, 903, 900, "relation", "RowExclusiveLock", 16777, null);
        await SeedEdgeAsync(connection, ct, OtherServerId, OtherServer, capturedAt, 904, 900, "transactionid", "ShareLock", null, null);

        /* Each collector run is logged after its capture, as the worker does. */
        await SeedRunAsync(connection, ct, TreeServerId, TreeServer, capturedAt.AddSeconds(5), pairs.Length);
        await SeedRunAsync(connection, ct, OtherServerId, OtherServer, capturedAt.AddSeconds(5), 4);
        await SeedRunAsync(connection, ct, QuietServerId, QuietServer, capturedAt.AddSeconds(5), 0);

        /* A run that stored rows whose edges are gone (a purge), and a capture followed a minute later by a run that stored nothing. */
        await SeedRunAsync(connection, ct, PurgedServerId, PurgedServer, capturedAt.AddSeconds(5), 3);
        await SeedEdgeAsync(connection, ct, ClearedServerId, ClearedServer, capturedAt, 701, 700);
        await SeedRunAsync(connection, ct, ClearedServerId, ClearedServer, capturedAt.AddSeconds(5), 1);
        await SeedRunAsync(connection, ct, ClearedServerId, ClearedServer, capturedAt.AddSeconds(65), 0);

        async Task<int> AddTag(string name, int serverId)
        {
            await using var command = connection.CreateCommand();
            command.CommandText = """
                WITH tag AS (INSERT INTO server_tags (name, parent_id) VALUES ($1, NULL) RETURNING id)
                INSERT INTO server_tag_map (server_id, tag_id) SELECT $2, id FROM tag RETURNING tag_id
                """;
            command.Parameters.AddWithValue(name);
            command.Parameters.AddWithValue(serverId);
            return (int)(await command.ExecuteScalarAsync(ct))!;
        }

        var finance = await AddTag("PgTreeFinance", TreeServerId);
        await AddTag("PgTreeOperations", OtherServerId);

        var admission = new ReadAdmission(TimeProvider.System, TimeSpan.Zero, null);
        using var server = await BuildServer(
            scoped ? SetFor(ScopedEntry("finance", ReaderToken, finance)) : null, dataSource: postgres, readAdmission: admission);
        var cookie = await SignIn(server, SharedToken);
        await body(server, cookie, capturedAt);
    }

    private static Task SeedRunAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, int rows) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
              VALUES ($1, $2, $3, 'pg_blocking', $4, 12, 'SUCCESS', $5)",
            CollectionIdGenerator.Next(), serverId, serverName, at, rows);

    private static Task SeedEdgeAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, int blockedPid, int blockingPid,
        string? lockType = null, string? lockMode = null, long? relationOid = null, string? relationName = null) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_blocking_edges
    (collection_id, collection_time, server_id, server_name, blocked_backend_id, blocked_pid, blocking_backend_id, blocking_pid,
     database_name, blocked_username, blocked_application_name, blocked_client_addr, blocked_state, blocked_wait_event_type,
     blocked_wait_event, blocked_query, blocked_xact_duration_ms, blocked_query_duration_ms, blocking_username,
     blocking_application_name, blocking_client_addr, blocking_state, blocking_wait_event_type, blocking_wait_event,
     blocking_query, blocking_xact_duration_ms, blocking_query_duration_ms, blocked_pid_count,
     blocking_is_idle_in_transaction, query_text_may_be_truncated,
     blocked_lock_type, blocked_lock_mode, blocked_lock_relation_oid, blocked_lock_relation_name)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'appdb', 'user1', 'app', '10.0.0.1', 'active', 'Lock', 'relation', $9,
        100, 1500, 'user2', 'app', '10.0.0.2', 'idle in transaction', NULL, NULL, $10, 200, 200, 1, TRUE, FALSE,
        $11, $12, $13, $14)",
            CollectionIdGenerator.Next(), at, serverId, serverName,
            blockedPid * 1000L + 1, blockedPid,
            blockingPid == 100 ? RootBackendId : blockingPid * 1000L + 1, blockingPid,
            "select " + blockedPid, "select " + blockingPid, lockType, lockMode, relationOid, relationName);
}
