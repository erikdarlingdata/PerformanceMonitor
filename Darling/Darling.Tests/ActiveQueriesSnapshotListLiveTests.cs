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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6302: get_active_queries lists the snapshots in a window (<c>snapshots_only</c>) and reads one snapshot's rows
/// (<c>collection_time</c>), which the web's Active Queries picker is built on. The row read caps ROWS, so a busy window's page can
/// hold two captures and hide the rest; the list groups in SQL under the same population (the WAITFOR trim, database, blocking_only and
/// wait_type filters), so a capture it names holds exactly the rows the table then shows. The seed has four captures: three rows, two
/// rows, one row plus an idle WAITFOR shell, and a capture holding only a WAITFOR shell (trimmed, so never listed). The captures
/// carry microseconds, which the picked time must match exactly. Skips without <c>DARLING_TEST_PG</c>, like its siblings.
/// </summary>
[Collection("live-postgres")]
public sealed class ActiveQueriesSnapshotListLiveTests
{
    private const string ServerName = "darling-active-queries-snapshot-list-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string DbA = "SnapDbA";
    private const string DbB = "SnapDbB";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement.Clone();

    [Fact]
    public async Task TheList_IsNewestFirst_CountsTheTrimmedPopulation_AndTheCapCutsSnapshotsNotRows()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live active-queries snapshot list test.");
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            var end = await SeedAsync(cs!, ct);
            var start = end.AddHours(-1);

            var list = await DarlingSessionReader.GetActiveQuerySnapshotsAsync(postgres, ServerId, start, end, 100, DatabaseFilter.All, false, null, ct);
            // Captures 1 to 3, newest first; capture 4 holds only a WAITFOR shell and is not a snapshot; capture 3's shell is not a row.
            Assert.Equal(new long[] { 1, 2, 3 }, list.Snapshots.Select(s => s.RowCount).ToArray());
            Assert.Equal(list.Snapshots.OrderByDescending(s => s.CollectionTime).Select(s => s.CollectionTime), list.Snapshots.Select(s => s.CollectionTime));
            Assert.Equal(3, list.SnapshotCount);

            // The cap is on snapshots, and the count above it is the whole population's.
            var capped = await DarlingSessionReader.GetActiveQuerySnapshotsAsync(postgres, ServerId, start, end, 2, DatabaseFilter.All, false, null, ct);
            Assert.Equal(2, capped.Snapshots.Count);
            Assert.Equal(3, capped.SnapshotCount);
            Assert.Equal(list.Snapshots[0].CollectionTime, capped.Snapshots[0].CollectionTime);

            // The row read's own cap does hide captures: 3 rows of the newest two captures leave the oldest unnamed, which is why the list exists.
            var rowPage = await DarlingSessionReader.GetActiveQueriesAsync(postgres, ServerId, start, end, 3, DatabaseFilter.All, false, null, ct);
            Assert.Equal(2, rowPage.Rows.Select(r => r.CollectionTime).Distinct().Count());

            // The filters ride the list: one database, one wait, blocking_only.
            var inB = await DarlingSessionReader.GetActiveQuerySnapshotsAsync(postgres, ServerId, start, end, 100, DatabaseFilter.One(DbB), false, null, ct);
            Assert.Equal(new long[] { 1, 1 }, inB.Snapshots.Select(s => s.RowCount).ToArray());
            var waiting = await DarlingSessionReader.GetActiveQuerySnapshotsAsync(postgres, ServerId, start, end, 100, DatabaseFilter.All, false, "lck_m_s", ct);
            Assert.Single(waiting.Snapshots);
            Assert.Equal(1, waiting.Snapshots[0].RowCount);
            var blocking = await DarlingSessionReader.GetActiveQuerySnapshotsAsync(postgres, ServerId, start, end, 100, DatabaseFilter.All, true, null, ct);
            Assert.Single(blocking.Snapshots);
            Assert.Equal(2, blocking.Snapshots[0].RowCount); // the victim and its head blocker
            var nothing = await DarlingSessionReader.GetActiveQuerySnapshotsAsync(postgres, ServerId, start, end, 100, DatabaseFilter.One("NoSuchDb"), false, null, ct);
            Assert.Empty(nothing.Snapshots);
            Assert.Equal(0, nothing.SnapshotCount);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task TheTool_ListsSnapshots_AndAListedTimeReadsExactlyThatSnapshotsRows()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live active-queries snapshot list test.");
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(cs!, ct);

            var list = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, snapshots_only: true, cancellationToken: ct));
            var snapshots = list.GetProperty("snapshots").EnumerateArray().ToArray();
            Assert.Equal(3, snapshots.Length);
            Assert.Equal(3, list.GetProperty("total_snapshot_times").GetInt64());
            Assert.False(list.GetProperty("truncated").GetBoolean());
            Assert.False(list.TryGetProperty("queries", out _));

            // The cap truncates the list, and says so.
            var cut = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, limit: 2, snapshots_only: true, cancellationToken: ct));
            Assert.Equal(2, cut.GetProperty("snapshots").GetArrayLength());
            Assert.True(cut.GetProperty("truncated").GetBoolean());

            // Each listed time, sent back as it was read, returns that snapshot's rows and no other's (the seed's microseconds must match).
            foreach (var snapshot in snapshots)
            {
                var at = snapshot.GetProperty("collection_time").GetString()!;
                var rows = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, collection_time: at, cancellationToken: ct));
                var queries = rows.GetProperty("queries").EnumerateArray().ToArray();
                Assert.Equal(snapshot.GetProperty("row_count").GetInt64(), queries.Length);
                Assert.All(queries, q => Assert.Equal(at, q.GetProperty("collection_time").GetString()));
                Assert.Equal(at, rows.GetProperty("collection_time").GetString());
            }

            // The filters still apply inside one snapshot.
            var newestWithTwoRows = snapshots[1].GetProperty("collection_time").GetString()!;
            var inB = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, database_name: DbB, collection_time: newestWithTwoRows, cancellationToken: ct));
            Assert.Equal(1, inB.GetProperty("queries").GetArrayLength());

            // A time no capture has, an unparseable one, and both inputs at once.
            var miss = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, collection_time: "2001-01-01T00:00:00.0000000", cancellationToken: ct));
            Assert.Equal("empty", miss.GetProperty("status").GetString());
            var bad = await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, collection_time: "yesterday", cancellationToken: ct);
            Assert.True(McpHelpers.IsRefusalEnvelope(bad));
            Assert.Contains("\"parameter\":\"collection_time\"", bad, StringComparison.Ordinal);
            var both = await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, collection_time: newestWithTwoRows, snapshots_only: true, cancellationToken: ct);
            Assert.True(McpHelpers.IsRefusalEnvelope(both));
            Assert.Contains("\"parameter\":\"snapshots_only\"", both, StringComparison.Ordinal);

            // Neither input: the page the tool always returned, every row of the window, with no snapshot echo.
            var plain = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, cancellationToken: ct));
            Assert.Equal(6, plain.GetProperty("queries").GetArrayLength());
            Assert.False(plain.TryGetProperty("collection_time", out _));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#12805: with <c>related</c>, a lock wait answers its head blockers and a CPU wait every query of the window by CPU.</summary>
    [Fact]
    public async Task RelatedWaitDrillDown_AnswersHeadBlockersForALock_AndEveryQueryByCpuForABriefWait()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live active-queries snapshot list test.");
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(cs!, ct);
            await using (var update = postgres.CreateCommand(
                $"UPDATE collect.query_snapshots SET cpu_time_ms = 9000 WHERE server_id = {ServerId} AND session_id = 54; " +
                $"UPDATE collect.query_snapshots SET requested_memory_mb = 64 WHERE server_id = {ServerId} AND session_id = 91;"))
            {
                await update.ExecuteNonQueryAsync(ct);
            }

            var locks = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, wait_type: "LCK_M_S", related: true, cancellationToken: ct));
            Assert.Equal("head_blockers", locks.GetProperty("wait_view").GetProperty("kind").GetString());
            var head = Assert.Single(locks.GetProperty("queries").EnumerateArray().ToArray());
            Assert.Equal(91, head.GetProperty("session_id").GetInt32());
            Assert.Equal(1, head.GetProperty("blocked_session_count").GetInt32());
            Assert.Equal("Head SPID 91 blocking 1 session", head.GetProperty("blocking_path").GetString());
            Assert.Equal(64, head.GetProperty("requested_memory_mb").GetDouble());
            Assert.False(head.TryGetProperty("blocker_not_shown", out var notShown) && notShown.ValueKind != JsonValueKind.Null);

            // #13459: the filter narrows the waiters. Their head is in the other database.
            var filtered = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, database_name: DbA, wait_type: "LCK_M_S", related: true, cancellationToken: ct));
            var otherHead = Assert.Single(filtered.GetProperty("queries").EnumerateArray().ToArray());
            Assert.Equal((91, DbB), (otherHead.GetProperty("session_id").GetInt32(), otherHead.GetProperty("database_name").GetString()));

            var cpu = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, wait_type: "SOS_SCHEDULER_YIELD", related: true, cancellationToken: ct));
            var view = cpu.GetProperty("wait_view");
            Assert.Equal("related", view.GetProperty("kind").GetString());
            Assert.Equal("cpu_time_ms", view.GetProperty("sorted_by").GetString());
            var queries = cpu.GetProperty("queries").EnumerateArray().ToArray();
            Assert.Equal(6, queries.Length);
            Assert.Equal(54, queries[0].GetProperty("session_id").GetInt32());

            // Without related the reply is the plain wait filter's: no view, no drill-down columns.
            var plain = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, wait_type: "LCK_M_S", cancellationToken: ct));
            Assert.False(plain.TryGetProperty("wait_view", out _));
            Assert.False(plain.GetProperty("queries")[0].TryGetProperty("blocked_session_count", out _));

            // #13856: a lock wait that no session blocks has no head, and the view says that its rows are the waiters.
            await using (var update = postgres.CreateCommand(
                $"UPDATE collect.query_snapshots SET wait_type = 'LCK_M_IX', blocking_session_id = 0 WHERE server_id = {ServerId} AND session_id = 54"))
            {
                await update.ExecuteNonQueryAsync(ct);
            }

            var unchained = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, wait_type: "LCK_M_IX", related: true, cancellationToken: ct));
            Assert.Equal("waiters", unchained.GetProperty("wait_view").GetProperty("kind").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#13459: two requests of one session keep their own grants, the head of a lock chain is the session that runs nothing rather than the
    /// blocked one below it, and the highest rows of a range past the cap are the ones kept.</summary>
    [Fact]
    public async Task RelatedWaitDrillDown_ReadsTwoRequestsOfASession_AHeadWithoutARequest_AndTheHighestRowsPastTheCap()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live active-queries snapshot list test.");
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(cs!, ct);
            await SeedBusyRangeAsync(postgres, ct);

            var cpu = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, wait_type: "SOS_SCHEDULER_YIELD", related: true, limit: 2, cancellationToken: ct));
            var top = cpu.GetProperty("queries").EnumerateArray().ToArray();
            Assert.Equal(new[] { (60, 90000L, 10d), (60, 80000L, 20d) },
                top.Select(q => (q.GetProperty("session_id").GetInt32(), q.GetProperty("cpu_time_ms").GetInt64(), q.GetProperty("requested_memory_mb").GetDouble())));
            Assert.Contains("1,000", cpu.GetProperty("wait_view").GetProperty("description").GetString(), StringComparison.Ordinal);

            var locks = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, wait_type: "LCK_M_X", related: true, cancellationToken: ct));
            var head = Assert.Single(locks.GetProperty("queries").EnumerateArray().ToArray());
            Assert.Equal(63, head.GetProperty("session_id").GetInt32());
            Assert.Equal("no running request", head.GetProperty("status").GetString());
            Assert.Equal(1, head.GetProperty("blocked_session_count").GetInt32());

            // The filters narrow the waiters: the chain is not found from a database that has none.
            var elsewhere = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, database_name: DbA, wait_type: "LCK_M_X", related: true, cancellationToken: ct));
            Assert.False(elsewhere.TryGetProperty("queries", out _));

            // 600 more snapshots with one waiter that nobody blocks: the chain's snapshot has two and is read, the oldest of the others are not.
            Assert.False(locks.GetProperty("truncated").GetBoolean());
            await using (var update = postgres.CreateCommand(
                $"UPDATE collect.query_snapshots SET wait_type = 'LCK_M_X' WHERE server_id = {ServerId} AND session_id BETWEEN 1001 AND 1600; " +
                $"UPDATE collect.query_snapshots SET wait_type = 'LCK_M_X', blocking_session_id = 63 WHERE server_id = {ServerId} AND session_id = 60;"))
            {
                await update.ExecuteNonQueryAsync(ct);
            }

            var cut = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, wait_type: "LCK_M_X", related: true, cancellationToken: ct));
            Assert.Equal(63, Assert.Single(cut.GetProperty("queries").EnumerateArray().ToArray()).GetProperty("session_id").GetInt32());
            Assert.True(cut.GetProperty("truncated").GetBoolean());

            // #13662: two waiters that block each other have no head. The page holds both, so only the snapshots left out of the chains make it truncated.
            await using (var cycle = postgres.CreateCommand(
                $"UPDATE collect.query_snapshots SET wait_type = NULL, blocking_session_id = 0 WHERE server_id = {ServerId} AND session_id = 60; " +
                $"UPDATE collect.query_snapshots SET wait_type = 'LCK_M_X', blocking_session_id = 123 - session_id WHERE server_id = {ServerId} AND session_id IN (61, 62); " +
                $"UPDATE collect.query_snapshots SET wait_type = 'WRITELOG' WHERE server_id = {ServerId} AND session_id BETWEEN 1601 AND 1700;"))
            {
                await cycle.ExecuteNonQueryAsync(ct);
            }

            var waiters = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, blocking_only: true, wait_type: "LCK_M_X", related: true, cancellationToken: ct));
            Assert.Equal((2, 2), (waiters.GetProperty("snapshots_returned").GetInt32(), waiters.GetProperty("total_snapshots").GetInt32()));
            Assert.True(waiters.GetProperty("truncated").GetBoolean());
            Assert.Contains("101 were left out", waiters.GetProperty("wait_view").GetProperty("description").GetString(), StringComparison.Ordinal);

            // #13662: a page cut to its size names wait_type only when a row left out waits on a type that opens a page of its own rows.
            async Task<string> CutNoteAsync() => Parse(await DarlingMcpSessionTools.GetActiveQueries(
                postgres, ServerName, wait_type: "SOS_SCHEDULER_YIELD", related: true, limit: 1000, cancellationToken: ct)).GetProperty("budget_note").GetString()!;
            Assert.DoesNotContain("wait_type", await CutNoteAsync(), StringComparison.Ordinal);
            await using (var network = postgres.CreateCommand(
                $"UPDATE collect.query_snapshots SET wait_type = 'ASYNC_NETWORK_IO' WHERE server_id = {ServerId} AND session_id = 1700; " +
                $"UPDATE collect.query_snapshots SET cpu_time_ms = 11 WHERE server_id = {ServerId} AND session_id BETWEEN 1001 AND 1900 AND session_id <> 1700"))
            {
                await network.ExecuteNonQueryAsync(ct);
            }

            Assert.Contains("wait_type", await CutNoteAsync(), StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #13459: 1,100 cheap requests, one a second, over the newest 20 minutes, and one snapshot 30 minutes ago. In it session 60 has two requests
    /// with a grant of their own and the highest CPU, 61 waits for 62, and 62 waits for 63, which has no request there.
    /// </summary>
    private static async Task SeedBusyRangeAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        await using var seed = postgres.CreateCommand($"""
            INSERT INTO collect.query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id, wait_type, cpu_time_ms, request_id, requested_memory_mb, program_name)
            SELECT 134590000 + n, date_trunc('second', now() AT TIME ZONE 'UTC') - make_interval(secs => 60 + n), {ServerId}, '{ServerName}', 1000 + n, 'AppDb', 'SELECT 1', 'running', 0, NULL, 10, 0, 1, 'Orders.Api'
            FROM generate_series(1, 1100) AS n
            UNION ALL
            SELECT 134595000 + v.id, date_trunc('second', now() AT TIME ZONE 'UTC') - INTERVAL '30 minutes', {ServerId}, '{ServerName}', v.session_id, 'AppDb', 'SELECT 1', 'running', v.blocker, v.wait, v.cpu, v.request_id, v.grant_mb, 'Orders.Api'
            FROM (VALUES (1, 60, 0, NULL, 90000, 0, 10), (2, 60, 0, NULL, 80000, 1, 20), (3, 61, 62, 'LCK_M_X', 5, 0, 0), (4, 62, 63, 'LCK_M_S', 5, 0, 0)) AS v (id, session_id, blocker, wait, cpu, request_id, grant_mb)
            """);
        await seed.ExecuteNonQueryAsync(ct);
    }

    /// <summary>#6860: the snapshots form names a display-named server by its display name (#6179), not its connection key, in the
    /// answer's <c>server</c>, in both empty sentences and in the not_collected sentence, as the row-list form does.</summary>
    [Fact]
    public async Task ADisplayNamedServer_IsAnsweredByItsDisplayName_NotItsConnectionKey()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live active-queries snapshot list test.");
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(cs!, ct);
            await using (var connection = new NpgsqlConnection(cs))
            {
                await connection.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET display_name = 'Orders Primary' WHERE server_id = $1", ServerId);
                await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_snapshots", DateTime.UtcNow.AddHours(-25), DateTime.UtcNow, ct);
            }

            var list = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, snapshots_only: true, cancellationToken: ct));
            Assert.Equal("Orders Primary", list.GetProperty("server").GetString());
            Assert.DoesNotContain(ServerName, list.GetRawText(), StringComparison.Ordinal);

            var filtered = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, "Orders Primary", database_name: "no_such_db", snapshots_only: true, cancellationToken: ct));
            Assert.Equal("empty", filtered.GetProperty("status").GetString());
            Assert.Contains("Orders Primary", filtered.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.DoesNotContain(ServerName, filtered.GetRawText(), StringComparison.Ordinal);

            var miss = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, collection_time: "2001-01-01T00:00:00.0000000", cancellationToken: ct));
            Assert.Contains("Orders Primary", miss.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.DoesNotContain(ServerName, miss.GetRawText(), StringComparison.Ordinal);

            await using (var connection = new NpgsqlConnection(cs))
            {
                await connection.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM collect.query_snapshots WHERE server_id = {ServerId}");
                await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);
            }

            var unmet = Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, snapshots_only: true, cancellationToken: ct));
            Assert.Equal("not_collected", unmet.GetProperty("status").GetString());
            Assert.Contains("Orders Primary", unmet.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.DoesNotContain(ServerName, unmet.GetRawText(), StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// Four captures at 5, 4, 3 and 2 minutes before now, each with 123456 microseconds. 1: sessions 51 (A, a victim of 91), 91 (B, its head
    /// blocker) and 52 (A). 2: 53 (A) and 54 (B). 3: 55 (A) and an idle WAITFOR shell (A). 4: a WAITFOR shell alone. 51 waits on LCK_M_S.
    /// </summary>
    /// <summary>
    /// #13703: on an Azure SQL Database server the newest capture's run could not read one database. The list and the snapshot say so for that
    /// database and for no filter, and not for a database that was read.
    /// </summary>
    [Fact]
    public async Task ASnapshotThatDidNotReadAPickedDatabase_SaysSo_AndIsNotEmpty()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live active-queries snapshot list test.");
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            /* The capture 3 minutes ago holds two rows of DbA. The one after it, which holds a WAITFOR alone, goes. */
            var end = await SeedAsync(cs!, ct);
            using (var connection = new NpgsqlConnection(cs))
            {
                await connection.OpenAsync(ct);
                await DarlingMcpTestData.ExecAsync(connection, ct, $"UPDATE collect.servers SET sql_engine_edition = 5 WHERE server_id = {ServerId}");
                await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM collect.query_snapshots WHERE server_id = {ServerId} AND session_id = 57");
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message) VALUES ($1, $2, $3, 'query_snapshots', $4, 20000, 'SUCCESS', 2, $5)",
                    CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(end.AddMinutes(-2.5)),
                    EnumeratedCollectorDriver.BuildPartialFailureNote(1, 2, [DbB], "timeout")!);
            }

            async Task<JsonElement> ListAsync(string? database) =>
                Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, database_name: database, snapshots_only: true, cancellationToken: ct));
            var all = await ListAsync(null);
            Assert.Contains("1 of 2", all.GetProperty("snapshot_incomplete").GetString(), StringComparison.Ordinal);
            var newest = all.GetProperty("snapshots")[0].GetProperty("collection_time").GetString()!;
            var failed = await ListAsync(DbB);
            Assert.Contains(DbB, failed.GetProperty("snapshot_incomplete").GetString(), StringComparison.Ordinal);
            Assert.NotEqual(newest, failed.GetProperty("snapshots")[0].GetProperty("collection_time").GetString());
            Assert.False((await ListAsync(DbA)).TryGetProperty("snapshot_incomplete", out _));

            async Task<JsonElement> RowsAsync(string? database, string at) =>
                Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, database_name: database, collection_time: at, cancellationToken: ct));
            var notRead = await RowsAsync(DbB, newest);
            Assert.Equal("unavailable", notRead.GetProperty("status").GetString());
            Assert.Contains(DbB, notRead.GetProperty("hints").GetProperty("snapshot_incomplete").GetString(), StringComparison.Ordinal);
            Assert.True((await RowsAsync(null, newest)).TryGetProperty("snapshot_incomplete", out _));
            Assert.False((await RowsAsync(DbA, newest)).TryGetProperty("snapshot_incomplete", out _));
            var older = failed.GetProperty("snapshots")[0].GetProperty("collection_time").GetString()!;
            Assert.False((await RowsAsync(DbB, older)).TryGetProperty("snapshot_incomplete", out _));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #13720: every run of the range failed for one database of an Azure SQL Database server, so nobody knows whether something ran there. One
    /// run that did read it makes the answer empty again, and it still names the database.
    /// </summary>
    [Fact]
    public async Task ARangeInWhichNoRunReadThePickedDatabase_IsUnavailable_AndOneRunThatDidMakesItEmpty()
    {
        const string missed = "SnapDbMissed";
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live active-queries snapshot list test.");
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            var end = await SeedAsync(cs!, ct);
            using var connection = new NpgsqlConnection(cs);
            await connection.OpenAsync(ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, $"UPDATE collect.servers SET sql_engine_edition = 5 WHERE server_id = {ServerId}");
            async Task LogAsync(double minutesAgo, string? note) =>
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message) VALUES ($1, $2, $3, 'query_snapshots', $4, 1000, 'SUCCESS', 1, $5)",
                    CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(end.AddMinutes(-minutesAgo)), (object?)note ?? DBNull.Value);
            foreach (var minutesAgo in new[] { 4.9, 3.9, 2.9 })
                await LogAsync(minutesAgo, EnumeratedCollectorDriver.BuildPartialFailureNote(1, 3, [missed], "timeout"));

            async Task<JsonElement> AskAsync(string? database, bool list = false, string? wait = null, bool related = false) =>
                Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, database_name: database, wait_type: wait, snapshots_only: list, related: related, cancellationToken: ct));
            static string? Incomplete(JsonElement answer) =>
                (answer.TryGetProperty("hints", out var hints) ? hints : answer).TryGetProperty("snapshot_incomplete", out var text) ? text.GetString() : null;

            foreach (var list in new[] { false, true })
            {
                var none = await AskAsync(missed, list);
                Assert.Equal("unavailable", none.GetProperty("status").GetString());
                Assert.Contains(missed, Incomplete(none), StringComparison.Ordinal);
                Assert.Contains(missed, none.GetProperty("message").GetString(), StringComparison.Ordinal);
            }

            Assert.Null(Incomplete(await AskAsync(DbA)));
            var rows = await AskAsync(null);
            Assert.True(rows.GetProperty("queries").GetArrayLength() > 0);
            Assert.Contains("3 of 3", Incomplete(rows), StringComparison.Ordinal);

            /* The newest capture is now one that missed the database: the run that read it still decides. */
            await LogAsync(3.4, null);
            await LogAsync(1, EnumeratedCollectorDriver.BuildPartialFailureNote(1, 3, [missed], "timeout"));
            foreach (var list in new[] { false, true })
            {
                var some = await AskAsync(missed, list);
                Assert.Equal("empty", some.GetProperty("status").GetString());
                Assert.Contains("4 of 5", Incomplete(some), StringComparison.Ordinal);
            }

            var filtered = await AskAsync(missed);
            Assert.True(filtered.GetProperty("hints").TryGetProperty("window_truncated", out _));
            var drill = await AskAsync(null, wait: "ASYNC_NETWORK_IO", related: true);
            Assert.Equal("empty", drill.GetProperty("status").GetString());
            Assert.Contains("4 of 5", Incomplete(drill), StringComparison.Ordinal);

            await DarlingMcpTestData.ExecAsync(connection, ct, $"UPDATE collect.servers SET sql_engine_edition = 3 WHERE server_id = {ServerId}");
            Assert.Null(Incomplete(await AskAsync(missed)));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task<DateTime> SeedAsync(string cs, CancellationToken ct)
    {
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var micro = TimeSpan.FromTicks(1234560);
        var sessions = new (int Minutes, int Session, string Db, int Blocker, string Text)[]
        {
            (5, 51, DbA, 91, "SELECT 51"), (5, 91, DbB, 0, "SELECT 91"), (5, 52, DbA, 0, "SELECT 52"),
            (4, 53, DbA, 0, "SELECT 53"), (4, 54, DbB, 0, "SELECT 54"),
            (3, 55, DbA, 0, "SELECT 55"), (3, 56, DbA, 0, "WAITFOR DELAY '00:10'"),
            (2, 57, DbA, 0, "WAITFOR DELAY '00:10'"),
        };
        foreach (var s in sessions)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, elapsed_time_formatted, query_text, status, blocking_session_id, wait_type, wait_time_ms, cpu_time_ms, total_elapsed_time_ms, reads, writes, logical_reads, granted_query_memory_gb, transaction_isolation_level, dop, parallel_worker_count, login_name, host_name, program_name, open_transaction_count, request_id)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddMinutes(-s.Minutes)).Add(micro), ServerId, ServerName, s.Session, s.Db, "00 00:00:05.000",
                s.Text, "running", s.Blocker, s.Blocker > 0 ? "LCK_M_S" : null, s.Blocker > 0 ? 500L : 0L,
                1000L, 1000L, 100L, 0L, 2000L, 0.5m, "Read Committed", 1, 0, "sa", "APP01", "SSMS", 1, 0);
        }

        return end;
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM collect.query_snapshots WHERE server_id = {ServerId}; DELETE FROM collect.collection_log WHERE server_id = {ServerId}; DELETE FROM collect.servers WHERE server_id = {ServerId};",
            connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
