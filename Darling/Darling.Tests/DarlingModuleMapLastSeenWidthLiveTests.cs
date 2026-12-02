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
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10228: the module map refresh writes a handle only when the map needs it. A handle whose names match the stored row and whose
/// newest time is no more than <see cref="DarlingModuleMap.LastSeenWidth"/> past the stored <c>last_seen</c> keeps its row untouched
/// (the same ctid and xmin), a name change or a time past the width writes, and a newest time behind the stored one never writes.
/// A refresh that loses a race to a concurrent writer of the same row applies the same rule in its update arm.
/// The module CTE of the raw routes widens its <c>last_seen</c> bound by the same width, so a handle seen inside the window never
/// drops out for a stamp that has not caught up. Every fact runs the real statements against a live store, on a fixed anchor and an
/// explicit clock, so none reads the wall clock.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingModuleMapLastSeenWidthLiveTests
{
    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the module map's last_seen width pins (each mints its own scratch database).";

    private const string Server = "modmap-width";

    private static readonly DateTime Anchor = new(2026, 1, 10, 12, 0, 0, DateTimeKind.Unspecified);

    private static readonly TimeSpan Width = DarlingModuleMap.LastSeenWidth;

    private static long s_collectionId = 9_000_000L;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task RunLiveAsync(Func<NpgsqlConnection, CancellationToken, Task> body) =>
        RunLiveAsync((connection, _, ct) => body(connection, ct));

    /// <summary>The body also gets the scratch database's connection string (password included), for a fact that opens more connections.</summary>
    private static async Task RunLiveAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await DarlingModuleMap.EnsureTableAsync(connection, null, ct));
        var bodySucceeded = false;
        try
        {
            await body(connection, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    private static async Task InsertProcAsync(NpgsqlConnection c, DateTime t, string sqlHandle, string objectName, CancellationToken ct,
        string? databaseName = "TestDb", string? schemaName = "dbo")
    {
        await using var cmd = new NpgsqlCommand(
            @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle)
VALUES ($1,$2,1,$3,$4,$5,$6,$7)", c);
        cmd.Parameters.AddWithValue(Interlocked.Increment(ref s_collectionId));
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = t });
        cmd.Parameters.AddWithValue(Server);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)databaseName ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)schemaName ?? DBNull.Value });
        cmd.Parameters.AddWithValue(objectName);
        cmd.Parameters.AddWithValue(sqlHandle);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        var value = await cmd.ExecuteScalarAsync(ct);
        return value is DBNull ? null : value;
    }

    private static async Task ExecAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One map row's physical identity: ctid and xmin. A row that was rewritten has a new tuple (a new ctid and a new xmin);
    /// a row an <c>ON CONFLICT</c> arm only locked keeps its ctid and xmin but gets an xmax, which this reports too.</summary>
    private static async Task<string?> TupleAsync(NpgsqlConnection c, string sqlHandle, CancellationToken ct) =>
        (string?)await ScalarAsync(c, $"SELECT ctid::text || '/' || xmin::text || '/' || xmax::text FROM collect.module_map WHERE server_name = '{Server}' AND sql_handle = '{sqlHandle}'", ct);

    /// <summary>One map row's version: ctid and xmin, which a row an <c>ON CONFLICT</c> arm only locks keeps (the lock sets xmax) and a
    /// row it rewrites does not.</summary>
    private static async Task<string?> VersionAsync(NpgsqlConnection c, string sqlHandle, CancellationToken ct) =>
        (string?)await ScalarAsync(c, $"SELECT ctid::text || '/' || xmin::text FROM collect.module_map WHERE server_name = '{Server}' AND sql_handle = '{sqlHandle}'", ct);

    private static async Task<DateTime?> LastSeenAsync(NpgsqlConnection c, string sqlHandle, CancellationToken ct) =>
        (DateTime?)await ScalarAsync(c, $"SELECT last_seen FROM collect.module_map WHERE server_name = '{Server}' AND sql_handle = '{sqlHandle}'", ct);

    private static async Task<string?> NamesAsync(NpgsqlConnection c, string sqlHandle, CancellationToken ct) =>
        (string?)await ScalarAsync(c, $"SELECT coalesce(database_name, '~') || '|' || coalesce(schema_name, '~') || '|' || coalesce(object_name, '~') FROM collect.module_map WHERE server_name = '{Server}' AND sql_handle = '{sqlHandle}'", ct);

    /// <summary>Runs the since statement as it is, from <paramref name="since"/>, and returns the map rows it wrote and the distinct
    /// handles it read.</summary>
    private static async Task<(int Written, int HandlesRead)> RunStatementAsync(NpgsqlConnection c, DateTime since, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(DarlingModuleMap.RefreshSinceSql, c);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = since });
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt32(0), reader.GetInt32(2));
    }

    [Fact]
    public async Task ASecondRefreshInsideTheWidth_WritesNothing_AndEveryRowKeepsItsCtidAndXmin()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await InsertProcAsync(connection, Anchor, "0xW_A", "alpha", ct);
            await InsertProcAsync(connection, Anchor, "0xW_B", "beta", ct);
            Assert.Equal((2, 2), await RunStatementAsync(connection, Anchor.AddHours(-1), ct));
            var tupleA = await TupleAsync(connection, "0xW_A", ct);
            var tupleB = await TupleAsync(connection, "0xW_B", ct);

            /* Both handles are seen again 15 and 45 minutes later under the same names. Every refresh reads them (two handles read) and
               none writes: the stamp is inside the width, so the rows keep their tuples and their last_seen. */
            await InsertProcAsync(connection, Anchor.AddMinutes(15), "0xW_A", "alpha", ct);
            await InsertProcAsync(connection, Anchor.AddMinutes(15), "0xW_B", "beta", ct);
            Assert.Equal((0, 2), await RunStatementAsync(connection, Anchor, ct));
            await InsertProcAsync(connection, Anchor.AddMinutes(45), "0xW_A", "alpha", ct);
            await InsertProcAsync(connection, Anchor.AddMinutes(45), "0xW_B", "beta", ct);
            Assert.Equal((0, 2), await RunStatementAsync(connection, Anchor.AddMinutes(30), ct));

            Assert.Equal(tupleA, await TupleAsync(connection, "0xW_A", ct));
            Assert.Equal(tupleB, await TupleAsync(connection, "0xW_B", ct));
            Assert.Equal(Anchor, await LastSeenAsync(connection, "0xW_A", ct));
            Assert.Equal(Anchor, await LastSeenAsync(connection, "0xW_B", ct));
        });
    }

    [Fact]
    public async Task AHandleSeenExactlyTheWidthPastItsStamp_IsLeftAlone_AndOneSecondLater_IsStamped()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await InsertProcAsync(connection, Anchor, "0xW_EDGE", "edge", ct);
            await InsertProcAsync(connection, Anchor, "0xW_OTHER", "other", ct);
            Assert.Equal((2, 2), await RunStatementAsync(connection, Anchor.AddHours(-1), ct));
            var edge0 = await TupleAsync(connection, "0xW_EDGE", ct);
            var other0 = await TupleAsync(connection, "0xW_OTHER", ct);

            /* Exactly the width past the stamp is not more than the width: no write. */
            await InsertProcAsync(connection, Anchor + Width, "0xW_EDGE", "edge", ct);
            Assert.Equal((0, 1), await RunStatementAsync(connection, Anchor + Width, ct));
            Assert.Equal(edge0, await TupleAsync(connection, "0xW_EDGE", ct));
            Assert.Equal(Anchor, await LastSeenAsync(connection, "0xW_EDGE", ct));

            /* A second past it writes that handle alone, and its last_seen moves. */
            var past = Anchor + Width + TimeSpan.FromSeconds(1);
            await InsertProcAsync(connection, past, "0xW_EDGE", "edge", ct);
            Assert.Equal((1, 1), await RunStatementAsync(connection, past, ct));
            Assert.NotEqual(edge0, await TupleAsync(connection, "0xW_EDGE", ct));
            Assert.Equal(other0, await TupleAsync(connection, "0xW_OTHER", ct));
            Assert.Equal(past, await LastSeenAsync(connection, "0xW_EDGE", ct));
            Assert.Equal(Anchor, await LastSeenAsync(connection, "0xW_OTHER", ct));
        });
    }

    [Fact]
    public async Task ANameChangeInsideTheWidth_StillWrites_ForEachNameColumn()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            var first = Anchor;
            var second = Anchor.AddMinutes(15);
            Assert.True(second - first < Width);

            await InsertProcAsync(connection, first, "0xW_DB", "proc", ct, databaseName: "Db1");
            await InsertProcAsync(connection, first, "0xW_SCHEMA", "proc", ct, schemaName: "s1");
            await InsertProcAsync(connection, first, "0xW_OBJECT", "proc_old", ct);
            await InsertProcAsync(connection, first, "0xW_NULLED", "proc", ct, databaseName: null);
            await InsertProcAsync(connection, first, "0xW_SAME", "proc", ct);
            Assert.Equal((5, 5), await RunStatementAsync(connection, first.AddHours(-1), ct));
            var same0 = await TupleAsync(connection, "0xW_SAME", ct);

            /* One name column differs on each handle (a NULL against a name counts as a difference); the fifth is seen again unchanged. */
            await InsertProcAsync(connection, second, "0xW_DB", "proc", ct, databaseName: "Db2");
            await InsertProcAsync(connection, second, "0xW_SCHEMA", "proc", ct, schemaName: "s2");
            await InsertProcAsync(connection, second, "0xW_OBJECT", "proc_new", ct);
            await InsertProcAsync(connection, second, "0xW_NULLED", "proc", ct, databaseName: "Db3");
            await InsertProcAsync(connection, second, "0xW_SAME", "proc", ct);
            Assert.Equal((4, 5), await RunStatementAsync(connection, first, ct));

            Assert.Equal("Db2|dbo|proc", await NamesAsync(connection, "0xW_DB", ct));
            Assert.Equal("TestDb|s2|proc", await NamesAsync(connection, "0xW_SCHEMA", ct));
            Assert.Equal("TestDb|dbo|proc_new", await NamesAsync(connection, "0xW_OBJECT", ct));
            Assert.Equal("Db3|dbo|proc", await NamesAsync(connection, "0xW_NULLED", ct));
            foreach (var handle in new[] { "0xW_DB", "0xW_SCHEMA", "0xW_OBJECT", "0xW_NULLED" })
            {
                Assert.Equal(second, await LastSeenAsync(connection, handle, ct));
            }

            Assert.Equal(same0, await TupleAsync(connection, "0xW_SAME", ct));
            Assert.Equal(first, await LastSeenAsync(connection, "0xW_SAME", ct));
        });
    }

    [Fact]
    public async Task ANewestTimeBehindTheStoredOne_NeverWrites_AndASameTimeNameChange_Lands()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await InsertProcAsync(connection, Anchor.AddMinutes(30), "0xW_STALE", "fresh", ct);
            Assert.Equal((1, 1), await RunStatementAsync(connection, Anchor, ct));
            var tuple0 = await TupleAsync(connection, "0xW_STALE", ct);

            /* The newer source row ages out and only an older one, under another name, is left: a stale run cannot replace the fresher row,
               and it does not lock it either (the filter drops it before the insert). */
            await ExecAsync(connection, "DELETE FROM collect.procedure_stats", ct);
            await InsertProcAsync(connection, Anchor.AddMinutes(10), "0xW_STALE", "older", ct);
            Assert.Equal((0, 1), await RunStatementAsync(connection, Anchor, ct));
            Assert.Equal(tuple0, await TupleAsync(connection, "0xW_STALE", ct));
            Assert.Equal("TestDb|dbo|fresh", await NamesAsync(connection, "0xW_STALE", ct));

            /* A different name stamped at the same time as the stored row lands (the comparison against the stored time is >=). */
            await InsertProcAsync(connection, Anchor.AddMinutes(30), "0xW_STALE", "renamed_same_time", ct);
            Assert.Equal((1, 1), await RunStatementAsync(connection, Anchor, ct));
            Assert.Equal("TestDb|dbo|renamed_same_time", await NamesAsync(connection, "0xW_STALE", ct));
            Assert.Equal(Anchor.AddMinutes(30), await LastSeenAsync(connection, "0xW_STALE", ct));
        });
    }

    [Fact]
    public async Task AMapRowWithNoLastSeen_IsStampedByTheNextRefresh()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await ExecAsync(connection, $"INSERT INTO collect.module_map (server_name, sql_handle, database_name, schema_name, object_name, last_seen) VALUES ('{Server}', '0xW_NULLSEEN', 'TestDb', 'dbo', 'unstamped', NULL)", ct);
            await InsertProcAsync(connection, Anchor, "0xW_NULLSEEN", "unstamped", ct);
            Assert.Equal((1, 1), await RunStatementAsync(connection, Anchor, ct));
            Assert.Equal(Anchor, await LastSeenAsync(connection, "0xW_NULLSEEN", ct));

            /* Stamped now, so the next unchanged read inside the width leaves it. */
            await InsertProcAsync(connection, Anchor.AddMinutes(15), "0xW_NULLSEEN", "unstamped", ct);
            Assert.Equal((0, 1), await RunStatementAsync(connection, Anchor, ct));
        });
    }

    /// <summary>Returns once backend <paramref name="pid"/> waits on another transaction (a lock on a transaction id that is not granted),
    /// which is where an insert that meets an uncommitted row of the same key stops. It polls a state, not a time: the loop leaves the
    /// moment the state holds, and a refresh that ends first fails the fact because the interleave did not land.</summary>
    private static async Task WaitUntilWaitingOnATransactionAsync(NpgsqlConnection c, int pid, Task refresh, CancellationToken ct)
    {
        for (var attempt = 0; attempt < 2400; attempt++)
        {
            if (refresh.IsCompleted)
            {
                await refresh;
                Assert.Fail("the second refresh ended while the first transaction was still open, so its insert never met an uncommitted row");
            }

            if ((bool)(await ScalarAsync(c, $"SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = {pid} AND locktype = 'transactionid' AND NOT granted)", ct))!)
            {
                return;
            }

            await Task.Delay(25, ct);
        }

        Assert.Fail("the second refresh never waited on the open transaction");
    }

    [Fact]
    public async Task ARefreshThatLosesARaceOverSameNameHandlesInsideTheWidth_LeavesTheWinnersRowsAlone_AndStillStampsAHandlePastIt()
    {
        await RunLiveAsync(async (connection, connectionString, ct) =>
        {
            /* The interleave is held, not timed. The first refresh runs in a transaction that stays open, so its three rows are
               uncommitted. The second refresh starts after that: its statement snapshot cannot see them, its stored-row probe finds
               nothing and passes every handle, and each of its inserts then meets the first refresh's row of the same key and waits on
               that transaction. Once the first transaction commits, the inserts conflict with rows the probe never saw, so only the update
               arm's own test decides. The second refresh read a newer time for each handle: two inside the width under the same names,
               which the arm must leave alone, and one past the width, which it must stamp. */
            const string SameOne = "0xC_SAME_1";
            const string SameTwo = "0xC_SAME_2";
            const string Past = "0xC_PAST";
            await InsertProcAsync(connection, Anchor, SameOne, "same_one", ct);
            await InsertProcAsync(connection, Anchor, SameTwo, "same_two", ct);
            await InsertProcAsync(connection, Anchor, Past, "past", ct);

            await using var holder = new NpgsqlConnection(connectionString);
            await holder.OpenAsync(ct);
            await using var holderTransaction = await holder.BeginTransactionAsync(ct);
            await using var second = new NpgsqlConnection(connectionString);
            await second.OpenAsync(ct);
            Task<(int Written, int HandlesRead)>? secondRefresh = null;
            try
            {
                Assert.Equal((3, 3), await RunStatementAsync(holder, Anchor.AddHours(-1), ct));
                var sameOneWon = await VersionAsync(holder, SameOne, ct);
                var sameTwoWon = await VersionAsync(holder, SameTwo, ct);
                var pastWon = await VersionAsync(holder, Past, ct);

                var inside = Anchor.AddMinutes(5);
                var beyond = Anchor + Width + TimeSpan.FromMinutes(1);
                Assert.True(inside - Anchor <= Width && beyond - Anchor > Width);
                await InsertProcAsync(connection, inside, SameOne, "same_one", ct);
                await InsertProcAsync(connection, inside, SameTwo, "same_two", ct);
                await InsertProcAsync(connection, beyond, Past, "past", ct);

                var pid = (int)(await ScalarAsync(second, "SELECT pg_backend_pid()", ct))!;
                secondRefresh = RunStatementAsync(second, Anchor.AddHours(-1), ct);
                await WaitUntilWaitingOnATransactionAsync(connection, pid, secondRefresh, ct);
                await holderTransaction.CommitAsync(ct);
                var (written, handlesRead) = await secondRefresh;

                /* The losing refresh left both same-name rows as the winner wrote them: the same ctid and xmin, the winner's stamp. */
                Assert.Equal(sameOneWon, await VersionAsync(connection, SameOne, ct));
                Assert.Equal(sameTwoWon, await VersionAsync(connection, SameTwo, ct));
                Assert.Equal(Anchor, await LastSeenAsync(connection, SameOne, ct));
                Assert.Equal(Anchor, await LastSeenAsync(connection, SameTwo, ct));

                /* The handle past the width is stamped, once: a new version of the row carrying the newer time, and the one row written. */
                Assert.NotEqual(pastWon, await VersionAsync(connection, Past, ct));
                Assert.Equal(beyond, await LastSeenAsync(connection, Past, ct));
                Assert.Equal((1, 3), (written, handlesRead));
            }
            finally
            {
                await holderTransaction.DisposeAsync();
                if (secondRefresh is not null)
                {
                    try
                    {
                        await secondRefresh;
                    }
                    catch (Exception)
                    {
                        /* the fact already failed on its own assertion; a refresh cut short by the rollback adds nothing */
                    }
                }
            }
        });
    }

    /// <summary>The refresh statement as it was before #10228, kept only as the baseline the equivalence fact compares against: its
    /// change test includes <c>last_seen</c>, so a handle seen again is rewritten on every refresh. It reads and writes the
    /// <c>oracle</c> schema's copy of the map, the same procedure_stats rows, and an upper time bound that stands in for the clock.</summary>
    private const string BaselineRefreshSql = @"WITH src AS (
    SELECT server_name, sql_handle, database_name, schema_name, object_name, max(collection_time) AS collection_time
    FROM collect.procedure_stats
    WHERE collection_time >= $1 AND collection_time <= $2 AND sql_handle IS NOT NULL AND sql_handle <> ''
    GROUP BY server_name, sql_handle, database_name, schema_name, object_name
),
up AS (
    INSERT INTO oracle.module_map (server_name, sql_handle, database_name, schema_name, object_name, last_seen)
    SELECT n.server_name, n.sql_handle, n.database_name, n.schema_name, n.object_name, n.collection_time
    FROM (
        SELECT DISTINCT ON (server_name, sql_handle) server_name, sql_handle, database_name, schema_name, object_name, collection_time
        FROM src
        ORDER BY server_name, sql_handle, collection_time DESC
    ) AS n
    WHERE NOT EXISTS (
        SELECT 1 FROM oracle.module_map AS m
        WHERE m.server_name = n.server_name AND m.sql_handle = n.sql_handle
          AND (m.database_name, m.schema_name, m.object_name, m.last_seen)
              IS NOT DISTINCT FROM (n.database_name, n.schema_name, n.object_name, n.collection_time)
    )
    ORDER BY n.server_name, n.sql_handle
    ON CONFLICT (server_name, sql_handle) DO UPDATE SET
        database_name = EXCLUDED.database_name, schema_name = EXCLUDED.schema_name, object_name = EXCLUDED.object_name, last_seen = EXCLUDED.last_seen
    WHERE (module_map.last_seen IS NULL OR EXCLUDED.last_seen >= module_map.last_seen)
      AND (module_map.database_name, module_map.schema_name, module_map.object_name, module_map.last_seen)
          IS DISTINCT FROM (EXCLUDED.database_name, EXCLUDED.schema_name, EXCLUDED.object_name, EXCLUDED.last_seen)
    RETURNING 1
),
st AS (
    INSERT INTO oracle.module_map_state (id, refreshed_through, refreshed_at)
    SELECT 1, max(collection_time), max(collection_time) FROM src HAVING max(collection_time) IS NOT NULL
    ON CONFLICT (id) DO UPDATE SET refreshed_through = GREATEST(module_map_state.refreshed_through, EXCLUDED.refreshed_through), refreshed_at = EXCLUDED.refreshed_at
    RETURNING refreshed_through
)
SELECT (SELECT count(*) FROM up)::integer, (SELECT refreshed_through FROM st)";

    private static async Task<int> RefreshBaselineAsync(NpgsqlConnection c, DateTime tick, CancellationToken ct)
    {
        DateTime? watermark = null;
        await using (var read = new NpgsqlCommand("SELECT refreshed_through FROM oracle.module_map_state WHERE id = 1", c))
        {
            var value = await read.ExecuteScalarAsync(ct);
            watermark = value is DateTime w ? DateTime.SpecifyKind(w, DateTimeKind.Unspecified) : null;
        }

        var since = DarlingModuleMap.SinceFor(watermark, tick);
        await using var cmd = new NpgsqlCommand(BaselineRefreshSql, c);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = since });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = tick });
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return reader.GetInt32(0);
    }

    private static async Task<List<(string Handle, string? Name)>> HandlesAsync(NpgsqlConnection c, string sql, DateTime start, DateTime end, DateTime floor, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor });
        var rows = new List<(string, string?)>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
        }

        return rows;
    }

    [Fact]
    public async Task TheModuleCte_KeepsEveryHandleTheBaselineKeeps_AndAddsOnlyHandlesLastSeenJustBeforeTheWindow()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            /* Attribution at the window edge. A fleet of handles, each active every 15 minutes up to its own last collection and for its
               own span, is refreshed on every tick with the statement as it is, and again with the baseline statement into an oracle copy of
               the map. The window opens at `start`. Each handle's last collection sits at an offset around the start (a multiple of the
               tick), and the spans differ, so the stored last_seen of the branch map trails the real one by every phase of the width. */
            await ExecAsync(connection, "CREATE SCHEMA oracle", ct);
            await ExecAsync(connection, DarlingModuleMap.CreateTableSql.Replace("collect.module_map", "oracle.module_map", StringComparison.Ordinal), ct);
            await ExecAsync(connection, DarlingModuleMap.CreateStateTableSql.Replace("collect.module_map_state", "oracle.module_map_state", StringComparison.Ordinal), ct);

            var start = Anchor.AddHours(10);
            var end = start.AddHours(4);
            int[] lastOffsetsMinutes = [-180, -120, -75, -60, -45, -30, -15, 0, 15, 30, 60, 90, 120];
            int[] spansMinutes = [60, 120, 180, 240, 300];
            var fleet = new List<(string Handle, DateTime Last, DateTime First)>();
            foreach (var offset in lastOffsetsMinutes)
            {
                foreach (var span in spansMinutes)
                {
                    var last = start.AddMinutes(offset);
                    fleet.Add(($"0xE_{offset + 1000}_{span}", last, last.AddMinutes(-span)));
                }
            }

            var firstTick = fleet.Min(f => f.First);
            var lastTick = fleet.Max(f => f.Last);
            var baselineWrites = 0;
            var branchWrites = 0;
            for (var tick = firstTick; tick <= lastTick; tick = tick.AddMinutes(15))
            {
                foreach (var (handle, last, first) in fleet)
                {
                    if (tick >= first && tick <= last)
                    {
                        await InsertProcAsync(connection, tick, handle, "mod_" + handle, ct);
                    }
                }

                branchWrites += await DarlingModuleMap.RefreshRecentAsync(connection, null, tick.AddMinutes(1), ct);
                baselineWrites += await RefreshBaselineAsync(connection, tick, ct);
            }

            /* The baseline rewrites every active handle on every refresh; the statement as it is writes each about once per width. */
            Assert.True(branchWrites < baselineWrites, $"the statement should write fewer rows than the baseline over the same refreshes, it wrote {branchWrites} against {baselineWrites}");

            var branchSql = new StringBuilder();
            ComposeCompiler.AppendMapFirstModuleCte(branchSql, "$1", "$2", "$3", null, null);
            branchSql.Append("SELECT sql_handle, object_name FROM m ORDER BY sql_handle");
            const string BaselineReaderSql = "SELECT sql_handle, object_name FROM oracle.module_map WHERE last_seen >= $1 AND $2 = $2 AND $3 = $3 ORDER BY sql_handle";
            const string UnwidenedReaderSql = "SELECT sql_handle, object_name FROM collect.module_map WHERE last_seen >= $1 AND $2 = $2 AND $3 = $3 ORDER BY sql_handle";
            const string TruthSql = "SELECT DISTINCT sql_handle, 'mod_' || sql_handle FROM collect.procedure_stats WHERE collection_time >= $1 AND collection_time <= $2 AND $3 = $3 ORDER BY sql_handle";

            var baseline = await HandlesAsync(connection, BaselineReaderSql, start, end, start, ct);
            var truth = await HandlesAsync(connection, TruthSql, start, end, start, ct);
            var branch = await HandlesAsync(connection, branchSql.ToString(), start, end, start, ct);
            var unwidened = await HandlesAsync(connection, UnwidenedReaderSql, start, end, start, ct);

            /* The baseline reader, over its map, keeps exactly the handles with a procedure_stats row in the window. */
            Assert.Equal(truth.Select(h => h.Handle), baseline.Select(h => h.Handle));
            Assert.NotEmpty(truth);

            /* The statement as it is, with the widened reader, keeps every one of them, under the same name. */
            Assert.Empty(baseline.Except(branch));

            /* The only handles it adds are those whose last collection is inside the width before the window opens. */
            var justBefore = fleet.Where(f => f.Last < start && f.Last >= start - Width).Select(f => f.Handle).ToHashSet(StringComparer.Ordinal);
            var added = branch.Except(baseline).Select(h => h.Handle).ToList();
            Assert.All(added, handle => Assert.Contains(handle, justBefore));

            /* Without the widening the stamp that has not caught up drops a handle that is in the window: the failure the widening prevents. */
            Assert.NotEmpty(baseline.Except(unwidened));
        });
    }
}
