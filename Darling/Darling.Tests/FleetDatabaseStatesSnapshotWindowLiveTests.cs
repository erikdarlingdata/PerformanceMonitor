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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11968: the fleet database-state snapshot statement (<see cref="DarlingIdentityCapacityReader.FleetSnapshotSql"/>) reads only the chunks of
/// <c>database_states</c> inside its window. A column compared with a subquery that correlates on the lateral's server id gives the planner nothing
/// to exclude a chunk by, so without the plain window bound beside it every compressed chunk of a long history was read. Equal rows do not catch a
/// dropped bound, so the plan is read: EXPLAIN (ANALYZE) with the parameters bound and a custom plan, and every scan of a chunk older than the
/// window must be absent or never executed. Gated on DARLING_TEST_PG with TimescaleDB.
/// </summary>
/* #1776 own-store: these facts mint their own scratch database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class FleetDatabaseStatesSnapshotWindowLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11968 snapshot window tests.";

    private const int WithRecent = 9301;
    private const int OnlyOld = 9302;
    private const int AlsoRecent = 9303;

    [Fact]
    public async Task TheSnapshotStatement_ReadsNoChunkOlderThanItsWindow_WhenTheOldChunksAreCompressed()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(!await DatabaseStatesOldChunks.PrepareAsync(connection, ct), "These tests need TimescaleDB.");
        var now = LiveClock.Now();
        var start = now - CurrentDatabaseScope.SnapshotHorizon;
        await DatabaseStatesOldChunks.SeedAndCompressAsync(connection, [WithRecent, OnlyOld, AlsoRecent], now, true, ct);
        await DatabaseStatesOldChunks.SeedRecentAsync(connection, [WithRecent, AlsoRecent], now, ct);

        var ids = new[] { WithRecent, OnlyOld, AlsoRecent };
        var executed = await ExecutedChunkRelationsAsync(connection, ids, start, now, ct);
        var old = await DatabaseStatesOldChunks.RelationsOlderThanAsync(connection, start, ct);

        Assert.NotEmpty(old);
        /* The check is not vacuous: the chunks of the window are read. */
        Assert.True(executed.Count > 0, "the plan read no chunk of the window");
        Assert.Empty(executed.Intersect(old));
    }

    [Fact]
    public async Task TheSnapshotStatement_ReturnsTheNewestSnapshotInTheWindow_OfEveryServerThatHasOne_WithOldCompressedChunksPresent()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(!await DatabaseStatesOldChunks.PrepareAsync(connection, ct), "These tests need TimescaleDB.");
        var now = LiveClock.Now();
        var start = now - CurrentDatabaseScope.SnapshotHorizon;
        await DatabaseStatesOldChunks.SeedAndCompressAsync(connection, [WithRecent, OnlyOld, AlsoRecent], now, true, ct);
        await DatabaseStatesOldChunks.SeedRecentAsync(connection, [WithRecent, AlsoRecent], now, ct);

        var fleet = new List<(int Server, string Database, DateTime At, string State)>();
        await using (var command = new NpgsqlCommand(DarlingIdentityCapacityReader.FleetSnapshotSql, connection))
        {
            Bind(command, [WithRecent, OnlyOld, AlsoRecent], start, now);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                fleet.Add((reader.GetInt32(0), reader.GetString(1), reader.GetDateTime(2), reader.GetString(3)));
            }
        }

        /* What each server's own read gives: the databases of the newest snapshot inside the window. */
        var expected = new List<(int Server, string Database, DateTime At, string State)>();
        foreach (var id in new[] { WithRecent, OnlyOld, AlsoRecent })
        {
            await using var command = new NpgsqlCommand(
                "SELECT server_id, database_name, collection_time, state_desc FROM database_states WHERE server_id = $1 AND collection_time = "
                + "(SELECT MAX(collection_time) FROM database_states WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3)", connection);
            command.Parameters.AddWithValue(id);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, now);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                expected.Add((reader.GetInt32(0), reader.GetString(1), reader.GetDateTime(2), reader.GetString(3)));
            }
        }

        Assert.NotEmpty(expected);
        Assert.DoesNotContain(fleet, r => r.Server == OnlyOld);
        Assert.Equal(expected.OrderBy(r => r.Server).ThenBy(r => r.Database), fleet.OrderBy(r => r.Server).ThenBy(r => r.Database));
    }

    private static void Bind(NpgsqlCommand command, int[] ids, DateTime start, DateTime end)
    {
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = ids });
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
    }

    /// <summary>
    /// The relations an EXPLAIN (ANALYZE) of the statement scanned at least once. The parameters are bound and the plan is a custom one, so a chunk the
    /// window excludes is absent from it. A generic plan the cache can switch to after five runs would name the old chunks and exclude them at run time
    /// (never executed), which this read, counting only executed scans, would pass as well.
    /// </summary>
    private static async Task<HashSet<string>> ExecutedChunkRelationsAsync(NpgsqlConnection connection, int[] ids, DateTime start, DateTime end, CancellationToken ct)
    {
        await using (var mode = new NpgsqlCommand("SET plan_cache_mode = force_custom_plan", connection))
        {
            await mode.ExecuteNonQueryAsync(ct);
        }

        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + DarlingIdentityCapacityReader.FleetSnapshotSql, connection) { CommandTimeout = 300 };
        Bind(command, ids, start, end);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        using var plan = JsonDocument.Parse(reader.GetString(0));
        var executed = new HashSet<string>(StringComparer.Ordinal);
        Walk(plan.RootElement);
        return executed;

        void Walk(JsonElement element)
        {
            switch (element.ValueKind)
            {
                case JsonValueKind.Object:
                    if (element.TryGetProperty("Relation Name", out var name) && name.GetString() is { } relation
                        && element.TryGetProperty("Actual Loops", out var loops) && loops.GetDouble() > 0)
                    {
                        executed.Add(relation);
                    }

                    foreach (var property in element.EnumerateObject())
                    {
                        Walk(property.Value);
                    }

                    break;
                case JsonValueKind.Array:
                    foreach (var item in element.EnumerateArray())
                    {
                        Walk(item);
                    }

                    break;
            }
        }
    }
}

/// <summary>Seeds <c>database_states</c> history older than a window and compresses it, for the fleet snapshot statement's tests (#11968).</summary>
internal static class DatabaseStatesOldChunks
{
    /// <summary>The days back, from <c>now</c>, each seeded old snapshot sits: spread over several weeks so the history spans several chunks.</summary>
    private static readonly int[] OldDaysBack = [60, 53, 46, 39, 32, 25, 18, 11, 9];

    /// <summary>TimescaleDB on and the tables as hypertables, before any row is written. False where the cluster has no TimescaleDB.</summary>
    internal static async Task<bool> PrepareAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        if (!await TimescaleSupport.TryEnableAsync(connection, null, ct))
        {
            return false;
        }

        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        foreach (var sql in new[] { "SELECT _timescaledb_functions.stop_background_workers()", "SET TIME ZONE 'UTC'" })
        {
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync(ct);
        }

        return true;
    }

    /// <summary>Snapshots of two databases per server for every <see cref="OldDaysBack"/> day, then every chunk older than the horizon compressed.</summary>
    internal static async Task SeedAndCompressAsync(NpgsqlConnection connection, int[] ids, DateTime now, bool compress, CancellationToken ct)
    {
        foreach (var server in ids)
        {
            foreach (var days in OldDaysBack)
            {
                foreach (var (database, databaseIndex) in new[] { "Sales", "Orders" }.Select((n, i) => (n, i)))
                {
                    await using var insert = new NpgsqlCommand(
                        "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) "
                        + "VALUES ($1,$2,$3,'s',$4,$5,'ONLINE',FALSE)", connection);
                    insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
                    insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(now.AddDays(-days), DateTimeKind.Unspecified));
                    insert.Parameters.AddWithValue(server);
                    insert.Parameters.AddWithValue(database);
                    insert.Parameters.AddWithValue(databaseIndex + 5);
                    await insert.ExecuteNonQueryAsync(ct);
                }
            }
        }

        if (!compress)
        {
            return;
        }

        await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
        await using var compression = new NpgsqlCommand(
            "SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('collect.database_states', older_than => $1::timestamp) AS c", connection) { CommandTimeout = 300 };
        compression.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(now.AddHours(-12), DateTimeKind.Unspecified));
        await compression.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Two snapshots inside the window for each server, the newer one with a database that is not online.</summary>
    internal static async Task SeedRecentAsync(NpgsqlConnection connection, int[] ids, DateTime now, CancellationToken ct)
    {
        foreach (var server in ids)
        {
            foreach (var (minutes, database, state) in new[] { (90, "Sales", "ONLINE"), (90, "Orders", "ONLINE"), (20, "Sales", "ONLINE"), (20, "Orders", "OFFLINE") })
            {
                await using var insert = new NpgsqlCommand(
                    "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) "
                    + "VALUES ($1,$2,$3,'s',$4,$5,$6,FALSE)", connection);
                insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
                insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(now.AddMinutes(-minutes), DateTimeKind.Unspecified));
                insert.Parameters.AddWithValue(server);
                insert.Parameters.AddWithValue(database);
                insert.Parameters.AddWithValue(database == "Sales" ? 5 : 6);
                insert.Parameters.AddWithValue(state);
                await insert.ExecuteNonQueryAsync(ct);
            }
        }
    }

    /// <summary>
    /// The names of every relation of a <c>database_states</c> chunk whose range ended at or before <paramref name="start"/>: the chunk itself and the
    /// internal table its compressed rows live in, which is the relation a plan names for a compressed chunk.
    /// </summary>
    internal static async Task<HashSet<string>> RelationsOlderThanAsync(NpgsqlConnection connection, DateTime start, CancellationToken ct)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        await using var command = new NpgsqlCommand(
            "SELECT i.chunk_name, comp.table_name FROM timescaledb_information.chunks AS i "
            + "JOIN _timescaledb_catalog.chunk AS c ON c.table_name = i.chunk_name "
            + "LEFT JOIN _timescaledb_catalog.chunk AS comp ON comp.id = c.compressed_chunk_id "
            + "WHERE i.hypertable_schema = 'collect' AND i.hypertable_name = 'database_states' AND i.range_end::timestamp <= $1", connection);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            names.Add(reader.GetString(0));
            if (!reader.IsDBNull(1))
            {
                names.Add(reader.GetString(1));
            }
        }

        return names;
    }
}
