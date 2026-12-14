/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11147: the slicer per-hour table's upkeep after the builds. A VACUUM that waits on a lock until its command timeout (the time left
/// in the tick) is cut off by that timeout, does not throw, and starts no later table. The retention pass deletes the per-hour rows
/// before its edge that no built row names (a build without the per-hour table removed those days and pruned their built rows) and
/// leaves every row from the edge on. Each test migrates its own scratch store and seeds only the rows it reads.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres and works entirely inside it. */
public sealed class QueryStoreSlicerHourRetentionLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the #11147 slicer per-hour live test.";

    private static async Task<int> ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params (string Name, object Value)[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        return await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct, params (string Name, object Value)[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<(int Pages, int AllVisible)> PagesAsync(NpgsqlConnection connection, string table, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT relpages, relallvisible FROM pg_class WHERE oid = to_regclass(@name)", connection);
        command.Parameters.AddWithValue("name", table);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"{table} not found");
        return (reader.GetInt32(0), reader.GetInt32(1));
    }

    [Fact]
    public async Task AVacuumCutOffByItsCommandTimeout_DoesNotThrow_AndNoLaterTableStarts()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var store = new NpgsqlConnection(scratch.ConnectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        const string First = "collect.query_store_slicer_hour_rollup";
        const string Second = "collect.query_store_closed_day_built";
        Assert.Equal(new[] { First, Second }, QueryStoreClosedDayRollup.FillVacuumTables.ToArray());

        /* The second table's rows are inserted and never vacuumed, so no page of it is all-visible, and only a VACUUM sets those bits.
           ANALYZE copies the visibility map's count into relallvisible and sets no bit. */
        Assert.Equal(61, await ExecuteAsync(store, @"
INSERT INTO collect.query_store_closed_day_built (server_id, day_utc, built_at, source_rows)
SELECT -9114701, g::date, TIMESTAMP '2026-10-01 06:00', 1
FROM generate_series(TIMESTAMP '2026-08-01', TIMESTAMP '2026-09-30', interval '1 day') AS g", ct));
        await ExecuteAsync(store, "ANALYZE " + Second, ct);
        var before = await PagesAsync(store, Second, ct);
        Assert.True(before.Pages > 0 && before.AllVisible < before.Pages, $"{Second}: {before.AllVisible} of {before.Pages} page(s) all-visible before the call, so a VACUUM of it would not show");

        await using var holder = await postgres.OpenConnectionAsync(ct);
        await using var hold = await holder.BeginTransactionAsync(ct);
        try
        {
            /* VACUUM takes SHARE UPDATE EXCLUSIVE, which conflicts with itself, and the lock is held until the call returns: the first
               table's VACUUM waits on it until its command timeout, whatever the box's speed. */
            await using (var take = new NpgsqlCommand($"LOCK TABLE {First} IN SHARE UPDATE EXCLUSIVE MODE", holder, hold))
            {
                await take.ExecuteNonQueryAsync(ct);
            }

            await using var connection = await postgres.OpenConnectionAsync(ct);
            var vacuumed = await QueryStoreClosedDayRollup.VacuumRebuiltTablesAsync(connection, QueryStoreClosedDayRollup.FillVacuumTables, () => TimeSpan.FromSeconds(1), NullLogger.Instance, ct);
            Assert.Equal(0, vacuumed);
        }
        finally
        {
            await hold.RollbackAsync(CancellationToken.None);
        }

        var after = await PagesAsync(store, Second, ct);
        Assert.True(after == before, $"{Second}: {after.AllVisible} of {after.Pages} page(s) all-visible after the call, {before.AllVisible} of {before.Pages} before it, so its VACUUM ran after the first table's was cut off");
    }

    /// <summary>The per-hour rows of the test servers from <c>@from</c> on, one line per row, in key order.</summary>
    private const string HourRowsSql = @"
SELECT COALESCE(string_agg(server_id || '|' || to_char(hour_utc, 'YYYY-MM-DD HH24:MI') || '|' || query_count || '|' || cpu_wsum, ',' ORDER BY server_id, hour_utc), '')
FROM collect.query_store_slicer_hour_rollup
WHERE server_id = ANY(@servers)
  AND hour_utc >= @from";

    [Fact]
    public async Task TheRetentionPass_DeletesPerHourRowsBeforeTheEdgeWithNoBuiltRow_AndLeavesTheRowsFromTheEdgeOn()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        /* Retention 10 days at 06:00 on 09-20: the edge's first day is 09-10, so rows to 09-09 23:00 go and 09-10 00:00 stays. Three servers,
           none in the registry and none with a built row, each with every hour of 09-08 to 09-12. */
        var now = new DateTime(2026, 9, 20, 6, 0, 0, DateTimeKind.Utc);
        var edge = new DateTime(2026, 9, 10, 0, 0, 0, DateTimeKind.Unspecified);
        int[] servers = [-9114701, -9114702, -9114703];
        Assert.Equal(3 * 5 * 24, await ExecuteAsync(connection, @"
INSERT INTO collect.query_store_slicer_hour_rollup (server_id, hour_utc, query_count, cpu_wsum, duration_wsum, logical_reads_wsum, logical_writes_wsum, physical_reads_wsum)
SELECT s.server_id, g, 1 + s.n * 100 + extract(hour FROM g)::int, 1000.5 * s.n, 2, 3, 4, 5
FROM unnest(@servers) WITH ORDINALITY AS s(server_id, n)
CROSS JOIN generate_series(TIMESTAMP '2026-09-08 00:00', TIMESTAMP '2026-09-12 23:00', interval '1 hour') AS g", ct, ("servers", servers)));
        Assert.Equal(0L, await ScalarAsync<long>(connection, "SELECT COUNT(*) FROM collect.query_store_closed_day_built", ct));
        var kept = await ScalarAsync<string>(connection, HourRowsSql, ct, ("servers", servers), ("from", edge));
        Assert.Equal(3 * 3 * 24, kept.Split(',').Length);

        /* No built row, so the pass marks no day. */
        Assert.Equal(0L, await QueryStoreClosedDayRollup.GcAsync(connection, now, 10, ct));

        Assert.True(await ScalarAsync<long>(connection,
            "SELECT COUNT(*) FROM collect.query_store_slicer_hour_rollup WHERE hour_utc < @edge", ct, ("edge", edge)) == 0,
            "per-hour rows before the retention edge with no built row are still there after the retention pass");
        Assert.Equal(kept, await ScalarAsync<string>(connection, HourRowsSql, ct, ("servers", servers), ("from", edge)));
        Assert.Equal(3L * 3 * 24, await ScalarAsync<long>(connection, "SELECT COUNT(*) FROM collect.query_store_slicer_hour_rollup", ct));
    }
}
