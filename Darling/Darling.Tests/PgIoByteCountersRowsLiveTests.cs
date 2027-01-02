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
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>PostgreSQL 18's measured I/O byte totals: a store row without them reads as not measured, never as zero bytes.</summary>
/* #1776 own-store: every test boots its own database through ScratchPostgres and works entirely inside it, so the class is left
   out of [Collection("live-postgres")] deliberately. */
public sealed class PgIoByteCountersRowsLiveTests
{
    private const int ServerId = 14683;
    private static readonly DateTime Start = new(2026, 7, 18, 10, 0, 0, DateTimeKind.Utc);

    [Fact]
    public async Task ASeriesWithoutByteCounters_IsNotMeasured_AndOneThatOnlyNeverExtends_Is() => await OnAStoreAsync(async (connection, connectionString, ct) =>
    {
        Task Add(string backend, int minute, decimal? readBytes, decimal? extendBytes) =>
            StoreRowSeed.InsertAsync(connection, "pg_io_stats", ServerId, "pm14673", Start.AddMinutes(minute), ct,
                ("backend_type", backend), ("object_type", "relation"), ("context", "normal"), ("reads", 10L * minute), ("read_bytes", readBytes), ("extend_bytes", extendBytes));

        await Add("before 18", 10, null, null);
        await Add("before 18", 20, null, null);
        await Add("before 18, extends", 10, null, 1_000m);
        await Add("before 18, extends", 20, null, 1_000m);
        await Add("idle on 18", 10, 5_000m, null);   /* WAL rows on 18 report no extend_bytes */
        await Add("idle on 18", 20, 5_000m, null);
        await Add("upgraded to 18", 10, null, null);
        await Add("upgraded to 18", 20, 7_000m, null);
        await Add("upgraded to 18", 30, 9_500m, null);

        await using var postgres = NpgsqlDataSource.Create(connectionString);
        var rows = await DarlingPgIoReader.GetPgIoAsync(postgres, ServerId, Start, Start.AddHours(1), 50, ct);
        Assert.Equal(
            new[] { ("before 18", false, 0m), ("before 18, extends", false, 0m), ("idle on 18", true, 0m), ("upgraded to 18", true, 2_500m) },
            rows.Select(r => (r.BackendType!, r.ByteCountersTracked, r.ReadBytes)).OrderBy(r => r.Item1, StringComparer.Ordinal));
    });

    [Fact]
    public async Task ARowFromBeforeTheByteColumns_HasNoTotals_AndASecondRunKeepsTheStoredOnes() => await OnAStoreAsync(async (connection, _, ct) =>
    {
        await ExecAsync(connection, "ALTER TABLE collect.pg_io_stats DROP COLUMN read_bytes CASCADE, DROP COLUMN write_bytes CASCADE, DROP COLUMN extend_bytes CASCADE", ct);
        await StoreRowSeed.InsertAsync(connection, "pg_io_stats", ServerId, "pm14673", Start, ct);

        const string read = "SELECT concat_ws('/', coalesce(read_bytes::text, 'none'), coalesce(write_bytes::text, 'none'), coalesce(extend_bytes::text, 'none')) FROM collect.pg_io_stats";
        var rung = PgMigrations.Scripts.Single(s => s.Version == 101).Sql;
        await ExecAsync(connection, rung, ct);
        Assert.Equal("none/none/none", await ScalarAsync(connection, read, ct));

        /* Each total is past the end of a bigint, which the server's numeric can reach. */
        await ExecAsync(connection, "UPDATE collect.pg_io_stats SET read_bytes = 10000000000000000001, write_bytes = 20000000000000000002, extend_bytes = 30000000000000000003", ct);
        await ExecAsync(connection, rung, ct);
        Assert.Equal("10000000000000000001/20000000000000000002/30000000000000000003", await ScalarAsync(connection, read, ct));
    });

    private static async Task OnAStoreAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live I/O byte counter tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await body(connection, scratch.ConnectionString, ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }
}
