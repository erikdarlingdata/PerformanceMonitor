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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14091: the Top Procedures grid ranks from the hourly rollup and reads the winners' rows in a second statement, and both see the same rows.
/// A view named procedure_stats, ahead of the table on the viewer's search path, waits on an advisory lock. The ranking has its rows fixed when
/// it waits there, so a batch stored during the wait lands between the two statements.
/// </summary>
/* #1776 own-store: the test clones a scratch database, so the class is not in the live-postgres collection. */
public sealed class TopProceduresOneSnapshotLiveTests
{
    private const int ServerId = -140911;
    private const string ServerName = "top-proc-one-snapshot";
    private const long GateKey = 14091;

    private static readonly DateTime Hour = FloorToHour(DateTime.UtcNow);

    private static DateTime FloorToHour(DateTime t) => new(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);

    /// <summary>Ends inside an hour, so the late batch falls in the raw rows after the last whole hour.</summary>
    private static (DateTime Start, DateTime End) Window => (Hour.AddHours(-27), Hour.AddHours(-3).AddMinutes(30));

    [Fact]
    public async Task Grid_LeavesOutABatchStoredBetweenTheRankingAndTheRows()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live Top Procedures snapshot test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await PreparedStore.Aggregates.CloneAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await RunAsync(connection, ProcedureStatsNameIndex.CreateSql, ct);
        await RunAsync(connection, PgTableTuning.Statements.Single(
            statement => statement.Contains(PgTableTuning.ProcedureStatsServerRestartRowIndexName + " ON", StringComparison.Ordinal)), ct);

        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, ct);
            await RunAsync(connection, $@"
CREATE SCHEMA gate;
CREATE VIEW gate.procedure_stats AS
SELECT * FROM collect.procedure_stats WHERE (SELECT count(*) FROM pg_advisory_xact_lock_shared({GateKey})) = 1", ct);

            await using var viewer = new ViewerDataService(new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                SearchPath = "gate," + DarlingStoreConnection.StoreSearchPath,
            }.ConnectionString);
            var (_, coverage, _) = await viewer.ResolveProcedureStatsTierAsync(DateTime.UtcNow, Window.Start, ct);
            var whole = ViewerDataService.ProcSlicerWholeHours(
                Window.Start, Window.End, coverage.HourlyEndCeiling(TimescaleSupport.ProcedureStatsIoHourlyView, Window.Start));
            Assert.NotNull(whole);
            Assert.True((whole.Value.End - whole.Value.Start).TotalHours >= ViewerDataService.RankedFromRollupMinWholeHours);

            var before = await ReadAsync(viewer, ct);
            Assert.Equal(["usp_1", "usp_2"], before.Select(row => row.Name));

            List<(string Name, long Elapsed)> during;
            await using (var holder = new NpgsqlConnection(scratch.ConnectionString))
            {
                await holder.OpenAsync(ct);
                await using var held = await holder.BeginTransactionAsync(ct);
                await RunAsync(holder, $"SELECT pg_advisory_xact_lock({GateKey})", ct);

                var read = ReadAsync(viewer, ct);
                await TestWait.UntilAsync(
                    async () => read.IsCompleted || await GateWaitersAsync(connection, ct) > 0,
                    "the ranking to wait on the gate", TimeSpan.FromSeconds(60), ct);
                Assert.False(read.IsCompleted, "The read ended without waiting on the gate, so nothing was stored during it.");

                await StoreLateBatchAsync(connection, ct);
                await held.CommitAsync(ct);
                during = await read;
            }

            Assert.Equal(before, during);

            /* The batch is in the window: the next read ranks by it. */
            var after = await ReadAsync(viewer, ct);
            Assert.Equal(["usp_3", "usp_1"], after.Select(row => row.Name));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<List<(string Name, long Elapsed)>> ReadAsync(ViewerDataService viewer, CancellationToken ct)
    {
        var page = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, Window.Start, Window.End, top: 2, cancellationToken: ct);
        return [.. page.Rows.Select(row => (row.ObjectName, row.TotalElapsedUs))];
    }

    private static async Task<long> GateWaitersAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($@"
SELECT count(*) FROM pg_locks
WHERE locktype = 'advisory' AND NOT granted AND objid = {GateKey}
AND   database = (SELECT oid FROM pg_database WHERE datname = current_database())", connection);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Three procedures every five minutes, usp_1 the slowest and usp_3 the fastest, and the rollups over them.</summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using (var seed = new NpgsqlCommand($@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
SELECT {ServerId}::bigint * 1000000 + row_number() OVER (), t, {ServerId}, '{ServerName}', 'Db1', 'dbo', 'usp_' || p, 'P ',
       '0x' || lpad(to_hex(p), 40, '0'), 1, 100, 1000 * (4 - p), 300
FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, generate_series(1, 3) AS p", connection))
        {
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-30));
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-1).AddMinutes(-5));
            await seed.ExecuteNonQueryAsync(ct);
        }

        foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-32));
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour);
            await refresh.ExecuteNonQueryAsync(ct);
        }

        await RunAsync(connection, "ANALYZE collect.procedure_stats", ct);
    }

    /// <summary>One more sample inside the window: a new first place for usp_3, and more time for usp_1, which stays a winner.</summary>
    private static async Task StoreLateBatchAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var late = new NpgsqlCommand($@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
SELECT {ServerId}::bigint * 1000000 - p, $1::timestamp, {ServerId}, '{ServerName}', 'Db1', 'dbo', 'usp_' || p, 'P ',
       '0x' || lpad(to_hex(p), 40, '0'), 1, 100, 10000000 * p, 300
FROM unnest(ARRAY[1, 3]) AS p", connection);
        late.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Window.End.AddMinutes(-2));
        await late.ExecuteNonQueryAsync(ct);
    }

    private static async Task RunAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
