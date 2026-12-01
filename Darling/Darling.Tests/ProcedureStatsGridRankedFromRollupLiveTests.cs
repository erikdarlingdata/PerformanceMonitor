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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10177: the Top Procedures grid and its slicer, for a window the raw tier answers (a one-day pick), take their whole hours from the
/// hourly rollup and read raw rows only for the partial hours at the edges and for the 50 winners' own rows. The oracle is the raw
/// statement itself over the same window (<see cref="ViewerDataService.TopProceduresSql"/>, <see cref="ViewerDataService.ProcStatsSlicerSql"/>):
/// the grid's rows must equal it column for column and in order, and every slicer bucket must equal it, for a window of whole hours and
/// one of part hours. The seed has what the rollup alone would get wrong: a zero-interval row the rollup leaves out, a row stamped on
/// the window's end, a procedure with no schema and one with an empty schema (each beside a non-winner of the same name and the other schema), bursts in each partial hour, and (second test) one procedure with two object types.
///
/// <para><b>#1776 own-store</b>: the test mints a scratch database, so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class ProcedureStatsGridRankedFromRollupLiveTests
{
    private const int ServerId = -101771;
    private const string ServerName = "proc-grid-ranked";
    private const int Procedures = 60;

    private static readonly DateTime Hour = FloorToHour(DateTime.UtcNow);

    private static DateTime FloorToHour(DateTime t) => new(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);

    private static (DateTime Start, DateTime End) WholeHours => (Hour.AddHours(-27), Hour.AddHours(-3));

    private static (DateTime Start, DateTime End) PartHours => (Hour.AddHours(-27).AddMinutes(17), Hour.AddHours(-3).AddMinutes(33));

    [Fact]
    public Task Grid_AndSlicer_RankFromTheRollup_AndEqualTheRawReads() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, ct);

            foreach (var window in new[] { WholeHours, PartHours })
            {
                var expected = await RawGridAsync(connection, window.Start, window.End, ct);
                Assert.Equal(50, expected.Count);
                Assert.Contains(expected, row => row.Contains("usp_restart", StringComparison.Ordinal));
                Assert.Contains(expected, row => row.Contains("|usp_nullschema|", StringComparison.Ordinal));
                Assert.Contains(expected, row => row.Contains("|usp_emptyschema|", StringComparison.Ordinal));

                await using var viewer = new ViewerDataService(scratch.ConnectionString);
                var read = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, window.Start, window.End, cancellationToken: ct);
                Assert.Equal("raw", read.Tier);
                Assert.Equal(expected, read.Rows.Select(Line).ToList());

                var bucketsExpected = await viewer.ReadQueryStatsSlicerAsync(ViewerDataService.ProcStatsSlicerSql, ServerId, window.Start, window.End, null, ct);
                var buckets = await viewer.GetProcStatsSlicerDataAsync(ServerId, window.Start, window.End, cancellationToken: ct);
                Assert.NotEmpty(bucketsExpected);
                Assert.Equal(Buckets(bucketsExpected), Buckets(buckets));
            }
        });

    [Fact]
    public Task Grid_RanksFromTheRollup_NotFromTheRawRowsOfTheWholeHours() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, ct);

            /* A raw row changed after the rollup was built: a read that ranked from raw would put the procedure first. The ranking pass reads
               the rollup for the whole hours, so the procedure is not a winner and its raw rows are never asked for. */
            await using (var bump = new NpgsqlCommand(
                "UPDATE collect.procedure_stats SET delta_elapsed_time = 90000000000 WHERE server_id = $1 AND object_name = 'usp_1' AND collection_time = $2", connection))
            {
                bump.Parameters.AddWithValue(ServerId);
                bump.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-10));
                Assert.Equal(1, await bump.ExecuteNonQueryAsync(ct));
            }

            var rawFirst = (await RawGridAsync(connection, WholeHours.Start, WholeHours.End, ct))[0];
            Assert.Contains("|usp_1|", rawFirst, StringComparison.Ordinal);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var read = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, WholeHours.Start, WholeHours.End, cancellationToken: ct);
            Assert.DoesNotContain(read.Rows, row => row.ObjectName == "usp_1");
        });

    /// <summary>
    /// The gate: with the name index but not the per-server restart-row index, the grid reads raw as it did before the rollup route. The same
    /// changed raw row as above is now the first row, because nothing ranked from the rollup. (The test above is the other side: with both
    /// indexes the ranking comes from the rollup.)
    /// </summary>
    [Fact]
    public Task Grid_WithoutThePerServerRestartRowIndex_ReadsRaw_AndEqualsTheRawRead() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, ct);

            await using (var bump = new NpgsqlCommand(
                "UPDATE collect.procedure_stats SET delta_elapsed_time = 90000000000 WHERE server_id = $1 AND object_name = 'usp_1' AND collection_time = $2", connection))
            {
                bump.Parameters.AddWithValue(ServerId);
                bump.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-10));
                Assert.Equal(1, await bump.ExecuteNonQueryAsync(ct));
            }

            var expected = await RawGridAsync(connection, WholeHours.Start, WholeHours.End, ct);
            Assert.Contains("|usp_1|", expected[0], StringComparison.Ordinal);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var read = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, WholeHours.Start, WholeHours.End, cancellationToken: ct);
            Assert.Equal(expected, read.Rows.Select(Line).ToList());

            /* The index built later is picked up by the same viewer: the grid ranks from the rollup, and the changed row is no winner. */
            await using (var build = new NpgsqlCommand(
                ServerRestartRowIndexSql, connection))
            {
                await build.ExecuteNonQueryAsync(ct);
            }

            var ranked = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, WholeHours.Start, WholeHours.End, cancellationToken: ct);
            Assert.DoesNotContain(ranked.Rows, row => row.ObjectName == "usp_1");
        }, withRestartRowIndex: false);

    [Fact]
    public Task Grid_AProcedureWithTwoObjectTypes_ReadsRaw_AndEqualsTheRawRead() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);

            /* Each object type of this procedure totals what procedure 8 does (below the 50th row of raw), so raw leaves both out. The rollup
               has no object type and would rank the two together, into the page. */
            await using (var split = new NpgsqlCommand($@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
SELECT {ServerId}::bigint * 1000000 + 900000 + row_number() OVER (), t, {ServerId}, '{ServerName}', 'Db0', 'dbo', 'usp_split', ty, '0xSPLIT',
       1, 100, 8000 + extract(minute FROM t)::int, 60
FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, (VALUES ('P '), ('FN')) AS x(ty)", connection))
            {
                split.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-30));
                split.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-1).AddMinutes(-5));
                await split.ExecuteNonQueryAsync(ct);
            }

            await RefreshAsync(connection, ct);

            var expected = await RawGridAsync(connection, WholeHours.Start, WholeHours.End, ct);
            Assert.DoesNotContain(expected, row => row.Contains("|usp_split|", StringComparison.Ordinal));
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var read = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, WholeHours.Start, WholeHours.End, cancellationToken: ct);
            Assert.Equal(expected, read.Rows.Select(Line).ToList());
        });

    /// <summary>The start path's own statement for the per-server restart-row index.</summary>
    private static readonly string ServerRestartRowIndexSql = PgTableTuning.Statements.Single(
        statement => statement.Contains(PgTableTuning.ProcedureStatsServerRestartRowIndexName + " ON", StringComparison.Ordinal));

    private static string Line(ViewerProcedureStatsRow row) => string.Join("|",
        row.DatabaseName, row.SchemaName, row.ObjectName, row.ObjectType, row.TotalExecutions, row.TotalCpuUs, row.TotalElapsedUs,
        row.TotalLogicalReads, row.TotalLogicalWrites, row.TotalPhysicalReads, row.MinWorkerTimeUs, row.MaxWorkerTimeUs, row.MinElapsedTimeUs,
        row.MaxElapsedTimeUs, row.MinLogicalReads, row.MaxLogicalReads, row.MinPhysicalReads, row.MaxPhysicalReads, row.MinLogicalWrites,
        row.MaxLogicalWrites, row.TotalSpills, row.MinSpills, row.MaxSpills, row.CachedTime?.Ticks, row.LastExecutionTime?.Ticks, row.SqlHandle,
        row.PlanHandle, row.AvgSpills, row.HasQueryPlan);

    private static List<(DateTime Bucket, long Count, double Cpu, double Elapsed, double Reads, double Writes, double Physical)> Buckets(List<TimeSliceBucket> buckets) =>
        [.. buckets.Select(b => (b.BucketTime, b.SessionCount, b.TotalCpu, b.TotalElapsed, b.TotalReads, b.TotalWrites, b.TotalPhysicalReads))];

    /// <summary>The raw statement the grid ran before the rollup route, on the test's own connection, as the grid's own lines.</summary>
    private static async Task<List<string>> RawGridAsync(NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(ViewerDataService.TopProceduresSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
        command.Parameters.AddWithValue(NpgsqlDbType.Integer, 50);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
        await using var reader = await command.ExecuteReaderAsync(ct);
        var lines = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            lines.Add(Line(ViewerDataService.RawProcedureRow(reader)));
        }

        return lines;
    }

    /// <summary>
    /// Sixty procedures sampled every five minutes from 30 hours back to the hour before the current one, each with a total that no other
    /// procedure shares (procedure p adds 1000 p to every row). Beside them: a zero-interval row with the largest elapsed time (which the
    /// rollup leaves out), a procedure with no schema, a row stamped exactly on the whole window's end, and a burst in the first and in the
    /// last partial hour of the part window.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using (var seed = new NpgsqlCommand($@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle, plan_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads,
     min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, cached_time, last_execution_time, sample_interval_seconds)
SELECT {ServerId}::bigint * 1000000 + row_number() OVER (), t, {ServerId}, '{ServerName}', 'Db' || (p % 3),
       CASE WHEN p = 40 THEN NULL ELSE 'dbo' END, CASE WHEN p = 40 THEN 'usp_nullschema' ELSE 'usp_' || p END, 'P ',
       '0x' || lpad(to_hex(p), 40, '0'), '0xPLAN' || p,
       1 + (p % 5), 400 + p, 1000 * p + extract(minute FROM t)::int, 50 + p, p % 4, p % 3,
       1, 90 + p, 2, 900 + p, t - interval '1 day', t - interval '10 seconds', 300
FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, generate_series(1, {Procedures}) AS p", connection))
        {
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-30));
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-1).AddMinutes(-5));
            await seed.ExecuteNonQueryAsync(ct);
        }

        /* The schema and database edges of the detail read: a winner with an empty schema (Db1, usp_emptyschema) and a winner with a NULL schema
           (Db1, usp_nullschema, in the grid above), each beside a row of the same database and name whose schema is the other one and which is no
           winner. Both pairs share a full name, so the detail read's name filter matches both and only its join to the winners' keys keeps them apart. */
        var extras = new (string Name, string Database, string? Schema, DateTime At, long Elapsed, int Interval)[]
        {
            ("usp_restart", "Db0", "dbo", Hour.AddHours(-10).AddMinutes(20), 500_000_000, 0),
            ("usp_edge_start", "Db0", "dbo", WholeHours.Start.AddMinutes(30), 400_000_000, 300),
            ("usp_on_end", "Db0", "dbo", WholeHours.End, 300_000_000, 300),
            ("usp_edge_end", "Db0", "dbo", WholeHours.End.AddMinutes(10), 200_000_000, 300),
            ("usp_emptyschema", "Db1", "", Hour.AddHours(-12), 100_000_000, 300),
            ("usp_emptyschema", "Db1", null, Hour.AddHours(-12), 10, 300),
            ("usp_nullschema", "Db1", "", Hour.AddHours(-12), 10, 300),
        };
        for (var i = 0; i < extras.Length; i++)
        {
            var (name, database, schema, at, elapsed, interval) = extras[i];
            await using var plant = new NpgsqlCommand(@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $8, $9, $5, 'P ', '0xEXTRA', 3, 10, $6, $7)", connection);
            plant.Parameters.AddWithValue(ServerId * 1_000_000L + 800_000 + i);
            plant.Parameters.AddWithValue(NpgsqlDbType.Timestamp, at);
            plant.Parameters.AddWithValue(ServerId);
            plant.Parameters.AddWithValue(ServerName);
            plant.Parameters.AddWithValue(name);
            plant.Parameters.AddWithValue(elapsed);
            plant.Parameters.AddWithValue(interval);
            plant.Parameters.AddWithValue(database);
            plant.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)schema ?? DBNull.Value);
            await plant.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-32));
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour);
            await refresh.ExecuteNonQueryAsync(ct);
        }

        await using var analyze = new NpgsqlCommand("ANALYZE collect.procedure_stats", connection);
        await analyze.ExecuteNonQueryAsync(ct);
    }

    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body, bool withRestartRowIndex = true)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live Top Procedures rollup ranking tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live Top Procedures rollup ranking tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await using (var index = new NpgsqlCommand(ProcedureStatsNameIndex.CreateSql, connection))
        {
            await index.ExecuteNonQueryAsync(ct);
        }

        if (withRestartRowIndex)
        {
            await using var restartIndex = new NpgsqlCommand(
                ServerRestartRowIndexSql, connection);
            await restartIndex.ExecuteNonQueryAsync(ct);
        }

        var bodySucceeded = false;
        try
        {
            await body(scratch, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
