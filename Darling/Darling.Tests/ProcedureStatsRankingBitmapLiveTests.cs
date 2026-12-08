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
/// #11062: the Top Procedures grid's ranking pass reads the day's zero-interval rows (and the rollup) as bitmap scans, not as plain index
/// scans that fetch each heap page one at a time. The test counts, in the statistics views, the table rows the zero-interval index fetched
/// by plain index scans: the planner's own plan for the ranking statement fetches them that way on this seed (the control, which proves the
/// seed can tell the two apart), and the grid's read fetches none, while it still returns the raw statement's rows.
///
/// <para><b>#1776 own-store</b>: the test mints a scratch database, so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class ProcedureStatsRankingBitmapLiveTests
{
    private const int ServerId = -110621;
    private const string ServerName = "proc-rank-bitmap";
    private const int Procedures = 2000;

    private static readonly DateTime Hour = FloorToHour(DateTime.UtcNow);

    private static DateTime FloorToHour(DateTime t) => new(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);

    private static (DateTime Start, DateTime End) Window => (Hour.AddHours(-27), Hour.AddHours(-3));

    [Fact]
    public async Task Grid_RanksWithoutPlainIndexScans_AndEqualsTheRawRead()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live Top Procedures ranking scan test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live Top Procedures ranking scan test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await Run(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await Run(connection, ProcedureStatsNameIndex.CreateSql, ct);
        await Run(connection, PgTableTuning.Statements.Single(
            statement => statement.Contains(PgTableTuning.ProcedureStatsServerRestartRowIndexName + " ON", StringComparison.Ordinal)), ct);

        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, ct);
            await Run(connection, "ANALYZE collect.procedure_stats", ct);

            var expected = await RawGridAsync(connection, Window.Start, Window.End, ct);
            Assert.Equal(50, expected.Count);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var (_, coverage, _) = await viewer.ResolveProcedureStatsTierAsync(DateTime.UtcNow, Window.Start, ct);
            var whole = ViewerDataService.ProcSlicerWholeHours(Window.Start, Window.End, coverage.HourlyEndCeiling(TimescaleSupport.ProcedureStatsIoHourlyView, Window.Start))!.Value;
            var fromClause = coverage.StitchedRelationSql(TimescaleSupport.ProcedureStatsIoHourlyView, "f", Window.Start, RollupCoverage.StitchTier.Hourly);

            /* The control: the ranking statement with the planner's own settings fetches the zero-interval rows by plain index scans. */
            var before = await FetchedAsync(connection, ct, -1);
            await using (var control = new NpgsqlConnection(scratch.ConnectionString))
            {
                await control.OpenAsync(ct);
                await using var winners = new NpgsqlCommand(ViewerDataService.BuildRankedWinnersSql(fromClause), control);
                AddRankingParameters(winners, Window.Start, Window.End, whole);
                await using var reader = await winners.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                }
            }

            var afterControl = await FetchedAsync(connection, ct, before.Read);
            Assert.True(afterControl.Fetched > before.Fetched,
                "The seed no longer makes the planner fetch the zero-interval rows by plain index scans, so this test cannot tell the two plans apart.");

            var read = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, Window.Start, Window.End, cancellationToken: ct);
            var afterGrid = await FetchedAsync(connection, ct, afterControl.Read);
            Assert.Equal(afterControl.Fetched, afterGrid.Fetched);
            Assert.Equal(expected, read.Rows.Select(Line).ToList());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static void AddRankingParameters(NpgsqlCommand command, DateTime start, DateTime end, (DateTime Start, DateTime End) whole)
    {
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 50 });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.Start, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.End, DateTimeKind.Unspecified) });
    }

    /// <summary>The table rows the zero-interval index fetched by plain index scans so far, read once its counters moved past
    /// <paramref name="readAbove"/> (a backend reports its counters when it goes idle, so a read right after a statement can lag).</summary>
    private static async Task<(long Fetched, long Read)> FetchedAsync(NpgsqlConnection connection, CancellationToken ct, long readAbove)
    {
        (long Fetched, long Read) result = (0, 0);
        await TestWait.UntilAsync(async () =>
        {
            await Run(connection, "SELECT pg_stat_clear_snapshot()", ct);
            await using var command = new NpgsqlCommand(
                "SELECT COALESCE(SUM(idx_tup_fetch), 0)::bigint, COALESCE(SUM(idx_tup_read), 0)::bigint FROM pg_stat_all_indexes WHERE indexrelname LIKE '%idx_procedure_stats_server_restart_rows_time'", connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            result = (reader.GetInt64(0), reader.GetInt64(1));
            return result.Read > readAbove;
        }, "the zero-interval index's counters to move after the ranking read", TimeSpan.FromSeconds(30), ct);
        return result;
    }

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

    private static string Line(ViewerProcedureStatsRow row) => string.Join("|",
        row.DatabaseName, row.SchemaName, row.ObjectName, row.ObjectType, row.TotalExecutions, row.TotalCpuUs, row.TotalElapsedUs,
        row.TotalLogicalReads, row.TotalLogicalWrites, row.TotalPhysicalReads, row.MinWorkerTimeUs, row.MaxWorkerTimeUs, row.MinElapsedTimeUs,
        row.MaxElapsedTimeUs, row.MinLogicalReads, row.MaxLogicalReads, row.MinPhysicalReads, row.MaxPhysicalReads, row.MinLogicalWrites,
        row.MaxLogicalWrites, row.TotalSpills, row.MinSpills, row.MaxSpills, row.CachedTime?.Ticks, row.LastExecutionTime?.Ticks, row.SqlHandle,
        row.PlanHandle, row.AvgSpills, row.HasQueryPlan);

    /// <summary>
    /// Two thousand procedures sampled every five minutes from 30 hours back to the hour before the current one, most samples present, a
    /// few in a hundred a zero-interval row, and each procedure's work growing with its number so the 50 winners are distinct.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand($@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle, plan_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads,
     min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, cached_time, last_execution_time, sample_interval_seconds)
SELECT {ServerId}::bigint * 10000000 + row_number() OVER (), t, {ServerId}, '{ServerName}', 'Db' || (p % 20),
       CASE WHEN p % 50 = 0 THEN NULL ELSE 'dbo' END, 'usp_' || p || '_ranking_padding', 'P ',
       '0x' || lpad(to_hex(p), 40, '0'), '0x' || lpad(to_hex(p), 80, '0'),
       1 + (p % 7), 100 + p, 1000 * p + (extract(minute FROM t)::int * 37 + p * 11) % 900, p % 5, p % 3, p % 4,
       1, 90 + p, 2, 900 + p, t - interval '1 day', t - interval '10 seconds',
       CASE WHEN (extract(epoch FROM t)::bigint / 300 + p * 7) % 67 = 0 THEN 0 ELSE 300 END
FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, generate_series(1, {Procedures}) AS p
WHERE (extract(epoch FROM t)::bigint / 300 + p * 13) % 15 <> 0", connection);
        seed.CommandTimeout = 600;
        seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-30));
        seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-1).AddMinutes(-5));
        await seed.ExecuteNonQueryAsync(ct);

        foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.CommandTimeout = 600;
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-32));
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour);
            await refresh.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task Run(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
