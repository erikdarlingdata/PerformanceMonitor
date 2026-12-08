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
/// by plain index scans, and the table rows the indexes of the rollup's chunks fetched: the planner's own plan for the ranking statement fetches
/// them that way on this seed (the control, which proves the seed can tell the two apart), and the grid's read fetches none, while it still
/// returns the raw statement's rows. With bitmap scans off in the session, the grid's read keeps the planner's plan, which fetches by plain
/// index scans, because turning those off too would leave only sequential scans.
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
        if (Environment.GetEnvironmentVariable("PM11070_NAPTIME") == "1")
        {
            await Run(connection, "ALTER SYSTEM SET autovacuum_naptime = '1s'", ct);
            await Run(connection, "SELECT pg_reload_conf()", ct);
        }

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
            if (Environment.GetEnvironmentVariable("PM11070_FIX") == "1")
            {
                await KeepRollupUnanalyzedAsync(connection, ct);
            }

            await SeedAsync(connection, ct);
            await Run(connection, "ANALYZE collect.procedure_stats", ct);
            if (Environment.GetEnvironmentVariable("PM11070_ANALYZE_FIRST") == "1")
            {
                await Run(connection, "VACUUM (ANALYZE) _timescaledb_internal.\"_materialized_hypertable_" + await RollupId(connection, ct) + "\"", ct);
            }

            await DiagAsync(connection, "seeded+analyzed", ct);

            var expected = await RawGridAsync(connection, Window.Start, Window.End, ct);
            Assert.Equal(50, expected.Count);

            /* The measured reads run on connections that are not pooled (#11070): closing one ends its backend, and a backend's exit flush of its
               statistics is forced, so every counter of the phase lands in one flush. A pooled connection stays alive and idle, and the idle-time
               flush takes each entry's lock conditionally, skips the ones the counters reader holds, and retries the rest about 10 seconds later,
               which can land a phase's rollup fetches in the next phase. */
            var measured = new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                Pooling = false,
                ApplicationName = "pm11070-measured-" + Guid.NewGuid().ToString("N"),
            }.ConnectionString;
            await using var viewer = new ViewerDataService(measured);
            var (_, coverage, _) = await viewer.ResolveProcedureStatsTierAsync(DateTime.UtcNow, Window.Start, ct);
            var whole = ViewerDataService.ProcSlicerWholeHours(Window.Start, Window.End, coverage.HourlyEndCeiling(TimescaleSupport.ProcedureStatsIoHourlyView, Window.Start))!.Value;
            var fromClause = coverage.StitchedRelationSql(TimescaleSupport.ProcedureStatsIoHourlyView, "f", Window.Start, RollupCoverage.StitchTier.Hourly);

            /* The control: the ranking statement with the planner's own settings fetches the zero-interval rows, and the rollup's rows, by plain index scans. */
            var start = await CountersAsync(connection, ct, -1);
            await DiagAsync(connection, "beforeControl", ct, await ExplainAsync(connection, fromClause, whole, false, ct));
            var afterControl = await RunControlAsync(connection, measured, fromClause, whole, start.Read, ct);
            if (Environment.GetEnvironmentVariable("PM11070_EXPERIMENT") == "1")
            {
                await Run(connection, "VACUUM (ANALYZE) _timescaledb_internal.\"_materialized_hypertable_" + await RollupId(connection, ct) + "\"", ct);
                await DiagAsync(connection, "EXPERIMENT after VACUUM ANALYZE of the rollup", ct, await ExplainAsync(connection, fromClause, whole, false, ct));
                foreach (var settings in new[] { new[] { "enable_seqscan" }, new[] { "enable_seqscan", "enable_indexscan" },
                    new[] { "enable_indexscan" }, new[] { "enable_bitmapscan" } })
                {
                    foreach (var name in settings)
                    {
                        await Run(connection, "SET " + name + " = off", ct);
                    }

                    try
                    {
                        await DiagAsync(connection, "EXPERIMENT off: " + string.Join(",", settings), ct, await ExplainAsync(connection, fromClause, whole, false, ct));
                    }
                    finally
                    {
                        await Run(connection, "RESET ALL", ct);
                    }
                }
            }

            await DiagAsync(connection, "afterControl " + start + " -> " + afterControl, ct,
                afterControl.RollupFetched > start.RollupFetched && afterControl.Fetched > start.Fetched ? null : await ExplainAsync(connection, fromClause, whole, true, ct));
            Assert.True(afterControl.Fetched > start.Fetched,
                "The seed no longer makes the planner fetch the zero-interval rows by plain index scans, so this test cannot tell the two plans apart.");
            Assert.True(afterControl.RollupFetched > start.RollupFetched,
                "The seed no longer makes the planner fetch the rollup rows by plain index scans, so this test cannot tell the two plans apart.");

            var read = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, Window.Start, Window.End, cancellationToken: ct);
            var afterGrid = await CountersAsync(connection, ct, afterControl.Read, measured);
            Assert.Equal(afterControl.Fetched, afterGrid.Fetched);
            Assert.Equal(afterControl.RollupFetched, afterGrid.RollupFetched);
            Assert.Equal(expected, read.Rows.Select(Line).ToList());

            /* A store with bitmap scans off (a server, database or role setting): turning plain index scans off too would leave only sequential
               scans, so the grid's read keeps the planner's plan, like the control with the same setting, and returns the same rows. */
            var bitmapOffBuilder = new NpgsqlConnectionStringBuilder(measured);
            /* Append to any Options the scratch connection string already carries, so its other settings survive (#11070). */
            bitmapOffBuilder.Options = string.IsNullOrWhiteSpace(bitmapOffBuilder.Options)
                ? "-c enable_bitmapscan=off"
                : bitmapOffBuilder.Options + " -c enable_bitmapscan=off";
            var bitmapOff = bitmapOffBuilder.ConnectionString;
            var afterOffControl = await RunControlAsync(connection, bitmapOff, fromClause, whole, afterGrid.Read, ct);
            Assert.True(afterOffControl.Fetched > afterGrid.Fetched,
                "With bitmap scans off the planner no longer fetches the zero-interval rows by plain index scans, so this test cannot tell the two plans apart.");
            await using var bitmapOffViewer = new ViewerDataService(bitmapOff);
            var bitmapOffRead = await bitmapOffViewer.GetTopProceduresByCpuRoutedAsync(ServerId, Window.Start, Window.End, cancellationToken: ct);
            var afterOffGrid = await CountersAsync(connection, ct, afterOffControl.Read, bitmapOff);
            Assert.True(afterOffGrid.Fetched > afterOffControl.Fetched,
                "The grid's read turned plain index scans off with bitmap scans off, which leaves only sequential scans.");
            Assert.Equal(expected, bitmapOffRead.Rows.Select(Line).ToList());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }


    private static async Task KeepRollupUnanalyzedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var find = new NpgsqlCommand(
            @"SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name)
              FROM timescaledb_information.continuous_aggregates WHERE view_name = @view", connection);
        find.Parameters.AddWithValue("view", TimescaleSupport.ProcedureStatsIoHourlyView);
        var hypertable = (string)(await find.ExecuteScalarAsync(ct))!;
        await Run(connection, "ALTER TABLE " + hypertable + " SET (autovacuum_enabled = false)", ct);
    }

    private static async Task<string> RollupId(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT materialization_hypertable_name FROM timescaledb_information.continuous_aggregates WHERE view_name = 'procedure_stats_io_hourly'", connection);
        return ((string)(await command.ExecuteScalarAsync(ct))!).Replace("_materialized_hypertable_", "", StringComparison.Ordinal);
    }

    private static async Task<string> ExplainAsync(NpgsqlConnection connection, string fromClause, (DateTime Start, DateTime End) whole, bool analyze, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand((analyze ? "EXPLAIN (ANALYZE, BUFFERS) " : "EXPLAIN ") + ViewerDataService.BuildRankedWinnersSql(fromClause), connection);
        AddRankingParameters(command, Window.Start, Window.End, whole);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var sb = new System.Text.StringBuilder();
        while (await reader.ReadAsync(ct))
        {
            sb.AppendLine(reader.GetString(0));
        }

        return sb.ToString();
    }

    private static async Task DiagAsync(NpgsqlConnection connection, string label, CancellationToken ct, string? plan = null)
    {
        var file = Environment.GetEnvironmentVariable("PM11070_DIAG");
        if (string.IsNullOrEmpty(file))
        {
            return;
        }

        await Run(connection, "SELECT pg_stat_clear_snapshot()", ct);
        var sb = new System.Text.StringBuilder();
        sb.AppendLine("=== " + label + " @ " + DateTime.UtcNow.ToString("HH:mm:ss.fff") + " pid " + Environment.ProcessId);
        await using (var command = new NpgsqlCommand(@"
WITH rels AS (
  SELECT c.oid AS relid FROM pg_class c WHERE c.oid IN (
    SELECT i.inhrelid FROM timescaledb_information.continuous_aggregates a
      JOIN pg_inherits i ON i.inhparent = format('%I.%I', a.materialization_hypertable_schema, a.materialization_hypertable_name)::regclass
      WHERE a.view_name IN ('procedure_stats_io_hourly','procedure_stats_interval_hourly'))
    OR c.oid IN (SELECT format('%I.%I', a.materialization_hypertable_schema, a.materialization_hypertable_name)::regclass
      FROM timescaledb_information.continuous_aggregates a WHERE a.view_name IN ('procedure_stats_io_hourly','procedure_stats_interval_hourly'))
    OR c.oid IN (SELECT inhrelid FROM pg_inherits WHERE inhparent = 'collect.procedure_stats'::regclass)
)
SELECT c.relname, coalesce(c.reloptions::text, 'noopts'), c.relpages, c.reltuples::bigint, c.relallvisible, t.n_live_tup, t.n_mod_since_analyze, t.last_autovacuum::text, t.last_autoanalyze::text, t.last_analyze::text, t.seq_scan, t.seq_tup_read, t.idx_scan, t.idx_tup_fetch,
       (SELECT string_agg(si.indexrelname || ':scan=' || si.idx_scan || ',read=' || si.idx_tup_read || ',fetch=' || si.idx_tup_fetch, '; ') FROM pg_stat_all_indexes si WHERE si.relid = c.oid)
FROM rels r JOIN pg_class c ON c.oid = r.relid LEFT JOIN pg_stat_all_tables t ON t.relid = c.oid ORDER BY c.relname", connection))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var cols = new string[reader.FieldCount];
                for (var i = 0; i < cols.Length; i++)
                {
                    cols[i] = reader.IsDBNull(i) ? "-" : Convert.ToString(reader.GetValue(i), System.Globalization.CultureInfo.InvariantCulture)!;
                }

                sb.AppendLine("  " + string.Join(" | ", cols));
            }
        }

        if (plan is not null)
        {
            sb.AppendLine(plan);
        }

        await System.IO.File.AppendAllTextAsync(file, sb.ToString(), ct);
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

    /// <summary>Runs the ranking statement with the planner's own plan on a connection with <paramref name="connectionString"/>'s settings, then
    /// reads the counters once they moved past <paramref name="readAbove"/>.</summary>
    private static async Task<Counters> RunControlAsync(NpgsqlConnection connection, string connectionString, string fromClause,
        (DateTime Start, DateTime End) whole, long readAbove, CancellationToken ct)
    {
        await using (var control = new NpgsqlConnection(connectionString))
        {
            await control.OpenAsync(ct);
            await using var winners = new NpgsqlCommand(ViewerDataService.BuildRankedWinnersSql(fromClause), control);
            AddRankingParameters(winners, Window.Start, Window.End, whole);
            await using var reader = await winners.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
            }
        }

        return await CountersAsync(connection, ct, readAbove, connectionString);
    }

    /// <summary>The plain index scan counters so far: the table rows the zero-interval index fetched, the entries it read, and the table rows
    /// fetched through the indexes of the rollup's chunks. Read once the zero-interval index's read counter moved past
    /// <paramref name="readAbove"/> (a backend reports its counters when it exits or goes idle, so a read right after a statement can lag), and
    /// then stayed the same across two reads in a row. The settle loop only covers the gap between a measured connection's close and its
    /// backend's exit: two equal samples alone do not prove the phase's counters landed, because the idle-time flush takes each entry's lock
    /// conditionally (this reader holds shared locks while it polls) and retries what it skipped about 10 seconds later. The measured
    /// connections are therefore not pooled, so each ends its backend and the exit flush, which waits for the locks, lands the phase in one
    /// flush (#11070).</summary>
    private static async Task<Counters> CountersAsync(NpgsqlConnection connection, CancellationToken ct, long readAbove, string? measuredConnectionString = null)
    {
        if (measuredConnectionString is not null)
        {
            /* A closed connection's backend exits a moment later, and its exit flush is what lands the phase's counters. Two equal samples can
               fall in that gap (another backend's late flush can move the read counter first), so wait for the backends to be gone (#11070). */
            var application = new NpgsqlConnectionStringBuilder(measuredConnectionString).ApplicationName;
            await TestWait.UntilAsync(async () =>
            {
                await using var count = new NpgsqlCommand("SELECT count(*) FROM pg_stat_activity WHERE application_name = @app", connection);
                count.Parameters.AddWithValue("app", application!);
                return (long)(await count.ExecuteScalarAsync(ct))! == 0;
            }, "the measured connections' backends to exit, so their exit flush has landed", TimeSpan.FromSeconds(30), ct);
        }

        var result = new Counters(0, 0, 0);
        Counters? previous = null;
        await TestWait.UntilAsync(async () =>
        {
            if (previous is not null)
            {
                /* The gap between the two reads of the settle check, so a second flush has a moment to land between them. */
                await Task.Delay(SettleGap, ct);
            }

            await Run(connection, "SELECT pg_stat_clear_snapshot()", ct);
            await using var command = new NpgsqlCommand(
                @"SELECT COALESCE(SUM(idx_tup_fetch), 0)::bigint, COALESCE(SUM(idx_tup_read), 0)::bigint,
       (SELECT COALESCE(SUM(s.idx_tup_fetch), 0)::bigint
        FROM timescaledb_information.continuous_aggregates c
        JOIN pg_inherits i ON i.inhparent = format('%I.%I', c.materialization_hypertable_schema, c.materialization_hypertable_name)::regclass
        JOIN pg_stat_all_indexes s ON s.relid = i.inhrelid
        WHERE c.view_name = @view)
FROM pg_stat_all_indexes WHERE indexrelname LIKE '%idx_procedure_stats_server_restart_rows_time'", connection);
            command.Parameters.AddWithValue("view", TimescaleSupport.ProcedureStatsIoHourlyView);
            await using var reader = await command.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            result = new Counters(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
            if (result.Read <= readAbove)
            {
                previous = null;
                return false;
            }

            var settled = previous == result;
            previous = result;
            return settled;
        }, "the zero-interval index's counters to move after the ranking read and then stop changing (a read that never uses the index, such as a sequential scan, never moves them)", TimeSpan.FromSeconds(30), ct);
        return result;
    }

    private static readonly TimeSpan SettleGap = TimeSpan.FromMilliseconds(250);

    private readonly record struct Counters(long Fetched, long Read, long RollupFetched);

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
