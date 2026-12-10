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
/// <para><b>The rollup's statistics (#11070)</b>: the refresh creates the rollup's chunks with no statistics, so the planner estimates a handful
/// of rows for the window's hours and reads them by plain index scans, which is the plan the control needs. With statistics (a background
/// analyze of a chunk) the planner measures that the window reads most of the chunk and reads it by a sequential scan, so the control would fetch
/// nothing through the rollup's indexes. The test therefore turns autovacuum off on the rollup's hypertable before the refresh, and nothing
/// analyzes the chunks while it runs.</para>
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
            await KeepRollupUnanalyzedAsync(connection, ct);
            await SeedAsync(connection, ct);
            await Run(connection, "ANALYZE collect.procedure_stats", ct);
            await AssertRollupChunksAreLeftAloneAsync(connection, ct);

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
            var afterControl = await RunControlAsync(connection, measured, fromClause, whole, start.Read, ct);
            Assert.True(afterControl.Fetched > start.Fetched,
                "The seed no longer makes the planner fetch the zero-interval rows by plain index scans, so this test cannot tell the two plans apart. "
                + $"Counters before the control: {start}, after: {afterControl}.");
            Assert.True(afterControl.RollupFetched > start.RollupFetched,
                "The seed no longer makes the planner fetch the rollup rows by plain index scans, so this test cannot tell the two plans apart. "
                + $"Counters before the control: {start}, after: {afterControl}. The rollup's chunks: "
                + (afterControl.RollupFetched > start.RollupFetched ? "" : await RollupStateAsync(connection, ct)));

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

    /// <summary>Every chunk of the io rollup's materialization hypertable, read from the catalog when the query runs, so a chunk the refresh
    /// created after the test started is in it (#11070). Joins <c>a</c> (the aggregate), <c>i</c> (the inheritance row) and <c>c</c> (the chunk).</summary>
    private const string RollupChunks = @"timescaledb_information.continuous_aggregates a
JOIN pg_inherits i ON i.inhparent = format('%I.%I', a.materialization_hypertable_schema, a.materialization_hypertable_name)::regclass
JOIN pg_class c ON c.oid = i.inhrelid";

    /// <summary>Turns autovacuum off on the io rollup's materialization hypertable, ahead of the refresh that creates its chunks, which the chunks
    /// take as their own setting (#11070). A chunk the refresh fills has no statistics until something analyzes it, and autovacuum's analyze lands
    /// within its naptime of the refresh, on some runs between the refresh and the control: the planner then reads the chunk by a sequential scan
    /// and the control's second precondition fails.</summary>
    private static async Task KeepRollupUnanalyzedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var find = new NpgsqlCommand(
            @"SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name)
FROM timescaledb_information.continuous_aggregates WHERE view_name = @view", connection);
        find.Parameters.AddWithValue("view", TimescaleSupport.ProcedureStatsIoHourlyView);
        var hypertable = (string)(await find.ExecuteScalarAsync(ct))!;
        await Run(connection, $"ALTER TABLE {hypertable} SET (autovacuum_enabled = false)", ct);
    }

    /// <summary>Fails on the facts when a chunk the refresh created is open to autovacuum, without waiting for a run where its analyze lands in
    /// the wrong place (#11070).</summary>
    private static async Task AssertRollupChunksAreLeftAloneAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $@"SELECT count(*)::int, (count(*) FILTER (WHERE c.reloptions @> ARRAY['autovacuum_enabled=false']))::int
FROM {RollupChunks} WHERE a.view_name = @view", connection);
        command.Parameters.AddWithValue("view", TimescaleSupport.ProcedureStatsIoHourlyView);
        await using var reader = await command.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        var chunks = reader.GetInt32(0);
        var autovacuumOff = reader.GetInt32(1);
        Assert.True(chunks > 0 && chunks == autovacuumOff,
            $"The rollup's {chunks} chunks must all have autovacuum off, so nothing analyzes them before the control, and {autovacuumOff} do.");
    }

    /// <summary>The state of each of the rollup's chunks that decides its plan and its counters: its options, the page and row counts the planner
    /// reads, when autovacuum last ran on it, and its sequential and index scan counters. A failed second precondition names it (#11070).</summary>
    private static async Task<string> RollupStateAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await Run(connection, "SELECT pg_stat_clear_snapshot()", ct);
        await using var command = new NpgsqlCommand(
            $@"SELECT format('%s options=%s relpages=%s reltuples=%s autovacuumed=%s autoanalyzed=%s seq_scan=%s seq_tup_read=%s idx_scan=%s idx_tup_fetch=%s',
       c.relname, coalesce(c.reloptions::text, 'none'), c.relpages, c.reltuples::bigint, coalesce(t.last_autovacuum::text, 'never'),
       coalesce(t.last_autoanalyze::text, 'never'), t.seq_scan, t.seq_tup_read, t.idx_scan, t.idx_tup_fetch)
FROM {RollupChunks} LEFT JOIN pg_stat_all_tables t ON t.relid = c.oid WHERE a.view_name = @view ORDER BY c.relname", connection);
        command.Parameters.AddWithValue("view", TimescaleSupport.ProcedureStatsIoHourlyView);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var chunks = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            chunks.Add(reader.GetString(0));
        }

        return chunks.Count == 0 ? "none found" : string.Join("; ", chunks);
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
