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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10111: the Top Procedures slicer reads the tier the grid below it reads. A window the grid routes to the hourly rollup reads the io
/// hourly rollup for its whole hours, with the partial hours at the window's edges (and any hour past the rollup's ceiling) read from
/// raw, and every column equals what the raw statement gives, bucket by bucket. Against real rollups, seeded for three days over two
/// databases, with idle rows, zero-interval rows, a name two databases share, and rows stamped exactly on an hour.
///
/// <para>The oracle is a copy of the raw statement (<c>procedure_stats</c> only, zero-interval rows left out), run over the same rows.
/// The route is proved by content: the interval rows inside the whole hours are then deleted from raw, so the rollup is the only
/// place they are still summed. The strip still shows every bucket as it was, which a raw-only read cannot.</para>
///
/// <para>A zero-interval row (a restart row) is counted by no part of the strip. The proof is by count: a database whose only rows
/// are restart rows, one in a whole hour, one in each edge and one in a minute-wide window, draws no bucket at all on either
/// route.</para>
///
/// <para>Settings and the value pairs covered: window edges (both on the hour, both inside an hour, one of each), rollup ceiling
/// (inside the window, past its end), database filter (off, one database), range length (days, under two hours, exactly one hour), io rollup (covers the window,
/// starts after the window's start, absent), store (TimescaleDB, plain PostgreSQL), restart row (in a whole hour, in the start edge,
/// in the end edge, on the raw route).</para>
///
/// <para><b>#1776 own-store</b>: the test mints scratch databases (it materializes continuous aggregates the shared fixture must
/// never inherit), so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class ProcStatsSlicerHourlyRouteLiveTests
{
    private const int ServerId = -101110;
    private const string ServerName = "proc-slicer-hourly-route";
    private const int Procs = 6;

    /// <summary>A fixed anchor, never wall-clock relative: old enough that the grid's router sends every window below to the hourly rollup.</summary>
    private static readonly DateTime D = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>The database whose only rows are restart rows.</summary>
    private const string RestartOnlyDatabase = "DbC";

    /// <summary>
    /// The raw statement, kept as the oracle: raw <c>procedure_stats</c> only, the window's start exclusive and its end inclusive, and
    /// no zero-interval row.
    /// </summary>
    private const string RawSlicerSql = $$"""
        SELECT
            date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}) AS bucket,
            COUNT(DISTINCT object_name) FILTER (WHERE COALESCE(delta_execution_count, 0) > 0 OR COALESCE(delta_worker_time, 0) > 0 OR COALESCE(delta_elapsed_time, 0) > 0) AS proc_count,
            COALESCE(SUM(delta_worker_time), 0) / 1000.0 AS total_cpu_ms,
            COALESCE(SUM(delta_elapsed_time), 0) / 1000.0 AS total_elapsed_ms,
            COALESCE(SUM(delta_logical_reads), 0) AS total_reads,
            COALESCE(SUM(delta_logical_writes), 0) AS total_writes,
            COALESCE(SUM(delta_physical_reads), 0) AS total_physical_reads
        FROM procedure_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   sample_interval_seconds IS DISTINCT FROM 0
        AND   ($4::text[] IS NULL OR database_name = ANY($4))
        GROUP BY 1
        ORDER BY bucket
        """;

    [Fact]
    public async Task Slicer_ReadsTheHourlyRollupTheGridReads_AndEveryBucketEqualsTheRawRead()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live procedure slicer hourly-route test.");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live procedure slicer hourly-route test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, ct);

            /* Windows the grid routes hourly. The seed holds a row stamped on every hour, so "aligned" has a row exactly on its start
               (which the raw read leaves out) and one exactly on its end (which it keeps). */
            var aligned = (Start: D.AddDays(1).AddHours(2), End: D.AddDays(2).AddHours(20));
            var unaligned = (Start: D.AddDays(1).AddHours(2).AddMinutes(20), End: D.AddDays(2).AddHours(20).AddMinutes(40));
            var mixed = (Start: D.AddDays(1).AddHours(2), End: D.AddDays(2).AddHours(20).AddMinutes(40));
            var minuteWide = (Start: D.AddDays(1).AddHours(5).AddMinutes(30), End: D.AddDays(1).AddHours(7).AddMinutes(20));
            var beforeFloor = (Start: D, End: D.AddDays(2));
            /* Restart rows sit in this window's start edge (hour 27), in its whole hours (hour 40) and in its end edge (hour 62). */
            var restartEdges = (Start: D.AddHours(27).AddMinutes(10), End: D.AddHours(62).AddMinutes(30));
            var windows = new[] { aligned, unaligned, mixed };
            /* #13633: exactly one hour, on the hour. */
            var oneHour = (Start: D.AddDays(1).AddHours(5), End: D.AddDays(1).AddHours(6));

            /* The restart-only database holds its four rows, so an empty strip for it is not an empty table. */
            await using (var planted = new NpgsqlCommand(
                "SELECT count(*) FROM collect.procedure_stats WHERE server_id = $1 AND database_name = $2 AND sample_interval_seconds = 0 AND delta_worker_time > 0", connection))
            {
                planted.Parameters.AddWithValue(ServerId);
                planted.Parameters.AddWithValue(RestartOnlyDatabase);
                Assert.Equal(4L, Convert.ToInt64(await planted.ExecuteScalarAsync(ct)));
            }

            /* ── phase 1: the rollups are materialized only up to day 3 at 12:00 (a ceiling inside the windows): the hours after it
               come from raw. ── */
            await RefreshAllAsync(connection, D, D.AddDays(2).AddHours(12), ct);
            await using (var viewer = new ViewerDataService(scratch.ConnectionString))
            {
                /* A restart row in the start edge, in a whole hour and in the hours past the ceiling: no part of the strip counts it. */
                Assert.Empty(await viewer.GetProcStatsSlicerDataAsync(ServerId, restartEdges.Start, restartEdges.End, [RestartOnlyDatabase], ct));
                await AssertEqualsRawAsync(viewer, connection, restartEdges.Start, restartEdges.End, null, 60, fromStart: true, ct);

                foreach (var w in windows)
                {
                    await AssertEqualsRawAsync(viewer, connection, w.Start, w.End, null, 60, fromStart: true, ct);
                    await AssertEqualsRawAsync(viewer, connection, w.Start, w.End, ["DbA"], 60, fromStart: true, ct);
                }
            }

            /* ── phase 2: materialized to the end of the data. ── */
            await RefreshAllAsync(connection, D, D.AddDays(4), ct);
            await using var viewer2 = new ViewerDataService(scratch.ConnectionString);
            foreach (var w in windows)
            {
                await AssertEqualsRawAsync(viewer2, connection, w.Start, w.End, null, 60, fromStart: true, ct);
                await AssertEqualsRawAsync(viewer2, connection, w.Start, w.End, ["DbA"], 60, fromStart: true, ct);
                await AssertEqualsRawAsync(viewer2, connection, w.Start, w.End, ["DbB"], 60, fromStart: true, ct);
            }

            /* A restart row in a whole hour, in the start edge and in the end edge: no part of the strip counts it. */
            await AssertEqualsRawAsync(viewer2, connection, restartEdges.Start, restartEdges.End, null, 60, fromStart: true, ct);
            Assert.Empty(await viewer2.GetProcStatsSlicerDataAsync(ServerId, restartEdges.Start, restartEdges.End, [RestartOnlyDatabase], ct));

            /* Past raw's retention a window of two hours or less is drawn by the hour too, the rollup's grain (#13633). */
            await AssertEqualsRawAsync(viewer2, connection, minuteWide.Start, minuteWide.End, null, 60, fromStart: true, ct);
            /* The restart row at 06:23 of that window is left out too. */
            Assert.Empty(await viewer2.GetProcStatsSlicerDataAsync(ServerId, minuteWide.Start, minuteWide.End, [RestartOnlyDatabase], ct));
            /* The io rollup starts at the first hour that holds data, an hour after this window's start: it does not cover it, so the read is raw. */
            await AssertEqualsRawAsync(viewer2, connection, beforeFloor.Start, beforeFloor.End, null, 60, ct);

            /* ── phase 3: delete the interval rows of hours inside every window's whole hours, so the rollup alone still sums them. ── */
            var expected = new List<List<(DateTime, long, double, double, double, double, double)>>();
            foreach (var w in windows)
            {
                expected.Add(Lines(await RawOracleAsync(connection, FromStart(w.Start), w.End, null, 60, ct)));
            }

            var expectedDbA = Lines(await RawOracleAsync(connection, unaligned.Start, unaligned.End, ["DbA"], 60, ct));
            /* The row stamped on the end is raw's, in the next bucket. */
            var expectedHour = Lines(await RawOracleAsync(connection, FromStart(oneHour.Start), oneHour.End.AddSeconds(-1), null, 60, ct));
            Assert.Single(expectedHour);
            await using (var purge = new NpgsqlCommand(
                "DELETE FROM collect.procedure_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3 AND sample_interval_seconds IS DISTINCT FROM 0", connection))
            {
                purge.Parameters.AddWithValue(ServerId);
                purge.Parameters.AddWithValue(D.AddDays(1).AddHours(4));
                purge.Parameters.AddWithValue(D.AddDays(2).AddHours(19));
                Assert.True(await purge.ExecuteNonQueryAsync(ct) > 0);
            }

            await using var viewer3 = new ViewerDataService(scratch.ConnectionString);
            Assert.Empty(await RawOracleAsync(connection, oneHour.Start, oneHour.End, null, 60, ct));
            var hourAnswer = await viewer3.GetProcStatsSlicerDataAsync(ServerId, oneHour.Start, oneHour.End, cancellationToken: ct);
            Assert.Equal(expectedHour, Lines(hourAnswer));
            Assert.Equal(60, ViewerDataService.SlicerWidthMinutes(hourAnswer, oneHour.Start, oneHour.End));
            for (var i = 0; i < windows.Length; i++)
            {
                var w = windows[i];
                /* The raw statement has lost those hours' sums; the strip still shows every bucket as it was. */
                Assert.NotEqual(expected[i], Lines(await RawOracleAsync(connection, FromStart(w.Start), w.End, null, 60, ct)));
                Assert.Equal(expected[i], Lines(await viewer3.GetProcStatsSlicerDataAsync(ServerId, w.Start, w.End, cancellationToken: ct)));
            }

            Assert.Equal(expectedDbA, Lines(await viewer3.GetProcStatsSlicerDataAsync(ServerId, unaligned.Start, unaligned.End, ["DbA"], ct)));

            /* ── phase 4: a store without the io rollup keeps the raw read, which shows what raw holds now. ── */
            await using (var drop = new NpgsqlCommand($"DROP MATERIALIZED VIEW collect.{TimescaleSupport.ProcedureStatsIoHourlyView} CASCADE", connection))
            {
                await drop.ExecuteNonQueryAsync(ct);
            }

            await using var viewer4 = new ViewerDataService(scratch.ConnectionString);
            foreach (var w in windows)
            {
                await AssertEqualsRawAsync(viewer4, connection, w.Start, w.End, null, 60, ct);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }

    [Fact]
    public async Task Slicer_OnAPlainPostgresStore_KeepsTheRawRead()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live procedure slicer plain-store test.");

        var ct = TestContext.Current.CancellationToken;

        /* Migrated and never given TimescaleDB: no rollup exists, so every window reads raw. */
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await SeedAsync(connection, ct);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        /* The raw read leaves restart rows out at the hour width: the restart-only database draws no bucket. */
        Assert.Empty(await viewer.GetProcStatsSlicerDataAsync(ServerId, D.AddDays(1).AddHours(2), D.AddDays(2).AddHours(20), [RestartOnlyDatabase], ct));
        await AssertEqualsRawAsync(viewer, connection, D.AddDays(1).AddHours(2), D.AddDays(2).AddHours(20), null, 60, ct);
        await AssertEqualsRawAsync(viewer, connection, D.AddDays(1).AddHours(2).AddMinutes(20), D.AddDays(2).AddHours(20).AddMinutes(40), null, 60, ct);
        await AssertEqualsRawAsync(viewer, connection, D.AddDays(1).AddHours(2).AddMinutes(20), D.AddDays(2).AddHours(20).AddMinutes(40), ["DbB"], 60, ct);
        await AssertEqualsRawAsync(viewer, connection, D.AddDays(1).AddHours(5).AddMinutes(30), D.AddDays(1).AddHours(7).AddMinutes(20), null, 1, ct);
    }

    private static Task AssertEqualsRawAsync(
        ViewerDataService viewer, NpgsqlConnection connection, DateTime start, DateTime end, IReadOnlyList<string>? databases, int minutes, CancellationToken ct) =>
        AssertEqualsRawAsync(viewer, connection, start, end, databases, minutes, fromStart: false, ct);

    private static async Task AssertEqualsRawAsync(
        ViewerDataService viewer, NpgsqlConnection connection, DateTime start, DateTime end, IReadOnlyList<string>? databases, int minutes, bool fromStart, CancellationToken ct)
    {
        var expected = Lines(await RawOracleAsync(connection, fromStart ? FromStart(start) : start, end, databases, minutes, ct));
        Assert.NotEmpty(expected);
        var actual = Lines(await viewer.GetProcStatsSlicerDataAsync(ServerId, start, end, databases, ct));
        Assert.Equal(expected, actual);
    }

    /// <summary>The start for the oracle of a window past raw's retention: a start on the hour takes that whole hour, its first row included (#13633).</summary>
    private static DateTime FromStart(DateTime start) => start.Minute == 0 ? start.AddMicroseconds(-1) : start;

    /// <summary>The raw statement over raw rows, at the bucket width given.</summary>
    private static async Task<List<TimeSliceBucket>> RawOracleAsync(
        NpgsqlConnection connection, DateTime start, DateTime end, IReadOnlyList<string>? databases, int minutes, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(RawSlicerSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(end);
        command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(databases));
        command.Parameters.AddWithValue(minutes);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await ViewerDataService.ReadSlicerBucketsAsync(reader, ct);
    }

    private static List<(DateTime Bucket, long Count, double Cpu, double Elapsed, double Reads, double Writes, double Physical)> Lines(List<TimeSliceBucket> buckets) =>
        [.. buckets.Select(b => (b.BucketTime, b.SessionCount, b.TotalCpu, b.TotalElapsed, b.TotalReads, b.TotalWrites, b.TotalPhysicalReads))];

    /// <summary>
    /// Three days of samples from hour 1 (so the io rollup's first bucket is an hour after D): six procedures over two databases, most
    /// hours holding most of them. Procedures 0 and 3 share one name across the two databases (the count is of distinct names).
    /// Procedure 1 also has a row stamped exactly on every hour. Procedure 2 has an idle row (no work, so it adds no procedure to the
    /// count) in some hours. Procedure 4 has a zero-interval row with work in some hours, the row the rollup leaves out.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        for (var hour = 1; hour < 72; hour++)
        {
            for (var k = 0; k < Procs; k++)
            {
                if ((hour + k) % 3 == 0)
                {
                    continue;
                }

                await PlantAsync(connection, D.AddHours(hour).AddMinutes((7 * k + hour) % 59 + 1).AddSeconds(k), hour, k, interval: 60, idle: false, ct);
            }

            await PlantAsync(connection, D.AddHours(hour), hour + 100, 1, interval: 60, idle: false, ct);
            if (hour % 4 == 1)
            {
                await PlantAsync(connection, D.AddHours(hour).AddMinutes(31), hour + 200, 2, interval: 60, idle: true, ct);
            }

            if (hour % 5 == 2)
            {
                await PlantAsync(connection, D.AddHours(hour).AddMinutes(17), hour + 300, 4, interval: 0, idle: false, ct);
            }
        }

        /* A database with restart rows and nothing else, each with work in it: hours 27, 30, 40 and 62 at minute 23. */
        foreach (var hour in new[] { 27, 30, 40, 62 })
        {
            await PlantAsync(connection, D.AddHours(hour).AddMinutes(23), hour + 400, 9, interval: 0, idle: false, ct, RestartOnlyDatabase);
        }
    }

    private static async Task PlantAsync(
        NpgsqlConnection connection, DateTime at, int salt, int k, int interval, bool idle, CancellationToken ct, string? database = null)
    {
        var cpu = idle ? 0L : (salt * 31L + k * 7 + 1) * 100;
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds,
     delta_logical_reads, delta_logical_writes, delta_physical_reads)
VALUES ($1, $2, $3, $4, $5, 'dbo', $6, $7, $8, $9, $10, $11, $12, $13, $14)", connection);
        insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
        insert.Parameters.AddWithValue(at);
        insert.Parameters.AddWithValue(ServerId);
        insert.Parameters.AddWithValue(ServerName);
        insert.Parameters.AddWithValue(database ?? (k < 3 ? "DbA" : "DbB"));
        insert.Parameters.AddWithValue(k is 0 or 3 ? "usp_Shared" : "usp_Proc" + k);
        insert.Parameters.AddWithValue("0xPSH" + k);
        insert.Parameters.AddWithValue(cpu);
        insert.Parameters.AddWithValue(cpu * 9 / 10);
        insert.Parameters.AddWithValue(idle ? 0L : 3L + k);
        insert.Parameters.AddWithValue(interval);
        insert.Parameters.AddWithValue(idle ? 0L : salt * 1_000L + k * 17 + 5);
        insert.Parameters.AddWithValue(idle ? 0L : salt % 13L + k);
        insert.Parameters.Add(new NpgsqlParameter { Value = (salt + k) % 11 == 0 ? DBNull.Value : idle ? 0L : salt % 29L + k });
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAllAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.Parameters.AddWithValue(from);
            refresh.Parameters.AddWithValue(to);
            await refresh.ExecuteNonQueryAsync(ct);
        }
    }
}
