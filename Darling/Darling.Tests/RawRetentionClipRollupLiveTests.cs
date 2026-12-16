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
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11406 with the rollup routes of #11356 in play (gated, DARLING_TEST_PG). Raw query stats keep three days here and the hourly host rollup keeps
/// the week, so the stamp a family takes is the first instant ITS read covers, not the first raw row. A family that reads the window from the
/// rollup's first hour reports no clip, and QUERY_SPILLS divides by the whole window, while a family that reads raw alone reports raw's first row. A rollup
/// that starts mid-window stamps its first complete hour. Families stamp from one pass side by side and every stamp lands.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres. */
public sealed class RawRetentionClipRollupLiveTests
{
    private const int ServerId = 11406;
    private const string ServerName = "clip-11406";
    private const int RetentionDays = 30;
    private const long PerSnapshot = 100;

    /// <summary>The window is seven days, ends half past hour 13 and lies well before now, so the rollup's planner treats every hour as closed.</summary>
    private static readonly DateTime H13 = new(2026, 9, 15, 13, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowEnd = H13.AddMinutes(30);
    private static readonly DateTime WindowStart = WindowEnd.AddHours(-168);
    private static readonly DateTime TickNow = H13.AddHours(2).AddMinutes(5);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddRange(parameters);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static NpgsqlParameter P(NpgsqlDbType type, object value) => new() { NpgsqlDbType = type, Value = value };

    /// <summary>
    /// One spilling snapshot an hour at ten past, from the first hour after the window start to the last hour before its end, and a wait stats delta
    /// every fifteen minutes over the whole window (the coverage witness). Then the ledger and the rollup are built over all seven days, and raw
    /// loses everything before <paramref name="rawKeptFrom"/>, as the retention purge would.
    /// </summary>
    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, NpgsqlDataSource Postgres)> SeedAsync(DateTime rawKeptFrom, CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await ExecAsync(connection, "SET search_path = " + PgSchemaGenerator.SearchPath, ct);
        await ExecAsync(connection, "INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES ($1, $2, TRUE) ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE", ct,
            P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Text, ServerName));

        await ExecAsync(connection, @"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, delta_logical_reads, delta_spills, max_dop, sample_interval_seconds)
SELECT row_number() OVER () + $1, t, $2, $3, 'dbA', 'clipHash', 'clipHash', 100, 100, 10, 0, $4, 4, 300
FROM generate_series($5::timestamp, $6::timestamp, interval '1 hour') AS t", ct,
            P(NpgsqlDbType.Bigint, CollectionIdGenerator.Next()), P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Text, ServerName), P(NpgsqlDbType.Bigint, PerSnapshot),
            P(NpgsqlDbType.Timestamp, H13.AddHours(-167).AddMinutes(10)), P(NpgsqlDbType.Timestamp, H13.AddMinutes(10)));

        await ExecAsync(connection, @"
INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
SELECT row_number() OVER () + $1, t, $2, $3, 'PAGEIOLATCH_SH', 10, 1000, 0
FROM generate_series($4::timestamp, $5::timestamp, interval '15 minutes') AS t", ct,
            P(NpgsqlDbType.Bigint, CollectionIdGenerator.Next()), P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Text, ServerName),
            P(NpgsqlDbType.Timestamp, WindowStart), P(NpgsqlDbType.Timestamp, WindowEnd));

        var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await QueryStatsLedgerSeed.SeedAsync(connection, WindowStart.AddHours(-1), H13.AddHours(1), ct);
        /* A tick builds at most MaxHoursPerTick hours, newest first, so the week takes several. */
        for (var ticks = 0; ticks < 12; ticks++)
        {
            var tick = await QueryStatsHostHourly.RunTickAsync(postgres, TickNow, RetentionDays, NullLogger.Instance, ct);
            Assert.Equal(0, tick.Failed);
            if (tick.HoursBuilt == 0) break;
        }

        /* The retention purge: raw drops the days the rollup keeps. The ledger and the build rows stay, as they do on a real store. */
        await ExecAsync(connection, "DELETE FROM collect.query_stats WHERE collection_time < $1", ct, P(NpgsqlDbType.Timestamp, rawKeptFrom));
        return (scratch, connection, postgres);
    }

    private static AnalysisContext Context() => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = WindowStart,
        TimeRangeEnd = WindowEnd,
        ServerUtcOffset = TimeSpan.Zero,
    };

    private static double ObservedHours(Fact spills) =>
        spills.Metadata["period_duration_ms"] * spills.Metadata["coverage_fraction"] / 3_600_000.0;

    /// <summary>
    /// The rollup holds all seven days and raw the last three. The query family reads the window from the rollup's first hour, so it covers all of it:
    /// no clip, the stamp is the rollup's first hour, and QUERY_SPILLS divides by the whole window. With the first raw row as the stamp (a clip of 72 hours)
    /// the same read would name a clip it did not have and divide by 72.
    /// </summary>
    [Fact]
    public async Task RollupCoversTheWholeWindow_RawHoldsThreeDays_NoClipAndSpillsDivideByTheWholeWindow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live raw retention rollup test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await SeedAsync(H13.AddHours(-72), ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;

        var context = Context();
        var facts = await new PgFactCollector(postgres).CollectFactsAsync(context);

        /* The families that read raw alone still start three days in (the next test); the query family reads the rollup and is whole. */
        Assert.DoesNotContain(RawDataClips.For(context), x => x.Families.Contains(RawDataClips.QueryStatsFamily));
        Assert.Equal(WindowStart.AddMinutes(30), context.RawFirstRows[RawDataClips.QueryStatsFamily]);

        var spills = Assert.Single(facts, f => f.Key == "QUERY_SPILLS");
        Assert.Equal(168.0 * PerSnapshot, spills.Value);
        Assert.InRange(ObservedHours(spills), 165.0, 168.1);
    }

    /// <summary>
    /// The rollup holds all seven days and raw the last three. The stamp is per family: the query family and BAD_ACTOR read the window from the rollup
    /// and report no clip, while parameter_sensitivity and plan_advisory read raw alone and report raw's first row. One stamp per table said "no clip"
    /// for all four, and the two raw-only families read three days.
    /// </summary>
    [Fact]
    public async Task RollupCoversTheWholeWindow_RawHoldsThreeDays_RawOnlyFamiliesReportRawsFirstRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live raw retention rollup test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await SeedAsync(H13.AddHours(-72), ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;

        var context = Context();
        await new PgFactCollector(postgres).CollectFactsAsync(context);

        var rawFirst = H13.AddHours(-72).AddMinutes(10);
        Assert.Equal(WindowStart.AddMinutes(30), context.RawFirstRows[RawDataClips.QueryStatsFamily]);
        Assert.Equal(WindowStart.AddMinutes(30), context.RawFirstRows[RawDataClips.BadActorFamily]);
        Assert.Equal(rawFirst, context.RawFirstRows[RawDataClips.ParameterSensitivityFamily]);
        Assert.Equal(rawFirst, context.RawFirstRows[RawDataClips.PlanAdvisoryFamily]);

        var clip = Assert.Single(RawDataClips.For(context));
        Assert.Equal(RawDataClips.QueryStatsTable, clip.Table);
        Assert.Equal([RawDataClips.ParameterSensitivityFamily, RawDataClips.PlanAdvisoryFamily], clip.Families);
        Assert.Equal(rawFirst, clip.FirstRow);
        Assert.InRange(clip.HoursCovered, 71.9, 72.5);

        var sentence = RawDataClips.Describe(RawDataClips.For(context));
        Assert.DoesNotContain("bad_actor", sentence);
        Assert.DoesNotContain("query_stats,", sentence);
    }

    /// <summary>
    /// #11777: the four query families stamp from one raw table, and the pass asks the store for its first row once, not once per family. The stamps
    /// each family reads stay what they were: the two rollup families' span ends before the rollup starts, so raw's first row (three days in) is past
    /// it and they stamp the rollup's start, while the two raw-only families stamp that first row.
    /// </summary>
    [Fact]
    public async Task TheFourQueryFamilies_AskTheStoreForRawsFirstRowOnce()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live raw retention rollup test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await SeedAsync(H13.AddHours(-72), ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;

        var context = Context();
        await new PgFactCollector(postgres).CollectFactsAsync(context);

        var rawFirst = H13.AddHours(-72).AddMinutes(10);
        Assert.Equal(WindowStart.AddMinutes(30), context.RawFirstRows[RawDataClips.QueryStatsFamily]);
        Assert.Equal(WindowStart.AddMinutes(30), context.RawFirstRows[RawDataClips.BadActorFamily]);
        Assert.Equal(rawFirst, context.RawFirstRows[RawDataClips.ParameterSensitivityFamily]);
        Assert.Equal(rawFirst, context.RawFirstRows[RawDataClips.PlanAdvisoryFamily]);

        /* One probe for query_stats, and one more for procedure_stats when the seed gave that family a stamp. */
        var tables = context.RawFirstRows.ContainsKey(RawDataClips.ProcedureStatsFamily) ? 2 : 1;
        Assert.Equal(tables, context.RawFirstRowProbesSent);
    }

    /// <summary>
    /// The rollup starts five days back (its older hours are gone) and raw holds three days. Raw's first row is later than the rollup's first complete hour,
    /// so the stamp is that hour: the family covers 120 and a half hours and QUERY_SPILLS divides by them. Reading the stamp off raw alone gave 72.
    /// </summary>
    [Fact]
    public async Task RollupStartsMidWindow_TheStampIsTheEarlierOfRawsFirstRowAndTheRollupsFirstCompleteHour()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live raw retention rollup test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await SeedAsync(H13.AddHours(-72), ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;

        var rollupFrom = H13.AddHours(-120);
        await ExecAsync(c, "DELETE FROM collect.query_stats_host_hourly WHERE bucket < $1", ct, P(NpgsqlDbType.Timestamp, rollupFrom));
        await ExecAsync(c, "DELETE FROM collect.query_stats_host_hourly_built WHERE bucket < $1", ct, P(NpgsqlDbType.Timestamp, rollupFrom));

        var context = Context();
        var facts = await new PgFactCollector(postgres).CollectFactsAsync(context);

        Assert.Equal(rollupFrom, context.RawFirstRows[RawDataClips.QueryStatsFamily]);
        var clip = Assert.Single(RawDataClips.For(context), x => x.Families.Contains(RawDataClips.QueryStatsFamily));
        Assert.InRange(clip.HoursCovered, 120.4, 120.6);

        var spills = Assert.Single(facts, f => f.Key == "QUERY_SPILLS");
        Assert.Equal(121.0 * PerSnapshot, spills.Value);
        Assert.InRange(ObservedHours(spills), 119.5, 120.6);
    }

    /// <summary>
    /// The query family and the procedure family stamp from the same pass, side by side. Both stamps land, and the reply names the clips in the table
    /// list's order whichever family wrote first: the query family reads the rollup and is whole, the procedure family reads three raw days and is clipped.
    /// </summary>
    [Fact]
    public async Task QueryAndProcedureFamiliesStampTogether_BothStampsLand()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live raw retention rollup test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, postgres) = await SeedAsync(H13.AddHours(-72), ct);
        await using var _s = scratch;
        await using var _c = c;
        await using var _p = postgres;

        await ExecAsync(c, @"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_physical_reads, delta_logical_writes, sample_interval_seconds)
SELECT row_number() OVER () + $1, t, $2, $3, 'dbA', 'dbo', 'clipProc', 'h1', 10, 1000, 2000, 100, 1, 1, 3600
FROM generate_series($4::timestamp, $5::timestamp, interval '1 hour') AS t", ct,
            P(NpgsqlDbType.Bigint, CollectionIdGenerator.Next()), P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Text, ServerName),
            P(NpgsqlDbType.Timestamp, H13.AddHours(-72).AddMinutes(10)), P(NpgsqlDbType.Timestamp, H13.AddMinutes(10)));

        var context = Context();
        context.FamilyParallelism = 6;
        await new PgFactCollector(postgres).CollectFactsAsync(context);

        Assert.Equal(5, context.RawFirstRows.Count);
        Assert.Equal(WindowStart.AddMinutes(30), context.RawFirstRows[RawDataClips.QueryStatsFamily]);
        Assert.Equal(H13.AddHours(-72).AddMinutes(10), context.RawFirstRows[RawDataClips.ProcedureStatsFamily]);
        /* The raw-only query families and the procedure family are clipped, the query family and BAD_ACTOR (rollup) are whole, in the family list's order. */
        var clips = RawDataClips.For(context);
        Assert.Equal([RawDataClips.QueryStatsTable, RawDataClips.ProcedureStatsTable], clips.Select(x => x.Table).ToArray());
        Assert.Equal([RawDataClips.ProcedureStatsFamily], clips[1].Families);
        Assert.InRange(clips[1].HoursCovered, 71.9, 72.5);
    }
}
