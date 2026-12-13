/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Darling.Tests;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: each test mints a scratch database, because it materializes continuous aggregates, which no other class sharing the store may see. */
/// <summary>
/// #11356, live: the PROCEDURE_STATS fact reads its middle whole hours from <c>procedure_stats_io_hourly</c> when the count guard proves them, and
/// reads raw for a window edge, an hour the rollup has not built and an hour the guard fails. The proof that the middle came from the rollup is
/// that its raw rows are deleted and the fact still returns the full sums. A row with CPU and no completed execution counts.
/// </summary>
[Collection("timing")] /* #11356: a test here compares the guard's time with the call's, a clock the census keeps out of the parallel classes. */
public sealed class ProcedureStatsHourlyEdgesLiveTests
{
    private const int ServerId = -1135601;
    private const string ServerName = "a11356-procedure-hourly";

    private static readonly DateTime WindowStart = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime From = WindowStart.AddMinutes(30);

    private readonly record struct Totals(long Procs, long Executions, long Cpu, long Elapsed, long Reads);

    [Fact]
    public Task TheMiddleHours_ComeFromTheRollup_AndTheEdgesAndTheNoExecutionRowComeFromTheStore() =>
        WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, edgeRows: true, ct);
            var to = WindowStart.AddHours(3).AddMinutes(30);

            var expected = await RawAsync(c, From, to, ct);
            /* The no-execution row in hour 2 (CPU 500, no completed execution) is in the sums, and so are both edge rows. */
            Assert.Equal(expected, await FactAsync(c, From, to, ct));

            /* The raw rows of the middle hours go: only the rollup still holds them. */
            await DeleteMiddleAsync(c, ct);
            var rawNow = await RawAsync(c, From, to, ct);
            Assert.True(rawNow.Cpu < expected.Cpu, "the raw read lost the deleted hours, so the equality below can only come from the rollup");
            Assert.Equal(expected, await FactAsync(c, From, to, ct));
        });

    [Fact]
    public Task AnHourTheGuardFails_ReadsRaw() =>
        WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, edgeRows: true, ct);
            var to = WindowStart.AddHours(3).AddMinutes(30);

            /* A raw row in hour 1, counted in the hour ledger as the writer counts it, that the rollup has not refreshed over: the guard fails. */
            await InsertAsync(c, "usp_Late", WindowStart.AddHours(1).AddMinutes(40), 1, 4_000, 8_000, 100, ct);
            await RecountAsync(c, ct);

            var raw = await RawAsync(c, From, to, ct);
            Assert.Equal(raw, await FactAsync(c, From, to, ct));
            Assert.Equal(4_000, raw.Cpu - (await RawBeforeLateAsync(c, From, to, ct)).Cpu);
        });

    [Fact]
    public Task AnHourTheRollupHasNotBuilt_AndTheWindowEnd_ReadRaw() =>
        WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, edgeRows: false, ct);
            var to = WindowStart.AddHours(8).AddMinutes(30);

            /* Hour 6 has a row the rollup has not built, counted in the ledger. The middle stops at the rollup's watermark, and hour 6 reads raw. */
            await InsertAsync(c, "usp_Unbuilt", WindowStart.AddHours(6).AddMinutes(10), 2, 4_000, 8_000, 100, ct);
            await RecountAsync(c, ct);

            var expected = await RawAsync(c, From, to, ct);
            await DeleteMiddleAsync(c, ct);
            var rawNow = await RawAsync(c, From, to, ct);
            Assert.True(rawNow.Cpu < expected.Cpu);
            Assert.Equal(expected, await FactAsync(c, From, to, ct));
        });

    /// <summary>
    /// #11356: the call's timeline names the route the procedure read took, the time the guard took when it ran, and why a read that could have used the
    /// rollup took raw. The reasons run on one store, each change kept for the next: a window with no whole-hour span, a guard that found a mismatch,
    /// a store without the sample-count child and a store below the rollup's rung.
    /// </summary>
    [Fact]
    public Task TheRouteTheReadTook_IsOnTheTimeline_WithItsReason() =>
        WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, edgeRows: true, ct);
            var to = WindowStart.AddHours(3).AddMinutes(30);

            var (rollup, rollupCallMs) = await RouteTimedAsync(c, From, to, ct);
            Assert.Equal((ReadRoute.Rollup, (string?)null), (rollup.Route, rollup.RawReason));
            AssertGuardTimeWithin(rollup, rollupCallMs);

            var tooShort = await RouteAsync(c, From, WindowStart.AddHours(2).AddMinutes(30), ct);
            Assert.Equal((ReadRoute.Raw, ReadRoute.NoWholeHourSpan), (tooShort.Route, tooShort.RawReason));
            Assert.Null(tooShort.GuardMs);

            await InsertAsync(c, "usp_Late", WindowStart.AddHours(1).AddMinutes(40), 1, 4_000, 8_000, 100, ct);
            await RecountAsync(c, ct);
            var (mismatch, mismatchCallMs) = await RouteTimedAsync(c, From, to, ct);
            Assert.Equal((ReadRoute.Raw, ReadRoute.GuardFailed), (mismatch.Route, mismatch.RawReason));
            AssertGuardTimeWithin(mismatch, mismatchCallMs);

            await using (var drop = new NpgsqlCommand($"DROP MATERIALIZED VIEW collect.{IoHourlySampleCounts.ChildOf(TimescaleSupport.ProcedureStatsIoHourlyView)}", c))
            {
                await drop.ExecuteNonQueryAsync(ct);
            }

            var noChild = await RouteAsync(c, From, to, ct);
            Assert.Equal((ReadRoute.Raw, ReadRoute.ChildMissing), (noChild.Route, noChild.RawReason));

            await using (var oldStore = new NpgsqlCommand("DELETE FROM darling_schema_version", c))
            {
                await oldStore.ExecuteNonQueryAsync(ct);
            }

            var oldRung = await RouteAsync(c, From, to, ct);
            Assert.Equal((ReadRoute.Raw, ReadRoute.RungTooOld), (oldRung.Route, oldRung.RawReason));
        });

    private static async Task<RouteNote> RouteAsync(NpgsqlConnection c, DateTime from, DateTime to, CancellationToken ct) =>
        (await RouteTimedAsync(c, from, to, ct)).Note;

    /// <summary>#11356: the guard's time counts from the guard's own start, so it can never exceed the whole call that held it.</summary>
    private static void AssertGuardTimeWithin(RouteNote note, long callMs)
    {
        Assert.NotNull(note.GuardMs);
        Assert.InRange(note.GuardMs.Value, 0, callMs);
    }

    private static async Task<(RouteNote Note, long CallMs)> RouteTimedAsync(NpgsqlConnection c, DateTime from, DateTime to, CancellationToken ct)
    {
        var callStart = System.Diagnostics.Stopwatch.GetTimestamp();
        await using var postgres = NpgsqlDataSource.Create(c.ConnectionString);
        var timeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp);
        await new PgFactCollector(postgres).CollectFactsAsync(new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = DateTime.SpecifyKind(from, DateTimeKind.Utc),
            TimeRangeEnd = DateTime.SpecifyKind(to, DateTimeKind.Utc),
            ServerUtcOffset = TimeSpan.Zero,
            ReadTimeline = timeline
        });
        var callMs = (long)System.Diagnostics.Stopwatch.GetElapsedTime(callStart).TotalMilliseconds;
        return (Assert.Single(timeline.Snapshot().Single(t => t.Stage == ReadTimeline.FamilyStage && t.Name == "procedure_stats").Routes!), callMs);
    }

    /// <summary>The raw read of the same window without the late row, by name.</summary>
    private static async Task<Totals> RawBeforeLateAsync(NpgsqlConnection c, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("DELETE FROM collect.procedure_stats WHERE object_name = 'usp_Late'", c);
        await cmd.ExecuteNonQueryAsync(ct);
        return await RawAsync(c, from, to, ct);
    }

    private static async Task<Totals> RawAsync(NpgsqlConnection c, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(PgFactCollector.ProcedureStatsSql.Replace("FROM procedure_stats", "FROM collect.procedure_stats", StringComparison.Ordinal), c);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = to });
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return new Totals(L(reader, 0), L(reader, 1), L(reader, 2), L(reader, 3), L(reader, 4));
    }

    private static long L(NpgsqlDataReader r, int i) => r.IsDBNull(i) ? 0 : Convert.ToInt64(r.GetValue(i), CultureInfo.InvariantCulture);

    private static async Task<Totals> FactAsync(NpgsqlConnection c, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var postgres = NpgsqlDataSource.Create(c.ConnectionString);
        var pass = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = DateTime.SpecifyKind(from, DateTimeKind.Utc),
            TimeRangeEnd = DateTime.SpecifyKind(to, DateTimeKind.Utc),
            ServerUtcOffset = TimeSpan.Zero,
        };
        var fact = (await new PgFactCollector(postgres).CollectFactsAsync(pass)).Single(f => f.Key == "PROCEDURE_STATS");
        return new Totals(
            (long)fact.Metadata["distinct_procedures"], (long)fact.Metadata["total_executions"], (long)fact.Metadata["total_cpu_time_us"],
            (long)fact.Metadata["total_elapsed_time_us"], (long)fact.Metadata["total_logical_reads"]);
    }

    private static async Task DeleteMiddleAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("DELETE FROM collect.procedure_stats WHERE collection_time >= $1 AND collection_time < $2", c);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, WindowStart.AddHours(1));
        cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, WindowStart.AddHours(3));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertAsync(NpgsqlConnection c, string name, DateTime at, long executions, long cpu, long elapsed, long reads, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            @"INSERT INTO collect.procedure_stats
                  (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                   delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_physical_reads, delta_logical_writes, sample_interval_seconds)
              VALUES ($1, $2, $3, $4, 'SeedDb1', 'dbo', $5, 'h1', $6, $7, $8, $9, 1, 1, 3600)", c);
        cmd.Parameters.AddWithValue(CollectionIdGenerator.Next());
        cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, at);
        cmd.Parameters.AddWithValue(ServerId);
        cmd.Parameters.AddWithValue(ServerName);
        cmd.Parameters.AddWithValue(name);
        cmd.Parameters.AddWithValue(executions);
        cmd.Parameters.AddWithValue(cpu);
        cmd.Parameters.AddWithValue(elapsed);
        cmd.Parameters.AddWithValue(reads);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection c, string view, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", c);
        refresh.Parameters.AddWithValue(WindowStart);
        refresh.Parameters.AddWithValue(WindowStart.AddHours(5));
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task RecountAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(ProcedureStatsHourLedger.RecountSql, c);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WindowStart });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WindowStart.AddHours(10) });
        await using var reader = await command.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
    }

    /// <summary>
    /// Four hours of seed rows (the oracle seed has a restart row and a NULL-interval row), a no-execution row in hour 2, the rollup and its sample-count
    /// child refreshed over them, then the hour ledger counted. With <paramref name="edgeRows"/> a row on each edge of the window is added after the refresh,
    /// so only raw holds it.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection c, bool edgeRows, CancellationToken ct)
    {
        await IoRollupOracleSeed.PlantAsync(c, ct, ServerId, ServerName, WindowStart);
        await InsertAsync(c, "usp_NoExec", WindowStart.AddHours(2).AddMinutes(20), 0, 500, 900, 40, ct);
        await RefreshAsync(c, TimescaleSupport.ProcedureStatsIoHourlyView, ct);
        await RefreshAsync(c, IoHourlySampleCounts.ChildOf(TimescaleSupport.ProcedureStatsIoHourlyView)!, ct);
        if (edgeRows)
        {
            await InsertAsync(c, "usp_Left", WindowStart.AddMinutes(45), 1, 7_000, 9_000, 10, ct);
            await InsertAsync(c, "usp_Right", WindowStart.AddHours(3).AddMinutes(15), 1, 9_000, 9_500, 20, ct);
        }

        await RecountAsync(c, ct);
        await using var since = new NpgsqlCommand($"UPDATE {ProcedureStatsHourLedger.StateTable} SET counted_since = $1", c);
        since.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Unspecified) });
        Assert.Equal(1, await since.ExecuteNonQueryAsync(ct));
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11356 procedure hourly-edges tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11356 procedure hourly-edges tests need TimescaleDB.");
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
            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
