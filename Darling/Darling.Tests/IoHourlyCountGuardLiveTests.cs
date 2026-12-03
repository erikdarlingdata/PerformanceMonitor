/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: each test mints a scratch database, because it materializes continuous aggregates, which no other class sharing the store may see. */
/// <summary>
/// #10226, live: the hourly count guard over the io hourly. The seed is <see cref="IoRollupOracleSeed"/> and the hour ledger is filled from raw, so the ledger,
/// the interval hourly and the io hourly agree for every (server, hour). A raw row then lands in one hour (the ledger counts it) and only the interval hourly
/// refreshes over it: the guard over the interval hourly still passes, and the guard over the io hourly, whose rows stop short of that hour's count, trips on
/// exactly that pair. The guard that names no relation (the statement the guard ran before it could name one) passes in that state, which is why the runner names
/// the relation the panel reads.
/// </summary>
public sealed class IoHourlyCountGuardLiveTests
{
    private const int ServerId = -1022610;
    private const string ServerName = "a10226-count-guard";

    private static readonly DateTime WindowStart = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowEnd = WindowStart.AddHours(IoRollupOracleSeed.Hours);

    private sealed record Source(string Name, string Raw, string State, string Interval, string Io);

    private static readonly Source QueryStats = new(
        "query_stats", "collect.query_stats", QueryStatsHourLedger.StateTable,
        TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView);

    private static readonly Source ProcedureStats = new(
        "procedure_stats", "collect.procedure_stats", ProcedureStatsHourLedger.StateTable,
        TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView);

    [Fact]
    public Task QueryStats_BothViewsPass_WhenTheirCountsEqualTheLedger() => BothViewsPassAsync(QueryStats);

    [Fact]
    public Task ProcedureStats_BothViewsPass_WhenTheirCountsEqualTheLedger() => BothViewsPassAsync(ProcedureStats);

    [Fact]
    public Task QueryStats_TheGuardTripsOnTheIoView_WhenOnlyTheIntervalViewHasRefreshedOverALedgerCountedRow() => TripsOnTheIoViewAsync(QueryStats);

    [Fact]
    public Task ProcedureStats_TheGuardTripsOnTheIoView_WhenOnlyTheIntervalViewHasRefreshedOverALedgerCountedRow() => TripsOnTheIoViewAsync(ProcedureStats);

    private static Task BothViewsPassAsync(Source source) =>
        WithStoreAsync(async (connection, ct) =>
        {
            await SeedAsync(connection, source, ct);

            Assert.Equal(0L, await GuardAsync(connection, source, source.Interval, ct));
            Assert.Equal(0L, await GuardAsync(connection, source, source.Io, ct));
            Assert.Equal(0L, await GuardAsync(connection, source, viewOverride: null, ct));
        });

    private static Task TripsOnTheIoViewAsync(Source source) =>
        WithStoreAsync(async (connection, ct) =>
        {
            await SeedAsync(connection, source, ct);

            /* One more raw row in the second hour of the window, counted into the ledger the way the writer counts it, and only the interval hourly refreshes over it. */
            await InsertLateRowAsync(connection, source, WindowStart.AddHours(1).AddMinutes(40), ct);
            await RecountAsync(connection, source, ct);
            await RefreshAsync(connection, source.Interval, ct);

            Assert.Equal(0L, await GuardAsync(connection, source, source.Interval, ct));
            Assert.Equal(1L, await GuardAsync(connection, source, source.Io, ct));

            /* The statement that names no relation reads the interval hourly, so it passes while the io hourly is behind: it proves nothing about the io hourly. */
            Assert.Equal(0L, await GuardAsync(connection, source, viewOverride: null, ct));

            await RefreshAsync(connection, source.Io, ct);

            Assert.Equal(0L, await GuardAsync(connection, source, source.Io, ct));
        });

    [Fact]
    public Task QueryStats_TheIoChildForm_PassesOnCurrentCounts_AndTripsWhereTheIoHourlyIsOneRowBehind() => IoChildFormAsync(QueryStats);

    [Fact]
    public Task ProcedureStats_TheIoChildForm_PassesOnCurrentCounts_AndTripsWhereTheIoHourlyIsOneRowBehind() => IoChildFormAsync(ProcedureStats);

    [Fact]
    public Task QueryStats_TheIoChildForm_ReadsTheIoChild_NotTheIoHourlysRows() => IoChildFormReadsTheChildAsync(QueryStats);

    [Fact]
    public Task ProcedureStats_TheIoChildForm_ReadsTheIoChild_NotTheIoHourlysRows() => IoChildFormReadsTheChildAsync(ProcedureStats);

    /// <summary>
    /// The child form over the io hourly proves the io hourly through its own child: it passes when the ledger, the io hourly and the child agree, trips on the
    /// pair the io hourly is one row behind (the interval hourly and its child, refreshed over the same row, still pass), passes again once the io hourly refreshes
    /// while the child is still behind (the hour is pending for the child, so it is read from the io hourly), and passes once the child refreshes too.
    /// </summary>
    private static Task IoChildFormAsync(Source source) =>
        WithStoreAsync(async (connection, ct) =>
        {
            var ioChild = IoHourlySampleCounts.ChildOf(source.Io)!;
            var intervalChild = IntervalHourlySampleCounts.ChildOf(source.Interval)!;
            await SeedAsync(connection, source, ct);
            await RefreshAsync(connection, ioChild, ct);
            await RefreshAsync(connection, intervalChild, ct);

            Assert.Equal(0L, await GuardAsync(connection, source, source.Io, ct, withSampleCounts: true));
            Assert.Equal(0L, await GuardAsync(connection, source, source.Interval, ct, withSampleCounts: true));

            /* One more raw row in the second hour of the window, counted into the ledger, and only the interval hourly (and its child) refresh over it. */
            await InsertLateRowAsync(connection, source, WindowStart.AddHours(1).AddMinutes(40), ct);
            await RecountAsync(connection, source, ct);
            await RefreshAsync(connection, source.Interval, ct);
            await RefreshAsync(connection, intervalChild, ct);

            Assert.Equal(0L, await GuardAsync(connection, source, source.Interval, ct, withSampleCounts: true));
            Assert.Equal(1L, await GuardAsync(connection, source, source.Io, ct, withSampleCounts: true));
            Assert.Equal(1L, await GuardAsync(connection, source, source.Io, ct, withSampleCounts: false));

            /* The io hourly refreshes over the row, the child has not: the hour is pending for the child and is read from the io hourly. */
            await RefreshAsync(connection, source.Io, ct);
            Assert.Equal(0L, await GuardAsync(connection, source, source.Io, ct, withSampleCounts: true));

            await RefreshAsync(connection, ioChild, ct);
            Assert.Equal(0L, await GuardAsync(connection, source, source.Io, ct, withSampleCounts: true));
        });

    /// <summary>
    /// The child form reads the child for the hours it holds current: one hour's row is removed from the child's own materialization (no write to the io hourly
    /// logs it), so the child form trips on that pair while the plain form, which sums the io hourly's rows, still passes. That difference is what shows the
    /// statement reads the io child and not the io hourly's rows for those hours. A forced refresh of the child over the window recounts the hour and the child
    /// form passes again.
    /// </summary>
    private static Task IoChildFormReadsTheChildAsync(Source source) =>
        WithStoreAsync(async (connection, ct) =>
        {
            var ioChild = IoHourlySampleCounts.ChildOf(source.Io)!;
            await SeedAsync(connection, source, ct);
            await RefreshAsync(connection, ioChild, ct);
            Assert.Equal(0L, await GuardAsync(connection, source, source.Io, ct, withSampleCounts: true));

            var lostHour = WindowStart.AddHours(1);
            await using (var materialization = new NpgsqlCommand(
                "SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates " +
                "WHERE view_schema = 'collect' AND view_name = $1", connection))
            {
                materialization.Parameters.AddWithValue(ioChild);
                var table = (string)(await materialization.ExecuteScalarAsync(ct))!;
                await using var delete = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = $1 AND bucket = $2", connection);
                delete.Parameters.AddWithValue(ServerId);
                delete.Parameters.AddWithValue(NpgsqlDbType.Timestamp, lostHour);
                Assert.Equal(1, await delete.ExecuteNonQueryAsync(ct));
            }

            Assert.Equal(0L, await GuardAsync(connection, source, source.Io, ct, withSampleCounts: false));
            Assert.Equal(1L, await GuardAsync(connection, source, source.Io, ct, withSampleCounts: true));

            await using (var force = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{ioChild}'::regclass, $1::timestamp, $2::timestamp, force => true)", connection))
            {
                force.Parameters.AddWithValue(NpgsqlDbType.Timestamp, WindowStart);
                force.Parameters.AddWithValue(NpgsqlDbType.Timestamp, WindowEnd.AddHours(1));
                await force.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(0L, await GuardAsync(connection, source, source.Io, ct, withSampleCounts: true));
        });

    private static async Task<long> GuardAsync(NpgsqlConnection connection, Source source, string? viewOverride, CancellationToken ct, bool withSampleCounts = false)
    {
        var sql = viewOverride is null
            ? IntervalRollupCountGuard.SqlFor(source.Name, withUnregisteredServers: false, withSampleCounts: false)
            : IntervalRollupCountGuard.SqlFor(source.Name, withUnregisteredServers: false, withSampleCounts, viewOverride);
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WindowStart });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WindowEnd });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task SeedAsync(NpgsqlConnection connection, Source source, CancellationToken ct)
    {
        await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, WindowStart);
        await RefreshAsync(connection, source.Interval, ct);
        await RefreshAsync(connection, source.Io, ct);

        /* The ledger counts the rollup's population (a zero-interval row is in neither) and covers every hour the seed plants. */
        await RecountAsync(connection, source, ct);
        await using var since = new NpgsqlCommand($"UPDATE {source.State} SET counted_since = $1", connection);
        since.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Unspecified) });
        Assert.Equal(1, await since.ExecuteNonQueryAsync(ct));
    }

    /// <summary>Plays the writer's part: recounts every hour the seed and the late row plant into from raw.</summary>
    private static async Task RecountAsync(NpgsqlConnection connection, Source source, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(source.Name == "query_stats" ? QueryStatsHourLedger.RecountSql : ProcedureStatsHourLedger.RecountSql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WindowStart });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WindowEnd.AddHours(1) });
        await using var reader = await command.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
    }

    private static async Task InsertLateRowAsync(NpgsqlConnection connection, Source source, DateTime at, CancellationToken ct)
    {
        var key = source.Name == "query_stats" ? "query_hash, sql_handle" : "schema_name, object_name, sql_handle";
        var values = source.Name == "query_stats" ? "'0xQHA', 'h1'" : "'dbo', 'usp_A', 'h1'";
        await using var command = new NpgsqlCommand(
            $@"INSERT INTO {source.Raw}
                   (collection_id, collection_time, server_id, server_name, database_name, {key},
                    delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_physical_reads, delta_logical_writes, sample_interval_seconds)
               VALUES ($1, $2, $3, $4, 'SeedDb1', {values}, 3, 40, 80, 100, 10, 8, 3600)",
            connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(WindowStart);
        refresh.Parameters.AddWithValue(WindowEnd.AddHours(1));
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Mints a scratch TimescaleDB store with the continuous aggregates and this class's server registered, and runs the body on it.</summary>
    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10226 count guard tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #10226 count guard tests need TimescaleDB.");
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
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt), CultureInfo.InvariantCulture);
                Assert.Equal(0L, schedulers);
            });
        }
    }
}
