/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Tests;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Live pins for V331 (#10226), the hourly sample-count children of the io hourlies (<see cref="IoHourlySampleCounts"/>): the rung on an existing store
/// creates both children empty, the ensure sweep gives each its refresh policy on its own minute, its refresh fills it with the io hourly's per-hour sums,
/// a store without TimescaleDB gets nothing and reads as the top rung, and the runner's probe finds no child there.
///
/// <para><b>#1776 own-store</b>: each fact mints a scratch database because it materializes continuous aggregates, so the class is not in the
/// <c>live-postgres</c> collection. The TimescaleDB scheduler is stopped, so only the facts' own refresh calls move a watermark.</para>
/// </summary>
public sealed class IoHourlySampleCountsLiveTests
{
    private const int ServerId = -1022620;
    private const string ServerName = "a10226-io-counts";

    private static readonly DateTime WindowStart = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowEnd = WindowStart.AddHours(IoRollupOracleSeed.Hours);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheRungOnAnExistingStore_CreatesBothIoChildrenEmpty_AndTheirRefreshFillsThemWithTheIoHourlysSums()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the V331 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, WindowStart);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, ct);

            /* A store one rung behind whose parents hold rows: no children, the version rows stop at V329. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, IoHourlySampleCounts.Version - 1, ct);
            await ExecuteAsync(connection, "DELETE FROM darling_schema_version WHERE version >= " + IoHourlySampleCounts.Version.ToString(CultureInfo.InvariantCulture), ct);
            Assert.False(await RelationExistsAsync(connection, IoHourlySampleCounts.QueryStatsView, ct));
            Assert.False(await RelationExistsAsync(connection, IoHourlySampleCounts.ProcedureStatsView, ct));
            Assert.Equal(IoHourlySampleCounts.Version - 1, await ProbedVersionAsync(connection, ct));

            var applied = await PgMigrations.MigrateAsync(connection, ct);

            /* V331 and every rung above it run again. */
            Assert.Equal(StorageVersion.SchemaVersion - IoHourlySampleCounts.Version + 1, applied);
            foreach (var (parent, child, _) in IoHourlySampleCounts.Pairs)
            {
                Assert.True(await RelationExistsAsync(connection, child, ct), child);
                Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{child}", ct));
                Assert.Equal(1L, await ScalarAsync(connection,
                    $"SELECT count(*) FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{child}' AND materialized_only", ct));
                Assert.Equal(parent, TimescaleSupport.RefreshSourceRelationFor(
                    parent == TimescaleSupport.QueryStatsIoHourlyView ? IoHourlySampleCounts.CreateQueryStatsSql : IoHourlySampleCounts.CreateProcedureStatsSql));
            }

            Assert.Equal(StorageVersion.SchemaVersion, await ProbedVersionAsync(connection, ct));

            /* The ensure sweep gives each child its refresh policy, first started on its own minute. */
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal((long)IoHourlySampleCounts.QueryStatsRefreshMinute, await PolicyMinuteAsync(connection, IoHourlySampleCounts.QueryStatsView, ct));
            Assert.Equal((long)IoHourlySampleCounts.ProcedureStatsRefreshMinute, await PolicyMinuteAsync(connection, IoHourlySampleCounts.ProcedureStatsView, ct));

            foreach (var (parent, child, _) in IoHourlySampleCounts.Pairs)
            {
                await RefreshAsync(connection, child, ct);
                Assert.True(await ScalarAsync(connection, $"SELECT count(*) FROM collect.{child}", ct) > 0, child);

                /* The child's rows are the parent's per-hour sums, both ways. */
                Assert.Equal(0L, await ScalarAsync(connection, $@"
SELECT count(*) FROM (
    (SELECT server_id, server_name, bucket, n FROM collect.{child}
     EXCEPT SELECT server_id, server_name, bucket, sum(sample_count) FROM collect.{parent} GROUP BY 1, 2, 3)
    UNION ALL
    (SELECT server_id, server_name, bucket, sum(sample_count) FROM collect.{parent} GROUP BY 1, 2, 3
     EXCEPT SELECT server_id, server_name, bucket, n FROM collect.{child})) AS d", ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    /// <summary>
    /// The coverage cycle's child probe (<see cref="RollupCoverage.IoChildFloors"/>): one <c>min(bucket)</c> per child. A child created WITH NO DATA that has refreshed only its
    /// policy window names that later first hour, and <see cref="RollupCoverage.IoChildCovers"/> keeps a window that starts before it off the io hourly (the compose raw edges stay
    /// on the interval hourly) until the child's floor reaches the window. A caller that reads the floors of some views only (the inline set) reads no child. A child the store
    /// cannot read (dropped between the rung and the ensure sweep) has no entry, the probe does not fail, and the other child keeps its own.
    /// </summary>
    [Fact]
    public async Task TheCoverageProbe_NamesAChildsFirstHour_SkipsTheChildrenForAnInlineSetCaller_AndLeavesAnUnreadableChildWithoutAnEntry()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the V331 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, WindowStart);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, ct);

            /* The query child holds the window's last two hours only (a store whose policy window has not reached further back); the procedure child holds all of it. */
            var childStart = WindowStart.AddHours(2);
            await RefreshAsync(connection, IoHourlySampleCounts.QueryStatsView, ct, childStart);
            await RefreshAsync(connection, IoHourlySampleCounts.ProcedureStatsView, ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            var measured = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);

            Assert.Equal(childStart, measured.IoChildFloors[IoHourlySampleCounts.QueryStatsView]);
            Assert.Equal(WindowStart, measured.IoChildFloors[IoHourlySampleCounts.ProcedureStatsView]);
            Assert.NotNull(measured.FloorOf(TimescaleSupport.QueryStatsIoHourlyView));

            /* A window that starts before the child's first hour is not covered; from that hour on it is. A child that reaches the io hourly's floor covers any later start. */
            Assert.False(measured.IoChildCovers(TimescaleSupport.QueryStatsIoHourlyView, WindowStart.AddHours(1)));
            Assert.True(measured.IoChildCovers(TimescaleSupport.QueryStatsIoHourlyView, childStart));
            Assert.True(measured.IoChildCovers(TimescaleSupport.ProcedureStatsIoHourlyView, WindowStart.AddHours(1)));

            /* A caller that reads the floors of some views only does not route the compose raw edges, so it reads no child. */
            var inline = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, new[] { TimescaleSupport.QueryStatsIntervalHourlyView }, ct);
            Assert.Empty(inline.IoChildFloors);
            Assert.False(inline.IoChildCovers(TimescaleSupport.ProcedureStatsIoHourlyView, WindowStart.AddHours(1)));

            /* An unreadable child has no entry, so it covers nothing, and the probe neither fails nor drops the other child's floor. */
            await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW collect.{IoHourlySampleCounts.QueryStatsView}", ct);
            var afterDrop = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
            Assert.False(afterDrop.IoChildFloors.ContainsKey(IoHourlySampleCounts.QueryStatsView));
            Assert.Equal(WindowStart, afterDrop.IoChildFloors[IoHourlySampleCounts.ProcedureStatsView]);
            Assert.False(afterDrop.IoChildCovers(TimescaleSupport.QueryStatsIoHourlyView, childStart.AddHours(1)));
            Assert.True(afterDrop.IoChildCovers(TimescaleSupport.ProcedureStatsIoHourlyView, WindowStart.AddHours(1)));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    /// <summary>
    /// The children's floors cost a full coverage cycle one statement, the earlier-floor read it runs anyway (<see cref="TimescaleSupport.EarlierFloorMarker"/>),
    /// and never a <c>min(bucket)</c> round trip per child. Counted on the product's real command stream (<see cref="NpgsqlCommandCounter"/>, scoped to the scratch
    /// database), after a control command proves the listener sees it.
    /// </summary>
    [Fact]
    public async Task AFullCoverageCycle_ReadsBothChildFloors_InOneStatement_NotOnePerChild()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the V331 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, WindowStart);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, ct);
            var childStart = WindowStart.AddHours(2);
            await RefreshAsync(connection, IoHourlySampleCounts.QueryStatsView, ct, childStart);
            await RefreshAsync(connection, IoHourlySampleCounts.ProcedureStatsView, ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            _ = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);

            using var childReads = new NpgsqlCommandCounter(scratch.DatabaseName, "_io_hour_counts", "min(");
            using var control = new NpgsqlCommandCounter(scratch.DatabaseName, "io_child_probe_count_control");
            await ExecuteAsync(connection, "SELECT 1 AS io_child_probe_count_control", ct);
            Assert.True(control.Count == 1, $"The Npgsql activity listener counted {control.Count} control commands instead of 1, so its child-read count would mean nothing.");

            var warm = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);

            Assert.Equal(childStart, warm.IoChildFloors[IoHourlySampleCounts.QueryStatsView]);
            Assert.Equal(WindowStart, warm.IoChildFloors[IoHourlySampleCounts.ProcedureStatsView]);
            Assert.Equal(1, childReads.Count);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    /// <summary>
    /// A frozen rollup (<see cref="TimescaleSupport.FrozenRollupAggregates"/>) takes no earlier-floor column in a warm coverage cycle: nothing refreshes it,
    /// so nothing fills a bucket before its cached floor. The frozen query_stats hourly here holds rows from an hour past its first chunk's start, the shape
    /// that puts any other served view in the earlier-floor read. Counted on the product's real command stream.
    /// </summary>
    [Fact]
    public async Task AWarmCoverageCycle_ReadsNoEarlierFloorOfAFrozenRollup()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the V331 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, WindowStart);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsHourlyView, ct, WindowStart.AddHours(1));

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            var cold = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
            Assert.Equal(WindowStart.AddHours(1), cold.FloorOf(TimescaleSupport.QueryStatsHourlyView));

            using var frozenEarlier = new NpgsqlCommandCounter(scratch.DatabaseName, TimescaleSupport.EarlierFloorMarker, $"collect.{TimescaleSupport.QueryStatsHourlyView} AS m");
            using var control = new NpgsqlCommandCounter(scratch.DatabaseName, "frozen_earlier_count_control");
            await ExecuteAsync(connection, "SELECT 1 AS frozen_earlier_count_control", ct);
            Assert.True(control.Count == 1, $"The Npgsql activity listener counted {control.Count} control commands instead of 1, so its earlier-floor count would mean nothing.");

            var warm = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);

            Assert.Equal(WindowStart.AddHours(1), warm.FloorOf(TimescaleSupport.QueryStatsHourlyView));
            Assert.Equal(0, frozenEarlier.Count);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    [Fact]
    public async Task AStoreWithoutTimescaleDb_GetsNoIoChildren_ReadsAsTheTopRung_AndTheRunnerProbeFindsNoChild()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the V331 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            /* The ladder alone, and no TimescaleDB extension: the store a plain PostgreSQL install has. */
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb'", ct));

            Assert.False(await RelationExistsAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct));
            Assert.False(await RelationExistsAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, ct));
            Assert.False(await RelationExistsAsync(connection, IoHourlySampleCounts.QueryStatsView, ct));
            Assert.False(await RelationExistsAsync(connection, IoHourlySampleCounts.ProcedureStatsView, ct));
            Assert.Equal(StorageVersion.SchemaVersion, await ProbedVersionAsync(connection, ct));

            /* The runner's probe finds no child for either relation, so it compiles the plain form. */
            foreach (var source in new[] { "query_stats", "procedure_stats" })
            {
                foreach (var relation in new[] { IntervalRollupCountGuard.IntervalViewFor(source), IntervalRollupCountGuard.IoViewFor(source) })
                {
                    await using var probe = new NpgsqlCommand(ComposePanelRunner.SampleCountViewProbeSql, connection);
                    probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = "collect." + IntervalRollupCountGuard.SampleCountViewFor(source, relation) });
                    Assert.False((bool)(await probe.ExecuteScalarAsync(ct))!);
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Migrates the scratch store, makes the rollups and their children, stops the TimescaleDB scheduler and registers the server.</summary>
    private static async Task PrepareStoreAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.True(timescaleEnabled, "The V331 live tests need TimescaleDB on DARLING_TEST_PG.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        Assert.True(await RelationExistsAsync(connection, IoHourlySampleCounts.QueryStatsView, ct));
        Assert.True(await RelationExistsAsync(connection, IoHourlySampleCounts.ProcedureStatsView, ct));
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, CancellationToken ct, DateTime? from = null)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from ?? WindowStart);
        refresh.Parameters.AddWithValue(WindowEnd.AddHours(1));
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> PolicyMinuteAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
SELECT extract(minute FROM j.initial_start AT TIME ZONE 'UTC')::bigint
FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS a
  ON (a.view_schema = j.hypertable_schema AND a.view_name = j.hypertable_name)
  OR (a.materialization_hypertable_schema = j.hypertable_schema AND a.materialization_hypertable_name = j.hypertable_name)
WHERE a.view_schema = 'collect' AND a.view_name = $1 AND j.proc_name = 'policy_refresh_continuous_aggregate'", connection);
        command.Parameters.AddWithValue(view);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<bool> RelationExistsAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT to_regclass('collect.{view}') IS NOT NULL", connection);
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<int> ProbedVersionAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var method = typeof(ViewerDataService).GetMethod("MapProbedSchemaVersion", BindingFlags.NonPublic | BindingFlags.Static)!;
        var arity = method.GetParameters().Length;
        await using var command = new NpgsqlCommand(ViewerDataService.StoreSchemaProbeSql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        var sentinels = new object[arity];
        for (var i = 0; i < arity; i++)
        {
            sentinels[i] = reader.GetBoolean(i);
        }

        return (int)method.Invoke(null, sentinels)!;
    }

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task NoScheduler(NpgsqlConnection cleanup, CancellationToken cleanupCt)
    {
        await using var probe = new NpgsqlCommand(
            "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
            "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
        Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt), CultureInfo.InvariantCulture));
    }
}
