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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Live pins for V323 (#9960), the hourly sample-count children of the interval hourlies (<see cref="IntervalHourlySampleCounts"/>), and for the
/// hour ledger guard's form that reads them (<see cref="IntervalRollupCountGuard.SqlFor(string, bool, bool)"/>). Every fact compares that form
/// with the plain form on the same plant, so "today's verdict" is measured, not restated.
///
/// <para>The cases: the rung on an existing store creates both children empty and their refresh fills them; a store without TimescaleDB gets
/// nothing and keeps the plain form; with the child filled the verdict equals the plain form's when it passes and when it fails; a child behind
/// its parent reads the parent for the hours it is behind, and a ledger ahead of both keeps the read on raw; a parent hour that loses rows is
/// not passed on the child's stale count and the child's next refresh recounts it; an unfilled or partly filled child reads the parent for the
/// hours it has not materialized.</para>
///
/// <para><b>#1776 own-store</b>: each fact mints a scratch database because it materializes continuous aggregates, so the class is not in the
/// <c>live-postgres</c> collection. The TimescaleDB scheduler is stopped, so only the facts' own refresh calls move a watermark.</para>
/// </summary>
public sealed class IntervalHourlySampleCountsLiveTests
{
    private const int ServerA = -960101;
    private const int ServerB = -960102;
    private const string NameA = "CountsServerA";
    private const string NameB = "CountsServerB";

    /// <summary>Fixed anchor, never wall-clock relative: three whole hours, [H1, H2).</summary>
    private static readonly DateTime H1 = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime H2 = H1.AddHours(3);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheRungOnAnExistingStore_CreatesBothChildrenEmpty_AndTheirRefreshFillsThem()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the V323 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);
            await PlantHoursAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, H1, H2, ct);

            /* A store one rung behind whose parents hold rows: no children, the version rows stop at V322. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, IntervalHourlySampleCounts.Version - 1, ct);
            await ExecuteAsync(connection, "DELETE FROM darling_schema_version WHERE version >= " + IntervalHourlySampleCounts.Version.ToString(CultureInfo.InvariantCulture), ct);
            Assert.False(await RelationExistsAsync(connection, IntervalHourlySampleCounts.QueryStatsView, ct));
            Assert.False(await RelationExistsAsync(connection, IntervalHourlySampleCounts.ProcedureStatsView, ct));
            Assert.Equal(IntervalHourlySampleCounts.Version - 1, await ProbedVersionAsync(connection, ct));

            var applied = await PgMigrations.MigrateAsync(connection, ct);

            /* V323 and every rung above it run again. */
            Assert.Equal(StorageVersion.SchemaVersion - IntervalHourlySampleCounts.Version + 1, applied);
            foreach (var view in new[] { IntervalHourlySampleCounts.QueryStatsView, IntervalHourlySampleCounts.ProcedureStatsView })
            {
                Assert.True(await RelationExistsAsync(connection, view, ct), view);
                Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{view}", ct));
                Assert.Equal(1L, await ScalarAsync(connection,
                    $"SELECT count(*) FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{view}' AND materialized_only", ct));
                Assert.Null(await WatermarkAsync(connection, view, ct));
            }

            Assert.Equal(StorageVersion.SchemaVersion, await ProbedVersionAsync(connection, ct));

            /* The ensure sweep gives each child its refresh policy, first started on its own minute. */
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal((long)IntervalHourlySampleCounts.QueryStatsRefreshMinute, await PolicyMinuteAsync(connection, IntervalHourlySampleCounts.QueryStatsView, ct));
            Assert.Equal((long)IntervalHourlySampleCounts.ProcedureStatsRefreshMinute, await PolicyMinuteAsync(connection, IntervalHourlySampleCounts.ProcedureStatsView, ct));

            await RefreshAsync(connection, IntervalHourlySampleCounts.QueryStatsView, H1, H2, ct);

            Assert.Equal(H2, await WatermarkAsync(connection, IntervalHourlySampleCounts.QueryStatsView, ct));
            Assert.Equal(6L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{IntervalHourlySampleCounts.QueryStatsView}", ct));
            /* The child's rows are the parent's per-hour sums, both ways. */
            Assert.Equal(0L, await ScalarAsync(connection, $@"
SELECT count(*) FROM (
    (SELECT server_id, server_name, bucket, n FROM collect.{IntervalHourlySampleCounts.QueryStatsView}
     EXCEPT SELECT server_id, server_name, bucket, sum(sample_count) FROM collect.query_stats_interval_hourly GROUP BY 1, 2, 3)
    UNION ALL
    (SELECT server_id, server_name, bucket, sum(sample_count) FROM collect.query_stats_interval_hourly GROUP BY 1, 2, 3
     EXCEPT SELECT server_id, server_name, bucket, n FROM collect.{IntervalHourlySampleCounts.QueryStatsView})) AS d", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AStoreWithoutTimescaleDb_GetsNoChildren_ReadsAsTheTopRung_AndTheRunnerProbeFindsNoChild()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the V323 live tests.");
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

            Assert.False(await RelationExistsAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, ct));
            Assert.False(await RelationExistsAsync(connection, TimescaleSupport.ProcedureStatsIntervalHourlyView, ct));
            Assert.False(await RelationExistsAsync(connection, IntervalHourlySampleCounts.QueryStatsView, ct));
            Assert.False(await RelationExistsAsync(connection, IntervalHourlySampleCounts.ProcedureStatsView, ct));
            Assert.Equal(StorageVersion.SchemaVersion, await ProbedVersionAsync(connection, ct));

            /* The runner's probe finds no child, so it compiles the plain form. */
            foreach (var source in new[] { "query_stats", "procedure_stats" })
            {
                await using var probe = new NpgsqlCommand(ComposePanelRunner.SampleCountViewProbeSql, connection);
                probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = "collect." + IntervalRollupCountGuard.SampleCountViewFor(source) });
                Assert.False((bool)(await probe.ExecuteScalarAsync(ct))!);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task WithTheChildFilled_TheGuardGivesThePlainFormsVerdict_WhenItPassesAndWhenItFails()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the V323 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);
            await PlantHoursAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, H1, H2, ct);
            await RecountAsync(connection, ct);
            await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, H1, ct);
            await RefreshAsync(connection, IntervalHourlySampleCounts.QueryStatsView, H1, H2, ct);
            Assert.Equal(H2, await WatermarkAsync(connection, IntervalHourlySampleCounts.QueryStatsView, ct));
            Assert.Equal(0L, await PendingParentEntriesAsync(connection, ct));
            var scope = new[] { NameA, NameB };

            await AssertSameVerdictAsync(connection, 0L, scope, ct);
            await AssertSameVerdictAsync(connection, 0L, null, ct);

            /* A row counted into the ledger after both refreshes: the ledger is ahead of the parent and the child, one pair disagrees, and the read stays on raw. */
            await PlantAsync(connection, ct, ServerA, NameA, H1.AddHours(1).AddMinutes(50), 3600, "0xCA1");
            await RecountAsync(connection, ct);
            await AssertSameVerdictAsync(connection, 1L, scope, ct);
            await AssertSameVerdictAsync(connection, 1L, null, ct);

            /* A second ledger count ahead of both rollups: two pairs now. */
            await ExecuteAsync(connection,
                $"UPDATE collect.query_stats_hour_ledger SET n = n + 5 WHERE server_id = {ServerB} AND bucket = '2026-01-05 02:00:00'", ct);
            await AssertSameVerdictAsync(connection, 2L, null, ct);

            /* A window before counted_since is uncovered in both forms. */
            await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, H1.AddHours(1), ct);
            await AssertSameVerdictAsync(connection, IntervalRollupCountGuard.UncoveredResult, null, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    [Fact]
    public async Task AChildBehindItsParent_ReadsTheParentForTheHoursItIsBehind_AndALedgerAheadOfBothKeepsTheReadOnRaw()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the V323 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);
            await PlantHoursAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, H1, H2, ct);
            await RecountAsync(connection, ct);
            await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, H1, ct);
            await RefreshAsync(connection, IntervalHourlySampleCounts.QueryStatsView, H1, H2, ct);

            /* A late row in a middle hour: the ledger counts it, the parent refreshes over it, the child does not. The child's count for that hour
               is stale, and the parent's rewrite of the hour is pending for the child, so the guard reads that hour from the parent and passes as
               the plain form does. */
            var lateHour = H1.AddHours(1);
            await PlantAsync(connection, ct, ServerA, NameA, lateHour.AddMinutes(50), 3600, "0xCA1");
            await RecountAsync(connection, ct);
            await AssertSameVerdictAsync(connection, 1L, null, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, H1, H2, ct);
            Assert.True(await PendingParentEntriesAsync(connection, ct) > 0, "the parent's rewrite of the hour is logged for the child");
            Assert.Equal(2L, await ChildNAsync(connection, ServerA, lateHour, ct));
            Assert.Equal(3L, await LedgerNAsync(connection, ServerA, lateHour, ct));
            await AssertSameVerdictAsync(connection, 0L, null, ct);

            /* The child's next refresh recounts the hour, and nothing is pending. */
            await RefreshAsync(connection, IntervalHourlySampleCounts.QueryStatsView, H1, H2, ct);
            Assert.Equal(3L, await ChildNAsync(connection, ServerA, lateHour, ct));
            Assert.Equal(0L, await PendingParentEntriesAsync(connection, ct));
            await AssertSameVerdictAsync(connection, 0L, null, ct);

            /* A new hour past the child's watermark: the parent has it, the child does not, and the guard reads it from the parent. */
            var wide = H2.AddHours(1);
            await PlantAsync(connection, ct, ServerB, NameB, H2.AddMinutes(15), 3600, "0xCB1");
            await RecountAsync(connection, ct);
            await AssertSameVerdictAsync(connection, 1L, null, ct, to: wide);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, H1, wide, ct);
            Assert.Equal(H2, await WatermarkAsync(connection, IntervalHourlySampleCounts.QueryStatsView, ct));
            await AssertSameVerdictAsync(connection, 0L, null, ct, to: wide);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    [Fact]
    public async Task AParentHourThatLosesRows_IsNotPassedOnTheChildsStaleCount_AndTheChildsNextRefreshRecountsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the V323 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);
            await PlantHoursAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, H1, H2, ct);
            await RecountAsync(connection, ct);
            await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, H1, ct);
            await RefreshAsync(connection, IntervalHourlySampleCounts.QueryStatsView, H1, H2, ct);
            await AssertSameVerdictAsync(connection, 0L, null, ct);

            /* One rollup row of a middle hour goes from the parent's materialization while raw and the ledger keep it: a rebuild that lost rows. The
               child still holds the hour's old count, which equals the ledger, and the guard does not pass on it. */
            var shrunk = H1.AddHours(1);
            var parentMaterialization = await MaterializationOfAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, ct);
            await ExecuteAsync(connection,
                $"DELETE FROM {parentMaterialization} WHERE server_id = {ServerA} AND bucket = '{shrunk:yyyy-MM-dd HH:mm:ss}' AND query_hash = '0xCA2'", ct);
            Assert.Equal(2L, await ChildNAsync(connection, ServerA, shrunk, ct));
            Assert.Equal(2L, await LedgerNAsync(connection, ServerA, shrunk, ct));
            Assert.True(await PendingParentEntriesAsync(connection, ct) > 0, "the parent's lost rows are logged for the child");
            await AssertSameVerdictAsync(connection, 1L, null, ct);

            /* The child's next refresh recounts the hour from the parent, and the guard still fails it, now from the child. */
            await RefreshAsync(connection, IntervalHourlySampleCounts.QueryStatsView, H1, H2, ct);
            Assert.Equal(1L, await ChildNAsync(connection, ServerA, shrunk, ct));
            Assert.Equal(0L, await PendingParentEntriesAsync(connection, ct));
            await AssertSameVerdictAsync(connection, 1L, null, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    [Fact]
    public async Task AnUnfilledOrPartlyFilledChild_ReadsTheParentForTheHoursItHasNotMaterialized_WithThePlainFormsVerdict()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the V323 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);
            await PlantHoursAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, H1, H2, ct);
            await RecountAsync(connection, ct);
            await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, H1, ct);

            /* Never refreshed: no watermark, so every hour reads the parent. */
            Assert.Null(await WatermarkAsync(connection, IntervalHourlySampleCounts.QueryStatsView, ct));
            await AssertSameVerdictAsync(connection, 0L, null, ct);
            await PlantAsync(connection, ct, ServerA, NameA, H1.AddMinutes(40), 3600, "0xCA1");
            await RecountAsync(connection, ct);
            await AssertSameVerdictAsync(connection, 1L, null, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, H1, H2, ct);
            await AssertSameVerdictAsync(connection, 0L, null, ct);

            /* Refreshed over the last hour only: the child holds that hour, its watermark is the window end, and the two earlier hours are still in
               its own invalidation log. Read from the child they would be four missing pairs; the guard reads them from the parent and passes. */
            await RefreshAsync(connection, IntervalHourlySampleCounts.QueryStatsView, H2.AddHours(-1), H2, ct);
            Assert.Equal(H2, await WatermarkAsync(connection, IntervalHourlySampleCounts.QueryStatsView, ct));
            Assert.Equal(2L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{IntervalHourlySampleCounts.QueryStatsView}", ct));
            await AssertSameVerdictAsync(connection, 0L, null, ct);
            await PlantAsync(connection, ct, ServerB, NameB, H1.AddMinutes(40), 3600, "0xCB1");
            await RecountAsync(connection, ct);
            await AssertSameVerdictAsync(connection, 1L, null, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    /// <summary>The plain form and the sample-count form return <paramref name="expected"/> on the same snapshot.</summary>
    private static async Task AssertSameVerdictAsync(NpgsqlConnection connection, long expected, string[]? scope, CancellationToken ct, DateTime? to = null)
    {
        Assert.Equal(expected, await GuardAsync(connection, scope, withSampleCounts: false, ct, to));
        Assert.Equal(expected, await GuardAsync(connection, scope, withSampleCounts: true, ct, to));
    }

    private static async Task<long> GuardAsync(NpgsqlConnection connection, string[]? servers, bool withSampleCounts, CancellationToken ct, DateTime? to = null)
    {
        await using var command = new NpgsqlCommand(IntervalRollupCountGuard.SqlFor("query_stats", withUnregisteredServers: false, withSampleCounts), connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = H1 });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = to ?? H2 });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = servers is null ? DBNull.Value : servers });
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>Migrates the scratch store, makes the rollups and their children, stops the TimescaleDB scheduler and registers the servers.</summary>
    private static async Task PrepareStoreAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.True(timescaleEnabled, "The V323 live tests need TimescaleDB on DARLING_TEST_PG.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerA, NameA, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerB, NameB, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        Assert.True(await RelationExistsAsync(connection, IntervalHourlySampleCounts.QueryStatsView, ct));
        Assert.True(await RelationExistsAsync(connection, IntervalHourlySampleCounts.ProcedureStatsView, ct));
    }

    /// <summary>Two servers over the three hours, two query hashes for A and one for B in each.</summary>
    private static async Task PlantHoursAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        for (var h = 0; h < 3; h++)
        {
            await PlantAsync(connection, ct, ServerA, NameA, H1.AddHours(h).AddMinutes(5), 3600, "0xCA1");
            await PlantAsync(connection, ct, ServerA, NameA, H1.AddHours(h).AddMinutes(25), 3600, "0xCA2");
            await PlantAsync(connection, ct, ServerB, NameB, H1.AddHours(h).AddMinutes(15), 3600, "0xCB1");
        }
    }

    private static Task RecountAsync(NpgsqlConnection connection, CancellationToken ct) =>
        QueryStatsLedgerSeed.RecountAsync(connection, H1, H2.AddHours(1), ct);

    private static async Task PlantAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, DateTime at, int? intervalSeconds, string queryHash)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'CountsDb', $5, $5, 1000, 900, 1, $6)", connection);
        insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DarlingMcpTestData.TruncateToSeconds(at) });
        insert.Parameters.AddWithValue(serverId);
        insert.Parameters.AddWithValue(serverName);
        insert.Parameters.AddWithValue(queryHash);
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = intervalSeconds.HasValue ? intervalSeconds.Value : DBNull.Value });
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task<DateTime?> WatermarkAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(RollupMaterializationWatermark.WatermarkSql(view), connection);
        return await command.ExecuteScalarAsync(ct) is DateTime w ? w : null;
    }

    /// <summary>The entries the parent's materialization has logged for its child since the child's last refresh.</summary>
    private static Task<long> PendingParentEntriesAsync(NpgsqlConnection connection, CancellationToken ct) =>
        ScalarAsync(connection, $@"
SELECT count(*) FROM _timescaledb_catalog.continuous_aggs_hypertable_invalidation_log AS g
JOIN _timescaledb_catalog.continuous_agg AS p ON g.hypertable_id = p.mat_hypertable_id
WHERE p.user_view_schema = 'collect' AND p.user_view_name = '{TimescaleSupport.QueryStatsIntervalHourlyView}'", ct);

    private static async Task<string> MaterializationOfAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates " +
            "WHERE view_schema = 'collect' AND view_name = $1", connection);
        command.Parameters.AddWithValue(view);
        return (string)(await command.ExecuteScalarAsync(ct))!;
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

    private static Task<long> ChildNAsync(NpgsqlConnection connection, int serverId, DateTime bucket, CancellationToken ct) =>
        ScalarAsync(connection, string.Create(CultureInfo.InvariantCulture,
            $"SELECT coalesce((SELECT n FROM collect.{IntervalHourlySampleCounts.QueryStatsView} WHERE server_id = {serverId} AND bucket = '{bucket:yyyy-MM-dd HH:mm:ss}'), 0)"), ct);

    private static Task<long> LedgerNAsync(NpgsqlConnection connection, int serverId, DateTime bucket, CancellationToken ct) =>
        ScalarAsync(connection, string.Create(CultureInfo.InvariantCulture,
            $"SELECT coalesce((SELECT n FROM collect.query_stats_hour_ledger WHERE server_id = {serverId} AND bucket = '{bucket:yyyy-MM-dd HH:mm:ss}'), 0)"), ct);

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
