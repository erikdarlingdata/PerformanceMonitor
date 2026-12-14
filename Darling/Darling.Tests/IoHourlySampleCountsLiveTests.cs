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

    /// <summary>
    /// #11477: a store built at the previous policy (one hour of end offset, the io hourly on :07 and its query child on :11) takes this build's policy from
    /// the converge pass on its first start, and the next start rewrites nothing. The policy a fresh store gets is read back from the store as the product's
    /// own create path made it, so the test asks for the same end offset and minutes a new store has, not for a restated figure. The procedure io hourly and
    /// its child keep their policies, because the pass names the views whose end offset is their own.
    /// </summary>
    [Fact]
    public async Task TheConvergePass_MovesAStoreBuiltAtTheOneHourEndOffsetOntoTheShippedPolicy_Once_AndTheNextStartRewritesNothing()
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

            var query = TimescaleSupport.QueryStatsIoHourlyView;
            var queryChild = IoHourlySampleCounts.QueryStatsView;
            var procedure = TimescaleSupport.ProcedureStatsIoHourlyView;
            var procedureChild = IoHourlySampleCounts.ProcedureStatsView;

            var shippedQuery = await PolicyOfAsync(connection, query, ct);
            var shippedQueryChild = await PolicyOfAsync(connection, queryChild, ct);
            var procedureBefore = await PolicyOfAsync(connection, procedure, ct);
            var procedureChildBefore = await PolicyOfAsync(connection, procedureChild, ct);

            /* The store as the previous build left it: one hour of end offset, the io hourly on :07 and its query child on :11. */
            const long oneHour = 3600;
            await SetPolicyAsync(connection, query, "1 hour", 7, ct);
            await SetPolicyAsync(connection, queryChild, "1 hour", 11, ct);
            Assert.Equal((oneHour, 7), await PolicyOfAsync(connection, query, ct));
            Assert.Equal((oneHour, 11), await PolicyOfAsync(connection, queryChild, ct));
            Assert.NotEqual(shippedQuery, await PolicyOfAsync(connection, query, ct));
            Assert.NotEqual(shippedQueryChild, await PolicyOfAsync(connection, queryChild, ct));

            var first = await TimescaleSupport.ConvergeContinuousAggregateRefreshAsync(connection, null, ct);

            Assert.Equal(2, first);
            Assert.Equal(shippedQuery, await PolicyOfAsync(connection, query, ct));
            Assert.Equal(shippedQueryChild, await PolicyOfAsync(connection, queryChild, ct));
            Assert.Equal(procedureBefore, await PolicyOfAsync(connection, procedure, ct));
            Assert.Equal(procedureChildBefore, await PolicyOfAsync(connection, procedureChild, ct));

            /* The ensure sweep that follows the pass finds each policy as it would create it (a window that differs raises), and the next start moves nothing. */
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            var jobsBefore = await JobConfigsAsync(connection, ct);
            Assert.Equal(0, await TimescaleSupport.ConvergeContinuousAggregateRefreshAsync(connection, null, ct));
            Assert.Equal(jobsBefore, await JobConfigsAsync(connection, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    /// <summary>
    /// #11477: the io hourly's refresh, run as its policy runs it (the policy's own window and minute, from the store's job catalog, at that minute of the
    /// next hour), has materialized a closed hour B by (B + 1h):P, where a policy with a one-hour end offset leaves B for the run an hour later. Before the end
    /// offset has passed the hour is out. The refresh is run at a stated instant, not at the wall clock, so the test does not depend on the minute it runs in.
    /// </summary>
    [Fact]
    public async Task TheIoHourlyPolicy_MaterializesAClosedHourByTheNextHoursOwnMinute_AndNotBeforeItsEndOffsetHasPassed()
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

            var view = TimescaleSupport.QueryStatsIoHourlyView;
            var closedHour = WindowEnd.AddHours(-1);
            var nextHour = closedHour.AddHours(1);
            var policy = await PolicyAsync(connection, view, ct);

            /* One minute before the end offset has passed: the hour is not materialized. */
            await RunPolicyAtAsync(connection, view, policy, nextHour.AddSeconds(policy.EndOffsetSeconds - 60), ct);
            Assert.Equal(0L, await MaterializedRowsAsync(connection, view, closedHour, ct));
            Assert.True(await MaterializedRowsAsync(connection, view, closedHour.AddHours(-1), ct) > 0, "the hour before it is materialized, so the refresh ran");

            /* The policy's own run in the next hour: the end offset has passed by that minute, so the hour is in. */
            await RunPolicyAtAsync(connection, view, policy, nextHour.AddMinutes(policy.Minute), ct);
            Assert.True(await MaterializedRowsAsync(connection, view, closedHour, ct) > 0, $"hour {closedHour:HH:mm} is not materialized by :{policy.Minute:00} of the next hour");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    /// <summary>
    /// #11477: the count guard reads the io hourly's sample-count child for the hour that has just landed. Both refreshes run as their policies run them, the
    /// parent and then its child, each at its own minute of the next hour; the guard's gate (<see cref="IntervalRollupCountGuard.BoundGateSql"/>) then puts
    /// the mark at the end of the hour with nothing pending, so the child serves the whole window and the statement sums no io hourly rows for it.
    /// The count statement the runner compiles for that hour then answers from the child's figure: the hour ledger is filled from raw, so it equals the io
    /// hourly's rows, and the child's own row for the hour is raised by one without a logged write (no invalidation reaches the hour). The child form
    /// then counts that pair as a mismatch, and the form that sums the io hourly's rows, which still equal the ledger, counts none. The answers differ only
    /// because the child form read the child.
    /// </summary>
    [Fact]
    public async Task TheCountGuard_ReadsTheChildForTheHourTheIoHourlyHasJustLanded_WithNoFallbackToTheIoRows()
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

            var parent = TimescaleSupport.QueryStatsIoHourlyView;
            var child = IoHourlySampleCounts.QueryStatsView;
            var closedHour = WindowEnd.AddHours(-1);
            var nextHour = closedHour.AddHours(1);

            /* The parent's run and then its child's, each at its own minute of the next hour. */
            var parentPolicy = await PolicyAsync(connection, parent, ct);
            var childPolicy = await PolicyAsync(connection, child, ct);
            await RunPolicyAtAsync(connection, parent, parentPolicy, nextHour.AddMinutes(parentPolicy.Minute), ct);
            await RunPolicyAtAsync(connection, child, childPolicy, nextHour.AddMinutes(childPolicy.Minute), ct);
            Assert.True(childPolicy.Minute > parentPolicy.Minute, "the child's run follows its parent's");

            Assert.True(await MaterializedRowsAsync(connection, child, closedHour, ct) > 0, "the child holds the hour that landed");

            await using (var gate = new NpgsqlCommand(IntervalRollupCountGuard.BoundGateSql("query_stats", parent), connection))
            {
                gate.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = closedHour });
                gate.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = nextHour });
                await using var reader = await gate.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal(nextHour, reader.GetFieldValue<DateTime>(0));
                Assert.Empty(reader.GetFieldValue<DateTime[]>(1));
            }

            /* The hour ledger counts the raw rows the io hourly counts, and covers every hour the seed plants. */
            await FillLedgerAsync(connection, ct);

            /* The statement the runner compiles over the io hourly, with its child, for the hour that landed: the ledger, the io rows and the child agree. */
            Assert.Equal(0L, await CountGuardAsync(connection, closedHour, nextHour, withSampleCounts: true, ct));
            Assert.Equal(0L, await CountGuardAsync(connection, closedHour, nextHour, withSampleCounts: false, ct));

            /* The child's row for the hour holds one more than the io hourly's rows. Writing the child's own materialization logs no invalidation, so the hour is
               still read from the child. The answer carries the child's figure: the child form counts the pair as a mismatch, the io rows still equal the ledger. */
            await RaiseChildCountAsync(connection, child, closedHour, ct);
            Assert.Equal(1L, await CountGuardAsync(connection, closedHour, nextHour, withSampleCounts: true, ct));
            Assert.Equal(0L, await CountGuardAsync(connection, closedHour, nextHour, withSampleCounts: false, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    /// <summary>Plays the writer's part for the seeded rows: recounts every hour the seed plants into the hour ledger from raw and marks the ledger as covering them.</summary>
    private static async Task FillLedgerAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using (var recount = new NpgsqlCommand(QueryStatsHourLedger.RecountSql, connection))
        {
            recount.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WindowStart });
            recount.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = WindowEnd.AddHours(1) });
            await using var reader = await recount.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
        }

        await using var since = new NpgsqlCommand($"UPDATE {QueryStatsHourLedger.StateTable} SET counted_since = $1", connection);
        since.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Unspecified) });
        Assert.Equal(1, await since.ExecuteNonQueryAsync(ct));
    }

    /// <summary>
    /// The query_stats count statement the compose runner compiles for the io hourly (<see cref="IntervalRollupCountGuard.SqlFor(string, bool, bool, string, bool)"/>,
    /// scoped by the resolved registry id), over <c>[from, to)</c>: the number of (server, hour) pairs whose ledger count differs from the counted relation's.
    /// <paramref name="withSampleCounts"/> reads the io hourly's child for the hours it holds current and the io hourly's rows for the rest, as the runner compiles it
    /// where the child exists. Without it the count sums the io hourly's rows alone.
    /// </summary>
    private static async Task<long> CountGuardAsync(NpgsqlConnection connection, DateTime from, DateTime to, bool withSampleCounts, CancellationToken ct)
    {
        var sql = IntervalRollupCountGuard.SqlFor("query_stats", withUnregisteredServers: false, withSampleCounts, TimescaleSupport.QueryStatsIoHourlyView, byResolvedIds: true);
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = to });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = new[] { ServerId } });
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Raises the child's materialized count for one bucket by one. The write goes to the child's own materialization table, which logs no invalidation, so
    /// the hour stays current for the child and a statement that reads the child counts the raised figure.
    /// </summary>
    private static async Task RaiseChildCountAsync(NpgsqlConnection connection, string view, DateTime bucket, CancellationToken ct)
    {
        string table;
        await using (var find = new NpgsqlCommand(
            "SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = $1", connection))
        {
            find.Parameters.AddWithValue(view);
            table = (string)(await find.ExecuteScalarAsync(ct))!;
        }

        await using var raise = new NpgsqlCommand($"UPDATE {table} SET n = n + 1 WHERE server_id = $1 AND bucket = $2", connection);
        raise.Parameters.AddWithValue(ServerId);
        raise.Parameters.AddWithValue(NpgsqlDbType.Timestamp, bucket);
        Assert.Equal(1, await raise.ExecuteNonQueryAsync(ct));
    }

    private sealed record PolicyState(string StartOffset, string EndOffset, long EndOffsetSeconds, int Minute);

    private const string PolicyJoinSql = @"
FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS a
  ON (a.view_schema = j.hypertable_schema AND a.view_name = j.hypertable_name)
  OR (a.materialization_hypertable_schema = j.hypertable_schema AND a.materialization_hypertable_name = j.hypertable_name)
WHERE a.view_schema = 'collect' AND a.view_name = $1 AND j.proc_name = 'policy_refresh_continuous_aggregate'";

    private static async Task<PolicyState> PolicyAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
SELECT j.config->>'start_offset', j.config->>'end_offset',
       extract(epoch FROM (j.config->>'end_offset')::interval)::bigint,
       extract(minute FROM j.initial_start AT TIME ZONE 'UTC')::int" + PolicyJoinSql, connection);
        command.Parameters.AddWithValue(view);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), view);
        return new PolicyState(reader.GetString(0), reader.GetString(1), reader.GetInt64(2), reader.GetInt32(3));
    }

    /// <summary>A view's end offset in seconds and its minute of the hour, which is what the converge pass compares.</summary>
    private static async Task<(long EndOffsetSeconds, int Minute)> PolicyOfAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var state = await PolicyAsync(connection, view, ct);
        return (state.EndOffsetSeconds, state.Minute);
    }

    /// <summary>Puts one refresh policy at an end offset and a minute of the hour on a fixed schedule, the way a store the previous build left looks.</summary>
    private static async Task SetPolicyAsync(NpgsqlConnection connection, string view, string endOffset, int minute, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
SELECT alter_job(
    j.job_id,
    config => jsonb_set(j.config, '{end_offset}', to_jsonb($2::text)),
    fixed_schedule => true,
    initial_start => date_trunc('hour', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' + INTERVAL '1 hour' + ($3::int * INTERVAL '1 minute'))" + PolicyJoinSql, connection);
        command.Parameters.AddWithValue(view);
        command.Parameters.AddWithValue(endOffset);
        command.Parameters.AddWithValue(minute);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Every refresh job's config and fixed-schedule flag, in job order, so a pass that rewrote any policy changes the string.</summary>
    private static async Task<string> JobConfigsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
SELECT coalesce(string_agg(j.hypertable_name || ' ' || j.config::text || ' ' || coalesce(j.fixed_schedule::text, '') || ' '
                           || coalesce(extract(minute FROM j.initial_start AT TIME ZONE 'UTC')::text, ''), E'\n' ORDER BY j.hypertable_name), '')
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_refresh_continuous_aggregate'", connection);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>
    /// <c>policy_refresh_continuous_aggregate</c> as it runs at <paramref name="at"/>: the refresh of <c>[at - start_offset, at - end_offset)</c> from the
    /// policy's own config. The window is computed here from the stated instant, so the run does not depend on the wall clock.
    /// </summary>
    private static async Task RunPolicyAtAsync(NpgsqlConnection connection, string view, PolicyState policy, DateTime at, CancellationToken ct)
    {
        DateTime from;
        DateTime to;
        await using (var window = new NpgsqlCommand("SELECT $1::timestamp - $2::interval, $1::timestamp - $3::interval", connection))
        {
            window.Parameters.AddWithValue(at);
            window.Parameters.AddWithValue(policy.StartOffset);
            window.Parameters.AddWithValue(policy.EndOffset);
            await using var reader = await window.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            from = reader.GetFieldValue<DateTime>(0);
            to = reader.GetFieldValue<DateTime>(1);
        }

        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The rows the aggregate has MATERIALIZED for one bucket (its materialization hypertable, which a real-time view's raw tail does not feed).</summary>
    private static async Task<long> MaterializedRowsAsync(NpgsqlConnection connection, string view, DateTime bucket, CancellationToken ct)
    {
        string table;
        await using (var find = new NpgsqlCommand(
            "SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = $1", connection))
        {
            find.Parameters.AddWithValue(view);
            table = (string)(await find.ExecuteScalarAsync(ct))!;
        }

        await using var count = new NpgsqlCommand($"SELECT count(*) FROM {table} WHERE bucket = $1", connection);
        count.Parameters.AddWithValue(NpgsqlDbType.Timestamp, bucket);
        return Convert.ToInt64(await count.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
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
