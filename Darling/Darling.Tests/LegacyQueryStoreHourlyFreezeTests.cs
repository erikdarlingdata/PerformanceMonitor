/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10227: the legacy Query Store hourly stops refreshing once the corrected pair has taken over everything the router can ask of
/// it. The freeze depends on two facts of the store, and the tests cover every pair of their values. One is the milestone: the
/// corrected hourly reaches the hourly tier's horizon, or does not. The other is the legacy daily against the corrected daily: empty,
/// shallower, equal or deeper. The legacy daily is hierarchical from the legacy hourly, so a store whose legacy daily reaches further
/// back than the corrected daily keeps refreshing the hourly. Every instant a decision reads is a parameter the tests pin on a fixed
/// anchor, so no test waits on a clock. The ensure sweep reads the real clock, and the seeded history is far enough behind it that the
/// store is at the milestone for the sweep whenever the tests run.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every live test here goes through ScratchPostgres.CreateAsync,
   which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then works entirely inside it. */
public sealed class LegacyQueryStoreHourlyFreezeTests
{
    private const int ServerId = -1022701;
    private const string ServerName = "legacy-qs-freeze";

    /// <summary>Fixed anchor day, never the wall clock.</summary>
    private static readonly DateTime D0 = new(2026, 2, 2, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>The service clock for a store past the milestone: the corrected hourly's oldest bucket (day 12) is older than 90 days.</summary>
    private static readonly DateTime Reached = D0.AddDays(130);

    /// <summary>The service clock for the same data before the milestone: the horizon is a month before the anchor.</summary>
    private static readonly DateTime NotReached = D0.AddDays(60);

    private static readonly string LegacyHourly = TimescaleSupport.QueryStoreStatsHourlyView;
    private static readonly string LegacyDaily = TimescaleSupport.QueryStoreStatsDailyView;
    private static readonly string CorrectedHourly = TimescaleSupport.QueryStoreStatsCorrectedHourlyView;
    private static readonly string CorrectedDaily = TimescaleSupport.QueryStoreStatsCorrectedDailyView;
    private static readonly string IntervalHourly = TimescaleSupport.QueryStoreStatsIntervalHourlyView;

    /// <summary>
    /// Every pair of the two facts the freeze reads, as a table. The milestone is reached or not, and the legacy daily is empty or
    /// shallower or equal (nothing for the router to prefer it for) or deeper (a window it alone reaches). Frozen is exactly the
    /// milestone with a legacy daily that cannot win a read.
    /// </summary>
    [Fact]
    public void TheVerdict_CoversEveryPairOfTheMilestoneAndTheLegacyDailyAgainstTheCorrectedDaily()
    {
        var now = Reached;
        var horizon = now - TimescaleSupport.HourlyRetentionSpan;
        var correctedDaily = now.AddDays(-200);

        var milestones = new (string Name, DateTime? CorrectedHourly, bool IsReached)[]
        {
            ("exactly on the horizon", horizon, true),
            ("deeper than the horizon", horizon.AddDays(-20), true),
            ("an hour short of the horizon", horizon.AddHours(1), false),
            ("a month short of the horizon", horizon.AddDays(30), false),
            ("no corrected hourly bucket", null, false),
        };

        var dailies = new (string Name, DateTime? LegacyDaily, bool CanWinARead)[]
        {
            ("legacy daily empty", null, false),
            ("legacy daily shallower", correctedDaily.AddDays(40), false),
            ("legacy daily equal", correctedDaily, false),
            ("legacy daily deeper", correctedDaily.AddDays(-1), true),
        };

        foreach (var milestone in milestones)
        {
            foreach (var daily in dailies)
            {
                Assert.Equal(
                    milestone.IsReached && !daily.CanWinARead,
                    TimescaleSupport.LegacyQueryStoreHourlyFreezes(milestone.CorrectedHourly, correctedDaily, daily.LegacyDaily, now));
            }
        }

        /* A corrected daily with no bucket cannot stand in for a legacy daily that holds some. */
        Assert.False(TimescaleSupport.LegacyQueryStoreHourlyFreezes(horizon, null, correctedDaily, now));
        Assert.True(TimescaleSupport.LegacyQueryStoreHourlyFreezes(horizon, null, null, now));
    }

    /// <summary>
    /// What a frozen store drops, with no store involved: the legacy hourly leaves the raw tier's coverage slot, the hole walk's
    /// targets and the collection-history audit's sources, and nothing else does. A store that is not frozen keeps all of them.
    /// </summary>
    [Fact]
    public void TheFrozenLegacyHourly_LeavesTheCoverageTheHoleWalkAndTheAudit_AndNothingElseDoes()
    {
        var slot = TimescaleSupport.RawTierCoverage.Single(t => t.Relation == "query_store_stats").Coverage;
        Assert.Contains(LegacyHourly, slot);
        Assert.Equal(new[] { IntervalHourly }, TimescaleSupport.CoverageWithoutFrozenLegacyQueryStoreHourly(slot));

        var targets = TimescaleSupport.MaterializationHoleTargets;
        Assert.Contains(targets, t => t.View == LegacyHourly);
        var kept = TimescaleSupport.WithoutFrozenLegacyQueryStoreHourly(targets);
        Assert.Equal(targets.Count - 1, kept.Count);
        Assert.DoesNotContain(kept, t => t.View == LegacyHourly);
        Assert.Contains(kept, t => t.View == LegacyDaily);
        Assert.Contains(kept, t => t.View == CorrectedHourly);

        Assert.Contains(CollectionHistoryAudit.RollupsFor(false), r => r.Relation == "collect." + LegacyHourly);
        Assert.Same(CollectionHistoryAudit.Rollups, CollectionHistoryAudit.RollupsFor(false));
        var audited = CollectionHistoryAudit.RollupsFor(true);
        Assert.Equal(CollectionHistoryAudit.Rollups.Count - 1, audited.Count);
        Assert.DoesNotContain(audited, r => r.Relation == "collect." + LegacyHourly);
        Assert.Contains(audited, r => r.Relation == "collect." + CorrectedHourly);

        Assert.True(TimescaleSupport.IsLegacyQueryStoreHourly(LegacyHourly));
        Assert.True(TimescaleSupport.IsLegacyQueryStoreHourly("collect." + LegacyHourly));
        Assert.False(TimescaleSupport.IsLegacyQueryStoreHourly(LegacyDaily));
        Assert.False(TimescaleSupport.IsLegacyQueryStoreHourly(CorrectedHourly));
        Assert.False(TimescaleSupport.IsLegacyQueryStoreHourly(null));
    }

    /// <summary>
    /// A store at the freeze point (the legacy hourly and daily were refreshed from day 100 only, so the corrected pair reaches
    /// further back than they do). Before the milestone nothing changes: the policy stays, the coverage still names the legacy hourly
    /// as short and the hole walk still visits it. At the milestone the ensure sweep detaches the policy and none re-attaches it,
    /// the raw tier's coverage no longer waits on it so the raw purge's gate answers covered, and the hole walk leaves it alone.
    /// </summary>
    [Fact]
    public async Task AtTheMilestone_TheLegacyHourlyLosesItsPolicyAndTheRawPurgeStopsWaitingOnIt_AndNotBefore()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10227 freeze test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10227 tests need TimescaleDB.");

            /* Raw at day 12, 100 and 129. The corrected pair holds all three, the legacy pair only the last two. */
            await InsertRowAsync(connection, D0.AddDays(12).AddHours(6).AddMinutes(30), 1, ct);
            await InsertRowAsync(connection, D0.AddDays(100).AddHours(6).AddMinutes(30), 2, ct);
            await InsertRowAsync(connection, D0.AddDays(129).AddHours(6).AddMinutes(30), 3, ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(10), D0.AddDays(130), ct);
            await RefreshLegacyAsync(connection, D0.AddDays(98), D0.AddDays(130), ct);

            Assert.Equal(D0.AddDays(12).AddHours(6), await FloorAsync(connection, CorrectedHourly, ct));
            Assert.Equal(D0.AddDays(12), await FloorAsync(connection, CorrectedDaily, ct));
            Assert.Equal(D0.AddDays(100).AddHours(6), await FloorAsync(connection, LegacyHourly, ct));
            Assert.Equal(D0.AddDays(100), await FloorAsync(connection, LegacyDaily, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));

            /* Before the milestone: nothing changes. */
            Assert.False(await TimescaleSupport.ReadLegacyQueryStoreHourlyFrozenAsync(connection, NotReached, ct));
            var beforeLog = new CapturingTestLogger();
            Assert.False(await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, beforeLog, NotReached, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.DoesNotContain("frozen", beforeLog.Joined, StringComparison.Ordinal);

            var beforeCoverage = await TimescaleSupport.MeasureRawTierCoverageAsync(connection, "query_store_stats", NotReached, ct);
            Assert.Equal(TimescaleSupport.RetentionCoverage.Short, beforeCoverage.Verdict);
            Assert.Contains(LegacyHourly, beforeCoverage.ShortConsumers);

            var walkBefore = await TimescaleSupport.RepairMaterializationHolesAsync(connection, null, NotReached, ct);
            var targetsBefore = walkBefore.AggregatesScanned + walkBefore.AggregatesSkipped + walkBefore.Failures;

            /* At the milestone the same data is a frozen store. The first ensure sweep detaches the one policy. */
            Assert.True(await TimescaleSupport.ReadLegacyQueryStoreHourlyFrozenAsync(connection, Reached, ct));
            var sweepLog = new CapturingTestLogger();
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, sweepLog, ct);
            Assert.DoesNotContain("setup failed", sweepLog.Joined, StringComparison.Ordinal);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(1, sweepLog.Lines.Count(l => l.Contains("frozen (#10227)", StringComparison.Ordinal)));

            /* Nothing else lost its policy. */
            Assert.Equal(1L, await JobCountAsync(connection, CorrectedHourly, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyDaily, ct));
            Assert.Equal(1L, await JobCountAsync(connection, IntervalHourly, ct));

            /* A later pass changes nothing and logs nothing, and a second sweep does not attach it again. */
            var laterLog = new CapturingTestLogger();
            Assert.True(await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, laterLog, Reached, ct));
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, laterLog, ct);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.DoesNotContain("frozen (#10227)", laterLog.Joined, StringComparison.Ordinal);

            /* The raw purge's gate no longer waits on the frozen view, at the pinned clock and at the real one. */
            var afterCoverage = await TimescaleSupport.MeasureRawTierCoverageAsync(connection, "query_store_stats", Reached, ct);
            Assert.Equal(TimescaleSupport.RetentionCoverage.Covered, afterCoverage.Verdict);
            Assert.Empty(afterCoverage.ShortConsumers);
            Assert.True(await TimescaleSupport.IsRawTierDropSafeAsync(connection, "query_store_stats", ct));

            /* The hole walk visits one aggregate fewer. */
            var walkAfter = await TimescaleSupport.RepairMaterializationHolesAsync(connection, null, Reached, ct);
            Assert.Equal(targetsBefore - 1, walkAfter.AggregatesScanned + walkAfter.AggregatesSkipped + walkAfter.Failures);

            /* The audit reads the store the same way. */
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            Assert.True(await CollectionHistoryAudit.ReadLegacyQueryStoreHourlyFrozenAsync(dataSource, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A store past the milestone whose legacy daily reaches further back than the corrected daily (the legacy pair was refreshed
    /// from day 0, the corrected pair from day 12). The router reads the legacy daily for a window only it reaches, and that daily is
    /// hierarchical from the legacy hourly, so freezing the hourly would strand it. The policy stays through the ensure sweep, the
    /// coverage keeps naming the legacy hourly and the audit keeps reading it.
    /// </summary>
    [Fact]
    public async Task APastMilestoneStoreWhoseLegacyDailyReachesFurther_KeepsRefreshingTheLegacyHourly()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10227 deeper-daily test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10227 tests need TimescaleDB.");

            /* A raw row older than anything either pair refreshes keeps the legacy hourly short, so the coverage still names it. */
            await InsertRowAsync(connection, D0.AddDays(-5).AddHours(6).AddMinutes(30), 4, ct);
            await InsertRowAsync(connection, D0.AddHours(6).AddMinutes(30), 1, ct);
            await InsertRowAsync(connection, D0.AddDays(12).AddHours(6).AddMinutes(30), 2, ct);
            await InsertRowAsync(connection, D0.AddDays(129).AddHours(6).AddMinutes(30), 3, ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(10), D0.AddDays(130), ct);
            await RefreshLegacyAsync(connection, D0.AddDays(-2), D0.AddDays(3), ct);

            Assert.Equal(D0.AddDays(12), await FloorAsync(connection, CorrectedDaily, ct));
            Assert.Equal(D0, await FloorAsync(connection, LegacyDaily, ct));

            Assert.False(await TimescaleSupport.ReadLegacyQueryStoreHourlyFrozenAsync(connection, Reached, ct));
            Assert.False(await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            var sweepLog = new CapturingTestLogger();
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, sweepLog, ct);
            Assert.DoesNotContain("setup failed", sweepLog.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("frozen (#10227)", sweepLog.Joined, StringComparison.Ordinal);
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));

            var coverage = await TimescaleSupport.MeasureRawTierCoverageAsync(connection, "query_store_stats", Reached, ct);
            Assert.Equal(TimescaleSupport.RetentionCoverage.Short, coverage.Verdict);
            Assert.Contains(LegacyHourly, coverage.ShortConsumers);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            Assert.False(await CollectionHistoryAudit.ReadLegacyQueryStoreHourlyFrozenAsync(dataSource, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Migrates, enables TimescaleDB, builds every aggregate with its real policy, then stops the scheduler so only the
    /// explicit calls in the tests run. False when TimescaleDB is not available.</summary>
    private static async Task<bool> PrepareAsync(NpgsqlConnection connection, string connectionString, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, null, ct);

        if (!await LiveTimescaleProbe.TryEnableAsync(connectionString, ct))
        {
            return false;
        }

        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        return true;
    }

    private static async Task InsertRowAsync(NpgsqlConnection connection, DateTime at, int n, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
    execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
    max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
VALUES ($1::bigint, $2::timestamp, $3::int, $4::text, 'FreezeDb', 100, 1000,
    'Regular', $2::timestamp, 'mod', md5('freeze'), 10, 500, 300, 900, 700, 'PRIMARY', $5::int, date_trunc('hour', $2::timestamp))", connection);
        seed.Parameters.AddWithValue(1_022_700L + n);
        seed.Parameters.AddWithValue(at);
        seed.Parameters.AddWithValue(ServerId);
        seed.Parameters.AddWithValue(ServerName);
        seed.Parameters.AddWithValue(9000 + n);
        await seed.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The corrected pair, parent first: the interval hourly, then the two views built from it.</summary>
    private static async Task RefreshCorrectedAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await RefreshAsync(connection, IntervalHourly, from, to, ct);
        await RefreshAsync(connection, CorrectedHourly, from, to, ct);
        await RefreshAsync(connection, CorrectedDaily, from, to, ct);
    }

    /// <summary>The legacy pair, hourly first: the daily is built from it.</summary>
    private static async Task RefreshLegacyAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await RefreshAsync(connection, LegacyHourly, from, to, ct);
        await RefreshAsync(connection, LegacyDaily, from, to, ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task<DateTime?> FloorAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand($"SELECT min(bucket) FROM collect.{view}", connection);
        return await read.ExecuteScalarAsync(ct) is DateTime oldest ? oldest : null;
    }

    /// <summary>The refresh policy jobs of the view, matched on either identity the jobs view may report.</summary>
    private static async Task<long> JobCountAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(@"
SELECT count(*)
FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS ca
  ON  (ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name)
  OR  (ca.materialization_hypertable_schema = j.hypertable_schema AND ca.materialization_hypertable_name = j.hypertable_name)
WHERE j.proc_name = 'policy_refresh_continuous_aggregate' AND ca.view_schema = 'collect' AND ca.view_name = $1", connection);
        read.Parameters.AddWithValue(view);
        return Convert.ToInt64(await read.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }
}
