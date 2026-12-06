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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10227: the legacy Query Store hourly stops refreshing once the corrected pair has taken over the whole hourly tier. The freeze
/// depends on one fact of the store, the milestone: the corrected hourly reaches the hourly tier's horizon, or does not. The legacy
/// daily's depth does not decide it, but the first detach waits until the legacy daily's older days are copied into the corrected
/// daily, so every daily window reads one relation and freezing the legacy hourly (the legacy daily's parent) loses no day. A read
/// of the store that fails is its own answer and changes nothing. Every instant a decision reads is a parameter the tests pin on a fixed
/// anchor, so no test waits on a clock. The ensure sweep reads the real clock, and the seeded history is far enough behind it that
/// the store is at the milestone for the sweep whenever the tests run.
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
    /// The verdict is the milestone alone: the corrected hourly's oldest bucket reaches the hourly tier's horizon (a bucket exactly on
    /// it counts, an hour short of it does not) and a corrected hourly with no bucket has not reached it.
    /// </summary>
    [Fact]
    public void TheVerdict_IsTheMilestoneAlone()
    {
        var now = Reached;
        var horizon = now - TimescaleSupport.HourlyRetentionSpan;

        Assert.True(TimescaleSupport.LegacyQueryStoreHourlyFreezes(horizon, now));
        Assert.True(TimescaleSupport.LegacyQueryStoreHourlyFreezes(horizon.AddSeconds(-1), now));
        Assert.True(TimescaleSupport.LegacyQueryStoreHourlyFreezes(horizon.AddDays(-20), now));
        Assert.False(TimescaleSupport.LegacyQueryStoreHourlyFreezes(horizon.AddHours(1), now));
        Assert.False(TimescaleSupport.LegacyQueryStoreHourlyFreezes(horizon.AddDays(30), now));
        Assert.False(TimescaleSupport.LegacyQueryStoreHourlyFreezes(null, now));
    }

    /// <summary>
    /// What a frozen store drops, with no store involved: the legacy hourly leaves the raw tier's coverage slot, the hole walk's
    /// targets and the collection-history audit's sources, and nothing else does. A store that is not frozen keeps all of them. The
    /// legacy daily stays in every list, because it keeps refreshing from its frozen parent until it has taken in the parent's last day.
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

        Assert.Contains(CollectionHistoryAudit.RollupsFor(LegacyQueryStoreFreeze.NotReached), r => r.Relation == "collect." + LegacyHourly);
        Assert.Same(CollectionHistoryAudit.Rollups, CollectionHistoryAudit.RollupsFor(LegacyQueryStoreFreeze.NotReached));
        var audited = CollectionHistoryAudit.RollupsFor(LegacyQueryStoreFreeze.Frozen);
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
    /// Each consumer of the verdict, for each of the three answers. A read that could not be answered changes no policy (the sweep
    /// does not attach and the periodic pass does not detach), and every list takes the side that cannot do harm on a guess: the raw
    /// purge keeps waiting on the legacy hourly, so it never drops a raw row the rollup may still need, and the hole walk and the
    /// audit leave it out, so no pass refreshes a rollup that may be frozen or alarms on one.
    /// </summary>
    [Fact]
    public void EveryConsumerReadsAnUnknownAnswerAsChangeNothing()
    {
        var slot = TimescaleSupport.RawTierCoverage.Single(t => t.Relation == "query_store_stats").Coverage;
        var targets = TimescaleSupport.MaterializationHoleTargets;
        var withoutLegacyHourly = new[] { IntervalHourly };

        /* Not reached: the build's lists as declared, and the sweep attaches. */
        Assert.True(TimescaleSupport.AttachesLegacyQueryStoreHourlyPolicy(LegacyQueryStoreFreeze.NotReached));
        Assert.Same(slot, TimescaleSupport.CoverageFor(LegacyQueryStoreFreeze.NotReached, slot));
        Assert.False(TimescaleSupport.HoleGateSkipsLegacyQueryStoreHourly(LegacyQueryStoreFreeze.NotReached));
        Assert.Same(targets, TimescaleSupport.HoleWalkTargetsFor(LegacyQueryStoreFreeze.NotReached, targets));
        Assert.False(TimescaleSupport.AuditLeavesOutLegacyQueryStoreHourly(LegacyQueryStoreFreeze.NotReached));

        /* Frozen: the legacy hourly is out of every list, and the sweep attaches nothing. */
        Assert.False(TimescaleSupport.AttachesLegacyQueryStoreHourlyPolicy(LegacyQueryStoreFreeze.Frozen));
        Assert.Equal(withoutLegacyHourly, TimescaleSupport.CoverageFor(LegacyQueryStoreFreeze.Frozen, slot));
        Assert.True(TimescaleSupport.HoleGateSkipsLegacyQueryStoreHourly(LegacyQueryStoreFreeze.Frozen));
        Assert.DoesNotContain(TimescaleSupport.HoleWalkTargetsFor(LegacyQueryStoreFreeze.Frozen, targets), t => t.View == LegacyHourly);
        Assert.True(TimescaleSupport.AuditLeavesOutLegacyQueryStoreHourly(LegacyQueryStoreFreeze.Frozen));

        /* Unknown: no attach, the raw purge keeps its wait, and the walk and the audit stay clear of the legacy hourly. */
        Assert.False(TimescaleSupport.AttachesLegacyQueryStoreHourlyPolicy(LegacyQueryStoreFreeze.Unknown));
        Assert.Same(slot, TimescaleSupport.CoverageFor(LegacyQueryStoreFreeze.Unknown, slot));
        Assert.False(TimescaleSupport.HoleGateSkipsLegacyQueryStoreHourly(LegacyQueryStoreFreeze.Unknown));
        Assert.Equal(
            TimescaleSupport.HoleWalkTargetsFor(LegacyQueryStoreFreeze.Frozen, targets),
            TimescaleSupport.HoleWalkTargetsFor(LegacyQueryStoreFreeze.Unknown, targets));
        Assert.True(TimescaleSupport.AuditLeavesOutLegacyQueryStoreHourly(LegacyQueryStoreFreeze.Unknown));
        Assert.Equal(
            CollectionHistoryAudit.RollupsFor(LegacyQueryStoreFreeze.Frozen).Select(r => r.Relation),
            CollectionHistoryAudit.RollupsFor(LegacyQueryStoreFreeze.Unknown).Select(r => r.Relation));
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
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, NotReached, ct));
            var beforeLog = new CapturingTestLogger();
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, beforeLog, NotReached, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.DoesNotContain("frozen", beforeLog.Joined, StringComparison.Ordinal);

            var beforeCoverage = await TimescaleSupport.MeasureRawTierCoverageAsync(connection, "query_store_stats", NotReached, ct);
            Assert.Equal(TimescaleSupport.RetentionCoverage.Short, beforeCoverage.Verdict);
            Assert.Contains(LegacyHourly, beforeCoverage.ShortConsumers);

            var walkBefore = await TimescaleSupport.RepairMaterializationHolesAsync(connection, null, NotReached, ct);
            var targetsBefore = walkBefore.AggregatesScanned + walkBefore.AggregatesSkipped + walkBefore.Failures;

            /* At the milestone the freeze waits for the corrected daily copy. The legacy daily is no deeper than the corrected daily
               here, so the copy has zero batches and writes its marker done at once. Then the first ensure sweep detaches the one policy. */
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct));
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.True((await TimescaleSupport.ReadQueryStoreDailyCopyMarkerAsync(connection, ct))!.IsDone);
            Assert.Equal(D0.AddDays(12), await FloorAsync(connection, CorrectedDaily, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct));
            var sweepLog = new CapturingTestLogger();
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, sweepLog, ct);
            Assert.DoesNotContain("setup failed", sweepLog.Joined, StringComparison.Ordinal);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(1, sweepLog.Lines.Count(l => l.Contains("frozen (#10227)", StringComparison.Ordinal)));

            /* Nothing else lost its policy, the legacy daily included. */
            Assert.Equal(1L, await JobCountAsync(connection, CorrectedHourly, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyDaily, ct));
            Assert.Equal(1L, await JobCountAsync(connection, IntervalHourly, ct));

            /* A later pass changes nothing and logs nothing, and a second sweep does not attach it again. */
            var laterLog = new CapturingTestLogger();
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, laterLog, Reached, ct));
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
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await CollectionHistoryAudit.ReadLegacyQueryStoreHourlyFreezeAsync(dataSource, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The store every copy test starts from: one raw interval a day from day -60 to day 129, the legacy pair refreshed over all of
    /// it and the corrected pair from day 12 (its floor), so the legacy daily is 72 days deeper. Day 12 has a second interval at 02:30
    /// that the corrected pair's source never takes (its interval hourly is refreshed from 05:00), so the corrected daily's first day
    /// is partial (10 executions) and the legacy daily's day 12 is whole (20). F is day 13.
    /// </summary>
    private static async Task SeedDeeperLegacyAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        for (var day = -60; day <= 129; day++)
        {
            await InsertRowAsync(connection, D0.AddDays(day).AddHours(6).AddMinutes(30), 1000 + day, ct);
        }

        await InsertRowAsync(connection, D0.AddDays(12).AddHours(2).AddMinutes(30), 5000, ct);
        await RefreshLegacyAsync(connection, D0.AddDays(-62), D0.AddDays(130), ct);
        await RefreshAsync(connection, IntervalHourly, D0.AddDays(12).AddHours(5), D0.AddDays(130), ct);
        await RefreshAsync(connection, CorrectedHourly, D0.AddDays(12).AddHours(5), D0.AddDays(130), ct);
        await RefreshAsync(connection, CorrectedDaily, D0.AddDays(10), D0.AddDays(130), ct);

        Assert.Equal(D0.AddDays(-60), await FloorAsync(connection, LegacyDaily, ct));
        Assert.Equal(D0.AddDays(12), await FloorAsync(connection, CorrectedDaily, ct));
        Assert.Equal(D0.AddDays(12).AddHours(6), await FloorAsync(connection, CorrectedHourly, ct));
    }

    /// <summary>The route the compose router takes for a deep series (a window from day -70) on this store's floors, at the pinned clock.</summary>
    private static async Task<string?> DeepRouteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var coverage = await MeasureCoverageAsync(connection, ct);
        var plan = new PanelPlan
        {
            Measure = MeasureCatalog.Measures.First(m => string.Equals(m.Key, "qs_executions", StringComparison.Ordinal)),
            Unit = "ms",
            Mode = PanelMode.TimeSeries,
            Filters = Array.Empty<ComposeFilter>(),
            GroupBy = Array.Empty<ComposeDimension>(),
            Viz = "line",
        };
        var route = ComposeSourceRouter.Resolve(plan, Reached, D0.AddDays(-70), RollupAvailability.All, coverage);
        Assert.Equal(ComposeSourceTier.Daily, route.Tier);
        Assert.DoesNotContain("UNION ALL", route.CaggFromClause ?? string.Empty, StringComparison.Ordinal);
        return route.CaggRelation;
    }

    /// <summary>md5 of every corrected daily row below <paramref name="before"/>, in a fixed order, and the row count.</summary>
    private static async Task<(long Rows, string Hash)> CorrectedHashAsync(NpgsqlConnection connection, DateTime before, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            $"SELECT count(*), coalesce(md5(string_agg(f::text, '|' ORDER BY f.bucket, f.server_id, f.database_name, f.module_name, f.query_hash)), '') FROM collect.{CorrectedDaily} AS f WHERE f.bucket < $1",
            connection);
        read.Parameters.AddWithValue(before);
        await using var reader = await read.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt64(0), reader.GetString(1));
    }

    private static async Task<QueryStoreDailyCopyMarker?> MarkerAsync(NpgsqlConnection connection, CancellationToken ct)
        => await TimescaleSupport.ReadQueryStoreDailyCopyMarkerAsync(connection, ct);

    /// <summary>
    /// The copy runs newest first. Stopped after one batch, the corrected daily is contiguous from its new floor (day -17) to now,
    /// the legacy daily still reaches further back, so a deep window reads the legacy daily alone as on dev, and the freeze has not
    /// attached (the legacy daily is still fed). Finished, the corrected daily holds every legacy day below F, the partial first day
    /// is the legacy's whole one, the deep window reads the corrected daily alone and returns the legacy daily's days, and only then
    /// does the freeze detach the legacy hourly's policy.
    /// </summary>
    [Fact]
    public async Task TheCopy_StoppedAfterOneBatch_ReadsAsDev_AndWhole_ReadsTheCorrectedDailyAlone()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10227 copy test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10227 tests need TimescaleDB.");
            await SeedDeeperLegacyAsync(connection, ct);
            var legacyDays = await ReadDaysAsync(connection, "collect." + LegacyDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct);
            Assert.Equal(190, legacyDays.Count);
            Assert.Contains((12, 20m), legacyDays);
            Assert.Equal(new[] { (12, 10m) }, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(12), D0.AddDays(13), ct));

            /* Before the milestone there is no copy. */
            Assert.Equal(QueryStoreDailyCopyOutcome.NotDue, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, NotReached, ct));
            Assert.Null(await MarkerAsync(connection, ct));

            /* One batch: the 30 newest legacy days below F (days -17 to 12). */
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1));
            var mid = await MarkerAsync(connection, ct);
            Assert.NotNull(mid);
            Assert.Equal(D0.AddDays(13), mid!.Floor);
            Assert.Equal(D0.AddDays(-17), mid.Low);
            Assert.False(mid.IsDone);
            Assert.Equal(D0.AddDays(-17), await FloorAsync(connection, CorrectedDaily, ct));
            Assert.Equal(147, (await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(-17), D0.AddDays(131), ct)).Count);
            Assert.Equal(LegacyDaily, await DeepRouteAsync(connection, ct));
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));

            /* The rest of the copy. */
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.True((await MarkerAsync(connection, ct))!.IsDone);
            Assert.Equal(D0.AddDays(13), (await MarkerAsync(connection, ct))!.Floor);
            Assert.Equal(CorrectedDaily, await DeepRouteAsync(connection, ct));
            Assert.Equal(legacyDays, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct));

            /* A pass after it writes nothing. */
            var before = await CorrectedHashAsync(connection, D0.AddDays(131), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(before, await CorrectedHashAsync(connection, D0.AddDays(131), ct));

            /* Now the freeze attaches. */
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// After the copy and the freeze: losing the marker leaves the store Frozen (the policy stays detached and the ensure sweep does
    /// not attach it), and the next pass writes the marker again and copies nothing the corrected daily holds. A copied day the
    /// corrected daily loses (a refresh over it with no source) is copied again on the next pass. The undo is refused once frozen.
    /// </summary>
    [Fact]
    public async Task OnAFrozenStore_ALostMarkerStaysFrozen_ADroppedDayHeals_AndTheUndoIsRefused()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10227 marker test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10227 tests need TimescaleDB.");
            await SeedDeeperLegacyAsync(connection, ct);

            /* Undo before the freeze runs and takes the copied days away; the next pass copies them again. */
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var copied = await CorrectedHashAsync(connection, D0.AddDays(131), ct);
            Assert.Null(await TimescaleSupport.UndoQueryStoreDailyCopyAsync(connection, ct));
            Assert.Null(await MarkerAsync(connection, ct));
            Assert.Equal(0L, (await CorrectedHashAsync(connection, D0.AddDays(13), ct)).Rows);
            Assert.Equal(LegacyDaily, await DeepRouteAsync(connection, ct));
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(copied, await CorrectedHashAsync(connection, D0.AddDays(131), ct));

            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            /* The undo is refused once frozen, and changes nothing. */
            var refusal = await TimescaleSupport.UndoQueryStoreDailyCopyAsync(connection, ct);
            Assert.NotNull(refusal);
            Assert.Contains("frozen", refusal, StringComparison.Ordinal);
            Assert.Equal(copied, await CorrectedHashAsync(connection, D0.AddDays(131), ct));
            Assert.True((await MarkerAsync(connection, ct))!.IsDone);

            /* The marker is lost. The store stays Frozen, the sweep attaches nothing, and the pass copies nothing it holds. */
            await using (var lose = new NpgsqlCommand(
                $"DELETE FROM collect.collector_state WHERE server_id = 0 AND collector_name = '{TimescaleSupport.QueryStoreDailyCopyOwner}' AND state_key = '{TimescaleSupport.QueryStoreDailyCopyKey}'", connection))
            {
                Assert.Equal(1, await lose.ExecuteNonQueryAsync(ct));
            }

            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct));
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var rewritten = await MarkerAsync(connection, ct);
            Assert.True(rewritten!.IsDone);
            Assert.True(rewritten.Floor >= D0.AddDays(13));
            Assert.Equal(copied, await CorrectedHashAsync(connection, D0.AddDays(131), ct));

            /* A copied day is lost (a plain refresh over it after a late raw row in another day's range writes an invalidation and
               deletes the days without a source); the next pass copies it again from the legacy daily. */
            await RollAsync(connection, CorrectedDaily, D0.AddDays(-30), ct);
            Assert.Equal(D0.AddDays(-30), await FloorAsync(connection, CorrectedDaily, ct));
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(copied, await CorrectedHashAsync(connection, D0.AddDays(131), ct));
            Assert.Equal(CorrectedDaily, await DeepRouteAsync(connection, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A legacy daily that lacks the corrected daily's first day keeps the corrected day: the day D delete runs only for a day the legacy
    /// daily holds. Every refresh entry point asked for a range below F (the slice runner plain and forced, the forced repair, the hole
    /// walk, the ensure sweep's policy converge) leaves the copied days' rows and hash as they were.
    /// </summary>
    [Fact]
    public async Task TheDayDGuard_AndEveryRefreshEntryPointBelowTheFloor_LeaveTheCopiedDaysUnchanged()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10227 clamp test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10227 tests need TimescaleDB.");

            /* Raw for days -40 to 129. The legacy pair takes days -40 to 5 and 100 to 129 (it lacks day 12); the corrected pair from day 12. */
            for (var day = -40; day <= 129; day++)
            {
                await InsertRowAsync(connection, D0.AddDays(day).AddHours(6).AddMinutes(30), 2000 + day, ct);
            }

            await RefreshLegacyAsync(connection, D0.AddDays(-42), D0.AddDays(6), ct);
            await RefreshLegacyAsync(connection, D0.AddDays(100), D0.AddDays(130), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(12), D0.AddDays(130), ct);
            Assert.Equal(D0.AddDays(12), await FloorAsync(connection, CorrectedDaily, ct));
            Assert.Empty(await ReadDaysAsync(connection, "collect." + LegacyDaily + " AS f", D0.AddDays(12), D0.AddDays(13), ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(new[] { (12, 10m) }, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(12), D0.AddDays(13), ct));
            Assert.Equal(D0.AddDays(-40), await FloorAsync(connection, CorrectedDaily, ct));

            var floor = (await MarkerAsync(connection, ct))!.Floor;
            Assert.Equal(D0.AddDays(13), floor);
            var copied = await CorrectedHashAsync(connection, floor, ct);
            Assert.Equal(47L, copied.Rows);

            var disclosure = new RefreshDisclosure(_ => { });
            await RollupBackfill.RunSliceAsync(connection, CorrectedDaily, D0.AddDays(-50), D0.AddDays(10), disclosure, ct);
            Assert.Equal(copied, await CorrectedHashAsync(connection, floor, ct));

            await RollupBackfill.RunSliceAsync(connection, CorrectedDaily, D0.AddDays(-50), D0.AddDays(20), disclosure, ct, force: true);
            Assert.Equal(copied, await CorrectedHashAsync(connection, floor, ct));

            await RollupBackfill.RepairAsync(connection, CorrectedDaily, D0.AddDays(-50), D0.AddDays(13), disclosure, ct);
            Assert.Equal(copied, await CorrectedHashAsync(connection, floor, ct));

            await TimescaleSupport.RepairMaterializationHolesAsync(connection, null, Reached, ct);
            Assert.Equal(copied, await CorrectedHashAsync(connection, floor, ct));

            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(copied, await CorrectedHashAsync(connection, floor, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A forced repair of the corrected daily that started before the copy's first pass wrote its marker clamps to the floor that pass
    /// wrote: the repair reads the floor once it holds the copy's lock. The copy's first pass runs on a second session after the repair
    /// has started and before it takes the lock, and the copied days keep their rows and hash.
    /// </summary>
    [Fact]
    public Task ARepairThatStartsBeforeTheCopysMarker_ClampsToTheFloorTheCopyWrote()
        => RunLiveAsync("repair floor read", async (connection, connectionString, ct) =>
        {
            for (var day = -40; day <= 129; day++)
            {
                await InsertRowAsync(connection, D0.AddDays(day).AddHours(6).AddMinutes(30), 2000 + day, ct);
            }

            await RefreshLegacyAsync(connection, D0.AddDays(-42), D0.AddDays(130), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(12), D0.AddDays(130), ct);
            Assert.Null(await MarkerAsync(connection, ct));

            DateTime? floor = null;
            (long Rows, string Hash)? copied = null;
            var disclosure = new RefreshDisclosure(_ => { });
            await RollupBackfill.RepairWithCopyLockHookAsync(connection, CorrectedDaily, D0.AddDays(-50), D0.AddDays(13), disclosure, async lockCt =>
            {
                await using var copier = new NpgsqlConnection(connectionString);
                await copier.OpenAsync(lockCt);
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(copier, null, Reached, lockCt));
                floor = (await MarkerAsync(copier, lockCt))!.Floor;
                copied = await CorrectedHashAsync(copier, floor.Value, lockCt);
            }, ct);

            Assert.NotNull(floor);
            Assert.True(copied!.Value.Rows > 0);
            Assert.Equal(copied.Value, await CorrectedHashAsync(connection, floor!.Value, ct));
        });

    /// <summary>
    /// On a frozen store neither operator verb plans the legacy Query Store hourly: the slice repair's re-materialize list and the
    /// <c>--backfill-rollups</c> plan both leave it out and name it in one skip line. An attached store (NotReached) and an Unknown
    /// verdict still plan it, and the legacy daily stays in both lists either way.
    /// </summary>
    [Fact]
    public void OnAFrozenStore_NeitherOperatorVerbPlansTheLegacyHourly_AnAttachedStoreStillDoes()
    {
        var legacyHourly = "collect." + TimescaleSupport.QueryStoreStatsHourlyView;
        bool PlansLegacyHourly(IEnumerable<RollupBackfillTarget> targets)
            => targets.Any(t => t.View == TimescaleSupport.QueryStoreStatsHourlyView || t.View == legacyHourly);
        bool PlansLegacyDaily(IEnumerable<RollupBackfillTarget> targets)
            => targets.Any(t => t.View == LegacyDaily || t.View == "collect." + LegacyDaily);

        Assert.True(PlansLegacyHourly(RollupBackfill.Targets));

        Assert.False(PlansLegacyHourly(DarlingCliCommands.QueryStoreSliceRepairRefreshTargets(LegacyQueryStoreFreeze.Frozen)));
        Assert.False(PlansLegacyHourly(DarlingCliCommands.BackfillRollupsTargets(LegacyQueryStoreFreeze.Frozen)));
        Assert.True(PlansLegacyDaily(DarlingCliCommands.QueryStoreSliceRepairRefreshTargets(LegacyQueryStoreFreeze.Frozen)));
        Assert.True(PlansLegacyDaily(DarlingCliCommands.BackfillRollupsTargets(LegacyQueryStoreFreeze.Frozen)));
        var skip = RollupBackfill.FrozenLegacyQueryStoreHourlySkipLine(LegacyQueryStoreFreeze.Frozen);
        Assert.NotNull(skip);
        Assert.Contains(TimescaleSupport.QueryStoreStatsHourlyView, skip);

        foreach (var open in new[] { LegacyQueryStoreFreeze.NotReached, LegacyQueryStoreFreeze.Unknown })
        {
            Assert.True(PlansLegacyHourly(DarlingCliCommands.QueryStoreSliceRepairRefreshTargets(open)));
            Assert.True(PlansLegacyHourly(DarlingCliCommands.BackfillRollupsTargets(open)));
            Assert.Equal(RollupBackfill.Targets.Length, DarlingCliCommands.BackfillRollupsTargets(open).Count);
            Assert.Null(RollupBackfill.FrozenLegacyQueryStoreHourlySkipLine(open));
        }

        Assert.Equal(RollupBackfill.Targets.Length - 1, DarlingCliCommands.BackfillRollupsTargets(LegacyQueryStoreFreeze.Frozen).Count);
    }

    private static Task RunLiveAsync(string what, Func<NpgsqlConnection, CancellationToken, Task> body)
        => RunLiveAsync(what, (connection, _, ct) => body(connection, ct));

    private static async Task RunLiveAsync(string what, Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            $"Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10227 {what} test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10227 tests need TimescaleDB.");
            await body(connection, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The copy runs on its own budget inside the pass. Its budget runs out after one batch: the step returns (it does not throw into
    /// the pass), the pass counts as a failed one and halves the batch to 15 days, the marker stays at batch 1's low edge, and the steps
    /// after the copy run on the same connection in the same pass (the freeze reads NotReached and attaches nothing, the router still
    /// reads the legacy daily alone). With the batch cap already spent a pass runs one 15-day batch and starts no second one, and the
    /// next pass with a whole budget resumes from the marker, finishes and clears the failure count.
    /// </summary>
    [Fact]
    public Task TheCopysBudget_SpentAfterOneBatch_LeavesTheMarkerThere_TheStepsAfterItRun_AndTheNextPassResumes()
        => RunLiveAsync("copy budget", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var legacyDays = await ReadDaysAsync(connection, "collect." + LegacyDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct);

            /* The budget runs out once batch 1 has committed: the next batch's start is cancelled and the step catches it. */
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct, afterBatch: n =>
                    {
                        if (n == 1)
                        {
                            copyBudget.Cancel();
                        }
                    }));
            }

            var mid = await MarkerAsync(connection, ct);
            Assert.Equal(D0.AddDays(-17), mid!.Low);
            Assert.False(mid.IsDone);
            Assert.Equal(15, mid.BatchDays);
            Assert.Equal(1, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.Equal(147, (await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct)).Count);

            /* The steps after the copy, on the same connection: the freeze waits and the router reads the legacy daily alone. */
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(LegacyDaily, await DeepRouteAsync(connection, ct));

            /* The batch cap already spent: one 15-day batch (days -18 to -32) and no second. */
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached, copyBudget, TimeSpan.Zero, ct));
            }

            Assert.Equal(D0.AddDays(-32), (await MarkerAsync(connection, ct))!.Low);
            Assert.Equal(15, (await MarkerAsync(connection, ct))!.BatchDays);

            /* The next pass resumes from the marker and finishes. */
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct));
            }

            Assert.Equal(legacyDays, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct));
            Assert.Equal(CorrectedDaily, await DeepRouteAsync(connection, ct));
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
        });

    /// <summary>
    /// A batch that can never finish inside the copy's budget (a second session holds a lock on the corrected daily's materialization
    /// that the batch's DELETE waits on): every pass's budget cancels the batch, and each such pass counts as a failed pass with the
    /// cause "budget" and halves the marker's batch size (30, 15, 7, 3). The third logs the error. Once the lock is gone the next pass
    /// copies 3-day batches and clears the count.
    /// </summary>
    [Fact]
    public Task ABatchThatOutrunsTheBudget_IsAFailedPass_HalvesTheBatch_AndRaisesTheErrorAfterThree()
        => RunLiveAsync("copy budget failure", async (connection, connectionString, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1));
            Assert.Equal(30, (await MarkerAsync(connection, ct))!.BatchDays);

            await using var holder = new NpgsqlConnection(connectionString);
            await holder.OpenAsync(ct);
            await using var hold = await holder.BeginTransactionAsync(ct);
            await using (var lockMat = new NpgsqlCommand($"LOCK TABLE {await MaterializationAsync(connection, CorrectedDaily, ct)} IN SHARE MODE", holder, hold))
            {
                await lockMat.ExecuteNonQueryAsync(ct);
            }

            var log = new CapturingTestLogger();
            var expected = new[] { 15, 7, 3 };
            for (var pass = 1; pass <= 3; pass++)
            {
                using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct);
                copyBudget.CancelAfter(TimeSpan.FromSeconds(3));
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, log, Reached, copyBudget, TimeSpan.FromHours(1), ct));
                Assert.Equal(pass, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
                var marker = await MarkerAsync(connection, ct);
                Assert.Equal(expected[pass - 1], marker!.BatchDays);
                Assert.Equal(D0.AddDays(-17), marker.Low);
            }

            Assert.Contains("failed 3 passes in a row: budget", log.Joined, StringComparison.Ordinal);

            await hold.RollbackAsync(ct);
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct));
            }

            var after = await MarkerAsync(connection, ct);
            Assert.Equal(3, after!.BatchDays);
            Assert.Equal(D0.AddDays(-17 - (12 * 3)), after.Low);
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
        });

    /// <summary>The copy's budget keeps a reserve for the steps after it: at most two minutes, never more than the pass has left after the
    /// reserve, and no copy at all under ten seconds.</summary>
    [Fact]
    public void TheCopysBudget_KeepsTheReserve()
    {
        var reserve = TimeSpan.FromMinutes(3);
        Assert.Equal(TimeSpan.FromMinutes(2), TimescaleSupport.QueryStoreDailyCopyBudgetFor(TimeSpan.FromMinutes(5), reserve));
        Assert.Equal(TimeSpan.FromMinutes(1), TimescaleSupport.QueryStoreDailyCopyBudgetFor(TimeSpan.FromMinutes(4), reserve));
        Assert.Equal(TimeSpan.FromSeconds(10), TimescaleSupport.QueryStoreDailyCopyBudgetFor(reserve + TimeSpan.FromSeconds(10), reserve));
        Assert.Null(TimescaleSupport.QueryStoreDailyCopyBudgetFor(reserve + TimeSpan.FromSeconds(9), reserve));
        Assert.Null(TimescaleSupport.QueryStoreDailyCopyBudgetFor(TimeSpan.FromMinutes(1), reserve));
    }

    /// <summary>
    /// A pass with too little left for the copy after the reserve skips it: no marker, no failure counted, one Information line, and the
    /// steps after it run (the freeze reads NotReached and attaches nothing). A pass with its whole budget copies.
    /// </summary>
    [Fact]
    public Task APassWithLittleLeft_SkipsTheCopy_AndTheStepsAfterItRun()
        => RunLiveAsync("copy reserve", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var reserve = TimeSpan.FromMinutes(3);
            var log = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.NotDue, await TimescaleSupport.RunQueryStoreDailyCopyInPassAsync(
                connection, log, Reached, reserve + TimeSpan.FromSeconds(5), reserve, ct));
            Assert.Contains("skips this pass", log.Joined, StringComparison.Ordinal);
            Assert.Null(await MarkerAsync(connection, ct));
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.RunQueryStoreDailyCopyInPassAsync(
                connection, null, Reached, TimeSpan.FromMinutes(5), reserve, ct));
            Assert.True((await MarkerAsync(connection, ct))!.IsDone);
        });

    /// <summary>
    /// On a done copy the heal check runs once a UTC day, or when the corrected daily's materialization or oldest bucket changes. A second
    /// pass the same day with nothing changed checks nothing (its Debug line says so); the next day's pass checks again; a corrected daily
    /// that loses its oldest days is checked and healed on the next pass.
    /// </summary>
    [Fact]
    public Task ADoneCopy_ChecksForHealsOnceADay_UnlessTheCorrectedDailyChanges()
        => RunLiveAsync("done-copy heal gate", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var done = await MarkerAsync(connection, ct);
            Assert.Equal(Reached.Date, done!.HealedDay);
            Assert.NotNull(done.HealedMaterialization);
            Assert.Equal(D0.AddDays(-60), done.HealedFloor);

            const string skipped = "so this pass checks nothing";
            var same = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, same, Reached.AddHours(5), ct));
            Assert.Contains(skipped, same.Joined, StringComparison.Ordinal);

            var nextDay = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, nextDay, Reached.AddDays(1), ct));
            Assert.DoesNotContain(skipped, nextDay.Joined, StringComparison.Ordinal);
            Assert.Equal(Reached.AddDays(1).Date, (await MarkerAsync(connection, ct))!.HealedDay);

            var again = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, again, Reached.AddDays(1), ct));
            Assert.Contains(skipped, again.Joined, StringComparison.Ordinal);

            var copied = await CorrectedHashAsync(connection, D0.AddDays(131), ct);
            await RollAsync(connection, CorrectedDaily, D0.AddDays(-30), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(copied, await CorrectedHashAsync(connection, D0.AddDays(131), ct));
        });

    /// <summary>
    /// A frozen store loses the copy's marker (only an operator can) and its milestone slips: the verdict cannot say whether the legacy
    /// hourly was frozen, so it is Unknown and nothing attaches the legacy hourly's policy.
    /// </summary>
    [Fact]
    public Task AFrozenStore_WithNoMarkerAndASlippedMilestone_IsUnknown_AndAttachesNothing()
        => RunLiveAsync("lost marker latch", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            await using (var lose = new NpgsqlCommand(
                $"DELETE FROM collect.collector_state WHERE server_id = 0 AND collector_name = '{TimescaleSupport.QueryStoreDailyCopyOwner}' AND state_key = '{TimescaleSupport.QueryStoreDailyCopyKey}'", connection))
            {
                Assert.Equal(1, await lose.ExecuteNonQueryAsync(ct));
            }

            await RollAsync(connection, CorrectedHourly, D0.AddDays(40), ct);
            var oldest = (await FloorAsync(connection, CorrectedHourly, ct))!.Value;
            var slipped = oldest + TimescaleSupport.HourlyRetentionSpan - TimeSpan.FromHours(1);
            Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, slipped, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, slipped, ct));
            Assert.False(TimescaleSupport.AttachesLegacyQueryStoreHourlyPolicy(await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, slipped, ct)));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            /* The corrected hourly emptied too: the freeze latch the first detach wrote still says this store was frozen. */
            await RollAsync(connection, CorrectedHourly, D0.AddDays(400), ct);
            Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, slipped, ct));
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
        });

    /// <summary>
    /// A store that was never frozen loses the legacy hourly's refresh policy (a policy add that failed, or an operator who removed it)
    /// while the corrected hourly holds buckets short of the milestone and there is no copy marker. No freeze latch: the verdict is
    /// NotReached and the ensure sweep attaches the policy again.
    /// </summary>
    [Fact]
    public Task ANeverFrozenStore_WhosePolicyWasRemoved_GetsItBackFromTheSweep()
        => RunLiveAsync("never frozen re-attach", async (connection, ct) =>
        {
            var recent = DateTime.SpecifyKind(LiveClock.Now().Date.AddDays(-2), DateTimeKind.Unspecified);
            await InsertRowAsync(connection, recent.AddHours(6).AddMinutes(30), 1, ct);
            await RefreshCorrectedAsync(connection, recent.AddDays(-1), recent.AddDays(1), ct);
            await RefreshLegacyAsync(connection, recent.AddDays(-1), recent.AddDays(1), ct);
            Assert.NotNull(await FloorAsync(connection, CorrectedHourly, ct));
            Assert.Null(await MarkerAsync(connection, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));

            await using (var remove = new NpgsqlCommand($"SELECT remove_continuous_aggregate_policy('collect.{LegacyHourly}')", connection))
            {
                await remove.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, LiveClock.Now(), ct));
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
        });

    /// <summary>
    /// A store that was never frozen loses the legacy hourly's refresh policy and then reaches the milestone before any copy. No freeze
    /// latch: the verdict is NotReached (not Frozen), the ensure sweep attaches the policy again, and the copy's first marker is the cut
    /// of a first copy that runs newest first from F, not a done marker for a lost one.
    /// </summary>
    [Fact]
    public Task ANeverFrozenStore_AtTheMilestoneWithNoPolicy_CopiesFromTheStart_AndGetsThePolicyBack()
        => RunLiveAsync("never frozen at milestone", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Null(await MarkerAsync(connection, ct));
            await using (var remove = new NpgsqlCommand($"SELECT remove_continuous_aggregate_policy('collect.{LegacyHourly}')", connection))
            {
                await remove.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.True(TimescaleSupport.LegacyQueryStoreHourlyFreezes(await FloorAsync(connection, CorrectedHourly, ct), Reached));
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1));
            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Equal(QueryStoreDailyCopyMarker.Copying, marker.State);
            Assert.True(marker.Low < marker.Floor);
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
        });

    /// <summary>
    /// The freeze latch governs only a store with no whole copy. A detached policy with a done marker is Frozen with or without the latch
    /// row (a store frozen before the latch existed, or one that lost it), at the milestone and with the milestone slipped, and the
    /// ensure sweep attaches nothing.
    /// </summary>
    [Fact]
    public Task ADetachedPolicy_WithADoneMarker_IsFrozenWithoutTheLatch_AndAttachesNothing()
        => RunLiveAsync("done marker no latch", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            await using (var lose = new NpgsqlCommand(
                $"DELETE FROM collect.collector_state WHERE server_id = 0 AND collector_name = '{TimescaleSupport.QueryStoreDailyCopyOwner}' AND state_key = '{TimescaleSupport.LegacyQueryStoreFreezeLatchKey}'", connection))
            {
                Assert.Equal(1, await lose.ExecuteNonQueryAsync(ct));
            }

            Assert.True((await MarkerAsync(connection, ct))!.IsDone);
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct));
            await RollAsync(connection, CorrectedHourly, D0.AddDays(40), ct);
            var slipped = (await FloorAsync(connection, CorrectedHourly, ct))!.Value + TimescaleSupport.HourlyRetentionSpan - TimeSpan.FromHours(1);
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, slipped, ct));
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
        });

    /// <summary>
    /// A heal stopped by maxBatches does not stamp its check. On a done, frozen copy whose corrected daily lost more than one batch of days
    /// below F (days -60 to -21, 40 days against a batch of 30), a pass of one batch heals 30 of them, and a second pass at the same clock
    /// heals the rest instead of reading the check as current.
    /// </summary>
    [Fact]
    public Task APartialHeal_LeavesTheCheckUnstamped_SoTheNextPassTheSameDayHealsTheRest()
        => RunLiveAsync("partial heal stamp", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            var whole = await CorrectedHashAsync(connection, D0.AddDays(13), ct);

            await RollAsync(connection, CorrectedDaily, D0.AddDays(-20), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1));
            Assert.Equal(D0.AddDays(-50), await FloorAsync(connection, CorrectedDaily, ct));

            var second = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, second, Reached, ct));
            Assert.DoesNotContain("so this pass checks nothing", second.Joined, StringComparison.Ordinal);
            Assert.Equal(D0.AddDays(-60), await FloorAsync(connection, CorrectedDaily, ct));
            Assert.Equal(whole, await CorrectedHashAsync(connection, D0.AddDays(13), ct));

            /* Now the check reached the end of its range and stamped: the next pass the same day checks nothing. */
            var third = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, third, Reached, ct));
            Assert.Contains("so this pass checks nothing", third.Joined, StringComparison.Ordinal);
        });

    /// <summary>
    /// The work after the copy's batches runs on its own budget, not the pass's. The pass that makes the copy whole, on a pass token of its
    /// own and a finish budget that is already spent, returns Done without throwing, keeps the [Low, F) ANALYZE pending in the marker, and
    /// the freeze after it still runs on the pass token. Its batches committed, so the pass is recorded on the short write timeout though
    /// the finish budget is spent, and the failure count clears. The next pass analyzes the pending chunks (the oldest copied chunk gets its
    /// statistics), clears the pending edge and stamps the heal check, and the pass after that takes the done shortcut.
    /// </summary>
    [Fact]
    public Task ACutFinishBudget_LeavesTheAnalyzePending_TheFreezeStillRuns_AndALaterPassFinishesIt()
        => RunLiveAsync("finish budget", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            await SetFailuresAsync(connection, 2, ct);
            using var pass = CancellationTokenSource.CreateLinkedTokenSource(ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, passToken: pass.Token, finishBudget: TimeSpan.Zero));
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            var cut = (await MarkerAsync(connection, ct))!;
            Assert.True(cut.IsDone);
            Assert.True(cut.Low < cut.Floor);
            Assert.Equal(cut.Low, cut.AnalyzeFrom);
            Assert.Null(cut.HealedDay);
            Assert.False(pass.IsCancellationRequested);
            Assert.Null(await OldestCopiedChunkAnalyzedAsync(connection, cut, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, pass.Token));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            var later = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, later, Reached, ct, passToken: pass.Token, finishBudget: TimeSpan.FromMinutes(10)));
            Assert.DoesNotContain("so this pass checks nothing", later.Joined, StringComparison.Ordinal);
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.AnalyzeFrom);
            Assert.Equal(Reached.Date, finished.HealedDay);
            Assert.NotNull(await OldestCopiedChunkAnalyzedAsync(connection, cut, ct));

            var next = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, next, Reached, ct));
            Assert.Contains("so this pass checks nothing", next.Joined, StringComparison.Ordinal);
        });

    /// <summary>
    /// The done gate's oldest-bucket read plans the oldest chunk alone. On a done copy whose corrected daily spans many chunks, the read
    /// inside a transaction holds a lock on one chunk of the materialization (a min(bucket) over the whole materialization plans, and so
    /// locks, every chunk), and it answers what min(bucket) over every chunk answers, also once the oldest chunk is emptied.
    /// </summary>
    [Fact]
    public Task TheOldestBucketRead_PlansTheOldestChunkAlone_WithTheSameAnswer()
        => RunLiveAsync("oldest chunk read", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var mat = (await TimescaleSupport.ResolveMaterializationAsync(connection, CorrectedDaily, ct))!.Value;
            Assert.True(await ChunkCountAsync(connection, mat, ct) > 2);

            await using (var tx = await connection.BeginTransactionAsync(ct))
            {
                var oldest = await TimescaleSupport.ReadMaterializationOldestBucketAsync(connection, mat, ct);
                Assert.Equal(1L, await ChunkLocksHeldAsync(connection, mat, ct));
                Assert.Equal(await WholeMinAsync(connection, mat, ct), oldest);
                await tx.RollbackAsync(ct);
            }

            /* The oldest chunk emptied (no product path leaves one for long: the copy deletes and inserts a day in one transaction and
               retention drops whole chunks, so the test deletes its rows itself): the read falls back to every chunk and still agrees. */
            await using (var empty = new NpgsqlCommand(
                $"DELETE FROM \"{mat.Schema}\".\"{mat.Name}\" WHERE bucket < (SELECT range_end::timestamp FROM timescaledb_information.chunks WHERE hypertable_schema = $1 AND hypertable_name = $2 ORDER BY range_start LIMIT 1)", connection))
            {
                empty.Parameters.AddWithValue(mat.Schema);
                empty.Parameters.AddWithValue(mat.Name);
                Assert.True(await empty.ExecuteNonQueryAsync(ct) > 0);
            }

            Assert.Equal(await WholeMinAsync(connection, mat, ct), await TimescaleSupport.ReadMaterializationOldestBucketAsync(connection, mat, ct));
            Assert.NotNull(await WholeMinAsync(connection, mat, ct));
        });

    /// <summary>
    /// #10474: the freeze read reads the corrected hourly's oldest bucket only where it decides the verdict. On a store at the milestone,
    /// an attached policy with no marker and with a copy one batch in, and a detached policy with no freeze latch, are NotReached with
    /// no floor read at all. With the latch the floor is read once per call, from the oldest chunk alone (the bounded min), and the store
    /// is Frozen at the milestone and Unknown short of it.
    /// </summary>
    [Fact]
    public Task TheFloorRead_IsSkippedShortOfAWholeCopy_UntilTheLatchIsRead()
        => RunLiveAsync("floor read short of a whole copy", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.True(TimescaleSupport.LegacyQueryStoreHourlyFreezes(await FloorAsync(connection, CorrectedHourly, ct), Reached));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Null(await MarkerAsync(connection, ct));

            using var floorReads = new NpgsqlCommandCounter(connection.Database, "min(bucket)");
            using var boundedReads = new NpgsqlCommandCounter(connection.Database, "min(bucket)", "WHERE bucket <");
            await AssertControlCountedAsync(connection, floorReads, boundedReads, ct);

            /* Attached, no marker. */
            Assert.Equal((0L, 0L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct))));

            /* Attached, the copy one batch in: the state the copy holds for a whole pass or more on a deep store. */
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1));
            Assert.Equal(QueryStoreDailyCopyMarker.Copying, (await MarkerAsync(connection, ct))!.State);
            Assert.Equal((0L, 0L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct))));

            /* Detached, no latch. */
            await using (var remove = new NpgsqlCommand($"SELECT remove_continuous_aggregate_policy('collect.{LegacyHourly}')", connection))
            {
                await remove.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal((0L, 0L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct))));

            /* Detached, the latch written: the floor decides, read once from the oldest chunk. */
            await WriteLatchAsync(connection, ct);
            Assert.Equal((1L, 1L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct))));
            Assert.Equal((1L, 1L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, NotReached, ct))));
        });

    /// <summary>
    /// #10474: with the policy attached and the copy whole the floor decides the first detach, so the freeze read reads it once per call,
    /// from the oldest chunk alone (the bounded min), and the store is Frozen at the milestone and NotReached short of it.
    /// </summary>
    [Fact]
    public Task TheFloorRead_RunsOnceFromTheOldestChunk_WhenTheCopyIsWholeAndThePolicyAttached()
        => RunLiveAsync("floor read on a whole copy", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.True((await MarkerAsync(connection, ct))!.IsDone);
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));

            using var floorReads = new NpgsqlCommandCounter(connection.Database, "min(bucket)");
            using var boundedReads = new NpgsqlCommandCounter(connection.Database, "min(bucket)", "WHERE bucket <");
            await AssertControlCountedAsync(connection, floorReads, boundedReads, ct);

            Assert.Equal((1L, 1L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct))));
            Assert.Equal((1L, 1L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, NotReached, ct))));
        });

    /// <summary>
    /// #10474: on a compressed corrected hourly the floor read answers what min(bucket) over the view answers, and plans one chunk of the
    /// materialization (a min(bucket) over the view plans, and so locks, every chunk): with every chunk compressed, with the oldest chunk
    /// holding no row, with every chunk empty and with no chunk at all.
    /// </summary>
    [Fact]
    public Task TheCorrectedHourlyFloorRead_OnACompressedView_AnswersWhatMinBucketAnswers()
        => RunLiveAsync("corrected hourly floor read", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var mat = (await TimescaleSupport.ResolveMaterializationAsync(connection, CorrectedHourly, ct))!.Value;
            var chunks = await ChunkCountAsync(connection, mat, ct);
            Assert.True(chunks > 2);
            if (await ScalarStringAsync(connection, $"SELECT compression_enabled::text FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{CorrectedHourly}'", ct) != "true")
            {
                await ExecAsync(connection, $"ALTER MATERIALIZED VIEW collect.{CorrectedHourly} SET (timescaledb.compress = true)", ct);
            }

            await ExecAsync(connection, $"SELECT count(compress_chunk(c, true)) FROM show_chunks('collect.{CorrectedHourly}') AS c", ct);
            Assert.Equal(chunks, await ScalarLongAsync(connection,
                $"SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = '{mat.Schema}' AND hypertable_name = '{mat.Name}' AND is_compressed", ct));
            var materializedOnly = await ScalarStringAsync(connection,
                $"SELECT materialized_only::text FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{CorrectedHourly}'", ct) == "true";

            /* Every chunk compressed: the oldest bucket, from one chunk. */
            var viewFloor = await FloorAsync(connection, CorrectedHourly, ct);
            Assert.NotNull(viewFloor);
            await using (var tx = await connection.BeginTransactionAsync(ct))
            {
                var oldest = await TimescaleSupport.ReadCorrectedHourlyOldestBucketAsync(connection, ct);
                Assert.Equal(1L, await ChunkLocksHeldAsync(connection, mat, ct));
                Assert.Equal(viewFloor, oldest);
                await tx.RollbackAsync(ct);
            }

            /* The oldest chunk holds no row: the read falls through to the chunks above it. */
            var oldestChunk = (await ScalarStringAsync(connection,
                $"SELECT format('%I.%I', chunk_schema, chunk_name) FROM timescaledb_information.chunks WHERE hypertable_schema = '{mat.Schema}' AND hypertable_name = '{mat.Name}' ORDER BY range_start LIMIT 1", ct))!;
            await ExecAsync(connection, $"SELECT decompress_chunk('{oldestChunk}')", ct);
            Assert.True(await ScalarLongAsync(connection, $"WITH gone AS (DELETE FROM {oldestChunk} RETURNING 1) SELECT count(*) FROM gone", ct) > 0);
            Assert.Equal(chunks, await ChunkCountAsync(connection, mat, ct));
            var above = await FloorAsync(connection, CorrectedHourly, ct);
            Assert.NotNull(above);
            Assert.True(above > viewFloor);
            Assert.Equal(above, await TimescaleSupport.ReadCorrectedHourlyOldestBucketAsync(connection, ct));

            /* Every chunk empty. */
            await ExecAsync(connection, $"SELECT count(decompress_chunk(c, true)) FROM show_chunks('collect.{CorrectedHourly}') AS c", ct);
            Assert.Equal(0L, await ScalarLongAsync(connection,
                $"SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = '{mat.Schema}' AND hypertable_name = '{mat.Name}' AND is_compressed", ct));
            await ExecAsync(connection, $"DELETE FROM \"{mat.Schema}\".\"{mat.Name}\"", ct);
            Assert.Equal(chunks, await ChunkCountAsync(connection, mat, ct));
            var emptied = await TimescaleSupport.ReadCorrectedHourlyOldestBucketAsync(connection, ct);
            Assert.Equal(await FloorAsync(connection, CorrectedHourly, ct), emptied);
            if (materializedOnly)
            {
                Assert.Null(emptied);
            }

            /* No chunk at all. */
            await ExecAsync(connection, $"SELECT drop_chunks('collect.{CorrectedHourly}', older_than => '3000-01-01'::timestamp)", ct);
            Assert.Equal(0L, await ChunkCountAsync(connection, mat, ct));
            var none = await TimescaleSupport.ReadCorrectedHourlyOldestBucketAsync(connection, ct);
            Assert.Equal(await FloorAsync(connection, CorrectedHourly, ct), none);
            if (materializedOnly)
            {
                Assert.Null(none);
            }
        });

    /// <summary>The counters see a control statement that carries both fragments, once each, so a count of 0 is never a renamed tag.</summary>
    private static async Task AssertControlCountedAsync(
        NpgsqlConnection connection, NpgsqlCommandCounter floorReads, NpgsqlCommandCounter boundedReads, CancellationToken ct)
    {
        await using (var control = new NpgsqlCommand("SELECT min(bucket) FROM (SELECT 1 AS bucket) AS c WHERE bucket < 2", connection))
        {
            await control.ExecuteScalarAsync(ct);
        }

        Assert.Equal(1L, floorReads.Count);
        Assert.Equal(1L, boundedReads.Count);
    }

    /// <summary>How many floor reads (any min(bucket)) and bounded floor reads (min(bucket) below an edge) <paramref name="read"/> ran.</summary>
    private static async Task<(long Floor, long Bounded)> FloorReadsDuringAsync(
        NpgsqlCommandCounter floorReads, NpgsqlCommandCounter boundedReads, Func<Task> read)
    {
        var floor = floorReads.Count;
        var bounded = boundedReads.Count;
        await read();
        return (floorReads.Count - floor, boundedReads.Count - bounded);
    }

    /// <summary>Writes the freeze latch row the first detach writes.</summary>
    private static async Task WriteLatchAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var write = new NpgsqlCommand(
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (0, $1, $2, $3, now() AT TIME ZONE 'UTC') "
            + "ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value",
            connection);
        write.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyOwner);
        write.Parameters.AddWithValue(TimescaleSupport.LegacyQueryStoreFreezeLatchKey);
        write.Parameters.AddWithValue("2026-06-11 00:00:00");
        await write.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// The done shortcut runs five statements (the extension, the legacy pair, the marker, the catalog row and the oldest-bucket check),
    /// and its oldest-bucket check plans one chunk. A bucket below the stamped one the same UTC day is still seen: the next pass checks
    /// again and stamps the new oldest bucket, and the pass after it takes the shortcut.
    /// </summary>
    [Fact]
    public Task TheDoneShortcut_RunsFiveStatements_AndAnOlderBucketTheSameDayIsStillChecked()
        => RunLiveAsync("done shortcut statements", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var stamped = (await MarkerAsync(connection, ct))!;
            var mat = (await TimescaleSupport.ResolveMaterializationAsync(connection, CorrectedDaily, ct))!.Value;
            Assert.Equal(await WholeMinAsync(connection, mat, ct), stamped.HealedFloor);
            const string skipped = "so this pass checks nothing";

            using (var counter = new NpgsqlCommandCounter(connection.Database))
            {
                await using (var control = new NpgsqlCommand("SELECT 1", connection))
                {
                    await control.ExecuteScalarAsync(ct);
                }

                Assert.Equal(1L, counter.Count);
                var shortcut = new CapturingTestLogger();
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, shortcut, Reached.AddHours(5), ct));
                Assert.Contains(skipped, shortcut.Joined, StringComparison.Ordinal);
                Assert.Equal(6L, counter.Count);
            }

            await using (var tx = await connection.BeginTransactionAsync(ct))
            {
                Assert.True(await TimescaleSupport.MaterializationOldestBucketIsAsync(connection, mat, stamped.HealedFloor, ct));
                Assert.Equal(1L, await ChunkLocksHeldAsync(connection, mat, ct));
                await tx.RollbackAsync(ct);
            }

            /* One row a day below the stamped oldest bucket, the same UTC day: the next pass checks and stamps it. */
            var older = stamped.HealedFloor!.Value.AddDays(-1);
            await using (var copy = new NpgsqlCommand(string.Create(CultureInfo.InvariantCulture,
                $"CREATE TEMP TABLE r18_older AS SELECT * FROM \"{mat.Schema}\".\"{mat.Name}\" WHERE bucket = '{stamped.HealedFloor:yyyy-MM-dd}'::timestamp LIMIT 1; "
                + $"UPDATE r18_older SET bucket = '{older:yyyy-MM-dd}'::timestamp; INSERT INTO \"{mat.Schema}\".\"{mat.Name}\" SELECT * FROM r18_older"), connection))
            {
                await copy.ExecuteNonQueryAsync(ct);
            }

            Assert.False(await TimescaleSupport.MaterializationOldestBucketIsAsync(connection, mat, stamped.HealedFloor, ct));
            var moved = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, moved, Reached.AddHours(6), ct));
            Assert.DoesNotContain(skipped, moved.Joined, StringComparison.Ordinal);
            Assert.Equal(older, (await MarkerAsync(connection, ct))!.HealedFloor);

            var after = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, after, Reached.AddHours(7), ct));
            Assert.Contains(skipped, after.Joined, StringComparison.Ordinal);
        });

    /// <summary>
    /// The done gate sees an oldest bucket that moves up under the same materialization on the same UTC day: the stamped oldest day's
    /// rows are deleted from the materialization, so no row is left at the stamped bucket, and the next pass that day runs the whole
    /// check, heals the day from the legacy daily and stamps it again.
    /// </summary>
    [Fact]
    public Task TheDoneShortcut_SeesTheOldestBucketMoveUpTheSameDay()
        => RunLiveAsync("done shortcut oldest bucket moved up", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var stamped = (await MarkerAsync(connection, ct))!;
            var mat = (await TimescaleSupport.ResolveMaterializationAsync(connection, CorrectedDaily, ct))!.Value;
            var oldest = stamped.HealedFloor!.Value;
            await using (var delete = new NpgsqlCommand(string.Create(CultureInfo.InvariantCulture,
                $"DELETE FROM \"{mat.Schema}\".\"{mat.Name}\" WHERE bucket = '{oldest:yyyy-MM-dd HH:mm:ss}'::timestamp"), connection))
            {
                Assert.True(await delete.ExecuteNonQueryAsync(ct) > 0);
            }

            Assert.NotEqual(oldest, await WholeMinAsync(connection, mat, ct));
            var moved = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, moved, Reached.AddHours(5), ct));
            Assert.DoesNotContain("so this pass checks nothing", moved.Joined, StringComparison.Ordinal);
            Assert.Equal(oldest, await WholeMinAsync(connection, mat, ct));
            var again = (await MarkerAsync(connection, ct))!;
            Assert.Equal(oldest, again.HealedFloor);
            Assert.Equal(Reached.Date, again.HealedDay);
        });

    /// <summary>The copy whole with its [Low, F) ANALYZE left pending (a finish budget already spent), and the chunks of [Low, F) oldest
    /// first.</summary>
    private static async Task<(QueryStoreDailyCopyMarker Marker, (string Schema, string Name) Mat, List<(string Name, DateTime Start, DateTime End)> Chunks)> PendingAnalyzeAsync(
        NpgsqlConnection connection, CancellationToken ct)
    {
        await SeedDeeperLegacyAsync(connection, ct);
        Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, finishBudget: TimeSpan.Zero));
        var marker = (await MarkerAsync(connection, ct))!;
        Assert.Equal(marker.Low, marker.AnalyzeFrom);
        var mat = (await TimescaleSupport.ResolveMaterializationAsync(connection, CorrectedDaily, ct))!.Value;
        var chunks = new List<(string Name, DateTime Start, DateTime End)>();
        await using (var list = new NpgsqlCommand(
            "SELECT format('%I.%I', chunk_schema, chunk_name), range_start, range_end FROM timescaledb_information.chunks WHERE hypertable_schema = $1 AND hypertable_name = $2 AND range_end > $3::timestamp AND range_start < $4::timestamp ORDER BY range_start", connection))
        {
            list.Parameters.AddWithValue(mat.Schema);
            list.Parameters.AddWithValue(mat.Name);
            list.Parameters.AddWithValue(marker.Low);
            list.Parameters.AddWithValue(marker.Floor);
            await using var reader = await list.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                chunks.Add((reader.GetString(0), reader.GetDateTime(1), reader.GetDateTime(2)));
            }
        }

        Assert.True(chunks.Count >= 2);
        return (marker, mat, chunks);
    }

    /// <summary>A second session that holds <paramref name="chunk"/> in SHARE UPDATE EXCLUSIVE mode, so an ANALYZE of it waits until the
    /// session is disposed (reads of the chunk do not wait).</summary>
    private static async Task<NpgsqlConnection> HoldChunkAsync(string connectionString, string chunk, CancellationToken ct)
    {
        var holder = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        await holder.OpenAsync(ct);
        await using var hold = new NpgsqlCommand($"BEGIN; LOCK TABLE {chunk} IN SHARE UPDATE EXCLUSIVE MODE", holder);
        await hold.ExecuteNonQueryAsync(ct);
        return holder;
    }

    private static async Task<long> AnalyzeCountAsync(NpgsqlConnection connection, string chunk, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand("SELECT coalesce((SELECT analyze_count FROM pg_stat_user_tables WHERE relid = $1::regclass), 0)", connection);
        read.Parameters.AddWithValue(chunk);
        return (long)(await read.ExecuteScalarAsync(ct))!;
    }

    /// <summary>
    /// One pass cut inside a chunk is not a drop. The pass after the cut one starts at the oldest pending chunk, its ANALYZE waits on a
    /// lock another session holds until the copy's lock timeout (the finish budget is far longer), so the pass is cut inside that chunk
    /// for the first time: the whole range stays pending and nothing is warned. Once the lock is gone the next pass analyzes the range,
    /// that chunk included, and stamps the heal check.
    /// </summary>
    [Fact]
    public Task APendingAnalyze_CutOnceInAChunk_StaysPending_AndTheNextPassFinishesIt()
        => RunLiveAsync("pending analyze cut once", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            var cut = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[0].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, cut, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
            }

            var once = (await MarkerAsync(connection, ct))!;
            Assert.Equal(marker.Low, once.AnalyzeFrom);
            Assert.Null(once.HealedDay);
            Assert.Equal(0, cut.CountAtLevel(LogLevel.Warning));
            Assert.Equal(0L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.AnalyzeFrom);
            Assert.Equal(Reached.Date, finished.HealedDay);
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
        });

    /// <summary>
    /// A chunk cut on two passes in a row is skipped, and only that chunk. Another session holds the oldest pending chunk, so its ANALYZE
    /// waits out the copy's lock timeout on two passes (the finish budget is far longer): the first records the cut, the second skips
    /// the chunk with one Warning that names it and moves the pending range to its upper edge. With the lock gone the next pass analyzes
    /// the chunks after it, not that one, and stamps the heal check, and the pass after takes the done shortcut.
    /// </summary>
    [Fact]
    public Task APendingAnalyze_ChunkCutTwiceInARow_IsSkipped_AndTheChunksAfterItStillRun()
        => RunLiveAsync("pending analyze chunk skipped", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            var first = new CapturingTestLogger();
            var second = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[0].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, first, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
                var once = (await MarkerAsync(connection, ct))!;
                Assert.Equal(marker.Low, once.AnalyzeFrom);
                Assert.Equal(chunks[0].Start, once.AnalyzeCut);
                Assert.Equal(0, first.CountAtLevel(LogLevel.Warning));

                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, second, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
            }

            var skipped = (await MarkerAsync(connection, ct))!;
            Assert.Equal(chunks[0].End, skipped.AnalyzeFrom);
            Assert.Null(skipped.AnalyzeCut);
            Assert.Null(skipped.HealedDay);
            Assert.Equal(1, second.CountAtLevel(LogLevel.Warning));
            Assert.Contains(chunks[0].Name, second.Joined, StringComparison.Ordinal);
            Assert.Contains("two passes in a row", second.Joined, StringComparison.Ordinal);

            var rest = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, rest, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.AnalyzeFrom);
            Assert.Equal(Reached.Date, finished.HealedDay);
            Assert.Equal(0, rest.CountAtLevel(LogLevel.Warning));
            Assert.Equal(0L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[1].Name, ct));
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[^1].Name, ct));

            var next = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, next, Reached.AddHours(1), ct, finishBudget: TimeSpan.FromMinutes(10)));
            Assert.Contains("so this pass checks nothing", next.Joined, StringComparison.Ordinal);
            Assert.Equal(marker.Floor, finished.Floor);
        });

    /// <summary>
    /// An ANALYZE that waits out its lock timeout (55P03, a compression job holding the chunk) is a budget cut, not a failure: the range
    /// ANALYZE keeps the chunks before it as analyzed and returns that chunk's edge, naming it.
    /// </summary>
    [Fact]
    public Task ALockTimeout_InThePendingAnalyze_IsABudgetCut_ThatKeepsTheProgress()
        => RunLiveAsync("pending analyze lock timeout", async (connection, connectionString, ct) =>
        {
            var (marker, mat, chunks) = await PendingAnalyzeAsync(connection, ct);
            await using var holder = await HoldChunkAsync(connectionString, chunks[1].Name, ct);
            await using (var timeout = new NpgsqlCommand("SET lock_timeout = '300ms'", connection))
            {
                await timeout.ExecuteNonQueryAsync(ct);
            }

            var range = await TimescaleSupport.AnalyzeQueryStoreDailyCopyRangeAsync(connection, mat, marker.Low, marker.Floor, CancellationToken.None, ct);
            Assert.Equal(chunks[1].Start, range.Left);
            Assert.Equal(chunks[1].Name, range.CutIn);
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
        });

    /// <summary><see cref="Timeout.InfiniteTimeSpan"/> as the finish budget is no budget: the pass that makes the copy whole analyzes all
    /// of [Low, F) and stamps the heal check.</summary>
    [Fact]
    public Task AnInfiniteFinishBudget_IsNoBudget()
        => RunLiveAsync("infinite finish budget", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, finishBudget: Timeout.InfiniteTimeSpan));
            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.AnalyzeFrom);
            Assert.Equal(Reached.Date, done.HealedDay);
            Assert.NotNull(await OldestCopiedChunkAnalyzedAsync(connection, done, ct));
        });

    /// <summary>
    /// A pending ANALYZE resumes where the pass before stopped. The pass analyzes the first chunk and is cut on the second (another
    /// session holds it, so its ANALYZE waits out the copy's lock timeout, and the finish budget is far longer): the marker keeps the
    /// second chunk's edge, and the pass is recorded (it moved the copy on), so the failure count clears. The next pass analyzes from that edge only (the first chunk is not analyzed
    /// again), clears the pending edge and stamps the heal check.
    /// </summary>
    [Fact]
    public Task APendingAnalyze_ResumesWhereThePassBeforeStopped_AndRecordsThePass()
        => RunLiveAsync("pending analyze resume", async (connection, connectionString, ct) =>
        {
            var (_, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            await using (var failures = new NpgsqlCommand(TimescaleSupport.UpsertQueryStoreDailyCopyStateSql, connection))
            {
                failures.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyFailuresKey);
                failures.Parameters.AddWithValue("2");
                await failures.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(2, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            await using (var holder = await HoldChunkAsync(connectionString, chunks[1].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, null, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
                var moved = (await MarkerAsync(connection, ct))!;
                Assert.Equal(chunks[1].Start, moved.AnalyzeFrom);
                Assert.Null(moved.HealedDay);
                Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
                Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            }

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.AnalyzeFrom);
            Assert.Equal(Reached.Date, finished.HealedDay);
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[1].Name, ct));
        });

    /// <summary>
    /// A pass cancelled while its pending ANALYZE waits propagates the cancel and is not read as a cut. The pass before was cut inside the
    /// oldest pending chunk (another session holds it), so a cancel read as a second cut would skip that chunk with a Warning. The test
    /// cancels the pass once its ANALYZE of that chunk is seen waiting on the lock: the cancel propagates, the marker is as it was, no
    /// Warning is logged, and a session other than the copy's can take the copy's lock. Once the lock on the chunk is gone the next pass
    /// analyzes the range and stamps.
    /// </summary>
    [Fact]
    public Task APassCancelledMidAnalyze_KeepsTheAnalyzePending_AndReleasesTheLock()
        => RunLiveAsync("pending analyze cancelled", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            var cancelled = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[0].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, null, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
                var cutOnce = (await MarkerAsync(connection, ct))!;
                Assert.Equal(chunks[0].Start, cutOnce.AnalyzeCut);

                using var pass = CancellationTokenSource.CreateLinkedTokenSource(ct);
                var run = TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, cancelled, Reached, ct, passToken: pass.Token, finishBudget: TimeSpan.FromMinutes(10));
                Assert.True(await WaitUntilAnalyzeWaitsAsync(connectionString, connection.ProcessID, chunks[0].Name, run, ct));
                await pass.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run);
                var after = (await MarkerAsync(connection, ct))!;
                Assert.Equal(cutOnce.AnalyzeFrom, after.AnalyzeFrom);
                Assert.Equal(cutOnce.AnalyzeCut, after.AnalyzeCut);
                Assert.Equal(0, cancelled.CountAtLevel(LogLevel.Warning));
            }

            await using (var other = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString))
            {
                await other.OpenAsync(ct);
                await using (var take = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", other))
                {
                    take.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyLockKey);
                    Assert.True(await take.ExecuteScalarAsync(ct) is true);
                }

                await using var release = new NpgsqlCommand("SELECT pg_advisory_unlock($1)", other);
                release.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyLockKey);
                Assert.True(await release.ExecuteScalarAsync(ct) is true);
            }

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.AnalyzeFrom);
            Assert.Equal(Reached.Date, finished.HealedDay);
            Assert.Equal(marker.Floor, finished.Floor);
        });

    /// <summary>
    /// A finish budget the copy's 30 s lock timeout cannot beat, so a held chunk is cut the way the default settings cut it: the finish
    /// budget cancels the ANALYZE during its lock wait. The budget starts after the batches, and before the first ANALYZE only the
    /// heal check's compare and the chunk list run, so 20 s leaves a loaded host far more than that work takes, and the lock timeout,
    /// which starts only at the ANALYZE, cannot fire first.
    /// </summary>
    private static readonly TimeSpan BudgetBelowTheLockTimeout = TimeSpan.FromSeconds(20);

    /// <summary>
    /// The cut the default settings make: the finish budget cancels the ANALYZE of the oldest pending chunk while it waits on a lock
    /// another session holds. The first such pass records the cut in that chunk and nothing is warned, and the pass is recorded on the
    /// short write timeout (the cut moved the copy on), so the failure count clears. The second skips the chunk with one Warning and
    /// moves the pending range to its upper edge. With the lock gone the next pass analyzes the chunks after it and stamps.
    /// </summary>
    [Fact]
    public Task APendingAnalyze_CutByTheFinishBudget_IsRecordedOnce_ThenTheChunkIsSkipped()
        => RunLiveAsync("pending analyze budget cut", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            await SetFailuresAsync(connection, 2, ct);
            var first = new CapturingTestLogger();
            var second = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[0].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, first, Reached, ct, finishBudget: BudgetBelowTheLockTimeout));
                var once = (await MarkerAsync(connection, ct))!;
                Assert.Equal(marker.Low, once.AnalyzeFrom);
                Assert.Equal(chunks[0].Start, once.AnalyzeCut);
                Assert.Null(once.HealedDay);
                Assert.Equal(0, first.CountAtLevel(LogLevel.Warning));
                Assert.Equal(0L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
                Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));

                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, second, Reached, ct, finishBudget: BudgetBelowTheLockTimeout));
            }

            var skipped = (await MarkerAsync(connection, ct))!;
            Assert.Equal(chunks[0].End, skipped.AnalyzeFrom);
            Assert.Null(skipped.AnalyzeCut);
            Assert.Null(skipped.HealedDay);
            Assert.Equal(1, second.CountAtLevel(LogLevel.Warning));
            Assert.Contains(chunks[0].Name, second.Joined, StringComparison.Ordinal);
            Assert.Contains("two passes in a row", second.Joined, StringComparison.Ordinal);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.AnalyzeFrom);
            Assert.Equal(Reached.Date, finished.HealedDay);
            Assert.Equal(0L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[1].Name, ct));
        });

    /// <summary>
    /// Skipping the last pending chunk leaves nothing pending. Another session holds the newest chunk of [Low, F), so on two passes the
    /// finish budget cuts its ANALYZE: the first analyzes the chunks before it and records the cut, the second skips it with one Warning
    /// that says it was the last copied chunk, clears the pending edge and stamps the heal check on the short write timeout (the finish
    /// budget is spent by then). With the lock gone the next pass takes the done shortcut.
    /// </summary>
    [Fact]
    public Task APendingAnalyze_LastChunkCutTwiceInARow_IsSkipped_AndTheHealCheckIsStamped()
        => RunLiveAsync("pending analyze last chunk skipped", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            Assert.True(chunks[^1].End >= marker.Floor);
            var skips = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[^1].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, skips, Reached, ct, finishBudget: BudgetBelowTheLockTimeout));
                var once = (await MarkerAsync(connection, ct))!;
                Assert.Equal(chunks[^1].Start, once.AnalyzeFrom);
                Assert.Equal(chunks[^1].Start, once.AnalyzeCut);
                Assert.Equal(0, skips.CountAtLevel(LogLevel.Warning));

                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, skips, Reached, ct, finishBudget: BudgetBelowTheLockTimeout));
            }

            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.AnalyzeFrom);
            Assert.Null(done.AnalyzeCut);
            Assert.Equal(Reached.Date, done.HealedDay);
            Assert.Equal(1, skips.CountAtLevel(LogLevel.Warning));
            Assert.Contains("It was the last copied chunk left to analyze", skips.Joined, StringComparison.Ordinal);
            Assert.Contains(chunks[^1].Name, skips.Joined, StringComparison.Ordinal);
            Assert.Equal(0L, await AnalyzeCountAsync(connection, chunks[^1].Name, ct));

            var next = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, next, Reached.AddHours(1), ct, finishBudget: TimeSpan.FromMinutes(10)));
            Assert.Contains("so this pass checks nothing", next.Joined, StringComparison.Ordinal);
        });

    /// <summary>
    /// The skip Warning is logged once its marker write lands. Another session holds the oldest pending chunk on three passes. On the
    /// second, the one that skips the chunk, a third session holds the marker row past the short write timeout, so the write is cut:
    /// the cut stays recorded as it was and nothing is warned. On the third the write lands, the chunk is skipped and the Warning is
    /// logged once.
    /// </summary>
    [Fact]
    public Task ASkipWhoseMarkerWriteTimesOut_IsWarnedOnce_WhenTheNextPassSkips()
        => RunLiveAsync("pending analyze skip write cut", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            var warned = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[0].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, null, Reached, ct, finishBudget: BudgetBelowTheLockTimeout));
                Assert.Equal(chunks[0].Start, (await MarkerAsync(connection, ct))!.AnalyzeCut);

                await using (var row = await HoldMarkerRowAsync(connectionString, ct))
                {
                    Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                        connection, warned, Reached, ct, finishBudget: BudgetBelowTheLockTimeout));
                }

                var cutWrite = (await MarkerAsync(connection, ct))!;
                Assert.Equal(marker.Low, cutWrite.AnalyzeFrom);
                Assert.Equal(chunks[0].Start, cutWrite.AnalyzeCut);
                Assert.Contains("could not write where its ANALYZE of the copied chunks stopped", warned.Joined, StringComparison.Ordinal);
                Assert.Equal(0, warned.CountAtLevel(LogLevel.Warning));

                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, warned, Reached, ct, finishBudget: BudgetBelowTheLockTimeout));
            }

            var skipped = (await MarkerAsync(connection, ct))!;
            Assert.Equal(chunks[0].End, skipped.AnalyzeFrom);
            Assert.Null(skipped.AnalyzeCut);
            Assert.Equal(1, warned.CountAtLevel(LogLevel.Warning));
        });

    private static async Task SetFailuresAsync(NpgsqlConnection connection, int count, CancellationToken ct)
    {
        await using (var failures = new NpgsqlCommand(TimescaleSupport.UpsertQueryStoreDailyCopyStateSql, connection))
        {
            failures.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyFailuresKey);
            failures.Parameters.AddWithValue(count.ToString(CultureInfo.InvariantCulture));
            await failures.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(count, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
    }

    /// <summary>A second session that holds the copy's marker row FOR UPDATE, so a write of the marker waits until the session is disposed
    /// (plain reads of the row do not wait).</summary>
    private static async Task<NpgsqlConnection> HoldMarkerRowAsync(string connectionString, CancellationToken ct)
    {
        var holder = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        await holder.OpenAsync(ct);
        await using var hold = new NpgsqlCommand(
            $"BEGIN; SELECT state_value FROM collect.collector_state WHERE server_id = 0 AND collector_name = '{TimescaleSupport.QueryStoreDailyCopyOwner}' AND state_key = '{TimescaleSupport.QueryStoreDailyCopyKey}' FOR UPDATE",
            holder);
        await hold.ExecuteNonQueryAsync(ct);
        return holder;
    }

    /// <summary>True once the session <paramref name="pid"/> waits for a lock on <paramref name="chunk"/>, read from a session of its own
    /// every 50 ms. False when <paramref name="run"/> ends first, or after 1200 reads (about a minute).</summary>
    private static async Task<bool> WaitUntilAnalyzeWaitsAsync(string connectionString, int pid, string chunk, Task run, CancellationToken ct)
    {
        await using var watch = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        await watch.OpenAsync(ct);
        for (var poll = 0; poll < 1200 && !run.IsCompleted; poll++)
        {
            await using (var read = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted AND relation = $2::regclass)", watch))
            {
                read.Parameters.AddWithValue(pid);
                read.Parameters.AddWithValue(chunk);
                if (await read.ExecuteScalarAsync(ct) is true)
                {
                    return true;
                }
            }

            await Task.Delay(50, ct);
        }

        return false;
    }

    private static async Task<long> ChunkCountAsync(NpgsqlConnection connection, (string Schema, string Name) mat, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand("SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = $1 AND hypertable_name = $2", connection);
        read.Parameters.AddWithValue(mat.Schema);
        read.Parameters.AddWithValue(mat.Name);
        return (long)(await read.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The relation locks this session holds on chunks of <paramref name="mat"/>.</summary>
    private static async Task<long> ChunkLocksHeldAsync(NpgsqlConnection connection, (string Schema, string Name) mat, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(@"
SELECT count(*)
FROM pg_locks AS l
JOIN timescaledb_information.chunks AS c ON l.relation = format('%I.%I', c.chunk_schema, c.chunk_name)::regclass
WHERE l.pid = pg_backend_pid() AND l.locktype = 'relation' AND c.hypertable_schema = $1 AND c.hypertable_name = $2", connection);
        read.Parameters.AddWithValue(mat.Schema);
        read.Parameters.AddWithValue(mat.Name);
        return (long)(await read.ExecuteScalarAsync(ct))!;
    }

    private static async Task<DateTime?> WholeMinAsync(NpgsqlConnection connection, (string Schema, string Name) mat, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(TimescaleSupport.MaterializationOldestBucketSql(mat), connection);
        return await read.ExecuteScalarAsync(ct) is DateTime at ? at : null;
    }

    /// <summary>When a manual ANALYZE last ran on the corrected daily's oldest chunk in the marker's [Low, F), or null when none has.</summary>
    private static async Task<DateTime?> OldestCopiedChunkAnalyzedAsync(NpgsqlConnection connection, QueryStoreDailyCopyMarker marker, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand($@"
SELECT s.last_analyze
FROM timescaledb_information.chunks AS c
JOIN timescaledb_information.continuous_aggregates AS ca
  ON ca.materialization_hypertable_schema = c.hypertable_schema AND ca.materialization_hypertable_name = c.hypertable_name
JOIN pg_stat_user_tables AS s ON s.schemaname = c.chunk_schema AND s.relname = c.chunk_name
WHERE ca.view_schema = 'collect' AND ca.view_name = '{CorrectedDaily}'
AND c.range_end > $1::timestamp AND c.range_start < $2::timestamp
ORDER BY c.range_start
LIMIT 1", connection);
        read.Parameters.AddWithValue(marker.Low);
        read.Parameters.AddWithValue(marker.Floor);
        var value = await read.ExecuteScalarAsync(ct);
        return value is DateTime at ? at : null;
    }

    /// <summary>The heal gate reads a rebuilt corrected daily (a new materialization at the same oldest bucket, the same day) as a reason
    /// to check again.</summary>
    [Fact]
    public void TheHealGate_ChecksAgainWhenOnlyTheMaterializationChanged()
    {
        const string before = "_timescaledb_internal._materialized_hypertable_7";
        var marker = new QueryStoreDailyCopyMarker(
            D0.AddDays(13), D0.AddDays(-60), D0.AddDays(-60), QueryStoreDailyCopyMarker.Done,
            HealedMaterialization: before, HealedFloor: D0.AddDays(-60), HealedDay: Reached.Date);
        Assert.True(TimescaleSupport.QueryStoreDailyCopyHealIsCurrent(marker, before));
        Assert.False(TimescaleSupport.QueryStoreDailyCopyHealIsCurrent(marker, "_timescaledb_internal._materialized_hypertable_9"));
    }

    /// <summary>A marker whose cut names no materialization reads no cut, and the rest of the marker reads as written.</summary>
    [Fact]
    public void AMarkerCut_WithoutItsMaterialization_ReadsAsNoCut()
    {
        const string mat = "_timescaledb_internal._materialized_hypertable_7";
        var marker = new QueryStoreDailyCopyMarker(
            D0.AddDays(13), D0.AddDays(-60), D0.AddDays(-60), QueryStoreDailyCopyMarker.Done,
            AnalyzeFrom: D0.AddDays(-60), AnalyzeCut: D0.AddDays(-50), AnalyzeCutMaterialization: mat);
        var written = marker.Serialize();
        Assert.Equal(marker, QueryStoreDailyCopyMarker.Parse(written));

        var noMat = QueryStoreDailyCopyMarker.Parse(written.Replace($";analyze_cut_mat={mat}", string.Empty, StringComparison.Ordinal))!;
        Assert.Null(noMat.AnalyzeCut);
        Assert.Null(noMat.AnalyzeCutMaterialization);
        Assert.Equal(marker with { AnalyzeCut = null, AnalyzeCutMaterialization = null }, noMat);

        var emptyMat = QueryStoreDailyCopyMarker.Parse(written.Replace($";analyze_cut_mat={mat}", ";analyze_cut_mat=", StringComparison.Ordinal))!;
        Assert.Null(emptyMat.AnalyzeCut);
        Assert.Null(emptyMat.AnalyzeCutMaterialization);
    }

    /// <summary>
    /// The heal above F stops below the days the raw table can still rebuild. On a frozen store with a day above F where the two chains
    /// differ (day 100: one interval seen twice), the interval hourly and the aggregates built on it are dropped and rebuilt empty by the
    /// ensure sweep while the raw table keeps its rows, and the copy runs before the source refills: it heals below F only. No pass of the
    /// service refills a rebuilt source below its refresh policy's window; once the source and then the corrected daily are refreshed from
    /// the raw table, as --backfill-rollups does, every day from F on carries corrected values, never the legacy daily's.
    /// </summary>
    [Fact]
    public Task OnAFrozenStore_AnEmptySource_LeavesTheDaysRawHoldsToBackfillRollups()
        => RunLiveAsync("heal bound", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            await InsertRowAsync(connection, D0.AddDays(100).AddHours(6).AddMinutes(45), 6000, ct, intervalN: 1100, firstExecution: D0.AddDays(100).AddHours(6).AddMinutes(30));
            await RefreshLegacyAsync(connection, D0.AddDays(100), D0.AddDays(101), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(100), D0.AddDays(101), ct);
            Assert.Equal(new[] { (100, 20m) }, await ReadDaysAsync(connection, "collect." + LegacyDaily + " AS f", D0.AddDays(100), D0.AddDays(101), ct));
            Assert.Equal(new[] { (100, 10m) }, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(100), D0.AddDays(101), ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            var corrected = await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(13), D0.AddDays(129), ct);
            Assert.Contains((100, 10m), corrected);

            /* TimescaleDB does not cascade a drop through a hierarchical aggregate, so the interval hourly's aggregates go first, leaves
               first: the day-grain daily reads the interval daily, and the interval daily, the corrected daily and the corrected hourly read
               the interval hourly. */
            foreach (var view in new[] { TimescaleSupport.QueryStoreStatsDayGrainDailyView, TimescaleSupport.QueryStoreStatsIntervalDailyView, CorrectedDaily, CorrectedHourly, IntervalHourly })
            {
                await using var drop = new NpgsqlCommand($"DROP MATERIALIZED VIEW collect.{view} CASCADE", connection);
                await drop.ExecuteNonQueryAsync(ct);
            }

            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Null(await FloorAsync(connection, IntervalHourly, ct));
            Assert.Null(await FloorAsync(connection, CorrectedDaily, ct));
            await using (var raw = new NpgsqlCommand("SELECT min(collection_time) FROM collect.query_store_stats", connection))
            {
                Assert.Equal(D0.AddDays(-60).AddHours(6).AddMinutes(30), await raw.ExecuteScalarAsync(ct));
            }

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Empty(await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(13), D0.AddDays(129), ct));

            /* The refreshes --backfill-rollups runs, by hand: the source from the raw table, then the corrected daily from F on. */
            await RefreshAsync(connection, IntervalHourly, D0.AddDays(-70), D0.AddDays(130), ct);
            await RefreshAsync(connection, CorrectedHourly, D0.AddDays(-70), D0.AddDays(130), ct);
            await RefreshAsync(connection, CorrectedDaily, D0.AddDays(13), D0.AddDays(129), ct);
            Assert.Equal(corrected, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(13), D0.AddDays(129), ct));
        });

    /// <summary>
    /// The freeze is latched. Frozen, then the corrected hourly's oldest bucket moves an hour inside the hourly tier's horizon (an outage
    /// that ages out at the edge): the store stays Frozen and the freeze attaches nothing. With the corrected hourly empty the milestone
    /// fails at any clock, and the ensure sweep (on the real clock) still does not attach the legacy hourly's policy.
    /// </summary>
    [Fact]
    public Task AFrozenStore_StaysFrozen_WhenTheMilestoneSlips()
        => RunLiveAsync("freeze latch", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            await RollAsync(connection, CorrectedHourly, D0.AddDays(40), ct);
            var oldest = (await FloorAsync(connection, CorrectedHourly, ct))!.Value;
            var slipped = oldest + TimescaleSupport.HourlyRetentionSpan - TimeSpan.FromHours(1);
            Assert.False(TimescaleSupport.LegacyQueryStoreHourlyFreezes(oldest, slipped));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, slipped, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, slipped, ct));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            await RollAsync(connection, CorrectedHourly, D0.AddDays(131), ct);
            Assert.Null(await FloorAsync(connection, CorrectedHourly, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, slipped, ct));
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
        });

    /// <summary>
    /// After the freeze the corrected daily's source and the raw table age out below day 60, and the corrected daily is dropped and
    /// rebuilt: it holds only days 60 on, and the rebuild's ensure sweep attaches nothing (the store is Frozen while the pair is short a
    /// view). The next pass heals below F and also above it, from the legacy daily, for the days below the source's and the raw table's
    /// floor (cutting the rebuilt daily's invalidation over them first, so a backfill after the heal keeps them), and the freeze step
    /// leaves the policy detached, so a deep window reads the corrected daily alone and returns the legacy daily's days, as dev's router (which
    /// reads the legacy daily alone for it) does.
    /// </summary>
    [Fact]
    public Task OnAFrozenStore_ARebuiltCorrectedDaily_HealsAboveTheFloorFromTheLegacyDaily()
        => RunLiveAsync("heal above the floor", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var legacyDays = await ReadDaysAsync(connection, "collect." + LegacyDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            await RollAsync(connection, IntervalHourly, D0.AddDays(60), ct);
            await using (var purge = new NpgsqlCommand("DELETE FROM collect.query_store_stats WHERE collection_time < $1", connection))
            {
                purge.Parameters.AddWithValue(D0.AddDays(60));
                await purge.ExecuteNonQueryAsync(ct);
            }

            await using (var drop = new NpgsqlCommand($"DROP MATERIALIZED VIEW collect.{CorrectedDaily} CASCADE", connection))
            {
                await drop.ExecuteNonQueryAsync(ct);
            }

            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            await RefreshAsync(connection, CorrectedDaily, D0.AddDays(60), D0.AddDays(130), ct);
            Assert.Equal(D0.AddDays(60), await FloorAsync(connection, CorrectedDaily, ct));

            /* One pass, as the housekeeping pass runs it: the copy, then the freeze. */
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(legacyDays, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct));
            Assert.Equal(CorrectedDaily, await DeepRouteAsync(connection, ct));

            /* A backfill over the healed days after the heal keeps them: the heal cut the rebuilt daily's creation-time invalidation
               over them first, so the slice runner's plain refresh above F finds nothing to redo. */
            await RollupBackfill.RunSliceAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(61), new RefreshDisclosure(_ => { }), ct);
            Assert.Equal(legacyDays, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct));
        });

    /// <summary>
    /// The cut and day D. The legacy daily lacks day 12, the corrected daily's first day, and the corrected daily's source has aged out
    /// past it with an invalidation left over day 12 (the source's rows below day 13 deleted). The cut refresh stops below day 12, so
    /// the corrected day 12 is kept, and the copy fills the legacy days below it.
    /// </summary>
    [Fact]
    public Task TheCut_StopsBelowDayD_WhenTheLegacyDailyLacksIt_AndItsSourceHasAgedOut()
        => RunLiveAsync("cut and day D", async (connection, ct) =>
        {
            for (var day = -40; day <= 129; day++)
            {
                await InsertRowAsync(connection, D0.AddDays(day).AddHours(6).AddMinutes(30), 2000 + day, ct);
            }

            await RefreshLegacyAsync(connection, D0.AddDays(-42), D0.AddDays(6), ct);
            await RefreshLegacyAsync(connection, D0.AddDays(100), D0.AddDays(130), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(12), D0.AddDays(130), ct);
            var dayD = await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(12), D0.AddDays(13), ct);
            Assert.Single(dayD);
            Assert.Empty(await ReadDaysAsync(connection, "collect." + LegacyDaily + " AS f", D0.AddDays(12), D0.AddDays(13), ct));

            await RollAsync(connection, IntervalHourly, D0.AddDays(13), ct);
            Assert.Equal(D0.AddDays(13).AddHours(6), await FloorAsync(connection, IntervalHourly, ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(D0.AddDays(13), (await MarkerAsync(connection, ct))!.Floor);
            Assert.Equal(dayD, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(12), D0.AddDays(13), ct));
            Assert.Equal(D0.AddDays(-40), await FloorAsync(connection, CorrectedDaily, ct));
            Assert.Equal(46 + 118, (await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct)).Count);
        });

    /// <summary>
    /// A copy the service role may not run (no DML on the corrected daily's materialization) is refused on every pass, logs an error from
    /// the third refused pass on, and the freeze waits: the verdict stays NotReached and the legacy hourly keeps its policy.
    /// </summary>
    [Fact]
    public async Task ARefusedCopy_RaisesAnErrorAfterThreePasses_AndTheFreezeWaits()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10227 refusal test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var role = "r11_qs_copy_" + Guid.NewGuid().ToString("N")[..12];
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10227 tests need TimescaleDB.");
            await SeedDeeperLegacyAsync(connection, ct);

            foreach (var sql in new[]
            {
                $"CREATE ROLE {role} NOLOGIN",
                $"GRANT USAGE ON SCHEMA collect, _timescaledb_internal TO {role}",
                $"GRANT SELECT ON ALL TABLES IN SCHEMA collect, _timescaledb_internal TO {role}",
                $"GRANT INSERT, UPDATE, DELETE ON collect.collector_state TO {role}",
                $"SET ROLE {role}",
            })
            {
                await using var setup = new NpgsqlCommand(sql, connection);
                await setup.ExecuteNonQueryAsync(ct);
            }

            var log = new CapturingTestLogger();
            for (var pass = 1; pass <= 3; pass++)
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Refused, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, log, Reached, ct));
            }

            Assert.Equal(3, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.Contains("failed 3 passes in a row", log.Joined, StringComparison.Ordinal);

            await using (var reset = new NpgsqlCommand("RESET ROLE", connection))
            {
                await reset.ExecuteNonQueryAsync(ct);
            }

            Assert.Null(await MarkerAsync(connection, ct));
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(D0.AddDays(12), await FloorAsync(connection, CorrectedDaily, ct));

            bodySucceeded = true;
        }
        finally
        {
            foreach (var sql in new[] { "RESET ROLE", $"DROP OWNED BY {role}", $"DROP ROLE IF EXISTS {role}" })
            {
                try
                {
                    await using var drop = new NpgsqlCommand(sql, connection);
                    await drop.ExecuteNonQueryAsync(CancellationToken.None);
                }
                catch (PostgresException)
                {
                    /* A role the setup never created has nothing to drop. */
                }
            }

            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A read of the store that fails changes nothing. A connection that was opened and closed cannot answer whatever the clock says,
    /// so the failure is forced without a timing. On a store at the milestone whose policy is still attached the failed read detaches
    /// nothing, and on the same store once the policy is detached the failed read attaches nothing. The sweep that follows, which
    /// reads the store for real, leaves it detached, and the other policies are where they were throughout.
    /// </summary>
    [Fact]
    public async Task AFailedRead_ChangesNothing_WhetherThePolicyIsAttachedOrDetached()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10227 failed-read test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10227 tests need TimescaleDB.");

            await InsertRowAsync(connection, D0.AddDays(12).AddHours(6).AddMinutes(30), 1, ct);
            await InsertRowAsync(connection, D0.AddDays(129).AddHours(6).AddMinutes(30), 2, ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(10), D0.AddDays(130), ct);
            await RefreshLegacyAsync(connection, D0.AddDays(10), D0.AddDays(130), ct);

            await using var broken = new NpgsqlConnection(scratch.ConnectionString);
            await broken.OpenAsync(ct);
            await broken.CloseAsync();

            /* The store is at the milestone and the policy is attached: the failed read is Unknown and detaches nothing. */
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(broken, Reached, ct));
            var failedLog = new CapturingTestLogger();
            Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(broken, failedLog, Reached, ct));
            Assert.Contains("Could not read whether", failedLog.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("frozen (#10227)", failedLog.Joined, StringComparison.Ordinal);
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));

            /* A read that works detaches it once the corrected daily copy is whole. */
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            /* A failed read on the frozen store attaches nothing and detaches nothing else. */
            Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(broken, null, Reached, ct));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyDaily, ct));
            Assert.Equal(1L, await JobCountAsync(connection, CorrectedHourly, ct));
            Assert.Equal(1L, await JobCountAsync(connection, CorrectedDaily, ct));
            Assert.Equal(1L, await JobCountAsync(connection, IntervalHourly, ct));

            /* The sweep that can read the store leaves it detached. */
            var sweepLog = new CapturingTestLogger();
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, sweepLog, ct);
            Assert.DoesNotContain("setup failed", sweepLog.Joined, StringComparison.Ordinal);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            /* The lists the audit takes for an answer it could not get are the frozen store's, so a failed read raises no alarm. */
            Assert.Equal(
                CollectionHistoryAudit.RollupsFor(LegacyQueryStoreFreeze.Frozen).Select(r => r.Relation),
                CollectionHistoryAudit.RollupsFor(LegacyQueryStoreFreeze.Unknown).Select(r => r.Relation));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10429: the copy's batch writes into compressed chunks of the corrected daily's materialization, and TimescaleDB stops a DML
    /// transaction at <c>timescaledb.max_tuples_decompressed_per_dml_transaction</c> decompressed tuples (53400, 100000 by default). The
    /// materialization's days below F are compressed here and the session's limit is 1, so the batch that rewrites them decompresses
    /// past it. The copy lifts the limit for its own batch transaction: it finishes, writes the legacy daily's days, freezes nothing
    /// early and leaves the connection open. Before the fix the batch was refused with 53400, Npgsql closed the connection, and the
    /// pass retried the same refusal on every pass.
    /// </summary>
    [Fact]
    public Task TheCopy_OnCompressedChunksPastTheDecompressionLimit_Completes()
        => RunLiveAsync("compressed chunks past the decompression limit", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var legacyDays = await ReadDaysAsync(connection, "collect." + LegacyDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct);

            /* One batch (days -17 to 12) lands in the materialization, then its chunks are compressed. */
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1));
            var materialization = await MaterializationAsync(connection, CorrectedDaily, ct);
            await ExecAsync(connection, TimescaleSupport.EnableAggregateCompressionSql(CorrectedDaily), ct);
            var compressed = await ScalarLongAsync(
                connection, $"SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('{materialization}'::regclass) AS c", ct);
            Assert.True(compressed > 0, "the materialization has no chunk to compress");

            /* The marker's low edge goes back to F, so the next batch deletes and rewrites those compressed days. */
            var marker = (await MarkerAsync(connection, ct))!;
            await WriteMarkerAsync(connection, marker with { Low = marker.Floor }, ct);
            await ExecAsync(connection, "SET timescaledb.max_tuples_decompressed_per_dml_transaction = 1", ct);

            var logger = new CapturingTestLogger();
            var outcome = await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, logger, Reached, ct);
            Assert.True(outcome == QueryStoreDailyCopyOutcome.Done, $"the copy ended {outcome}, the connection is {connection.State}: {logger.Joined}");
            Assert.Equal(System.Data.ConnectionState.Open, connection.State);
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.Equal(legacyDays, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct));

            /* The lift is the transaction's own: the session's limit is still the one set above. */
            Assert.Equal("1", await ScalarStringAsync(connection, "SELECT current_setting('timescaledb.max_tuples_decompressed_per_dml_transaction')", ct));
        });

    /// <summary>
    /// #10429: an ERROR in SQLSTATE class 53 (the copy's 53400) makes Npgsql close the connection, and the retention pass runs the copy,
    /// the freeze read, the seam repair and the coverage sweep on one connection. A copy refused that way (a trigger on the
    /// materialization raises 53400 in the batch's INSERT) records its refusal on a reopened connection, so the failure count rises, and
    /// the steps after it in the same pass read, repair and sweep with no "Connection is not open". A step that closes the connection
    /// and does not reopen it (a bare class 53 ERROR here) is followed by the pass's own reopen.
    /// </summary>
    [Fact]
    public Task ACopyRefusedOnAClass53Error_LeavesTheStepsAfterItRunningOnTheSamePassConnection()
        => RunLiveAsync("copy refusal inside a pass", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var materialization = await MaterializationAsync(connection, CorrectedDaily, ct);

            /* The cause: Npgsql closes the connection on this ERROR, which aborts only a statement for the server. */
            var bare = await Assert.ThrowsAsync<PostgresException>(
                () => ExecAsync(connection, "DO $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE = '53400'; END $$", ct));
            Assert.Equal("53400", bare.SqlState);
            Assert.Equal(System.Data.ConnectionState.Closed, connection.State);
            var logger = new CapturingTestLogger();
            await DarlingWorker.ReopenPassConnectionAsync(connection, "an injected step", logger, ct);
            Assert.Equal(System.Data.ConnectionState.Open, connection.State);
            Assert.Equal(1, await ScalarLongAsync(connection, "SELECT 1", ct));

            /* The copy's own refusal: the batch's INSERT raises a class 53 ERROR. */
            await ExecAsync(connection, "CREATE FUNCTION collect.fail_copy_10429() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE = '53400'; END $$", ct);
            await ExecAsync(connection, $"CREATE TRIGGER fail_copy_10429 BEFORE INSERT ON {materialization} FOR EACH ROW EXECUTE FUNCTION collect.fail_copy_10429()", ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Refused, await TimescaleSupport.RunQueryStoreDailyCopyInPassAsync(
                connection, logger, Reached, TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(1), ct));
            await DarlingWorker.ReopenPassConnectionAsync(connection, "the Query Store corrected daily copy", logger, ct);
            Assert.Equal(System.Data.ConnectionState.Open, connection.State);
            Assert.Equal(1, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            await ExecAsync(connection, $"DROP TRIGGER fail_copy_10429 ON {materialization}", ct);

            /* The steps after the copy, on the same connection: the freeze read, the seam repair and the coverage sweep. */
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, logger, Reached, ct));
            var seams = await TimescaleSupport.RepairMaterializationSeamsAsync(connection, logger, Reached, ct);
            Assert.Equal(0, seams.Failures);
            await TimescaleSupport.EnsureRetentionPoliciesAsync(
                connection, logger, TimescaleSupport.RetentionSweepPass.Periodic, otherRepairRunning: () => false, ct);
            Assert.DoesNotContain(logger.Lines, line => line.Contains("Connection is not open", StringComparison.Ordinal));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
        });

    /// <summary>
    /// #10429: a pass step that left the store connection closed (a bare class 53 ERROR, which Npgsql answers by closing the
    /// connection) is followed by <see cref="DarlingWorker.ReopenPassConnectionAsync"/>. The connection comes out Open and answers a
    /// query, and exactly one warning is logged, which names the step that broke it.
    /// </summary>
    [Fact]
    public async Task ReopenPassConnection_OnAConnectionAClass53ErrorClosed_ReopensItAndLogsOneWarningNamingTheStep()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10429 reopen test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            var bare = await Assert.ThrowsAsync<PostgresException>(
                () => ExecAsync(connection, "DO $$ BEGIN RAISE EXCEPTION 'test' USING ERRCODE = '53400'; END $$", ct));
            Assert.Equal("53400", bare.SqlState);
            Assert.Equal(System.Data.ConnectionState.Closed, connection.State);

            var logger = new CapturingTestLogger();
            await DarlingWorker.ReopenPassConnectionAsync(connection, "the raw purge trigger", logger, ct);

            Assert.Equal(System.Data.ConnectionState.Open, connection.State);
            Assert.Equal(1, await ScalarLongAsync(connection, "SELECT 1", ct));
            Assert.True(logger.CountAtLevel(LogLevel.Warning) == 1 && logger.Lines.Count == 1, logger.Joined);
            Assert.Contains("the raw purge trigger", logger.Joined, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10429: a step that left the store connection Open is followed by nothing. The helper logs nothing and the connection is
    /// the same open session it was (the backend process id is unchanged), so a pass that broke nothing pays no reopen.
    /// </summary>
    [Fact]
    public async Task ReopenPassConnection_OnAnOpenConnection_LogsNothingAndKeepsTheSameSession()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10429 reopen test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            var pidBefore = await ScalarLongAsync(connection, "SELECT pg_backend_pid()", ct);

            var logger = new CapturingTestLogger();
            await DarlingWorker.ReopenPassConnectionAsync(connection, "the raw purge trigger", logger, ct);

            Assert.Equal(System.Data.ConnectionState.Open, connection.State);
            Assert.Equal(pidBefore, await ScalarLongAsync(connection, "SELECT pg_backend_pid()", ct));
            Assert.Empty(logger.Lines);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> ScalarLongAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<string?> ScalarStringAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct) as string;
    }

    private static async Task WriteMarkerAsync(NpgsqlConnection connection, QueryStoreDailyCopyMarker marker, CancellationToken ct)
    {
        await using var write = new NpgsqlCommand(
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (0, $1, $2, $3, now() AT TIME ZONE 'UTC') "
            + "ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value",
            connection);
        write.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyOwner);
        write.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyKey);
        write.Parameters.AddWithValue(marker.Serialize());
        await write.ExecuteNonQueryAsync(ct);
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

    /// <summary>
    /// #10560: the store the slice tests start from. Day 8 to day 129 hold one interval of the base server, days 9 to 12 also one interval
    /// of five more servers, and day 12 a second interval at 02:30 that the corrected pair never takes, so the corrected daily's first day
    /// is partial and F is day 13. Below F the legacy daily holds day 8 (1 row) and days 9 to 12 (6 rows each).
    /// </summary>
    private static async Task SeedServersBelowFloorAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        for (var day = 8; day <= 129; day++)
        {
            await InsertRowAsync(connection, D0.AddDays(day).AddHours(6).AddMinutes(30), 1000 + day, ct);
        }

        for (var day = 9; day <= 12; day++)
        {
            for (var server = 1; server <= 5; server++)
            {
                await InsertServerRowAsync(connection, D0.AddDays(day).AddHours(6).AddMinutes(30), 20_000 + (day * 10) + server, ServerId - server, ct);
            }
        }

        await InsertRowAsync(connection, D0.AddDays(12).AddHours(2).AddMinutes(30), 5000, ct);
        await RefreshLegacyAsync(connection, D0.AddDays(6), D0.AddDays(130), ct);
        await RefreshAsync(connection, IntervalHourly, D0.AddDays(12).AddHours(5), D0.AddDays(130), ct);
        await RefreshAsync(connection, CorrectedHourly, D0.AddDays(12).AddHours(5), D0.AddDays(130), ct);
        await RefreshAsync(connection, CorrectedDaily, D0.AddDays(10), D0.AddDays(130), ct);
        Assert.Equal(D0.AddDays(8), await FloorAsync(connection, LegacyDaily, ct));
        Assert.Equal(D0.AddDays(12), await FloorAsync(connection, CorrectedDaily, ct));
    }

    /// <summary>md5 of the rows of the daily <paramref name="view"/> in [<paramref name="from"/>, <paramref name="to"/>), in a fixed order,
    /// over the columns both dailies name alike, and the row count.</summary>
    private static async Task<(long Rows, string Hash)> DailyHashAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            $"SELECT count(*), coalesce(md5(string_agg(concat_ws('|', f.server_id, f.server_name, f.database_name, f.module_name, f.query_hash, f.bucket, f.execution_count_sum, f.duration_us_weighted_sum, f.cpu_us_weighted_sum, f.max_duration_us_max, f.max_cpu_time_us_max, f.sample_count), ';' ORDER BY f.bucket, f.server_id, f.database_name, f.module_name, f.query_hash)), '') FROM collect.{view} AS f WHERE f.bucket >= $1 AND f.bucket < $2",
            connection);
        read.Parameters.AddWithValue(from);
        read.Parameters.AddWithValue(to);
        await using var reader = await read.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt64(0), reader.GetString(1));
    }

    /// <summary>
    /// #10560: a budget too short for one day of rows (it runs out inside any batch that inserts more than 2 rows, before the commit)
    /// halves the batch to 1 day and then doubles the slice count, so the copy still moves forward a server range at a time and becomes
    /// whole. Each pass that runs out is a failed pass that leaves the corrected daily below F as it was (the batch rolled back whole).
    /// The error is logged from the third such pass and never again once a pass commits a slice, and the failure count is 0 at the end.
    /// The sliced copy below F holds exactly the legacy daily's rows, which is what a whole-day copy writes.
    /// </summary>
    [Fact]
    public Task ADayLargerThanTheBudget_IsCopiedInServerSlices_AndTheCopyBecomesWhole()
        => RunLiveAsync("copy slices", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            var floor = D0.AddDays(13);
            var legacyBelow = await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), floor, ct);
            Assert.Equal(25L, legacyBelow.Rows);

            var errorsSeen = false;
            var committedOnce = false;
            var passes = 0;
            QueryStoreDailyCopyOutcome outcome;
            do
            {
                passes++;
                Assert.True(passes <= 20, "the copy did not become whole in 20 passes");
                var before = await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), floor, ct);
                var failuresBefore = await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct);
                var log = new CapturingTestLogger();
                using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
                {
                    outcome = await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                        connection, log, Reached, copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: rows =>
                        {
                            if (rows > 2)
                            {
                                copyBudget.Cancel();
                            }
                        });
                }

                var failures = await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct);
                if (failures > failuresBefore)
                {
                    Assert.False(committedOnce, "a pass ran out of the budget after the slices fit");
                    Assert.Equal(before, await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), floor, ct));
                    errorsSeen |= log.Joined.Contains("failed 3 passes in a row: budget", StringComparison.Ordinal);
                }
                else
                {
                    committedOnce = true;
                    Assert.Equal(0, failures);
                    Assert.DoesNotContain("passes in a row", log.Joined, StringComparison.Ordinal);
                }
            }
            while (outcome != QueryStoreDailyCopyOutcome.Done);

            Assert.True(errorsSeen, "the error was not logged while the batch outran the budget");
            Assert.True(committedOnce);
            var marker = await MarkerAsync(connection, ct);
            Assert.True(marker!.IsDone);
            Assert.Equal(1, marker.BatchDays);
            Assert.True(marker.Slices > 1, "the day was never sliced");
            Assert.Null(marker.SliceDay);
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.Equal(legacyBelow, await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), floor, ct));
        });

    /// <summary>
    /// #10560: the same span copied in whole days and in server slices gives the same rows: below F both hold exactly the legacy
    /// daily's rows, the partial first day included. The marker is set to the batch shape before the first batch.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(64)]
    public Task SlicedAndWholeDayCopies_WriteTheSameRows(int slices)
        => RunLiveAsync("copy slices equal whole days", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            var floor = D0.AddDays(13);
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 0));
            await using (var shape = new NpgsqlCommand(
                "UPDATE collect.collector_state SET state_value = replace(state_value, 'batch=30', 'batch=1') || $2 WHERE server_id = 0 AND collector_name = $1 AND state_key = $3",
                connection))
            {
                shape.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyOwner);
                shape.Parameters.AddWithValue(slices > 1 ? $";slices={slices}" : string.Empty);
                shape.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyKey);
                Assert.Equal(1, await shape.ExecuteNonQueryAsync(ct));
            }

            Assert.Equal(slices, (await MarkerAsync(connection, ct))!.Slices);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(slices, (await MarkerAsync(connection, ct))!.Slices);
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), floor, ct), await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), floor, ct));
        });

    /// <summary>
    /// #10560: on a frozen store whose whole copy is intact, the corrected daily's source and the raw table lose their rows below
    /// day 15 05:00 (as their retention drops them, which logs an invalidation over that range), so the heal reaches up to day 16 and day
    /// 15 is held only in part by the source. The heal check refreshes nothing: no day above F is missing, so no refresh recomputes the
    /// days the source no longer holds (13, 14) or holds in part (15), and the corrected daily below day 16 is unchanged. When day 15 is
    /// then short (a row deleted from the materialization, as a refresh from the partial source left it), the next heal check writes the
    /// legacy daily's day 15 back.
    /// </summary>
    [Fact]
    public Task OnAFrozenStore_TheHealRefreshesNoDayTheSourceDropped_AndWritesAShortDayBack()
        => RunLiveAsync("heal past the source floor", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            await InsertServerRowAsync(connection, D0.AddDays(15).AddHours(2).AddMinutes(30), 30_015, ServerId - 1, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            Assert.Equal(2L, (await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(15), D0.AddDays(16), ct)).Rows);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            var cutoff = D0.AddDays(15).AddHours(5);
            await using (var dropRaw = new NpgsqlCommand("DELETE FROM collect.query_store_stats WHERE collection_time < $1", connection))
            {
                dropRaw.Parameters.AddWithValue(cutoff);
                await dropRaw.ExecuteNonQueryAsync(ct);
            }

            await using (var dropSource = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, IntervalHourly, ct)} WHERE bucket < $1", connection))
            {
                dropSource.Parameters.AddWithValue(cutoff);
                Assert.True(await dropSource.ExecuteNonQueryAsync(ct) > 0);
            }

            var intact = await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(16), ct);
            var log = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, log, Reached.AddDays(1), ct));
            Assert.Equal(intact, await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(16), ct));
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));

            /* Day 15 short by one row: the next day's heal check writes the legacy daily's day 15 back. */
            await using (var shorten = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, CorrectedDaily, ct)} WHERE bucket = $1 AND server_id = $2", connection))
            {
                shorten.Parameters.AddWithValue(D0.AddDays(15));
                shorten.Parameters.AddWithValue(ServerId - 1);
                Assert.Equal(1, await shorten.ExecuteNonQueryAsync(ct));
            }

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(15), D0.AddDays(16), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(15), D0.AddDays(16), ct));
            Assert.Equal(intact.Rows, (await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(16), ct)).Rows);
        });

    /// <summary>
    /// #10560: a heal cut that recomputes the day the source holds in part is followed by that day's rewrite, even when the cut kept
    /// every key of the day. Day 15 holds one row whose executions come from two intervals, one at 02:30 that the source then drops.
    /// Day 14 is gone from the corrected daily, so the heal cuts, and the cut recomputes day 15 from its 06:30 interval alone: the same
    /// row count with half the executions. The heal writes day 15 back from the legacy daily, so below day 16 the corrected daily holds
    /// exactly the legacy daily's rows.
    /// </summary>
    [Fact]
    public Task OnAFrozenStore_TheHealCut_IsFollowedByTheBoundaryDaysRewrite_WhenItsRowCountStillMatches()
        => RunLiveAsync("heal cut keeps the row count", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            await InsertRowAsync(connection, D0.AddDays(15).AddHours(2).AddMinutes(30), 30_015, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            Assert.Equal(1L, (await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(15), D0.AddDays(16), ct)).Rows);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            var cutoff = D0.AddDays(15).AddHours(5);
            await using (var dropRaw = new NpgsqlCommand("DELETE FROM collect.query_store_stats WHERE collection_time < $1", connection))
            {
                dropRaw.Parameters.AddWithValue(cutoff);
                await dropRaw.ExecuteNonQueryAsync(ct);
            }

            await using (var dropSource = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, IntervalHourly, ct)} WHERE bucket < $1", connection))
            {
                dropSource.Parameters.AddWithValue(cutoff);
                Assert.True(await dropSource.ExecuteNonQueryAsync(ct) > 0);
            }

            await DropCorrectedDayAsync(connection, D0.AddDays(14), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(1L, (await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(15), D0.AddDays(16), ct)).Rows);
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(16), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(16), ct));
        });

    /// <summary>
    /// #10560: a heal cut leaves a boundary day it did not change with its corrected totals. Day 15's 06:30 interval is seen twice, so
    /// the legacy daily counts its executions twice and the corrected daily once. On the frozen store the source and the raw table
    /// lose their rows below day 15, so the source's floor is day 15 06:00, the heal reaches up to day 16, and no invalidation covers
    /// day 15. Day 14 is gone from the corrected daily, so the heal cuts. The cut recomputes only the invalidated days below
    /// day 15, so day 15 keeps its corrected rows and owes no rewrite, and every day below it equals the legacy day.
    /// </summary>
    [Fact]
    public Task AHealCut_KeepsTheCorrectedTotalsOfABoundaryDayItDidNotChange()
        => RunLiveAsync("heal cut leaves the boundary day", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day15 = D0.AddDays(15);
            await InsertRowAsync(connection, day15.AddHours(6).AddMinutes(45), 30_015, ct, intervalN: 1015, firstExecution: day15.AddHours(6).AddMinutes(30));
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            var corrected15 = await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct);
            Assert.Equal(1L, corrected15.Rows);
            Assert.NotEqual(await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct), corrected15);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            var cutoff = day15;
            await using (var dropRaw = new NpgsqlCommand("DELETE FROM collect.query_store_stats WHERE collection_time < $1", connection))
            {
                dropRaw.Parameters.AddWithValue(cutoff);
                await dropRaw.ExecuteNonQueryAsync(ct);
            }

            await using (var dropSource = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, IntervalHourly, ct)} WHERE bucket < $1", connection))
            {
                dropSource.Parameters.AddWithValue(cutoff);
                Assert.True(await dropSource.ExecuteNonQueryAsync(ct) > 0);
            }

            await DropCorrectedDayAsync(connection, D0.AddDays(14), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(corrected15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), day15, ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), day15, ct));
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: a boundary day a heal cut changed is rewritten on the next pass when the budget stops its rewrite before the commit.
    /// The store of <see cref="OnAFrozenStore_TheHealCut_IsFollowedByTheBoundaryDaysRewrite_WhenItsRowCountStillMatches"/>: the cut
    /// recomputes day 15 from its 06:30 interval alone, the same row count with half the executions. The budget runs out inside the
    /// rewrite, so day 15 stays as the cut left it and the marker owes its rewrite. The next pass's cut changes nothing more (no
    /// invalidation is left) and day 15's row count still matches, and it rewrites day 15 from the marker, so below day 16 the
    /// corrected daily holds exactly the legacy daily's rows.
    /// </summary>
    [Fact]
    public Task ABoundaryRewriteACutOwes_IsDoneByTheNextPass_WhenTheBudgetStopsItsCommit()
        => RunLiveAsync("owed boundary rewrite", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day15 = D0.AddDays(15);
            await InsertRowAsync(connection, day15.AddHours(2).AddMinutes(30), 30_015, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            var cutoff = day15.AddHours(5);
            await using (var dropRaw = new NpgsqlCommand("DELETE FROM collect.query_store_stats WHERE collection_time < $1", connection))
            {
                dropRaw.Parameters.AddWithValue(cutoff);
                await dropRaw.ExecuteNonQueryAsync(ct);
            }

            await using (var dropSource = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, IntervalHourly, ct)} WHERE bucket < $1", connection))
            {
                dropSource.Parameters.AddWithValue(cutoff);
                Assert.True(await dropSource.ExecuteNonQueryAsync(ct) > 0);
            }

            await DropCorrectedDayAsync(connection, D0.AddDays(14), ct);
            var calls = 0;
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: _ =>
                    {
                        if (++calls == 1)
                        {
                            copyBudget.Cancel();
                        }
                    }));
            }

            Assert.Equal(1, calls);
            var owing = (await MarkerAsync(connection, ct))!;
            Assert.Equal(day15, owing.BoundaryRewrite);
            Assert.NotNull(owing.BoundaryDigest);
            var cut15 = await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct);
            Assert.Equal(1L, cut15.Rows);
            Assert.NotEqual(await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct), cut15);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(16), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(16), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: the store of <see cref="AHealCut_KeepsTheCorrectedTotalsOfABoundaryDayItDidNotChange"/> (day 15 is the boundary day, its
    /// 06:30 interval is seen twice and no invalidation covers it, day 14 is gone from the corrected daily), and a pass whose heal cut is
    /// cancelled before it changes day 15: a second session holds a lock on the corrected daily's materialization that the cut's refresh
    /// waits on, and the budget is cancelled once the copy's session waits for that lock. The marker owes day 15 with the digest the cut
    /// read before it ran, and day 15 still holds its corrected totals. Returns those totals and the marker.
    /// </summary>
    private static async Task<((long Rows, string Hash) Corrected15, QueryStoreDailyCopyMarker Owing)> OweIntactDay15Async(
        NpgsqlConnection connection, string connectionString, CancellationToken ct)
    {
        await SeedDeeperLegacyAsync(connection, ct);
        var day15 = D0.AddDays(15);
        await InsertRowAsync(connection, day15.AddHours(6).AddMinutes(45), 30_015, ct, intervalN: 1015, firstExecution: day15.AddHours(6).AddMinutes(30));
        await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
        await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
        var corrected15 = await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct);
        Assert.NotEqual(await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct), corrected15);
        Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
        Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
        await DropSourceBelowAsync(connection, day15, ct);
        await DropCorrectedDayAsync(connection, D0.AddDays(14), ct);

        await using (var holder = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString))
        {
            await holder.OpenAsync(ct);
            await using var hold = await holder.BeginTransactionAsync(ct);
            await using (var lockMat = new NpgsqlCommand($"LOCK TABLE {await MaterializationAsync(connection, CorrectedDaily, ct)} IN SHARE MODE", holder, hold))
            {
                await lockMat.ExecuteNonQueryAsync(ct);
            }

            var pid = connection.ProcessID;
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                var run = TimescaleSupport.RunQueryStoreDailyCopyStepAsync(connection, null, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct);
                Assert.True(await WaitUntilWaitsForALockAsync(connectionString, pid, run, ct), "the heal's cut never waited for the held lock");
                copyBudget.Cancel();
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await run);
            }

            await hold.RollbackAsync(ct);
        }

        var owing = (await MarkerAsync(connection, ct))!;
        Assert.Equal(day15, owing.BoundaryRewrite);
        Assert.NotNull(owing.BoundaryDigest);
        Assert.NotNull(owing.BoundaryMaterialization);
        Assert.Equal(corrected15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
        Assert.Equal(0L, (await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(14), day15, ct)).Rows);
        return (corrected15, owing);
    }

    /// <summary>
    /// #10560: an intact boundary day a cancelled heal cut left owed keeps its corrected totals when the next pass cuts. Day 15 is owed
    /// with its pre-cut digest (<see cref="OweIntactDay15Async"/>) and day 14 is still missing, so the next pass cuts again. Its cut
    /// compares day 15 with the stored digest, finds it unchanged and clears the owed day, so day 15 keeps its deduplicated totals (not
    /// the legacy daily's, which count the twice-seen interval twice) and the heal writes day 14.
    /// </summary>
    [Fact]
    public Task AnIntactBoundaryDayACancelledCutOwes_KeepsItsCorrectedTotals_WhenTheNextPassCuts()
        => RunLiveAsync("cancelled cut, next pass cuts", async (connection, connectionString, ct) =>
        {
            var (corrected15, _) = await OweIntactDay15Async(connection, connectionString, ct);
            var day15 = D0.AddDays(15);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(corrected15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), day15, ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), day15, ct));
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: an intact boundary day a cancelled heal cut left owed is cleared with no rewrite by a pass that does not cut. Day 15 is
    /// owed with its pre-cut digest (<see cref="OweIntactDay15Async"/>). A pass on the same marker with nothing owed heals day 14, so no
    /// day is missing, and the owing marker is then written back. The next pass has no cut, finds day 15 with the stored digest and
    /// clears it, so day 15 keeps its deduplicated totals.
    /// </summary>
    [Fact]
    public Task AnIntactBoundaryDayACancelledCutOwes_IsClearedWithNoRewrite_WhenTheNextPassDoesNotCut()
        => RunLiveAsync("cancelled cut, next pass no cut", async (connection, connectionString, ct) =>
        {
            var (corrected15, owing) = await OweIntactDay15Async(connection, connectionString, ct);
            var day15 = D0.AddDays(15);
            await WriteMarkerAsync(connection, owing with { BoundaryRewrite = null, BoundaryDigest = null, BoundaryMaterialization = null }, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), day15, ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), day15, ct));

            await WriteMarkerAsync(connection, owing, ct);
            var outcome = await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct);
            Assert.Equal(corrected15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, outcome);
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: an owed boundary day with no stored digest, as a marker an earlier build wrote, is still rewritten. The store and the
    /// passes of <see cref="AnIntactBoundaryDayACancelledCutOwes_IsClearedWithNoRewrite_WhenTheNextPassDoesNotCut"/>, with the owing
    /// marker written back without its digest: the next pass rewrites day 15 from the legacy daily.
    /// </summary>
    [Fact]
    public Task AnOwedBoundaryDayWithNoStoredDigest_IsRewrittenFromTheLegacyDaily()
        => RunLiveAsync("owed day without a digest", async (connection, connectionString, ct) =>
        {
            var (_, owing) = await OweIntactDay15Async(connection, connectionString, ct);
            var day15 = D0.AddDays(15);
            await WriteMarkerAsync(connection, owing with { BoundaryRewrite = null, BoundaryDigest = null, BoundaryMaterialization = null }, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));

            await WriteMarkerAsync(connection, owing with { BoundaryDigest = null, BoundaryMaterialization = null }, ct);
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewrite);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: a heal cut leaves a boundary day the legacy daily lacks as it was. Day 15 holds one row from two intervals (02:30 and
    /// 06:30), and the legacy daily's day 15 is gone (a legacy gap). On the frozen store the source and the raw table lose their rows
    /// below day 15 05:00, so the heal reaches up to day 16 and the source's drop logs an invalidation over day 15. Day 14 is gone from
    /// the corrected daily, so the heal cuts. A cut over day 15 would recompute it from its 06:30 interval alone, and the legacy daily
    /// has no day 15 to write back. The cut skips day 15, so it keeps its corrected totals and owes no rewrite, and the heal writes
    /// day 14.
    /// </summary>
    [Fact]
    public Task AHealCut_KeepsABoundaryDayTheLegacyDailyLacks()
        => RunLiveAsync("heal cut keeps a corrected-only boundary day", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day15 = D0.AddDays(15);
            await InsertRowAsync(connection, day15.AddHours(2).AddMinutes(30), 30_015, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await DropLegacyDayAsync(connection, day15, ct);
            var corrected15 = await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct);
            Assert.Equal(1L, corrected15.Rows);
            await DropSourceBelowAsync(connection, day15.AddHours(5), ct);
            await DropCorrectedDayAsync(connection, D0.AddDays(14), ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(corrected15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), day15, ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), day15, ct));
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: a heal cut leaves a day below the source floor that the legacy daily lacks as it was, and still cuts the days around it.
    /// The legacy daily's day 13 is gone (a legacy gap). On the frozen store the source and the raw table lose their rows below day 15,
    /// so the source's drop logs an invalidation over days 12 to 14 and the heal reaches up to day 16. Day 14 is gone from the corrected
    /// daily, so the heal cuts. Day 12 (F is day 13, so the copy wrote day 12 from the legacy daily) has its corrected row changed, so
    /// it equals the legacy day again only when a cut recomputes it. The cut skips day 13, which keeps its corrected row. It recomputes
    /// day 12 from nothing, so the heal writes days 12 and 14 from the legacy daily.
    /// </summary>
    [Fact]
    public Task AHealCut_KeepsADayBelowTheSourceFloorTheLegacyDailyLacks_AndCutsTheDaysAroundIt()
        => RunLiveAsync("heal cut keeps a corrected-only day", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            var day12 = D0.AddDays(12);
            var day13 = D0.AddDays(13);
            await using (var change = new NpgsqlCommand(
                $"UPDATE {await MaterializationAsync(connection, CorrectedDaily, ct)} SET execution_count_sum = execution_count_sum + 1 WHERE bucket = $1", connection))
            {
                change.Parameters.AddWithValue(day12);
                Assert.Equal(1, await change.ExecuteNonQueryAsync(ct));
            }

            Assert.NotEqual(await DailyHashAsync(connection, LegacyDaily, day12, day13, ct), await DailyHashAsync(connection, CorrectedDaily, day12, day13, ct));
            await DropLegacyDayAsync(connection, day13, ct);
            var corrected13 = await DailyHashAsync(connection, CorrectedDaily, day13, day13.AddDays(1), ct);
            Assert.Equal(1L, corrected13.Rows);
            await DropSourceBelowAsync(connection, D0.AddDays(15), ct);
            await DropCorrectedDayAsync(connection, D0.AddDays(14), ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(corrected13, await DailyHashAsync(connection, CorrectedDaily, day13, day13.AddDays(1), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), day13, ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), day13, ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(14), D0.AddDays(16), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(14), D0.AddDays(16), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: a heal's slice cursor is bound to the materialization its slices went into. Day 10 (6 servers) is gone from a whole copy
    /// whose marker cuts a day in 2 slices. A pass whose cap is spent after its first commit writes slice 0 of day 10 and keeps the
    /// cursor. The corrected daily is then dropped and built again, so its new materialization holds none of day 10. The next pass
    /// starts day 10 again at slice 0, so day 10 equals the legacy day.
    /// </summary>
    [Fact]
    public Task ASliceCursor_OfACorrectedDailyRebuiltSince_StartsItsDayAgainAtSliceZero()
        => RunLiveAsync("heal slice cursor rebuilt", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var day10 = D0.AddDays(10);
            await DropCorrectedDayAsync(connection, day10, ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, capSpent: () => true));
            Assert.Equal(3L, (await DailyHashAsync(connection, CorrectedDaily, day10, day10.AddDays(1), ct)).Rows);
            var held = (await MarkerAsync(connection, ct))!;
            Assert.Equal(day10, held.SliceDay);
            Assert.Equal(1, held.SliceNext);
            Assert.NotNull(held.SliceMaterialization);

            var first = await MaterializationAsync(connection, CorrectedDaily, ct);
            await ExecAsync(connection, $"DROP MATERIALIZED VIEW collect.{CorrectedDaily} CASCADE", ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.NotEqual(first, await MaterializationAsync(connection, CorrectedDaily, ct));
            Assert.Equal(0L, (await DailyHashAsync(connection, CorrectedDaily, day10, day10.AddDays(1), ct)).Rows);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day10, day10.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day10, day10.AddDays(1), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.SliceDay);
        });

    /// <summary>
    /// #10560: the frozen store of <see cref="ABoundaryRewriteACutOwes_IsDoneByTheNextPass_WhenTheBudgetStopsItsCommit"/> with day 15
    /// prepared by <paramref name="servers"/> more servers at 06:30, so the day is cut into slices. The source and the raw table lose
    /// their rows below day 15 05:00, so the heal reaches up to day 16 and its cut changes day 15 (the 02:30 interval is gone). Day 14 is
    /// gone from the corrected daily, so the heal cuts, and the marker cuts a day in 2 slices. A pass whose cap is spent after its first
    /// commit writes slice 0 of the owed day 15 and keeps the cursor.
    /// </summary>
    private static async Task HoldOwedDay15AtSliceOneAsync(NpgsqlConnection connection, int servers, CancellationToken ct)
    {
        await SeedDeeperLegacyAsync(connection, ct);
        var day15 = D0.AddDays(15);
        await InsertRowAsync(connection, day15.AddHours(2).AddMinutes(30), 30_015, ct);
        for (var server = 1; server <= servers; server++)
        {
            await InsertServerRowAsync(connection, day15.AddHours(6).AddMinutes(30), 30_100 + server, ServerId - server, ct);
        }

        await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
        await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
        Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
        Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
        await DropSourceBelowAsync(connection, day15.AddHours(5), ct);
        await DropCorrectedDayAsync(connection, D0.AddDays(14), ct);
        await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

        Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, capSpent: () => true));
        var held = (await MarkerAsync(connection, ct))!;
        Assert.Equal(day15, held.SliceDay);
        Assert.Equal(1, held.SliceNext);
        Assert.Equal(day15, held.BoundaryRewrite);
        Assert.Equal(servers + 1L, (await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct)).Rows);
    }

    /// <summary>The raw table and the corrected daily's source lose their rows below <paramref name="cutoff"/>, as their retention drops
    /// them (the source's drop logs an invalidation over the rows it removes).</summary>
    private static async Task DropSourceBelowAsync(NpgsqlConnection connection, DateTime cutoff, CancellationToken ct)
    {
        await using (var dropRaw = new NpgsqlCommand("DELETE FROM collect.query_store_stats WHERE collection_time < $1", connection))
        {
            dropRaw.Parameters.AddWithValue(cutoff);
            await dropRaw.ExecuteNonQueryAsync(ct);
        }

        await using var dropSource = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, IntervalHourly, ct)} WHERE bucket < $1", connection);
        dropSource.Parameters.AddWithValue(cutoff);
        Assert.True(await dropSource.ExecuteNonQueryAsync(ct) > 0);
    }

    /// <summary>
    /// #10560: a heal cut that changes a day whose slices are under way starts that day again at slice 0. Day 15 (6 servers) is owed
    /// and held at slice 1 (<see cref="HoldOwedDay15AtSliceOneAsync"/>), and days 12 to 14 are still missing. The source and the raw
    /// table then lose day 15 too, so the heal reaches up to day 17, day 16 is the boundary day, and the next pass's cut empties day 15,
    /// slice 0's rows included. The pass writes day 15 from slice 0, so day 15 equals the legacy day for every server.
    /// </summary>
    [Fact]
    public Task AHealCut_ThatChangesADayWhoseSlicesAreUnderWay_StartsItAgainAtSliceZero()
        => RunLiveAsync("heal cut over a held slice day", async (connection, ct) =>
        {
            await HoldOwedDay15AtSliceOneAsync(connection, servers: 5, ct);
            var day15 = D0.AddDays(15);
            await DropSourceBelowAsync(connection, D0.AddDays(16).AddHours(5), ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000));
            var legacy15 = await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct);
            Assert.Equal(6L, legacy15.Rows);
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(16), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(16), ct));
            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Null(marker.SliceDay);
            Assert.Null(marker.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: an owed day finished from its slice cursor is not rewritten again in the same pass. Day 15 (2 servers) is owed and held
    /// at slice 1 (<see cref="HoldOwedDay15AtSliceOneAsync"/>), and days 12 to 14 are still missing. A pass of two batches writes
    /// slice 1 of day 15, which finishes it, and then heals day 14: two commits, and day 14 equals the legacy day.
    /// </summary>
    [Fact]
    public Task AnOwedDayFinishedFromItsSliceCursor_IsNotRewrittenAgainInTheSamePass()
        => RunLiveAsync("owed day finished from the cursor", async (connection, ct) =>
        {
            await HoldOwedDay15AtSliceOneAsync(connection, servers: 1, ct);
            var day14 = D0.AddDays(14);
            var day15 = D0.AddDays(15);

            var commits = 0;
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached.AddDays(1), ct, maxBatches: 2, beforeCommit: _ => commits++));
            Assert.Equal(2, commits);
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day14, day14.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct));
            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Null(marker.SliceDay);
            Assert.Null(marker.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: an owed boundary day is healed when retention moves the heal's upper edge before its rewrite commits. Day 14 holds one
    /// row whose executions come from two intervals, one at 02:30. On the frozen store the source and the raw table lose their rows
    /// below day 14 05:00, so the heal reaches up to day 15, and day 13 is gone from the corrected daily. The first pass cuts, the cut
    /// recomputes day 14 from its 06:30 interval alone (the same row count with half the executions), the marker owes day 14, and the
    /// budget runs out inside its rewrite. The source and the raw table then lose day 14 too, so the heal reaches up to day 16 and day 15
    /// is the boundary day while day 13 is still missing. The next pass owes day 15 in place of day 14, but the drop that moved the
    /// edge logged an invalidation over day 14, so its cut empties day 14 and the heal writes it back from the legacy daily.
    /// </summary>
    [Fact]
    public Task AnOwedBoundaryDay_IsHealed_WhenRetentionMovesTheHealsUpperEdgeBeforeItsRewriteCommits()
        => RunLiveAsync("owed day past a moved heal edge", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day14 = D0.AddDays(14);
            await InsertRowAsync(connection, day14.AddHours(2).AddMinutes(30), 30_014, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(13), D0.AddDays(15), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(13), D0.AddDays(15), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await DropSourceBelowAsync(connection, day14.AddHours(5), ct);
            await DropCorrectedDayAsync(connection, D0.AddDays(13), ct);

            var calls = 0;
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: _ =>
                    {
                        if (++calls == 1)
                        {
                            copyBudget.Cancel();
                        }
                    }));
            }

            Assert.Equal(1, calls);
            Assert.Equal(day14, (await MarkerAsync(connection, ct))!.BoundaryRewrite);
            var cut14 = await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct);
            Assert.Equal(1L, cut14.Rows);
            Assert.NotEqual(await DailyHashAsync(connection, LegacyDaily, day14, day14.AddDays(1), ct), cut14);
            Assert.Equal(0L, (await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(13), day14, ct)).Rows);

            await DropSourceBelowAsync(connection, D0.AddDays(15).AddHours(5), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day14, day14.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(15), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(15), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: the heal's slice cursor carries a day across passes, and a day's slices count as one batch of the pass. Days 10 and 11
    /// (6 servers each) are gone from a whole copy whose marker cuts a day in 2 slices. A pass of one batch writes day 11 whole, both
    /// slices, and leaves day 10. A pass whose cap is spent after its first commit writes slice 0 of day 10 and keeps the cursor, and
    /// the next pass resumes at slice 1, though day 10 then holds rows and the heal's day list would not name it again.
    /// </summary>
    [Fact]
    public Task TheHealsSliceCursor_CarriesADayAcrossPasses_AndADaysSlicesAreOneBatch()
        => RunLiveAsync("heal slice cursor", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var day10 = D0.AddDays(10);
            var day11 = D0.AddDays(11);
            await DropCorrectedDayAsync(connection, day10, ct);
            await DropCorrectedDayAsync(connection, day11, ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day11, day11.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day11, day11.AddDays(1), ct));
            Assert.Equal(0L, (await DailyHashAsync(connection, CorrectedDaily, day10, day10.AddDays(1), ct)).Rows);
            Assert.Null((await MarkerAsync(connection, ct))!.SliceDay);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, capSpent: () => true));
            Assert.Equal(3L, (await DailyHashAsync(connection, CorrectedDaily, day10, day10.AddDays(1), ct)).Rows);
            var held = (await MarkerAsync(connection, ct))!;
            Assert.Equal(day10, held.SliceDay);
            Assert.Equal(1, held.SliceNext);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(13), ct), await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(13), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.SliceDay);
        });

    /// <summary>
    /// #10560: a heal day cut in slices is finished after the slice count steps up inside it. Day 10 (6 servers) is gone from a whole
    /// copy whose marker cuts a day in 2 slices. Slice 0 commits and slice 1 runs out of the budget, so the count doubles to 4 and the
    /// marker keeps day 10 under way at slice 0 of the new count. The next pass writes day 10 whole.
    /// </summary>
    [Fact]
    public Task AHealDayCutInSlices_IsFinished_AfterTheSliceCountStepsUpInsideIt()
        => RunLiveAsync("heal slice step-down", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var day = D0.AddDays(10);
            await DropCorrectedDayAsync(connection, day, ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

            var calls = 0;
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: _ =>
                    {
                        if (++calls == 2)
                        {
                            copyBudget.Cancel();
                        }
                    }));
            }

            Assert.Equal(2, calls);
            Assert.Equal(3L, (await DailyHashAsync(connection, CorrectedDaily, day, day.AddDays(1), ct)).Rows);
            var stepped = (await MarkerAsync(connection, ct))!;
            Assert.Equal(4, stepped.Slices);
            Assert.Equal(day, stepped.SliceDay);
            Assert.Equal(0, stepped.SliceNext);

            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct));
            }

            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day, day.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day, day.AddDays(1), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.SliceDay);
        });

    /// <summary>
    /// #10560: a heal under a budget too short for one day still completes, and its error stops. Day 10 (6 servers) is gone from a
    /// whole copy at the default batch size, and the budget runs out inside any batch that writes more than one row. The one-day batch
    /// goes straight to 2 slices rather than halving 30 days down to 1 first, then to 4 and 8 (one server a slice). The error names
    /// the heal from the third failed pass, the fourth pass writes day 10 whole, and after it the failure count is 0 with no error.
    /// </summary>
    [Fact]
    public Task AHealUnderABudgetTooShortForADay_Completes_AndItsErrorStops()
        => RunLiveAsync("heal under a short budget", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(TimescaleSupport.QueryStoreDailyCopyBatchDays, (await MarkerAsync(connection, ct))!.BatchDays);
            var day = D0.AddDays(10);
            await DropCorrectedDayAsync(connection, day, ct);

            const string HealError = "The heal of the whole Query Store corrected daily copy (#10227) has failed 3 passes in a row: budget";
            var errorAt = 0;
            var passes = 0;
            QueryStoreDailyCopyOutcome outcome;
            do
            {
                passes++;
                Assert.True(passes <= 10, "the heal did not complete in 10 passes");
                var log = new CapturingTestLogger();
                using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
                {
                    outcome = await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                        connection, log, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: rows =>
                        {
                            if (rows > 1)
                            {
                                copyBudget.Cancel();
                            }
                        });
                }

                if (passes == 1)
                {
                    var first = (await MarkerAsync(connection, ct))!;
                    Assert.Equal(1, first.BatchDays);
                    Assert.Equal(2, first.Slices);
                }

                var failures = await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct);
                if (outcome == QueryStoreDailyCopyOutcome.Copying)
                {
                    Assert.Equal(passes, failures);
                    errorAt = errorAt == 0 && log.Joined.Contains(HealError, StringComparison.Ordinal) ? passes : errorAt;
                }
                else
                {
                    Assert.Equal(0, failures);
                    Assert.DoesNotContain("passes in a row", log.Joined, StringComparison.Ordinal);
                }
            }
            while (outcome == QueryStoreDailyCopyOutcome.Copying);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, outcome);
            Assert.Equal(3, errorAt);
            Assert.Equal(4, passes);
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day, day.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day, day.AddDays(1), ct));
            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Null(marker.SliceDay);
            Assert.Equal(Reached.AddDays(1).Date, marker.HealedDay);
        });

    /// <summary>
    /// #10560: a slice cursor outside the heal's range is cleared once the heal reaches the end of its range, so the done shortcut
    /// (which needs no day under way) fires again. The cursor names day 14 of a whole copy whose heal reaches up to F (day 13), as a
    /// cursor left behind when the heal's upper edge moved down past it.
    /// </summary>
    [Fact]
    public Task ASliceCursorOutsideTheHealsRange_IsClearedWithTheHealStamp()
        => RunLiveAsync("stale slice cursor", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Equal(D0.AddDays(13), marker.Floor);
            await WriteMarkerAsync(connection, marker with { BatchDays = 1, Slices = 2, SliceDay = D0.AddDays(14), SliceNext = 1 }, ct);
            Assert.Equal(D0.AddDays(14), (await MarkerAsync(connection, ct))!.SliceDay);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            var stamped = (await MarkerAsync(connection, ct))!;
            Assert.Equal(Reached.AddDays(1).Date, stamped.HealedDay);
            Assert.Null(stamped.SliceDay);
            Assert.Equal(0, stamped.SliceNext);
        });

    /// <summary>
    /// #10560: a budget that runs out with no batch under way leaves a 1-day marker as it is. On a frozen store whose corrected daily
    /// lost day 14, the heal cuts before its batches, and a second session holds a lock on the corrected daily's materialization that
    /// the cut's refresh waits on. The budget is cancelled once the copy's session waits for that lock. The pass is a failed pass, the
    /// marker keeps 1 day in 2 slices (more slices cannot make the cut shorter), and its line says no batch rolled back. Once the lock
    /// is gone the next pass heals with the same slice count and clears the failure count.
    /// </summary>
    [Fact]
    public Task ABudgetThatRunsOutInTheHealCut_KeepsTheSliceCount_AndSaysNoBatchRolledBack()
        => RunLiveAsync("budget out in the heal cut", async (connection, connectionString, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            await InsertRowAsync(connection, D0.AddDays(15).AddHours(2).AddMinutes(30), 30_015, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            var cutoff = D0.AddDays(15).AddHours(5);
            await using (var dropRaw = new NpgsqlCommand("DELETE FROM collect.query_store_stats WHERE collection_time < $1", connection))
            {
                dropRaw.Parameters.AddWithValue(cutoff);
                await dropRaw.ExecuteNonQueryAsync(ct);
            }

            await using (var dropSource = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, IntervalHourly, ct)} WHERE bucket < $1", connection))
            {
                dropSource.Parameters.AddWithValue(cutoff);
                Assert.True(await dropSource.ExecuteNonQueryAsync(ct) > 0);
            }

            await DropCorrectedDayAsync(connection, D0.AddDays(14), ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

            await using var holder = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
            await holder.OpenAsync(ct);
            await using var hold = await holder.BeginTransactionAsync(ct);
            await using (var lockMat = new NpgsqlCommand($"LOCK TABLE {await MaterializationAsync(connection, CorrectedDaily, ct)} IN SHARE MODE", holder, hold))
            {
                await lockMat.ExecuteNonQueryAsync(ct);
            }

            var log = new CapturingTestLogger();
            var pid = connection.ProcessID;
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                var run = TimescaleSupport.RunQueryStoreDailyCopyStepAsync(connection, log, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct);
                Assert.True(await WaitUntilWaitsForALockAsync(connectionString, pid, run, ct), "the heal's cut never waited for the held lock");
                copyBudget.Cancel();
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await run);
            }

            Assert.Equal(1, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            var kept = (await MarkerAsync(connection, ct))!;
            Assert.Equal(1, kept.BatchDays);
            Assert.Equal(2, kept.Slices);
            Assert.Null(kept.SliceDay);
            Assert.Contains("with no batch under way, so no batch rolled back; the next batch takes 1 day in 2 slices", log.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("the batch under way rolled back", log.Joined, StringComparison.Ordinal);

            await hold.RollbackAsync(ct);
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct));
            }

            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.Equal(2, (await MarkerAsync(connection, ct))!.Slices);
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(16), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(16), ct));
        });

    /// <summary>
    /// #10560: a day whose slices are spread across passes counts once against the pass's batches. Days 9, 10 and 11 (6 servers each)
    /// are gone from a whole copy whose marker cuts a day in 2 slices. A pass whose cap is spent after its first commit writes slice 0 of
    /// day 11. A pass of 2 batches then writes slice 1 of day 11 (its one count) and both slices of day 10, and leaves day 9 empty.
    /// Counting each slice would stop it with day 10 in part, and not counting the resumed day would let it write day 9 too.
    /// </summary>
    [Fact]
    public Task ADaySlicedAcrossPasses_CountsOnceAgainstThePassesBatches()
        => RunLiveAsync("sliced day across passes", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var day9 = D0.AddDays(9);
            var day10 = D0.AddDays(10);
            var day11 = D0.AddDays(11);
            await DropCorrectedDayAsync(connection, day9, ct);
            await DropCorrectedDayAsync(connection, day10, ct);
            await DropCorrectedDayAsync(connection, day11, ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, capSpent: () => true));
            Assert.Equal(3L, (await DailyHashAsync(connection, CorrectedDaily, day11, day11.AddDays(1), ct)).Rows);
            Assert.Equal(day11, (await MarkerAsync(connection, ct))!.SliceDay);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 2));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day10, day11.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day10, day11.AddDays(1), ct));
            Assert.Equal(0L, (await DailyHashAsync(connection, CorrectedDaily, day9, day9.AddDays(1), ct)).Rows);
            Assert.Null((await MarkerAsync(connection, ct))!.SliceDay);
        });

    /// <summary>True once the session <paramref name="pid"/> waits for any lock, read from a session of its own every 50 ms. False when
    /// <paramref name="run"/> ends first, or after 1200 reads (about a minute).</summary>
    private static async Task<bool> WaitUntilWaitsForALockAsync(string connectionString, int pid, Task run, CancellationToken ct)
    {
        await using var watch = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        await watch.OpenAsync(ct);
        for (var poll = 0; poll < 1200 && !run.IsCompleted; poll++)
        {
            await using (var read = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)", watch))
            {
                read.Parameters.AddWithValue(pid);
                if (await read.ExecuteScalarAsync(ct) is true)
                {
                    return true;
                }
            }

            await Task.Delay(50, ct);
        }

        return false;
    }

    /// <summary>Deletes the day <paramref name="day"/> from the corrected daily's materialization, as a rebuild or a lost chunk leaves it.</summary>
    private static async Task DropCorrectedDayAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var drop = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, CorrectedDaily, ct)} WHERE bucket = $1", connection);
        drop.Parameters.AddWithValue(day);
        Assert.True(await drop.ExecuteNonQueryAsync(ct) > 0);
    }

    /// <summary>Deletes the day <paramref name="day"/> from the legacy daily's materialization, a day the legacy daily never got.</summary>
    private static async Task DropLegacyDayAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var drop = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, LegacyDaily, ct)} WHERE bucket = $1", connection);
        drop.Parameters.AddWithValue(day);
        Assert.True(await drop.ExecuteNonQueryAsync(ct) > 0);
    }

    /// <summary>#10560: one raw row of server <paramref name="serverId"/>, otherwise as <see cref="InsertRowAsync"/> writes it.</summary>
    private static async Task InsertServerRowAsync(NpgsqlConnection connection, DateTime at, int n, int serverId, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
    execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
    max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
VALUES ($1::bigint, $2::timestamp, $3::int, $4::text, 'FreezeDb', 100, 1000,
    'Regular', $2::timestamp, 'mod', md5('freeze'), 10, 500, 300, 900, 700, 'PRIMARY', $5::int, date_trunc('hour', $2::timestamp))", connection);
        seed.Parameters.AddWithValue(1_022_700L + n);
        seed.Parameters.AddWithValue(at);
        seed.Parameters.AddWithValue(serverId);
        seed.Parameters.AddWithValue(ServerName);
        seed.Parameters.AddWithValue(9000 + n);
        await seed.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One raw snapshot. Two snapshots with the same <paramref name="intervalN"/> and <paramref name="firstExecution"/> in one hour are
    /// one interval seen twice: the legacy rollup sums both and the corrected rollup keeps the later.</summary>
    private static async Task InsertRowAsync(
        NpgsqlConnection connection, DateTime at, int n, CancellationToken ct, int? intervalN = null, DateTime? firstExecution = null, long executions = 10)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
    execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
    max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
VALUES ($1::bigint, $2::timestamp, $3::int, $4::text, 'FreezeDb', 100, 1000,
    'Regular', $6::timestamp, 'mod', md5('freeze'), $7::bigint, 500, 300, 900, 700, 'PRIMARY', $5::int, date_trunc('hour', $2::timestamp))", connection);
        seed.Parameters.AddWithValue(1_022_700L + n);
        seed.Parameters.AddWithValue(at);
        seed.Parameters.AddWithValue(ServerId);
        seed.Parameters.AddWithValue(ServerName);
        seed.Parameters.AddWithValue(9000 + (intervalN ?? n));
        seed.Parameters.AddWithValue(firstExecution ?? at);
        seed.Parameters.AddWithValue(executions);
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

    /// <summary>The coverage a reader would measure for the four Query Store views of this store: each view's oldest bucket, every rollup present.</summary>
    private static async Task<RollupCoverage> MeasureCoverageAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        foreach (var view in new[] { LegacyHourly, LegacyDaily, CorrectedHourly, CorrectedDaily })
        {
            if (await FloorAsync(connection, view, ct) is { } floor)
            {
                floors[view] = floor;
            }
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All);
    }

    /// <summary>The days a FROM-clause item holds inside <c>[start, end)</c>, as whole days after the anchor and the value each carries, oldest first.</summary>
    private static async Task<List<(int Day, decimal Executions)>> ReadDaysAsync(
        NpgsqlConnection connection, string fromClause, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            $"SELECT f.bucket, f.execution_count_sum FROM {fromClause} WHERE f.bucket >= $1::timestamp AND f.bucket < $2::timestamp ORDER BY f.bucket, f.execution_count_sum", connection);
        read.Parameters.AddWithValue(start);
        read.Parameters.AddWithValue(end);

        var rows = new List<(int Day, decimal Executions)>();
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(((reader.GetDateTime(0) - D0).Days, Convert.ToDecimal(reader.GetValue(1), CultureInfo.InvariantCulture)));
        }

        return rows;
    }

    /// <summary>The view's retention: drops the materialized buckets older than <paramref name="cutoff"/> from its materialization hypertable.</summary>
    private static async Task RollAsync(NpgsqlConnection connection, string view, DateTime cutoff, CancellationToken ct)
    {
        string table;
        await using (var lookup = new NpgsqlCommand(@"
SELECT materialization_hypertable_schema || '.' || materialization_hypertable_name
FROM timescaledb_information.continuous_aggregates
WHERE view_schema = 'collect' AND view_name = $1", connection))
        {
            lookup.Parameters.AddWithValue(view);
            table = (string)(await lookup.ExecuteScalarAsync(ct))!;
        }

        await using var delete = new NpgsqlCommand($"DELETE FROM {table} WHERE bucket < $1", connection);
        delete.Parameters.AddWithValue(cutoff);
        await delete.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The view's materialization hypertable, schema-qualified.</summary>
    private static async Task<string> MaterializationAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var lookup = new NpgsqlCommand(@"
SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name)
FROM timescaledb_information.continuous_aggregates
WHERE view_schema = 'collect' AND view_name = $1", connection);
        lookup.Parameters.AddWithValue(view);
        return (string)(await lookup.ExecuteScalarAsync(ct))!;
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
