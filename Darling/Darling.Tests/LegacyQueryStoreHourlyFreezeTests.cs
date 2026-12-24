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
    internal const int ServerId = -1022701;
    internal const string ServerName = "legacy-qs-freeze";

    /// <summary>Fixed anchor day, never the wall clock.</summary>
    internal static readonly DateTime D0 = new(2026, 2, 2, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>The service clock for a store past the milestone: the corrected hourly's oldest bucket (day 12) is older than 90 days.</summary>
    internal static readonly DateTime Reached = D0.AddDays(130);

    /// <summary>The service clock for the same data before the milestone: the horizon is a month before the anchor.</summary>
    internal static readonly DateTime NotReached = D0.AddDays(60);

    internal static readonly string LegacyHourly = TimescaleSupport.QueryStoreStatsHourlyView;
    internal static readonly string LegacyDaily = TimescaleSupport.QueryStoreStatsDailyView;
    internal static readonly string CorrectedHourly = TimescaleSupport.QueryStoreStatsCorrectedHourlyView;
    internal static readonly string CorrectedDaily = TimescaleSupport.QueryStoreStatsCorrectedDailyView;
    internal static readonly string IntervalHourly = TimescaleSupport.QueryStoreStatsIntervalHourlyView;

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
    internal static async Task SeedDeeperLegacyAsync(NpgsqlConnection connection, CancellationToken ct)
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
    internal static async Task<string?> DeepRouteAsync(NpgsqlConnection connection, CancellationToken ct)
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
    internal static async Task<(long Rows, string Hash)> CorrectedHashAsync(NpgsqlConnection connection, DateTime before, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            $"SELECT count(*), coalesce(md5(string_agg(f::text, '|' ORDER BY f.bucket, f.server_id, f.database_name, f.module_name, f.query_hash)), '') FROM collect.{CorrectedDaily} AS f WHERE f.bucket < $1",
            connection);
        read.Parameters.AddWithValue(before);
        await using var reader = await read.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt64(0), reader.GetString(1));
    }

    internal static async Task<QueryStoreDailyCopyMarker?> MarkerAsync(NpgsqlConnection connection, CancellationToken ct)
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

    internal static Task RunLiveAsync(string what, Func<NpgsqlConnection, CancellationToken, Task> body)
        => RunLiveAsync(what, (connection, _, ct) => body(connection, ct));

    /// <summary>The aggregates store with the rows of <see cref="SeedDeeperLegacyAsync"/>.</summary>
    internal static readonly PreparedStore DeeperLegacyStore = new(PreparedStore.Aggregates, (connection, _, ct) => SeedDeeperLegacyAsync(connection, ct));

    /// <summary>The aggregates store with the rows of <see cref="SeedServersBelowFloorAsync"/>.</summary>
    internal static readonly PreparedStore ServersBelowFloorStore = new(PreparedStore.Aggregates, (connection, _, ct) => SeedServersBelowFloorAsync(connection, ct));

    internal static Task RunLiveAsync(string what, PreparedStore store, Func<NpgsqlConnection, CancellationToken, Task> body)
        => RunLiveAsync(what, store, (connection, _, ct) => body(connection, ct));

    internal static Task RunLiveAsync(
        string what, Func<NpgsqlConnection, string, CancellationToken, Task> body, int cancellationTimeout = 0)
        => RunLiveAsync(what, PreparedStore.Aggregates, body, cancellationTimeout);

    /// <param name="what">Names the test in the skip reason.</param>
    /// <param name="store">The prepared store the test gets its own clone of.</param>
    /// <param name="body">The test.</param>
    /// <param name="cancellationTimeout">The test connection's Cancellation Timeout: 0 (the default here) keeps the connection through a
    /// cancel, -1 breaks it at once when a cancel reaches a statement under way (#10953).</param>
    internal static async Task RunLiveAsync(
        string what, PreparedStore store, Func<NpgsqlConnection, string, CancellationToken, Task> body, int cancellationTimeout = 0)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            $"Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10227 {what} test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await store.CloneAsync(baseConnectionString!, ct);
        /* #10944: a test that cancels a statement on this connection and then reads through it again (the Query Store daily copy tests
           cancel the copy's budget while its cut waits on a held lock) needs the connection to survive the cancel. Npgsql breaks the
           connection when the server does not answer the cancel request within its Cancellation Timeout (2000 ms by default), and the
           next command then throws "Connection is not open". 0 sends the cancel request and sets no client-side deadline, so the
           connection waits for the server's answer however long a busy test machine takes to give it. */
        var testConnectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { CancellationTimeout = cancellationTimeout }.ConnectionString;
        await using var connection = new NpgsqlConnection(testConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await body(connection, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>The counters see a control statement that carries both fragments, once each, so a count of 0 is never a renamed tag.</summary>
    internal static async Task AssertControlCountedAsync(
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
    internal static async Task<(long Floor, long Bounded)> FloorReadsDuringAsync(
        NpgsqlCommandCounter floorReads, NpgsqlCommandCounter boundedReads, Func<Task> read)
    {
        var floor = floorReads.Count;
        var bounded = boundedReads.Count;
        await read();
        return (floorReads.Count - floor, boundedReads.Count - bounded);
    }

    /// <summary>Writes the freeze latch row the first detach writes.</summary>
    internal static async Task WriteLatchAsync(NpgsqlConnection connection, CancellationToken ct)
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

    /// <summary>The copy whole with its [Low, F) ANALYZE left pending (a finish budget already spent), and the chunks of [Low, F) oldest
    /// first.</summary>
    internal static async Task<(QueryStoreDailyCopyMarker Marker, (string Schema, string Name) Mat, List<(string Name, DateTime Start, DateTime End)> Chunks)> PendingAnalyzeAsync(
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
    internal static async Task<NpgsqlConnection> HoldChunkAsync(string connectionString, string chunk, CancellationToken ct)
    {
        var holder = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        await holder.OpenAsync(ct);
        await using var hold = new NpgsqlCommand($"BEGIN; LOCK TABLE {chunk} IN SHARE UPDATE EXCLUSIVE MODE", holder);
        await hold.ExecuteNonQueryAsync(ct);
        return holder;
    }

    internal static async Task<long> AnalyzeCountAsync(NpgsqlConnection connection, string chunk, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand("SELECT coalesce((SELECT analyze_count FROM pg_stat_user_tables WHERE relid = $1::regclass), 0)", connection);
        read.Parameters.AddWithValue(chunk);
        return (long)(await read.ExecuteScalarAsync(ct))!;
    }

    /// <summary>
    /// A finish budget the copy's 30 s lock timeout cannot beat, so a held chunk is cut the way the default settings cut it: the finish
    /// budget cancels the ANALYZE during its lock wait. The budget starts after the batches, and before the first ANALYZE only the
    /// heal check's compare and the chunk list run, so 20 s leaves a loaded host far more than that work takes, and the lock timeout,
    /// which starts only at the ANALYZE, cannot fire first.
    /// </summary>
    internal static readonly TimeSpan BudgetBelowTheLockTimeout = TimeSpan.FromSeconds(20);

    /// <summary>#10711: the lock timeout for a pass that waits on a held chunk, so the cut a test checks comes after 1 s instead of the copy's
    /// 30 s. The chunk stays held for the whole pass, so a shorter timeout cuts it the same way, and no other statement of the pass waits on a lock.</summary>
    internal const string HeldChunkLockTimeout = "1s";

    /// <summary>#10711: <see cref="BudgetBelowTheLockTimeout"/> for the tests that run three passes on it: 5 s still leaves a loaded host far
    /// more than the work before the first ANALYZE takes, and stays under the copy's 30 s lock timeout.</summary>
    internal static readonly TimeSpan ShortBudgetBelowTheLockTimeout = TimeSpan.FromSeconds(5);

    internal static async Task SetFailuresAsync(NpgsqlConnection connection, int count, CancellationToken ct)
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
    internal static async Task<NpgsqlConnection> HoldMarkerRowAsync(string connectionString, CancellationToken ct)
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
    internal static async Task<bool> WaitUntilAnalyzeWaitsAsync(string connectionString, int pid, string chunk, Task run, CancellationToken ct)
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

    internal static async Task<long> ChunkCountAsync(NpgsqlConnection connection, (string Schema, string Name) mat, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand("SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = $1 AND hypertable_name = $2", connection);
        read.Parameters.AddWithValue(mat.Schema);
        read.Parameters.AddWithValue(mat.Name);
        return (long)(await read.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The relation locks this session holds on chunks of <paramref name="mat"/>.</summary>
    internal static async Task<long> ChunkLocksHeldAsync(NpgsqlConnection connection, (string Schema, string Name) mat, CancellationToken ct)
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

    internal static async Task<DateTime?> WholeMinAsync(NpgsqlConnection connection, (string Schema, string Name) mat, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(TimescaleSupport.MaterializationOldestBucketSql(mat), connection);
        return await read.ExecuteScalarAsync(ct) is DateTime at ? at : null;
    }

    /// <summary>When a manual ANALYZE last ran on the corrected daily's oldest chunk in the marker's [Low, F), or null when none has.</summary>
    internal static async Task<DateTime?> OldestCopiedChunkAnalyzedAsync(NpgsqlConnection connection, QueryStoreDailyCopyMarker marker, CancellationToken ct)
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

    internal static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<long> ScalarLongAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    internal static async Task<string?> ScalarStringAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct) as string;
    }

    internal static async Task WriteMarkerAsync(NpgsqlConnection connection, QueryStoreDailyCopyMarker marker, CancellationToken ct)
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
    internal static async Task<bool> PrepareAsync(NpgsqlConnection connection, string connectionString, CancellationToken ct)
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
    internal static async Task SeedServersBelowFloorAsync(NpgsqlConnection connection, CancellationToken ct)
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
    internal static async Task<(long Rows, string Hash)> DailyHashAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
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

    /// <summary>The raw table and the corrected daily's source lose their rows below <paramref name="cutoff"/>, as their retention drops
    /// them (the source's drop logs an invalidation over the rows it removes).</summary>
    internal static async Task DropSourceBelowAsync(NpgsqlConnection connection, DateTime cutoff, CancellationToken ct)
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

    /// <summary>True once the session <paramref name="pid"/> waits for any lock, read from a session of its own every 50 ms. False when
    /// <paramref name="run"/> ends first, or after 1200 reads (about a minute).</summary>
    internal static async Task<bool> WaitUntilWaitsForALockAsync(string connectionString, int pid, Task run, CancellationToken ct)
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
    internal static async Task DropCorrectedDayAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var drop = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, CorrectedDaily, ct)} WHERE bucket = $1", connection);
        drop.Parameters.AddWithValue(day);
        Assert.True(await drop.ExecuteNonQueryAsync(ct) > 0);
    }

    /// <summary>#10560: one raw row of server <paramref name="serverId"/>, otherwise as <see cref="InsertRowAsync"/> writes it.</summary>
    internal static async Task InsertServerRowAsync(NpgsqlConnection connection, DateTime at, int n, int serverId, CancellationToken ct)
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
    internal static async Task InsertRowAsync(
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
    internal static async Task RefreshCorrectedAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await RefreshAsync(connection, IntervalHourly, from, to, ct);
        await RefreshAsync(connection, CorrectedHourly, from, to, ct);
        await RefreshAsync(connection, CorrectedDaily, from, to, ct);
    }

    /// <summary>The legacy pair, hourly first: the daily is built from it.</summary>
    internal static async Task RefreshLegacyAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await RefreshAsync(connection, LegacyHourly, from, to, ct);
        await RefreshAsync(connection, LegacyDaily, from, to, ct);
    }

    internal static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp, options => '{{\"buckets_per_batch\":0}}'::jsonb)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<DateTime?> FloorAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand($"SELECT min(bucket) FROM collect.{view}", connection);
        return await read.ExecuteScalarAsync(ct) is DateTime oldest ? oldest : null;
    }

    /// <summary>The coverage a reader would measure for the four Query Store views of this store: each view's oldest bucket, every rollup present.</summary>
    internal static async Task<RollupCoverage> MeasureCoverageAsync(NpgsqlConnection connection, CancellationToken ct)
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
    internal static async Task<List<(int Day, decimal Executions)>> ReadDaysAsync(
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
    internal static async Task RollAsync(NpgsqlConnection connection, string view, DateTime cutoff, CancellationToken ct)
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
    internal static async Task<string> MaterializationAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var lookup = new NpgsqlCommand(@"
SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name)
FROM timescaledb_information.continuous_aggregates
WHERE view_schema = 'collect' AND view_name = $1", connection);
        lookup.Parameters.AddWithValue(view);
        return (string)(await lookup.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The refresh policy jobs of the view, matched on either identity the jobs view may report.</summary>
    internal static async Task<long> JobCountAsync(NpgsqlConnection connection, string view, CancellationToken ct)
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
