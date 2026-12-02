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
/// #10227: the legacy Query Store hourly stops refreshing once the corrected pair has taken over the whole hourly tier. The freeze
/// depends on one fact of the store, the milestone: the corrected hourly reaches the hourly tier's horizon, or does not. The legacy
/// daily does not decide it. A window that starts before the corrected daily's first day reads the legacy daily below the stitch
/// boundary (#10239's rule) and the corrected daily from it, as one relation, so freezing the legacy hourly (the legacy daily's
/// parent) loses no day. A read of the
/// store that fails is its own answer and changes nothing. Every instant a decision reads is a parameter the tests pin on a fixed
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

            /* At the milestone the same data is a frozen store. The first ensure sweep detaches the one policy. */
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
    /// A store past the milestone whose legacy daily reaches further back than the corrected daily (the legacy pair was refreshed
    /// from day 0, the corrected pair from day 12). The freeze fires anyway, and every daily read still returns every day the legacy
    /// daily held: below the stitch boundary the legacy daily is read, from it the corrected daily, as one relation. Each interval is
    /// snapshotted twice, so the legacy pair (which sums the snapshots) and the corrected pair (which keeps the last) give a
    /// different value for the same day, and the value of a day says which side it was read from. The boundary is the end of the
    /// corrected daily's first day when the corrected hourly starts inside that day, and the daily's floor when it starts on it. The
    /// window assertions run on the
    /// relation the stitched read produces, and each is compared with a read of the side that owns the window.
    /// </summary>
    [Fact]
    public async Task ADeeperLegacyDaily_FreezesTheHourly_AndEveryDailyReadStillReturnsEveryDay()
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

            /* A raw row older than anything either pair refreshes keeps the legacy hourly short, so the coverage names it until it freezes. */
            await InsertRowAsync(connection, D0.AddDays(-5).AddHours(6).AddMinutes(30), 90, ct);

            /* Four days, each as two snapshots of one interval 10 minutes apart. Day 0 predates the corrected pair. */
            var days = new[] { 0, 12, 100, 129 };
            foreach (var day in days)
            {
                var first = D0.AddDays(day).AddHours(6).AddMinutes(30);
                await InsertRowAsync(connection, first, day + 1, ct, intervalN: day);
                await InsertRowAsync(connection, first.AddMinutes(10), day + 201, ct, intervalN: day, firstExecution: first);
            }

            await RefreshCorrectedAsync(connection, D0.AddDays(10), D0.AddDays(130), ct);
            await RefreshLegacyAsync(connection, D0.AddDays(-2), D0.AddDays(130), ct);

            Assert.Equal(D0.AddDays(12).AddHours(6), await FloorAsync(connection, CorrectedHourly, ct));
            Assert.Equal(D0.AddDays(12), await FloorAsync(connection, CorrectedDaily, ct));
            Assert.Equal(D0, await FloorAsync(connection, LegacyDaily, ct));
            Assert.Equal(D0.AddHours(6), await FloorAsync(connection, LegacyHourly, ct));

            var everyDay = (Start: D0.AddDays(-10), End: D0.AddDays(131));
            var legacyRead = await ReadDaysAsync(connection, "collect." + LegacyDaily + " AS f", everyDay.Start, everyDay.End, ct);
            var correctedRead = await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", everyDay.Start, everyDay.End, ct);
            Assert.Equal(new[] { (0, 20m), (12, 20m), (100, 20m), (129, 20m) }, legacyRead);
            Assert.Equal(new[] { (12, 10m), (100, 10m), (129, 10m) }, correctedRead);

            /* Before the milestone the legacy hourly keeps its policy and the coverage names it. At the milestone it freezes although
               the legacy daily is deeper: the deeper days are read through the stitch below. */
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, NotReached, ct));
            var beforeCoverage = await TimescaleSupport.MeasureRawTierCoverageAsync(connection, "query_store_stats", NotReached, ct);
            Assert.Contains(LegacyHourly, beforeCoverage.ShortConsumers);

            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct));
            var freezeLog = new CapturingTestLogger();
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, freezeLog, Reached, ct));
            Assert.Equal(1, freezeLog.Lines.Count(l => l.Contains("frozen (#10227)", StringComparison.Ordinal)));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyDaily, ct));
            Assert.Equal(1L, await JobCountAsync(connection, CorrectedHourly, ct));
            Assert.Equal(1L, await JobCountAsync(connection, CorrectedDaily, ct));

            var afterCoverage = await TimescaleSupport.MeasureRawTierCoverageAsync(connection, "query_store_stats", Reached, ct);
            Assert.DoesNotContain(LegacyHourly, afterCoverage.ShortConsumers);
            Assert.Contains(IntervalHourly, afterCoverage.ShortConsumers);

            /* The stitch. The corrected hourly starts at 06:00 of day 12, inside that day, so the boundary is day 13 and day 12 is the
               legacy daily's whole day. */
            var coverage = await MeasureCoverageAsync(connection, ct);
            var wide = D0.AddDays(-10);
            Assert.Equal(D0.AddDays(13), coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, wide));

            var stitched = coverage.StitchedRelationSql(LegacyDaily, "f", wide, RollupCoverage.StitchTier.Daily);
            Assert.Contains("UNION ALL", stitched, StringComparison.Ordinal);
            var stitchedRead = await ReadDaysAsync(connection, stitched, everyDay.Start, everyDay.End, ct);
            Assert.Equal(new[] { (0, 20m), (12, 20m), (100, 10m), (129, 10m) }, stitchedRead);

            /* No day is read twice or missed: the days are the legacy daily's days, each once, and the days at and past the boundary
               carry the corrected daily's value. */
            Assert.Equal(legacyRead.Select(r => r.Day), stitchedRead.Select(r => r.Day));
            Assert.Equal(stitchedRead.Count, stitchedRead.Select(r => r.Day).Distinct().Count());

            /* A window wholly past the boundary reads the corrected daily alone and equals its own read. */
            var inside = (Start: D0.AddDays(20), End: D0.AddDays(131));
            var insideClause = coverage.StitchedRelationSql(LegacyDaily, "f", inside.Start, RollupCoverage.StitchTier.Daily);
            Assert.Equal($"collect.{CorrectedDaily} AS f", insideClause);
            Assert.Equal(
                await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", inside.Start, inside.End, ct),
                await ReadDaysAsync(connection, insideClause, inside.Start, inside.End, ct));

            /* A window wholly before it equals the legacy daily's own read, and the corrected half adds nothing to it. */
            var before = (Start: D0.AddDays(-10), End: D0.AddDays(5));
            var beforeClause = coverage.StitchedRelationSql(LegacyDaily, "f", before.Start, RollupCoverage.StitchTier.Daily);
            Assert.Contains("UNION ALL", beforeClause, StringComparison.Ordinal);
            var beforeRead = await ReadDaysAsync(connection, beforeClause, before.Start, before.End, ct);
            Assert.Equal(new[] { (0, 20m) }, beforeRead);
            Assert.Equal(await ReadDaysAsync(connection, "collect." + LegacyDaily + " AS f", before.Start, before.End, ct), beforeRead);

            /* A window across the seam day reads that day once, from the legacy side. */
            var seam = (Start: D0.AddDays(11), End: D0.AddDays(14));
            var seamClause = coverage.StitchedRelationSql(LegacyDaily, "f", seam.Start, RollupCoverage.StitchTier.Daily);
            Assert.Contains("UNION ALL", seamClause, StringComparison.Ordinal);
            Assert.Equal(new[] { (12, 20m) }, await ReadDaysAsync(connection, seamClause, seam.Start, seam.End, ct));
            Assert.Equal(new[] { (12, 10m) }, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", seam.Start, seam.End, ct));

            /* A corrected hourly that starts on the first bucket of its day makes that day whole, so the boundary is the daily's floor
               and day 12 is read from the corrected daily. */
            await InsertRowAsync(connection, D0.AddDays(12).AddMinutes(30), 95, ct, intervalN: 95, executions: 5);
            await RefreshCorrectedAsync(connection, D0.AddDays(10), D0.AddDays(14), ct);
            Assert.Equal(D0.AddDays(12), await FloorAsync(connection, CorrectedHourly, ct));

            var wholeDay = await MeasureCoverageAsync(connection, ct);
            Assert.Equal(D0.AddDays(12), wholeDay.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, wide));
            var wholeDayRead = await ReadDaysAsync(
                connection, wholeDay.StitchedRelationSql(LegacyDaily, "f", wide, RollupCoverage.StitchTier.Daily), everyDay.Start, everyDay.End, ct);
            Assert.Equal(new[] { (0, 20m), (12, 15m), (100, 10m), (129, 10m) }, wholeDayRead);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The corrected daily's first day is partial (the corrected hourly's first bucket sat inside it) and stays partial after the
    /// corrected hourly ages out: its retention drops the old buckets and the daily keeps the day. The coverage probe measures the
    /// legacy daily's newest bucket for the Query Store pair like it does for the trio, and the stitch splits at the end of the
    /// corrected daily's first day, so the first day is read from the legacy daily, whole, and once. The legacy side owns the seam day
    /// (day 12, legacy value 20 against the corrected 10), and every other day is read from the side that owns it.
    /// </summary>
    [Fact]
    public async Task AnAgedCorrectedHourly_LeavesThePartialFirstDayOnTheLegacySide_ThroughTheCoverageProbe()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10227 aged-hourly test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10227 tests need TimescaleDB.");

            foreach (var day in new[] { 0, 12, 100, 129 })
            {
                var first = D0.AddDays(day).AddHours(6).AddMinutes(30);
                await InsertRowAsync(connection, first, day + 1, ct, intervalN: day);
                await InsertRowAsync(connection, first.AddMinutes(10), day + 201, ct, intervalN: day, firstExecution: first);
            }

            await RefreshCorrectedAsync(connection, D0.AddDays(10), D0.AddDays(130), ct);
            await RefreshLegacyAsync(connection, D0.AddDays(-2), D0.AddDays(130), ct);

            /* The corrected hourly's retention drops everything older than day 50, which takes its first bucket (day 12, 06:00). The
               corrected daily keeps day 12, built from that bucket alone. */
            await RollAsync(connection, CorrectedHourly, D0.AddDays(50), ct);
            Assert.Equal(D0.AddDays(100).AddHours(6), await FloorAsync(connection, CorrectedHourly, ct));
            Assert.Equal(D0.AddDays(12), await FloorAsync(connection, CorrectedDaily, ct));

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);

            Assert.Equal(D0.AddDays(129), coverage.LastBucketOf(LegacyDaily));
            var wide = D0.AddDays(-10);
            Assert.Equal(D0.AddDays(13), coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, wide));

            var everyDay = (Start: D0.AddDays(-10), End: D0.AddDays(131));
            var stitched = coverage.StitchedRelationSql(LegacyDaily, "f", wide, RollupCoverage.StitchTier.Daily);
            Assert.Contains("UNION ALL", stitched, StringComparison.Ordinal);
            var stitchedRead = await ReadDaysAsync(connection, stitched, everyDay.Start, everyDay.End, ct);
            Assert.Equal(new[] { (0, 20m), (12, 20m), (100, 10m), (129, 10m) }, stitchedRead);
            Assert.Equal(stitchedRead.Count, stitchedRead.Select(r => r.Day).Distinct().Count());

            /* A window across the seam day reads that day once, from the legacy daily, whole. */
            var seam = (Start: D0.AddDays(11), End: D0.AddDays(14));
            var seamClause = coverage.StitchedRelationSql(LegacyDaily, "f", seam.Start, RollupCoverage.StitchTier.Daily);
            Assert.Contains("UNION ALL", seamClause, StringComparison.Ordinal);
            Assert.Equal(new[] { (12, 20m) }, await ReadDaysAsync(connection, seamClause, seam.Start, seam.End, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A legacy daily that ends before the corrected daily's first day (the legacy pair was refreshed through day 8 only, the corrected
    /// pair from day 12) hands that day to the corrected daily. The coverage probe measures the legacy daily's newest bucket for the
    /// Query Store pair, so the boundary stays at the corrected daily's floor: a boundary one day later would read day 12 from a legacy
    /// daily that lacks it, and the day would come back empty.
    /// </summary>
    [Fact]
    public async Task ALegacyDailyThatEndsBeforeTheCorrectedDaily_HandsItsFirstDayToTheCorrectedDaily()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10227 short-legacy test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10227 tests need TimescaleDB.");

            foreach (var day in new[] { 0, 12, 100, 129 })
            {
                var first = D0.AddDays(day).AddHours(6).AddMinutes(30);
                await InsertRowAsync(connection, first, day + 1, ct, intervalN: day);
                await InsertRowAsync(connection, first.AddMinutes(10), day + 201, ct, intervalN: day, firstExecution: first);
            }

            await RefreshCorrectedAsync(connection, D0.AddDays(10), D0.AddDays(130), ct);
            await RefreshLegacyAsync(connection, D0.AddDays(-2), D0.AddDays(8), ct);
            Assert.Equal(D0.AddDays(12).AddHours(6), await FloorAsync(connection, CorrectedHourly, ct));
            Assert.Equal(D0.AddDays(12), await FloorAsync(connection, CorrectedDaily, ct));

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);

            Assert.Equal(D0, coverage.LastBucketOf(LegacyDaily));
            var wide = D0.AddDays(-10);
            Assert.Equal(D0.AddDays(12), coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, wide));

            var stitched = coverage.StitchedRelationSql(LegacyDaily, "f", wide, RollupCoverage.StitchTier.Daily);
            var stitchedRead = await ReadDaysAsync(connection, stitched, D0.AddDays(-10), D0.AddDays(131), ct);
            Assert.Equal(new[] { (0, 20m), (12, 10m), (100, 10m), (129, 10m) }, stitchedRead);

            bodySucceeded = true;
        }
        finally
        {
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

            /* A read that works detaches it. */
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
