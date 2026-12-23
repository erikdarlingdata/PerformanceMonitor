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
using static Darling.Tests.LegacyQueryStoreHourlyFreezeTests;

namespace Darling.Tests;

/// <summary>
/// #10227, split out of <see cref="LegacyQueryStoreHourlyFreezeTests"/> by #10583 so the CI packer can put it on another leg: a pending
/// ANALYZE resumed by the next pass, the heal gate and the marker's cut, and how a frozen store heals or stays frozen. The fixed
/// anchor, the store each test arranges and the helpers are the parent class's.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every live test here goes through ScratchPostgres.CreateAsync,
   which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then works entirely inside it. */
public sealed class LegacyQueryStoreFreezeHealTests
{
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

            /* #10581: the first copy ran on this build, so its marker names the boundary day and the first heal pass writes nothing (it
               reads Done): the corrected daily is unchanged. */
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

            /* #10581: the first copy ran on this build, so the marker already names a boundary day and the heal's unconditional rewrite
               of an unnamed boundary day is not what writes day 15 below: the owed-day rewrite is under test. */
            Assert.NotNull((await MarkerAsync(connection, ct))!.BoundaryRewritten);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(1L, (await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(15), D0.AddDays(16), ct)).Rows);
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(16), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(16), ct));
        });

    /// <summary>
    /// #10581: the heal rewrites the boundary day an older build damaged, once, when the marker carries no boundary_done key (a marker
    /// an older build wrote). Day 15 is the boundary day (the source and the
    /// raw table lose their rows below day 15 05:00, so the heal reaches up to day 16), no day is missing from the corrected daily, and
    /// day 15 holds the legacy day's row count with smaller sums: neither the row-count compare nor a cut (none runs) finds it. One heal
    /// pass writes it back from the legacy daily and the marker names day 15. A second pass on the next UTC day, with the boundary
    /// where it was, rewrites nothing: day 15 is damaged again between the passes and the pass leaves it as it is.
    /// </summary>
    [Fact]
    public Task ABoundaryDayWithTheRowCountAndSmallerSums_IsRewrittenOnce_WhileTheBoundaryStays()
        => RunLiveAsync("boundary day with partial sums", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day15 = D0.AddDays(15);
            await InsertRowAsync(connection, day15.AddHours(2).AddMinutes(30), 30_015, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await ModelOlderBuildAsync(connection, day15.AddHours(5), damage: true, ct);
            var legacy15 = await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct);
            Assert.Equal(legacy15.Rows, (await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct)).Rows);
            Assert.NotEqual(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewritten);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);

            await DamageDay15Async(connection, day15, ct);
            var damaged = await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct));
            Assert.Equal(damaged, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
        });

    /// <summary>
    /// #10581: a frozen store whose marker has no boundary_done key does not take the done-today shortcut. An older build healed every
    /// pass, so a store that upgrades after 00:00Z has a heal check stamped for today, and the shortcut would skip the one-time rewrite
    /// until the next UTC day, when the boundary has usually moved. The store of
    /// <see cref="ABoundaryDayWithTheRowCountAndSmallerSums_IsRewrittenOnce_WhileTheBoundaryStays"/>, with the pass on the same UTC day as
    /// the heal check the marker already holds: the first pass writes day 15 from the legacy daily and names it in the marker, and the
    /// next pass that day (the key is there now) takes the shortcut and reads Done.
    /// </summary>
    [Fact]
    public Task AFrozenStoreWithNoBoundaryKey_RewritesItsBoundaryDay_OnTheDayItsHealCheckWasStamped()
        => RunLiveAsync("no boundary key, heal stamped today", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day15 = D0.AddDays(15);
            await InsertRowAsync(connection, day15.AddHours(2).AddMinutes(30), 30_015, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await ModelOlderBuildAsync(connection, day15.AddHours(5), damage: true, ct);

            var legacy15 = await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct);
            var damaged = await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct);
            Assert.Equal(legacy15.Rows, damaged.Rows);
            Assert.NotEqual(legacy15, damaged);
            var before = (await MarkerAsync(connection, ct))!;
            Assert.Null(before.BoundaryRewritten);
            Assert.Equal(Reached.Date, before.HealedDay);
            Assert.True(before.IsDone);
            Assert.Null(before.AnalyzeFrom);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
        });

    /// <summary>
    /// #10581: once the marker names a rewritten boundary day, a boundary day that moves is not rewritten from the legacy daily. The
    /// first pass rewrites day 15 (the marker carries no key) and the marker names it. The source and the raw table then lose their
    /// rows below day 16 05:00, so the boundary is day 16. Day 16's 06:30 interval is seen twice: the legacy daily counts its executions
    /// twice and the corrected daily once, with the same row count. The next pass leaves day 16's corrected rows as they are, where a
    /// rewrite on every move of the boundary would swap them for the legacy daily's double-counted totals (#10227's correction undone
    /// for each day that passes the boundary of a frozen store).
    /// </summary>
    [Fact]
    public Task AMovedBoundaryDay_KeepsItsCorrectedTotals_OnceTheMarkerNamesARewrittenDay()
        => RunLiveAsync("moved boundary day keeps corrected totals", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            await InsertRowAsync(connection, day16.AddHours(6).AddMinutes(45), 30_016, ct, intervalN: 1016, firstExecution: day16.AddHours(6).AddMinutes(30));
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(18), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(18), ct);
            var corrected16 = await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct);
            Assert.Equal(1L, corrected16.Rows);
            Assert.NotEqual(await DailyHashAsync(connection, LegacyDaily, day16, day16.AddDays(1), ct), corrected16);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await ModelOlderBuildAsync(connection, day15.AddHours(5), damage: false, ct);
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewritten);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);

            await DropSourceBelowAsync(connection, day16.AddHours(5), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct));
            Assert.Equal(corrected16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);
        });

    /// <summary>
    /// #10581: a store whose whole first copy ran on this build has no older-build cut to repair, so its first heal on the frozen store
    /// leaves an intact boundary day as it is. Day 15's 06:30 interval is seen twice (the legacy daily counts its executions twice, the
    /// corrected daily once, the same row count). The copy completes, the store freezes, the source and the raw table lose their rows
    /// below day 15 05:00, and the first heal pass must keep day 15's corrected rows. The completing commit names the marker's floor.
    /// </summary>
    [Fact]
    public Task AFirstCopyThatRanOnThisBuild_LeavesAnIntactBoundaryDay_OnItsFirstHeal()
        => RunLiveAsync("first copy on this build keeps boundary day", async (connection, ct) =>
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
            await DropSourceBelowAsync(connection, day15.AddHours(5), ct);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct);
            Assert.Equal(corrected15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
        });

    /// <summary>
    /// #10581: a frozen store with no boundary_done key and a legacy daily that has no row for the boundary day (day 15, a legacy gap)
    /// has nothing to rewrite that day from, so the first pass names it in the key and rewrites nothing. Retention then moves the
    /// boundary onto day 16, whose 06:30 interval is seen twice (the legacy daily counts its executions twice, the corrected daily
    /// once, the same row count). Day 16 keeps every key and every sum it held, where a key left null would have the one-time rewrite
    /// land on it and swap its rows for the legacy daily's. A later pass reads Done.
    /// </summary>
    [Fact]
    public Task AFrozenStoreWithNoKey_AndALegacyGapAtItsBoundaryDay_NamesTheKey_AndKeepsAMovedBoundaryDayIntact()
        => RunLiveAsync("legacy gap at the boundary day names the key", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            await InsertRowAsync(connection, day16.AddHours(6).AddMinutes(45), 30_016, ct, intervalN: 1016, firstExecution: day16.AddHours(6).AddMinutes(30));
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(18), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(18), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await DropLegacyDayAsync(connection, day15, ct);
            await ModelOlderBuildAsync(connection, day15.AddHours(5), damage: false, ct);
            var corrected15 = await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct);
            Assert.Equal(1L, corrected15.Rows);
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewritten);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);
            Assert.Equal(corrected15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));

            await DropSourceBelowAsync(connection, day16.AddHours(5), ct);
            var corrected16 = await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct);
            Assert.Equal(1L, corrected16.Rows);
            Assert.NotEqual(await DailyHashAsync(connection, LegacyDaily, day16, day16.AddDays(1), ct), corrected16);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct));
            Assert.Equal(corrected16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct));
        });

    /// <summary>
    /// #10581: a frozen store with no boundary_done key whose corrected daily holds a key on the boundary day that the legacy daily lacks
    /// (a legacy refresh that missed a key the source captured) does not have that day rewritten, since the rewrite deletes the whole
    /// day and puts back the legacy daily's rows only. Day 15 holds key A on both dailies and key B on the corrected daily alone, no day
    /// is missing and no rewrite is owed. The pass names the key and leaves day 15 with both keys and every value it held.
    /// </summary>
    [Fact]
    public Task AFrozenStoreWithNoKey_LeavesABoundaryDayAlone_WhenItHoldsAKeyTheLegacyDailyLacks()
        => RunLiveAsync("boundary day holds a corrected-only key", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day15 = D0.AddDays(15);
            await InsertRowAsync(connection, day15.AddHours(2).AddMinutes(30), 30_015, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await ModelOlderBuildAsync(connection, day15.AddHours(5), damage: false, ct);
            await AddCorrectedKeyAsync(connection, day15, ct);

            var legacy15 = await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct);
            var corrected15 = await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct);
            Assert.Equal(1L, legacy15.Rows);
            Assert.Equal(2L, corrected15.Rows);
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewritten);
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(corrected15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct));
            Assert.Equal(corrected15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
        });

    /// <summary>Adds a second key (another query hash) to the corrected daily's <paramref name="day"/>, copied from its first row.</summary>
    private static async Task AddCorrectedKeyAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct, string seed = "extra")
    {
        await using var add = new NpgsqlCommand(
            $"INSERT INTO {await MaterializationAsync(connection, CorrectedDaily, ct)} (server_id, server_name, database_name, module_name, query_hash, bucket, "
            + $"execution_count_sum, duration_us_weighted_sum, cpu_us_weighted_sum, max_duration_us_max, max_cpu_time_us_max, sample_count) SELECT m.server_id, m.server_name, m.database_name, m.module_name, md5('{seed}'), m.bucket, "
            + "m.execution_count_sum, m.duration_us_weighted_sum, m.cpu_us_weighted_sum, m.max_duration_us_max, m.max_cpu_time_us_max, m.sample_count "
            + $"FROM {await MaterializationAsync(connection, CorrectedDaily, ct)} AS m WHERE m.bucket = $1 LIMIT 1", connection);
        add.Parameters.AddWithValue(day);
        Assert.Equal(1, await add.ExecuteNonQueryAsync(ct));
    }

    /// <summary>
    /// #10581: a frozen, done store with no boundary_done key whose legacy daily is empty (a legacy hourly rebuilt with CASCADE) can
    /// never rewrite a boundary day, so the first pass writes the key (the marker's floor). Without it the full heal check, the day
    /// copy included, ran on every hourly pass for good. The second pass on the same UTC day takes the done shortcut: it writes
    /// nothing, so the marker row keeps the time the first pass left it.
    /// </summary>
    [Fact]
    public Task AFrozenStoreWithNoKey_AndAnEmptyLegacyDaily_NamesTheKey_AndTakesTheShortcutTheSameDay()
        => RunLiveAsync("empty legacy daily names the key", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await ModelOlderBuildAsync(connection, D0.AddDays(15).AddHours(5), damage: false, ct);
            await EmptyLegacyDailyAsync(connection, ct);
            var before = (await MarkerAsync(connection, ct))!;
            Assert.Null(before.BoundaryRewritten);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            var named = (await MarkerAsync(connection, ct))!;
            Assert.Equal(before.Floor, named.BoundaryRewritten);
            Assert.Equal(Reached.AddDays(1).Date, named.HealedDay);
            var writtenAt = await MarkerWrittenAtAsync(connection, ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(writtenAt, await MarkerWrittenAtAsync(connection, ct));
        });

    /// <summary>
    /// #10581: an unfrozen store names no key for either state. The legacy hourly still feeds the legacy daily there, so a day it lacks
    /// can still fill, and the key waits for the freeze. The store of
    /// <see cref="AFrozenStoreWithNoKey_AndALegacyGapAtItsBoundaryDay_NamesTheKey_AndKeepsAMovedBoundaryDayIntact"/> without its freeze, then the same
    /// with an empty legacy daily: the marker keeps no key.
    /// </summary>
    [Fact]
    public Task AnUnfrozenStoreWithNoKey_NamesNoKey_ForALegacyGapOrAnEmptyLegacyDaily()
        => RunLiveAsync("unfrozen store names no key", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day15 = D0.AddDays(15);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            await DropLegacyDayAsync(connection, day15, ct);
            await ModelOlderBuildAsync(connection, day15.AddHours(5), damage: false, ct);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct);
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewritten);

            await EmptyLegacyDailyAsync(connection, ct);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct);
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewritten);
        });

    /// <summary>
    /// #10581: the commit that names the boundary day clears the heal stamp, so a pass the budget stops after it does not let the next
    /// pass the same UTC day take the done shortcut. A frozen store with no key, a heal check stamped for today (an older build's, on
    /// the day the store upgrades), a damaged boundary day 15 and day 14 missing from the corrected daily. The first pass is allowed
    /// one batch: it commits day 15 first, names it in the key and stops. The second pass the same day must still fill day 14.
    /// </summary>
    [Fact]
    public Task ACommitThatNamesTheKey_ClearsTheHealStamp_SoTheNextPassTheSameDayFillsWhatTheStoppedPassLeft()
        => RunLiveAsync("naming commit clears the stamp", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day14 = D0.AddDays(14);
            var day15 = D0.AddDays(15);
            await InsertRowAsync(connection, day15.AddHours(2).AddMinutes(30), 30_015, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await ModelOlderBuildAsync(connection, day15.AddHours(5), damage: true, ct);
            await DropCorrectedDayAsync(connection, day14, ct);
            var legacy14 = await DailyHashAsync(connection, LegacyDaily, day14, day14.AddDays(1), ct);
            Assert.Equal(1L, legacy14.Rows);
            Assert.Equal(0L, (await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct)).Rows);
            var before = (await MarkerAsync(connection, ct))!;
            Assert.Null(before.BoundaryRewritten);
            Assert.Equal(Reached.Date, before.HealedDay);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);
            Assert.Equal(0L, (await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct)).Rows);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(legacy14, await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct));
        });

    /// <summary>
    /// #10581: the commit of a boundary day's last slice clears the heal stamp too, as <see cref="ACommitThatNamesTheKey_ClearsTheHealStamp_SoTheNextPassTheSameDayFillsWhatTheStoppedPassLeft"/>
    /// shows for a whole-day batch. The same store with a second server on day 15 and a marker that cuts a day in 2 slices: the
    /// first pass (one batch) commits day 15 in two slices, names it in the key and stops. The second pass the same day must still fill day 14.
    /// </summary>
    [Fact]
    public Task ALastSliceThatNamesTheKey_ClearsTheHealStamp_SoTheNextPassTheSameDayFillsWhatTheStoppedPassLeft()
        => RunLiveAsync("naming last slice clears the stamp", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day14 = D0.AddDays(14);
            var day15 = D0.AddDays(15);
            await InsertRowAsync(connection, day15.AddHours(2).AddMinutes(30), 30_015, ct);
            await InsertServerRowAsync(connection, day15.AddHours(6).AddMinutes(30), 30_101, ServerId - 1, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await ModelOlderBuildAsync(connection, day15.AddHours(5), damage: true, ct);
            await DropCorrectedDayAsync(connection, day14, ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);
            var legacy14 = await DailyHashAsync(connection, LegacyDaily, day14, day14.AddDays(1), ct);
            Assert.Equal(1L, legacy14.Rows);
            Assert.Equal(2L, (await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct)).Rows);
            var before = (await MarkerAsync(connection, ct))!;
            Assert.Null(before.BoundaryRewritten);
            Assert.Equal(Reached.Date, before.HealedDay);

            var commits = 0;
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, maxBatches: 1, beforeCommit: _ => commits++));
            Assert.Equal(2, commits);
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);
            Assert.Equal(0L, (await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct)).Rows);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(legacy14, await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct));
        });

    /// <summary>Deletes every day from the legacy daily's materialization: the legacy daily after its hourly was rebuilt with CASCADE.</summary>
    private static async Task EmptyLegacyDailyAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var empty = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, LegacyDaily, ct)}", connection);
        Assert.True(await empty.ExecuteNonQueryAsync(ct) > 0);
    }

    /// <summary>When the marker row was last written: a pass that takes the done shortcut writes nothing, so this stays as it was.</summary>
    private static async Task<object?> MarkerWrittenAtAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            "SELECT updated_at FROM collect.collector_state WHERE server_id = 0 AND collector_name = $1 AND state_key = $2", connection);
        read.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyOwner);
        read.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyKey);
        return await read.ExecuteScalarAsync(ct);
    }

    /// <summary>
    /// #10637: a frozen store as it stands when it upgrades from an older build whose heal cut every pass. That build's last cut
    /// refreshed the corrected daily over [the legacy daily's first day, the day its source floor rounds up to), which recomputed the
    /// day the source holds in part from what was left of it, and deleted the days below. A pass of this build with the boundary key
    /// present then refilled the days from the legacy daily, as a field store's did before the key existed. The key is stripped last,
    /// and the boundary day (the day before <paramref name="oldFloor"/> rounds up) is damaged when <paramref name="damage"/> is set:
    /// every key kept, smaller sums. The source and the raw table lose their rows below <paramref name="oldFloor"/> first. The refilling
    /// pass runs on the next UTC day, since a pass on the day of the heal stamp takes the done shortcut, and the stamp is put back
    /// after it.
    /// </summary>
    private static async Task ModelOlderBuildAsync(NpgsqlConnection connection, DateTime oldFloor, bool damage, CancellationToken ct)
    {
        await DropSourceBelowAsync(connection, oldFloor, ct);
        var legacyFirst = (await FloorAsync(connection, LegacyDaily, ct))!.Value;
        var upper = oldFloor.Date == oldFloor ? oldFloor : oldFloor.Date.AddDays(1);
        await RefreshAsync(connection, CorrectedDaily, legacyFirst, upper, ct);
        var stamped = (await MarkerAsync(connection, ct))!.HealedDay;
        await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);
        await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BoundaryRewritten = null, HealedDay = stamped }, ct);
        if (damage)
        {
            await DamageDay15Async(connection, upper.AddDays(-1), ct);
        }
    }

    /// <summary>
    /// #10637: retention drops the older boundary day's source part before the first heal pass of the build that upgrades the store. The
    /// older build's boundary day is day 15 (damaged: every key kept, smaller sums), the boundary after the drop is day 16 (one
    /// interval seen twice, so its corrected rows differ from the legacy daily's). The first pass must repair day 15 from the legacy
    /// daily and leave day 16's corrected rows as they are, where the rewrite of the current boundary day would swap them for the
    /// legacy sums, which count the twice-seen interval twice.
    /// </summary>
    [Fact]
    public Task ARetentionDropBeforeTheFirstHealPass_RepairsTheOlderBoundaryDay_AndKeepsTheNewOne()
        => RunLiveAsync("retention drop before the first heal pass", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            await InsertRowAsync(connection, day15.AddHours(2).AddMinutes(30), 30_015, ct);
            await InsertRowAsync(connection, day16.AddHours(6).AddMinutes(45), 30_016, ct, intervalN: 1016, firstExecution: day16.AddHours(6).AddMinutes(30));
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(18), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(18), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await ModelOlderBuildAsync(connection, day15.AddHours(5), damage: true, ct);

            var legacy15 = await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct);
            Assert.NotEqual(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            var corrected16 = await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct);
            Assert.Equal(1L, corrected16.Rows);
            Assert.NotEqual(await DailyHashAsync(connection, LegacyDaily, day16, day16.AddDays(1), ct), corrected16);
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewritten);

            await DropSourceBelowAsync(connection, day16.AddHours(5), ct);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct);

            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(corrected16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);
        });

    /// <summary>
    /// #10637: the older build's source floor sat at day 15 00:00, so its boundary day was day 14, which already matches the legacy
    /// daily (nothing damaged it). Retention then drops the source below day 16 05:00 before the first heal pass. The oldest pending
    /// invalidation starts at day 15 00:00, so the one-time day is day 14: the pass names day 14 in the marker and leaves days 15 and
    /// 16, each holding a twice-seen interval's corrected rows, as they are.
    /// </summary>
    [Fact]
    public Task ARetentionDropBeforeTheFirstHealPass_LeavesDays15And16Alone_WhenTheOlderFloorWasMidnight()
        => RunLiveAsync("retention drop with a midnight floor", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var day14 = D0.AddDays(14);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            await InsertRowAsync(connection, day15.AddMinutes(30), 30_014, ct);
            await InsertRowAsync(connection, day15.AddHours(6).AddMinutes(45), 30_015, ct, intervalN: 1015, firstExecution: day15.AddHours(6).AddMinutes(30));
            await InsertRowAsync(connection, day16.AddHours(6).AddMinutes(45), 30_016, ct, intervalN: 1016, firstExecution: day16.AddHours(6).AddMinutes(30));
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(18), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(18), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            await ModelOlderBuildAsync(connection, day15, damage: false, ct);

            var legacy14 = await DailyHashAsync(connection, LegacyDaily, day14, day15, ct);
            Assert.Equal(legacy14, await DailyHashAsync(connection, CorrectedDaily, day14, day15, ct));
            var corrected15 = await DailyHashAsync(connection, CorrectedDaily, day15, day16, ct);
            var corrected16 = await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct);
            Assert.NotEqual(await DailyHashAsync(connection, LegacyDaily, day16, day16.AddDays(1), ct), corrected16);
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewritten);

            await DropSourceBelowAsync(connection, day16.AddHours(5), ct);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct);

            Assert.Equal(legacy14, await DailyHashAsync(connection, CorrectedDaily, day14, day15, ct));
            Assert.Equal(corrected15, await DailyHashAsync(connection, CorrectedDaily, day15, day16, ct));
            Assert.Equal(corrected16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(day14, (await MarkerAsync(connection, ct))!.BoundaryRewritten);
        });

    /// <summary>Lowers the executions of the corrected daily's <paramref name="day"/> by one: the same rows with smaller sums.</summary>
    private static async Task DamageDay15Async(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var damage = new NpgsqlCommand(
            $"UPDATE {await MaterializationAsync(connection, CorrectedDaily, ct)} SET execution_count_sum = execution_count_sum - 1 WHERE bucket = $1", connection);
        damage.Parameters.AddWithValue(day);
        Assert.True(await damage.ExecuteNonQueryAsync(ct) > 0);
    }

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

            /* #10581: the marker already names day 15 as written from the legacy daily, so only the cut's own effect is under test. */
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BoundaryRewritten = day15 }, ct);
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

            /* #10581: the first copy ran on this build, so the marker already names a boundary day: the owed-day rewrite is under test,
               not the unconditional rewrite of an unnamed boundary day. */
            Assert.NotNull((await MarkerAsync(connection, ct))!.BoundaryRewritten);
            var calls = 0;
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                /* #10580: the pass stops at a one-server day it leaves to the long-batch step, on a whole copy: Done. */
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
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

            /* #10580: the budget stop is a one-server day's batch outrunning the budget, so the hourly pass leaves that batch to the
               long-batch step, which writes it on its own budget before the next hourly pass runs. */
            Assert.NotNull(owing.LongDay);
            await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached.AddDays(1), TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct);
            Assert.Null((await MarkerAsync(connection, ct))!.LongDay);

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
        NpgsqlConnection connection, string connectionString, CancellationToken ct, ILogger? logger = null, BreakableProxy? proxy = null, NpgsqlConnection? copy = null,
        bool endOldBackend = true)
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

        /* #10581: the first copy ran on this build, so the marker already names a boundary day and the passes of the tests that use this
           store are not the unconditional rewrite of an unnamed one. */
        Assert.NotNull((await MarkerAsync(connection, ct))!.BoundaryRewritten);
        await using (var holder = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString))
        {
            await holder.OpenAsync(ct);
            await using var hold = await holder.BeginTransactionAsync(ct);
            await using (var lockMat = new NpgsqlCommand($"LOCK TABLE {await MaterializationAsync(connection, CorrectedDaily, ct)} IN SHARE MODE", holder, hold))
            {
                await lockMat.ExecuteNonQueryAsync(ct);
            }

            /* #10953: with a proxy, the copy runs on <paramref name="copy"/> (a connection through that proxy) and the cancel breaks it. */
            var copyConnection = copy ?? connection;
            var pid = copyConnection.ProcessID;
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                var run = TimescaleSupport.RunQueryStoreDailyCopyStepAsync(copyConnection, logger, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct);
                Assert.True(await WaitUntilWaitsForALockAsync(connectionString, pid, run, ct), "the heal's cut never waited for the held lock");
                if (proxy is not null)
                {
                    await CancelAndBreakTheCopysConnectionAsync(proxy, holder, pid, copyBudget, run, ct, endOldBackend);
                }
                else
                {
                    copyBudget.Cancel();
                }

                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await run);
                if (proxy is not null && !endOldBackend)
                {
                    await TerminateBackendAsync(holder, pid, ct);
                }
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
    /// #10953: a budget cancel that breaks the copy's connection still records the failed pass. The test
    /// copy runs on a connection through a proxy that cuts it when the cancel reaches the cut waiting on a held lock, with the old
    /// backend still alive (<see cref="CancelAndBreakTheCopysConnectionAsync"/>, the stand-in for a server whose answer to the cancel
    /// arrives after the Cancellation Timeout), and the cut's old backend is then terminated from a second session so the old session
    /// lets go of the copy's advisory lock the way a backend that finally answers the cancel does, but only once the reopened session
    /// has tried the copy's lock and been refused (so the reopen's lock
    /// wait runs for certain, not only when it wins a race against the old backend's exit). The reopened session takes that lock,
    /// right after the reopen a second session cannot take it, the marker's batch stays at 30 days since no batch was under way (#12938), the failed pass is
    /// counted once and logged with the cause "budget", the caller's connection object is open on a new session and the lock is free
    /// again when the step returns (its holds and unlocks balance).
    /// </summary>
    [Fact]
    public Task ABudgetCancelThatBreaksTheConnection_StillRecordsTheFailedPass()
        => RunLiveAsync("budget cancel breaks the connection", async (connection, connectionString, ct) =>
        {
            await using var proxy = new BreakableProxy(connectionString);
            await using var copy = await proxy.OpenAsync(ct);
            var sessionBefore = copy.ProcessID;
            var probe = new LockProbeLogger(connectionString, copy, "could not run this pass: budget:");
            var (_, owing) = await OweIntactDay15Async(connection, connectionString, ct, probe.Log, proxy, copy);

            Assert.True(copy.State == System.Data.ConnectionState.Open, $"state {copy.State}: {probe.Log.Joined}");
            Assert.NotEqual(sessionBefore, copy.ProcessID);
            Assert.False(probe.SecondSessionGotTheLock, $"a second session took the copy's lock right after the reopen (null: the reopen never logged): {probe.Log.Joined}");
            Assert.True(await LockIsFreeAsync(connectionString, ct), "the copy's lock is still held after the step returned");
            Assert.Equal(TimescaleSupport.QueryStoreDailyCopyBatchDays, owing.BatchDays);
            Assert.Equal(1, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.True(probe.HeldAt("could not run this pass: budget:"), $"the new session did not hold the copy's lock when the failed pass was recorded (null: never logged): {probe.Log.Joined}");
            Assert.Contains("could not run this pass: budget:", probe.Log.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("Could not make the Query Store corrected daily copy's batch smaller", probe.Log.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("Could not record the Query Store corrected daily copy's pass", probe.Log.Joined, StringComparison.Ordinal);
        });

    /// <summary>
    /// #10953: a batch of two days that outruns the budget on a connection the cancel breaks is halved on the reopened connection, and the
    /// failed pass is counted once.
    /// </summary>
    [Fact]
    public Task ABatchOfSeveralDaysCutByTheBudget_IsHalved_AfterTheConnectionBroke()
        => RunLiveAsync("several-day batch halves after the reopen", async (connection, connectionString, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            await DropCorrectedDayAsync(connection, D0.AddDays(8), ct);
            await DropCorrectedDayAsync(connection, D0.AddDays(10), ct);

            await using var proxy = new BreakableProxy(connectionString);
            await using var copy = await proxy.OpenAsync(ct);
            var sessionBefore = copy.ProcessID;
            var probe = new LockProbeLogger(connectionString, copy, "could not run this pass: budget:");
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await CutTheStepOnAHeldLockAsync(connection, copy, proxy, connectionString, ct, probe.Log));

            Assert.NotEqual(sessionBefore, copy.ProcessID);
            Assert.Equal(TimescaleSupport.QueryStoreDailyCopyBatchDays / 2, (await MarkerAsync(connection, ct))!.BatchDays);
            Assert.Equal(1, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.True(await LockIsFreeAsync(connectionString, ct), "the copy's lock is still held after the step returned");
        });

    /// <summary>
    /// #10953: a one-day batch of a several-server day that outruns the budget on a connection the cancel breaks (the deferral path of
    /// #10580) still has its slices doubled. Day 10 (6 servers) is gone from a whole copy whose marker cuts a day in 2 slices, and the
    /// copy's first slice waits on a lock a second session holds. The budget cancel breaks the connection, and the old backend is ended
    /// only after the reopened session has tried the copy's lock and been refused, so the deferral's reopen has to wait for it. Without
    /// that wait the step-down saw an open connection, tried the lock once, found it held, and left the slices at 2 with no warning.
    /// The marker's slice count is 4 with its cursor at slice 0, the failed pass is counted once, right after the reopen a
    /// second session cannot take the lock, and the lock is free when the step returns.
    /// </summary>
    [Fact]
    public Task ASlicedOneDayBatchCutByTheBudget_DoublesItsSlices_WhenTheBrokenSessionLetsGoOfTheLockLate()
        => RunLiveAsync("sliced deferral reopen waits for the lock", async (connection, connectionString, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var day = D0.AddDays(10);
            await DropCorrectedDayAsync(connection, day, ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

            await using var proxy = new BreakableProxy(connectionString);
            await using var copy = await proxy.OpenAsync(ct);
            var sessionBefore = copy.ProcessID;
            var probe = new LockProbeLogger(connectionString, copy, "could not run this pass: budget:");
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await CutTheStepOnAHeldLockAsync(connection, copy, proxy, connectionString, ct, probe.Log));

            Assert.True(copy.State == System.Data.ConnectionState.Open, $"state {copy.State}: {probe.Log.Joined}");
            Assert.NotEqual(sessionBefore, copy.ProcessID);
            Assert.False(probe.SecondSessionGotTheLock, $"a second session took the copy's lock right after the reopen (null: the reopen never logged): {probe.Log.Joined}");
            Assert.True(await LockIsFreeAsync(connectionString, ct), "the copy's lock is still held after the step returned");
            var stepped = (await MarkerAsync(connection, ct))!;
            Assert.Equal(4, stepped.Slices);
            Assert.Equal(0, stepped.SliceNext);
            Assert.Equal(1, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.DoesNotContain("still held the copy's lock", probe.Log.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("Could not make the Query Store corrected daily copy's batch smaller", probe.Log.Joined, StringComparison.Ordinal);
        });

    /// <summary>
    /// #10953: the deferral's marker write runs under the copy's lock. Day 8 (one server) is gone from a whole copy at a 1-day batch,
    /// and its batch waits on a lock a second session holds until the budget cancel breaks the connection. The deferral reopens, takes
    /// the copy's lock on the new session (a second session cannot take it right after), and writes the day into the marker as the
    /// long day for the long-batch step. The lock is free when the step returns.
    /// </summary>
    [Fact]
    public Task AOneServerDayCutByTheBudget_IsMarkedLong_UnderTheCopysLock_AfterTheConnectionBroke()
        => RunLiveAsync("one-server deferral writes under the lock", async (connection, connectionString, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var day = D0.AddDays(8);
            await DropCorrectedDayAsync(connection, day, ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 1 }, ct);

            await using var proxy = new BreakableProxy(connectionString);
            await using var copy = await proxy.OpenAsync(ct);
            var sessionBefore = copy.ProcessID;
            var probe = new LockProbeLogger(connectionString, copy, "to the long-batch step");
            await CutTheStepOnAHeldLockAsync(connection, copy, proxy, connectionString, ct, probe.Log);

            Assert.True(copy.State == System.Data.ConnectionState.Open, $"state {copy.State}: {probe.Log.Joined}");
            Assert.NotEqual(sessionBefore, copy.ProcessID);
            Assert.False(probe.SecondSessionGotTheLock, $"a second session took the copy's lock right after the reopen (null: the reopen never logged): {probe.Log.Joined}");
            Assert.True(await LockIsFreeAsync(connectionString, ct), "the copy's lock is still held after the step returned");
            Assert.Equal(day, (await MarkerAsync(connection, ct))!.LongDay);
            Assert.True(probe.HeldAt("to the long-batch step"), $"the new session did not hold the copy's lock when the deferral's marker write ran (null: never logged): {probe.Log.Joined}");
            Assert.Equal(0, probe.Log.CountAtLevel(LogLevel.Warning));
        });

    /// <summary>
    /// #10953: a broken session that keeps the copy's lock past the reopen's wait leaves the copy with no lock and no writes. The
    /// store and the cut of <see cref="ABudgetCancelThatBreaksTheConnection_StillRecordsTheFailedPass"/>, but the
    /// old backend is never ended while the step runs. The reopen's lock wait runs out and logs one Warning that names the lock, the
    /// step-down writes nothing (the marker's batch stays at 30 days) and the failed pass is not counted.
    /// </summary>
    [Fact]
    public Task ABudgetCancelWhoseBrokenSessionKeepsTheCopysLock_LogsOnce_AndStepsNothingDown()
        => RunLiveAsync("budget cancel, the broken session keeps the lock", async (connection, connectionString, ct) =>
        {
            await using var proxy = new BreakableProxy(connectionString);
            await using var copy = await proxy.OpenAsync(ct);
            var probe = new LockProbeLogger(connectionString, copy, "could not run this pass: budget:");
            var (_, owing) = await OweIntactDay15Async(connection, connectionString, ct, probe.Log, proxy, copy, endOldBackend: false);

            Assert.Equal(1, probe.Log.Lines.Count(line => line.Contains("still held the copy's lock", StringComparison.Ordinal)));
            Assert.Equal(1, probe.Log.CountAtLevel(LogLevel.Warning));
            Assert.Equal(TimescaleSupport.QueryStoreDailyCopyBatchDays, owing.BatchDays);
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
        });

    /// <summary>
    /// #10953: the deferral's marker write of <see cref="AOneServerDayCutByTheBudget_IsMarkedLong_UnderTheCopysLock_AfterTheConnectionBroke"/>
    /// is skipped when the broken session keeps the copy's lock past the reopen's wait: the day is not marked long, and the wait logs one
    /// Warning that names the lock.
    /// </summary>
    [Fact]
    public Task AOneServerDayCutByTheBudget_IsNotMarkedLong_WhenTheBrokenSessionKeepsTheCopysLock()
        => RunLiveAsync("one-server deferral, the broken session keeps the lock", async (connection, connectionString, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            await DropCorrectedDayAsync(connection, D0.AddDays(8), ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 1 }, ct);

            await using var proxy = new BreakableProxy(connectionString);
            await using var copy = await proxy.OpenAsync(ct);
            var probe = new LockProbeLogger(connectionString, copy, "to the long-batch step");
            await CutTheStepOnAHeldLockAsync(connection, copy, proxy, connectionString, ct, probe.Log, endOldBackend: false);

            Assert.Equal(1, probe.Log.Lines.Count(line => line.Contains("still held the copy's lock", StringComparison.Ordinal)));
            Assert.Null(probe.HeldAt("to the long-batch step"));
            Assert.Null((await MarkerAsync(connection, ct))!.LongDay);
        });

    /// <summary>
    /// #10953: a step whose copy waits on a lock a second session holds on the corrected daily's materialization, cancelled by its
    /// budget while it waits. The copy's connection breaks (<see cref="CancelAndBreakTheCopysConnectionAsync"/>), the old backend is
    /// ended only after the reopened session has tried the copy's lock and been refused, and the step's outcome is returned.
    /// </summary>
    private static async Task<QueryStoreDailyCopyOutcome> CutTheStepOnAHeldLockAsync(
        NpgsqlConnection connection, NpgsqlConnection copy, BreakableProxy proxy, string connectionString, CancellationToken ct, ILogger logger,
        bool endOldBackend = true)
    {
        await using var holder = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        await holder.OpenAsync(ct);
        await using var hold = await holder.BeginTransactionAsync(ct);
        await using (var lockMat = new NpgsqlCommand($"LOCK TABLE {await MaterializationAsync(connection, CorrectedDaily, ct)} IN SHARE MODE", holder, hold))
        {
            await lockMat.ExecuteNonQueryAsync(ct);
        }

        var pid = copy.ProcessID;
        QueryStoreDailyCopyOutcome outcome;
        using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            var run = TimescaleSupport.RunQueryStoreDailyCopyStepAsync(copy, logger, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct);
            Assert.True(await WaitUntilWaitsForALockAsync(connectionString, pid, run, ct), "the copy's batch never waited for the held lock");
            await CancelAndBreakTheCopysConnectionAsync(proxy, holder, pid, copyBudget, run, ct, endOldBackend);
            outcome = await run;
            if (!endOldBackend)
            {
                await TerminateBackendAsync(holder, pid, ct);
            }
        }

        await hold.RollbackAsync(ct);
        return outcome;
    }

    /// <summary>
    /// #10953: cancels the copy's budget while its statement waits on a held lock, and breaks its connection the way a server whose
    /// answer to the cancel is late does, with the old backend still alive and still holding the copy's advisory lock. The proxy drops
    /// the server's bytes on the copy's connection (so the client never sees the cancel's answer), the cancel reaches the backend and
    /// stops its statement, and Npgsql breaks the connection when its Cancellation Timeout runs out. The old backend stays alive until
    /// <see cref="EndTheCopysOldBackendAsync"/> ends it.
    /// </summary>
    private static async Task CancelAndBreakTheCopysConnectionAsync(
        BreakableProxy proxy, NpgsqlConnection holder, int pid, CancellationTokenSource copyBudget, Task run, CancellationToken ct,
        bool endOldBackend = true)
    {
        proxy.DropServerBytes();
        copyBudget.Cancel();
        await TestWait.UntilAsync(
            async () =>
            {
                await using var waiting = new NpgsqlCommand("SELECT NOT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)", holder);
                waiting.Parameters.AddWithValue(pid);
                return await waiting.ExecuteScalarAsync(ct) is true;
            },
            "the cancel never stopped the copy's statement waiting on the held lock",
            TimeSpan.FromSeconds(60), ct);
        if (endOldBackend)
        {
            await EndTheCopysOldBackendAsync(holder, pid, run, ct);
        }
    }

    /// <summary>
    /// #10953: a TCP proxy between a test connection and the test database. <see cref="DropServerBytes"/> stops the database's answers
    /// reaching the client on the connections open at that moment (a connection opened later is untouched), so the client's connection
    /// breaks when its Cancellation Timeout runs out and the backend behind it stays alive (a backend waiting on a lock or idle does
    /// not notice a dead client), as it does when the server's answer to a cancel is slower than that timeout.
    /// </summary>
    private sealed class BreakableProxy : IAsyncDisposable
    {
        private readonly System.Net.Sockets.TcpListener _listener = new(System.Net.IPAddress.Loopback, 0);
        private readonly List<System.Net.Sockets.TcpClient> _clients = new();
        private readonly List<System.Net.Sockets.TcpClient> _upstreams = new();
        private readonly string _connectionString;
        private readonly List<System.Runtime.CompilerServices.StrongBox<bool>> _drops = new();

        public BreakableProxy(string connectionString)
        {
            _connectionString = connectionString;
            _listener.Start();
            _ = AcceptAsync();
        }

        /// <summary>A connection to the database through this proxy (Cancellation Timeout 1 s).</summary>
        public async Task<NpgsqlConnection> OpenAsync(CancellationToken ct)
        {
            var through = new NpgsqlConnectionStringBuilder(_connectionString)
            {
                Host = "127.0.0.1",
                Port = ((System.Net.IPEndPoint)_listener.LocalEndpoint).Port,
                Pooling = false,
                CancellationTimeout = 1000,
            };
            var connection = new NpgsqlConnection(through.ConnectionString);
            await connection.OpenAsync(ct);
            return connection;
        }

        public void DropServerBytes()
        {
            lock (_clients)
            {
                foreach (var drop in _drops)
                {
                    drop.Value = true;
                }
            }
        }

        private async Task AcceptAsync()
        {
            var target = new NpgsqlConnectionStringBuilder(_connectionString);
            while (true)
            {
                System.Net.Sockets.TcpClient client;
                try
                {
                    client = await _listener.AcceptTcpClientAsync();
                }
                catch (Exception)
                {
                    return;
                }

                var upstream = new System.Net.Sockets.TcpClient();
                await upstream.ConnectAsync(target.Host!, target.Port);
                var drop = new System.Runtime.CompilerServices.StrongBox<bool>(false);
                lock (_clients)
                {
                    _clients.Add(client);
                    _upstreams.Add(upstream);
                    _drops.Add(drop);
                }

                _ = PumpAsync(client, upstream, null);
                _ = PumpAsync(upstream, client, drop);
            }
        }

        private static async Task PumpAsync(System.Net.Sockets.TcpClient from, System.Net.Sockets.TcpClient to, System.Runtime.CompilerServices.StrongBox<bool>? drop)
        {
            var buffer = new byte[8192];
            try
            {
                var source = from.GetStream();
                var sink = to.GetStream();
                int read;
                while ((read = await source.ReadAsync(buffer)) > 0)
                {
                    if (drop is { Value: true })
                    {
                        continue;
                    }

                    await sink.WriteAsync(buffer.AsMemory(0, read));
                }
            }
            catch (Exception)
            {
                /* a severed or closed socket ends the pump */
            }
        }

        public ValueTask DisposeAsync()
        {
            _listener.Stop();
            lock (_clients)
            {
                foreach (var socket in _clients.Concat(_upstreams))
                {
                    socket.Close();
                }
            }

            return ValueTask.CompletedTask;
        }
    }

    /// <summary>
    /// #10953: ends the copy's old backend (<paramref name="pid"/>) from <paramref name="holder"/>, as the server ends it when a cancel it
    /// received is answered late, so the old session lets go of the copy's advisory lock. It first waits until the reopened session has
    /// tried the copy's lock (the old backend is alive and holds it, so that try fails and the reopen's lock wait is certain to run), or
    /// until the step has returned (a step that never tried fails its own asserts).
    /// </summary>
    private static async Task EndTheCopysOldBackendAsync(NpgsqlConnection holder, int pid, Task run, CancellationToken ct)
    {
        await TestWait.UntilAsync(
            async () =>
            {
                if (run.IsCompleted)
                {
                    return true;
                }

                /* The holder is inside a transaction, which caches pg_stat_activity after its first read: each poll starts a new snapshot. */
                await using (var fresh = new NpgsqlCommand("SELECT pg_stat_clear_snapshot()", holder))
                {
                    await fresh.ExecuteScalarAsync(ct);
                }

                await using var seen = new NpgsqlCommand(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND pid NOT IN ($1, pg_backend_pid()) "
                    + "AND query LIKE 'SELECT pg_try_advisory_lock%')",
                    holder);
                seen.Parameters.AddWithValue(pid);
                return await seen.ExecuteScalarAsync(ct) is true;
            },
            "the copy's reopened session never tried the copy's lock",
            TimeSpan.FromSeconds(60), ct);

        if (run.IsCompleted)
        {
            return;
        }

        await TerminateBackendAsync(holder, pid, ct);
    }

    private static async Task TerminateBackendAsync(NpgsqlConnection holder, int pid, CancellationToken ct)
    {
        await using var end = new NpgsqlCommand("SELECT pg_terminate_backend($1)", holder);
        end.Parameters.AddWithValue(pid);
        Assert.True((bool)(await end.ExecuteScalarAsync(ct))!);
    }

    /// <summary>True when a fresh session takes the copy's advisory lock at once (it releases it again).</summary>
    private static async Task<bool> LockIsFreeAsync(string connectionString, CancellationToken ct)
    {
        await using var second = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        await second.OpenAsync(ct);
        await using var probe = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", second);
        probe.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyLockKey);
        return await probe.ExecuteScalarAsync(ct) is true;
    }

    /// <summary>
    /// #10953: a logger that, when the copy logs that its reopened session holds the copy's lock, tries the same lock from a second
    /// session at that instant, in the logging call (the copy waits for it). <see cref="SecondSessionGotTheLock"/> is null until then.
    /// </summary>
    private sealed class LockProbeLogger
    {
        private readonly Dictionary<string, bool> _heldAt = new();

        /// <param name="connectionString">The test database.</param>
        /// <param name="copy">The copy's connection: a line that names a write (<see cref="HeldAt"/>) is checked against its backend.</param>
        /// <param name="writeLines">Fragments of the log lines the copy writes right after its writes, still under its lock.</param>
        public LockProbeLogger(string connectionString, NpgsqlConnection copy, params string[] writeLines)
        {
            Log = new CapturingTestLogger
            {
                OnLine = line =>
                {
                    using var second = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
                    foreach (var fragment in writeLines)
                    {
                        if (line.Contains(fragment, StringComparison.Ordinal))
                        {
                            /* The copy's backend at the write: a reopen opened a new one, so it is read at the line, not at the start. */
                            second.Open();
                            using var held = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND granted AND pid = $1)", second);
                            held.Parameters.AddWithValue(copy.ProcessID);
                            _heldAt[fragment] = held.ExecuteScalar() is true;
                        }
                    }

                    if (!line.Contains("holds the copy's lock again", StringComparison.Ordinal))
                    {
                        return;
                    }

                    if (second.State != System.Data.ConnectionState.Open)
                    {
                        second.Open();
                    }

                    using var probe = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", second);
                    probe.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyLockKey);
                    SecondSessionGotTheLock = probe.ExecuteScalar() is true;
                },
            };
        }

        public CapturingTestLogger Log { get; }

        public bool? SecondSessionGotTheLock { get; private set; }

        /// <summary>
        /// True when the copy's backend held an advisory lock (the copy's, the only one the copy takes) at the log line with
        /// <paramref name="fragment"/>, false when it did not, null when the line was never logged.
        /// </summary>
        public bool? HeldAt(string fragment) => _heldAt.TryGetValue(fragment, out var held) ? held : null;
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
            var (corrected15, owing) = await OweIntactDay15Async(connection, connectionString, ct);
            var day15 = D0.AddDays(15);

            /* #10581: the marker already names day 15 as written from the legacy daily, so the digest compare alone decides. */
            await WriteMarkerAsync(connection, owing with { BoundaryRewritten = day15 }, ct);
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
            /* #10581: the marker names day 15 as written from the legacy daily, so no pass rewrites it for being unnamed. */
            await WriteMarkerAsync(connection, owing with { BoundaryRewrite = null, BoundaryDigest = null, BoundaryMaterialization = null, BoundaryRewritten = day15 }, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), day15, ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), day15, ct));

            await WriteMarkerAsync(connection, owing with { BoundaryRewritten = day15 }, ct);
            var outcome = await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct);
            Assert.Equal(corrected15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, outcome);
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);
        });

    /// <summary>
    /// #10581: a pass that clears an owed boundary day with no rewrite (the digest is unchanged, so no cut changed it) still rewrites
    /// that day in the same pass when it holds fewer rows than the legacy day. The store of
    /// <see cref="AnIntactBoundaryDayACancelledCutOwes_IsClearedWithNoRewrite_WhenTheNextPassDoesNotCut"/>, with day 14 healed first so
    /// the next pass does not cut, and an extra key on the legacy daily's day 15 that the corrected day lacks. The pass clears the owed
    /// day on its digest and then writes day 15 from the legacy daily, so the two days hold the same rows after that one pass.
    /// </summary>
    [Fact]
    public Task AnOwedBoundaryDayClearedWithNoRewrite_IsStillRewritten_WhenItIsShortOfTheLegacyDay()
        => RunLiveAsync("cleared owed day that is short", async (connection, connectionString, ct) =>
        {
            var (_, owing) = await OweIntactDay15Async(connection, connectionString, ct);
            var day15 = D0.AddDays(15);
            await WriteMarkerAsync(connection, owing with { BoundaryRewrite = null, BoundaryDigest = null, BoundaryMaterialization = null, BoundaryRewritten = day15 }, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));

            await AddLegacyKeyAsync(connection, day15, ct);
            Assert.True(
                (await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct)).Rows
                > (await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct)).Rows);

            await WriteMarkerAsync(connection, owing with { BoundaryRewritten = day15 }, ct);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct);
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);
        });

    /// <summary>Adds a second key (another query hash) to the legacy daily's <paramref name="day"/>, copied from its first row.</summary>
    private static async Task AddLegacyKeyAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct, string seed = "extra")
    {
        var mat = await MaterializationAsync(connection, LegacyDaily, ct);
        await using var add = new NpgsqlCommand(
            $"CREATE TEMP TABLE legacy_extra ON COMMIT DROP AS SELECT * FROM {mat} WHERE bucket = $1 LIMIT 1", connection);
        await using var tx = await connection.BeginTransactionAsync(ct);
        add.Transaction = tx;
        add.Parameters.AddWithValue(day);
        await add.ExecuteNonQueryAsync(ct);
        await using (var change = new NpgsqlCommand($"UPDATE legacy_extra SET query_hash = md5('{seed}')", connection, tx))
        {
            await change.ExecuteNonQueryAsync(ct);
        }

        await using (var insert = new NpgsqlCommand($"INSERT INTO {mat} SELECT * FROM legacy_extra", connection, tx))
        {
            Assert.Equal(1, await insert.ExecuteNonQueryAsync(ct));
        }

        await tx.CommitAsync(ct);
    }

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
                /* #10580: the pass stops at a one-server day it leaves to the long-batch step, on a whole copy: Done. */
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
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

            /* #10580: the budget stop is a one-server day's batch outrunning the budget, so the hourly pass leaves that batch to the
               long-batch step, which writes it on its own budget before the next hourly pass runs. */
            Assert.NotNull((await MarkerAsync(connection, ct))!.LongDay);
            await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached.AddDays(1), TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct);
            Assert.Null((await MarkerAsync(connection, ct))!.LongDay);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day14, day14.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(15), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(15), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewrite);
        });

    /// <summary>
    /// A frozen, done store whose first copy ran on this build (so the marker names its boundary day): days 15 and 16 each hold one row
    /// whose 06:30 interval is seen twice (the legacy daily counts its executions twice, the corrected daily once), and the source and the
    /// raw table lost their rows below day 15 05:00, so day 15 is the boundary day and no day is missing (no cut runs).
    /// </summary>
    private static async Task FreezeWithBoundaryDay15Async(NpgsqlConnection connection, CancellationToken ct)
    {
        await SeedDeeperLegacyAsync(connection, ct);
        var day15 = D0.AddDays(15);
        var day16 = D0.AddDays(16);
        await InsertRowAsync(connection, day15.AddHours(6).AddMinutes(45), 30_015, ct, intervalN: 1015, firstExecution: day15.AddHours(6).AddMinutes(30));
        await InsertRowAsync(connection, day16.AddHours(6).AddMinutes(45), 30_016, ct, intervalN: 1016, firstExecution: day16.AddHours(6).AddMinutes(30));
        await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(18), ct);
        await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(18), ct);
        Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
        Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
        await DropSourceBelowAsync(connection, day15.AddHours(5), ct);
        Assert.NotNull((await MarkerAsync(connection, ct))!.BoundaryRewritten);
    }

    /// <summary>Deletes the corrected daily's row of <paramref name="day"/> whose query hash is md5(<paramref name="seed"/>) and returns how many it deleted.</summary>
    private static async Task<int> TakeCorrectedKeyAsync(NpgsqlConnection connection, DateTime day, string seed, CancellationToken ct)
    {
        await using var take = new NpgsqlCommand(
            $"DELETE FROM {await MaterializationAsync(connection, CorrectedDaily, ct)} WHERE bucket = $1 AND query_hash = md5('{seed}')", connection);
        take.Parameters.AddWithValue(day);
        return await take.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// #10581: the short-day rewrite deletes the boundary day and puts the legacy daily's rows back, so a key the corrected daily holds
    /// and the legacy daily lacks (a legacy refresh that missed a key the source captured) was deleted with nothing to put back. The
    /// legacy daily's day 15 holds keys A, B and D, the corrected daily's holds A and the corrected-only key C: it is short (2 rows
    /// against 3), so the pass rewrites it. The rewrite keeps C and makes A, B and D equal the legacy daily's.
    /// </summary>
    [Fact]
    public Task AShortBoundaryDay_KeepsAKeyTheLegacyDailyLacks_WhenItIsRewritten()
        => RunLiveAsync("short day keeps a corrected-only key", async (connection, ct) =>
        {
            await FreezeWithBoundaryDay15Async(connection, ct);
            var day15 = D0.AddDays(15);
            await AddLegacyKeyAsync(connection, day15, ct, "legacyB");
            await AddLegacyKeyAsync(connection, day15, ct, "legacyD");
            await AddCorrectedKeyAsync(connection, day15, ct, "onlyC");
            Assert.Equal(2L, (await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct)).Rows);
            Assert.Equal(3L, (await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct)).Rows);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));

            Assert.Equal(1, await TakeCorrectedKeyAsync(connection, day15, "onlyC", ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct),
                await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
        });

    /// <summary>
    /// #10580: a short boundary day (no cut ran, nothing owed) whose batch outruns the copy's budget is deferred to the long-batch step.
    /// Retention then moves the heal's edge past it (the source and raw table lose their rows below day 16 05:00) and no cut runs. The
    /// day holds a row, so the long step reads it as present and cleared it with no copy, and it stayed short for good. The deferral
    /// now owes the day its rewrite, so the long step still writes it, from the legacy daily's keys A, B and D, and keeps the
    /// corrected-only key C. Day 16, the new boundary day, is left as it is.
    /// </summary>
    [Fact]
    public Task AShortBoundaryDayDeferredToTheLongStep_IsStillRewritten_WhenTheEdgeMovesPastIt()
        => RunLiveAsync("deferred short day rewritten after the edge moves", async (connection, ct) =>
        {
            await FreezeWithBoundaryDay15Async(connection, ct);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            await AddLegacyKeyAsync(connection, day15, ct, "legacyB");
            await AddLegacyKeyAsync(connection, day15, ct, "legacyD");
            await AddCorrectedKeyAsync(connection, day15, ct, "onlyC");
            var corrected16 = await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct);
            Assert.Equal(2L, (await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct)).Rows);
            Assert.Equal(3L, (await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct)).Rows);

            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: _ => copyBudget.Cancel());
            }

            var deferred = (await MarkerAsync(connection, ct))!;
            Assert.Equal(day15, deferred.LongDay);
            Assert.Equal(day15, deferred.BoundaryRewrite);
            Assert.Equal(2L, (await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct)).Rows);

            await DropSourceBelowAsync(connection, day16.AddHours(5), ct);
            await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached.AddDays(2), TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct);

            var after = (await MarkerAsync(connection, ct))!;
            Assert.Null(after.LongDay);
            Assert.Null(after.BoundaryRewrite);
            Assert.Equal(1, await TakeCorrectedKeyAsync(connection, day15, "onlyC", ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct),
                await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(corrected16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
        });

    /// <summary>
    /// #10692: the heal cut keeps a day that holds a key the legacy daily lacks, not only a day the legacy daily has no row on. Day 13
    /// (F) is gone from the corrected daily, so the cut runs. Day 14 is a mixed day below the heal's upper edge: its legacy key is in
    /// both dailies and a second key, onlyC, only in the corrected daily. The source lost its rows below day 15 05:00, so a cut that
    /// refreshed day 14 would recompute it from nothing and delete onlyC, and the heal only copies the legacy daily's keys back. The
    /// pass keeps onlyC with its values unchanged, and the legacy daily's key on day 14 and the day 13 the heal copied are intact.
    /// </summary>
    [Fact]
    public Task TheCut_KeepsAMixedDay_ThatHoldsAKeyTheLegacyDailyLacks()
        => RunLiveAsync("cut keeps a mixed day", async (connection, ct) =>
        {
            await FreezeWithBoundaryDay15Async(connection, ct);
            var day13 = D0.AddDays(13);
            var day14 = D0.AddDays(14);
            await AddCorrectedKeyAsync(connection, day14, ct, "onlyC");
            Assert.Equal(2L, (await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct)).Rows);
            Assert.Equal(1L, (await DailyHashAsync(connection, LegacyDaily, day14, day14.AddDays(1), ct)).Rows);
            var legacy13 = await DailyHashAsync(connection, LegacyDaily, day13, day14, ct);
            var onlyC = await CorrectedKeyValuesAsync(connection, day14, "onlyC", ct);
            Assert.NotNull(onlyC);
            await DropCorrectedDayAsync(connection, day13, ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));

            Assert.Equal(onlyC, await CorrectedKeyValuesAsync(connection, day14, "onlyC", ct));
            Assert.Equal(legacy13, await DailyHashAsync(connection, CorrectedDaily, day13, day14, ct));
            Assert.Equal(1, await TakeCorrectedKeyAsync(connection, day14, "onlyC", ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, day14, day14.AddDays(1), ct),
                await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct));
        });

    /// <summary>
    /// #12895: a pass whose cap is spent stops in the check for corrected-only days. It cuts nothing and heals nothing, counts no
    /// failed pass and saves where it stopped, and the next pass finishes and heals the missing day.
    /// </summary>
    [Fact]
    public Task AHealWhoseCapIsSpent_StopsInTheCheck_CutsNothing_AndTheNextPassFinishes()
        => RunLiveAsync("check stops on the cap", async (connection, ct) =>
        {
            await FreezeWithBoundaryDay15Async(connection, ct);
            var day13 = D0.AddDays(13);
            var legacy13 = await DailyHashAsync(connection, LegacyDaily, day13, day13.AddDays(1), ct);
            await DropCorrectedDayAsync(connection, day13, ct);
            var below = await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-60), D0.AddDays(15), ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached.AddDays(1), ct, capSpent: () => true));

            Assert.Equal(below, await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-60), D0.AddDays(15), ct));
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.NotNull(await CheckProgressAsync(connection, ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));

            Assert.Equal(legacy13, await DailyHashAsync(connection, CorrectedDaily, day13, day13.AddDays(1), ct));

            /* No day is missing the day after, so nothing is left to keep the progress for. */
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct);
            Assert.Null(await CheckProgressAsync(connection, ct));
        });

    /// <summary>
    /// #12895: the budget runs out after the check has saved its first day. The days saved so far are progress, so the pass stops like
    /// one whose cap is spent: no failed pass, a connection that still works, and a next pass that goes on from the second day.
    /// </summary>
    [Fact]
    public Task AHealWhoseBudgetRunsOut_AfterASavedDay_KeepsTheDay_AndCountsNoFailedPass()
        => RunLiveAsync("check stops on the budget", async (connection, ct) =>
        {
            await FreezeWithBoundaryDay15Async(connection, ct);
            var first = D0.AddDays(-60);
            await DropCorrectedDayAsync(connection, D0.AddDays(13), ct);
            var below = await DailyHashAsync(connection, CorrectedDaily, first, D0.AddDays(15), ct);

            /* The cap is asked once a day is saved, so this cancel lands between the first day and the second. */
            using (var budget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, null, Reached.AddDays(1), budget.Token, passToken: ct, capSpent: () =>
                    {
                        budget.Cancel();
                        return false;
                    }));
            }

            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.Equal(below, await DailyHashAsync(connection, CorrectedDaily, first, D0.AddDays(15), ct));
            var saved = (await CheckProgressAsync(connection, ct))!;
            Assert.Equal(WithField(saved, "next", $"{first.AddDays(1):yyyy-MM-dd}"), saved);

            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached.AddDays(1), ct, capSpent: () => true));

            Assert.Equal(WithField(saved, "next", $"{first.AddDays(2):yyyy-MM-dd}"), await CheckProgressAsync(connection, ct));
        });

    /// <summary>
    /// #12895: with two days missing and one day a batch, the pass after the first healed day goes on from the saved check. A check
    /// that started over would stop on the cap again and leave the second day missing.
    /// </summary>
    [Fact]
    public Task ThePassAfterAHealedBatch_DoesNotStartTheCheckOver()
        => RunLiveAsync("check kept after a heal", async (connection, ct) =>
        {
            await FreezeWithBoundaryDay15Async(connection, ct);
            var day13 = D0.AddDays(13);
            var legacy = await DailyHashAsync(connection, LegacyDaily, day13, day13.AddDays(2), ct);
            await DropCorrectedDayAsync(connection, day13, ct);
            await DropCorrectedDayAsync(connection, day13.AddDays(1), ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1 }, ct);

            var committed = false;
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached.AddDays(1), ct, capSpent: () => committed, beforeCommit: _ => committed = true));
            Assert.NotEqual(legacy, await DailyHashAsync(connection, CorrectedDaily, day13, day13.AddDays(2), ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached.AddDays(1), ct, capSpent: () => true));

            Assert.Equal(legacy, await DailyHashAsync(connection, CorrectedDaily, day13, day13.AddDays(2), ct));
        });

    /// <summary>#12895: a day found by a pass that stopped is kept by the cut a later pass runs.</summary>
    [Fact]
    public Task ADayFoundByAStoppedPass_IsKeptByTheCutOfTheNextPass()
        => RunLiveAsync("found day survives a stop", async (connection, ct) =>
        {
            await FreezeWithBoundaryDay15Async(connection, ct);
            var first = D0.AddDays(-60);
            await AddCorrectedKeyAsync(connection, first, ct, "onlyC");
            var onlyC = await CorrectedKeyValuesAsync(connection, first, "onlyC", ct);
            await DropCorrectedDayAsync(connection, D0.AddDays(13), ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached.AddDays(1), ct, capSpent: () => true));
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));

            Assert.Equal(onlyC, await CorrectedKeyValuesAsync(connection, first, "onlyC", ct));
        });

    /// <summary>
    /// #12895: progress saved against another materialization is not used. It says every day below 15 was checked and holds nothing,
    /// so a pass that used it would cut day 14 and delete the key only the corrected daily holds there.
    /// </summary>
    [Fact]
    public Task ProgressFromAnotherMaterialization_IsNotUsed()
        => RunLiveAsync("stale progress not used", async (connection, ct) =>
        {
            await FreezeWithBoundaryDay15Async(connection, ct);
            var day14 = D0.AddDays(14);
            await AddCorrectedKeyAsync(connection, day14, ct, "onlyC");
            var onlyC = await CorrectedKeyValuesAsync(connection, day14, "onlyC", ct);
            await DropCorrectedDayAsync(connection, D0.AddDays(13), ct);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, capSpent: () => true);
            var saved = (await CheckProgressAsync(connection, ct))!;
            await WriteCheckProgressAsync(connection, WithField(WithField(saved, "mat", "another"), "next", $"{D0.AddDays(15):yyyy-MM-dd}"), ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));

            Assert.Equal(onlyC, await CorrectedKeyValuesAsync(connection, day14, "onlyC", ct));
        });

    /// <summary>
    /// #12895: the source floor can fall below the saved next day (the backfill writes backdated rows). The days from the floor up can
    /// gain a key while it stands lower, so the saved row goes down to the floor and a later pass checks those days again.
    /// </summary>
    [Fact]
    public Task AFloorBelowTheSavedNextDay_LowersTheSavedDay()
        => RunLiveAsync("floor below the saved day", async (connection, ct) =>
        {
            await FreezeWithBoundaryDay15Async(connection, ct);
            await DropCorrectedDayAsync(connection, D0.AddDays(13), ct);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, capSpent: () => true);
            var saved = (await CheckProgressAsync(connection, ct))!;
            await WriteCheckProgressAsync(connection, WithField(saved, "next", $"{D0.AddDays(17):yyyy-MM-dd}"), ct);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, capSpent: () => true);

            Assert.Equal(WithField(saved, "next", $"{D0.AddDays(15):yyyy-MM-dd}"), await CheckProgressAsync(connection, ct));
        });

    /// <summary>#12895: a slice refresh of the corrected daily that reaches a checked day can add a key there, so it drops the saved
    /// progress. One that starts past the checked days leaves it, or the hole walk would restart the check every time.</summary>
    [Fact]
    public Task ASliceRefresh_DropsTheCheckProgress_OnlyWhenItReachesACheckedDay()
        => RunLiveAsync("slice refresh drops progress", async (connection, ct) =>
        {
            await FreezeWithBoundaryDay15Async(connection, ct);
            await DropCorrectedDayAsync(connection, D0.AddDays(13), ct);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, capSpent: () => true);
            var saved = (await CheckProgressAsync(connection, ct))!;

            /* A clock at the test data keeps retention's droppable chunk, which raises the refresh floor, off these days (#10830). */
            async Task RefreshDays16And17()
            {
                var run = await RollupBackfill.RunSliceResultAtAsync(
                    connection, CorrectedDaily, D0.AddDays(16), D0.AddDays(18), new RefreshDisclosure(_ => { }), D0.AddDays(16), ct);
                Assert.Null(run.SkippedBelowFloor);
                Assert.Equal(D0.AddDays(16), run.RefreshedFrom);
            }

            await RefreshDays16And17();
            Assert.Equal(saved, await CheckProgressAsync(connection, ct));

            await WriteCheckProgressAsync(connection, WithField(saved, "next", $"{D0.AddDays(17):yyyy-MM-dd}"), ct);
            await RefreshDays16And17();

            Assert.Null(await CheckProgressAsync(connection, ct));
        });

    /* The key is written out so these tests also build against a copy that keeps no progress (#12895). */
    private const string CheckKey = "qs_corrected_daily_copy_check";

    private static async Task<string?> CheckProgressAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(TimescaleSupport.ReadQueryStoreDailyCopyStateSql, connection);
        read.Parameters.AddWithValue(CheckKey);
        return await read.ExecuteScalarAsync(ct) as string;
    }

    private static async Task WriteCheckProgressAsync(NpgsqlConnection connection, string progress, CancellationToken ct)
    {
        await using var write = new NpgsqlCommand(TimescaleSupport.UpsertQueryStoreDailyCopyStateSql, connection);
        write.Parameters.AddWithValue(CheckKey);
        write.Parameters.AddWithValue(progress);
        await write.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The saved row <paramref name="progress"/> with its field <paramref name="name"/> set to <paramref name="value"/>.</summary>
    private static string WithField(string progress, string name, string value)
    {
        var fields = progress.Split(';');
        var at = Array.FindIndex(fields, f => f.StartsWith(name + "=", StringComparison.Ordinal));
        Assert.True(at >= 0, progress);
        fields[at] = $"{name}={value}";
        return string.Join(';', fields);
    }

    /// <summary>
    /// #10692: the corrected-only days read compares the key as row text (the comparison the #10581 delete makes) so the anti join can
    /// hash. A NULL module name on both sides is the same key, so a day whose keys all match is not a corrected-only day. A NULL on one
    /// side against an empty string on the other is two keys, so the day is one.
    /// </summary>
    [Fact]
    public Task TheCorrectedOnlyDaysRead_MatchesANullModuleNameOnBothSides_AndNotANullAgainstAnEmptyString()
        => RunLiveAsync("corrected-only days read, null key", async (connection, ct) =>
        {
            await FreezeWithBoundaryDay15Async(connection, ct);
            var day14 = D0.AddDays(14);
            var corrected = await MaterializationAsync(connection, CorrectedDaily, ct);
            var legacy = await MaterializationAsync(connection, LegacyDaily, ct);
            Assert.Empty(await TimescaleSupport.QueryStoreDailyCopyCorrectedOnlyDaysAsync(connection, corrected, day14, day14.AddDays(1), ct));

            await SetModuleNameAsync(connection, corrected, day14, "NULL", ct);
            await SetModuleNameAsync(connection, legacy, day14, "NULL", ct);
            Assert.Empty(await TimescaleSupport.QueryStoreDailyCopyCorrectedOnlyDaysAsync(connection, corrected, day14, day14.AddDays(1), ct));

            await SetModuleNameAsync(connection, legacy, day14, "''", ct);
            Assert.Equal(new[] { day14 }, await TimescaleSupport.QueryStoreDailyCopyCorrectedOnlyDaysAsync(connection, corrected, day14, day14.AddDays(1), ct));
        });

    private static async Task SetModuleNameAsync(NpgsqlConnection connection, string relation, DateTime day, string literal, CancellationToken ct)
    {
        await using var set = new NpgsqlCommand($"UPDATE {relation} SET module_name = {literal} WHERE bucket = $1", connection);
        set.Parameters.AddWithValue(day);
        Assert.True(await set.ExecuteNonQueryAsync(ct) > 0);
    }

    /// <summary>The columns of the corrected daily's row of <paramref name="day"/> whose query hash is md5(<paramref name="seed"/>), as one string, or null for no such row.</summary>
    private static async Task<string?> CorrectedKeyValuesAsync(NpgsqlConnection connection, DateTime day, string seed, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            "SELECT concat_ws('|', f.server_id, f.server_name, f.database_name, f.module_name, f.query_hash, f.bucket, f.execution_count_sum, f.duration_us_weighted_sum, "
            + $"f.cpu_us_weighted_sum, f.max_duration_us_max, f.max_cpu_time_us_max, f.sample_count) FROM collect.{CorrectedDaily} AS f WHERE f.bucket = $1 AND f.query_hash = md5('{seed}')",
            connection);
        read.Parameters.AddWithValue(day);
        return await read.ExecuteScalarAsync(ct) as string;
    }

    /// <summary>Deletes the day <paramref name="day"/> from the legacy daily's materialization, a day the legacy daily never got.</summary>

    private static async Task DropLegacyDayAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var drop = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, LegacyDaily, ct)} WHERE bucket = $1", connection);
        drop.Parameters.AddWithValue(day);
        Assert.True(await drop.ExecuteNonQueryAsync(ct) > 0);
    }

    /// <summary>
    /// #10637: the older build's store of <see cref="ARetentionDropBeforeTheFirstHealPass_RepairsTheOlderBoundaryDay_AndKeepsTheNewOne"/>:
    /// the older boundary day is day 15 (damaged), day 16 holds one interval seen twice (its corrected rows differ from the legacy
    /// daily's), the marker has no key. Answers the hashes of the legacy day 15, the damaged day 15 and the corrected day 16.
    /// </summary>
    private static async Task<((long Rows, string Hash) Legacy15, (long Rows, string Hash) Damaged15, (long Rows, string Hash) Corrected16)> OlderBuildWithATwiceSeenDay16Async(
        NpgsqlConnection connection, CancellationToken ct, int? chunkDays = null, int[]? extraTwiceSeenDays = null, int[]? earlyRowDays = null)
    {
        if (chunkDays is int days)
        {
            /* A wider chunk interval for the interval hourly's materialization, set before any chunk exists (it applies to new chunks only). */
            await using var width = new NpgsqlCommand($"SELECT set_chunk_time_interval('{await MaterializationAsync(connection, IntervalHourly, ct)}'::regclass, make_interval(days => $1))", connection);
            width.Parameters.AddWithValue(days);
            await width.ExecuteNonQueryAsync(ct);
        }

        foreach (var extra in extraTwiceSeenDays ?? [])
        {
            /* The seed holds the day's 06:30 interval once: a second snapshot of it makes the legacy daily count it twice. */
            await InsertRowAsync(connection, D0.AddDays(extra).AddHours(6).AddMinutes(45), 30_000 + extra, ct, intervalN: 1000 + extra, firstExecution: D0.AddDays(extra).AddHours(6).AddMinutes(30));
        }

        await SeedDeeperLegacyAsync(connection, ct);
        var day15 = D0.AddDays(15);
        var day16 = D0.AddDays(16);
        await InsertRowAsync(connection, day15.AddHours(2).AddMinutes(30), 30_015, ct);
        await InsertRowAsync(connection, day16.AddHours(6).AddMinutes(45), 30_016, ct, intervalN: 1016, firstExecution: day16.AddHours(6).AddMinutes(30));

        /* #10637: a day with a row before the hour retention will cut at, so a cut that recomputes it from the partial source loses that row. */
        foreach (var early in earlyRowDays ?? [])
        {
            await InsertRowAsync(connection, D0.AddDays(early).AddHours(2).AddMinutes(30), 31_000 + early, ct);
        }

        var refreshTo = D0.AddDays(earlyRowDays is { Length: > 0 } ? Math.Max(18, earlyRowDays.Max() + 2) : 18);
        await RefreshLegacyAsync(connection, D0.AddDays(14), refreshTo, ct);
        await RefreshCorrectedAsync(connection, D0.AddDays(14), refreshTo, ct);
        Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
        Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
        await ModelOlderBuildAsync(connection, day15.AddHours(5), damage: true, ct);

        var legacy15 = await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct);
        var damaged15 = await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct);
        Assert.NotEqual(legacy15, damaged15);
        var corrected16 = await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct);
        Assert.Equal(1L, corrected16.Rows);
        Assert.NotEqual(await DailyHashAsync(connection, LegacyDaily, day16, day16.AddDays(1), ct), corrected16);
        Assert.Null((await MarkerAsync(connection, ct))!.BoundaryRewritten);
        return (legacy15, damaged15, corrected16);
    }

    /// <summary>The pending invalidations for the corrected daily, both logs, as text (a probe for the failure message): where each
    /// sits and the range it names. An entry open at an end reads as a number.</summary>
    private static async Task<string> PendingInvalidationsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand($@"
SELECT coalesce(string_agg(src || ' ' || CASE WHEN lo BETWEEN 0 AND 4000000000000000 THEN to_char(to_timestamp(lo / 1000000.0) AT TIME ZONE 'UTC', 'MM-DD HH24:MI') ELSE lo::text END
       || ' .. ' || CASE WHEN hi BETWEEN 0 AND 4000000000000000 THEN to_char(to_timestamp(hi / 1000000.0) AT TIME ZONE 'UTC', 'MM-DD HH24:MI') ELSE hi::text END, '; ' ORDER BY lo), 'none')
FROM (SELECT 'mat' AS src, g.lowest_modified_value AS lo, g.greatest_modified_value AS hi
      FROM _timescaledb_catalog.continuous_aggs_materialization_invalidation_log AS g
      JOIN _timescaledb_catalog.continuous_agg AS k ON g.materialization_id = k.mat_hypertable_id
      WHERE k.user_view_schema = 'collect' AND k.user_view_name = '{CorrectedDaily}'
      UNION ALL
      SELECT 'hyper', g.lowest_modified_value, g.greatest_modified_value
      FROM _timescaledb_catalog.continuous_aggs_hypertable_invalidation_log AS g
      JOIN _timescaledb_catalog.continuous_agg AS k ON g.hypertable_id = k.raw_hypertable_id
      WHERE k.user_view_schema = 'collect' AND k.user_view_name = '{CorrectedDaily}') AS x", connection);
        return (string)(await read.ExecuteScalarAsync(ct))!;
    }

    /// <summary>
    /// #10637 (the deferred one-time day): the one-time day outruns the hourly pass's copy budget, so the pass leaves it to the long-batch
    /// step with the day owed. The commit of the long-batch step must name that day in the marker. Naming the current boundary day
    /// (day 16) instead leaves the key unset, and every later pass rewrites a day again.
    /// </summary>
    [Fact]
    public Task ADeferredOneTimeDay_IsNamedByTheCommitThatWritesIt_AndIsNotRewrittenAgain()
        => RunLiveAsync("deferred one-time day", async (connection, ct) =>
        {
            var (legacy15, _, corrected16) = await OlderBuildWithATwiceSeenDay16Async(connection, ct);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            await DropSourceBelowAsync(connection, day16.AddHours(5), ct);

            var calls = 0;
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: _ =>
                    {
                        if (++calls == 1)
                        {
                            copyBudget.Cancel();
                        }
                    }));
            }

            var deferred = (await MarkerAsync(connection, ct))!;
            Assert.Equal(day15, deferred.LongDay);
            Assert.Equal(day15, deferred.BoundaryRewrite);
            Assert.Null(deferred.BoundaryRewritten);

            await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached.AddDays(1), TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct);
            var written = (await MarkerAsync(connection, ct))!;
            Assert.Null(written.LongDay);
            Assert.Null(written.BoundaryRewrite);
            Assert.Equal(day15, written.BoundaryRewritten);
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct));
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(corrected16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);
        });

    /// <summary>
    /// #10637 (day-start rounding): an hourly refresh of a sibling aggregate between the drop and the first pass moves the invalidation
    /// into the corrected daily's own log, where its start is rounded down to the day. A rounded start at day 15 00:00 reads the same
    /// whether the older floor was day 15 at midnight (day 15 intact, boundary day 14) or later that day (boundary day 15), so the day
    /// is chosen to be safe for both: day 14, which holds legacy rows. Day 15 keeps its damage (the logs cannot name it without a
    /// stored record) and day 16 keeps its corrected rows, where a day above the older boundary rewritten from the legacy daily
    /// would count its twice-seen interval twice.
    /// </summary>
    [Fact]
    public Task AnHourlyRefreshAfterTheDrop_NeverAimsTheRewriteAboveTheOlderBoundaryDay()
        => RunLiveAsync("hourly refresh after the drop", async (connection, ct) =>
        {
            var (_, damaged15, corrected16) = await OlderBuildWithATwiceSeenDay16Async(connection, ct);
            var day14 = D0.AddDays(14);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            var legacy14 = await DailyHashAsync(connection, LegacyDaily, day14, day15, ct);
            Assert.Equal(legacy14, await DailyHashAsync(connection, CorrectedDaily, day14, day15, ct));
            await DropSourceBelowAsync(connection, day16.AddHours(5), ct);

            /* The refresh the hourly policy runs on the corrected hourly, over a window far above the dropped range. */
            await RefreshAsync(connection, CorrectedHourly, D0.AddDays(125), D0.AddDays(130), ct);
            var pending = await PendingInvalidationsAsync(connection, ct);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct);

            Assert.True(
                damaged15 == await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct),
                $"day 15 was rewritten, pending: {pending}");
            Assert.Equal(corrected16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(legacy14, await DailyHashAsync(connection, CorrectedDaily, day14, day15, ct));
            Assert.True((await MarkerAsync(connection, ct))!.BoundaryRewritten <= day14, $"pending: {pending}");
        });

    /// <summary>
    /// #10637 (a cut on the first pass): the first pass after the upgrade both cuts (day 14 is missing from the corrected daily, so
    /// the heal has a day to refill) and meets a moved boundary. The cut consumes the pending invalidation, so the one-time day is read
    /// before it. Day 15 (the older boundary day) is repaired and day 16, the current boundary day, keeps its corrected rows, where
    /// a rewrite of the current boundary day would count its twice-seen interval twice.
    /// </summary>
    [Fact]
    public Task AFirstPassThatCutsAndMeetsAMovedBoundary_RepairsOnlyTheOlderBoundaryDay()
        => RunLiveAsync("cut on the first pass with a moved boundary", async (connection, ct) =>
        {
            var (legacy15, _, corrected16) = await OlderBuildWithATwiceSeenDay16Async(connection, ct);
            var day14 = D0.AddDays(14);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            var legacy14 = await DailyHashAsync(connection, LegacyDaily, day14, day15, ct);
            await DropSourceBelowAsync(connection, day16.AddHours(5), ct);
            await DropCorrectedDayAsync(connection, day14, ct);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);

            Assert.Equal(legacy14, await DailyHashAsync(connection, CorrectedDaily, day14, day15, ct));
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(corrected16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);
        });

    /// <summary>
    /// #10637 (the new boundary day): the first pass after the upgrade cuts (day 14 is missing) and meets a moved boundary, and day 16,
    /// the new boundary day, holds a row before the hour retention cut at (02:30) and a twice-seen interval. The cut recomputes day 16
    /// from the source retention left (06:00 on), so its corrected rows lose the 02:30 row. The legacy daily still holds the day
    /// (02:30 once, the twice-seen interval twice), and that is the day's value after the passes: the corrected sums of the twice-seen
    /// interval are not recoverable once the cut ran, and the legacy day is the best the store holds. Day 15 (the older boundary day)
    /// is repaired as before, and no day outside 14 to 16 changes.
    /// </summary>
    [Fact]
    public Task AFirstPassThatCutsAndMeetsAMovedBoundary_RewritesTheNewBoundaryDayFromTheLegacyDaily()
        => RunLiveAsync("cut on the first pass rewrites the new boundary day", async (connection, ct) =>
        {
            var (legacy15, _, corrected16) = await OlderBuildWithATwiceSeenDay16Async(connection, ct, earlyRowDays: [16]);
            var day14 = D0.AddDays(14);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            var legacy14 = await DailyHashAsync(connection, LegacyDaily, day14, day15, ct);
            var legacy16 = await DailyHashAsync(connection, LegacyDaily, day16, day16.AddDays(1), ct);
            Assert.NotEqual(legacy16, corrected16);
            var below = await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-200), day14, ct);
            var above = await DailyHashAsync(connection, CorrectedDaily, day16.AddDays(1), D0.AddDays(400), ct);
            await DropSourceBelowAsync(connection, day16.AddHours(5), ct);
            await DropCorrectedDayAsync(connection, day14, ct);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct, maxBatches: 1000);

            Assert.Equal(legacy14, await DailyHashAsync(connection, CorrectedDaily, day14, day15, ct));
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day16, ct));
            Assert.Equal(legacy16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(below, await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-200), day14, ct));
            Assert.Equal(above, await DailyHashAsync(connection, CorrectedDaily, day16.AddDays(1), D0.AddDays(400), ct));
            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.BoundaryRewrite);
            Assert.Null(done.NewBoundaryRewrite);
            Assert.NotNull(done.BoundaryRewritten);
        });

    /// <summary>
    /// #10637 (several days of gap): retention moves the source floor from day 15 05:00 to day 18 05:00 before the first pass, and
    /// the pass cuts. Days 16 and 17 lie wholly below the source, so the cut empties them and the heal refills them from the legacy
    /// daily as missing days. Day 18, the new boundary day, holds a row before 05:00 that the cut loses, so it is rewritten from the
    /// legacy daily. Day 19 holds a twice-seen interval and sits above the source's partial day: nothing recomputed it, so its corrected
    /// rows stay (a rewrite would count the interval twice). Only the day the cut touched is rewritten.
    /// </summary>
    [Fact]
    public Task AFirstPassThatCutsAcrossSeveralDaysOfGap_RewritesOnlyTheNewBoundaryDay()
        => RunLiveAsync("cut on the first pass across several days of gap", async (connection, ct) =>
        {
            var (legacy15, _, _) = await OlderBuildWithATwiceSeenDay16Async(connection, ct, extraTwiceSeenDays: [19], earlyRowDays: [18]);
            var day14 = D0.AddDays(14);
            var day15 = D0.AddDays(15);
            var day18 = D0.AddDays(18);
            var day19 = D0.AddDays(19);
            var legacy14 = await DailyHashAsync(connection, LegacyDaily, day14, day15, ct);
            var legacyThrough18 = await DailyHashAsync(connection, LegacyDaily, day15.AddDays(1), day19, ct);
            var corrected19 = await DailyHashAsync(connection, CorrectedDaily, day19, day19.AddDays(1), ct);
            Assert.NotEqual(await DailyHashAsync(connection, LegacyDaily, day19, day19.AddDays(1), ct), corrected19);
            var below = await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-200), day14, ct);
            var above = await DailyHashAsync(connection, CorrectedDaily, day19, D0.AddDays(400), ct);
            await DropSourceBelowAsync(connection, day18.AddHours(5), ct);
            await DropCorrectedDayAsync(connection, day14, ct);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct, maxBatches: 1000);

            Assert.Equal(legacy14, await DailyHashAsync(connection, CorrectedDaily, day14, day15, ct));
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(legacyThrough18, await DailyHashAsync(connection, CorrectedDaily, day15.AddDays(1), day19, ct));
            Assert.Equal(corrected19, await DailyHashAsync(connection, CorrectedDaily, day19, day19.AddDays(1), ct));
            Assert.Equal(below, await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-200), day14, ct));
            Assert.Equal(above, await DailyHashAsync(connection, CorrectedDaily, day19, D0.AddDays(400), ct));
            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.BoundaryRewrite);
            Assert.Null(done.NewBoundaryRewrite);
        });

    /// <summary>
    /// #10779: the state a pass leaves when it stops after its owing write and before its settle. The store of
    /// <see cref="AFirstPassThatCutsAndMeetsAMovedBoundary_RewritesTheNewBoundaryDayFromTheLegacyDaily"/> (day 15 is the older
    /// boundary day and damaged, day 16 the new one with a row before the retention cut, day 14 is missing), and a first pass whose
    /// cut is cancelled while it waits for a lock on the corrected daily: the marker owes day 15 in the first slot and day 16 in the
    /// second. Returns the legacy day 15 and 16 and the marker.
    /// </summary>
    private static async Task<((long Rows, string Hash) Legacy15, (long Rows, string Hash) Legacy16, QueryStoreDailyCopyMarker Stopped)> StopAPassOwingBothDaysAsync(
        NpgsqlConnection connection, string connectionString, CancellationToken ct, int[]? earlyRowDays = null)
    {
        var (legacy15, _, _) = await OlderBuildWithATwiceSeenDay16Async(connection, ct, earlyRowDays: earlyRowDays ?? [16]);
        var day15 = D0.AddDays(15);
        var day16 = D0.AddDays(16);
        var legacy16 = await DailyHashAsync(connection, LegacyDaily, day16, day16.AddDays(1), ct);
        await DropSourceBelowAsync(connection, day16.AddHours(5), ct);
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

        var stopped = (await MarkerAsync(connection, ct))!;
        Assert.Equal(day15, stopped.BoundaryRewrite);
        Assert.Equal(day16, stopped.NewBoundaryRewrite);
        Assert.Null(stopped.BoundaryRewritten);
        Assert.NotEqual(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
        return (legacy15, legacy16, stopped);
    }

    /// <summary>
    /// #10779: a pass that resumes a stopped pass keeps the one-time day owed. The first slot owes day 15 and the second owes day 16
    /// (<see cref="StopAPassOwingBothDaysAsync"/>), and day 14 is still missing, so the next pass cuts again. Its cut must not write
    /// day 16 over the first slot: after that pass the marker names day 15 as the one-time day it rewrote (not day 16), and day 16 is
    /// rewritten from the legacy daily by the pass after it. The cut and the heal repair the content of day 15 in this store (it lies
    /// wholly below the source), so the marker's day key and the second slot are what tell the two apart.
    /// </summary>
    [Fact]
    public Task AResumedPassThatCuts_KeepsTheOneTimeDayOwedInTheFirstSlot()
        => RunLiveAsync("resumed pass keeps the one-time day", async (connection, connectionString, ct) =>
        {
            var (legacy15, legacy16, _) = await StopAPassOwingBothDaysAsync(connection, connectionString, ct);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(day15, (await MarkerAsync(connection, ct))!.BoundaryRewritten);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct, maxBatches: 1000);
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(legacy16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.BoundaryRewrite);
            Assert.Null(done.NewBoundaryRewrite);
        });

    /// <summary>
    /// #10637 (the second owed day across passes on one UTC day): the pass that cuts owes day 16 in the second slot, and the passes after
    /// it run on the same <c>utcNow</c>, so the done shortcut (the heal stamp names today) is open to them. It must not fire while the
    /// second slot owes a day, or the move into the first slot never runs and day 16 stays as the cut left it, without the 02:30 row.
    /// </summary>
    [Fact]
    public Task PassesOnTheSameDayAfterTheCut_StillRewriteTheNewBoundaryDay()
        => RunLiveAsync("same-day passes after the cut", async (connection, ct) =>
        {
            var (_, _, _) = await OlderBuildWithATwiceSeenDay16Async(connection, ct, earlyRowDays: [16]);
            var day16 = D0.AddDays(16);
            var legacy16 = await DailyHashAsync(connection, LegacyDaily, day16, day16.AddDays(1), ct);
            await DropSourceBelowAsync(connection, day16.AddHours(5), ct);
            await DropCorrectedDayAsync(connection, D0.AddDays(14), ct);

            var today = Reached.AddDays(1);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, today, ct, maxBatches: 1000);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, today, ct, maxBatches: 1000);
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, today, ct, maxBatches: 1000);

            Assert.Equal(legacy16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.BoundaryRewrite);
            Assert.Null(done.NewBoundaryRewrite);
        });

    /// <summary>
    /// #10779: the same stop with the second slot empty (a marker the stop wrote before #10637 added it). The resumed pass's cut owes
    /// day 16 in the second slot, with the digest it reads before the cut, and the first slot keeps day 15: the marker names day 15 as
    /// rewritten and owes day 16 after the first pass, and day 16 is rewritten from the legacy daily by the end of the second.
    /// </summary>
    [Fact]
    public Task AResumedPassThatCuts_OwesTheBoundaryDayInTheSecondSlot_WhenItIsEmpty()
        => RunLiveAsync("resumed pass owes the boundary day in the second slot", async (connection, connectionString, ct) =>
        {
            var (legacy15, legacy16, stopped) = await StopAPassOwingBothDaysAsync(connection, connectionString, ct);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            await WriteMarkerAsync(connection, stopped with { NewBoundaryRewrite = null, NewBoundaryDigest = null, NewBoundaryMaterialization = null }, ct);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            var afterFirst = (await MarkerAsync(connection, ct))!;
            Assert.Equal(day16, afterFirst.NewBoundaryRewrite);
            Assert.Equal(day15, afterFirst.BoundaryRewritten);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct, maxBatches: 1000);
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(legacy16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.BoundaryRewrite);
            Assert.Null(done.NewBoundaryRewrite);
        });

    /// <summary>
    /// #10779 (the stored digest as the before digest): the stop of <see cref="StopAPassOwingBothDaysAsync"/> with no row on day 16
    /// before the retention cut, so the resumed pass's cut leaves day 16 as it is. The second slot already holds day 16 with the digest the
    /// stopped pass read before its cut, and that digest is this cut's before digest. After the cut day 16 reads it again, so the second
    /// slot is cleared on that pass and day 16 is never rewritten from the legacy daily (which counts its twice-seen interval twice).
    /// The first slot keeps day 15, which the pass rewrites.
    /// </summary>
    [Fact]
    public Task AResumedPassThatCuts_ClearsTheSecondSlot_WhenTheCutLeavesTheBoundaryDayAsItIs()
        => RunLiveAsync("resumed cut leaves the boundary day", async (connection, connectionString, ct) =>
        {
            var (legacy15, legacy16, stopped) = await StopAPassOwingBothDaysAsync(connection, connectionString, ct, earlyRowDays: []);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            Assert.NotNull(stopped.NewBoundaryDigest);
            var corrected16 = await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct);
            Assert.NotEqual(legacy16, corrected16);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);
            Assert.Equal(corrected16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            var afterFirst = (await MarkerAsync(connection, ct))!;
            Assert.Equal(day15, afterFirst.BoundaryRewritten);
            Assert.Null(afterFirst.BoundaryRewrite);
            Assert.Null(afterFirst.NewBoundaryRewrite);
            Assert.Null(afterFirst.NewBoundaryDigest);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct, maxBatches: 1000);
            Assert.Equal(corrected16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
        });

    /// <summary>
    /// #10803 (a stop after the refresh changed the day): the pass that owed both days stopped after its cut, so day 16 already reads
    /// the cut's result (modelled by the same refresh over day 16) and the second slot holds the digest read before that cut. The resumed
    /// pass's cut changes nothing more, but the day no longer reads the stored digest, so the second slot stays owed and day 16 is
    /// rewritten from the legacy daily. A before digest read now (instead of the stored one) would clear the slot and leave the day
    /// short of the row the cut dropped, with every key present.
    /// </summary>
    [Fact]
    public Task AResumedPassAfterTheRefreshChangedTheBoundaryDay_KeepsTheSecondSlotOwed()
        => RunLiveAsync("resume after the refresh changed the day", async (connection, connectionString, ct) =>
        {
            var (legacy15, legacy16, _) = await StopAPassOwingBothDaysAsync(connection, connectionString, ct);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            await RefreshAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct);
            Assert.NotEqual(legacy16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);
            var afterFirst = (await MarkerAsync(connection, ct))!;
            Assert.Equal(day16, afterFirst.NewBoundaryRewrite);
            Assert.Equal(day15, afterFirst.BoundaryRewritten);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct, maxBatches: 1000);
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(legacy16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.BoundaryRewrite);
            Assert.Null(done.NewBoundaryRewrite);
        });

    /// <summary>
    /// #10803 (the trigger): a pass stops after it owes day 15 and day 16, and the source floor moves up a day before the next cutting
    /// pass, so day 17 is the boundary day and neither slot holds it. Day 17 has a row before the new floor on the key its later row
    /// uses, so a cut that recomputes it keeps every key and loses sums, which the row-count check cannot see. The pass drains a slot
    /// before it cuts, day 17 is owed in the freed slot, and the passes after it rewrite days 15, 16 and 17 from the legacy daily.
    /// </summary>
    [Fact]
    public Task APassWithBothSlotsHeldAndAMovedSourceFloor_OwesTheNewBoundaryDayBeforeItCuts()
        => RunLiveAsync("both slots held, floor moved", async (connection, connectionString, ct) =>
        {
            var (legacy15, legacy16, _) = await StopAPassOwingBothDaysAsync(connection, connectionString, ct, earlyRowDays: [16, 17]);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            var day17 = D0.AddDays(17);
            var legacy17 = await DailyHashAsync(connection, LegacyDaily, day17, day17.AddDays(1), ct);
            Assert.Equal(legacy17, await DailyHashAsync(connection, CorrectedDaily, day17, day17.AddDays(1), ct));
            await DropSourceBelowAsync(connection, day17.AddHours(5), ct);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);

            /* The first pass drained: no cut ran (a cut would have recomputed day 17 from what the retention left of it), and the
               second slot still holds day 16 for the pass after it. */
            Assert.Equal(legacy17, await DailyHashAsync(connection, CorrectedDaily, day17, day17.AddDays(1), ct));
            Assert.Equal(day16, (await MarkerAsync(connection, ct))!.NewBoundaryRewrite);

            for (var pass = 2; pass <= 5; pass++)
            {
                await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(pass), ct, maxBatches: 1000);
            }

            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(legacy16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(legacy17, await DailyHashAsync(connection, CorrectedDaily, day17, day17.AddDays(1), ct));
            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.BoundaryRewrite);
            Assert.Null(done.NewBoundaryRewrite);
        });

    /// <summary>
    /// #10803 (the drain rewrites the first slot's day): the key is set, the first slot holds an ordinary owed day (day 16) whose stored
    /// digest still matches it, the second slot holds another day (day 15), and the source floor moved up a day. A drain pass did no cut,
    /// so the day reading its stored digest does not say the cut that owed it ran: the pass rewrites day 16 from the legacy daily
    /// (clearing it on the digest would drop it, and with no write after it the next pass would drain again for ever). Day 15 moves
    /// into the first slot on the next pass and is rewritten, and the boundary day (day 17) is owed and rewritten after it.
    /// </summary>
    [Fact]
    public Task ADrainPass_RewritesTheFirstSlotDay_AndTheSecondSlotMovesUpOnTheNextPass()
        => RunLiveAsync("drain pass rewrites the first slot day", async (connection, connectionString, ct) =>
        {
            var (legacy15, legacy16, legacy17) = await HoldDay16WithItsDigestAndDay15InTheSecondSlotAsync(connection, connectionString, keyed: true, ct);
            var day15 = D0.AddDays(15);
            var day16 = D0.AddDays(16);
            var day17 = D0.AddDays(17);
            Assert.NotEqual(legacy16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);
            var afterDrain = (await MarkerAsync(connection, ct))!;
            Assert.Null(afterDrain.BoundaryRewrite);
            Assert.Equal(day15, afterDrain.NewBoundaryRewrite);
            Assert.Equal(legacy16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(legacy17, await DailyHashAsync(connection, CorrectedDaily, day17, day17.AddDays(1), ct));

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct, maxBatches: 1000);
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));

            for (var pass = 3; pass <= 5; pass++)
            {
                await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(pass), ct, maxBatches: 1000);
            }

            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(legacy16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(legacy17, await DailyHashAsync(connection, CorrectedDaily, day17, day17.AddDays(1), ct));
            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.BoundaryRewrite);
            Assert.Null(done.NewBoundaryRewrite);
        });

    /// <summary>
    /// #10803 (a drain with no key leaves the boundary day alone): the same two held slots with the key unset, and day 17 (the boundary
    /// day) holding what a cut leaves of it (modelled by a refresh over it, so it differs from the legacy daily). The first slot is
    /// rewritten and nothing else: the one-time rewrite must not run on a draining pass, or it would rewrite the boundary day from the
    /// legacy daily, which counts a twice-seen interval twice.
    /// </summary>
    [Fact]
    public Task ADrainPassWithNoKey_LeavesTheBoundaryDayAsItIs()
        => RunLiveAsync("drain pass with no key", async (connection, connectionString, ct) =>
        {
            var (_, legacy16, legacy17) = await HoldDay16WithItsDigestAndDay15InTheSecondSlotAsync(connection, connectionString, keyed: false, ct);
            var day16 = D0.AddDays(16);
            var day17 = D0.AddDays(17);
            await RefreshAsync(connection, CorrectedDaily, day17, day17.AddDays(1), ct);
            var cut17 = await DailyHashAsync(connection, CorrectedDaily, day17, day17.AddDays(1), ct);
            Assert.NotEqual(legacy17, cut17);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);

            Assert.Equal(legacy16, await DailyHashAsync(connection, CorrectedDaily, day16, day16.AddDays(1), ct));
            Assert.Equal(cut17, await DailyHashAsync(connection, CorrectedDaily, day17, day17.AddDays(1), ct));
        });

    /// <summary>
    /// #10803 (a drain that clears a first slot it cannot rewrite): the first slot holds a day above the heal's upper edge, which no
    /// rewrite can reach, so the pass clears it and has no day to rewrite. It writes that clear, so the second slot (day 15) moves into
    /// the first on the next pass and is rewritten. With no write the next pass reads the same two held slots and drains again.
    /// </summary>
    [Fact]
    public Task ADrainPassThatClearsAFirstSlotItCannotRewrite_WritesTheClear()
        => RunLiveAsync("drain pass clears an unreachable first slot", async (connection, connectionString, ct) =>
        {
            var (legacy15, _, _) = await HoldDay16WithItsDigestAndDay15InTheSecondSlotAsync(connection, connectionString, keyed: true, ct);
            var day15 = D0.AddDays(15);
            var held = (await MarkerAsync(connection, ct))!;
            await WriteMarkerAsync(connection, held with { BoundaryRewrite = D0.AddDays(30), BoundaryDigest = null, BoundaryMaterialization = null }, ct);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);
            var afterDrain = (await MarkerAsync(connection, ct))!;
            Assert.Null(afterDrain.BoundaryRewrite);
            Assert.Equal(day15, afterDrain.NewBoundaryRewrite);

            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(2), ct, maxBatches: 1000);
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
        });

    /// <summary>
    /// #10803: the state of both slots held with the source floor moved up a day. The pass of <see cref="StopAPassOwingBothDaysAsync"/>
    /// stopped owing day 15 and day 16, and the marker is rewritten so the first slot holds day 16 with the digest the stopped pass read
    /// for it (the day has not changed since) and the second slot holds day 15. The key is set to day 15 (or left unset) and the floor
    /// moves to day 17, so the boundary day is neither slot's. Returns the legacy day 15, 16 and 17.
    /// </summary>
    private static async Task<((long Rows, string Hash) Legacy15, (long Rows, string Hash) Legacy16, (long Rows, string Hash) Legacy17)> HoldDay16WithItsDigestAndDay15InTheSecondSlotAsync(
        NpgsqlConnection connection, string connectionString, bool keyed, CancellationToken ct)
    {
        var (legacy15, legacy16, stopped) = await StopAPassOwingBothDaysAsync(connection, connectionString, ct, earlyRowDays: [16, 17]);
        var day15 = D0.AddDays(15);
        var day16 = D0.AddDays(16);
        var day17 = D0.AddDays(17);
        var legacy17 = await DailyHashAsync(connection, LegacyDaily, day17, day17.AddDays(1), ct);
        Assert.Equal(legacy17, await DailyHashAsync(connection, CorrectedDaily, day17, day17.AddDays(1), ct));
        Assert.Equal(day16, stopped.NewBoundaryRewrite);
        Assert.NotNull(stopped.NewBoundaryDigest);
        Assert.Null(stopped.BoundaryRewritten);
        await WriteMarkerAsync(
            connection,
            stopped with
            {
                BoundaryRewritten = keyed ? day15 : null,
                BoundaryRewrite = day16, BoundaryDigest = stopped.NewBoundaryDigest, BoundaryMaterialization = stopped.NewBoundaryMaterialization,
                NewBoundaryRewrite = day15, NewBoundaryDigest = null, NewBoundaryMaterialization = null,
            },
            ct);
        await DropSourceBelowAsync(connection, day17.AddHours(5), ct);
        return (legacy15, legacy16, legacy17);
    }

    /// <summary>The marker keeps the second owed day and its digest through a write and a read, and drops the digest when it has no
    /// materialization to go with it (a marker an earlier build wrote carries neither).</summary>
    [Fact]
    public void TheMarker_KeepsTheSecondOwedDay_ThroughItsText()
    {
        var day = D0.AddDays(16);
        var marker = new QueryStoreDailyCopyMarker(
            D0.AddDays(13), D0.AddDays(-60), D0.AddDays(-60), QueryStoreDailyCopyMarker.Done,
            NewBoundaryRewrite: day, NewBoundaryDigest: "3:abc", NewBoundaryMaterialization: "mat:1");
        var read = QueryStoreDailyCopyMarker.Parse(marker.Serialize())!;
        Assert.Equal(day, read.NewBoundaryRewrite);
        Assert.Equal("3:abc", read.NewBoundaryDigest);
        Assert.Equal("mat:1", read.NewBoundaryMaterialization);
        var bare = QueryStoreDailyCopyMarker.Parse((marker with { NewBoundaryMaterialization = null }).Serialize())!;
        Assert.Equal(day, bare.NewBoundaryRewrite);
        Assert.Null(bare.NewBoundaryDigest);
        Assert.Null(QueryStoreDailyCopyMarker.Parse((marker with { NewBoundaryRewrite = null }).Serialize())!.NewBoundaryRewrite);
    }

    /// <summary>
    /// #10637 (the production drop path): retention drops chunks of the interval hourly with <c>drop_chunks</c>. Measured on the live
    /// store: the invalidation it logs in the hypertable log starts at the dropped chunk's START and ends at its end (one entry per
    /// dropped chunk), not at the oldest bucket the chunk held, and the interval hourly's chunks are 10 days wide. So the start can lie
    /// days below the older floor, even below F. The chunk that holds the older boundary day goes (the raw table loses the same rows),
    /// and the pass must name a day that is not above the older boundary day (day 15) and leave the new boundary day, which holds a
    /// twice-seen interval, as it is. The damaged day 15 is not repaired here: its start sits below it, and no log names the day.
    /// </summary>
    [Fact]
    public Task ARetentionDropChunks_NeverAimsTheRewriteAboveTheOlderBoundaryDay()
        => RunLiveAsync("retention drop_chunks", (connection, ct) => DropChunksNeverAimsAboveTheOlderBoundaryDayAsync(connection, null, ct));

    /// <summary>
    /// #10637 (an overlap): the dropped chunk starts below F and runs past it (a 30-day chunk), and its end holds the older floor, so
    /// the new boundary is far above. The pending entry starts below F, which the read of entries that start in [F, the floor) missed:
    /// the pass took the new boundary day as the one-time day and rewrote it from the legacy daily. The entry overlaps the range, so
    /// the read sees it, and its day (below F) is named with no rewrite.
    /// </summary>
    [Fact]
    public Task ADropThatStartsBelowFAndRunsIntoTheRange_LeavesTheNewBoundaryDayAlone()
        => RunLiveAsync("drop starting below F", (connection, ct) => DropChunksNeverAimsAboveTheOlderBoundaryDayAsync(connection, 30, ct));

    private static async Task DropChunksNeverAimsAboveTheOlderBoundaryDayAsync(NpgsqlConnection connection, int? chunkDays, CancellationToken ct)
    {
        var (_, _, _) = await OlderBuildWithATwiceSeenDay16Async(connection, ct, chunkDays, extraTwiceSeenDays: [24, 34]);
        var day15 = D0.AddDays(15);
        var mat = await MaterializationAsync(connection, IntervalHourly, ct);

        string interval;
        DateTime chunkStart;
        DateTime chunkEnd;
        await using (var chunk = new NpgsqlCommand(
            "SELECT c.range_start, c.range_end, (SELECT d.time_interval::text FROM timescaledb_information.dimensions AS d WHERE format('%I.%I', d.hypertable_schema, d.hypertable_name) = $1 LIMIT 1) "
            + "FROM timescaledb_information.chunks AS c WHERE format('%I.%I', c.hypertable_schema, c.hypertable_name) = $1 AND c.range_start <= $2::timestamp AND c.range_end > $2::timestamp", connection))
        {
            chunk.Parameters.AddWithValue(mat);
            chunk.Parameters.AddWithValue(day15.AddHours(6));
            await using var reader = await chunk.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            chunkStart = reader.GetDateTime(0);
            chunkEnd = reader.GetDateTime(1);
            interval = reader.GetString(2);
        }

        await using (var raw = new NpgsqlCommand("DELETE FROM collect.query_store_stats WHERE collection_time < $1", connection))
        {
            raw.Parameters.AddWithValue(chunkEnd);
            await raw.ExecuteNonQueryAsync(ct);
        }

        /* The retention path: drop_chunks on the interval hourly (a continuous aggregate), not on its materialization. */
        await using (var drop = new NpgsqlCommand($"SELECT count(*) FROM drop_chunks('collect.{IntervalHourly}'::regclass, older_than => $1::timestamp)", connection))
        {
            drop.Parameters.AddWithValue(chunkEnd);
            Assert.True((long)(await drop.ExecuteScalarAsync(ct))! > 0);
        }

        var floor = (await FloorAsync(connection, IntervalHourly, ct))!.Value;
        var boundary = floor == floor.Date ? floor.AddDays(-1) : floor.Date;
        var legacyBoundary = await DailyHashAsync(connection, LegacyDaily, boundary, boundary.AddDays(1), ct);
        var correctedBoundary = await DailyHashAsync(connection, CorrectedDaily, boundary, boundary.AddDays(1), ct);
        Assert.NotEqual(legacyBoundary, correctedBoundary);
        var what = $"chunk {chunkStart:MM-dd HH:mm}..{chunkEnd:MM-dd HH:mm}, interval {interval}, source floor {floor:MM-dd HH:mm}, pending: {await PendingInvalidationsAsync(connection, ct)}";

        await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000);

        Assert.True(
            (await MarkerAsync(connection, ct))!.BoundaryRewritten is DateTime named && named <= day15,
            $"the key names a day above the older boundary day, {what}");
        Assert.True(
            correctedBoundary == await DailyHashAsync(connection, CorrectedDaily, boundary, boundary.AddDays(1), ct),
            $"the new boundary day {boundary:MM-dd} was rewritten, {what}");
    }
}
