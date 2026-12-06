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
}
