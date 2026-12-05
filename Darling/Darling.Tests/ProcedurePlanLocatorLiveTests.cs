/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The locator tests set <see cref="ProcedurePlanLocator.UpsertSqlOverride"/> and read <see cref="ProcedurePlanLocator.LostWrites"/>, which
/// every procedure_stats batch in the process touches, so they run alone.</summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class ProcedurePlanLocatorSeamCollection
{
    public const string Name = "procedure plan locator seams";
}

/// <summary>
/// Live pins for the procedure plan locator (#10442, V335). Every answer is checked against dev's walk
/// (<see cref="DarlingStoredPlanReader.ProcedurePlanXmlBySqlHandleSql"/> over the same rows, through the same statement filter), so a pin
/// can only pass when the locator read returns the rows the walk returns. Times are fixed instants and the catch-up's clock is a
/// <see cref="FixedClock"/>; nothing waits on the wall clock.
///
/// <para><b>#1776 own-store:</b> each test creates and drops its own scratch database through <see cref="ScratchPostgres"/>.</para>
/// </summary>
[Collection(ProcedurePlanLocatorSeamCollection.Name)]
public sealed class ProcedurePlanLocatorLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipReason = "Set DARLING_TEST_PG to run the procedure plan locator's live pins (each mints its own scratch database).";

    private const int ServerId = 7;

    private static readonly DateTime Base = new(2026, 11, 30, 6, 0, 30, DateTimeKind.Unspecified);

    private static readonly FixedClock Clock = new(Base.AddDays(3));

    [Fact]
    public async Task ReadWhileTheMarkIsNull_WalksProcedureStats_AndReturnsDevsPlan()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);

        await rig.RawAsync(Base, "0x0301", digest: "d1", ct);
        await rig.DimAsync("d1", ct);

        Assert.False(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        Assert.Equal(0L, await rig.ScalarAsync<long>("SELECT count(*) FROM collect.procedure_plan_locator", ct));
        await rig.AssertDevEqualAsync("0x0301", expectPlan: true, ct);
    }

    [Fact]
    public async Task FullCatchUp_FillsEveryKind_AndEachReadEqualsDevsWalk()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);

        /* miss: rows, never a plan. old: one plan row on day 0, plain rows after. new: a plan on every row, changing on day 2.
           inline: a pre-#1767 row whose plan is inline with a NULL digest. */
        for (var day = 0; day < 3; day++)
        {
            await rig.RawAsync(Base.AddDays(day), "0x03AA", digest: null, ct);
            await rig.RawAsync(Base.AddDays(day), "0x03BB", digest: day == 0 ? "old" : null, ct);
            await rig.RawAsync(Base.AddDays(day), "0x03CC", digest: day < 2 ? "new1" : "new2", ct);
        }

        await rig.RawAsync(Base.AddHours(2), "0x03DD", digest: null, ct, inlineXml: "<ShowPlanXML>inline</ShowPlanXML>");
        await rig.DimAsync("old", ct);
        await rig.DimAsync("new1", ct);
        await rig.DimAsync("new2", ct);

        Assert.True(await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, Clock, ct) > 0);
        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));

        Assert.Equal(0L, await rig.ScalarAsync<long>("SELECT count(*) FROM collect.procedure_plan_locator WHERE sql_handle = '0x03AA'", ct));
        Assert.True(await rig.ScalarAsync<bool>("SELECT query_plan_digest IS NULL FROM collect.procedure_plan_locator WHERE sql_handle = '0x03DD'", ct));
        await rig.AssertDevEqualAsync("0x03AA", expectPlan: false, ct);
        await rig.AssertDevEqualAsync("0x03BB", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x03CC", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x03DD", expectPlan: true, ct);

        /* A second start changes nothing: the rows past the mark less the overlap are already in the locator at their newest time. */
        var before = await rig.LocatorAsync(ct);
        Assert.Equal(0, await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, Clock, ct));
        Assert.Equal(before, await rig.LocatorAsync(ct));
    }

    [Fact]
    public async Task BatchWrite_MovesTheRowOnADigestChange_AndRefreshesAnUnchangedDigestOnlyAfterTheHeartbeat()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, Clock, ct);
        await rig.DimAsync("p1", ct);
        await rig.DimAsync("p2", ct);

        Assert.Equal(1, await rig.BatchAsync(Base, "0x0501", "p1", ct));
        Assert.Equal(0, await rig.BatchAsync(Base.AddMinutes(30), "0x0501", "p1", ct));
        Assert.Equal((Base, "p1"), await rig.RowAsync("0x0501", ct));

        Assert.Equal(1, await rig.BatchAsync(Base.AddMinutes(61), "0x0501", "p1", ct));
        Assert.Equal((Base.AddMinutes(61), "p1"), await rig.RowAsync("0x0501", ct));

        Assert.Equal(1, await rig.BatchAsync(Base.AddMinutes(62), "0x0501", "p2", ct));
        Assert.Equal((Base.AddMinutes(62), "p2"), await rig.RowAsync("0x0501", ct));
        await rig.AssertDevEqualAsync("0x0501", expectPlan: true, ct);

        /* A late batch never moves the row back in time. */
        Assert.Equal(0, await rig.BatchAsync(Base.AddMinutes(40), "0x0501", "p1", ct));
        Assert.Equal((Base.AddMinutes(62), "p2"), await rig.RowAsync("0x0501", ct));
        await rig.AssertDevEqualAsync("0x0501", expectPlan: true, ct);
    }

    [Fact]
    public async Task CatchUpAfterAGap_TakesTheRowsAnOlderBuildWrote_AndMatchesDevsWalk()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("g1", ct);
        await rig.DimAsync("g2", ct);
        await rig.DimAsync("g3", ct);

        await rig.BatchAsync(Base, "0x0601", "g1", ct);
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base.AddHours(1)), ct);

        /* An older build after a rollback writes rows with no locator write: a new plan for a known handle and a new handle. */
        await rig.RawAsync(Base.AddDays(1), "0x0601", digest: "g2", ct);
        await rig.RawAsync(Base.AddDays(1), "0x0602", digest: "g3", ct);
        Assert.Equal((Base, "g1"), await rig.RowAsync("0x0601", ct));

        Assert.Equal(2, await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, Clock, ct));
        Assert.Equal((Base.AddDays(1), "g2"), await rig.RowAsync("0x0601", ct));
        await rig.AssertDevEqualAsync("0x0601", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x0602", expectPlan: true, ct);
    }

    [Fact]
    public async Task CatchUpCutByItsBudget_LeavesTheWalkOn_AndTheNextStartFinishesIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("c0", ct);
        await rig.DimAsync("c2", ct);
        await rig.RawAsync(Base, "0x0701", digest: "c0", ct);
        await rig.RawAsync(Base.AddDays(2), "0x0702", digest: "c2", ct);

        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, Clock, ct, sliceLimit: 1);
        Assert.False(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        Assert.True(await rig.ScalarAsync<bool>("SELECT backfill_cursor IS NOT NULL FROM collect.procedure_plan_locator_state", ct));
        await rig.AssertDevEqualAsync("0x0702", expectPlan: true, ct);

        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, Clock, ct);
        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x0701", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x0702", expectPlan: true, ct);
    }

    [Fact]
    public async Task FailedLocatorWrite_KeepsTheBatch_StopsTheHourlyMark_AndTheCatchUpHealsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base), ct);
        await rig.DimAsync("f1", ct);

        try
        {
            ProcedurePlanLocator.ResetLostWritesForTests();
            ProcedurePlanLocator.UpsertSqlOverride = "SELECT 1 / 0 WHERE $1::integer IS NOT NULL AND $2::timestamp IS NOT NULL";
            Assert.Equal(-1, await rig.BatchAsync(Base.AddHours(1), "0x0801", "f1", ct));
            Assert.Equal(1L, ProcedurePlanLocator.LostWrites);
            Assert.Equal(1L, await rig.ScalarAsync<long>("SELECT count(*) FROM collect.procedure_stats WHERE sql_handle = '0x0801'", ct));
            Assert.Equal(0L, await rig.ScalarAsync<long>("SELECT count(*) FROM collect.procedure_plan_locator", ct));
            Assert.Equal(0, await ProcedurePlanLocator.AdvanceMarkAsync(rig.Connection, Clock, ct));
        }
        finally
        {
            ProcedurePlanLocator.UpsertSqlOverride = null;
            ProcedurePlanLocator.ResetLostWritesForTests();
        }

        Assert.Equal(1, await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, Clock, ct));
        await rig.AssertDevEqualAsync("0x0801", expectPlan: true, ct);
        Assert.Equal(1, await ProcedurePlanLocator.AdvanceMarkAsync(rig.Connection, new FixedClock(Base.AddDays(4)), ct));
    }

    [Fact]
    public async Task RetentionTrim_KeepsAPlanWhoseRawRowsSurvive_AndDropsOneWhoseRowsAreGone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("r1", ct);
        await rig.DimAsync("r2", ct);
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base), ct);

        /* The floor is the oldest raw row. The kept plan's row is 30 minutes older than its newest raw row (inside the heartbeat), the
           dropped one's is two hours older than the floor and its raw rows are gone. */
        var floor = Base.AddDays(1);
        await rig.RawAsync(floor, "0x0901", digest: "r1", ct);
        await rig.ExecAsync(
            "INSERT INTO collect.procedure_plan_locator VALUES (7, '0x0901', '" + Stamp(floor.AddMinutes(-30)) + "', convert_to('r1', 'UTF8')), " +
            "(7, '0x0902', '" + Stamp(floor.AddHours(-2)) + "', convert_to('r2', 'UTF8'))", ct);

        await using (var delete = new NpgsqlCommand(
            DarlingRetention.TimeSlicedDeleteSql(ProcedurePlanLocator.Table, "collection_time", ProcedurePlanLocator.PrunePredicate), rig.Connection))
        {
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor.AddDays(30) });
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor });
            Assert.Equal(1, await delete.ExecuteNonQueryAsync(ct));
        }

        Assert.Equal((floor.AddMinutes(-30), "r1"), await rig.RowAsync("0x0901", ct));
        Assert.Equal(0L, await rig.ScalarAsync<long>("SELECT count(*) FROM collect.procedure_plan_locator WHERE sql_handle = '0x0902'", ct));
        await rig.AssertDevEqualAsync("0x0901", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x0902", expectPlan: false, ct);
    }

    [Fact]
    public async Task RetentionSweep_TrimsTheLocator_WithTheRawRowsItNames()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await rig.DimAsync("s1", ct);
        await rig.DimAsync("s2", ct);
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(now.AddDays(-20)), ct);
        await rig.BatchAsync(now.AddDays(-10), "0x0A01", "s1", ct);
        await rig.BatchAsync(now.AddHours(-2), "0x0A02", "s2", ct);

        await DarlingRetention.PurgeAsync(rig.DataSource, timescaleAvailable: false, logger: null, ct, retentionDaysFor: _ => 3);

        Assert.Equal(0L, await rig.ScalarAsync<long>("SELECT count(*) FROM collect.procedure_plan_locator WHERE sql_handle = '0x0A01'", ct));
        Assert.Equal(1L, await rig.ScalarAsync<long>("SELECT count(*) FROM collect.procedure_plan_locator WHERE sql_handle = '0x0A02'", ct));
        await rig.AssertDevEqualAsync("0x0A01", expectPlan: false, ct);
        await rig.AssertDevEqualAsync("0x0A02", expectPlan: true, ct);
    }

    /* #10442: the start's catch-up runs after the collectors start. Held inside its first slice by the seam, it has already seen the signal
       raised, and it never reaches the slice before the signal: the helper is suspended on the signal until the test raises it. */
    [Fact]
    public async Task PostStartCatchUp_WaitsForTheCollectorStart_AndSetsTheMarkWhenReleased()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.RawAsync(Base, "0x0B01", digest: "h1", ct);
        await rig.DimAsync("h1", ct);

        var collectorsStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<int>? run = null;
        ProcedurePlanLocator.ResetCaughtUpForTests();
        ProcedurePlanLocator.SliceHookForTests = async token =>
        {
            entered.TrySetResult(collectorsStarted.Task.IsCompleted);
            await release.Task.WaitAsync(token);
        };
        try
        {
            run = ProcedurePlanLocator.CatchUpAfterCollectorsStartAsync(collectorsStarted.Task, rig.NewConnectionAsync, null, Clock, ct);
            Assert.False(entered.Task.IsCompleted);
            Assert.False(run.IsCompleted);

            collectorsStarted.SetResult();
            Assert.True(await entered.Task.WaitAsync(ct));
            Assert.False(ProcedurePlanLocator.CaughtUpThisProcess);
            Assert.False(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));

            release.SetResult();
            Assert.Equal(1, await run);
        }
        finally
        {
            ProcedurePlanLocator.SliceHookForTests = null;
            release.TrySetResult();
            await DrainAsync(run);
        }

        Assert.True(ProcedurePlanLocator.CaughtUpThisProcess);
        Assert.True(await rig.ScalarAsync<bool>("SELECT high_water IS NOT NULL FROM collect.procedure_plan_locator_state WHERE id = 1", ct));
        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x0B01", expectPlan: true, ct);
    }

    /* #10442: the service's launcher returns while the catch-up is held, launches once per start, and the plan read answers with dev's walk
       until the held catch-up finishes. */
    [Fact]
    public async Task WhileThePostStartCatchUpIsHeld_ThePlanReadReturnsDevsWalk()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.RawAsync(Base, "0x0C01", digest: "w1", ct);
        await rig.RawAsync(Base.AddHours(1), "0x0C02", digest: null, ct);
        await rig.DimAsync("w1", ct);

        var worker = NewWorker(rig);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ProcedurePlanLocator.SliceHookForTests = async token =>
        {
            entered.TrySetResult();
            await release.Task.WaitAsync(token);
        };
        try
        {
            Assert.True(worker.TryStartProcedurePlanLocatorCatchUp(ct));
            await entered.Task.WaitAsync(ct);
            Assert.False(worker.ProcedurePlanLocatorCatchUpForTests!.IsCompleted);
            Assert.False(worker.TryStartProcedurePlanLocatorCatchUp(ct));

            Assert.False(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
            await rig.AssertDevEqualAsync("0x0C01", expectPlan: true, ct);
            await rig.AssertDevEqualAsync("0x0C02", expectPlan: false, ct);

            release.SetResult();
            await worker.ProcedurePlanLocatorCatchUpForTests!.WaitAsync(ct);
        }
        finally
        {
            ProcedurePlanLocator.SliceHookForTests = null;
            release.TrySetResult();
            await DrainAsync(worker.ProcedurePlanLocatorCatchUpForTests);
        }

        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        Assert.Equal(1L, await rig.ScalarAsync<long>("SELECT count(*) FROM collect.procedure_plan_locator WHERE sql_handle = '0x0C01'", ct));
        await rig.AssertDevEqualAsync("0x0C01", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x0C02", expectPlan: false, ct);
    }

    /* #10442: with the catch-up off the start pass, the hourly pass can run while it is still walking, or after one its budget cut. The hourly
       mark waits until this process's catch-up has walked every slice, so it never moves past rows the catch-up has not covered. */
    [Fact]
    public async Task HourlyMark_WaitsUntilTheCatchUpInThisProcessHasWalkedEverySlice()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.RawAsync(Base, "0x0D01", digest: "m1", ct);
        await rig.DimAsync("m1", ct);
        Assert.Equal(1, await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, Clock, ct));

        const string MarkSql = "SELECT high_water FROM collect.procedure_plan_locator_state WHERE id = 1";
        var later = new FixedClock(Base.AddDays(5));
        ProcedurePlanLocator.ResetLostWritesForTests();
        ProcedurePlanLocator.ResetCaughtUpForTests();
        Assert.Equal(0, await ProcedurePlanLocator.AdvanceMarkAsync(rig.Connection, later, ct));
        Assert.Equal(Base.AddDays(3), await rig.ScalarAsync<DateTime>(MarkSql, ct));

        /* A walk its slice limit cuts leaves the hourly mark where it is. */
        await rig.RawAsync(Base.AddDays(3).AddMinutes(30), "0x0D02", digest: "m1", ct);
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base.AddDays(4)), ct, sliceLimit: 0);
        Assert.False(ProcedurePlanLocator.CaughtUpThisProcess);
        Assert.Equal(0, await ProcedurePlanLocator.AdvanceMarkAsync(rig.Connection, later, ct));

        /* The walk that reaches its last slice opens the hourly mark again. */
        Assert.Equal(1, await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base.AddDays(4)), ct));
        Assert.True(ProcedurePlanLocator.CaughtUpThisProcess);
        Assert.Equal(1, await ProcedurePlanLocator.AdvanceMarkAsync(rig.Connection, later, ct));
        Assert.Equal(Base.AddDays(5) - ProcedurePlanLocator.CatchUpOverlap, await rig.ScalarAsync<DateTime>(MarkSql, ct));
    }

    /* #10442: a catch-up its slice limit cuts (the same exit as its 300 s budget) is launched again by the next hourly pass, resumes at the
       cursor and finishes; once caught up, the hourly pass launches nothing. */
    [Fact]
    public async Task ACatchUpCutByItsLimit_IsRelaunchedByTheNextHourlyPass_AndFinishes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("u0", ct);
        await rig.DimAsync("u2", ct);
        await rig.RawAsync(Base, "0x0E01", digest: "u0", ct);
        await rig.RawAsync(Base.AddDays(2), "0x0E02", digest: "u2", ct);
        var worker = NewWorker(rig);
        ProcedurePlanLocator.ResetCaughtUpForTests();
        try
        {
            ProcedurePlanLocator.SliceLimitForTests = 1;
            Assert.True(worker.TryStartProcedurePlanLocatorCatchUp(ct));
            var cut = worker.ProcedurePlanLocatorCatchUpForTests!;
            await cut.WaitAsync(ct);
            ProcedurePlanLocator.SliceLimitForTests = null;
            Assert.False(ProcedurePlanLocator.CaughtUpThisProcess);
            Assert.True(await rig.ScalarAsync<bool>(CutStateSql, ct));
            await rig.AssertDevEqualAsync("0x0E01", expectPlan: true, ct);
            await rig.AssertDevEqualAsync("0x0E02", expectPlan: true, ct);

            await HourlyPassAsync(worker, ct);
            var relaunched = worker.ProcedurePlanLocatorCatchUpForTests!;
            Assert.NotSame(cut, relaunched);
            await relaunched.WaitAsync(ct);
        }
        finally
        {
            ProcedurePlanLocator.SliceLimitForTests = null;
            await DrainAsync(worker.ProcedurePlanLocatorCatchUpForTests);
        }

        Assert.True(ProcedurePlanLocator.CaughtUpThisProcess);
        Assert.True(await rig.ScalarAsync<bool>(DoneStateSql, ct));
        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x0E01", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x0E02", expectPlan: true, ct);

        var finished = worker.ProcedurePlanLocatorCatchUpForTests;
        await HourlyPassAsync(worker, ct);
        Assert.Same(finished, worker.ProcedurePlanLocatorCatchUpForTests);
    }

    /* #10442: an hourly pass while the catch-up is held in its first slice starts no second run; once that run ends cut, the next hourly pass
       relaunches it. */
    [Fact]
    public async Task TheHourlyPass_StartsNoSecondCatchUpWhileOneIsHeld_AndRelaunchesItOnceItEndsCut()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("v0", ct);
        await rig.DimAsync("v2", ct);
        await rig.RawAsync(Base, "0x0F01", digest: "v0", ct);
        await rig.RawAsync(Base.AddDays(2), "0x0F02", digest: "v2", ct);
        var worker = NewWorker(rig);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entries = 0;
        ProcedurePlanLocator.ResetCaughtUpForTests();
        ProcedurePlanLocator.SliceHookForTests = async token =>
        {
            Interlocked.Increment(ref entries);
            entered.TrySetResult();
            await release.Task.WaitAsync(token);
        };
        try
        {
            ProcedurePlanLocator.SliceLimitForTests = 1;
            Assert.True(worker.TryStartProcedurePlanLocatorCatchUp(ct));
            var held = worker.ProcedurePlanLocatorCatchUpForTests!;
            await entered.Task.WaitAsync(ct);

            await HourlyPassAsync(worker, ct);
            Assert.Same(held, worker.ProcedurePlanLocatorCatchUpForTests);
            Assert.False(worker.TryRelaunchProcedurePlanLocatorCatchUp(ct));
            Assert.False(worker.TryStartProcedurePlanLocatorCatchUp(ct));
            Assert.False(held.IsCompleted);

            release.SetResult();
            await held.WaitAsync(ct);
            ProcedurePlanLocator.SliceLimitForTests = null;
            Assert.False(ProcedurePlanLocator.CaughtUpThisProcess);
            Assert.Equal(1, Volatile.Read(ref entries));

            await HourlyPassAsync(worker, ct);
            var relaunched = worker.ProcedurePlanLocatorCatchUpForTests!;
            Assert.NotSame(held, relaunched);
            await relaunched.WaitAsync(ct);
        }
        finally
        {
            ProcedurePlanLocator.SliceHookForTests = null;
            ProcedurePlanLocator.SliceLimitForTests = null;
            release.TrySetResult();
            await DrainAsync(worker.ProcedurePlanLocatorCatchUpForTests);
        }

        Assert.Equal(2, Volatile.Read(ref entries));
        Assert.True(ProcedurePlanLocator.CaughtUpThisProcess);
        Assert.True(await rig.ScalarAsync<bool>(DoneStateSql, ct));
        await rig.AssertDevEqualAsync("0x0F01", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x0F02", expectPlan: true, ct);
    }

    /* #10442: a catch-up that fails returns -1 and leaves the walk on; the next hourly pass launches it again and it finishes. */
    [Fact]
    public async Task AFailedCatchUp_IsRelaunchedByTheNextHourlyPass()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("x1", ct);
        await rig.RawAsync(Base, "0x1001", digest: "x1", ct);
        var worker = NewWorker(rig);
        ProcedurePlanLocator.ResetCaughtUpForTests();
        try
        {
            ProcedurePlanLocator.SliceHookForTests = _ => throw new InvalidOperationException("the held hook fails the slice");
            Assert.Equal(-1, await ProcedurePlanLocator.CatchUpAfterCollectorsStartAsync(Task.CompletedTask, rig.NewConnectionAsync, null, Clock, ct));
            Assert.True(worker.TryStartProcedurePlanLocatorCatchUp(ct));
            var failed = worker.ProcedurePlanLocatorCatchUpForTests!;
            await failed.WaitAsync(ct);
            ProcedurePlanLocator.SliceHookForTests = null;
            Assert.False(ProcedurePlanLocator.CaughtUpThisProcess);
            Assert.True(await rig.ScalarAsync<bool>("SELECT high_water IS NULL FROM collect.procedure_plan_locator_state WHERE id = 1", ct));
            await rig.AssertDevEqualAsync("0x1001", expectPlan: true, ct);

            await HourlyPassAsync(worker, ct);
            var relaunched = worker.ProcedurePlanLocatorCatchUpForTests!;
            Assert.NotSame(failed, relaunched);
            await relaunched.WaitAsync(ct);
        }
        finally
        {
            ProcedurePlanLocator.SliceHookForTests = null;
            await DrainAsync(worker.ProcedurePlanLocatorCatchUpForTests);
        }

        Assert.True(ProcedurePlanLocator.CaughtUpThisProcess);
        Assert.True(await rig.ScalarAsync<bool>(DoneStateSql, ct));
        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x1001", expectPlan: true, ct);
    }

    /* #10442 review B1: after a rollback and a roll forward the mark is set, but the older build's rows have no locator row. Until this
       process's catch-up has walked them, the read is dev's walk; after it, the locator's answer equals dev's. */
    [Fact]
    public async Task AfterARollback_TheReadWalksUntilThisProcessCatchesUp_ThenTheLocatorAnswersAsDevsWalk()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("b1", ct);
        await rig.DimAsync("b2", ct);
        await rig.DimAsync("b3", ct);
        ProcedurePlanLocator.ResetLostWritesForTests();
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base), ct);
        Assert.Equal(1, await rig.BatchAsync(Base.AddMinutes(10), "0x1101", "b1", ct));

        /* The older build's rows: a new plan for a handle the locator holds, and a handle it has never seen. */
        await rig.RawAsync(Base.AddDays(1), "0x1101", digest: "b2", ct);
        await rig.RawAsync(Base.AddDays(1), "0x1102", digest: "b3", ct);
        ProcedurePlanLocator.ResetCaughtUpForTests();

        Assert.True(await rig.ScalarAsync<bool>("SELECT high_water IS NOT NULL FROM collect.procedure_plan_locator_state WHERE id = 1", ct));
        Assert.False(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x1101", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x1102", expectPlan: true, ct);

        Assert.Equal(2, await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, Clock, ct));
        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        Assert.Equal((Base.AddDays(1), "b2"), await rig.RowAsync("0x1101", ct));
        Assert.Equal((Base.AddDays(1), "b3"), await rig.RowAsync("0x1102", ct));
        await rig.AssertDevEqualAsync("0x1101", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x1102", expectPlan: true, ct);
    }

    /* #10442 review S1: a lost locator write leaves the handle's row on its older plan. The read is dev's walk until the catch-up the next
       hourly pass launches has healed it, then the locator answers, and its answer equals dev's. */
    [Fact]
    public async Task ALostWrite_KeepsTheReadOnDevsWalk_UntilTheHourlyRelaunchHealsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("s1", ct);
        await rig.DimAsync("s2", ct);
        var worker = NewWorker(rig);
        ProcedurePlanLocator.ResetLostWritesForTests();
        ProcedurePlanLocator.ResetCaughtUpForTests();
        try
        {
            ProcedurePlanLocator.ClockForTests = new FixedClock(Base);
            Assert.True(worker.TryStartProcedurePlanLocatorCatchUp(ct));
            var started = worker.ProcedurePlanLocatorCatchUpForTests!;
            await started.WaitAsync(ct);
            Assert.False(ProcedurePlanLocator.NeedsCatchUp);
            Assert.Equal(1, await rig.BatchAsync(Base.AddMinutes(10), "0x1201", "s1", ct));

            ProcedurePlanLocator.UpsertSqlOverride = "SELECT 1 / 0 WHERE $1::integer IS NOT NULL AND $2::timestamp IS NOT NULL";
            Assert.Equal(-1, await rig.BatchAsync(Base.AddMinutes(20), "0x1201", "s2", ct));
            ProcedurePlanLocator.UpsertSqlOverride = null;
            Assert.True(ProcedurePlanLocator.LostWriteOutstanding);
            Assert.Equal((Base.AddMinutes(10), "s1"), await rig.RowAsync("0x1201", ct));
            Assert.False(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
            await rig.AssertDevEqualAsync("0x1201", expectPlan: true, ct);

            ProcedurePlanLocator.ClockForTests = new FixedClock(Base.AddHours(2));
            await HourlyPassAsync(worker, ct);
            var relaunched = worker.ProcedurePlanLocatorCatchUpForTests!;
            Assert.NotSame(started, relaunched);
            await relaunched.WaitAsync(ct);
        }
        finally
        {
            ProcedurePlanLocator.UpsertSqlOverride = null;
            ProcedurePlanLocator.ClockForTests = null;
            await DrainAsync(worker.ProcedurePlanLocatorCatchUpForTests);
        }

        Assert.False(ProcedurePlanLocator.LostWriteOutstanding);
        Assert.False(ProcedurePlanLocator.NeedsCatchUp);
        Assert.Equal((Base.AddMinutes(20), "s2"), await rig.RowAsync("0x1201", ct));
        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x1201", expectPlan: true, ct);
    }

    /* #10442: a catch-up that runs to completion while a batch with a lost locator write is still open cannot see that batch's rows. The lost
       write counts only once the batch commits, so that catch-up heals nothing: the read stays on dev's walk, and the next catch-up heals it. */
    [Fact]
    public async Task ACatchUpThatEndsBeforeALostWritesBatchCommits_LeavesItOutstanding_AndTheNextCatchUpHealsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("c1", ct);
        await rig.DimAsync("c2", ct);
        ProcedurePlanLocator.ResetLostWritesForTests();
        ProcedurePlanLocator.ResetCaughtUpForTests();
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base), ct);
        Assert.Equal(1, await rig.BatchAsync(Base.AddMinutes(10), "0x1301", "c1", ct));

        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            ProcedurePlanLocator.UpsertSqlOverride = "SELECT 1 / 0 WHERE $1::integer IS NOT NULL AND $2::timestamp IS NOT NULL";
            ProcedurePlanLocator.LostWriteHookForTests = async token =>
            {
                failed.TrySetResult();
                await release.Task.WaitAsync(token);
            };
            var batch = rig.BatchAsync(Base.AddMinutes(20), "0x1301", "c2", ct);
            await failed.Task.WaitAsync(ct);

            await using (var other = await rig.NewConnectionAsync(ct))
            {
                await ProcedurePlanLocator.CatchUpAsync(other, null, new FixedClock(Base.AddMinutes(30)), ct);
            }

            release.TrySetResult();
            Assert.Equal(-1, await batch);
        }
        finally
        {
            release.TrySetResult();
            ProcedurePlanLocator.LostWriteHookForTests = null;
            ProcedurePlanLocator.UpsertSqlOverride = null;
        }

        Assert.True(ProcedurePlanLocator.NeedsCatchUp);
        Assert.Equal((Base.AddMinutes(10), "c1"), await rig.RowAsync("0x1301", ct));
        Assert.False(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x1301", expectPlan: true, ct);

        Assert.Equal(1, await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base.AddHours(2)), ct));
        Assert.False(ProcedurePlanLocator.NeedsCatchUp);
        Assert.Equal((Base.AddMinutes(20), "c2"), await rig.RowAsync("0x1301", ct));
        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x1301", expectPlan: true, ct);
    }

    /* #10442: the runner's own batch write (DarlingCollectorRunner.WriteBatchAsync, through the totals writer's harness). A failed locator write
       lets the batch commit, and the runner counts it after that commit, so the read waits for a catch-up. */
    [Fact]
    public async Task TheRunnersBatchWrite_CountsALostLocatorWrite_OnceTheBatchCommits()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await ProcedureStatsTotalsWriterLiveTests.Rig.OpenAsync(-1044201, "PlanLocatorRunner", ct);
        ProcedurePlanLocator.ResetLostWritesForTests();
        ProcedurePlanLocator.ResetCaughtUpForTests();
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(ProcedureStatsTotalsWriterLiveTests.T0), ct);
        Assert.False(ProcedurePlanLocator.NeedsCatchUp);

        try
        {
            ProcedurePlanLocator.UpsertSqlOverride = "SELECT 1 / 0 WHERE $1::integer IS NOT NULL AND $2::timestamp IS NOT NULL";
            Assert.Equal(1, await rig.WriteAsync(
                ProcedureStatsTotalsWriterLiveTests.T0.AddMinutes(1), [ProcedureStatsTotalsWriterLiveTests.Row("DbA", "p1", 100, 1, 60)], ct));
        }
        finally
        {
            ProcedurePlanLocator.UpsertSqlOverride = null;
        }

        Assert.Equal(1L, await ScalarOnAsync<long>(rig.Connection, "SELECT count(*) FROM collect.procedure_stats", ct));
        Assert.Equal(0L, await ScalarOnAsync<long>(rig.Connection, "SELECT count(*) FROM collect.procedure_plan_locator", ct));
        Assert.Equal(1L, ProcedurePlanLocator.LostWrites);
        Assert.True(ProcedurePlanLocator.NeedsCatchUp);
    }

    /* #10442: a batch whose commit throws, here at a deferred constraint trigger that refuses it, still counts its lost locator write. A commit
       that throws may have committed on the server, so the read waits for a catch-up either way; one that really failed costs one more walk. */
    [Fact]
    public async Task TheRunnersBatchWrite_WhoseCommitThrows_StillCountsItsLostLocatorWrite()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await ProcedureStatsTotalsWriterLiveTests.Rig.OpenAsync(-1044202, "PlanLocatorRunnerCommit", ct);
        ProcedurePlanLocator.ResetLostWritesForTests();
        ProcedurePlanLocator.ResetCaughtUpForTests();
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(ProcedureStatsTotalsWriterLiveTests.T0), ct);
        Assert.False(ProcedurePlanLocator.NeedsCatchUp);
        await ExecOnAsync(
            rig.Connection,
            "CREATE FUNCTION public.refuse_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the test refuses this commit'; END $$; " +
            "CREATE CONSTRAINT TRIGGER refuse_at_commit AFTER INSERT ON collect.procedure_stats DEFERRABLE INITIALLY DEFERRED " +
            "FOR EACH ROW EXECUTE FUNCTION public.refuse_at_commit()",
            ct);

        Exception? thrown;
        try
        {
            ProcedurePlanLocator.UpsertSqlOverride = "SELECT 1 / 0 WHERE $1::integer IS NOT NULL AND $2::timestamp IS NOT NULL";
            thrown = await Record.ExceptionAsync(() => rig.WriteAsync(
                ProcedureStatsTotalsWriterLiveTests.T0.AddMinutes(1), [ProcedureStatsTotalsWriterLiveTests.Row("DbA", "p1", 100, 1, 60)], ct));
        }
        finally
        {
            ProcedurePlanLocator.UpsertSqlOverride = null;
        }

        Assert.NotNull(thrown);
        Assert.Equal(0L, await ScalarOnAsync<long>(rig.Connection, "SELECT count(*) FROM collect.procedure_stats", ct));
        Assert.Equal(1L, ProcedurePlanLocator.LostWrites);
        Assert.True(ProcedurePlanLocator.NeedsCatchUp);
    }

    private static async Task<T> ScalarOnAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task ExecOnAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /* #10482: a catch-up slice takes locator row locks only in its short write. Held after its read, on its open transaction, it holds none, so
       the collector's locator write for a key the slice read completes inside a short deadline and no write is lost. Released, the slice's write
       keeps the newer of the two rows for each key: the batch's for 0x1501, the slice's for 0x1502. */
    [Fact]
    public async Task ACollectorWrite_WhileASliceIsHeldAfterItsRead_CompletesInsideItsDeadline_AndTheNewerRowWins()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        foreach (var digest in new[] { "s1", "s2", "b1", "b2" })
        {
            await rig.DimAsync(digest, ct);
        }

        ProcedurePlanLocator.ResetLostWritesForTests();
        ProcedurePlanLocator.ResetCaughtUpForTests();

        /* Rows an older build wrote, with no locator row. */
        await rig.RawAsync(Base, "0x1501", digest: "s1", ct);
        await rig.RawAsync(Base.AddMinutes(2), "0x1502", digest: "s2", ct);

        var read = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<int>? catchUp = null;
        try
        {
            ProcedurePlanLocator.SliceWriteHookForTests = async token =>
            {
                read.TrySetResult();
                await release.Task.WaitAsync(token);
            };
            catchUp = CatchUpOnOwnConnectionAsync(rig, Clock, ct);
            await read.Task.WaitAsync(ct);

            Assert.Equal(1, await rig.BatchAsync(Base.AddMinutes(1), "0x1501", "b1", ct, commandTimeoutSeconds: 5));
            Assert.Equal(1, await rig.BatchAsync(Base.AddMinutes(1).AddSeconds(1), "0x1502", "b2", ct, commandTimeoutSeconds: 5));
            Assert.Equal(0L, ProcedurePlanLocator.LostWrites);

            release.TrySetResult();
            Assert.Equal(1, await catchUp);
        }
        finally
        {
            release.TrySetResult();
            ProcedurePlanLocator.SliceWriteHookForTests = null;
            await DrainAsync(catchUp);
        }

        Assert.False(ProcedurePlanLocator.NeedsCatchUp);
        Assert.Equal((Base.AddMinutes(1), "b1"), await rig.RowAsync("0x1501", ct));
        Assert.Equal((Base.AddMinutes(2), "s2"), await rig.RowAsync("0x1502", ct));
        await rig.AssertDevEqualAsync("0x1501", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x1502", expectPlan: true, ct);
    }

    /* #10482: a key the collector already wrote is left out of the slice's write before any lock is taken: 0x1601 has the same plan stored
       within the heartbeat, 0x1602 has a stored time at or after the slice's. Another transaction holds both rows FOR UPDATE, as an open batch
       holds the keys it wrote, and the catch-up still finishes inside its budget, leaves both rows as they are, and writes the one key it moves. */
    [Fact]
    public async Task KeysTheCollectorAlreadyWrote_AreLeftOutOfTheSliceWrite_AndNeverLocked()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        foreach (var digest in new[] { "h1", "n1", "n2", "m1" })
        {
            await rig.DimAsync(digest, ct);
        }

        ProcedurePlanLocator.ResetLostWritesForTests();
        ProcedurePlanLocator.ResetCaughtUpForTests();
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base), ct);

        Assert.Equal(1, await rig.BatchAsync(Base.AddMinutes(1), "0x1601", "h1", ct));
        await rig.RawAsync(Base.AddMinutes(2), "0x1601", digest: "h1", ct);
        await rig.RawAsync(Base.AddMinutes(2), "0x1602", digest: "n1", ct);
        Assert.Equal(1, await rig.BatchAsync(Base.AddMinutes(3), "0x1602", "n2", ct));
        await rig.RawAsync(Base.AddMinutes(2), "0x1603", digest: "m1", ct);

        await using (var holder = await rig.NewConnectionAsync(ct))
        await using (var held = await holder.BeginTransactionAsync(ct))
        {
            Assert.Equal(2L, await ScalarOnAsync<long>(
                holder,
                "WITH locked AS (SELECT 1 FROM collect.procedure_plan_locator WHERE sql_handle IN ('0x1601', '0x1602') FOR UPDATE) SELECT count(*) FROM locked",
                ct));
            Assert.Equal(1, await CatchUpOnOwnConnectionAsync(rig, new FixedClock(Base.AddHours(1)), ct, budgetSeconds: 10));
            await held.RollbackAsync(ct);
        }

        Assert.Equal((Base.AddMinutes(1), "h1"), await rig.RowAsync("0x1601", ct));
        Assert.Equal((Base.AddMinutes(3), "n2"), await rig.RowAsync("0x1602", ct));
        Assert.Equal((Base.AddMinutes(2), "m1"), await rig.RowAsync("0x1603", ct));
        await rig.AssertDevEqualAsync("0x1601", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x1602", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x1603", expectPlan: true, ct);
    }

    /* #10482: the fault paths of one slice. A read that outlasts the budget (behind a lock on procedure_stats taken once the slices are listed)
       and a write that does (behind another transaction's uncommitted row for a key the slice moves) each fail the catch-up with the first
       slice's warning, roll the slice back whole, the key written before the wait included, and move no mark. The next catch-up takes the rows. */
    [Fact]
    public async Task ASliceWhoseReadOrWriteOutlastsTheBudget_FailsTheCatchUp_RollsBackWhole_AndMovesNoMark()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("t1", ct);
        await rig.DimAsync("t2", ct);
        ProcedurePlanLocator.ResetLostWritesForTests();
        ProcedurePlanLocator.ResetCaughtUpForTests();
        await rig.RawAsync(Base, "0x1701", digest: "t1", ct);
        await rig.RawAsync(Base.AddMinutes(1), "0x1702", digest: "t2", ct);

        const string StateSql = "SELECT coalesce(high_water::text, '-') || '|' || coalesce(backfill_cursor::text, '-') FROM collect.procedure_plan_locator_state WHERE id = 1";
        const string CountSql = "SELECT count(*) FROM collect.procedure_plan_locator";
        var logger = new WarningCounter();
        await using var holder = await rig.NewConnectionAsync(ct);

        NpgsqlTransaction? lockTable = null;
        try
        {
            ProcedurePlanLocator.SliceHookForTests = async token =>
            {
                lockTable = await holder.BeginTransactionAsync(token);
                await ExecOnAsync(holder, "LOCK TABLE collect.procedure_stats IN ACCESS EXCLUSIVE MODE", token);
            };
            await using var own = await rig.NewConnectionAsync(ct);
            var thrown = await Record.ExceptionAsync(() => ProcedurePlanLocator.CatchUpAsync(own, logger, Clock, ct, budgetSeconds: 2));
            Assert.True(IsTimeout(thrown), "the held read did not time out: " + thrown);
        }
        finally
        {
            ProcedurePlanLocator.SliceHookForTests = null;
            if (lockTable is not null)
            {
                await lockTable.RollbackAsync(ct);
            }
        }

        Assert.Equal(1, logger.Warnings);
        Assert.Equal(0L, await rig.ScalarAsync<long>(CountSql, ct));
        Assert.Equal("-|-", await rig.ScalarAsync<string>(StateSql, ct));

        await using (var lockRow = await holder.BeginTransactionAsync(ct))
        {
            await ExecOnAsync(
                holder,
                "INSERT INTO collect.procedure_plan_locator (server_id, sql_handle, collection_time, query_plan_digest) VALUES (7, '0x1702', '2026-11-29 00:00:00', NULL)",
                ct);
            await using (var own = await rig.NewConnectionAsync(ct))
            {
                var thrown = await Record.ExceptionAsync(() => ProcedurePlanLocator.CatchUpAsync(own, logger, Clock, ct, budgetSeconds: 2));
                Assert.True(IsTimeout(thrown), "the held write did not time out: " + thrown);
            }

            await lockRow.RollbackAsync(ct);
        }

        Assert.Equal(2, logger.Warnings);
        Assert.Equal(0L, await rig.ScalarAsync<long>(CountSql, ct));
        Assert.Equal("-|-", await rig.ScalarAsync<string>(StateSql, ct));

        Assert.Equal(2, await ProcedurePlanLocator.CatchUpAsync(rig.Connection, logger, Clock, ct));
        Assert.Equal(2, logger.Warnings);
        Assert.Equal((Base, "t1"), await rig.RowAsync("0x1701", ct));
        Assert.Equal((Base.AddMinutes(1), "t2"), await rig.RowAsync("0x1702", ct));
        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x1701", expectPlan: true, ct);
        await rig.AssertDevEqualAsync("0x1702", expectPlan: true, ct);
    }

    /* #10482: a collector's locator write that fails while a slice is held after its read counts as lost once its batch commits. That catch-up
       started before the loss, so it heals nothing and the read stays on dev's walk; the next catch-up takes the batch's row and heals it. */
    [Fact]
    public async Task ALocatorWriteLostWhileASliceIsHeld_StaysOutstanding_AndTheNextCatchUpHealsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("l1", ct);
        await rig.DimAsync("l2", ct);
        ProcedurePlanLocator.ResetLostWritesForTests();
        ProcedurePlanLocator.ResetCaughtUpForTests();
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base), ct);
        await rig.RawAsync(Base.AddMinutes(1), "0x1801", digest: "l1", ct);

        var read = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<int>? catchUp = null;
        try
        {
            ProcedurePlanLocator.SliceWriteHookForTests = async token =>
            {
                read.TrySetResult();
                await release.Task.WaitAsync(token);
            };
            catchUp = CatchUpOnOwnConnectionAsync(rig, new FixedClock(Base.AddMinutes(30)), ct);
            await read.Task.WaitAsync(ct);

            ProcedurePlanLocator.UpsertSqlOverride = "SELECT 1 / 0 WHERE $1::integer IS NOT NULL AND $2::timestamp IS NOT NULL";
            Assert.Equal(-1, await rig.BatchAsync(Base.AddMinutes(5), "0x1801", "l2", ct, commandTimeoutSeconds: 5));
            ProcedurePlanLocator.UpsertSqlOverride = null;
            Assert.Equal(1L, ProcedurePlanLocator.LostWrites);

            release.TrySetResult();
            Assert.Equal(1, await catchUp);
        }
        finally
        {
            release.TrySetResult();
            ProcedurePlanLocator.SliceWriteHookForTests = null;
            ProcedurePlanLocator.UpsertSqlOverride = null;
            await DrainAsync(catchUp);
        }

        Assert.True(ProcedurePlanLocator.NeedsCatchUp);
        Assert.Equal((Base.AddMinutes(1), "l1"), await rig.RowAsync("0x1801", ct));
        Assert.False(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x1801", expectPlan: true, ct);

        Assert.Equal(1, await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base.AddHours(2)), ct));
        Assert.False(ProcedurePlanLocator.NeedsCatchUp);
        Assert.Equal((Base.AddMinutes(5), "l2"), await rig.RowAsync("0x1801", ct));
        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x1801", expectPlan: true, ct);
    }

    /// <summary>A catch-up on a connection of its own, as the post-start catch-up runs, so a test can hold it while another connection writes.</summary>
    private static async Task<int> CatchUpOnOwnConnectionAsync(Rig rig, TimeProvider clock, CancellationToken ct, int budgetSeconds = ProcedurePlanLocator.CatchUpBudgetSeconds)
    {
        await using var connection = await rig.NewConnectionAsync(ct);
        return await ProcedurePlanLocator.CatchUpAsync(connection, null, clock, ct, budgetSeconds);
    }

    /// <summary>The product's own timeout shapes: Npgsql's command timeout, or the server's cancel of the statement.</summary>
    private static bool IsTimeout(Exception? ex) =>
        ex is TimeoutException || ex?.InnerException is TimeoutException || ex is PostgresException { SqlState: PostgresErrorCodes.QueryCanceled };

    /// <summary>Counts the warnings a catch-up logs.</summary>
    private sealed class WarningCounter : Microsoft.Extensions.Logging.ILogger
    {
        private int _warnings;

        public int Warnings => Volatile.Read(ref _warnings);

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(
            Microsoft.Extensions.Logging.LogLevel logLevel,
            Microsoft.Extensions.Logging.EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (logLevel == Microsoft.Extensions.Logging.LogLevel.Warning)
            {
                Interlocked.Increment(ref _warnings);
            }
        }
    }

    /* #10442 review S3: a locator row whose digest has no dimension content is found but cannot be resolved; the read takes dev's walk, which
       answers with the older row's plan. */
    [Fact]
    public async Task ALocatorRowThatCannotBeResolved_TakesDevsWalk()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("k1", ct);
        ProcedurePlanLocator.ResetLostWritesForTests();
        await ProcedurePlanLocator.CatchUpAsync(rig.Connection, null, new FixedClock(Base), ct);
        Assert.Equal(1, await rig.BatchAsync(Base.AddMinutes(10), "0x1301", "k1", ct));
        Assert.Equal(1, await rig.BatchAsync(Base.AddMinutes(20), "0x1301", "k2", ct));

        Assert.Equal((Base.AddMinutes(20), "k2"), await rig.RowAsync("0x1301", ct));
        Assert.Equal(0L, await rig.ScalarAsync<long>("SELECT count(*) FROM collect.query_plan_dim WHERE digest = convert_to('k2', 'UTF8')", ct));
        Assert.True(await ProcedurePlanLocator.IsCaughtUpAsync(rig.DataSource, 20, ct));
        await rig.AssertDevEqualAsync("0x1301", expectPlan: true, ct);
    }

    /* #10442 review S3: a stop while the catch-up is held in its first slice. The shutdown drain takes the run, the stop cancels it, the drain
       returns once it has ended, and no launch starts after the drain took it. */
    [Fact]
    public async Task AStopWhileTheCatchUpIsHeld_CancelsIt_AndTheShutdownDrainReturns()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("y1", ct);
        await rig.RawAsync(Base, "0x1501", digest: "y1", ct);
        var worker = NewWorker(rig);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = 0;
        ProcedurePlanLocator.ResetCaughtUpForTests();
        ProcedurePlanLocator.SliceHookForTests = async token =>
        {
            entered.TrySetResult();
            try
            {
                await release.Task.WaitAsync(token);
            }
            catch (OperationCanceledException)
            {
                Interlocked.Exchange(ref cancelled, 1);
                throw;
            }
        };
        Task? held = null;
        try
        {
            Assert.True(worker.TryStartProcedurePlanLocatorCatchUp(stop.Token));
            held = worker.ProcedurePlanLocatorCatchUpForTests!;
            await entered.Task.WaitAsync(ct);

            var inFlight = new List<Task>();
            worker.CloseProcedurePlanLocatorCatchUpInto(inFlight);
            Assert.Same(held, Assert.Single(inFlight));

            stop.Cancel();
            await worker.DrainInFlightAsync(inFlight);
            Assert.True(held.IsCompleted);
            Assert.Equal(1, Volatile.Read(ref cancelled));

            Assert.False(worker.TryRelaunchProcedurePlanLocatorCatchUp(ct));
            Assert.False(worker.TryStartProcedurePlanLocatorCatchUp(ct));
            Assert.Same(held, worker.ProcedurePlanLocatorCatchUpForTests);
        }
        finally
        {
            ProcedurePlanLocator.SliceHookForTests = null;
            release.TrySetResult();
            await stop.CancelAsync();
            await DrainAsync(held);
        }

        Assert.False(ProcedurePlanLocator.CaughtUpThisProcess);
        Assert.True(await rig.ScalarAsync<bool>("SELECT high_water IS NULL AND backfill_cursor IS NULL FROM collect.procedure_plan_locator_state WHERE id = 1", ct));
    }

    /* #10442: the hourly mark shares the read's predicate. After a lost write, an hourly pass leaves the mark where it was, so the catch-up it
       launches (held here in its first slice) still walks the lost batch; once that catch-up has walked every slice, the next hourly pass moves
       the mark. */
    [Fact]
    public async Task ALostWrite_HoldsTheHourlyMark_UntilAHealingCatchUpHasWalkedEverySlice()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await Rig.OpenAsync(ct);
        await rig.DimAsync("t1", ct);
        var worker = NewWorker(rig);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ProcedurePlanLocator.ResetLostWritesForTests();
        ProcedurePlanLocator.ResetCaughtUpForTests();
        try
        {
            ProcedurePlanLocator.ClockForTests = new FixedClock(Base);
            Assert.True(worker.TryStartProcedurePlanLocatorCatchUp(ct));
            var started = worker.ProcedurePlanLocatorCatchUpForTests!;
            await started.WaitAsync(ct);
            Assert.Equal(Base, await rig.ScalarAsync<DateTime>(MarkStateSql, ct));

            ProcedurePlanLocator.UpsertSqlOverride = "SELECT 1 / 0 WHERE $1::integer IS NOT NULL AND $2::timestamp IS NOT NULL";
            Assert.Equal(-1, await rig.BatchAsync(Base.AddHours(2), "0x1401", "t1", ct));
            ProcedurePlanLocator.UpsertSqlOverride = null;
            Assert.True(ProcedurePlanLocator.LostWriteOutstanding);

            ProcedurePlanLocator.SliceHookForTests = async token =>
            {
                entered.TrySetResult();
                await release.Task.WaitAsync(token);
            };
            ProcedurePlanLocator.ClockForTests = new FixedClock(Base.AddHours(5));
            await HourlyPassWithMarkAsync(worker, ct);
            Assert.Equal(Base, await rig.ScalarAsync<DateTime>(MarkStateSql, ct));

            var healing = worker.ProcedurePlanLocatorCatchUpForTests!;
            Assert.NotSame(started, healing);
            await entered.Task.WaitAsync(ct);
            Assert.True(ProcedurePlanLocator.LostWriteOutstanding);
            Assert.Equal(Base, await rig.ScalarAsync<DateTime>(MarkStateSql, ct));

            release.SetResult();
            await healing.WaitAsync(ct);
            ProcedurePlanLocator.SliceHookForTests = null;
            Assert.False(ProcedurePlanLocator.LostWriteOutstanding);
            Assert.Equal((Base.AddHours(2), "t1"), await rig.RowAsync("0x1401", ct));
            Assert.Equal(Base.AddHours(5), await rig.ScalarAsync<DateTime>(MarkStateSql, ct));

            ProcedurePlanLocator.ClockForTests = new FixedClock(Base.AddHours(8));
            await HourlyPassWithMarkAsync(worker, ct);
            Assert.Same(healing, worker.ProcedurePlanLocatorCatchUpForTests);
            Assert.Equal(Base.AddHours(8) - ProcedurePlanLocator.CatchUpOverlap, await rig.ScalarAsync<DateTime>(MarkStateSql, ct));
        }
        finally
        {
            ProcedurePlanLocator.UpsertSqlOverride = null;
            ProcedurePlanLocator.SliceHookForTests = null;
            ProcedurePlanLocator.ClockForTests = null;
            release.TrySetResult();
            await DrainAsync(worker.ProcedurePlanLocatorCatchUpForTests);
        }

        await rig.AssertDevEqualAsync("0x1401", expectPlan: true, ct);
    }

    private const string MarkStateSql = "SELECT high_water FROM collect.procedure_plan_locator_state WHERE id = 1";

    private const string CutStateSql = "SELECT high_water IS NULL AND backfill_cursor IS NOT NULL FROM collect.procedure_plan_locator_state WHERE id = 1";

    private const string DoneStateSql = "SELECT high_water IS NOT NULL AND backfill_cursor IS NULL FROM collect.procedure_plan_locator_state WHERE id = 1";

    /// <summary>A worker with no collectors, on the rig's store, so a test can drive its catch-up launcher and its hourly pass.</summary>
    private static DarlingWorker NewWorker(Rig rig) => new(
        NullLogger<DarlingWorker>.Instance,
        NullLoggerFactory.Instance,
        new McpRuntimeState(),
        new WebRuntimeState(),
        new MonitoredServerRegistryState(),
        new CollectorRuntimeState(),
        new WebTlsCertificateState(),
        new BaselineCache(),
        new ReadLatencyAccumulator())
    {
        StoreForTests = rig.DataSource,
    };

    /// <summary>
    /// The worker's hourly store-object pass, as the first one after a start whose own pass ran every step, on a store without TimescaleDB, so
    /// it runs no step and opens no connection for them: what is left is the pass's own tail, the catch-up relaunch among it.
    /// </summary>
    private static Task HourlyPassAsync(DarlingWorker worker, CancellationToken ct) =>
        worker.RunFirstHourlyConvergenceForTestsAsync(DarlingWorker.StoreObjectConvergence.Select(s => s.Name), timescaleAvailable: false, ct);

    /// <summary>The same pass with the locator's hourly mark step selected, so it runs the mark, then the catch-up relaunch.</summary>
    private static Task HourlyPassWithMarkAsync(DarlingWorker worker, CancellationToken ct) =>
        worker.RunFirstHourlyConvergenceForTestsAsync(
            DarlingWorker.StoreObjectConvergence.Select(s => s.Name).Where(name => name != LocatorMarkStep), timescaleAvailable: false, ct);

    private const string LocatorMarkStep = "procedure plan locator mark";

    /// <summary>Waits out a catch-up a failed assertion left running, so the scratch database drops with no session on it.</summary>
    private static async Task DrainAsync(Task? run)
    {
        if (run is null)
        {
            return;
        }

        try
        {
            await run;
        }
        catch (Exception)
        {
            /* The assertion that failed is the test's answer. */
        }
    }

    private static string Stamp(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", System.Globalization.CultureInfo.InvariantCulture);

    private sealed class FixedClock(DateTime utc) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => new(DateTime.SpecifyKind(utc, DateTimeKind.Utc));
    }

    private sealed class Rig : IAsyncDisposable
    {
        private long _collectionId = 1;

        public required ScratchPostgres Scratch { get; init; }

        public required NpgsqlDataSource DataSource { get; init; }

        public required NpgsqlConnection Connection { get; init; }

        public static async Task<Rig> OpenAsync(CancellationToken ct)
        {
            var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
            var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            return new Rig { Scratch = scratch, DataSource = NpgsqlDataSource.Create(scratch.ConnectionString), Connection = connection };
        }

        /// <summary>A connection of its own from <see cref="DataSource"/>, as the post-start catch-up opens one; the caller disposes it.</summary>
        public async Task<NpgsqlConnection> NewConnectionAsync(CancellationToken ct) => await DataSource.OpenConnectionAsync(ct);

        /// <summary>One procedure_stats row, as an older build or a pre-#1767 build stored it: no locator write.</summary>
        public Task RawAsync(DateTime time, string handle, string? digest, CancellationToken ct, string? inlineXml = null) =>
            InsertRawAsync(Connection, null, time, handle, digest, inlineXml, ct);

        /// <summary>
        /// One batch of one row, then the product's locator write on the same transaction, then the commit, and a lost write counted after it,
        /// as the runner's batch write does.
        /// </summary>
        public async Task<int> BatchAsync(DateTime time, string handle, string digest, CancellationToken ct, int commandTimeoutSeconds = 30)
        {
            await using var transaction = await Connection.BeginTransactionAsync(ct);
            await InsertRawAsync(Connection, transaction, time, handle, digest, null, ct);
            var written = await ProcedurePlanLocator.TryWriteBatchAsync(Connection, transaction, ServerId, time, 1, commandTimeoutSeconds, null, "srv", ct);
            await transaction.CommitAsync(ct);
            if (written < 0)
            {
                ProcedurePlanLocator.CountLostWrite();
            }

            return written;
        }

        public Task DimAsync(string digest, CancellationToken ct) => ExecAsync(
            "INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES (convert_to('" + digest + "', 'UTF8'), " +
            "'<ShowPlanXML>" + digest + "</ShowPlanXML>', now()) ON CONFLICT DO NOTHING", ct);

        public async Task ExecAsync(string sql, CancellationToken ct)
        {
            await using var command = new NpgsqlCommand(sql, Connection);
            await command.ExecuteNonQueryAsync(ct);
        }

        public async Task<T> ScalarAsync<T>(string sql, CancellationToken ct)
        {
            await using var command = new NpgsqlCommand(sql, Connection);
            return (T)(await command.ExecuteScalarAsync(ct))!;
        }

        public async Task<(DateTime, string?)> RowAsync(string handle, CancellationToken ct)
        {
            await using var command = new NpgsqlCommand(
                "SELECT collection_time, convert_from(query_plan_digest, 'UTF8') FROM collect.procedure_plan_locator WHERE server_id = 7 AND sql_handle = $1", Connection);
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = handle });
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), "the locator has no row for " + handle);
            return (reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetString(1));
        }

        public async Task<List<string>> LocatorAsync(CancellationToken ct)
        {
            var rows = new List<string>();
            await using var command = new NpgsqlCommand(
                "SELECT server_id || '|' || sql_handle || '|' || collection_time || '|' || coalesce(encode(query_plan_digest, 'hex'), '-') FROM collect.procedure_plan_locator ORDER BY 1", Connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add(reader.GetString(0));
            }

            return rows;
        }

        /// <summary>The product read equals dev's walk over the same rows, through the same statement filter.</summary>
        public async Task AssertDevEqualAsync(string handle, bool expectPlan, CancellationToken ct)
        {
            string? dev;
            await using (var command = DataSource.CreateCommand(DarlingStoredPlanReader.ProcedurePlanXmlBySqlHandleSql))
            {
                command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
                command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = handle });
                await using var reader = await command.ExecuteReaderAsync(ct);
                dev = await reader.ReadAsync(ct)
                    ? PayloadDimensions.ResolveContent(reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1))
                    : null;
            }

            var read = await DarlingStoredPlanReader.GetProcedurePlanXmlBySqlHandleAsync(DataSource, ServerId, handle, cancellationToken: ct);
            Assert.Equal(SensitiveStatements.Xml(dev, int.MaxValue), read);
            Assert.Equal(expectPlan, read is not null);
        }

        private async Task InsertRawAsync(
            NpgsqlConnection connection, NpgsqlTransaction? transaction, DateTime time, string handle, string? digest, string? inlineXml, CancellationToken ct)
        {
            await using var command = new NpgsqlCommand(
                "INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, sql_handle, query_plan_digest, query_plan_xml) " +
                "VALUES ($1, $2, 7, 'srv', $3, CASE WHEN $4::text IS NULL THEN NULL ELSE convert_to($4::text, 'UTF8') END, $5)", connection, transaction);
            command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = _collectionId++ });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(time, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = handle });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)digest ?? DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)inlineXml ?? DBNull.Value });
            await command.ExecuteNonQueryAsync(ct);
        }

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await DataSource.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }
}
