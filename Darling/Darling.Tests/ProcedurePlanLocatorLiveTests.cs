/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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

        var worker = new DarlingWorker(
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

        /// <summary>One batch of one row, then the product's locator write on the same transaction, then the commit.</summary>
        public async Task<int> BatchAsync(DateTime time, string handle, string digest, CancellationToken ct)
        {
            await using var transaction = await Connection.BeginTransactionAsync(ct);
            await InsertRawAsync(Connection, transaction, time, handle, digest, null, ct);
            var written = await ProcedurePlanLocator.TryWriteBatchAsync(Connection, transaction, ServerId, time, 1, 30, null, "srv", ct);
            await transaction.CommitAsync(ct);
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
