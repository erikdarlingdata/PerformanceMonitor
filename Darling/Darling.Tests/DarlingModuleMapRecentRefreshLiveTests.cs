/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The module map's refresh watermark and the 15-minute incremental refresh that advances it (#4605). The watermark
/// is the largest <c>procedure_stats.collection_time</c> a refresh has read, written in the same statement as the
/// map upsert; the 15-minute refresh reads from ten minutes behind it so a row committed late is still picked up.
/// Every fact mints its own scratch store, seeds at a fixed past anchor, and passes the clock explicitly, so none
/// reads the wall clock and none touches another class's rows.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingModuleMapRecentRefreshLiveTests
{
    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the module map's incremental refresh pins (each mints its own scratch database).";

    private const string Server = "modmap-recent";

    private static readonly DateTime Anchor = new(2026, 1, 10, 12, 0, 0, DateTimeKind.Unspecified);

    private static long s_collectionId = 7_000_000L;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task RunLiveAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await DarlingModuleMap.EnsureTableAsync(connection, null, ct));
        var bodySucceeded = false;
        try
        {
            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    private static async Task InsertProcAsync(NpgsqlConnection c, DateTime t, string sqlHandle, string objectName, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle)
VALUES ($1,$2,1,$3,'TestDb','dbo',$4,$5)", c);
        cmd.Parameters.AddWithValue(Interlocked.Increment(ref s_collectionId));
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = t });
        cmd.Parameters.AddWithValue(Server);
        cmd.Parameters.AddWithValue(objectName);
        cmd.Parameters.AddWithValue(sqlHandle);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        var value = await cmd.ExecuteScalarAsync(ct);
        return value is DBNull ? null : value;
    }

    private static async Task ExecAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string?> ObjectNameForAsync(NpgsqlConnection c, string sqlHandle, CancellationToken ct) =>
        (string?)await ScalarAsync(c, $"SELECT object_name FROM collect.module_map WHERE server_name = '{Server}' AND sql_handle = '{sqlHandle}'", ct);

    /// <summary>The second argument of every refresh below: a clock a fixed hour past the anchor, far inside the
    /// two-day lookback of every seed.</summary>
    private static DateTime Now => Anchor.AddHours(1);

    [Fact]
    public async Task TheWatermark_AdvancesWithEachRefresh_AndNeverMovesBack()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await InsertProcAsync(connection, Anchor, "0xRECENT_A", "alpha", ct);
            Assert.Equal(1, await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct));
            Assert.Equal(Anchor, await DarlingModuleMap.ReadWatermarkAsync(connection, ct));

            /* A newer row moves it forward. */
            await InsertProcAsync(connection, Anchor.AddMinutes(30), "0xRECENT_A", "alpha", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct);
            Assert.Equal(Anchor.AddMinutes(30), await DarlingModuleMap.ReadWatermarkAsync(connection, ct));

            /* The newest source rows age out and only an older one is left inside the read window. That run's
               own maximum is BEHIND the stored watermark; the stored one must hold. */
            await ExecAsync(connection, "DELETE FROM collect.procedure_stats", ct);
            await InsertProcAsync(connection, Anchor.AddMinutes(25), "0xRECENT_A", "alpha", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct);
            Assert.Equal(Anchor.AddMinutes(30), await DarlingModuleMap.ReadWatermarkAsync(connection, ct));

            /* The daily refresh obeys the same rule: its window holds only the older row. It runs on the explicit
               clock: on the wall clock the 2026-01 anchor is past the lookback floor, and #5729 moves a watermark
               over an empty span up to that floor. */
            await DarlingModuleMap.RefreshFromWatermarkOrFullAsync(connection, null, Now, DarlingModuleMap.DailyRepairSlack, "module_map daily refresh", cancellationToken: ct);
            Assert.Equal(Anchor.AddMinutes(30), await DarlingModuleMap.ReadWatermarkAsync(connection, ct));
        });
    }

    [Fact]
    public async Task ARowStampedInTheFuture_NeverCarriesTheWatermarkPastTheStoresClock()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            var wall = DateTime.UtcNow;
            var future = DateTime.SpecifyKind(wall.AddDays(1), DateTimeKind.Unspecified);
            await InsertProcAsync(connection, future, "0xRECENT_FUTURE", "ahead", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, wall, ct);

            var watermark = await DarlingModuleMap.ReadWatermarkAsync(connection, ct);
            Assert.NotNull(watermark);
            Assert.True(watermark <= DateTime.UtcNow.AddSeconds(5), $"the watermark {watermark:O} ran ahead of the store's clock");

            /* The next 15-minute refresh still picks up a row stamped now. */
            var current = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Unspecified);
            await InsertProcAsync(connection, current, "0xRECENT_NOW", "current", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, DateTime.UtcNow, ct);
            Assert.Equal("current", await ObjectNameForAsync(connection, "0xRECENT_NOW", ct));
            Assert.True(await DarlingModuleMap.ReadWatermarkAsync(connection, ct) <= DateTime.UtcNow.AddSeconds(5));
        });
    }

    [Fact]
    public async Task AWatermarkAnOlderBuildWroteAheadOfTheClock_StillLetsTheHourlyRefreshReadRecentRows()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await InsertProcAsync(connection, DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-30), DateTimeKind.Unspecified), "0xRECENT_SEED", "seed", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, DateTime.UtcNow, ct);
            await ExecAsync(connection, "UPDATE collect.module_map_state SET refreshed_through = (now() AT TIME ZONE 'UTC')::timestamp + interval '1 day' WHERE id = 1", ct);

            var current = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-2), DateTimeKind.Unspecified);
            await InsertProcAsync(connection, current, "0xRECENT_HEAL", "healed", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, DateTime.UtcNow, ct);

            Assert.Equal("healed", await ObjectNameForAsync(connection, "0xRECENT_HEAL", ct));
        });
    }

    /// <summary>A wall-clock-relative second-precision instant, for the daily refresh: its
    /// full-read fallback is <see cref="DarlingModuleMap.RefreshSql"/>, whose window is <c>now() - 2 days</c>.</summary>
    private static DateTime Ago(TimeSpan span)
    {
        var t = DateTime.UtcNow - span;
        return new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }

    private static async Task<bool> InMapAsync(NpgsqlConnection c, string sqlHandle, CancellationToken ct) =>
        await ObjectNameForAsync(c, sqlHandle, ct) is not null;

    [Fact]
    public async Task TheDailyRefresh_WithAWatermark_ReadsTheRepairSlackBehindIt_NotTwoDays()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            /* #5519: the map holds one handle and a watermark three hours back. A second handle was stamped an hour
               before that watermark: the 15-minute read (watermark less ten minutes) never covers it, and the daily
               read must (it repairs what the old two-day read repaired). A third is newer than the watermark, and a
               fourth sits 35 hours behind it, past the repair slack, where the two-day read no longer goes. */
            var watermark = Ago(TimeSpan.FromHours(3));
            await InsertProcAsync(connection, watermark, "0xSTART_SEED", "seed", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, DateTime.UtcNow, ct);
            Assert.Equal(watermark, await DarlingModuleMap.ReadWatermarkAsync(connection, ct));

            await InsertProcAsync(connection, watermark.AddHours(-1), "0xSTART_BEHIND", "behind", ct);
            await InsertProcAsync(connection, watermark.AddHours(-35), "0xSTART_FAR", "far", ct);
            await InsertProcAsync(connection, watermark.AddMinutes(30), "0xSTART_NEW", "new", ct);

            /* The seed row at the watermark is re-read too (the slack reaches back past it), but its names and
               last_seen are what the map holds, so it is not rewritten and not counted (#5824): two rows written. */
            Assert.Equal(2, await DarlingModuleMap.RefreshAsync(connection, null, ct));
            Assert.True(await InMapAsync(connection, "0xSTART_NEW", ct));
            Assert.True(await InMapAsync(connection, "0xSTART_BEHIND", ct));
            Assert.False(await InMapAsync(connection, "0xSTART_FAR", ct));
            Assert.Equal(watermark.AddMinutes(30), await DarlingModuleMap.ReadWatermarkAsync(connection, ct));
        });
    }

    [Fact]
    public async Task ALateCommittedRow_StampedADayBeforeTheDaily_IsRepairedByTheDailyRefresh()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            /* #5519 review: the 15-minute refresh keeps the watermark near now, so a daily that fires every 24 hours
               has to reach back a day plus the lateness, not a few hours. Another server's rows (stamped 20 minutes
               ago) have moved the shared watermark; server A's row, stamped 20 hours ago, commits only now, behind
               it. The 15-minute read (watermark less ten minutes) cannot see it, and a daily read that only
               reached six hours behind the watermark never repaired it either, so its handle read "(ad hoc)" once raw
               procedure_stats aged out. */
            var watermark = Ago(TimeSpan.FromMinutes(20));
            await InsertProcAsync(connection, watermark, "0xLATE_SEED", "seed", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, DateTime.UtcNow, ct);
            Assert.Equal(watermark, await DarlingModuleMap.ReadWatermarkAsync(connection, ct));

            await InsertProcAsync(connection, Ago(TimeSpan.FromHours(20)), "0xLATE_DAILY", "late-daily", ct);
            await InsertProcAsync(connection, Ago(TimeSpan.FromHours(26)), "0xLATE_START", "late-start", ct);

            /* The 15-minute path cannot see either row. It re-reads the seed, which is unchanged, so it writes nothing
               (#5824: an unchanged row is not rewritten). */
            Assert.Equal(0, await DarlingModuleMap.RefreshRecentAsync(connection, null, DateTime.UtcNow, ct));
            Assert.False(await InMapAsync(connection, "0xLATE_DAILY", ct));
            Assert.False(await InMapAsync(connection, "0xLATE_START", ct));

            /* The daily repairs both (a row stamped 26 hours before it is inside the 30-hour span); the seed it
               re-reads is unchanged and not rewritten (#5824). */
            Assert.Equal(2, await DarlingModuleMap.RefreshAsync(connection, null, ct));
            Assert.True(await InMapAsync(connection, "0xLATE_DAILY", ct));
            Assert.True(await InMapAsync(connection, "0xLATE_START", ct));
        });
    }

    [Fact]
    public async Task TheDailyRefresh_WithNoWatermark_ReadsTheFullTwoDays()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await InsertProcAsync(connection, Ago(TimeSpan.FromHours(30)), "0xSTART_OLD", "old", ct);
            await InsertProcAsync(connection, Ago(TimeSpan.FromHours(2)), "0xSTART_RECENT", "recent", ct);
            Assert.Null(await DarlingModuleMap.ReadWatermarkAsync(connection, ct));

            Assert.Equal(2, await DarlingModuleMap.RefreshAsync(connection, null, ct));
            Assert.True(await InMapAsync(connection, "0xSTART_OLD", ct));
            Assert.True(await InMapAsync(connection, "0xSTART_RECENT", ct));
        });
    }

    [Fact]
    public async Task TheDailyRefresh_WithAWatermarkButAnEmptyMap_ReadsTheFullTwoDays()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            var watermark = Ago(TimeSpan.FromHours(3));
            await InsertProcAsync(connection, watermark, "0xSTART_E1", "one", ct);
            await InsertProcAsync(connection, watermark.AddHours(-1), "0xSTART_E2", "two", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, DateTime.UtcNow, ct);

            /* The map is rebuilt empty while its state row survives: the watermark vouches for nothing. */
            await ExecAsync(connection, "DELETE FROM collect.module_map", ct);
            Assert.NotNull(await DarlingModuleMap.ReadWatermarkAsync(connection, ct));

            Assert.Equal(2, await DarlingModuleMap.RefreshAsync(connection, null, ct));
            Assert.True(await InMapAsync(connection, "0xSTART_E1", ct));
            Assert.True(await InMapAsync(connection, "0xSTART_E2", ct));
        });
    }

    [Fact]
    public async Task TheDailyRefresh_WithAWatermark_RepairsRowsCommittedLate_WithinTheRepairSlack_OnlyThere()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            /* The 15-minute path misses a row committed more than ten minutes after its collection_time, because the
               watermark has moved past it. The daily refresh reads DailyRepairSlack (30 hours) behind the watermark:
               it repairs rows three and ten hours behind, and leaves one 40 hours behind, where the old read (two
               days) caught all three. */
            var watermark = Ago(TimeSpan.FromHours(3));
            await InsertProcAsync(connection, watermark, "0xDAILY_SEED", "seed", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, DateTime.UtcNow, ct);

            await InsertProcAsync(connection, watermark.AddHours(-3), "0xDAILY_LATE", "late", ct);
            await InsertProcAsync(connection, watermark.AddHours(-10), "0xDAILY_LATE10", "late10", ct);
            await InsertProcAsync(connection, watermark.AddHours(-40), "0xDAILY_TOOLATE", "toolate", ct);

            /* Two rows written: the seed is re-read but unchanged, so it is not rewritten (#5824). */
            Assert.Equal(2, await DarlingModuleMap.RefreshAsync(connection, null, ct));
            Assert.True(await InMapAsync(connection, "0xDAILY_LATE", ct));
            Assert.True(await InMapAsync(connection, "0xDAILY_LATE10", ct));
            Assert.False(await InMapAsync(connection, "0xDAILY_TOOLATE", ct));
            Assert.Equal(watermark, await DarlingModuleMap.ReadWatermarkAsync(connection, ct));
        });
    }

    [Fact]
    public void SinceFor_TakesTheCallersSlack_AndStillStopsAtTheLookbackFloor()
    {
        var now = new DateTime(2026, 1, 10, 12, 0, 0, DateTimeKind.Unspecified);
        /* #5519 review: the span covers the daily's own 24-hour cadence plus a margin, and stays inside the lookback. */
        Assert.True(DarlingModuleMap.DailyRepairSlack > TimeSpan.FromHours(24));
        Assert.True(DarlingModuleMap.DailyRepairSlack <= DarlingModuleMap.MaxLookback);
        Assert.Equal(now.AddHours(-33), DarlingModuleMap.SinceFor(now.AddHours(-3), now, DarlingModuleMap.DailyRepairSlack));
        Assert.Equal(now - DarlingModuleMap.MaxLookback, DarlingModuleMap.SinceFor(now.AddDays(-5), now, DarlingModuleMap.DailyRepairSlack));
        Assert.False(DarlingModuleMap.IsCappedByLookback(now.AddHours(-3), now, DarlingModuleMap.DailyRepairSlack));
        Assert.True(DarlingModuleMap.IsCappedByLookback(now.AddDays(-5), now, DarlingModuleMap.DailyRepairSlack));
    }

    [Fact]
    public void TheWorkerStartPath_RunsNoModuleMapRefresh_AndBothRefreshHomesLaunchAfterTheCollectorsStart()
    {
        /* #5578: the start path used to await the module map refresh (55.6 s on a large store, a flat two days with no
           watermark) before the collectors started, so every restart delayed collection by that much. The table ensure
           stays on the start path (cheap DDL); every refresh runs from the sweep loop, whose first pass launches the
           collectors, the daily purge and the hourly store-maintenance tick, the last two fire-and-track. The marker is
           the publish that is the last statement before the sweep loop's first iteration. A rename or a move of any of
           these names fails this test (each is asserted present) rather than passing vacuously. */
        var worker = CSharpSourceWalker.StripCommentsAndStrings(RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "DarlingWorker.cs"));

        var collectorsStart = worker.IndexOf("_collectorState.PublishCollecting()", StringComparison.Ordinal);
        Assert.True(collectorsStart > 0, "the collection-start marker (_collectorState.PublishCollecting()) was renamed or removed");
        Assert.Equal(1, worker.Split("_collectorState.PublishCollecting()").Length - 1);

        var ensure = worker.IndexOf("DarlingModuleMap.EnsureTableAsync(", StringComparison.Ordinal);
        Assert.True(ensure > 0 && ensure < collectorsStart, "the table ensure must stay on the start path, before the collectors start");

        /* Exactly two refresh call sites: the daily purge's full-or-repair read and the recent refresh's watermarked one.
           The removed start-up refresh must not come back under either name. */
        Assert.DoesNotContain("RefreshAtStartAsync", worker, StringComparison.Ordinal);
        var refreshCalls = new System.Collections.Generic.List<int>();
        for (var at = worker.IndexOf("DarlingModuleMap.Refresh", StringComparison.Ordinal); at >= 0;
             at = worker.IndexOf("DarlingModuleMap.Refresh", at + 1, StringComparison.Ordinal))
        {
            refreshCalls.Add(at);
        }

        Assert.Equal(2, refreshCalls.Count);
        Assert.Contains("DarlingModuleMap.RefreshAsync(moduleMapConnection, _logger, outcome", worker, StringComparison.Ordinal);
        Assert.Contains("DarlingModuleMap.RefreshRecentAsync(connection", worker, StringComparison.Ordinal);

        /* The refresh bodies sit in methods below the start path; what matters is where those methods are launched (the recent refresh since #9960 from its own 15-minute timer, whose launcher is tested in StoreMaintenanceTickLaunchTests). */
        var purgeLaunch = worker.IndexOf("TryStartScheduledPurge(", StringComparison.Ordinal);
        var tickLaunch = worker.IndexOf("TryStartStoreMaintenanceTick(token =>", StringComparison.Ordinal);
        Assert.True(purgeLaunch > collectorsStart, "the daily purge must launch from the sweep loop, after the collectors start");
        Assert.True(tickLaunch > collectorsStart, "the hourly store-maintenance tick must launch from the sweep loop, after the collectors start");
        Assert.DoesNotContain("await TryStartScheduledPurge(", worker, StringComparison.Ordinal);
        Assert.DoesNotContain("await TryStartStoreMaintenanceTick(", worker, StringComparison.Ordinal);
        Assert.DoesNotContain("RunStoreMaintenanceTickAsync(stoppingToken)", worker, StringComparison.Ordinal);

        /* Nothing before the collectors start may call either refresh wrapper or the purge body. */
        var beforeCollectors = worker[..collectorsStart];
        Assert.DoesNotContain("DarlingModuleMap.Refresh", beforeCollectors, StringComparison.Ordinal);
        Assert.DoesNotContain("RefreshModuleMapRecentAsync(", beforeCollectors, StringComparison.Ordinal);
        Assert.DoesNotContain("RunScheduledPurgeAsync(", beforeCollectors, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheDailyRefresh_AdvancesTheWatermarkToo()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            /* The daily statement reads now() - 2 days, so this seed has to be recent in wall-clock terms. */
            var recent = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-3), DateTimeKind.Unspecified);
            recent = new DateTime(recent.Ticks - (recent.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
            await InsertProcAsync(connection, recent, "0xRECENT_D", "daily", ct);
            Assert.Null(await DarlingModuleMap.ReadWatermarkAsync(connection, ct));
            Assert.Equal(1, await DarlingModuleMap.RefreshAsync(connection, null, ct));
            Assert.Equal(recent, await DarlingModuleMap.ReadWatermarkAsync(connection, ct));
        });
    }

    [Fact]
    public async Task TwoConsecutiveRefreshes_LeaveNoGap_ARowCommittedBehindTheWatermarkIsPickedUp()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await InsertProcAsync(connection, Anchor, "0xRECENT_FIRST", "first", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct);
            Assert.Equal(Anchor, await DarlingModuleMap.ReadWatermarkAsync(connection, ct));

            /* A collection stamped five minutes BEFORE the watermark that only commits now: a reader that began
               exactly at the watermark would never see it. */
            await InsertProcAsync(connection, Anchor.AddMinutes(-5), "0xRECENT_LATE", "late", ct);
            Assert.Null(await ObjectNameForAsync(connection, "0xRECENT_LATE", ct));
            await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct);
            Assert.Equal("late", await ObjectNameForAsync(connection, "0xRECENT_LATE", ct));
            Assert.Equal("first", await ObjectNameForAsync(connection, "0xRECENT_FIRST", ct));
            Assert.Equal(Anchor, await DarlingModuleMap.ReadWatermarkAsync(connection, ct));
        });
    }

    [Fact]
    public async Task AModuleRenamedAfterTheFirstRefresh_IsRenamedInTheMapAfterTheSecond()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await InsertProcAsync(connection, Anchor, "0xRECENT_R", "before_rename", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct);
            Assert.Equal("before_rename", await ObjectNameForAsync(connection, "0xRECENT_R", ct));

            await InsertProcAsync(connection, Anchor.AddMinutes(20), "0xRECENT_R", "after_rename", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct);
            Assert.Equal("after_rename", await ObjectNameForAsync(connection, "0xRECENT_R", ct));
            Assert.Equal(Anchor.AddMinutes(20), await ScalarAsync(connection, $"SELECT last_seen FROM collect.module_map WHERE server_name = '{Server}' AND sql_handle = '0xRECENT_R'", ct));
        });
    }

    [Fact]
    public async Task ARefreshOverUnchangedRows_WritesAndLocksNothing_AndCountsOnlyTheChangedRow()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            /* #5824: every refresh re-reads a slack behind the watermark, so it reads handles the map already holds
               with the same names and last_seen. Those rows used to be rewritten (a new row version and its WAL on
               every run). A rewritten row gets a new xmin; a row an ON CONFLICT arm only locked gets an xmax. An
               unchanged row must get neither, and the count is the rows written. */
            await InsertProcAsync(connection, Anchor, "0xSAME_A", "same_a", ct);
            await InsertProcAsync(connection, Anchor, "0xSAME_B", "same_b", ct);
            Assert.Equal(2, await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct));
            var tupleA = $"SELECT xmin::text || '/' || xmax::text FROM collect.module_map WHERE server_name = '{Server}' AND sql_handle = '0xSAME_A'";
            var tupleB = $"SELECT xmin::text || '/' || xmax::text FROM collect.module_map WHERE server_name = '{Server}' AND sql_handle = '0xSAME_B'";
            var beforeA = (string)(await ScalarAsync(connection, tupleA, ct))!;
            var beforeB = (string)(await ScalarAsync(connection, tupleB, ct))!;
            Assert.EndsWith("/0", beforeA, StringComparison.Ordinal);

            Assert.Equal(0, await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct));
            Assert.Equal(beforeA, await ScalarAsync(connection, tupleA, ct));
            Assert.Equal(beforeB, await ScalarAsync(connection, tupleB, ct));

            /* B is seen again under the same names inside the last_seen width (#10228): its stamp is within the width, so it is not
               written either, and its last_seen stays where it was. */
            await InsertProcAsync(connection, Anchor.AddMinutes(5), "0xSAME_B", "same_b", ct);
            Assert.Equal(0, await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct));
            Assert.Equal(beforeB, await ScalarAsync(connection, tupleB, ct));
            Assert.Equal(Anchor, await ScalarAsync(connection, $"SELECT last_seen FROM collect.module_map WHERE server_name = '{Server}' AND sql_handle = '0xSAME_B'", ct));

            /* B is seen again past the width: last_seen moves, so B alone is written. */
            var past = Anchor + DarlingModuleMap.LastSeenWidth + TimeSpan.FromMinutes(1);
            await InsertProcAsync(connection, past, "0xSAME_B", "same_b", ct);
            Assert.Equal(1, await DarlingModuleMap.RefreshRecentAsync(connection, null, past.AddMinutes(5), ct));
            Assert.Equal(beforeA, await ScalarAsync(connection, tupleA, ct));
            Assert.NotEqual(beforeB, await ScalarAsync(connection, tupleB, ct));
            Assert.Equal(past, await ScalarAsync(connection, $"SELECT last_seen FROM collect.module_map WHERE server_name = '{Server}' AND sql_handle = '0xSAME_B'", ct));
        });
    }

    /// <summary>
    /// #5824: the refresh's only deterministic lock order is the outer <c>ORDER BY n.server_name, n.sql_handle</c> on the
    /// conflict key (the stored-row filter wraps the DISTINCT ON whose sort gives that order on its own), the #1801 rule for a
    /// batch upsert. Two refreshes in two connections at once, the 15-minute shape (ten minutes behind the newest rows) and the
    /// daily one (thirty hours behind), over overlapping handle sets: the daily one also reads handles the 15-minute window does
    /// not reach. Every round gives every shared handle a newer row, so both statements write and lock the same rows. Both
    /// must complete (a deadlock is 40P01 from one of them; the statement is run directly, because the refresh methods log a
    /// failure and return 0), and the map must hold the newest row per handle.
    /// </summary>
    [Fact]
    public async Task TwoConcurrentRefreshes_OverOverlappingHandles_BothComplete_AndTheMapHoldsTheNewestRowPerHandle()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            const int Shared = 3000;
            const int DailyOnly = 500;
            const int Rounds = 6;
            const string SeedSql = @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle)
SELECT $1 + g, $2, 1, $3, 'TestDb', 'dbo', $4 || g::text, $5 || lpad(g::text, 6, '0')
FROM generate_series(1, $6) AS g";

            async Task SeedAsync(DateTime at, string handlePrefix, string namePrefix, int count)
            {
                await using var cmd = new NpgsqlCommand(SeedSql, connection);
                cmd.Parameters.AddWithValue(Interlocked.Add(ref s_collectionId, count + 1));
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = at });
                cmd.Parameters.AddWithValue(Server);
                cmd.Parameters.AddWithValue(namePrefix);
                cmd.Parameters.AddWithValue(handlePrefix);
                cmd.Parameters.AddWithValue(count);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            async Task RefreshAsync(NpgsqlConnection c, DateTime since, Barrier barrier)
            {
                await using var cmd = new NpgsqlCommand(DarlingModuleMap.RefreshSinceSql, c) { CommandTimeout = 120 };
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = since });
                await cmd.PrepareAsync(ct);
                barrier.SignalAndWait(ct);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            await SeedAsync(Anchor.AddHours(-2), "0xDAILY_", "daily_", DailyOnly);
            await using var hourly = connection.CloneWith(connection.ConnectionString);
            await using var daily = connection.CloneWith(connection.ConnectionString);
            await hourly.OpenAsync(ct);
            await daily.OpenAsync(ct);

            for (var round = 1; round <= Rounds; round++)
            {
                var at = Anchor.AddMinutes(round);
                await SeedAsync(at, "0xSHARED_", "r" + round.ToString(CultureInfo.InvariantCulture) + "_", Shared);
                using var barrier = new Barrier(2);
                var hourlyRun = Task.Run(() => RefreshAsync(hourly, at.AddMinutes(-10), barrier), ct);
                var dailyRun = Task.Run(() => RefreshAsync(daily, at.AddHours(-30), barrier), ct);
                try
                {
                    await Task.WhenAll(hourlyRun, dailyRun);
                }
                catch (PostgresException ex)
                {
                    Assert.Fail($"round {round}: a concurrent refresh failed with {ex.SqlState} ({ex.MessageText}); a 40P01 is the lock-order regression #1801 describes, and the fix is the order, not a retry.");
                }

                /* Every shared handle's newest row is this round's; every daily-only handle's is its one seed row. */
                var wrong = await ScalarAsync(connection, $@"
SELECT count(*)
FROM (
    SELECT DISTINCT ON (sql_handle) sql_handle, object_name, collection_time
    FROM collect.procedure_stats
    WHERE server_name = '{Server}'
    ORDER BY sql_handle, collection_time DESC
) AS newest
LEFT JOIN collect.module_map AS m ON m.server_name = '{Server}' AND m.sql_handle = newest.sql_handle
WHERE (m.object_name, m.last_seen) IS DISTINCT FROM (newest.object_name, newest.collection_time)", ct);
                Assert.Equal(0L, wrong);
            }

            Assert.Equal((long)(Shared + DailyOnly), await ScalarAsync(connection, $"SELECT count(*) FROM collect.module_map WHERE server_name = '{Server}'", ct));
            Assert.Equal(Anchor.AddMinutes(Rounds), await DarlingModuleMap.ReadWatermarkAsync(connection, ct));
        });
    }

    private static readonly TimeSpan StaleBy = TimeSpan.FromDays(5);

    private static async Task SeedStaleWatermarkAsync(NpgsqlConnection c, DateTime watermark, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "INSERT INTO collect.module_map_state (id, refreshed_through, refreshed_at) VALUES (1, $1, $1) ON CONFLICT (id) DO UPDATE SET refreshed_through = EXCLUDED.refreshed_through, refreshed_at = EXCLUDED.refreshed_at", c);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = watermark });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static int LookbackWarnings(CapturingTestLogger log) =>
        log.Lines.Count(l => l.StartsWith("Warning:", StringComparison.Ordinal) && l.Contains("older than the 2-day lookback", StringComparison.Ordinal));

    [Fact]
    public async Task AStaleWatermark_WithNoRowsInTheSkippedSpan_DoesNotWarn_AndMovesToTheFloor_AndStaysQuiet()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            /* #5729: a quiet fleet. The watermark is five days behind the clock and procedure_stats holds nothing
               between it and the two-day floor, so nothing was missed. */
            var floor = Now - DarlingModuleMap.MaxLookback;
            await SeedStaleWatermarkAsync(connection, Now - StaleBy, ct);
            var log = new CapturingTestLogger();

            await DarlingModuleMap.RefreshRecentAsync(connection, log, Now, ct);
            Assert.True(LookbackWarnings(log) == 0, log.Joined);
            Assert.Contains(log.Lines, l => l.StartsWith("Debug:", StringComparison.Ordinal) && l.Contains("nothing was missed", StringComparison.Ordinal));
            Assert.Equal(floor, await DarlingModuleMap.ReadWatermarkAsync(connection, ct));

            /* The next refresh starts from the floor, so it does not warn again. */
            var second = new CapturingTestLogger();
            await DarlingModuleMap.RefreshRecentAsync(connection, second, Now.AddHours(1), ct);
            Assert.Equal(0, LookbackWarnings(second));
            Assert.Equal(0, second.CountAtLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
        });
    }

    [Fact]
    public async Task AStaleWatermark_WithARowInTheSkippedSpan_StillWarns_AndTheWatermarkStays()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            var stale = Now - StaleBy;
            await SeedStaleWatermarkAsync(connection, stale, ct);
            await InsertProcAsync(connection, Now.AddDays(-3), "0xSKIPPED", "skipped", ct);
            var log = new CapturingTestLogger();

            Assert.Equal(0, await DarlingModuleMap.RefreshRecentAsync(connection, log, Now, ct));
            Assert.True(LookbackWarnings(log) == 1, log.Joined);
            Assert.Equal(stale, await DarlingModuleMap.ReadWatermarkAsync(connection, ct));
        });
    }

    [Fact]
    public async Task TheDailyRefresh_SharesTheQuietSpanCheck()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            /* The daily path needs a map row to trust the watermark; seed one directly, with the watermark stale. */
            await ExecAsync(connection, $"INSERT INTO collect.module_map (server_name, sql_handle, object_name, last_seen) VALUES ('{Server}', '0xDAILY', 'daily', now() AT TIME ZONE 'UTC')", ct);
            await SeedStaleWatermarkAsync(connection, Now - StaleBy, ct);
            var log = new CapturingTestLogger();

            await DarlingModuleMap.RefreshFromWatermarkOrFullAsync(connection, log, Now, DarlingModuleMap.DailyRepairSlack, "module_map daily refresh", cancellationToken: ct);
            Assert.True(LookbackWarnings(log) == 0, log.Joined);
            Assert.Equal(Now - DarlingModuleMap.MaxLookback, await DarlingModuleMap.ReadWatermarkAsync(connection, ct));

            await ExecAsync(connection, $"UPDATE collect.module_map_state SET refreshed_through = '{(Now - StaleBy):yyyy-MM-dd HH:mm:ss}'", ct);
            await InsertProcAsync(connection, Now.AddDays(-3), "0xSKIPPED2", "skipped2", ct);
            var withRow = new CapturingTestLogger();
            await DarlingModuleMap.RefreshFromWatermarkOrFullAsync(connection, withRow, Now, DarlingModuleMap.DailyRepairSlack, "module_map daily refresh", cancellationToken: ct);
            Assert.Equal(1, LookbackWarnings(withRow));
        });
    }

    [Fact]
    public async Task AnEmptySlice_LeavesTheWatermarkAndItsStampUnchanged()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await InsertProcAsync(connection, Anchor, "0xRECENT_E", "empty", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct);
            var stamp = await ScalarAsync(connection, "SELECT refreshed_at FROM collect.module_map_state WHERE id = 1", ct);
            Assert.NotNull(stamp);

            await ExecAsync(connection, "DELETE FROM collect.procedure_stats", ct);
            Assert.Equal(0, await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct));
            Assert.Equal(Anchor, await DarlingModuleMap.ReadWatermarkAsync(connection, ct));
            Assert.Equal(stamp, await ScalarAsync(connection, "SELECT refreshed_at FROM collect.module_map_state WHERE id = 1", ct));
            Assert.Equal(1L, await ScalarAsync(connection, "SELECT count(*) FROM collect.module_map_state", ct));
        });
    }

    [Fact]
    public async Task TheWatermark_ReadsNull_WithNoStateRow_AndWhenTheTableIsGone()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            Assert.Null(await DarlingModuleMap.ReadWatermarkAsync(connection, ct));

            /* No watermark: the recent refresh falls back to the two-day floor and writes the first row. */
            await InsertProcAsync(connection, Anchor.AddHours(-47), "0xRECENT_OLD", "old", ct);
            await InsertProcAsync(connection, Anchor.AddHours(-49), "0xRECENT_TOOOLD", "too_old", ct);
            await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct);
            Assert.Equal("old", await ObjectNameForAsync(connection, "0xRECENT_OLD", ct));
            Assert.Null(await ObjectNameForAsync(connection, "0xRECENT_TOOOLD", ct));

            await ExecAsync(connection, "DROP TABLE collect.module_map_state", ct);
            Assert.Null(await DarlingModuleMap.ReadWatermarkAsync(connection, ct));
            /* The connection survives the failed read, and a refresh without the table warns instead of throwing. */
            Assert.Equal(0, await DarlingModuleMap.RefreshRecentAsync(connection, null, Now, ct));
        });
    }

    [Fact]
    public void TheLowerBound_NeverTakesAWatermarkLaterThanNow_AndTheCapDecisionIsNamed()
    {
        var now = Anchor;
        Assert.Equal(now.AddMinutes(-10), DarlingModuleMap.SinceFor(now.AddDays(1), now));
        Assert.Equal(now.AddMinutes(-10), DarlingModuleMap.SinceFor(now.AddMinutes(1), now));

        Assert.False(DarlingModuleMap.IsCappedByLookback(null, now));
        Assert.False(DarlingModuleMap.IsCappedByLookback(now.AddMinutes(-60), now));
        Assert.False(DarlingModuleMap.IsCappedByLookback(now.AddDays(1), now));
        Assert.True(DarlingModuleMap.IsCappedByLookback(now.AddDays(-5), now));
        Assert.True(DarlingModuleMap.IsCappedByLookback(now.AddDays(-2), now));
    }

    [Fact]
    public void TheLowerBound_IsTheWatermarkLessTheSlack_NeverOlderThanTheLookback_AndNaive()
    {
        var now = Anchor;
        var floor = now - DarlingModuleMap.MaxLookback;

        Assert.Equal(floor, DarlingModuleMap.SinceFor(null, now));
        Assert.Equal(now.AddMinutes(-70), DarlingModuleMap.SinceFor(now.AddMinutes(-60), now));
        Assert.Equal(floor, DarlingModuleMap.SinceFor(now.AddDays(-5), now));
        Assert.Equal(floor, DarlingModuleMap.SinceFor(floor.AddMinutes(5), now));
        Assert.Equal(TimeSpan.FromMinutes(10), DarlingModuleMap.WatermarkSlack);
        Assert.Equal(TimeSpan.FromDays(2), DarlingModuleMap.MaxLookback);

        foreach (var since in new[] { DarlingModuleMap.SinceFor(null, DateTime.UtcNow), DarlingModuleMap.SinceFor(DateTime.UtcNow, DateTime.UtcNow) })
        {
            Assert.Equal(DateTimeKind.Unspecified, since.Kind);
        }
    }

    private static NpgsqlDataSource DataSourceFor(NpgsqlConnection connection) => NpgsqlDataSource.Create(connection.ConnectionString);

    /// <summary>A worker with only what the refresh tick body and the hourly maintenance tick read: the store, a logger, and the stop token.</summary>
    private static PerformanceMonitor.Darling.Service.DarlingWorker WorkerOver(NpgsqlDataSource postgres)
    {
        var worker = (PerformanceMonitor.Darling.Service.DarlingWorker)System.Runtime.CompilerServices.RuntimeHelpers
            .GetUninitializedObject(typeof(PerformanceMonitor.Darling.Service.DarlingWorker));
        void Set(string name, object value) => typeof(PerformanceMonitor.Darling.Service.DarlingWorker)
            .GetField(name, System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.SetValue(worker, value);
        Set("_postgres", postgres);
        Set("_logger", Microsoft.Extensions.Logging.Abstractions.NullLogger<PerformanceMonitor.Darling.Service.DarlingWorker>.Instance);
        Set("_readFailures", PerformanceMonitor.Alerting.AlertReadFailureCounter.Shared);
        return worker;
    }

    private static Task InvokeAsync(PerformanceMonitor.Darling.Service.DarlingWorker worker, string method, CancellationToken ct) =>
        (Task)typeof(PerformanceMonitor.Darling.Service.DarlingWorker)
            .GetMethod(method, System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
            .Invoke(worker, [ct])!;

    private static async Task<long> StepRowsAsync(NpgsqlConnection c, string pass, string step, CancellationToken ct) =>
        (long)(await ScalarAsync(c, $"SELECT count(*) FROM collect.store_pass_steps WHERE pass = '{pass}' AND step = '{step}' AND outcome = 'ok'", ct))!;

    /* #9960: the refresh tick body on its own timer: it refreshes the map from the rows since the watermark and records its step under its own pass. */
    [Fact]
    public async Task TheRecentRefreshTick_RefreshesTheMap_AndRecordsItsStepUnderItsOwnPass()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await using var postgres = DataSourceFor(connection);
            var recent = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-5), DateTimeKind.Unspecified);
            await InsertProcAsync(connection, recent, "0xTICK_BODY", "tick_body_proc", ct);

            await InvokeAsync(WorkerOver(postgres), "RefreshModuleMapRecentAsync", ct);

            Assert.Equal("tick_body_proc", await ObjectNameForAsync(connection, "0xTICK_BODY", ct));
            Assert.Equal(1L, await StepRowsAsync(connection, StorePassSteps.ModuleMapRecentPass, "module_map_refresh", ct));
            Assert.Equal(0L, await StepRowsAsync(connection, StorePassSteps.StoreMaintenancePass, "module_map_refresh", ct));
        });
    }

    /* #9960: the refresh left the hourly maintenance tick. The tick runs for real against a store: its last tenant (the PLAN_REGRESSION builder) records
       a step, which shows the tick ran to its end, and no module_map_refresh step is recorded under any pass. */
    [Fact]
    public async Task TheHourlyMaintenanceTick_RunsToItsEnd_AndNoLongerRefreshesTheModuleMap()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await using var postgres = DataSourceFor(connection);
            var recent = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-5), DateTimeKind.Unspecified);
            await InsertProcAsync(connection, recent, "0xHOURLY_TICK", "hourly_tick_proc", ct);

            await InvokeAsync(WorkerOver(postgres), "RunStoreMaintenanceTickAsync", ct);

            Assert.Equal(1L, await StepRowsAsync(connection, StorePassSteps.StoreMaintenancePass, "plan_regression_daily", ct));
            Assert.Equal(0L, (long)(await ScalarAsync(connection, "SELECT count(*) FROM collect.store_pass_steps WHERE step = 'module_map_refresh'", ct))!);
            Assert.Null(await ObjectNameForAsync(connection, "0xHOURLY_TICK", ct));
        });
    }
}
