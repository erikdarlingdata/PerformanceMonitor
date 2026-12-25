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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11482: the Daily Summary's raw tier reads each hour the io hourly and wait hourly rollups hold from them, and raw rows only for the other hours, and
/// its rows are the raw-only statement's for every window.
///
/// <para><b>The reference</b> is the same builder with the raw tier's rollup halves switched off
/// (<see cref="DailySummarySql.RawTierRollupsOffForTests"/>), run on the same store with the same values, so every column of every row is compared.
/// <b>The halves are taken</b> is read from <see cref="DailySummarySql.RawTierHalvesForTests"/>, and that the rollup supplies a held hour is shown
/// by the answer after the raw rows of held hours are deleted.</para>
///
/// <para><b>The store.</b> H is the current hour and D is today's midnight. Raw <c>query_stats</c> and <c>wait_stats</c> rows run every 20 minutes
/// from three days back, with restart rows (interval 0 and non-zero deltas), a NULL hash, a NULL interval, non-positive wait deltas, rows exactly on
/// hour and day boundaries and hashes and waits that exist in held hours only, in raw hours only, or in both. The io hourly is refreshed up to H-2h and
/// the wait hourly up to H-3h, so the newest hours of each read raw.</para>
///
/// <para><b>#1776 own-store</b>: each test mints a scratch database (the continuous aggregates must never be inherited), so the class is not in the
/// <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class DailySummaryRawTierHourlyMidLiveTests
{
    private const int ServerId = -1148201;
    private const string ServerName = "a11482-raw-tier";
    private const int OtherServerId = -1148202;
    private const string OtherServerName = "a11482-raw-tier-other";

    /* The wait hourly's oldest bucket for the floor tests, in hours from H. */
    private const int WaitFloorHours = -48;

    /* The io hourly's oldest bucket for the queries floor tests, in hours from midnight: the restart cases sit below it, the hole above it. */
    private const int IoFloorInsideWindowFromMidnightHours = -36;

    /* The hole the floor tests leave in both rollups, in hours from H. */
    private static readonly (int From, int To) FloorHole = (-30, -26);

    private static long _batchIds = 1_148_200_000_000L;

    /// <summary>The builder names the halves a store can take: both on a store with both rollups, one where the other's relation is absent, none on a store without rollups.</summary>
    [Fact]
    public void TheRawTier_TakesEachHalfOnlyWhereItsRelationExists()
    {
        var start = new DateTime(2026, 3, 10, 0, 0, 0, DateTimeKind.Unspecified);

        Assert.Equal(new[] { "queries", "waits" }, HalvesOf(RollupAvailability.All, start));
        Assert.Equal(new[] { "queries" }, HalvesOf(RollupAvailability.All with { WaitStatsHourly = false }, start));
        Assert.Equal(new[] { "waits" }, HalvesOf(RollupAvailability.All with { QueryGrainIoHourly = false }, start));
        Assert.Empty(HalvesOf(RollupAvailability.All with { QueryGrainIoHourly = false, WaitStatsHourly = false }, start));
        Assert.Empty(HalvesOf(RollupAvailability.None, start));
    }

    /// <summary>
    /// The statement's rows equal the raw-only statement's at every window alignment: yesterday and today, an end past both ceilings, an end on the io
    /// ceiling, edges off the hour, an end exactly on a day boundary (a row sits on it), a window inside one held hour and a window that is one held hour,
    /// and a start before the first row. Both halves are taken at each, and the statement binds nothing past the parameters of the raw tier.
    /// </summary>
    [Fact]
    public async Task TheRows_EqualTheRawOnlyRows_AtEveryWindowAlignment_AndBothHalvesAreTaken()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(hole: null, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var (h, d) = (store.H, store.Day);
            var windows = new (string Label, DateTime Start, DateTime End)[]
            {
                ("yesterday and today", d.AddDays(-1), d.AddDays(1)),
                ("an end past both ceilings", d.AddDays(-2), h.AddHours(-1)),
                ("an end on the io ceiling", d.AddDays(-1), h.AddHours(-2)),
                ("edges off the hour", d.AddDays(-1).AddMinutes(20), h.AddHours(-2).AddMinutes(40)),
                ("an end on a day boundary", d.AddDays(-1), d),
                ("a start on a day boundary", d, d.AddDays(1)),
                ("inside one held hour", h.AddHours(-6).AddMinutes(10), h.AddHours(-6).AddMinutes(50)),
                ("one held hour", h.AddHours(-6), h.AddHours(-5)),
                ("a start before the first row", d.AddDays(-5), d.AddDays(1)),
                ("an end half way through a held hour", d.AddDays(-2), h.AddHours(-6).AddMinutes(30)),
                ("a start half way through a held hour", h.AddHours(-6).AddMinutes(30), h.AddHours(-1)),
            };

            foreach (var (label, start, end) in windows)
            {
                var (reference, halves, taken) = await store.StatementsAsync(start, ct);
                Assert.Equal(new[] { "queries", "waits" }, halves.ToArray());
                Assert.False(DailySummaryRangeRead.Binds(taken.Sql), $"{label}: the raw tier's statement names no parameter after $8");
                Assert.Null(taken.BoundsSql);

                var values = await DailySummaryRunBinder.ValuesAsync(store.Connection, ServerId, start, end, cancellationToken: ct);
                var rows = await StoreQueryDifferential.AssertSameRowsAsync(store.Connection, reference, taken.Sql, values, cancellationToken: ct);
                if (label is "yesterday and today" or "an end past both ceilings" or "a start before the first row")
                {
                    Assert.True(rows > 0, $"{label}: the window holds days, so the comparison is not empty");
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// A rollup supplies the hours it holds: with the raw rows of held whole hours deleted after the rollups were built, the statement still returns the
    /// answer it returned before, and the raw-only statement does not. The deleted hours sit below both ceilings and inside the window, so both
    /// the unique queries and the wait totals of those hours come from the rollups.
    /// </summary>
    [Fact]
    public async Task TheHeldHours_ComeFromTheRollups_SoTheirDeletedRawRowsStillCount_AndTheRawOnlyReadLosesThem()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(hole: null, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var (h, d) = (store.H, store.Day);
            var (start, end) = (d.AddDays(-1), d.AddDays(1));
            var (reference, _, taken) = await store.StatementsAsync(start, ct);
            var values = await DailySummaryRunBinder.ValuesAsync(store.Connection, ServerId, start, end, cancellationToken: ct);

            var before = await store.ReadAsync(taken.Sql, values, ct);
            Assert.Equal(await store.ReadAsync(reference, values, ct), before);

            /* H-12h to H-8h and H-3h to H-2h's neighbours are held by both rollups, and rows of the wait series and the query series sit in them. */
            var deleteFrom = h.AddHours(-12);
            var deleteTo = h.AddHours(-8);
            Assert.True(deleteFrom >= start, "the deleted hours are inside the window");
            await DarlingMcpTestData.ExecAsync(store.Connection, ct,
                "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", ServerId, deleteFrom, deleteTo);
            await DarlingMcpTestData.ExecAsync(store.Connection, ct,
                "DELETE FROM collect.wait_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", ServerId, deleteFrom, deleteTo);

            Assert.Equal(before, await store.ReadAsync(taken.Sql, values, ct));
            Assert.NotEqual(before, await store.ReadAsync(reference, values, ct));
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// A refresh outage leaves hours the rollups lack while the raw rows still hold them, and those hours read raw: the rows equal the raw-only rows at windows
    /// across the hole, over it, and clear of it, with both halves taken. A hash and a wait type exist only in the hole's hours, so a hole that read nothing
    /// would lose them.
    /// </summary>
    [Fact]
    public async Task AHoleBelowTheCeilings_ReadsItsHoursRaw_AndTheRowsEqualTheRawOnlyRows()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(hole: (-30, -26), ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var (h, d) = (store.H, store.Day);
            var windows = new (string Label, DateTime Start, DateTime End)[]
            {
                ("across the hole", d.AddDays(-3), d.AddDays(1)),
                ("an edge inside the hole", h.AddHours(-29).AddMinutes(30), h.AddHours(-1)),
                ("clear of the hole", h.AddHours(-24), h.AddHours(-1)),
                ("ending in the hole", d.AddDays(-3), h.AddHours(-27)),
            };

            foreach (var (label, start, end) in windows)
            {
                var (reference, halves, taken) = await store.StatementsAsync(start, ct);
                Assert.Equal(new[] { "queries", "waits" }, halves.ToArray());
                var values = await DailySummaryRunBinder.ValuesAsync(store.Connection, ServerId, start, end, cancellationToken: ct);
                await StoreQueryDifferential.AssertSameRowsAsync(store.Connection, reference, taken.Sql, values, cancellationToken: ct);
                Assert.True((await store.ReadAsync(taken.Sql, values, ct)).Count > 0, $"{label}: the window holds days");
            }

            /* The hole is real: the rollups hold no bucket in it, and the raw rows are there. */
            Assert.Equal(0L, await store.CountAsync(
                $"SELECT count(*) FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE server_id = $1 AND bucket >= $2 AND bucket < $3", h.AddHours(-30), h.AddHours(-26), ct));
            Assert.Equal(0L, await store.CountAsync(
                $"SELECT count(*) FROM collect.{TimescaleSupport.WaitStatsHourlyView} WHERE server_id = $1 AND bucket >= $2 AND bucket < $3", h.AddHours(-30), h.AddHours(-26), ct));
            Assert.True(await store.CountAsync(
                "SELECT count(*) FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", h.AddHours(-30), h.AddHours(-26), ct) > 0);
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// A store with one of the rollups reads only that half and does not name the other relation: the wait hourly is dropped and the statement takes the
    /// queries half and answers, then the io hourly is dropped too and the statement is the raw-only one. Each answer equals the raw-only answer, and the
    /// probe finds what the store holds.
    /// </summary>
    [Fact]
    public async Task AStoreWithOneRollup_TakesOnlyThatHalf_AndWithNoneTakesNeither_AndEachAnswerEqualsTheRawOnlyAnswer()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(hole: null, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var (start, end) = (store.Day.AddDays(-1), store.Day.AddDays(1));
            var values = await DailySummaryRunBinder.ValuesAsync(store.Connection, ServerId, start, end, cancellationToken: ct);

            await DarlingMcpTestData.ExecAsync(store.Connection, ct, $"DROP MATERIALIZED VIEW collect.{TimescaleSupport.WaitStatsHourlyView}");
            var (reference, halves, taken) = await store.StatementsAsync(start, ct);
            Assert.Equal(new[] { "queries" }, halves.ToArray());
            var rows = await StoreQueryDifferential.AssertSameRowsAsync(store.Connection, reference, taken.Sql, values, cancellationToken: ct);
            Assert.True(rows > 0);

            await DarlingMcpTestData.ExecAsync(store.Connection, ct, $"DROP MATERIALIZED VIEW collect.{TimescaleSupport.QueryStatsIoHourlyView} CASCADE");
            (reference, halves, taken) = await store.StatementsAsync(start, ct);
            Assert.Empty(halves);
            Assert.Equal(rows, await StoreQueryDifferential.AssertSameRowsAsync(store.Connection, reference, taken.Sql, values, cancellationToken: ct));
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// A raw tier window that reaches below the wait hourly's oldest bucket reads those hours raw, and the rows equal the raw-only rows (#11810).
    /// The windows start and end below, in and on the floor hour.
    /// </summary>
    [Fact]
    public async Task AWindowStartingBelowTheWaitHourlysFloor_ReadsTheHoursBelowItRaw_AndTheRowsEqualTheRawOnlyRows()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(FloorHole, ct, WaitFloorHours);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var (h, d) = (store.H, store.Day);
            var floor = h.AddHours(WaitFloorHours);
            var windows = new (string Label, DateTime Start, DateTime End)[]
            {
                ("below the floor, a hole and a partial last hour", d.AddDays(-3).AddMinutes(20), h.AddHours(-1).AddMinutes(30)),
                ("whole days from below the floor", d.AddDays(-3), d.AddDays(1)),
                ("ending below the floor", d.AddDays(-3), h.AddHours(-50).AddMinutes(30)),
                ("ending on the floor", d.AddDays(-3), floor),
                ("starting in the floor hour", floor.AddMinutes(20), h.AddHours(-1).AddMinutes(30)),
                ("starting on the floor", floor, h.AddHours(-1)),
            };

            foreach (var (label, start, end) in windows)
            {
                var (reference, halves, taken) = await store.StatementsAsync(start, ct);
                Assert.Equal(new[] { "queries", "waits" }, halves.ToArray());
                var values = await DailySummaryRunBinder.ValuesAsync(store.Connection, ServerId, start, end, cancellationToken: ct);
                var rows = await StoreQueryDifferential.AssertSameRowsAsync(store.Connection, reference, taken.Sql, values, cancellationToken: ct);
                Assert.True(rows > 0, $"{label}: the window holds days");
            }

            /* The floor is real: the wait hourly holds its first bucket at the floor and none below it, and the raw rows below the floor are there. */
            var hourly = $"SELECT count(*) FROM collect.{TimescaleSupport.WaitStatsHourlyView} WHERE server_id = $1 AND bucket >= $2 AND bucket < $3";
            Assert.Equal(0L, await store.CountAsync(hourly, h.AddHours(-100), floor, ct));
            Assert.True(await store.CountAsync(hourly, floor, floor.AddHours(1), ct) > 0);
            Assert.True(await store.CountAsync(
                "SELECT count(*) FROM collect.wait_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", d.AddDays(-3), floor, ct) > 0);
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// A server with no wait hourly bucket has no floor: one raw scan covers the window, the rows equal the raw-only rows, and no hour is probed (#11810).
    /// </summary>
    [Fact]
    public async Task AServerWithNoWaitHourlyBucket_ReadsTheWholeWindowInOneRawScan_ProbesNoHour_AndTheRowsEqualTheRawOnlyRows()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(hole: null, ct, noWaitBucketForServer: true);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var (h, d) = (store.H, store.Day);
            var windows = new (string Label, DateTime Start, DateTime End)[]
            {
                ("a partial first hour and a partial last hour", d.AddDays(-3).AddMinutes(20), h.AddHours(-1).AddMinutes(30)),
                ("whole days", d.AddDays(-2), d.AddDays(1)),
            };

            foreach (var (label, start, end) in windows)
            {
                var (reference, halves, taken) = await store.StatementsAsync(start, ct);
                Assert.Equal(new[] { "queries", "waits" }, halves.ToArray());
                var values = await DailySummaryRunBinder.ValuesAsync(store.Connection, ServerId, start, end, cancellationToken: ct);
                var rows = await StoreQueryDifferential.AssertSameRowsAsync(store.Connection, reference, taken.Sql, values, cancellationToken: ct);
                Assert.True(rows > 0, $"{label}: the window holds days");
                Assert.Equal(0.0, await LateralProbesAsync(store, taken.Sql, start, end, ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// The lateral raw probe runs once for each hour at or above the wait hourly's floor with no bucket (the hole and the hours past the refresh), and not for
    /// the hours below the floor (#11810).
    /// </summary>
    [Fact]
    public async Task TheLateralProbe_RunsOnlyForTheHoursAtOrAboveTheFloorWithNoBucket_NotForTheHoursBelowIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(FloorHole, ct, WaitFloorHours);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var (h, d) = (store.H, store.Day);
            var (start, end) = (d.AddDays(-3).AddMinutes(20), h.AddHours(-1).AddMinutes(30));
            var hoursBelowTheFloor = (int)(h.AddHours(WaitFloorHours) - start).TotalHours;
            var hoursTheProbeMayTake = (FloorHole.To - FloorHole.From) + 3;
            Assert.True(hoursBelowTheFloor > hoursTheProbeMayTake, "the window holds more hours below the floor than the probe may take");

            var (_, halves, taken) = await store.StatementsAsync(start, ct);
            Assert.Equal(new[] { "queries", "waits" }, halves.ToArray());
            Assert.Equal((double)hoursTheProbeMayTake, await LateralProbesAsync(store, taken.Sql, start, end, ct));
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// A raw tier window that reaches below the io hourly's oldest bucket reads those hours raw in one pass, and each day's unique-query count equals the plain raw
    /// count for the same window (#11820). The restart cases sit below the floor: hashes whose rows on a day are all restart rows, a restart row and a credited row
    /// in one hour, in two hours of a day or on two days, a NULL interval, and a NULL hash credited and restart. The windows start and end below, in and on the
    /// floor hour, and cross a hole above it with an open last hour.
    /// </summary>
    [Fact]
    public async Task AWindowStartingBelowTheIoHourlysFloor_ReadsTheHoursBelowItRaw_AndEachDaysQueryCountEqualsThePlainRawCount()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(FloorHole, ct, ioFloorInsideWindow: true);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var (h, d) = (store.H, store.Day);
            var floor = d.AddHours(IoFloorInsideWindowFromMidnightHours);
            var windows = new (string Label, DateTime Start, DateTime End)[]
            {
                ("below the floor, a hole and a partial last hour", d.AddDays(-3).AddMinutes(20), h.AddHours(-1).AddMinutes(30)),
                ("whole days from below the floor", d.AddDays(-3), d.AddDays(1)),
                ("ending below the floor, before a credited row of the next day", d.AddDays(-3), d.AddDays(-2).AddHours(3)),
                ("ending on the floor", d.AddDays(-3), floor),
                ("starting in the floor hour", floor.AddMinutes(20), h.AddHours(-1).AddMinutes(30)),
                ("starting on the floor", floor, h.AddHours(-1)),
                ("starting between a restart row and its credited row", d.AddDays(-3).AddHours(6).AddMinutes(15), h.AddHours(-1).AddMinutes(30)),
            };

            foreach (var (label, start, end) in windows)
            {
                var (reference, halves, taken) = await store.StatementsAsync(start, ct);
                Assert.Equal(new[] { "queries", "waits" }, halves.ToArray());
                var values = await DailySummaryRunBinder.ValuesAsync(store.Connection, ServerId, start, end, cancellationToken: ct);
                var rows = await StoreQueryDifferential.AssertSameRowsAsync(store.Connection, reference, taken.Sql, values, cancellationToken: ct);
                Assert.True(rows > 0, $"{label}: the window holds days");
                await AssertQueryCountsEqualThePlainRawCountsAsync(store, taken.Sql, values, start, end, label, ct);
            }

            /* The floor is real, the restart cases change the count, and the rows below the floor are there. */
            var hourly = $"SELECT count(*) FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE server_id = $1 AND bucket >= $2 AND bucket < $3";
            Assert.Equal(0L, await store.CountAsync(hourly, h.AddHours(-100), floor, ct));
            Assert.True(await store.CountAsync(hourly, floor, floor.AddHours(1), ct) > 0);
            var firstDay = "SELECT count(DISTINCT query_hash) FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3";
            Assert.True(
                await store.CountAsync(firstDay, d.AddDays(-3), d.AddDays(-2), ct)
                > await store.CountAsync(firstDay + " AND sample_interval_seconds IS DISTINCT FROM 0", d.AddDays(-3), d.AddDays(-2), ct),
                "a restart-only hash sits on the first day, so counting every hash would count more");
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// A server with no io hourly bucket has no floor: one raw pass covers the window, each day's unique-query count equals the plain raw count, and no hour is probed (#11820).
    /// </summary>
    [Fact]
    public async Task AServerWithNoIoHourlyBucket_ReadsTheWholeWindowInOneRawPass_ProbesNoHour_AndTheCountsEqualThePlainRawCounts()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(hole: null, ct, noIoBucketForServer: true);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var (h, d) = (store.H, store.Day);
            var windows = new (string Label, DateTime Start, DateTime End)[]
            {
                ("a partial first hour and a partial last hour", d.AddDays(-3).AddMinutes(20), h.AddHours(-1).AddMinutes(30)),
                ("whole days", d.AddDays(-3), d.AddDays(1)),
            };

            foreach (var (label, start, end) in windows)
            {
                var (reference, halves, taken) = await store.StatementsAsync(start, ct);
                Assert.Equal(new[] { "queries", "waits" }, halves.ToArray());
                var values = await DailySummaryRunBinder.ValuesAsync(store.Connection, ServerId, start, end, cancellationToken: ct);
                var rows = await StoreQueryDifferential.AssertSameRowsAsync(store.Connection, reference, taken.Sql, values, cancellationToken: ct);
                Assert.True(rows > 0, $"{label}: the window holds days");
                await AssertQueryCountsEqualThePlainRawCountsAsync(store, taken.Sql, values, start, end, label, ct);
                Assert.Equal(0.0, await LateralProbesAsync(store, taken.Sql, start, end, ct, "query_stats"));
            }

            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// The lateral raw probe over <c>query_stats</c> runs once for each hour at or above the io hourly's floor with no bucket (the hole, the hours past the refresh
    /// and the cut last hour), and not for the hours below the floor (#11820).
    /// </summary>
    [Fact]
    public async Task TheQueriesProbe_RunsOnlyForTheHoursAtOrAboveTheIoFloorWithNoBucket_NotForTheHoursBelowIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(FloorHole, ct, ioFloorInsideWindow: true);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var (h, d) = (store.H, store.Day);
            var (start, end) = (d.AddDays(-3).AddMinutes(20), h.AddHours(-1).AddMinutes(30));
            var hoursBelowTheFloor = (int)(d.AddHours(IoFloorInsideWindowFromMidnightHours) - start).TotalHours;

            /* The hole, the hour the io refresh stops before (H-2h) and the hour the window cuts (H-1h). */
            var hoursTheProbeMayTake = (FloorHole.To - FloorHole.From) + 2;
            Assert.True(hoursBelowTheFloor > hoursTheProbeMayTake, "the window holds more hours below the floor than the probe may take");

            var (_, halves, taken) = await store.StatementsAsync(start, ct);
            Assert.Equal(new[] { "queries", "waits" }, halves.ToArray());
            Assert.Equal((double)hoursTheProbeMayTake, await LateralProbesAsync(store, taken.Sql, start, end, ct, "query_stats"));
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>Each day's <c>unique_queries</c> of the statement against the distinct credited hashes of the day in raw <c>query_stats</c> over the same window.</summary>
    private static async Task AssertQueryCountsEqualThePlainRawCountsAsync(
        SeededStore store, string sql, object?[] values, DateTime start, DateTime end, string label, CancellationToken ct)
    {
        var plain = new Dictionary<DateTime, long>();
        await using (var command = new NpgsqlCommand(
            "SELECT date_trunc('day', collection_time), count(DISTINCT query_hash) FROM collect.query_stats " +
            "WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3 AND sample_interval_seconds IS DISTINCT FROM 0 GROUP BY 1", store.Connection))
        {
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(start);
            command.Parameters.AddWithValue(end);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                plain[reader.GetDateTime(0)] = reader.GetInt64(1);
            }
        }

        var counted = await store.UniqueQueriesByDayAsync(sql, values, ct);
        Assert.NotEmpty(counted);
        Assert.NotEmpty(plain);
        foreach (var (day, count) in counted)
        {
            Assert.True(count == plain.GetValueOrDefault(day), $"{label}: {day:yyyy-MM-dd} counts {count}, the plain raw count is {plain.GetValueOrDefault(day)}");
        }

        foreach (var day in plain.Keys)
        {
            Assert.True(counted.ContainsKey(day), $"{label}: {day:yyyy-MM-dd} holds credited hashes and the statement has no row for it");
        }
    }

    /// <summary>
    /// The hours the lateral probe over raw <paramref name="relation"/> ran for, from <c>EXPLAIN (ANALYZE, FORMAT JSON)</c>: the hour list's actual rows across loops
    /// at the join that reads <paramref name="relation"/>, as <see cref="ExplainJoinProbe"/> counts, so the join method does not move it.
    /// </summary>
    private static async Task<double> LateralProbesAsync(SeededStore store, string sql, DateTime start, DateTime end, CancellationToken ct, string relation = "wait_stats")
    {
        var waitRelations = new HashSet<string>(StringComparer.Ordinal) { relation };
        await using (var chunks = new NpgsqlCommand(
            $"SELECT chunk_name FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = '{relation}'", store.Connection))
        await using (var reader = await chunks.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                waitRelations.Add(reader.GetString(0));
            }
        }

        await DarlingMcpTestData.ExecAsync(store.Connection, ct, "SET max_parallel_workers_per_gather = 0");
        await DarlingMcpTestData.ExecAsync(store.Connection, ct, "DEALLOCATE ALL");
        await DarlingMcpTestData.ExecAsync(store.Connection, ct, $"PREPARE raw_tier_waits_q({DailySummaryRunBinder.PrepareTypes}) AS {sql}");
        var args = await DailySummaryRunBinder.ExecuteArgsAsync(store.Connection, ServerId, start, end, ct);
        await using var explain = new NpgsqlCommand($"EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE raw_tier_waits_q({args})", store.Connection);
        var plan = Convert.ToString(await explain.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;

        using var document = JsonDocument.Parse(plan);
        var probes = 0.0;
        var joinsReadingWaits = 0;
        Walk(document.RootElement[0].GetProperty("Plan"));
        Assert.True(joinsReadingWaits >= 1, $"the plan joins the hour list to raw {relation}: " + plan);
        return probes;

        void Walk(JsonElement node)
        {
            /* Join inputs only: an InitPlan or SubPlan child is not a side of the join. */
            var inputs = Children(node)
                .Where(c => c.GetProperty("Parent Relationship").GetString() is "Outer" or "Inner")
                .ToList();

            if (inputs.Count == 2 && inputs.Count(Reads) == 1)
            {
                var hours = inputs.Single(c => !Reads(c));
                probes += hours.GetProperty("Actual Rows").GetDouble() * hours.GetProperty("Actual Loops").GetDouble();
                joinsReadingWaits++;
            }

            foreach (var child in Children(node))
            {
                Walk(child);
            }
        }

        bool Reads(JsonElement node) =>
            (node.TryGetProperty("Relation Name", out var name) && waitRelations.Contains(name.GetString() ?? string.Empty))
            || Children(node).Any(Reads);

        static IEnumerable<JsonElement> Children(JsonElement node) =>
            node.TryGetProperty("Plans", out var children) ? children.EnumerateArray() : [];
    }

    private static string[] HalvesOf(RollupAvailability availability, DateTime start)
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal), new Dictionary<string, DateTime>(StringComparer.Ordinal), availability);
        var halves = new List<string>();
        DailySummarySql.RawTierHalvesForTests.Value = halves;
        try
        {
            DailySummarySql.RangeReadFor(RetentionTier.Raw, coverage, start);
        }
        finally
        {
            DailySummarySql.RawTierHalvesForTests.Value = null;
        }

        return halves.ToArray();
    }

    /// <summary>A scratch store with the raw rows seeded and both rollups refreshed. The background workers are stopped, so no policy run moves a ceiling.</summary>
    private sealed class SeededStore : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;

        private SeededStore(ScratchPostgres scratch, NpgsqlConnection connection, DateTime h)
        {
            _scratch = scratch;
            Connection = connection;
            H = h;
            Day = h.Date;
        }

        public NpgsqlConnection Connection { get; }

        public string ConnectionString => _scratch.ConnectionString;

        /// <summary>The current hour, from a clock no later than the real one.</summary>
        public DateTime H { get; }

        /// <summary>Midnight of H's day.</summary>
        public DateTime Day { get; }

        /// <summary>
        /// The raw-only statement (the reference), the halves the builder took for the real statement, and the real statement, for a window starting at
        /// <paramref name="start"/>. The coverage is detected from the store as the callers detect it.
        /// </summary>
        public async Task<(string Reference, List<string> Halves, DailySummaryRangeRead Taken)> StatementsAsync(DateTime start, CancellationToken ct)
        {
            await using var source = NpgsqlDataSource.Create(ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(source, await TimescaleSupport.DetectRollupsAsync(source, ct), ct);

            DailySummarySql.RawTierRollupsOffForTests.Value = true;
            string reference;
            try
            {
                var referenceRead = DailySummarySql.RangeReadFor(RetentionTier.Raw, coverage, start);
                Assert.False(DailySummaryRangeRead.Binds(referenceRead.Sql));
                reference = referenceRead.Sql;
            }
            finally
            {
                DailySummarySql.RawTierRollupsOffForTests.Value = false;
            }

            var halves = new List<string>();
            DailySummarySql.RawTierHalvesForTests.Value = halves;
            try
            {
                var taken = DailySummarySql.RangeReadFor(RetentionTier.Raw, coverage, start);
                return (reference, halves, taken);
            }
            finally
            {
                DailySummarySql.RawTierHalvesForTests.Value = null;
            }
        }

        /// <summary>Every column of every row the statement returns, one string per row.</summary>
        public async Task<List<string>> ReadAsync(string sql, object?[] values, CancellationToken ct)
        {
            await using var command = new NpgsqlCommand(sql, Connection);
            foreach (var value in values)
            {
                command.Parameters.Add(new NpgsqlParameter { Value = value ?? DBNull.Value });
            }

            var rows = new List<string>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount).Select(i =>
                    reader.IsDBNull(i) ? "<null>" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
            }

            return rows;
        }

        /// <summary>The statement's <c>unique_queries</c> for each day it returns.</summary>
        public async Task<Dictionary<DateTime, long>> UniqueQueriesByDayAsync(string sql, object?[] values, CancellationToken ct)
        {
            await using var command = new NpgsqlCommand(sql, Connection);
            foreach (var value in values)
            {
                command.Parameters.Add(new NpgsqlParameter { Value = value ?? DBNull.Value });
            }

            var days = new Dictionary<DateTime, long>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            var dayOrdinal = reader.GetOrdinal("day");
            var countOrdinal = reader.GetOrdinal("unique_queries");
            while (await reader.ReadAsync(ct))
            {
                days[reader.GetDateTime(dayOrdinal)] = Convert.ToInt64(reader.GetValue(countOrdinal), CultureInfo.InvariantCulture);
            }

            return days;
        }

        public async Task<long> CountAsync(string sql, DateTime from, DateTime to, CancellationToken ct, int serverId = ServerId)
        {
            await using var command = new NpgsqlCommand(sql, Connection);
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(from);
            command.Parameters.AddWithValue(to);
            return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
        }

        private async Task StatementsRowsAsync(
            DateTime at, int count, int stepMinutes, string? hash, long cpu, int? interval, CancellationToken ct, int serverId = ServerId, string serverName = ServerName)
        {
            await DarlingMcpTestData.ExecAsync(Connection, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                                                   query_text, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
                  SELECT $1 + g, $2 + g * $3 * INTERVAL '1 minute', $4, $5, 'SalesDb', NULLIF($6, ''), '0xPLAN', '0xH1', '0xP', 'SELECT 1', 3 + g, $7 + g * 13, $7 * 2 + g, $8::int
                  FROM generate_series(0, $9) AS g",
                Interlocked.Add(ref _batchIds, 1_000_000L), at, stepMinutes, serverId, serverName, hash ?? "", cpu, interval, count - 1);
        }

        /// <summary>
        /// The restart cases of the unique-query rule, all below the io hourly's floor (<see cref="IoFloorInsideWindowFromMidnightHours"/>): hashes whose rows on a
        /// day are all restart rows, a restart row in one hour and a credited row in another hour of the day, both in one hour, a NULL interval, a NULL hash
        /// credited and restart, and a restart row one day with the credited row the next.
        /// </summary>
        private async Task RestartCasesBelowTheIoFloorAsync(CancellationToken ct)
        {
            var d3 = Day.AddDays(-3);
            await StatementsRowsAsync(d3.AddHours(2).AddMinutes(10), 1, 0, "0xP_RONLY1", 7_000_000, 0, ct);
            await StatementsRowsAsync(Day.AddDays(-2).AddHours(9).AddMinutes(10), 1, 0, "0xP_RONLY2", 7_000_000, 0, ct);
            await StatementsRowsAsync(d3.AddHours(3).AddMinutes(5), 1, 0, "0xP_SPLIT", 7_000_000, 0, ct);
            await StatementsRowsAsync(d3.AddHours(15).AddMinutes(20), 1, 0, "0xP_SPLIT", 500, 300, ct);
            await StatementsRowsAsync(d3.AddHours(6).AddMinutes(5), 1, 0, "0xP_SAME", 7_000_000, 0, ct);
            await StatementsRowsAsync(d3.AddHours(6).AddMinutes(25), 1, 0, "0xP_SAME", 500, 300, ct);
            await StatementsRowsAsync(d3.AddHours(8).AddMinutes(30), 1, 0, "0xP_NULLI", 500, null, ct);
            await StatementsRowsAsync(d3.AddHours(9), 1, 0, null, 500, 300, ct);
            await StatementsRowsAsync(d3.AddHours(9).AddMinutes(10), 1, 0, null, 7_000_000, 0, ct);
            await StatementsRowsAsync(d3.AddHours(20).AddMinutes(15), 1, 0, "0xP_NEXT", 7_000_000, 0, ct);
            await StatementsRowsAsync(Day.AddDays(-2).AddHours(5).AddMinutes(15), 1, 0, "0xP_NEXT", 500, 300, ct);
        }

        private async Task WaitsRowsAsync(DateTime at, int count, int stepMinutes, string waitType, long delta, CancellationToken ct)
        {
            await DarlingMcpTestData.ExecAsync(Connection, ct,
                @"INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
                  SELECT $1 + g, $2 + g * $3 * INTERVAL '1 minute', $4, $5, $6, 5, $7 + (g % 7), 300
                  FROM generate_series(0, $8) AS g",
                Interlocked.Add(ref _batchIds, 1_000_000L), at, stepMinutes, ServerId, ServerName, waitType, delta, count - 1);
        }

        /// <summary>Another server's wait series, one row every 20 minutes from <paramref name="first"/>: the wait hourly holds buckets while the read server has none.</summary>
        public async Task OtherServerWaitsAsync(DateTime first, int count, CancellationToken ct)
        {
            await DarlingMcpTestData.ExecAsync(Connection, ct,
                @"INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
                  SELECT $1 + g, $2 + g * 20 * INTERVAL '1 minute', $3, $4, 'SOS_SCHEDULER_YIELD', 5, 900 + (g % 7), 300
                  FROM generate_series(0, $5) AS g",
                Interlocked.Add(ref _batchIds, 1_000_000L), first, OtherServerId, OtherServerName, count - 1);
        }

        /// <summary>
        /// <paramref name="hole"/>, when set, is the range <c>[H + From, H + To)</c> (hours, negative behind H) both rollups skip while the raw rows hold it.
        /// The io hourly is refreshed up to H-2h and the wait hourly up to H-3h.
        /// <paramref name="waitHourlyFromHours"/> sets the wait hourly's floor, and <paramref name="noWaitBucketForServer"/> leaves buckets for another server only.
        /// <paramref name="ioFloorInsideWindow"/> starts the io hourly at <see cref="IoFloorInsideWindowFromMidnightHours"/> from midnight, with the restart cases
        /// below it, and <paramref name="noIoBucketForServer"/> leaves io buckets for another server only, with the same restart cases.
        /// </summary>
        public static async Task<SeededStore?> CreateAsync(
            (int From, int To)? hole, CancellationToken ct, int waitHourlyFromHours = -100, bool noWaitBucketForServer = false,
            bool ioFloorInsideWindow = false, bool noIoBucketForServer = false)
        {
            var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
                "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live Daily Summary raw tier tests.");

            var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
            var connection = new NpgsqlConnection(scratch.ConnectionString);
            var created = false;
            try
            {
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);
                Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct),
                    "The io hourly and the wait hourly are TimescaleDB continuous aggregates.");
                await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

                await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
                {
                    await stop.ExecuteNonQueryAsync(ct);
                }

                await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

                var now = LiveClock.NowNotAfterReal();
                var h = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
                var store = new SeededStore(scratch, connection, h);
                var first = h.Date.AddDays(-3);
                var count = (int)((h.AddHours(1) - first).TotalMinutes / 20);

                /* Query series. A credited row every 20 minutes (on the hour too), and a hash seen every six hours. */
                await store.StatementsRowsAsync(first, count, 20, "0xA1", 1_000, 300, ct);
                await store.StatementsRowsAsync(first.AddMinutes(30), count / 18, 360, "0xB1", 800, 300, ct);

                /* Hashes by where their credited rows sit: a held hour only, a raw hour only, both, and both on the same day. */
                await store.StatementsRowsAsync(h.Date.AddDays(-1).AddHours(13).AddMinutes(20), 1, 0, "0xHELD", 500, 300, ct);
                await store.StatementsRowsAsync(h.AddHours(-1).AddMinutes(30), 1, 0, "0xRAW", 500, 300, ct);
                await store.StatementsRowsAsync(h, 1, 0, "0xOPEN", 500, 300, ct);
                await store.StatementsRowsAsync(h.AddHours(-5), 1, 0, "0xBOTH", 500, 300, ct);
                await store.StatementsRowsAsync(h.AddHours(-1).AddMinutes(10), 1, 0, "0xBOTH", 500, 300, ct);
                await store.StatementsRowsAsync(h.AddHours(-2), 1, 0, "0xEDGE", 500, 300, ct);

                /* Restart rows (interval 0, non-zero deltas): a hash with restart rows only, one whose restart row is in a held hour and credited row in a raw hour, and the reverse. */
                await store.StatementsRowsAsync(h.AddHours(-5).AddMinutes(5), 1, 0, "0xRESTART", 7_000_000, 0, ct);
                await store.StatementsRowsAsync(h.AddHours(-1).AddMinutes(5), 1, 0, "0xRESTART", 7_000_000, 0, ct);
                await store.StatementsRowsAsync(h.AddHours(-6).AddMinutes(5), 1, 0, "0xRHELD", 7_000_000, 0, ct);
                await store.StatementsRowsAsync(h.AddHours(-1).AddMinutes(15), 1, 0, "0xRHELD", 500, 300, ct);
                await store.StatementsRowsAsync(h.AddHours(-1).AddMinutes(20), 1, 0, "0xRRAW", 7_000_000, 0, ct);
                await store.StatementsRowsAsync(h.AddHours(-6).AddMinutes(15), 1, 0, "0xRRAW", 500, 300, ct);

                /* A NULL hash (credited and restart), and a NULL interval (a row from before the column) in a held hour and in a raw hour. */
                await store.StatementsRowsAsync(h.AddHours(-7), 1, 0, null, 500, 300, ct);
                await store.StatementsRowsAsync(h.AddHours(-1).AddMinutes(40), 1, 0, null, 7_000_000, 0, ct);
                await store.StatementsRowsAsync(h.AddHours(-7).AddMinutes(25), 1, 0, "0xNULLI", 500, null, ct);
                await store.StatementsRowsAsync(h.AddHours(-1).AddMinutes(25), 1, 0, "0xNULLI2", 500, null, ct);

                /* Rows exactly on the day boundaries a window's edge falls on. */
                await store.StatementsRowsAsync(h.Date.AddDays(-1), 1, 0, "0xDAYBEFORE", 500, 300, ct);
                await store.StatementsRowsAsync(h.Date, 1, 0, "0xDAY", 500, 300, ct);

                /* A hash only the held hours H-12h to H-8h hold (the raw rows of those hours are deleted in a test), and a hash and a wait that sit in the second half of
                   H-6h, the hour a window ending half way through it cuts. */
                await store.StatementsRowsAsync(h.AddHours(-10).AddMinutes(7), 1, 0, "0xGONE", 500, 300, ct);
                await store.StatementsRowsAsync(h.AddHours(-6).AddMinutes(45), 1, 0, "0xCUTEND", 500, 300, ct);
                await store.WaitsRowsAsync(h.AddHours(-6).AddMinutes(45), 1, 0, "WAIT_CUTEND", 250_000, ct);

                /* A hash and a wait only the hole's hours hold. */
                await store.StatementsRowsAsync(h.AddHours(-28), 1, 0, "0xHOLE", 500, 300, ct);

                /* Wait series. Each type's total differs from every other's, the two spellings of one type merge, and the top wait of a day is not a tie. */
                await store.WaitsRowsAsync(first, count, 20, "SOS_SCHEDULER_YIELD", 100, ct);
                await store.WaitsRowsAsync(first, count, 20, "PAGEIOLATCH_SH ", 200, ct);
                await store.WaitsRowsAsync(first.AddMinutes(10), count, 20, "PAGEIOLATCH_SH", 300, ct);
                await store.WaitsRowsAsync(first.AddMinutes(10), count, 20, "CXCONSUMER", 400, ct);
                await store.WaitsRowsAsync(first, count, 20, "WRITELOG", 700, ct);

                /* A burst in a held hour of yesterday and one in a raw hour, non-positive deltas in both, a type with no positive row, and a burst in the hole's hours. */
                await store.WaitsRowsAsync(h.Date.AddDays(-1).AddHours(10).AddMinutes(5), 1, 0, "BURST_HELD", 400_000, ct);
                await store.WaitsRowsAsync(h.AddHours(-1).AddMinutes(5), 1, 0, "BURST_RAW", 350_000, ct);
                await store.WaitsRowsAsync(h.AddHours(-9).AddMinutes(1), 1, 0, "WRITELOG", -500, ct);
                await store.WaitsRowsAsync(h.AddHours(-1).AddMinutes(2), 1, 0, "WRITELOG", -500, ct);
                await store.WaitsRowsAsync(h.AddHours(-9).AddMinutes(3), 1, 0, "NEGATIVE_ONLY", -10, ct);
                await store.WaitsRowsAsync(h.AddHours(-28).AddMinutes(4), 1, 0, "HOLE_WAIT", 600_000, ct);

                if (ioFloorInsideWindow || noIoBucketForServer)
                {
                    await store.RestartCasesBelowTheIoFloorAsync(ct);
                }

                if (noWaitBucketForServer || noIoBucketForServer)
                {
                    await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, OtherServerName, ct);
                }

                if (noWaitBucketForServer)
                {
                    await store.OtherServerWaitsAsync(first, count, ct);
                }

                if (noIoBucketForServer)
                {
                    await store.StatementsRowsAsync(first, count, 20, "0xA1", 1_000, 300, ct, OtherServerId, OtherServerName);
                }

                await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
                foreach (var (view, ceilingHours) in new[] { (TimescaleSupport.QueryStatsIoHourlyView, -2), (TimescaleSupport.WaitStatsHourlyView, -3) })
                {
                    var viewFrom = view == TimescaleSupport.WaitStatsHourlyView
                        ? h.AddHours(waitHourlyFromHours)
                        : ioFloorInsideWindow ? store.Day.AddHours(IoFloorInsideWindowFromMidnightHours) : h.AddHours(-100);
                    var windows = hole is (int holeFrom, int holeTo)
                        ? new[] { (viewFrom, h.AddHours(holeFrom)), (h.AddHours(holeTo), h.AddHours(ceilingHours)) }
                        : new[] { (viewFrom, h.AddHours(ceilingHours)) };
                    foreach (var (refreshFrom, refreshTo) in windows)
                    {
                        await using var command = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                        command.Parameters.AddWithValue(refreshFrom);
                        command.Parameters.AddWithValue(refreshTo);
                        await command.ExecuteNonQueryAsync(ct);
                    }
                }

                if (noIoBucketForServer)
                {
                    var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);
                    Assert.NotNull(materialization);
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        $"DELETE FROM \"{materialization!.Value.Schema}\".\"{materialization.Value.Name}\" WHERE server_id = $1", ServerId);
                }

                if (noWaitBucketForServer)
                {
                    var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.WaitStatsHourlyView, ct);
                    Assert.NotNull(materialization);
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        $"DELETE FROM \"{materialization!.Value.Schema}\".\"{materialization.Value.Name}\" WHERE server_id = $1", ServerId);
                }

                /* The rollups hold rows, and stop at the ceilings. */
                var waitHourlyCount = $"SELECT count(*) FROM collect.{TimescaleSupport.WaitStatsHourlyView} WHERE server_id = $1 AND bucket >= $2 AND bucket < $3";
                var ioHourlyCount = $"SELECT count(*) FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE server_id = $1 AND bucket >= $2 AND bucket < $3";
                if (noIoBucketForServer)
                {
                    Assert.Equal(0L, await store.CountAsync(ioHourlyCount, h.AddHours(-100), h.AddHours(100), ct));
                    Assert.True(await store.CountAsync(ioHourlyCount, h.AddHours(-100), h.AddHours(-2), ct, OtherServerId) > 0, "the io hourly holds buckets, for another server");
                }
                else
                {
                    Assert.True(await store.CountAsync(ioHourlyCount, h.AddHours(-100), h.AddHours(-2), ct) > 0);
                    Assert.Equal(0L, await store.CountAsync(ioHourlyCount, h.AddHours(-2), h.AddHours(100), ct));
                }

                if (noWaitBucketForServer)
                {
                    Assert.Equal(0L, await store.CountAsync(waitHourlyCount, h.AddHours(-100), h.AddHours(100), ct));
                    Assert.True(await store.CountAsync(waitHourlyCount, h.AddHours(-100), h.AddHours(-3), ct, OtherServerId) > 0, "the wait hourly holds buckets, for another server");
                }
                else
                {
                    Assert.True(await store.CountAsync(waitHourlyCount, h.AddHours(-100), h.AddHours(-3), ct) > 0);
                    Assert.Equal(0L, await store.CountAsync(waitHourlyCount, h.AddHours(-3), h.AddHours(100), ct));
                }

                created = true;
                return store;
            }
            finally
            {
                if (!created)
                {
                    await connection.DisposeAsync();
                    await scratch.DisposeAsync();
                }
            }
        }

        public Task CleanupAsync(bool bodySucceeded) =>
            LiveStoreCleanup.RunAsync(ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt), CultureInfo.InvariantCulture));
            });

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }
}
