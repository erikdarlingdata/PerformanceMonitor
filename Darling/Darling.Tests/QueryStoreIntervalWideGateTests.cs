/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Unit coverage for #3953's grid/MCP top gate (ruling issuecomment-5836972848; review D4R items H3, M1):
/// <see cref="QueryStoreIntervalWide.UseTable"/>, each clause alone flipping the answer to raw. Mirrors
/// <c>PlanRegressionIntervalTableEquivalenceTests</c>' own <c>UseTable</c> theory for V143's gate. The live
/// equality, clamp and end-to-end gate tests belong beside the grid/MCP top reads that call this decision.
/// </summary>
public sealed class QueryStoreIntervalWideGateTests
{
    private static readonly DateTime WindowEnd = new(2026, 9, 25, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowStart = WindowEnd.AddHours(-24);
    private static readonly TimeSpan MinWindow = QueryStoreIntervalWide.GridWideMinWindow;

    /// <summary>Every argument defaults to a value that alone passes its own clause, so a test overrides only
    /// the one input the clause under test cares about. The clock (#7746) defaults to the window end: the purge's clock
    /// reads as now, and the window ends now.</summary>
    private static bool Rule(
        DateTime? filledSince = null, bool hasPending = false, DateTime? rawFloor = null,
        DateTime? windowStart = null, DateTime? windowEnd = null, DateTime? literalWindowEnd = null,
        DateTime? appliedThrough = null, DateTime? tableFloor = null, TimeSpan? minWindow = null, DateTime? tableFloorAllServers = null,
        DateTime? utcNow = null) =>
        QueryStoreIntervalWide.UseTable(
            filledSince ?? WindowStart.AddDays(-1), hasPending, rawFloor,
            windowStart ?? WindowStart, windowEnd ?? WindowEnd, literalWindowEnd,
            appliedThrough ?? WindowEnd, tableFloor ?? WindowStart.AddDays(-2), minWindow ?? MinWindow, tableFloorAllServers, utcNow ?? WindowEnd);

    [Fact]
    public void EveryClauseHolding_ReadsTheTable() => Assert.True(Rule());

    [Fact]
    public void Clause1_NoCoverageRow_ReadsRaw() =>
        // A real DateTime? null (no coverage row at all) — bypasses Rule's "unset means default" sentinel.
        Assert.False(QueryStoreIntervalWide.UseTable(
            filledSince: null, hasPending: false, rawFloor: null, windowStart: WindowStart, windowEnd: WindowEnd,
            literalWindowEnd: null, appliedThrough: WindowEnd, tableFloor: WindowStart.AddDays(-2), minWindow: MinWindow));

    [Fact]
    public void Clause1_PendingBatch_ReadsRaw_EvenWithGoodCoverage() => Assert.False(Rule(hasPending: true));

    [Fact]
    public void Clause2_FilledSinceAfterMaxOfRawFloorAndWindowStart_ReadsRaw() =>
        // filledSince sits after both the (absent) raw floor and the window start: the table's claim starts
        // later than the window needs.
        Assert.False(Rule(filledSince: WindowEnd));

    [Fact]
    public void Clause3_TableFloorShortOfThePurgeEdgeMargin_ReadsRaw()
    {
        /* #5541: the raw read counts a snapshot by collection_time alone, so a snapshot collected at or after the window
           start can belong to an interval that began down to S - PurgeEdgeMargin (a 1440-minute interval collected up to
           an hour plus the catch-up cap after it ended). A table floor between S - 26 h and S - 24 h used to pass the
           old S - 1 day arm and then miss that interval. Raw has no floor here (a plain store), so only 3b can pass. */
        Assert.False(Rule(tableFloor: WindowStart.AddHours(-24)));
        Assert.False(Rule(tableFloor: WindowStart - QueryStoreIntervalWide.PurgeEdgeMargin + TimeSpan.FromMinutes(1)));
        Assert.False(Rule(tableFloor: WindowStart.AddHours(-23)));
    }

    [Fact]
    public void Clause3_ReviewFailingInput_AOneDayIntervalCollectedJustAfterTheWindowStart_ReadsRaw()
    {
        /* The round-1 review's pure form: default retention (raw keeps 30 days, so R is far below H and 3a fails),
           H = S - 24 h, a 12 h minimum window. It returned true before the fix. */
        var s = WindowStart;
        Assert.False(QueryStoreIntervalWide.UseTable(
            s.AddDays(-1), false, s.AddDays(-10), s, s.AddDays(1), null, s.AddDays(1), s.AddHours(-24), TimeSpan.FromHours(12)));
    }

    [Fact]
    public void Clause3_TableFloorAtOrBeyondThePurgeEdgeMargin_ReadsTheTable()
    {
        Assert.True(Rule(tableFloor: WindowStart - QueryStoreIntervalWide.PurgeEdgeMargin));
        Assert.True(Rule(tableFloor: WindowStart - QueryStoreIntervalWide.PurgeEdgeMargin - TimeSpan.FromMinutes(1)));
    }

    [Fact]
    public void Clause3_NoRowForTheServer_TakesThePurgeCutoffAsItsFloor()
    {
        /* #12637: a plain store (no raw floor) with a 30-day window reads raw, because raw can hold rows the purge dropped from the
           table. A short window, and a raw floor above the cutoff, still read the table. With no clock the answer is raw. */
        var end = WindowEnd;
        bool Empty(DateTime start, DateTime? rawFloor, DateTime? utcNow) => QueryStoreIntervalWide.UseTable(
            end.AddDays(-40), false, rawFloor, start, end, null, end, tableFloor: null, MinWindow, utcNow: utcNow);
        Assert.False(Empty(end.AddDays(-30), null, end));
        Assert.True(Empty(end.AddDays(-2), null, end));
        Assert.True(Empty(end.AddDays(-30), end.AddDays(-4), end));
        Assert.False(Empty(end.AddDays(-2), null, null));
    }

    [Fact]
    public void Clause3_YoungServerFloor_PassesOnTheWholeTableFloor_AtOrBeyondTheMargin()
    {
        /* #7746: a server enrolled 30 hours ago has its first intervals as its whole history, so its own floor sits inside the margin.
           The purge runs over the whole table with one cutoff, so the table's floor over every server bounds what it dropped for this
           server too, and ten days back it is well past the margin. */
        var young = WindowStart.AddHours(-6);
        Assert.False(Rule(tableFloor: young));
        Assert.True(Rule(tableFloor: young, tableFloorAllServers: WindowStart.AddDays(-10)));
        Assert.True(Rule(tableFloor: young, tableFloorAllServers: WindowStart - QueryStoreIntervalWide.PurgeEdgeMargin));
    }

    [Fact]
    public void Clause3_WholeTableFloorInsideTheMargin_OrUnread_LeavesTheServerOnRaw()
    {
        /* Every server young, or the whole-table floor not read: nothing shows the purge dropped nothing, so the answer is raw. */
        var young = WindowStart.AddHours(-6);
        Assert.False(Rule(tableFloor: young, tableFloorAllServers: WindowStart - QueryStoreIntervalWide.PurgeEdgeMargin + TimeSpan.FromMinutes(1)));
        Assert.False(Rule(tableFloor: young, tableFloorAllServers: young));
        Assert.False(Rule(tableFloor: young, tableFloorAllServers: null));
        /* The whole-table floor is taken only with the clock that raises it to the purge horizon. */
        Assert.False(QueryStoreIntervalWide.UseTable(
            WindowStart.AddDays(-1), false, null, WindowStart, WindowEnd, null, WindowEnd, young, MinWindow, WindowStart.AddDays(-10), utcNow: null));
        /* A whole-table floor above the server's own (a purge between the two reads) never widens what the server's own floor allows. */
        Assert.False(Rule(tableFloor: WindowStart.AddHours(-25), tableFloorAllServers: WindowStart.AddHours(-1)));
    }

    [Fact]
    public void Clause3_WholeTableFloorBelowTheHorizon_IsRaisedToIt_SoAMatureServerKeepsRaw()
    {
        /* #7746: UpsertSql copies first_execution_time from raw with no lower bound, and raw takes it from the monitored server's clock,
           so one server whose clock runs behind holds rows below the purge's horizon (the purge's clock minus WideHorizonDays) until the
           next purge. Such a row is no purge edge. A mature server on a plain store (raw keeps 30 days, so 3a cannot pass) with a 14-day
           window: its own floor, ten days back, refuses 3b, and the whole-table floor is raised to the horizon, so it refuses too, and
           being mature (its own floor 14 days above its claim) it never takes the whole-table floor at all. Taken as read, the skewed
           floor would send the window to the table and drop days 10 to 14 of it. The coverage claim starts below the window, so clause 2
           holds and every refusal here is clause 3's. */
        var end = WindowEnd;
        var start = end.AddDays(-14);
        var mature = end.AddDays(-10);
        var filled = start.AddDays(-1);
        Assert.False(Rule(filledSince: filled, windowStart: start, tableFloor: mature, appliedThrough: end, utcNow: end));
        Assert.False(Rule(filledSince: filled, windowStart: start, tableFloor: mature, appliedThrough: end, tableFloorAllServers: end.AddDays(-20), utcNow: end));
        /* The skewed floor exactly at S - 26 h is the edge 3b would pass on as read. */
        Assert.False(Rule(filledSince: filled, windowStart: start, tableFloor: mature, appliedThrough: end, tableFloorAllServers: start - QueryStoreIntervalWide.PurgeEdgeMargin, utcNow: end));
        /* The clamp only raises: a young server still passes on a whole-table floor at the horizon, which is past the margin. */
        Assert.True(Rule(tableFloor: WindowStart.AddHours(-6), tableFloorAllServers: WindowEnd.AddDays(-QueryStoreIntervalPartitions.WideHorizonDays), utcNow: WindowEnd));
    }

    [Fact]
    public void Clause3_AStaleAppliedThrough_DoesNotLowerThePurgeHorizon_ForAMatureServer()
    {
        /* #7746: the purge cuts at the service clock minus WideHorizonDays. A server whose batches stopped keeps its applied_through where
           they stopped while the purge keeps cutting, so a horizon taken from applied_through sits below the purge's, and a skewed row
           between the two would be taken as read. The round-2 shape with the batches stopped six days ago: the mature server's own
           floor, ten days back, refuses the 14-day window, and a skewed row 15 days 6 hours back sits below the window's edge
           (S - 26 h, 15 days 2 hours back) and above applied_through minus ten days. Taken as read it sends the window to the table,
           which drops days 10 to 14 that raw holds. */
        var end = WindowEnd;
        var start = end.AddDays(-14);
        var mature = end.AddDays(-10);
        var filled = start.AddDays(-1);
        Assert.False(Rule(filledSince: filled, windowStart: start, tableFloor: mature, appliedThrough: end.AddDays(-6), tableFloorAllServers: end.AddDays(-15).AddHours(-6), utcNow: end));
    }

    [Fact]
    public void Clause3_AYoungServersWholeTableFloor_IsRaisedToThePurgesClock_NotToItsAppliedThrough()
    {
        /* #7746: a server enrolled ten days ago, whose batches stopped six days ago. Its coverage claim and its own floor are ten days
           back (the floor an hour above the claim, its first interval), and the window is the ten days since the claim, so clause 2
           holds and the own floor refuses 3b by the margin. The purge has cut at the service clock minus ten days, so intervals of this
           server that began just below the claim are gone while raw still holds snapshots of them collected inside the window. A
           skewed row 20 days back, raised only to applied_through minus ten days (16 days back), would pass 3b and lose them. Raised
           to the purge's own horizon it refuses. A clock as stale as applied_through lets the row through, so the clock is what decides. */
        var end = WindowEnd;
        var filled = end.AddDays(-10);
        Assert.False(Rule(filledSince: filled, windowStart: filled, tableFloor: filled.AddHours(1), appliedThrough: end.AddDays(-6), tableFloorAllServers: end.AddDays(-20), utcNow: end));
        Assert.True(Rule(filledSince: filled, windowStart: filled, tableFloor: filled.AddHours(1), appliedThrough: end.AddDays(-6), tableFloorAllServers: end.AddDays(-20), utcNow: end.AddDays(-6)));
    }

    [Fact]
    public void Clause3_AMatureServer_NeverTakesTheWholeTableFloor()
    {
        /* #7746's shape is the newly enrolled server, whose own floor is its first interval and sits within one interval plus the margin
           of its filled_since. A mature server's own floor is far above its filled_since: the purge's last cutoff, or a gap in its own
           history, and another server's row tells the two apart no better than its own floor does. So it keeps raw on its own floor
           and never pays for the whole-table read. Plain store, 7-day window, own floor 8 days back (inside S - 26 h), another server's
           row 9 days back, above the purge horizon and so untouched by the clamp, that would pass 3b taken as H. The same inputs with
           the claim an hour below the floor are a server enrolled eight days ago, and it passes on that row. */
        var end = WindowEnd;
        var start = end.AddDays(-7);
        var own = end.AddDays(-8);
        Assert.False(Rule(filledSince: end.AddDays(-60), windowStart: start, tableFloor: own, appliedThrough: end, tableFloorAllServers: end.AddDays(-9), utcNow: end));
        Assert.True(Rule(filledSince: own.AddHours(-1), windowStart: start, tableFloor: own, appliedThrough: end, tableFloorAllServers: end.AddDays(-9), utcNow: end));
        /* The span is one interval plus the margin on either side of the claim. */
        Assert.True(QueryStoreIntervalWide.IsYoungFloor(end, end + QueryStoreIntervalWide.YoungFloorSpan));
        Assert.True(QueryStoreIntervalWide.IsYoungFloor(end, end - QueryStoreIntervalWide.YoungFloorSpan));
        Assert.False(QueryStoreIntervalWide.IsYoungFloor(end, end + QueryStoreIntervalWide.YoungFloorSpan + TimeSpan.FromMinutes(1)));
        Assert.False(QueryStoreIntervalWide.IsYoungFloor(end, end - QueryStoreIntervalWide.YoungFloorSpan - TimeSpan.FromMinutes(1)));
        Assert.Equal(TimeSpan.FromHours(51) + TimeSpan.FromMinutes(15), QueryStoreIntervalWide.YoungFloorSpan);
    }

    [Fact]
    public void Clause3_RawFloorAtOrAboveTableFloorPlusMargin_ReadsTheTable_EvenOutsideTheMargin()
    {
        /* The table floor sits 12h under the window start, short of the purge-edge margin, so only 3a can pass. */
        var h = WindowStart.AddHours(-12);
        Assert.True(Rule(rawFloor: h + QueryStoreIntervalWide.PurgeEdgeMargin, tableFloor: h));
        Assert.True(Rule(rawFloor: h + QueryStoreIntervalWide.PurgeEdgeMargin + TimeSpan.FromMinutes(1), tableFloor: h));
    }

    [Fact]
    public void Clause3_RawFloorWithinTheMarginOfTheTableFloor_ReadsRaw()
    {
        /* #5541: raw drops a snapshot by collection_time, the table drops an interval by first_execution_time, so
           raw at or just above the table floor can still hold a snapshot of an interval the table dropped. */
        var h = WindowStart.AddHours(-12);
        Assert.False(Rule(rawFloor: h, tableFloor: h));
        Assert.False(Rule(rawFloor: h + QueryStoreIntervalWide.PurgeEdgeMargin - TimeSpan.FromMinutes(1), tableFloor: h));
    }

    [Fact]
    public void Clause4_OpenEnd_SkipsTheAppliedThroughComparison() =>
        // appliedThrough sits after the window end (as a viewer clock running behind the store's would produce),
        // but literalWindowEnd is null (a preset): clause 4 never fires.
        Assert.True(Rule(literalWindowEnd: null, appliedThrough: WindowEnd.AddMinutes(5)));

    [Fact]
    public void Clause4_LiteralEndBeforeAppliedThrough_ReadsRaw() =>
        Assert.False(Rule(literalWindowEnd: WindowEnd, appliedThrough: WindowEnd.AddMinutes(5)));

    [Fact]
    public void Clause4_LiteralEndAtOrAfterAppliedThrough_ReadsTheTable() =>
        Assert.True(Rule(literalWindowEnd: WindowEnd, appliedThrough: WindowEnd));

    [Fact]
    public void Clause5_WindowShorterThanTheMinimum_ReadsRaw() =>
        Assert.False(Rule(windowStart: WindowEnd.AddHours(-1)));

    /// <summary>#12998: a short window reads the table only when raw no longer holds its start. The floor is given in
    /// minutes after the window's start.</summary>
    [Theory]
    [InlineData(120, true)] /* raw dropped all of it */
    [InlineData(30, true)] /* raw dropped its start */
    [InlineData(0, false)] /* raw holds its start */
    [InlineData(-1440, false)]
    public void Clause5_ShortWindow_ReadsTheTableOnlyForWhatRawDropped(int rawFloorAfterStart, bool expected)
    {
        var start = WindowEnd.AddHours(-1);
        Assert.Equal(expected, Rule(windowStart: start, rawFloor: start.AddMinutes(rawFloorAfterStart)));
    }

    /// <summary>#12998: a live short window never asks the gate. A long one, or one that starts before raw's retention, does.</summary>
    [Fact]
    public void TheTopRead_AsksForALongWindow_OrAnOldStart()
    {
        var now = DateTime.UtcNow;
        bool May(DateTime start, double hours) => DarlingDataReader.QueryStoreTopMayReadTable(start, start.AddHours(hours));

        Assert.True(May(now.AddHours(-24), 24));
        Assert.False(May(now.AddHours(-1), 1));
        Assert.False(May(now - TimescaleSupport.RawRetentionSpan + TimeSpan.FromHours(1), 23));
        Assert.True(May(now - TimescaleSupport.RawRetentionSpan - TimeSpan.FromHours(1), 1));
    }

    [Fact]
    public void Clause5_WindowAtExactlyTheMinimum_ReadsTheTable() =>
        Assert.True(Rule(windowStart: WindowEnd - MinWindow));

    [Fact]
    public void ClampedStart_UsesTheRawFloor_OnlyWhenItIsAfterTheWindowStart()
    {
        Assert.Equal(WindowStart, QueryStoreIntervalWide.ClampedStart(null, WindowStart));
        Assert.Equal(WindowStart, QueryStoreIntervalWide.ClampedStart(WindowStart.AddHours(-1), WindowStart));

        var laterFloor = WindowStart.AddHours(1);
        Assert.Equal(laterFloor, QueryStoreIntervalWide.ClampedStart(laterFloor, WindowStart));
    }

    private static readonly DateTime Floor = WindowStart.AddDays(4);

    [Theory]
    [InlineData(null, 0, true)]
    [InlineData(5, 0, true)]
    [InlineData(60, 60, true)]
    [InlineData(61, 5, false)]
    [InlineData(5, 61, true)]
    [InlineData(60, 65, true)]
    [InlineData(0, 5, false)]
    public void CadenceAllowsBelowFloor_SixtyMinutesSet_AndSixtyFiveObserved(int? cadence, int gapMinutes, bool expected) =>
        Assert.Equal(expected, QueryStoreIntervalWide.CadenceAllowsBelowFloor(cadence, TimeSpan.FromMinutes(gapMinutes == 0 ? 5 : gapMinutes)));

    [Fact]
    public void CadenceAllowsBelowFloor_AGapOverSixtyFiveMinutes_IsRefused() =>
        Assert.False(QueryStoreIntervalWide.CadenceAllowsBelowFloor(60, new TimeSpan(1, 5, 1)));

    [Fact]
    public void CadenceAllowsBelowFloor_UnknownGap_IsRefused() =>
        Assert.False(QueryStoreIntervalWide.CadenceAllowsBelowFloor(5, null));

    [Fact]
    public void PurgeEdgeMargin_IsOneDayThreeHoursFifteenMinutes() =>
        Assert.Equal(TimeSpan.FromHours(27) + TimeSpan.FromMinutes(15), QueryStoreIntervalWide.PurgeEdgeMargin);

    [Fact]
    public void ExactBelowFloorStart_NoFloorOrFloorAtOrBelowWindowStart_IsNull()
    {
        Assert.Null(QueryStoreIntervalWide.ExactBelowFloorStart(null, WindowStart, WindowStart, WindowStart.AddDays(-9)));
        Assert.Null(QueryStoreIntervalWide.ExactBelowFloorStart(WindowStart, WindowStart, WindowStart, WindowStart.AddDays(-9)));
    }

    [Fact]
    public void ExactBelowFloorStart_NoTableFloor_IsNull() =>
        Assert.Null(QueryStoreIntervalWide.ExactBelowFloorStart(Floor, WindowStart, WindowStart, null));

    [Fact]
    public void ExactBelowFloorStart_AllBoundsBelowWindow_IsWindowStart() =>
        Assert.Equal(WindowStart, QueryStoreIntervalWide.ExactBelowFloorStart(Floor, WindowStart, WindowStart.AddDays(-1), WindowStart.AddDays(-5))!.Value.Start);

    [Fact]
    public void ExactBelowFloorStart_FilledSinceLater_IsFilledSince() =>
        Assert.Equal(WindowStart.AddDays(1), QueryStoreIntervalWide.ExactBelowFloorStart(Floor, WindowStart, WindowStart.AddDays(1), WindowStart.AddDays(-5))!.Value.Start);

    [Fact]
    public void ExactBelowFloorStart_TableFloorPlusMarginLater_IsThatBound() =>
        Assert.Equal(WindowStart.AddDays(2) + QueryStoreIntervalWide.PurgeEdgeMargin,
            QueryStoreIntervalWide.ExactBelowFloorStart(Floor, WindowStart, WindowStart, WindowStart.AddDays(2))!.Value.Start);

    [Fact]
    public void ExactBelowFloorStart_BoundAtOrPastTheFloor_IsNull()
    {
        Assert.Null(QueryStoreIntervalWide.ExactBelowFloorStart(Floor, WindowStart, Floor, WindowStart.AddDays(-5)));
        Assert.Null(QueryStoreIntervalWide.ExactBelowFloorStart(Floor, WindowStart, WindowStart, Floor));
    }

    [Fact]
    public void WideReadPlan_EffectiveStart_IsReadStartWhenTheTableServes() =>
        Assert.Equal(WindowStart.AddDays(1), new QueryStoreIntervalWide.WideReadPlan(true, Floor, WindowStart.AddDays(1), WindowStart.AddDays(1)).EffectiveStart);

    [Fact]
    public void WideReadPlan_EffectiveStart_IsNullWhenTheTableDoesNotServe() =>
        Assert.Null(new QueryStoreIntervalWide.WideReadPlan(false, WindowStart, WindowStart, null).EffectiveStart);

    [Fact]
    public void ExactBelowFloorStart_NamesTheBoundThatWon()
    {
        var w = WindowStart;
        Assert.Equal(QueryStoreIntervalWide.WideStartBound.Window,
            QueryStoreIntervalWide.ExactBelowFloorStart(Floor, w, w.AddDays(-1), w.AddDays(-5))!.Value.Bound);
        Assert.Equal(QueryStoreIntervalWide.WideStartBound.FilledSince,
            QueryStoreIntervalWide.ExactBelowFloorStart(Floor, w, w.AddDays(1), w.AddDays(-5))!.Value.Bound);
        Assert.Equal(QueryStoreIntervalWide.WideStartBound.TablePurgeEdge,
            QueryStoreIntervalWide.ExactBelowFloorStart(Floor, w, w, w.AddDays(2))!.Value.Bound);
    }

    [Fact]
    public void ExactBelowFloorStart_TiesPreferFilledSinceThenPurgeEdgeThenWindow()
    {
        var w = WindowStart;
        // filled_since equals the purge edge: the coverage claim wins.
        var edge = w.AddDays(2);
        Assert.Equal(QueryStoreIntervalWide.WideStartBound.FilledSince,
            QueryStoreIntervalWide.ExactBelowFloorStart(Floor, w, edge + QueryStoreIntervalWide.PurgeEdgeMargin, edge)!.Value.Bound);
        // the purge edge equals the window start: the purge edge wins over the window.
        Assert.Equal(QueryStoreIntervalWide.WideStartBound.TablePurgeEdge,
            QueryStoreIntervalWide.ExactBelowFloorStart(Floor, w, w.AddDays(-5), w - QueryStoreIntervalWide.PurgeEdgeMargin)!.Value.Bound);
    }

    /// <summary>#13136: a recent window needs no check of raw, so a caller that reads nothing more gets no reopen. This connection cannot open.</summary>
    [Fact]
    public async Task ARecentWindow_OpensNoConnection_ForACallerThatReadsNoMore()
    {
        var recentEnd = new DateTime(9000, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);
        var fault = new InvalidOperationException("the source decision failed");
        await using var closed = new NpgsqlConnection();
        Task CheckAsync(bool readsOn) => QueryStoreIntervalWide.ThrowIfRawHoldsNoneOnConnectionAsync(
            fault, closed, aborted: null, [1], recentEnd, commandTimeoutSeconds: 1, TestContext.Current.CancellationToken, readsOn);

        await CheckAsync(readsOn: false);

        Assert.Same(fault, await Assert.ThrowsAsync<InvalidOperationException>(() => CheckAsync(readsOn: true)));
    }
}
